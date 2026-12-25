//! Soak test of redrive: a dead-letter queue of messages moved to another queue by redrives run
//! one after another (as an operator would run them again after an error) while SQS throttles and
//! slows calls, fails batch entries and loses the answers of calls that applied ([`ChaosSqs`]).
//! Checked: no message is lost; a message is moved twice only when an answer was lost or a delete
//! was reported failed; each report's `moved` counts what reached the destination during its run
//! (more arrives only where the answer of a send that applied was lost); on FIFO queues
//! each group arrives in order, also when SQS fails an entry of a call.
//!
//! With a filter ([`filtered`]), redrives and deletes of one message type, some of them dropped
//! midway, take only that type: every other message is still the same message, once, in its place,
//! and on FIFO queues nothing is moved ahead of a message that stayed.
//!
//! The clock is paused. `FANFERRO_SOAK_SEEDS=100` runs seeds 1-100, `FANFERRO_SOAK_SEED=7` one,
//! and `FANFERRO_SOAK_MESSAGES` sets the messages per run, as for the consumer soak.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::time::Instant;

use super::*;
use crate::backend::StringMap;
use crate::backend::memory::{MemoryBroker, MemoryOptions};
use crate::backend::testing::{ChaosRates, ChaosSqs};
use crate::client::ClientConfig;
use crate::types::MessageAttributes;

const RATES: ChaosRates = ChaosRates {
    slow: 0.2,
    max_delay: Duration::from_secs(2),
    receive_error: 0.05,
    batch_call_error: 0.05,
    entry_error: 0.05,
    lost_answer: 0.03,
    send_error: 0.0,
    lookup_time: Duration::ZERO,
};

fn env_number(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|value| value.parse().ok())
}

/// Which messages a FIFO queue took twice although SQS's deduplication, which lasts five minutes, should have kept
/// the second copy out.
#[derive(Default)]
struct Duplicates {
    /// The start of the run in which a message arrived first.
    arrived: BTreeMap<usize, Instant>,
    found: BTreeSet<usize>,
}

impl Duplicates {
    /// Notes what `queue` holds after a run that began at `began`.
    fn note(&mut self, broker: &MemoryBroker, queue: &str, began: Instant) {
        let mut seen = BTreeSet::new();
        for message in broker.queue_messages(queue).unwrap() {
            let index = message.body.parse().unwrap();
            let arrived = *self.arrived.entry(index).or_insert(began);
            if !seen.insert(index) && arrived.elapsed() < Duration::from_secs(300) {
                self.found.insert(index);
            }
        }
    }
}

async fn run(seed: u64, messages: usize, fifo: bool) {
    // Some seeds have a queue that allows little more in flight than a batch: messages whose receive
    // or release failed, hidden for a while, then bring it to the limit, which ends a run early.
    let in_flight_limit = if seed % 4 >= 2 { 12 } else { crate::backend::IN_FLIGHT_LIMIT };
    let options = MemoryOptions { in_flight_limit, ..MemoryOptions::default() };
    let broker = MemoryBroker::with_options("us-east-1", "000000000000", options);
    let mut backend = broker.backend();
    let chaos = Arc::new(ChaosSqs::new(backend.sqs.clone(), RATES, seed));
    backend.sqs = chaos.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let direct = broker.backend().sqs;
    let suffix = if fifo { ".fifo" } else { "" };
    let attributes =
        if fifo { StringMap::from([("FifoQueue".to_string(), "true".to_string())]) } else { StringMap::new() };
    let dlq = direct.create_queue(&format!("dlq{suffix}"), &attributes, &StringMap::new()).await.unwrap();
    let target = direct.create_queue(&format!("target{suffix}"), &attributes, &StringMap::new()).await.unwrap();
    let groups = 1 + (seed % 4) as usize;
    for index in 0..messages {
        let mut request =
            SendRequest { body: index.to_string(), attributes: MessageAttributes::new(), ..SendRequest::default() };
        if fifo {
            request.group_id = Some(format!("g{}", index % groups));
            request.deduplication_id = Some(format!("d{index}"));
        }
        direct.send_message(&dlq, request).await.unwrap();
    }

    let options = RedriveOptions {
        to: Some(target.clone()),
        wait_time: Duration::ZERO,
        visibility_timeout: Duration::from_secs(30),
        max_per_second: seed.is_multiple_of(3).then_some(50.0),
        limit: seed.is_multiple_of(5).then_some(messages / 3 + 1),
        ..RedriveOptions::default()
    };
    let mut moved = 0;
    let mut not_deleted = 0;
    let mut runs = 0;
    let mut errors = 0;
    let mut at_limit = 0;
    let mut duplicates = Duplicates::default();
    loop {
        if broker.queue_messages(&dlq).unwrap().is_empty() {
            break;
        }
        runs += 1;
        assert!(runs < 1000, "seed {seed} (fifo: {fifo}): the dead-letter queue never emptied");
        if runs > 200 {
            chaos.set_rates(ChaosRates::NONE);
        }
        let stored = broker.queue_messages(&target).unwrap();
        let stored_before = stored.len();
        let in_target: BTreeSet<String> = stored.into_iter().map(|message| message.body).collect();
        // Messages moved before whose delete did not apply: a FIFO queue drops them as duplicates.
        let moved_before =
            broker.queue_messages(&dlq).unwrap().iter().filter(|message| in_target.contains(&message.body)).count();
        let lost_before = chaos.counts.lost_answers.load(Ordering::Relaxed);
        // A run that a failed receive stops still reports what it did.
        let began = Instant::now();
        let report = client.redrive(&dlq, &options).await.unwrap();
        duplicates.note(&broker, &target, began);
        if let Some(error) = &report.error {
            errors += 1;
            at_limit += usize::from(error.to_string().contains("messages in flight"));
        }
        // What reached the target during this run: every message counted as moved (but
        // those a FIFO queue deduplicated), and more only where the answer of a send that
        // applied was lost (up to ten a batch).
        let arrived = broker.queue_messages(&target).unwrap().len() - stored_before;
        let lost = chaos.counts.lost_answers.load(Ordering::Relaxed) - lost_before;
        assert!(
            report.moved <= arrived + moved_before && arrived <= report.moved + 10 * lost,
            "seed {seed} (fifo: {fifo}): run {runs} reported {} moved, {arrived} arrived, \
             {moved_before} moved before, {lost} answers lost",
            report.moved
        );
        assert_eq!(
            report.destinations.values().sum::<usize>(),
            report.moved,
            "seed {seed} (fifo: {fifo}): moved per destination"
        );
        assert!(report.destinations.keys().all(|url| *url == target), "seed {seed}");
        moved += report.moved;
        not_deleted += report.not_deleted.len();
        // Messages a run held and could not release come back after their visibility timeout.
        tokio::time::sleep(Duration::from_secs(31)).await;
    }

    let stored = broker.queue_messages(&target).unwrap();
    let mut copies: BTreeMap<usize, usize> = BTreeMap::new();
    let mut order: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for message in &stored {
        let index: usize = message.body.parse().unwrap();
        let copy = copies.entry(index).or_default();
        *copy += 1;
        if let (1, Some(group)) = (*copy, &message.group_id) {
            order.entry(group.clone()).or_default().push(index);
        }
    }
    let lost: Vec<usize> = (0..messages).filter(|index| !copies.contains_key(index)).collect();
    assert!(lost.is_empty(), "seed {seed} (fifo: {fifo}): lost {lost:?}");
    let extra: usize = copies.values().map(|count| count - 1).sum();
    let lost_answers = chaos.counts.lost_answers.load(Ordering::Relaxed);
    let not_applied = chaos.counts.deletes_not_applied.load(Ordering::Relaxed);
    assert!(
        not_deleted <= not_applied + 10 * lost_answers,
        "seed {seed} (fifo: {fifo}): reports list deletes that applied"
    );
    // Every extra copy is one the reports list as not deleted, or one sent again after the answer
    // of a send that applied was lost.
    assert!(
        extra <= not_deleted + 10 * lost_answers,
        "seed {seed} (fifo: {fifo}): {extra} extra copies, {not_deleted} reported not deleted, {lost_answers} answers lost"
    );
    assert!(
        extra <= not_applied + 10 * lost_answers,
        "seed {seed} (fifo: {fifo}): {extra} extra copies, {not_applied} deletes not applied, {lost_answers} answers lost, {errors} of {runs} runs failed, chaos {:?}",
        chaos.counts
    );
    if fifo {
        let twice = duplicates.found;
        assert!(twice.is_empty(), "seed {seed}: FIFO deduplication keeps {twice:?} from being moved twice");
        for (group, indexes) in &order {
            let mut sorted = indexes.clone();
            sorted.sort_unstable();
            assert_eq!(indexes, &sorted, "seed {seed}: group {group} moved out of order");
        }
    }
    println!(
        "redrive soak seed {seed} (fifo: {fifo}): {messages} messages in {runs} runs ({errors} failed, {at_limit} at the limit in flight), \
         {moved} moved, {extra} extra copies, {not_deleted} not deleted, {lost_answers} answers lost"
    );
}

const TAKEN: &str = "x";

/// Runs filtered redrives (or deletes) of type `x` over a queue of three types until one finds
/// nothing more to take.
async fn filtered(seed: u64, messages: usize, fifo: bool, delete: bool) {
    let what = format!("seed {seed} (fifo: {fifo}, delete: {delete})");
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let chaos = Arc::new(ChaosSqs::new(backend.sqs.clone(), RATES, seed));
    backend.sqs = chaos.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let direct = broker.backend().sqs;
    let suffix = if fifo { ".fifo" } else { "" };
    let attributes =
        if fifo { StringMap::from([("FifoQueue".to_string(), "true".to_string())]) } else { StringMap::new() };
    let dlq = direct.create_queue(&format!("dlq{suffix}"), &attributes, &StringMap::new()).await.unwrap();
    let target = direct.create_queue(&format!("target{suffix}"), &attributes, &StringMap::new()).await.unwrap();
    let groups = messages / 6 + 1;
    let mut types = Vec::new();
    for index in 0..messages {
        let message_type = [TAKEN, "y", "", TAKEN][(chaos.random() * 4.0) as usize];
        types.push(message_type);
        let mut request = SendRequest { body: index.to_string(), ..SendRequest::default() };
        request.attributes.insert("n".into(), crate::types::AttributeValue::number(index.to_string()));
        if !message_type.is_empty() {
            let value = crate::types::AttributeValue::string(message_type);
            request.attributes.insert(reserved::MESSAGE_TYPE.into(), value);
        }
        if fifo {
            request.group_id = Some(format!("g{}", index % groups));
            request.deduplication_id = Some(format!("d{index}"));
        }
        direct.send_message(&dlq, request).await.unwrap();
    }
    let index_of = |body: &str| body.parse::<usize>().unwrap();
    let initial = broker.queue_messages(&dlq).unwrap();
    let stay = |snapshot: Vec<crate::backend::memory::MessageSnapshot>| -> Vec<_> {
        snapshot
            .into_iter()
            .filter(|message| types[index_of(&message.body)] != TAKEN)
            .map(|message| (message.message_id, message.body, message.attributes, message.group_id))
            .collect()
    };
    let others = stay(initial.clone());

    let filter = MessageFilter::of_types([TAKEN]);
    let limit = seed.is_multiple_of(5).then_some(messages / 8 + 1);
    let max_per_second = seed.is_multiple_of(3).then_some(20.0);
    let (mut runs, mut deleted, mut dropped) = (0, 0, 0);
    let mut duplicates = Duplicates::default();
    loop {
        runs += 1;
        assert!(runs < 300, "{what}: the runs never ended");
        let began = Instant::now();
        if runs > 40 {
            chaos.set_rates(ChaosRates::NONE);
        }
        // Some runs are dropped, like a cancelled awaitable.
        let patience = if chaos.random() < 0.3 && runs <= 40 {
            Duration::from_secs_f64(chaos.random() * 20.0)
        } else {
            Duration::from_secs(100_000)
        };
        let (taken, skipped, clean) = if delete {
            let options = DeleteOptions {
                limit,
                wait_time: Duration::ZERO,
                visibility_timeout: Duration::from_secs(30),
                ..DeleteOptions::new(filter.clone())
            };
            match tokio::time::timeout(patience, client.delete_messages(&dlq, &options)).await {
                Ok(report) => {
                    let report = report.unwrap();
                    deleted += report.deleted;
                    assert!(report.matched.keys().all(|name| name == TAKEN), "{what}: {report:?}");
                    let matched = report.matched.values().sum::<usize>();
                    assert_eq!(matched, report.deleted + report.not_deleted.len(), "{what}: {report:?}");
                    (matched, report.skipped, report.error.is_none())
                }
                Err(_) => (1, 0, false),
            }
        } else {
            let options = RedriveOptions {
                to: Some(target.clone()),
                filter: Some(filter.clone()),
                limit,
                max_per_second,
                wait_time: Duration::ZERO,
                visibility_timeout: Duration::from_secs(30),
                ..RedriveOptions::default()
            };
            match tokio::time::timeout(patience, client.redrive(&dlq, &options)).await {
                Ok(report) => {
                    let report = report.unwrap();
                    (report.moved, report.skipped, report.error.is_none())
                }
                Err(_) => (1, 0, false),
            }
        };
        dropped += usize::from((taken, skipped, clean) == (1, 0, false));
        client.stop_background().await;
        duplicates.note(&broker, &target, began);
        assert_eq!(stay(broker.queue_messages(&dlq).unwrap()), others, "{what}: run {runs} changed what should stay");
        assert!(skipped <= others.len(), "{what}: {skipped} skipped, a message counted twice");
        if runs > 40 {
            let hidden = broker.queue_messages(&dlq).unwrap().iter().filter(|message| message.in_flight).count();
            assert_eq!(hidden, 0, "{what}: run {runs} left messages hidden");
            if clean && taken == 0 {
                assert!(fifo || skipped == others.len(), "{what}: {skipped} of {} skipped", others.len());
                break;
            }
        }
        tokio::time::sleep(Duration::from_secs(31)).await;
    }

    // A message of the type is gone from the queue once, and still there only behind one that stays.
    let left: BTreeSet<usize> = broker.queue_messages(&dlq).unwrap().iter().map(|m| index_of(&m.body)).collect();
    let behind = |index: usize| (0..index).any(|i| i % groups == index % groups && types[i] != TAKEN);
    for index in (0..messages).filter(|index| types[*index] == TAKEN && left.contains(index)) {
        assert!(fifo && behind(index), "{what}: message {index} was not taken");
    }
    let mut copies: BTreeMap<usize, usize> = BTreeMap::new();
    let mut order: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for message in broker.queue_messages(&target).unwrap() {
        let index = index_of(&message.body);
        assert_eq!(types[index], TAKEN, "{what}: message {index} should have stayed");
        let original = &initial[index].attributes;
        assert_eq!(&message.attributes, original, "{what}: message {index} changed");
        assert!(!fifo || !behind(index), "{what}: message {index} was moved ahead of one that stayed");
        let copy = copies.entry(index).or_default();
        *copy += 1;
        if *copy == 1 {
            order.entry(message.group_id.unwrap_or_default()).or_default().push(index);
        }
    }
    let lost_answers = chaos.counts.lost_answers.load(Ordering::Relaxed);
    let not_applied = chaos.counts.deletes_not_applied.load(Ordering::Relaxed);
    if delete {
        assert!(copies.is_empty());
        let gone = messages - left.len();
        assert!(deleted <= gone, "{what}: {deleted} reported deleted, {gone} gone");
        assert!(gone <= deleted + 10 * (lost_answers + dropped * 20), "{what}: {gone} gone, {deleted} reported");
    } else {
        for index in (0..messages).filter(|index| types[*index] == TAKEN) {
            assert!(left.contains(&index) || copies.contains_key(&index), "{what}: message {index} was lost");
        }
        let extra: usize = copies.values().map(|count| count - 1).sum();
        assert!(extra <= not_applied + 10 * lost_answers, "{what}: {extra} extra copies");
        if fifo {
            assert!(duplicates.found.is_empty(), "{what}: FIFO deduplication keeps a message from being moved twice");
            assert!(order.values().all(|indexes| indexes.is_sorted()), "{what}: a group was reordered");
        }
    }
    println!("filtered soak {what}: {messages} messages in {runs} runs ({dropped} dropped), {} left", left.len());
}

#[test]
fn filtered_soak_under_faults() {
    soak(|seed, messages| {
        Box::pin(async move {
            for fifo in [false, true] {
                for delete in [false, true] {
                    filtered(seed, messages, fifo, delete).await;
                }
            }
        })
    });
}

#[test]
fn redrive_soak_under_faults() {
    soak(|seed, messages| {
        Box::pin(async move {
            for fifo in [false, true] {
                run(seed, messages, fifo).await;
            }
        })
    });
}

fn soak(run: impl Fn(u64, usize) -> std::pin::Pin<Box<dyn Future<Output = ()>>>) {
    let messages = env_number("FANFERRO_SOAK_MESSAGES").unwrap_or(300) as usize;
    let seeds: Vec<u64> = match (env_number("FANFERRO_SOAK_SEED"), env_number("FANFERRO_SOAK_SEEDS")) {
        (Some(seed), _) => vec![seed],
        (None, Some(count)) => (1..=count).collect(),
        (None, None) => (1..=5).collect(),
    };
    for seed in seeds {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(run(seed, messages));
    }
}
