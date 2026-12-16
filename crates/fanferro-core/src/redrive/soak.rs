//! Soak test of redrive: a dead-letter queue of messages moved to another queue by redrives run
//! one after another (as an operator would run them again after an error) while SQS throttles and
//! slows calls, fails batch entries and loses the answers of calls that applied ([`ChaosSqs`]).
//! Checked: no message is lost; a message is moved twice only when an answer was lost or a delete
//! was reported failed; each report's `moved` counts what reached the destination during its run
//! (more arrives only where the answer of a send that applied was lost); on FIFO queues
//! (where entries fail only with their whole call) each group arrives in order.
//!
//! The clock is paused. `FANFERRO_SOAK_SEEDS=100` runs seeds 1-100, `FANFERRO_SOAK_SEED=7` one,
//! and `FANFERRO_SOAK_MESSAGES` sets the messages per run, as for the consumer soak.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use super::*;
use crate::backend::StringMap;
use crate::backend::memory::MemoryBroker;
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
};

fn env_number(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|value| value.parse().ok())
}

async fn run(seed: u64, messages: usize, fifo: bool) {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    // Entries of a FIFO batch fail on their own only rarely, and then nothing can keep their group
    // in order (a later entry of the group in the same call was stored): left out there.
    let rates = if fifo { ChaosRates { entry_error: 0.0, ..RATES } } else { RATES };
    let chaos = Arc::new(ChaosSqs::new(backend.sqs.clone(), rates, seed));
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
        let report = client.redrive(&dlq, &options).await.unwrap();
        if report.error.is_some() {
            errors += 1;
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
        *copies.entry(index).or_default() += 1;
        if let Some(group) = &message.group_id {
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
        assert_eq!(extra, 0, "seed {seed}: FIFO deduplication keeps a message from being moved twice");
        for (group, indexes) in &order {
            let mut sorted = indexes.clone();
            sorted.sort_unstable();
            assert_eq!(indexes, &sorted, "seed {seed}: group {group} moved out of order");
        }
    }
    println!(
        "redrive soak seed {seed} (fifo: {fifo}): {messages} messages in {runs} runs ({errors} failed), \
         {moved} moved, {extra} extra copies, {not_deleted} not deleted, {lost_answers} answers lost"
    );
}

#[test]
fn redrive_soak_under_faults() {
    let messages = env_number("FANFERRO_SOAK_MESSAGES").unwrap_or(300) as usize;
    let seeds: Vec<u64> = match (env_number("FANFERRO_SOAK_SEED"), env_number("FANFERRO_SOAK_SEEDS")) {
        (Some(seed), _) => vec![seed],
        (None, Some(count)) => (1..=count).collect(),
        (None, None) => (1..=5).collect(),
    };
    for seed in seeds {
        for fifo in [false, true] {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .unwrap()
                .block_on(run(seed, messages, fifo));
        }
    }
}
