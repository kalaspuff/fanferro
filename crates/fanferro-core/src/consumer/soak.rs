//! Soak tests of the consumer engine: a run of messages handled at random (acked, retried,
//! released, dead-lettered, requeued, dropped, slow) while SQS throttles, slows and fails calls at
//! random ([`ChaosSqs`]), checked against the invariants of `docs/architecture.md`: no message is
//! lost, a message is handed out again after its ack or while it is held only when a lease lapsed
//! or a settlement failed (and said so), in-flight stays bounded, and closing completes in time.
//! Some seeds stop and close the consumer mid-flight and start a new one (handlers aborted, leases
//! released), some use a FIFO queue, whose groups must be handed out in order, and in odd seeds
//! the broker keeps the long polls a stopping consumer aborts going until their wait time ends, as
//! SQS does (`MemoryOptions::orphaned_polls`).
//!
//! The clock is paused, so a run of simulated hours takes seconds. Each run is seeded:
//! `FANFERRO_SOAK_SEEDS=100` runs seeds 1-100, `FANFERRO_SOAK_SEED=7` one, and
//! `FANFERRO_SOAK_MESSAGES` sets the messages per run (CI: a few seeds of a few hundred).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinSet;
use tokio::time::Instant;

use super::*;
use crate::backend::memory::{MemoryBroker, MemoryOptions};
use crate::backend::testing::{ChaosRates, ChaosSqs};
use crate::backend::{SendRequest, StringMap};
use crate::client::ClientConfig;
use crate::events::EventKind;

/// The faults of a soak run.
const RATES: ChaosRates = ChaosRates {
    slow: 0.2,
    max_delay: Duration::from_secs(3),
    receive_error: 0.05,
    batch_call_error: 0.05,
    entry_error: 0.05,
    lost_answer: 0.03,
    send_error: 0.05,
    lookup_time: Duration::ZERO,
};

/// The events that are emitted as often as their counters say.
const REPORTED: [(EventKind, &str); 10] = [
    (EventKind::MessageReceived, "messages_received"),
    (EventKind::MessageAcked, "messages_acked"),
    (EventKind::MessageAckFailed, "ack_failures"),
    (EventKind::MessageRetryScheduled, "messages_retried"),
    (EventKind::MessageReleased, "messages_released"),
    (EventKind::MessageRequeued, "messages_requeued"),
    (EventKind::MessageDeadLettered, "messages_dead_lettered"),
    (EventKind::MessageDeadLetterFailed, "dead_letter_failures"),
    (EventKind::LeaseLapsed, "leases_lapsed"),
    (EventKind::MessageReleaseFailed, "release_failures"),
];

/// What the handlers did and saw, per message (by the number in its body).
#[derive(Debug, Default)]
struct Ledger {
    deliveries: Vec<u32>,
    /// Handlers holding the message (processing it, or settling it with a delete).
    holding: Vec<u32>,
    acked: Vec<bool>,
    dead_lettered: Vec<bool>,
    /// Handlers holding each SQS message (by its id: a requeued copy is another message).
    held: BTreeMap<String, u32>,
    /// SQS messages acked, dead-lettered or requeued.
    settled: std::collections::BTreeSet<String>,
    /// Deliveries of an SQS message that was settled already.
    after_done: usize,
    /// The messages of those duplicates, and of the deliveries `while_held`.
    duplicates: Vec<usize>,
    /// Messages a handler tried to ack (an ack that failed may still have deleted the message).
    ack_tried: Vec<bool>,
    /// Messages a handler tried to dead-letter (one cancelled meanwhile may have done it).
    dead_letter_tried: Vec<bool>,
    /// Deliveries of an SQS message another handler held.
    while_held: usize,
    /// Deliveries not settling yet, and their most.
    outstanding: usize,
    max_outstanding: usize,
    outcomes: BTreeMap<&'static str, usize>,
    /// What happened to each message, in order.
    history: Vec<Vec<String>>,
    /// Whether each message was delivered once at least.
    delivered: Vec<bool>,
    /// FIFO: messages first delivered before an earlier message of their group.
    out_of_order: Vec<usize>,
    failures: BTreeMap<String, usize>,
}

impl Ledger {
    fn done(&self) -> bool {
        (0..self.acked.len()).all(|index| {
            self.acked[index] || self.dead_lettered[index] || self.ack_tried[index] || self.dead_letter_tried[index]
        })
    }
}

#[derive(Clone, Copy, Debug)]
enum Outcome {
    Ack,
    Nack,
    Release,
    DeadLetter,
    Requeue,
    Drop,
}

impl Outcome {
    fn name(self) -> &'static str {
        match self {
            Self::Ack => "ack",
            Self::Nack => "nack",
            Self::Release => "release",
            Self::DeadLetter => "dead_letter",
            Self::Requeue => "requeue",
            Self::Drop => "drop",
        }
    }

    /// Whether settling it deletes the message (its lease stays protected until it completed).
    fn deletes(self) -> bool {
        matches!(self, Self::Ack | Self::DeadLetter | Self::Requeue)
    }
}

/// The parameters of one run.
#[derive(Clone, Copy, Debug)]
struct Run {
    seed: u64,
    messages: usize,
    max_in_flight: usize,
    pollers: usize,
    visibility_timeout: f64,
    /// Times the consumer is stopped mid-flight (handlers cancelled after a grace period) and
    /// another one started.
    restarts: usize,
    /// A FIFO queue, with messages in this many groups (`None`: a standard queue).
    fifo_groups: Option<usize>,
}

/// A report of one run, for the assertions and the log.
#[derive(Debug)]
struct Report {
    ledger: Ledger,
    metrics: BTreeMap<&'static str, i64>,
    events: BTreeMap<EventKind, i64>,
    close_took: Duration,
    simulated: Duration,
    /// Whether the run ended before its deadline.
    finished: bool,
    left_in_queue: usize,
    dead_letter_queue: Vec<usize>,
}

fn index_of(delivery: &Delivery) -> usize {
    let body = &delivery.message().body;
    body.strip_prefix('m').and_then(|n| n.parse().ok()).unwrap_or_else(|| panic!("unexpected body {body:?}"))
}

async fn handle(delivery: Delivery, chaos: Arc<ChaosSqs>, ledger: Arc<parking_lot::Mutex<Ledger>>, run: Run) {
    let index = index_of(&delivery);
    delivery.lease.mark_active();
    // Mostly quick, sometimes longer than the visibility timeout (heartbeats must cover it).
    let work = if chaos.random() < 0.1 { run.visibility_timeout * 3.0 } else { 0.5 };
    tokio::time::sleep(Duration::from_secs_f64(work * chaos.random())).await;
    let roll = chaos.random();
    let outcome = match roll {
        r if r < 0.70 => Outcome::Ack,
        r if r < 0.78 => Outcome::Nack,
        r if r < 0.84 => Outcome::Release,
        r if r < 0.88 => Outcome::DeadLetter,
        r if r < 0.94 => Outcome::Requeue,
        _ => Outcome::Drop,
    };
    let id = delivery.message().message_id.clone();
    let finish = |ledger: &mut Ledger| {
        ledger.holding[index] -= 1;
        *ledger.held.get_mut(&id).unwrap() -= 1;
    };
    {
        let mut ledger = ledger.lock();
        *ledger.outcomes.entry(outcome.name()).or_default() += 1;
        ledger.outstanding -= 1;
        match outcome {
            Outcome::Ack => ledger.ack_tried[index] = true,
            Outcome::DeadLetter => ledger.dead_letter_tried[index] = true,
            _ => {}
        }
        if !outcome.deletes() {
            finish(&mut ledger);
        }
    }
    let delay = Duration::from_secs_f64(2.0 * chaos.random());
    let result = match outcome {
        Outcome::Ack => {
            let delivery = Arc::new(delivery);
            let (sender, receiver) = tokio::sync::oneshot::channel();
            delivery.spawn_ack(move |result| {
                let _ = sender.send(result);
            });
            drop(delivery);
            receiver.await.unwrap_or_else(|_| Err(Error::Lease("the ack was dropped".into())))
        }
        Outcome::Nack => delivery.lease.nack(delay).await,
        Outcome::Release => delivery.lease.release().await,
        Outcome::DeadLetter => delivery.lease.dead_letter("soak", &BTreeMap::new()).await,
        Outcome::Requeue => delivery.lease.requeue(Some(delay), 2, None).await,
        Outcome::Drop => {
            drop(delivery);
            Ok(())
        }
    };
    let mut ledger = ledger.lock();
    if outcome.deletes() {
        finish(&mut ledger);
    }
    let entry = format!("{} {}: {:?} at {:?}", id, outcome.name(), result, Instant::now());
    ledger.history[index].push(entry);
    match result {
        Ok(()) => {
            match outcome {
                Outcome::Ack => ledger.acked[index] = true,
                Outcome::DeadLetter => ledger.dead_lettered[index] = true,
                _ => {}
            }
            if outcome.deletes() {
                ledger.settled.insert(id);
            }
        }
        Err(error) => *ledger.failures.entry(format!("{}: {}", outcome.name(), error.category())).or_default() += 1,
    }
}

/// Starts a consumer of `url`.
fn start_engine(client: &Client, url: &str, dlq: &str, run: Run) -> ConsumerEngine {
    let mut config = ConsumerConfig::new(url.to_string());
    config.fifo = run.fifo_groups.is_some();
    config.wait_time = 1.0;
    config.max_in_flight = run.max_in_flight;
    config.pollers = run.pollers;
    config.visibility_timeout = run.visibility_timeout;
    config.dead_letter_queue_url = Some(dlq.to_string());
    let engine = ConsumerEngine::new(client, config).unwrap();
    engine.start().unwrap();
    engine
}

/// Adds the counters of a closed consumer to `totals`.
fn add_counters(totals: &mut BTreeMap<&'static str, i64>, engine: &ConsumerEngine) {
    for (name, value) in engine.stats().metrics {
        *totals.entry(name).or_default() += value;
    }
}

async fn soak(run: Run) -> Report {
    // Some seeds keep polls the consumer aborts going until their wait time ends, as SQS does.
    let orphaned_polls = run.seed % 2 == 1;
    // Some have a queue that allows no more messages in flight than the consumer has handlers: with
    // those being settled, it reaches the limit now and then.
    let in_flight_limit = if run.seed % 4 >= 2 { run.max_in_flight } else { crate::backend::IN_FLIGHT_LIMIT };
    let broker =
        MemoryBroker::with_options("us-east-1", "000000000000", MemoryOptions { orphaned_polls, in_flight_limit });
    let mut backend = broker.backend();
    let chaos = Arc::new(ChaosSqs::new(backend.sqs.clone(), RATES, run.seed));
    backend.sqs = chaos.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    client.events().set_enabled(&REPORTED.map(|(kind, _)| kind));
    let mut events: BTreeMap<EventKind, i64> = BTreeMap::new();
    let direct = broker.backend().sqs;
    let (url, dlq) = if run.fifo_groups.is_some() {
        let fifo = StringMap::from([("FifoQueue".to_string(), "true".to_string())]);
        (
            direct.create_queue("work.fifo", &fifo, &StringMap::new()).await.unwrap(),
            direct.create_queue("work-dlq.fifo", &fifo, &StringMap::new()).await.unwrap(),
        )
    } else {
        (
            direct.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap(),
            direct.create_queue("work-dlq", &StringMap::new(), &StringMap::new()).await.unwrap(),
        )
    };

    // Messages arrive while the consumer runs, in bursts.
    let producer = {
        let direct = direct.clone();
        let url = url.clone();
        let seed = run.seed;
        tokio::spawn(async move {
            for index in 0..run.messages {
                let request = SendRequest {
                    body: format!("m{index}"),
                    group_id: run.fifo_groups.map(|groups| format!("g{}", index % groups)),
                    deduplication_id: run.fifo_groups.map(|_| format!("m{index}")),
                    ..SendRequest::default()
                };
                direct.send_message(&url, request).await.unwrap();
                if (index as u64 ^ seed).is_multiple_of(7) {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
            }
        })
    };

    let mut engine = start_engine(&client, &url, &dlq, run);
    let ledger = Arc::new(parking_lot::Mutex::new(Ledger {
        deliveries: vec![0; run.messages],
        holding: vec![0; run.messages],
        acked: vec![false; run.messages],
        dead_lettered: vec![false; run.messages],
        history: vec![Vec::new(); run.messages],
        ack_tried: vec![false; run.messages],
        dead_letter_tried: vec![false; run.messages],
        delivered: vec![false; run.messages],
        ..Ledger::default()
    }));
    let started = Instant::now();
    // A FIFO queue of one group handles its messages one after another: a few seconds each.
    let deadline = started + Duration::from_secs(3600 + 30 * run.messages as u64);
    let mut handlers = JoinSet::new();
    let mut calm_since: Option<Instant> = None;
    let mut counters = BTreeMap::new();
    let mut close_took = Duration::ZERO;
    let mut restarts = 0;
    while Instant::now() < deadline {
        for event in client.events().drain(usize::MAX) {
            *events.entry(event.kind).or_default() += 1;
        }
        for delivery in engine.next_batch(10, Duration::from_millis(200)).await {
            let index = index_of(&delivery);
            {
                let mut ledger = ledger.lock();
                ledger.deliveries[index] += 1;
                let id = delivery.message().message_id.clone();
                let entry = format!(
                    "{id} received at {:?} (handle {}, receive {})",
                    Instant::now(),
                    delivery.message().receipt_handle,
                    delivery.message().system.approximate_receive_count
                );
                ledger.history[index].push(entry);
                if let Some(groups) = run.fifo_groups
                    && !ledger.delivered[index]
                    && (index % groups..index).step_by(groups).any(|earlier| !ledger.delivered[earlier])
                {
                    ledger.out_of_order.push(index);
                }
                ledger.delivered[index] = true;
                if ledger.settled.contains(&id) {
                    ledger.after_done += 1;
                    ledger.duplicates.push(index);
                }
                let held = ledger.held.entry(id).or_default();
                *held += 1;
                if *held > 1 {
                    ledger.while_held += 1;
                    ledger.duplicates.push(index);
                }
                ledger.holding[index] += 1;
                ledger.outstanding += 1;
                ledger.max_outstanding = ledger.max_outstanding.max(ledger.outstanding);
            }
            handlers.spawn(handle(delivery, chaos.clone(), ledger.clone(), run));
        }
        while handlers.try_join_next().is_some() {}
        // Stop the consumer mid-flight now and then: handlers get a grace period, then they are
        // cancelled (dropping their deliveries, some in the middle of a settlement), and another
        // consumer takes over.
        let acked = ledger.lock().acked.iter().filter(|acked| **acked).count();
        if restarts < run.restarts && acked * (run.restarts + 1) >= (restarts + 1) * run.messages {
            restarts += 1;
            engine.stop_receiving(chaos.random() < 0.5).await;
            let grace = Duration::from_secs_f64(3.0 * chaos.random());
            let _ = tokio::time::timeout(grace, async { while handlers.join_next().await.is_some() {} }).await;
            handlers.abort_all();
            while handlers.join_next().await.is_some() {}
            let closing = Instant::now();
            tokio::time::timeout(Duration::from_secs(120), engine.close(true)).await.expect("close completes");
            close_took = close_took.max(closing.elapsed());
            add_counters(&mut counters, &engine);
            let metrics = engine.stats().metrics;
            assert_eq!((metrics["in_flight"], metrics["settling"], metrics["buffered"]), (0, 0, 0), "{metrics:#?}");
            let mut ledger = ledger.lock();
            ledger.held.clear();
            ledger.holding.iter_mut().for_each(|holding| *holding = 0);
            ledger.outstanding = 0;
            drop(ledger);
            engine = start_engine(&client, &url, &dlq, run);
        }
        // Once every message is done, calm SQS down and let the copies left (requeued ones whose
        // delete failed, say) come back and be handled, until the queue stays empty.
        if ledger.lock().done() && producer.is_finished() {
            let since = *calm_since.get_or_insert_with(|| {
                chaos.set_rates(ChaosRates::NONE);
                Instant::now()
            });
            let left = broker.queue_messages(&url).unwrap().len();
            if left == 0 && handlers.is_empty() || Instant::now() - since > Duration::from_secs(600) {
                break;
            }
        }
    }
    let simulated = started.elapsed();
    let finished = Instant::now() < deadline;
    if !finished {
        let ledger = ledger.lock();
        let open: Vec<usize> = (0..run.messages)
            .filter(|&i| {
                !ledger.acked[i] && !ledger.dead_lettered[i] && !ledger.ack_tried[i] && !ledger.dead_letter_tried[i]
            })
            .take(5)
            .collect();
        for &index in &open {
            eprintln!("open m{index}: {:#?}", ledger.history[index]);
            let ids: Vec<String> =
                ledger.history[index].iter().filter_map(|entry| entry.split(' ').next().map(str::to_string)).collect();
            for line in chaos.log.lock().iter().filter(|line| ids.iter().any(|id| line.contains(id.as_str()))) {
                eprintln!("  SQS: {line}");
            }
            let in_dlq = broker.queue_messages(&dlq).unwrap().iter().any(|m| m.body == format!("m{index}"));
            eprintln!("  in the dead-letter queue: {in_dlq}");
        }
        let snapshot: Vec<_> = broker
            .queue_messages(&url)
            .unwrap()
            .into_iter()
            .map(|m| (m.body, m.receive_count, m.in_flight, m.delayed))
            .collect();
        eprintln!("queue ({} messages): {:?}", snapshot.len(), &snapshot[..snapshot.len().min(20)]);
        eprintln!(
            "engine: {:?}, held {:?}, outstanding {}, handlers {}, producer finished {}",
            engine.stats(),
            ledger.held.iter().filter(|(_, n)| **n > 0).collect::<Vec<_>>(),
            ledger.outstanding,
            handlers.len(),
            producer.is_finished()
        );
    }
    while handlers.join_next().await.is_some() {}
    let closing = Instant::now();
    tokio::time::timeout(Duration::from_secs(120), engine.close(true)).await.expect("close completes");
    close_took = close_took.max(closing.elapsed());
    let left_in_queue = broker.queue_messages(&url).unwrap().len();
    let dead_letter_queue = broker
        .queue_messages(&dlq)
        .unwrap()
        .iter()
        .map(|message| message.body.strip_prefix('m').unwrap().parse().unwrap())
        .collect();
    add_counters(&mut counters, &engine);
    for event in client.events().drain(usize::MAX) {
        *events.entry(event.kind).or_default() += 1;
    }
    let metrics = counters;
    let mut ledger = Arc::try_unwrap(ledger).unwrap().into_inner();
    for &index in &ledger.duplicates.clone() {
        let ids: Vec<String> =
            ledger.history[index].iter().filter_map(|entry| entry.split(' ').next().map(str::to_string)).collect();
        let lines: Vec<String> =
            chaos.log.lock().iter().filter(|line| ids.iter().any(|id| line.contains(id.as_str()))).cloned().collect();
        ledger.history[index].extend(lines.into_iter().map(|line| format!("SQS: {line}")));
    }
    Report { ledger, metrics, events, close_took, simulated, finished, left_in_queue, dead_letter_queue }
}

fn check(run: Run, report: &Report) {
    let Report { ledger, metrics, close_took, left_in_queue, dead_letter_queue, .. } = report;
    let context = format!("seed {}: {report:#?}", run.seed);
    assert!(report.finished, "{run:?} did not finish within {:?}", report.simulated);
    // At least once: every message was acked (a handler tried to: an ack whose answer was lost
    // may have deleted it) or dead-lettered (its copy is in the dead-letter queue even when the
    // delete failed), and nothing is left.
    let lost: Vec<usize> = (0..run.messages)
        .filter(|&index| !ledger.acked[index] && !ledger.ack_tried[index] && !dead_letter_queue.contains(&index))
        .collect();
    let histories: Vec<_> = lost.iter().map(|&index| (index, &ledger.history[index])).collect();
    assert!(lost.is_empty(), "messages never acked nor dead-lettered: {histories:#?}\nmetrics {metrics:#?}");
    assert_eq!(*left_in_queue, 0, "messages left in the queue\n{context}");
    for index in (0..run.messages).filter(|&index| ledger.dead_lettered[index]) {
        assert!(dead_letter_queue.contains(&index), "m{index} is not in the dead-letter queue\n{context}");
    }
    // Messages handed out again after they were done, or while a handler held them: only after a
    // lease lapsed, or a settlement that deletes failed (each counted).
    let explained = metrics["leases_lapsed"]
        + metrics["leases_lost"]
        + metrics["ack_failures"]
        + metrics["dead_letter_failures"]
        + metrics["requeue_failures"];
    let unexplained = i64::try_from(ledger.after_done + ledger.while_held).unwrap();
    let histories: Vec<_> = ledger.duplicates.iter().map(|&index| (index, &ledger.history[index])).collect();
    assert!(
        unexplained <= explained,
        "{unexplained} duplicates, {explained} explained: {histories:#?}\nmetrics {metrics:#?}"
    );
    // FIFO: a group's messages are first handed out in the order they were sent.
    let histories: Vec<_> = ledger.out_of_order.iter().map(|&index| (index, &ledger.history[index])).collect();
    assert!(ledger.out_of_order.is_empty(), "handed out before an earlier message of their group: {histories:#?}");
    // Bounded in-flight.
    assert!(
        ledger.max_outstanding <= run.max_in_flight,
        "{} > {}\n{context}",
        ledger.max_outstanding,
        run.max_in_flight
    );
    // What an operator reads agrees: the events, the counters, and what the handlers were given.
    for (kind, counter) in REPORTED {
        let emitted = report.events.get(&kind).copied().unwrap_or_default();
        assert_eq!(emitted, metrics[counter], "seed {}: {} events and {counter}", run.seed, kind.as_str());
    }
    // Every message that was received has an outcome (one that SQS refused and one it answered are both counted).
    let outcomes: i64 = [
        "messages_acked",
        "ack_failures",
        "messages_retried",
        "retry_failures",
        "messages_released",
        "release_failures",
        "messages_requeued",
        "requeue_failures",
        "messages_dead_lettered",
        "dead_letter_failures",
    ]
    .iter()
    .map(|counter| metrics[counter])
    .sum();
    // At a restart, handlers are aborted in the middle of a settlement, which nobody waits for then.
    if run.restarts == 0 {
        assert!(outcomes >= metrics["messages_received"], "{outcomes} outcomes, seed {}: {metrics:#?}", run.seed);
    }
    // Closing completes, and leaves nothing tracked.
    assert!(*close_took < Duration::from_secs(60), "close took {close_took:?}\n{context}");
    assert_eq!(metrics["in_flight"], 0, "{context}");
    assert_eq!(metrics["settling"], 0, "{context}");
    assert_eq!(metrics["buffered"], 0, "{context}");
}

fn env_number(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|value| value.parse().ok())
}

#[test]
fn consumer_soak_under_faults() {
    let messages = env_number("FANFERRO_SOAK_MESSAGES").unwrap_or(300) as usize;
    let seeds: Vec<u64> = match (env_number("FANFERRO_SOAK_SEED"), env_number("FANFERRO_SOAK_SEEDS")) {
        (Some(seed), _) => vec![seed],
        (None, Some(count)) => (1..=count).collect(),
        (None, None) => (1..=5).collect(),
    };
    for seed in seeds {
        let run = Run {
            seed,
            messages,
            max_in_flight: [4, 10, 25][(seed % 3) as usize],
            pollers: 1 + (seed % 2) as usize,
            visibility_timeout: [5.0, 30.0][(seed % 2) as usize],
            restarts: (seed % 4) as usize,
            fifo_groups: (seed % 5 >= 3).then_some(1 + (seed % 7) as usize),
        };
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
        let report = runtime.block_on(soak(run));
        check(run, &report);
        eprintln!(
            "soak seed {seed}: {} messages, {:?} simulated, {:?} close, outcomes {:?}, failures {:?}, \
             after done {}, while held {}, lapsed {}, max outstanding {}",
            run.messages,
            report.simulated,
            report.close_took,
            report.ledger.outcomes,
            report.ledger.failures,
            report.ledger.after_done,
            report.ledger.while_held,
            report.metrics["leases_lapsed"],
            report.ledger.max_outstanding,
        );
    }
}
