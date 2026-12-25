use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;

use super::*;
use crate::backend::memory::MemoryBroker;
use crate::backend::memory::faults::Fault;
use crate::backend::testing::{
    DeleteFailure, FailingDeletes, FailingVisibility, LostVisibilityAnswers, OddReceive, OddReceives, OddSends,
    Operation, SlowBatches, SlowDownloads, SlowReceives, SlowSettlements, StuckVisibility, allow_topics,
};
use crate::backend::{SendRequest, StringMap};
use crate::client::ClientConfig;
use crate::envelope::{Envelope, RawEnvelope};
use crate::error::{AwsError, AwsErrorKind};
use crate::events::EventKind;
use crate::events::FieldValue;
use crate::publish::{Destination, OutgoingMessage};
use crate::transport::OffloadSettings;
use crate::transport::SQS_MAX_MESSAGE_SIZE;
use crate::transport::claim_check::{EncryptionSettings, PointerFormat, ReferenceMode};
use crate::types::attributes::attributes_encoded_len;
use crate::types::{AttributeValue, MessageAttributes, Payload, WireMessage};

struct Fixture {
    broker: MemoryBroker,
    client: Client,
    url: String,
}

async fn fixture(config: ClientConfig) -> Fixture {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let client = Client::with_backend(broker.backend(), config).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    Fixture { broker, client, url }
}

/// A fixture whose queue is a FIFO queue (messages are sent to the group `g`).
async fn fifo_fixture(config: ClientConfig) -> Fixture {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let client = Client::with_backend(broker.backend(), config).unwrap();
    let fifo = StringMap::from([("FifoQueue".to_string(), "true".to_string())]);
    let url = client.backend().sqs.create_queue("work.fifo", &fifo, &StringMap::new()).await.unwrap();
    Fixture { broker, client, url }
}

impl Fixture {
    async fn send(&self, body: &str) {
        let fifo = self.url.ends_with(".fifo");
        let request = SendRequest {
            body: body.into(),
            group_id: fifo.then(|| "g".to_string()),
            deduplication_id: fifo.then(|| body.to_string()),
            ..SendRequest::default()
        };
        self.client.backend().sqs.send_message(&self.url, request).await.unwrap();
    }

    fn engine(&self, configure: impl FnOnce(&mut ConsumerConfig)) -> ConsumerEngine {
        let mut config = ConsumerConfig::new(self.url.clone());
        config.fifo = self.url.ends_with(".fifo");
        config.wait_time = 1.0;
        configure(&mut config);
        let engine = ConsumerEngine::new(&self.client, config).unwrap();
        engine.start().unwrap();
        engine
    }

    fn stored(&self) -> Vec<crate::backend::memory::MessageSnapshot> {
        self.broker.queue_messages(&self.url).unwrap()
    }
}

async fn collect(engine: &ConsumerEngine, count: usize) -> Vec<Delivery> {
    collect_within(engine, count, Duration::from_secs(10)).await
}

async fn collect_within(engine: &ConsumerEngine, count: usize, within: Duration) -> Vec<Delivery> {
    let deadline = tokio::time::Instant::now() + within;
    let mut deliveries = Vec::new();
    while deliveries.len() < count && tokio::time::Instant::now() < deadline {
        deliveries.extend(engine.next_batch(count - deliveries.len(), Duration::from_millis(200)).await);
    }
    deliveries
}

fn body(delivery: &Delivery) -> String {
    String::from_utf8(delivery.decoded.as_ref().unwrap().wire.body.to_vec()).unwrap()
}

#[tokio::test(start_paused = true)]
async fn receives_and_acks() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..3 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|_| {});
    let deliveries = collect(&engine, 3).await;
    assert_eq!(deliveries.len(), 3);
    let mut bodies: Vec<String> = deliveries.iter().map(body).collect();
    bodies.sort();
    assert_eq!(bodies, vec!["m0", "m1", "m2"]);
    for delivery in &deliveries {
        delivery.lease.mark_active();
        delivery.lease.ack().await.unwrap();
        assert!(delivery.lease.ack().await.is_err(), "double settlement must fail");
    }
    assert!(fx.stored().is_empty());
    let stats = engine.stats();
    assert_eq!(stats.metrics["messages_acked"], 3);
    assert_eq!(stats.metrics["in_flight"], 0);
    engine.close(true).await;
    assert_eq!(engine.state(), EngineState::Stopped);
}

fn receives(engine: &ConsumerEngine) -> i64 {
    engine.stats().metrics["receive_requests"]
}

#[tokio::test(start_paused = true)]
async fn receives_wait_for_a_full_batch() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..30 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|_| {});
    let mut first = collect(&engine, 10).await;
    assert_eq!(receives(&engine), 1);
    let rest = first.split_off(3);
    ack_all(first).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(receives(&engine), 1, "three free slots are not a full batch yet");
    ack_all(rest).await;
    let second = collect(&engine, 10).await;
    assert_eq!(second.len(), 10);
    assert_eq!(receives(&engine), 2, "one receive for the whole batch");
    ack_all(second).await;
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn receives_fall_back_to_the_free_slots_after_the_batch_wait() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..30 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|_| {});
    let mut slow = collect(&engine, 10).await;
    let done = slow.split_off(6);
    let freed_at = tokio::time::Instant::now();
    ack_all(done).await;
    // Six handlers are slow; the four free slots are used after `receive_batch_wait`.
    let next = engine.next_batch(10, Duration::from_secs(5)).await;
    assert_eq!(next.len(), 4);
    let waited = freed_at.elapsed();
    assert!(waited >= Duration::from_millis(100) && waited < Duration::from_millis(150), "{waited:?}");
    assert_eq!(receives(&engine), 2);
    ack_all(slow.into_iter().chain(next).collect()).await;
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_minimum_of_one_receives_into_any_free_slot() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..30 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|c| c.min_receive_batch = Some(1));
    let mut first = collect(&engine, 10).await;
    let freed_at = tokio::time::Instant::now();
    ack_all(first.split_off(9)).await;
    let next = engine.next_batch(10, Duration::from_secs(5)).await;
    assert_eq!(next.len(), 1);
    assert!(freed_at.elapsed() < Duration::from_millis(20));
    ack_all(first.into_iter().chain(next).collect()).await;
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn the_minimum_receive_batch_is_capped_by_the_in_flight_limit() {
    let fx = fixture(ClientConfig::default()).await;
    fx.client.events().set_enabled(&[EventKind::ConfigWarning]);
    for i in 0..10 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|c| c.max_in_flight = 3);
    assert!(fx.client.events().drain(10).is_empty(), "the default minimum is capped silently");
    let first = collect(&engine, 3).await;
    let freed_at = tokio::time::Instant::now();
    ack_all(first).await;
    let next = engine.next_batch(10, Duration::from_secs(5)).await;
    assert_eq!(next.len(), 3);
    assert!(freed_at.elapsed() < Duration::from_millis(20), "three slots are a full batch here");
    ack_all(next).await;
    engine.close(true).await;
    // An explicit minimum above the limit is capped too, with a warning.
    let engine = fx.engine(|c| {
        c.max_in_flight = 3;
        c.min_receive_batch = Some(8);
    });
    let warnings = fx.client.events().drain(10);
    assert!(warnings.iter().any(|e| e.kind == EventKind::ConfigWarning && e.message.contains("min_receive_batch")));
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn max_in_flight_bounds_leases() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..5 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|c| c.max_in_flight = 2);
    let first = collect(&engine, 2).await;
    assert_eq!(first.len(), 2);
    assert!(engine.next_batch(10, Duration::from_millis(500)).await.is_empty());
    assert_eq!(fx.stored().iter().filter(|m| m.in_flight).count(), 2);
    for delivery in first {
        delivery.lease.ack().await.unwrap();
    }
    let next = collect(&engine, 2).await;
    assert_eq!(next.len(), 2);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn settlement_frees_the_in_flight_slot_when_it_starts() {
    let fx = fixture(ClientConfig::default()).await;
    fx.send("a").await;
    fx.send("b").await;
    let engine = fx.engine(|c| {
        c.max_in_flight = 1;
        c.settle.linger = 1.0;
    });
    let first = collect(&engine, 1).await.remove(0);
    let acking = tokio::spawn(async move { first.lease.ack().await });
    // The delete lingers in the settle loop, but the slot is free as soon as the ack started.
    let second = collect_within(&engine, 1, Duration::from_millis(500)).await;
    assert_eq!(second.len(), 1);
    assert!(!acking.is_finished());
    let stats = engine.stats();
    assert_eq!(stats.metrics["settling"], 1);
    assert_eq!(stats.metrics["in_flight"], 2, "a settling message stays leased until the delete completed");
    assert_eq!(stats.leases, 2);
    acking.await.unwrap().unwrap();
    assert_eq!(engine.stats().metrics["settling"], 0);
    second[0].lease.ack().await.unwrap();
    assert_eq!(engine.stats().metrics["in_flight"], 0);
    engine.close(true).await;
    assert!(fx.stored().is_empty());
}

#[tokio::test(start_paused = true)]
async fn settling_backlog_is_bounded() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..3 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|c| {
        c.max_in_flight = 2;
        c.max_settling = Some(1);
        c.settle.linger = 1.0;
    });
    let mut deliveries = collect(&engine, 2).await;
    let second = deliveries.pop().unwrap();
    let first = deliveries.pop().unwrap();
    first.lease.mark_active();
    second.lease.mark_active();
    let first_ack = tokio::spawn(async move { first.lease.ack().await });
    tokio::time::sleep(Duration::from_millis(10)).await;
    let second = Arc::new(second);
    let second_ack = tokio::spawn({
        let second = second.clone();
        async move { second.lease.ack().await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    // The second ack waits for a settling slot and keeps its in-flight slot meanwhile (and its
    // status, so heartbeats still extend it); only the first message's slot was handed back
    // (and refilled with the third message).
    assert_eq!(second.lease.status(), LeaseStatus::Active);
    let stats = engine.stats();
    assert_eq!(stats.metrics["settling"], 1);
    assert_eq!(stats.metrics["in_flight"], 3);
    assert_eq!(stats.available_permits, 0);
    let third = collect(&engine, 1).await.remove(0);
    first_ack.await.unwrap().unwrap();
    second_ack.await.unwrap().unwrap();
    assert_eq!(second.lease.status(), LeaseStatus::Settled);
    third.lease.ack().await.unwrap();
    assert_eq!(engine.stats().metrics["settling"], 0);
    engine.close(true).await;
    assert!(fx.stored().is_empty());
}

/// Acks every delivery concurrently and returns how long the slowest ack took.
async fn ack_all(deliveries: Vec<Delivery>) -> Duration {
    let started = tokio::time::Instant::now();
    let acks = deliveries.into_iter().map(|delivery| async move { delivery.lease.ack().await.unwrap() });
    futures::future::join_all(acks).await;
    started.elapsed()
}

#[tokio::test(start_paused = true)]
async fn acks_within_the_linger_share_one_call() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..10 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|_| {});
    let deliveries = collect(&engine, 10).await;
    let elapsed = ack_all(deliveries).await;
    assert_eq!(engine.stats().metrics["delete_requests"], 1);
    assert!(elapsed < Duration::from_millis(5), "a full batch is sent without lingering ({elapsed:?})");
    engine.close(true).await;
    assert!(fx.stored().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_single_ack_is_sent_after_the_linger() {
    let fx = fixture(ClientConfig::default()).await;
    fx.send("alone").await;
    let engine = fx.engine(|_| {});
    let deliveries = collect(&engine, 1).await;
    let elapsed = ack_all(deliveries).await;
    assert_eq!(engine.stats().metrics["delete_requests"], 1);
    assert!(elapsed >= Duration::from_millis(5) && elapsed < Duration::from_millis(10), "{elapsed:?}");
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_burst_of_acks_is_sent_in_full_batches() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..25 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|c| c.max_in_flight = 25);
    let deliveries = collect(&engine, 25).await;
    ack_all(deliveries).await;
    assert_eq!(engine.stats().metrics["delete_requests"], 3);
    engine.close(true).await;
    assert!(fx.stored().is_empty());
}

#[tokio::test(start_paused = true)]
async fn full_batches_do_not_wait_for_calls_in_flight() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let slow = Arc::new(SlowBatches::new(backend.sqs.clone(), Duration::from_millis(100)));
    backend.sqs = slow.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    for i in 0..20 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|c| c.max_in_flight = 20);
    let mut first = collect(&engine, 20).await;
    let second = first.split_off(10);
    let first = tokio::spawn(ack_all(first));
    tokio::time::sleep(Duration::from_millis(10)).await;
    // The second batch is sent while the first call is still in flight.
    let elapsed = ack_all(second).await;
    assert!(elapsed < Duration::from_millis(150), "{elapsed:?}");
    first.await.unwrap();
    assert_eq!(slow.deletes.take_peak(), 2);
    assert_eq!(engine.stats().metrics["delete_requests"], 2);
    engine.close(true).await;
    assert!(fx.stored().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_partial_batch_waits_for_more_instead_of_going_with_a_full_one() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..20 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|c| {
        c.max_in_flight = 20;
        c.settle.linger = 1.0;
    });
    let mut deliveries = collect(&engine, 20).await;
    let rest = deliveries.split_off(13);
    let started = tokio::time::Instant::now();
    let first = tokio::spawn(ack_all(deliveries));
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(engine.stats().metrics["delete_requests"], 1, "ten went at once, three wait for more");
    ack_all(rest).await;
    first.await.unwrap();
    assert!(started.elapsed() < Duration::from_millis(100), "no batch waited for the linger");
    assert_eq!(engine.stats().metrics["delete_requests"], 2);
    engine.close(true).await;
    assert!(fx.stored().is_empty());
}

#[tokio::test(start_paused = true)]
async fn deletes_and_visibility_changes_use_separate_calls() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..12 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|c| {
        c.max_in_flight = 12;
        c.heartbeat.enabled = false;
    });
    let deliveries = collect(&engine, 12).await;
    let settlements = deliveries.iter().enumerate().map(|(index, delivery)| async move {
        if index % 2 == 0 { delivery.lease.ack().await } else { delivery.lease.nack(Duration::from_secs(60)).await }
    });
    for result in futures::future::join_all(settlements).await {
        result.unwrap();
    }
    let metrics = engine.stats().metrics;
    assert_eq!(metrics["delete_requests"], 1);
    assert_eq!(metrics["visibility_requests"], 1);
    assert_eq!(fx.stored().len(), 6);
    engine.close(false).await;
}

/// Acks `deliveries` the way waiting handlers do: each marked as awaited, the last one with the
/// number of handlers that wait. Returns how long the acks took.
async fn awaited_acks(deliveries: &[Delivery], waiting_handlers: usize) -> Duration {
    let started = tokio::time::Instant::now();
    let acks = deliveries.iter().enumerate().map(|(index, delivery)| {
        let last = index + 1 == deliveries.len();
        delivery.lease.mark_awaited(last.then_some(waiting_handlers));
        delivery.lease.ack()
    });
    for result in futures::future::join_all(acks).await {
        result.unwrap();
    }
    started.elapsed()
}

#[tokio::test(start_paused = true)]
async fn a_batch_every_handler_waits_for_is_sent_at_once() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..6 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|c| c.settle.linger = 1.0);
    let deliveries = collect(&engine, 6).await;
    // Three handlers, all waiting for one of these acks: nothing else can join the batch.
    let elapsed = awaited_acks(&deliveries[..3], 3).await;
    assert!(elapsed < Duration::from_millis(100), "{elapsed:?}");
    assert_eq!(engine.stats().metrics["delete_requests"], 1);
    // Four handlers wait, but one of them waits for a settlement that is not in this batch
    // (sent already): its slot will soon go to a handler that settles more, so the batch waits.
    let elapsed = awaited_acks(&deliveries[3..], 4).await;
    assert!(elapsed >= Duration::from_secs(1), "the batch lingers: {elapsed:?}");
    assert_eq!(engine.stats().metrics["delete_requests"], 2);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn background_acks_are_tracked_until_close() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..3 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|c| c.settle.linger = 1.0);
    let deliveries: Vec<Arc<Delivery>> = collect(&engine, 3).await.into_iter().map(Arc::new).collect();
    for delivery in &deliveries {
        delivery.ack_in_background().unwrap();
    }
    assert!(deliveries[0].ack_in_background().is_err(), "a second settlement is refused");
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(engine.stats().metrics["settling"], 3, "the deletes linger in the settle loop");
    // Closing waits for the background deletes instead of dropping them.
    engine.close(true).await;
    assert_eq!(engine.stats().metrics["messages_acked"], 3);
    assert!(fx.stored().is_empty());
}

#[tokio::test(start_paused = true)]
async fn background_acks_wait_for_a_settling_slot() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..3 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|c| {
        c.max_settling = Some(1);
        c.settle.linger = 0.5;
    });
    let deliveries: Vec<Arc<Delivery>> = collect(&engine, 3).await.into_iter().map(Arc::new).collect();
    let outcomes = Arc::new(parking_lot::Mutex::new(Vec::new()));
    for delivery in &deliveries {
        let outcomes = outcomes.clone();
        delivery.spawn_ack(move |result| outcomes.lock().push(result.is_ok()));
    }
    // One settling slot: the first delete is queued, the others wait (in tracked tasks).
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(engine.stats().metrics["settling"], 1);
    assert!(outcomes.lock().is_empty());
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(*outcomes.lock(), vec![true, true, true]);
    assert_eq!(engine.stats().metrics["delete_requests"], 3);
    engine.close(true).await;
    assert!(fx.stored().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_received_batch_is_handed_out_together() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..7 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|_| {});
    // One receive returned all seven; they arrive in one next_batch call.
    let deliveries = engine.next_batch(10, Duration::from_secs(5)).await;
    assert_eq!(deliveries.len(), 7);
    ack_all(deliveries).await;
    // A smaller max keeps the rest of a batch for the next call.
    for i in 0..4 {
        fx.send(&format!("n{i}")).await;
    }
    let first = engine.next_batch(3, Duration::from_secs(5)).await;
    let second = engine.next_batch(3, Duration::from_millis(1)).await;
    assert_eq!((first.len(), second.len()), (3, 1));
    assert_eq!(engine.stats().metrics["buffered"], 0);
    ack_all(first.into_iter().chain(second).collect()).await;
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn heartbeats_keep_messages_invisible() {
    let fx = fixture(ClientConfig::default()).await;
    fx.send("slow").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 3.0;
        c.heartbeat.interval = Some(1.0);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    tokio::time::sleep(Duration::from_secs(20)).await;
    let stored = fx.stored();
    assert!(stored[0].in_flight);
    assert_eq!(stored[0].receive_count, 1);
    assert!(engine.stats().metrics["lease_extensions"] >= 10);
    assert!(delivery.lease.remaining_visibility() > Duration::ZERO);
    delivery.lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn heartbeats_come_halfway_through_extensions_shorter_than_twice_their_interval() {
    // Each heartbeat extends to 3 s: with an interval of 2 s the next one comes 1.5 s later, so
    // that as much is left as it waited. From the first at 2 s: 3.5, 5, 6.5, 8, 9.5 and 11 s.
    let fx = fixture(ClientConfig::default()).await;
    fx.send("slow").await;
    let start = tokio::time::Instant::now();
    let engine = fx.engine(|c| {
        c.visibility_timeout = 3.0;
        c.heartbeat.interval = Some(2.0);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    tokio::time::sleep_until(start + Duration::from_millis(11_750)).await;
    assert_eq!(engine.stats().metrics["lease_extensions"], 7);
    let stored = fx.stored();
    assert!(stored[0].in_flight);
    assert_eq!(stored[0].receive_count, 1);
    delivery.lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_stuck_extension_call_does_not_stall_heartbeats() {
    // The first ChangeMessageVisibilityBatch never answers (the SDK has no read timeout by default):
    // the heartbeat gives up on it and extends the lease again instead of waiting forever.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    backend.sqs = std::sync::Arc::new(StuckVisibility::new(backend.sqs.clone(), 1));
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.send("slow").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 3.0;
        c.heartbeat.interval = Some(1.0);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    tokio::time::sleep(Duration::from_secs(20)).await;
    let stored = fx.stored();
    assert!(stored[0].in_flight);
    assert_eq!(stored[0].receive_count, 1, "the message became visible while its lease was held");
    let metrics = engine.stats().metrics;
    assert!(metrics["lease_extension_failures"] >= 1);
    assert!(metrics["lease_extensions"] >= 10);
    delivery.lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_stuck_extension_call_is_given_up_after_half_the_heartbeat_interval() {
    // The heartbeat at 4 s gives up on its call at 6 s and extends the lease at the next tick, well
    // before the 9 s of visibility run out.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    backend.sqs = Arc::new(StuckVisibility::new(backend.sqs.clone(), 1));
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.client.events().set_enabled(&[EventKind::LeaseExtensionFailed]);
    fx.send("stuck").await;
    let start = tokio::time::Instant::now();
    let engine = fx.engine(|c| {
        c.visibility_timeout = 9.0;
        c.heartbeat.interval = Some(4.0);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    tokio::time::sleep_until(start + Duration::from_millis(8500)).await;
    let metrics = engine.stats().metrics;
    assert_eq!(metrics["lease_extension_failures"], 1, "{metrics:?}");
    assert_eq!(metrics["lease_extensions"], 1, "{metrics:?}");
    let events = fx.client.events().drain(10);
    assert_eq!(events.len(), 1, "{events:?}");
    let error = events[0].error.as_ref().unwrap();
    assert!(error.message.contains("within 2.0 s"), "{error:?}");
    tokio::time::sleep_until(start + Duration::from_secs(15)).await;
    let stored = fx.stored();
    assert!(stored[0].in_flight);
    assert_eq!(stored[0].receive_count, 1);
    assert_eq!(engine.stats().metrics["leases_lapsed"], 0);
    delivery.lease.ack().await.unwrap();
    engine.close(true).await;
}

#[test]
fn failed_extensions_back_off_unless_retrying_soon_may_help() {
    let interval = Duration::from_secs(10);
    let aws = |kind| Error::from(AwsError::new("sqs", "ChangeMessageVisibilityBatch", kind, "failed"));
    let delays =
        |error: &Error| (1..=7).map(|n| heartbeat::retry_delay(error, n, interval).as_secs()).collect::<Vec<_>>();
    for kind in [AwsErrorKind::AccessDenied, AwsErrorKind::NotFound, AwsErrorKind::Throttling, AwsErrorKind::Kms] {
        assert_eq!(delays(&aws(kind)), [1, 2, 4, 8, 10, 10, 10], "{kind:?}");
    }
    assert_eq!(delays(&aws(AwsErrorKind::Transient)), [1; 7]);
    assert_eq!(delays(&Error::Timeout("stuck".into())), [0; 7]);
    // Failures without end do not overflow; a short interval still waits a second.
    assert_eq!(heartbeat::retry_delay(&aws(AwsErrorKind::AccessDenied), u32::MAX, interval), interval);
    let short = Duration::from_millis(300);
    assert_eq!(heartbeat::retry_delay(&aws(AwsErrorKind::AccessDenied), 5, short), Duration::from_secs(1));
}

/// A consumer that received one message for five seconds, from an SQS that takes `passing` changes of its visibility and
/// throttles the others.
async fn throttled_changes(passing: usize) -> (Arc<FailingVisibility>, ConsumerEngine, Delivery) {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let throttled = Arc::new(
        FailingVisibility::new(backend.sqs.clone())
            .with_error(AwsErrorKind::Throttling, "ThrottlingException")
            .passing_calls(passing),
    );
    backend.sqs = throttled.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.send("one").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 5.0;
        c.heartbeat.enabled = false;
        c.max_in_flight = 1;
        c.settle.retry.max_attempts = 3;
    });
    let delivery = collect(&engine, 1).await.remove(0);
    (throttled, engine, delivery)
}

#[tokio::test(start_paused = true)]
async fn a_change_of_a_message_that_is_visible_again_is_not_sent() {
    for (waited, expected) in [(0, 3), (6, 0)] {
        for how in ["retry", "left", "dropped", "closed"] {
            let (throttled, engine, delivery) = throttled_changes(0).await;
            tokio::time::sleep(Duration::from_secs(waited)).await;
            match how {
                "retry" => drop(delivery.lease.nack(Duration::ZERO).await.unwrap_err()),
                "left" => {
                    delivery.lease.leave();
                    delivery.lease.nack(Duration::ZERO).await.unwrap_err();
                }
                "dropped" => {
                    drop(delivery);
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
                _ => {
                    engine.close(true).await;
                    drop(delivery);
                }
            }
            assert_eq!(throttled.calls.load(Ordering::SeqCst), expected, "{how} after {waited} s");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_message_handed_back_too_late_is_left_to_the_consumer_that_has_it() {
    // A standard queue takes the earlier receipt handle, and would hand the message to a third.
    for how in ["retry", "requeue", "release", "left", "dropped", "closed", "in time"] {
        let fx = fixture(ClientConfig::default()).await;
        fx.send("slow").await;
        let engine = |fx: &Fixture| {
            fx.engine(|c| {
                c.visibility_timeout = 5.0;
                c.heartbeat.enabled = false;
                c.max_in_flight = 1;
            })
        };
        let first = engine(&fx);
        let slow = collect(&first, 1).await.remove(0);
        first.pause();
        if how == "in time" {
            slow.lease.nack(Duration::ZERO).await.unwrap();
        }
        let second = engine(&fx);
        let held = collect(&second, 1).await.remove(0);
        assert_eq!(held.lease.message().system.approximate_receive_count, 2);
        let failures = match how {
            "retry" => {
                let error = slow.lease.nack(Duration::ZERO).await.unwrap_err();
                assert!(matches!(&error, Error::Lease(text) if text.contains("another consumer")), "{error:?}");
                "retry_failures"
            }
            "requeue" => {
                let error = slow.lease.requeue(None, 1, None).await.unwrap_err();
                assert!(matches!(&error, Error::Lease(text) if text.contains("another consumer")), "{error:?}");
                "requeue_failures"
            }
            "release" => {
                slow.lease.release().await.unwrap_err();
                "release_failures"
            }
            "left" => {
                slow.lease.leave();
                slow.lease.nack(Duration::ZERO).await.unwrap_err();
                "retry_failures"
            }
            "dropped" => {
                drop(slow);
                "release_failures"
            }
            "closed" => {
                first.close(true).await;
                "release_failures"
            }
            _ => "",
        };
        let third = engine(&fx);
        assert!(collect_within(&third, 1, Duration::from_secs(3)).await.is_empty(), "{how}: a third consumer has it");
        if !failures.is_empty() {
            assert_eq!(first.stats().metrics[failures], 1, "{how}");
        }
        held.lease.ack().await.unwrap();
        assert!(fx.stored().is_empty(), "{how}");
        for engine in [first, second, third] {
            engine.close(true).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_heartbeat_that_arrives_after_the_visibility_ran_out_tells_of_another_consumer() {
    // The extensions fail for a while, and the one sent just before the message becomes visible is applied after that.
    // SQS takes it, though a second consumer has the message by then.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let direct = Client::with_backend(broker.backend(), ClientConfig::default()).unwrap();
    let failing = FailingVisibility::new(backend.sqs.clone())
        .with_error(AwsErrorKind::Throttling, "ThrottlingException")
        .until(Instant::now() + Duration::from_secs(9));
    let slow = SlowSettlements::new(Arc::new(failing), Duration::from_millis(2400)).only(Operation::ChangeVisibility);
    backend.sqs = Arc::new(slow);
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let slow = Fixture { broker: broker.clone(), client, url: url.clone() };
    let quick = Fixture { broker, client: direct, url };
    slow.send("one").await;
    let engine = |fx: &Fixture, interval: f64| {
        fx.engine(|c| {
            c.visibility_timeout = 10.0;
            c.heartbeat.interval = Some(interval);
            c.max_in_flight = 1;
        })
    };
    let first = engine(&slow, 5.0);
    let held = collect(&first, 1).await.remove(0);
    first.pause();
    let second = engine(&quick, 3.0);
    let taken = collect_within(&second, 1, Duration::from_secs(12)).await.remove(0);
    assert_eq!(taken.lease.message().system.approximate_receive_count, 2);
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(first.stats().metrics["lease_extensions"], 1);
    held.lease.nack(Duration::ZERO).await.unwrap();
    let third = engine(&quick, 3.0);
    assert!(collect_within(&third, 1, Duration::from_secs(5)).await.is_empty(), "a third consumer has it");
    taken.lease.ack().await.unwrap();
    for engine in [first, second, third] {
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_message_whose_last_extension_is_uncertain_goes_back_after_a_visibility_timeout() {
    // The extension failed but may have been made, or has no answer yet: the message is neither left hidden until it
    // ends nor handed to a third consumer.
    for (failed, leave_first) in [(true, true), (true, false), (false, true), (false, false)] {
        let (_, engine, delivery) = throttled_changes(9).await;
        engine.pause();
        tokio::time::sleep(Duration::from_secs(4)).await;
        let lease = &delivery.lease;
        {
            let mut leases = engine.inner.leases.lock();
            let entry = leases.get_mut(&lease.id).unwrap();
            entry.unsure = failed;
            entry.extending = (!failed).then(CancellationToken::new);
        }
        assert!(!lease.hand_back().is_shared(), "it is not visible yet");
        if leave_first {
            lease.leave();
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        lease.leave();
        let message = lease.hand_back();
        assert!(message.is_shared(), "failed: {failed}, left first: {leave_first}");
        assert_eq!(engine.inner.given_up_at(message), None);
        assert_eq!(engine.inner.hidden_for(Duration::ZERO, message), Duration::from_secs(5));
        lease.requeue(None, 1, None).await.unwrap_err();
    }
}

#[tokio::test(start_paused = true)]
async fn a_requeue_waits_for_an_extension_that_is_overdue() {
    for (fifo, extended, copied) in [(true, true, true), (true, false, false), (false, false, false)] {
        let fx =
            if fifo { fifo_fixture(ClientConfig::default()).await } else { fixture(ClientConfig::default()).await };
        fx.send("slow").await;
        let engine = fx.engine(|c| {
            c.visibility_timeout = 5.0;
            c.heartbeat.enabled = false;
        });
        let delivery = collect(&engine, 1).await.remove(0);
        engine.pause();
        let (id, answered) = (delivery.lease.id, CancellationToken::new());
        engine.inner.leases.lock().get_mut(&id).unwrap().extending = Some(answered.clone());
        if extended {
            let handle = delivery.lease.message().receipt_handle.clone();
            let change = crate::backend::VisibilityChange { receipt_handle: handle, timeout: Duration::from_secs(60) };
            fx.client.backend().sqs.change_visibility_batch(&fx.url, vec![change]).await.unwrap();
        }
        tokio::time::sleep(Duration::from_secs(6)).await;
        let requeue = async { delivery.lease.requeue(None, 1, None).await };
        let answer = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let mut leases = engine.inner.leases.lock();
            let entry = leases.get_mut(&id).unwrap();
            entry.extending = None;
            if extended {
                let started = entry.received_at;
                entry.extended(started, Duration::from_secs(60), started);
            }
            answered.cancel();
        };
        let (result, ()) = tokio::join!(requeue, answer);
        assert_eq!(result.is_ok(), copied, "fifo: {fifo}, extended: {extended}: {result:?}");
        assert_eq!(fx.stored().len(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn an_extension_that_failed_without_an_answer_leaves_its_lease_unsure() {
    for (kind, unsure) in [(AwsErrorKind::Transient, true), (AwsErrorKind::Throttling, false)] {
        let broker = MemoryBroker::new("us-east-1", "000000000000");
        let mut backend = broker.backend();
        backend.sqs = Arc::new(FailingVisibility::new(backend.sqs.clone()).with_error(kind, "Failed"));
        let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
        let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
        let fx = Fixture { broker, client, url };
        fx.send("one").await;
        let engine = fx.engine(|c| {
            c.visibility_timeout = 6.0;
            c.heartbeat.interval = Some(2.0);
        });
        let delivery = collect(&engine, 1).await.remove(0);
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(engine.inner.leases.lock().get(&delivery.lease.id).unwrap().unsure, unsure, "{kind:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_fifo_message_requeued_too_late_gets_no_copy() {
    // SQS would take the copy and refuse the delete: the message would be there twice.
    let fx = fifo_fixture(ClientConfig::default()).await;
    fx.send("slow").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 5.0;
        c.heartbeat.enabled = false;
    });
    let delivery = collect(&engine, 1).await.remove(0);
    engine.pause();
    tokio::time::sleep(Duration::from_secs(6)).await;
    delivery.lease.requeue(None, 1, None).await.unwrap_err();
    assert_eq!(fx.stored().len(), 1);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_message_extended_after_it_was_visible_stays_hidden_for_a_visibility_timeout() {
    // Another consumer may have received it in between, and the extension went to its lease. Alone, the message is not
    // to wait for the end of the extension.
    for how in ["retry", "left", "release", "dropped", "closed", "requeue"] {
        let (_, engine, delivery) = throttled_changes(9).await;
        engine.pause();
        let (client, queue) = (engine.inner.client.clone(), engine.inner.settings.queue_url.clone());
        tokio::time::sleep(Duration::from_secs(6)).await;
        if how == "left" {
            delivery.lease.leave();
        }
        delivery.lease.extend(Duration::from_secs(600)).await.unwrap();
        let handed_back = Instant::now();
        let hidden = match how {
            "retry" | "left" => {
                delivery.lease.nack(Duration::ZERO).await.unwrap();
                5
            }
            "release" => {
                delivery.lease.release().await.unwrap();
                5
            }
            "requeue" => {
                delivery.lease.requeue(None, 1, None).await.unwrap_err();
                600
            }
            "dropped" => {
                drop(delivery);
                tokio::time::sleep(Duration::from_secs(1)).await;
                5
            }
            _ => {
                engine.close(true).await;
                5
            }
        };
        let other = ConsumerEngine::new(&client, ConsumerConfig::new(queue)).unwrap();
        other.start().unwrap();
        assert_eq!(collect_within(&other, 1, Duration::from_secs(700)).await.len(), 1);
        let waited = handed_back.elapsed().as_secs_f64();
        assert!((waited - f64::from(hidden)).abs() < 1.5, "{how}: {waited} s");
    }
}

#[tokio::test(start_paused = true)]
async fn an_extension_of_a_message_that_was_left_tells_when_it_is_visible_again() {
    for (extended, waited, expected) in [(30, 6, 3), (1, 3, 0)] {
        let (throttled, _engine, delivery) = throttled_changes(1).await;
        delivery.lease.leave();
        delivery.lease.extend(Duration::from_secs(extended)).await.unwrap();
        tokio::time::sleep(Duration::from_secs(waited)).await;
        delivery.lease.nack(Duration::ZERO).await.unwrap_err();
        assert_eq!(throttled.calls.load(Ordering::SeqCst) - 1, expected, "extended by {extended} s");
    }
}

#[tokio::test(start_paused = true)]
async fn denied_extensions_back_off_and_are_reported_once_a_minute() {
    // A policy without sqs:ChangeMessageVisibility: retrying every second would make two calls and
    // a warning a second for these 20 leases until their visibility runs out.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let denied = Arc::new(FailingVisibility::new(backend.sqs.clone()));
    backend.sqs = denied.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.client.events().set_enabled(&[EventKind::LeaseExtensionFailed, EventKind::ConfigWarning]);
    for i in 0..20 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|c| {
        c.visibility_timeout = 60.0;
        c.heartbeat.interval = Some(10.0);
        c.max_in_flight = 20;
    });
    let deliveries = collect(&engine, 20).await;
    assert_eq!(deliveries.len(), 20);
    tokio::time::sleep(Duration::from_secs(40)).await;
    // Rounds at about 10, 11, 13, 17, 25 and 35 s (backing off from 1 s to the interval), each
    // with two calls of ten.
    let calls = denied.calls.load(std::sync::atomic::Ordering::SeqCst);
    assert!((10..=14).contains(&calls), "{calls} calls");
    let events = fx.client.events().drain(100);
    let failed: Vec<_> = events.iter().filter(|e| e.kind == EventKind::LeaseExtensionFailed).collect();
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert_eq!(failed[0].fields.get("messages"), Some(&FieldValue::from(20usize)));
    assert_eq!(failed[0].error.as_ref().unwrap().code.as_deref(), Some("AccessDenied"));
    let warnings: Vec<_> = events.iter().filter(|e| e.kind == EventKind::ConfigWarning).collect();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(warnings[0].message.contains("sqs:ChangeMessageVisibility"));
    assert_eq!(engine.stats().metrics["lease_extension_failures"], i64::try_from(calls * 10).unwrap());
    assert_eq!(engine.stats().metrics["leases_lapsed"], 0, "60 s of visibility were not used up");
    ack_all(deliveries).await;
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn failed_extensions_of_one_lease_back_off_and_name_its_message() {
    // Whether the whole call fails or only the lease's entry: retries back off from 1 s to the
    // interval (calls at 10, 11, 13, 17, 25 and 35 s), and the event names the message.
    for entries in [false, true] {
        let broker = MemoryBroker::new("us-east-1", "000000000000");
        let mut backend = broker.backend();
        let mut denied = FailingVisibility::new(backend.sqs.clone());
        if entries {
            denied = denied.failing_entries();
        }
        let denied = Arc::new(denied);
        backend.sqs = denied.clone();
        let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
        let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
        let fx = Fixture { broker, client, url };
        fx.client.events().set_enabled(&[EventKind::LeaseExtensionFailed]);
        fx.send("denied").await;
        let engine = fx.engine(|c| {
            c.visibility_timeout = 60.0;
            c.heartbeat.interval = Some(10.0);
        });
        let delivery = collect(&engine, 1).await.remove(0);
        tokio::time::sleep(Duration::from_secs(40)).await;
        assert_eq!(denied.calls.load(Ordering::SeqCst), 6, "entries: {entries}");
        let events = fx.client.events().drain(100);
        assert_eq!(events.len(), 1, "entries: {entries}: {events:?}");
        let message_id = delivery.lease.message().message_id.as_str();
        assert_eq!(events[0].message, "failed to extend the visibility of a message; retrying");
        assert_eq!(events[0].fields.get("messages"), Some(&FieldValue::from(1usize)));
        assert_eq!(events[0].fields.get("sqs_message_id"), Some(&FieldValue::from(message_id)), "entries: {entries}");
        delivery.lease.ack().await.unwrap();
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_lease_whose_visibility_ran_out_while_extensions_failed_is_reported_once() {
    // Extensions fail for 5 s, past the 3 s of visibility: another consumer may have received the
    // message meanwhile, which a standard queue does not tell (it keeps accepting the handle).
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let start = tokio::time::Instant::now();
    let failing = Arc::new(
        FailingVisibility::new(backend.sqs.clone())
            .with_error(AwsErrorKind::Transient, "InternalError")
            .until(start + Duration::from_secs(5)),
    );
    backend.sqs = failing.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.client.events().set_enabled(&[EventKind::LeaseLapsed]);
    fx.send("slow").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 3.0;
        c.heartbeat.interval = Some(1.0);
        c.max_in_flight = 1;
    });
    let delivery = collect(&engine, 1).await.remove(0);
    tokio::time::sleep(Duration::from_secs(10)).await;
    let metrics = engine.stats().metrics;
    assert_eq!(metrics["leases_lapsed"], 1);
    assert!(metrics["lease_extension_failures"] >= 3, "{metrics:?}");
    // Heartbeats went on, and extend the lease again since the outage ended.
    assert!(metrics["lease_extensions"] >= 3, "{metrics:?}");
    assert_eq!(delivery.lease.status(), LeaseStatus::Buffered);
    assert!(delivery.lease.remaining_visibility() > Duration::ZERO);
    let events = fx.client.events().drain(10);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].kind, EventKind::LeaseLapsed);
    assert!(!events[0].message.contains("heartbeat=False"), "{events:?}");
    assert_eq!(
        events[0].fields.get("sqs_message_id"),
        Some(&FieldValue::from(delivery.lease.message().message_id.as_str()))
    );
    // Its settlement does not report it again.
    delivery.lease.ack().await.unwrap();
    assert_eq!(engine.stats().metrics["leases_lapsed"], 1);
    assert!(fx.client.events().drain(10).is_empty());
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_settlement_after_the_visibility_ran_out_reports_a_lapse() {
    // Without heartbeats, the visibility timeout is all a handler has: an ack after it ran out
    // succeeds on a standard queue, but the message may have been received again meanwhile.
    let fx = fixture(ClientConfig::default()).await;
    fx.client.events().set_enabled(&[EventKind::LeaseLapsed]);
    fx.send("in time").await;
    fx.send("late").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 2.0;
        c.heartbeat.enabled = false;
        c.max_in_flight = 2;
    });
    let mut deliveries = collect(&engine, 2).await;
    let late = deliveries.pop().unwrap();
    let in_time = deliveries.pop().unwrap();
    in_time.lease.ack().await.unwrap();
    assert_eq!(engine.stats().metrics["leases_lapsed"], 0);
    tokio::time::sleep(Duration::from_secs(3)).await;
    late.lease.ack().await.unwrap();
    assert_eq!(engine.stats().metrics["leases_lapsed"], 1);
    let events = fx.client.events().drain(10);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].kind, EventKind::LeaseLapsed);
    let Some(FieldValue::Float(overdue)) = events[0].fields.get("overdue_seconds") else {
        panic!("{events:?}");
    };
    assert!((0.5..=1.5).contains(overdue), "{overdue}");
    assert!(events[0].message.contains("heartbeat=False"), "{events:?}");
    assert!(events[0].message.contains("it had 2 s"), "{events:?}");
    assert_eq!(events[0].fields.get("visibility_seconds"), Some(&FieldValue::Float(2.0)));
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_settlement_just_as_the_visibility_runs_out_reports_a_lapse() {
    // The message is visible again from the moment its visibility timeout ends.
    let fx = fixture(ClientConfig::default()).await;
    fx.client.events().set_enabled(&[EventKind::LeaseLapsed]);
    fx.send("on-time").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 2.0;
        c.heartbeat.enabled = false;
    });
    let delivery = collect(&engine, 1).await.remove(0);
    let visible_at = tokio::time::Instant::now() + delivery.lease.remaining_visibility();
    tokio::time::sleep_until(visible_at).await;
    assert_eq!(tokio::time::Instant::now(), visible_at);
    delivery.lease.ack().await.unwrap();
    assert_eq!(engine.stats().metrics["leases_lapsed"], 1);
    let events = fx.client.events().drain(10);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].fields.get("overdue_seconds"), Some(&FieldValue::Float(0.0)));
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn throttled_extensions_back_off() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let throttled = Arc::new(
        FailingVisibility::new(backend.sqs.clone()).with_error(AwsErrorKind::Throttling, "ThrottlingException"),
    );
    backend.sqs = throttled.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.client.events().set_enabled(&[EventKind::ConfigWarning]);
    fx.send("slow").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 60.0;
        c.heartbeat.interval = Some(10.0);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    tokio::time::sleep(Duration::from_secs(30)).await;
    let calls = throttled.calls.load(std::sync::atomic::Ordering::SeqCst);
    assert!((5..=6).contains(&calls), "{calls} calls");
    assert!(fx.client.events().drain(10).is_empty(), "throttling is not a configuration problem");
    delivery.lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn an_extension_refused_for_another_reason_than_an_invalid_receipt_handle_is_retried() {
    // The call answers, failing the lease's entry with an internal error: only an invalid receipt
    // handle means that the lease was lost (on a FIFO queue, where SQS tells).
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    backend.sqs = Arc::new(
        FailingVisibility::new(backend.sqs.clone())
            .with_error(AwsErrorKind::Transient, "InternalError")
            .failing_entries()
            .failing_calls(1),
    );
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let fifo = StringMap::from([("FifoQueue".to_string(), "true".to_string())]);
    let url = client.backend().sqs.create_queue("work.fifo", &fifo, &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.client.events().set_enabled(&[EventKind::LeaseExtensionFailed, EventKind::LeaseLost]);
    fx.send("refused-once").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 3.0;
        c.heartbeat.interval = Some(1.0);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(delivery.lease.status(), LeaseStatus::Buffered);
    let metrics = engine.stats().metrics;
    assert_eq!(metrics["leases_lost"], 0, "{metrics:?}");
    assert_eq!(metrics["lease_extension_failures"], 1, "{metrics:?}");
    assert!(metrics["lease_extensions"] >= 3, "{metrics:?}");
    let events = fx.client.events().drain(10);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].kind, EventKind::LeaseExtensionFailed);
    assert_eq!(events[0].error.as_ref().unwrap().code.as_deref(), Some("InternalError"));
    let stored = fx.stored();
    assert!(stored[0].in_flight);
    assert_eq!(stored[0].receive_count, 1);
    delivery.lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_slow_extension_call_does_not_delay_other_leases() {
    // The first lease's extension call hangs until it times out (10 s); the second lease comes due
    // meanwhile, with 5 s of visibility left, and is extended on time.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    backend.sqs = Arc::new(StuckVisibility::new(backend.sqs.clone(), 1));
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.send("first").await;
    let start = tokio::time::Instant::now();
    let engine = fx.engine(|c| {
        c.visibility_timeout = 30.0;
        c.heartbeat.interval = Some(25.0);
    });
    let first = collect(&engine, 1).await.remove(0);
    tokio::time::sleep(Duration::from_secs(3)).await;
    fx.send("second").await;
    let second = collect(&engine, 1).await.remove(0);
    // The first extension started at 25 s and hangs until 35 s; the second lease was due at 28 s.
    tokio::time::sleep_until(start + Duration::from_secs(31)).await;
    let remaining = second.lease.remaining_visibility();
    assert!(remaining > Duration::from_secs(20), "the second lease was not extended: {remaining:?}");
    ack_all(vec![first, second]).await;
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_heartbeat_interval_above_half_the_visibility_is_warned_about() {
    let fx = fixture(ClientConfig::default()).await;
    fx.client.events().set_enabled(&[EventKind::ConfigWarning]);
    let engine = fx.engine(|c| {
        c.visibility_timeout = 30.0;
        c.heartbeat.interval = Some(15.0);
    });
    assert!(fx.client.events().drain(10).is_empty(), "half the visibility is fine");
    engine.close(true).await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 30.0;
        c.heartbeat.interval = Some(20.0);
    });
    let warnings = fx.client.events().drain(10);
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].message.contains("heartbeat interval (20.0 s)"), "{}", warnings[0].message);
    engine.close(true).await;
    // extend_by counts as well.
    let engine = fx.engine(|c| {
        c.visibility_timeout = 30.0;
        c.heartbeat.interval = Some(10.0);
        c.heartbeat.extend_by = Some(15.0);
    });
    assert_eq!(fx.client.events().drain(10).len(), 1);
    engine.close(true).await;
}

/// A fixture whose first visibility change (a heartbeat extension) takes `delay` and still applies.
async fn slow_extension_fixture(delay: Duration) -> (Fixture, Arc<StuckVisibility>) {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let slow = Arc::new(StuckVisibility::slow(backend.sqs.clone(), 1, delay));
    backend.sqs = slow.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    (Fixture { broker, client, url }, slow)
}

async fn until_extension_in_flight(slow: &StuckVisibility) {
    while slow.started.load(std::sync::atomic::Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_retry_is_not_overridden_by_a_heartbeat_in_flight() {
    // The retry did not wait for the extension call in flight: reaching SQS after it, the extension
    // hid the message for another visibility timeout (30 s) instead of the retry's 2 s.
    let (fx, slow) = slow_extension_fixture(Duration::from_millis(400)).await;
    fx.send("retried").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 30.0;
        c.heartbeat.interval = Some(1.0);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    until_extension_in_flight(&slow).await;
    delivery.lease.nack(Duration::from_secs(2)).await.unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    let stored = fx.stored();
    // Visible after the retry's delay: received again by the engine.
    assert!(!stored[0].in_flight || stored[0].receive_count == 2, "still hidden by the extension");
    assert!(engine.stats().metrics["lease_extensions"] >= 1);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn releases_are_not_overridden_by_a_heartbeat_in_flight() {
    // A dropped delivery and the releases of close() wait for the extension in flight, and are
    // still released. (An extension that arrives after a release to visibility 0 fails, the message
    // being visible; one that arrives after a release kept hidden during shutdown, see
    // `visibility_floor`, would hide it again.)
    for close in [false, true] {
        let (fx, slow) = slow_extension_fixture(Duration::from_millis(400)).await;
        fx.send("released").await;
        let engine = fx.engine(|c| {
            c.visibility_timeout = 30.0;
            c.heartbeat.interval = Some(1.0);
        });
        let delivery = collect(&engine, 1).await.remove(0);
        until_extension_in_flight(&slow).await;
        if close {
            delivery.lease.mark_active();
            std::mem::forget(delivery); // still unsettled when the engine closes
            engine.close(true).await;
        } else {
            drop(delivery);
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        let stored = fx.stored();
        assert!(!stored[0].in_flight || stored[0].receive_count == 2, "still hidden (close: {close})");
        if !close {
            engine.close(true).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_release_after_an_extension_in_flight_is_tried_for_as_long_as_that_hides_the_message() {
    // The extension ends at 9.9 s and hides the message until 38 s, rather than until 10 s.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let throttled = Arc::new(
        FailingVisibility::new(backend.sqs.clone())
            .with_error(AwsErrorKind::Throttling, "ThrottlingException")
            .passing_calls(1),
    );
    let slow = Arc::new(StuckVisibility::slow(throttled.clone(), 1, Duration::from_millis(1900)));
    backend.sqs = slow.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.send("released").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 10.0;
        c.heartbeat.interval = Some(8.0);
        c.heartbeat.extend_by = Some(30.0);
        c.max_in_flight = 1;
        c.settle.retry.max_attempts = 6;
    });
    let delivery = collect(&engine, 1).await.remove(0);
    until_extension_in_flight(&slow).await;
    delivery.lease.mark_active();
    std::mem::forget(delivery); // still unsettled when the engine closes
    engine.close(true).await;
    assert_eq!(throttled.calls.load(Ordering::SeqCst), 1 + 6);
}

#[tokio::test(start_paused = true)]
async fn a_lease_dropped_while_stopping_waits_for_the_extension_in_flight() {
    // A stop that aborted a long poll keeps released messages hidden until the poll is over (see
    // `visibility_floor`): an extension that reached SQS after the release of a dropped lease
    // would hide the message for another 30 s instead.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    backend.orphaned_polls = true;
    let slow = Arc::new(StuckVisibility::slow(backend.sqs.clone(), 1, Duration::from_millis(400)));
    backend.sqs = slow.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.send("dropped").await;
    let start = tokio::time::Instant::now();
    let engine = fx.engine(|c| {
        c.wait_time = 20.0;
        c.min_receive_batch = Some(1);
        c.visibility_timeout = 30.0;
        c.heartbeat.interval = Some(1.0);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    until_extension_in_flight(&slow).await;
    // The long poll that started after the receive is aborted: released messages stay hidden
    // until about 20 s.
    engine.stop_receiving(true).await;
    drop(delivery);
    tokio::time::sleep_until(start + Duration::from_secs(19)).await;
    assert!(fx.stored()[0].in_flight, "released into the window of the aborted poll");
    tokio::time::sleep_until(start + Duration::from_secs(25)).await;
    assert!(!fx.stored()[0].in_flight, "hidden again by the extension that ended after the release");
    assert_eq!(engine.stats().metrics["messages_released"], 1);
    engine.close(true).await;
}

/// A fixture whose deletes and `SendMessage` calls take 20 s (see [`SlowSettlements`]; applied at
/// once and answered late if `answer_late`), on a FIFO queue if `fifo`, with a dead-letter queue.
async fn slow_settlement_fixture(fifo: bool, answer_late: bool) -> (Fixture, Arc<SlowSettlements>, String) {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let mut slow = SlowSettlements::new(backend.sqs.clone(), Duration::from_secs(20));
    if answer_late {
        slow = slow.answering_late();
    }
    let slow = Arc::new(slow);
    backend.sqs = slow.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let mut attributes = StringMap::new();
    if fifo {
        attributes.insert("FifoQueue".to_string(), "true".to_string());
    }
    let suffix = if fifo { ".fifo" } else { "" };
    let sqs = &client.backend().sqs;
    let url = sqs.create_queue(&format!("work{suffix}"), &attributes, &StringMap::new()).await.unwrap();
    let dlq = sqs.create_queue(&format!("work-dlq{suffix}"), &attributes, &StringMap::new()).await.unwrap();
    (Fixture { broker, client, url }, slow, dlq)
}

/// Starts settling `delivery` as the Python consumer does, tracked by the engine.
fn settle_tracked(delivery: Delivery, settlement: Settlement) {
    delivery.lease.mark_active();
    let settle = move |delivery: Arc<Delivery>| async move {
        let lease = &delivery.lease;
        match settlement {
            Settlement::Ack => lease.ack().await,
            Settlement::DeadLetter => lease.dead_letter("handler failed", &BTreeMap::new()).await,
            Settlement::Requeue => lease.requeue(None, 1, None).await,
            Settlement::Retry => lease.nack(Duration::from_secs(1)).await,
        }
    };
    Arc::new(delivery).spawn_settlement(settle, |_| {});
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Settlement {
    Ack,
    DeadLetter,
    Requeue,
    Retry,
}

#[tokio::test(start_paused = true)]
async fn a_message_settled_after_its_consumer_closed_gets_no_copy() {
    // A handler that outlives the stop: the original can no longer be deleted, and may be another consumer's by now.
    for settlement in [Settlement::Requeue, Settlement::DeadLetter, Settlement::Retry] {
        for (release, during, left) in
            [(true, false, false), (false, false, false), (true, true, false), (true, false, true)]
        {
            let case = format!("{settlement:?}, released: {release}, during the close: {during}, left: {left}");
            let mut fx = fixture(ClientConfig::default()).await;
            let mut backend = fx.broker.backend();
            let slow = SlowSettlements::new(backend.sqs.clone(), Duration::from_secs(3));
            backend.sqs = Arc::new(slow.only(Operation::ChangeVisibility));
            fx.client = Client::with_backend(backend, ClientConfig::default()).unwrap();
            let sqs = &fx.client.backend().sqs;
            let dlq = sqs.create_queue("dlq", &StringMap::new(), &StringMap::new()).await.unwrap();
            fx.send("late").await;
            let engine = fx.engine(|c| c.dead_letter_queue_url = Some(dlq.clone()));
            let delivery = collect(&engine, 1).await.remove(0);
            delivery.lease.mark_active();
            if left {
                delivery.lease.leave();
            }
            engine.stop_receiving(true).await;
            let settle = async {
                if during {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                match settlement {
                    Settlement::Requeue => delivery.lease.requeue(None, 1, None).await,
                    Settlement::DeadLetter => delivery.lease.dead_letter("failed", &BTreeMap::new()).await,
                    _ => delivery.lease.nack(Duration::from_secs(60)).await,
                }
            };
            let result = if during {
                tokio::join!(engine.close(release), settle).1
            } else {
                engine.close(release).await;
                settle.await
            };
            assert!(matches!(result, Err(Error::Shutdown(_))), "{case}: {result:?}");
            assert_eq!(fx.stored().len(), 1, "{case}");
            assert!(fx.broker.queue_messages(&dlq).unwrap().is_empty(), "{case}");
            let metrics = engine.stats().metrics;
            assert_eq!(metrics["messages_released"], i64::from(release && !left), "{case}");
            assert_eq!(metrics["messages_retried"], 0, "{case}");
            assert_eq!(metrics["in_flight"], 0, "{case}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn closing_waits_for_a_requeue_that_began_meanwhile() {
    // Its copy is under way when the rest is released: without the delete, the message would be there twice.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let releases = SlowSettlements::new(backend.sqs.clone(), Duration::from_secs(3)).only(Operation::ChangeVisibility);
    backend.sqs = Arc::new(SlowSettlements::new(Arc::new(releases), Duration::from_secs(5)).only(Operation::Send));
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.send("requeued").await;
    let engine = fx.engine(|_| {});
    let delivery = collect(&engine, 1).await.remove(0);
    fx.send("waiting").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    engine.stop_receiving(true).await;
    let requeue = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        settle_tracked(delivery, Settlement::Requeue);
    };
    tokio::join!(engine.close(true), requeue);
    let mut bodies: Vec<_> = fx.stored().into_iter().map(|message| message.body).collect();
    bodies.sort();
    assert_eq!(bodies, ["requeued", "waiting"]);
    assert_eq!(engine.stats().metrics["messages_requeued"], 1);
}

#[tokio::test(start_paused = true)]
async fn closing_waits_briefly_for_a_slow_call_and_still_makes_those_after_it() {
    // One message is being settled and another one is in a handler, while SQS takes long to answer one kind of call,
    // or never does, and the others at once.
    for settlement in [Settlement::Ack, Settlement::DeadLetter, Settlement::Requeue, Settlement::Retry] {
        for slow in [Operation::Delete, Operation::Send, Operation::ChangeVisibility] {
            // Within the grace, after it, and never.
            for seconds in [3, 9, 6000] {
                let case = format!("{settlement:?}, {slow:?} takes {seconds} s");
                let broker = MemoryBroker::new("us-east-1", "000000000000");
                let mut backend = broker.backend();
                let direct = backend.sqs.clone();
                let calls = Arc::new(SlowSettlements::new(direct.clone(), Duration::from_secs(seconds)).only(slow));
                backend.sqs = calls.clone();
                let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
                let url = direct.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
                let dlq = direct.create_queue("dlq", &StringMap::new(), &StringMap::new()).await.unwrap();
                for body in ["being settled", "in a handler"] {
                    let request = SendRequest { body: body.into(), ..SendRequest::default() };
                    direct.send_message(&url, request).await.unwrap();
                }
                let fx = Fixture { broker, client, url };
                let engine = fx.engine(|c| {
                    c.visibility_timeout = 120.0;
                    c.dead_letter_queue_url = Some(dlq.clone());
                });
                let mut deliveries = collect(&engine, 2).await;
                deliveries.sort_by_key(body);
                let _held = deliveries.pop();
                engine.stop_receiving(true).await;
                settle_tracked(deliveries.remove(0), settlement);
                tokio::time::sleep(Duration::from_millis(100)).await;
                let began = Instant::now();
                engine.close(true).await;
                let took = began.elapsed();
                assert!(took <= Duration::from_secs(13), "{case}: {took:?}");

                let hangs = |operation| slow == operation && seconds == 6000;
                let stored = fx.stored();
                let bodies = |body: &str| stored.iter().filter(|message| message.body == body).count();
                let held = stored.iter().find(|message| message.body == "in a handler").unwrap();
                // (A release that itself takes longer than what is left of the time is not waited for.)
                if slow != Operation::ChangeVisibility {
                    assert!(!held.in_flight, "{case}: not released");
                }
                let copies = fx.broker.queue_messages(&dlq).unwrap().len();
                let deleted = !hangs(Operation::Delete);
                match settlement {
                    Settlement::Ack => assert_eq!(bodies("being settled"), usize::from(!deleted), "{case}"),
                    Settlement::Retry => assert_eq!(bodies("being settled"), 1, "{case}"),
                    Settlement::DeadLetter | Settlement::Requeue => {
                        let sent = !hangs(Operation::Send);
                        let original = !(sent && deleted);
                        let copied = if settlement == Settlement::DeadLetter { copies } else { 0 };
                        let requeued = settlement == Settlement::Requeue && sent;
                        assert_eq!(copied, usize::from(sent && settlement == Settlement::DeadLetter), "{case}");
                        assert_eq!(bodies("being settled"), usize::from(original) + usize::from(requeued), "{case}");
                    }
                }
                let made = calls.deletes.load(Ordering::SeqCst).max(calls.sends.load(Ordering::SeqCst));
                assert!(made <= 1, "{case}: tried again");
                assert_eq!(engine.stats().metrics["in_flight"], 0, "{case}");
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn closing_does_not_wait_for_extensions_that_nobody_answers() {
    // The message is extended while it is being deleted, 7 s after the engine begins to close, and neither call is
    // answered: an extension may take 10 s.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let slow = SlowSettlements::new(backend.sqs.clone(), Duration::from_secs(6000)).only(Operation::Delete);
    let stuck = Arc::new(StuckVisibility::new(Arc::new(slow), usize::MAX));
    backend.sqs = stuck.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.send("handled").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 120.0;
        c.heartbeat.interval = Some(40.0);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    engine.stop_receiving(true).await;
    tokio::time::sleep(Duration::from_secs(33)).await;
    settle_tracked(delivery, Settlement::Ack);
    let began = Instant::now();
    engine.close(true).await;
    assert_eq!(stuck.started.load(Ordering::SeqCst), 1);
    let took = began.elapsed();
    assert!(took <= Duration::from_secs(13), "{took:?}");
}

#[tokio::test(start_paused = true)]
async fn a_receive_after_a_failed_one_is_a_short_one() {
    let fx = fixture(ClientConfig::default()).await;
    fx.broker.fail(Fault { times: Some(3), ..Fault::new("sqs:ReceiveMessage", "ServiceUnavailable") }).unwrap();
    let began = Instant::now();
    let engine = fx.engine(|c| c.wait_time = 20.0);
    let empty_after = async |count: i64| {
        while engine.stats().metrics["empty_receives"] < count {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        began.elapsed()
    };
    let first = empty_after(1).await;
    assert!(first < Duration::from_secs(10), "{first:?}: after at most 7 s of backoff, it waited for one");
    let second = empty_after(2).await - first;
    assert!(second >= Duration::from_secs(20), "{second:?}: a full long poll again");
    engine.stop_receiving(true).await;
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn closing_does_not_wait_for_an_extension_and_then_for_the_retry_after_it() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let stuck = Arc::new(StuckVisibility::new(backend.sqs.clone(), usize::MAX));
    backend.sqs = stuck.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.send("handled").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 120.0;
        c.heartbeat.interval = Some(40.0);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    engine.stop_receiving(true).await;
    while stuck.started.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    settle_tracked(delivery, Settlement::Retry);
    let began = Instant::now();
    engine.close(true).await;
    let took = began.elapsed();
    assert!(took <= Duration::from_millis(10_500), "{took:?}");
}

#[tokio::test(start_paused = true)]
async fn closing_does_not_wait_for_settlements_in_turns() {
    // Deletes that nobody answers hold every settling slot; behind them wait more acks and a requeue.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let calls = Arc::new(SlowSettlements::new(backend.sqs.clone(), Duration::from_secs(6000)).only(Operation::Delete));
    backend.sqs = calls.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    for _ in 0..49 {
        fx.send("x").await;
    }
    let engine = fx.engine(|c| c.visibility_timeout = 120.0);
    let mut acked = 0;
    while acked < 47 {
        for delivery in collect(&engine, (47 - acked).min(5)).await {
            settle_tracked(delivery, Settlement::Ack);
            acked += 1;
        }
    }
    let mut rest = collect(&engine, 2).await;
    assert_eq!(rest.len(), 2);
    engine.stop_receiving(true).await;
    settle_tracked(rest.remove(0), Settlement::Requeue);
    let began = Instant::now();
    engine.close(true).await;
    let took = began.elapsed();
    assert!(took <= Duration::from_millis(10_500), "{took:?}");
    assert_eq!(calls.sends.load(Ordering::SeqCst), 49, "a copy whose original could not be deleted any more");
    assert_eq!(fx.stored().len(), 49);
    assert!(fx.stored().iter().any(|message| !message.in_flight), "the message in a handler was not released");
}

/// A settlement that deletes the message.
#[derive(Clone, Copy, Debug)]
enum Deleting {
    Ack,
    DeadLetter,
    Requeue,
}

/// Starts settling `delivery` in a task, and returns the delivery with the outcome.
fn settle_in_background(
    delivery: Delivery,
    settlement: Deleting,
) -> tokio::task::JoinHandle<(Delivery, crate::error::Result<()>)> {
    delivery.lease.mark_active();
    tokio::spawn(async move {
        let lease = &delivery.lease;
        let result = match settlement {
            Deleting::Ack => lease.ack().await,
            Deleting::DeadLetter => lease.dead_letter("handler failed", &BTreeMap::new()).await,
            Deleting::Requeue => lease.requeue(None, 1, None).await,
        };
        (delivery, result)
    })
}

#[tokio::test(start_paused = true)]
async fn heartbeats_protect_a_message_while_its_delete_is_slow() {
    // A delete that outlasts the visibility left (retries, a slow link) must not let the message be
    // received again meanwhile; on a FIFO queue its receipt handle would expire (docs/parity M6).
    for fifo in [false, true] {
        let (fx, slow, _) = slow_settlement_fixture(fifo, false).await;
        fx.send("acked").await;
        let engine = fx.engine(|c| {
            c.visibility_timeout = 3.0;
            c.heartbeat.interval = Some(1.0);
        });
        let delivery = collect(&engine, 1).await.remove(0);
        let ack = settle_in_background(delivery, Deleting::Ack);
        tokio::time::sleep(Duration::from_secs(10)).await;
        let stored = fx.stored();
        assert_eq!(stored.len(), 1);
        assert!(stored[0].in_flight, "the message became visible during its delete (fifo: {fifo})");
        assert_eq!(stored[0].receive_count, 1);
        assert_eq!(slow.deletes.load(Ordering::SeqCst), 1);
        let (delivery, result) = ack.await.unwrap();
        result.unwrap();
        assert_eq!(delivery.lease.status(), LeaseStatus::Settled);
        assert!(fx.stored().is_empty());
        let metrics = engine.stats().metrics;
        assert_eq!(metrics["messages_received"], 1);
        assert_eq!(metrics["messages_acked"], 1);
        assert!(metrics["lease_extensions"] >= 10, "{metrics:?}");
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn heartbeats_protect_a_message_while_it_is_forwarded_or_requeued() {
    // Both send a copy, then delete the original: the message must stay hidden throughout, or it
    // is processed again and a requeue leaves two copies.
    for settlement in [Deleting::DeadLetter, Deleting::Requeue] {
        let requeue = matches!(settlement, Deleting::Requeue);
        let (fx, slow, dlq) = slow_settlement_fixture(false, false).await;
        fx.send("forwarded").await;
        slow.sends.store(0, Ordering::SeqCst); // the fixture's own send
        let engine = fx.engine(|c| {
            c.visibility_timeout = 3.0;
            c.heartbeat.interval = Some(1.0);
            c.dead_letter_queue_url = Some(dlq.clone());
        });
        let delivery = collect(&engine, 1).await.remove(0);
        let settle = settle_in_background(delivery, settlement);
        // During the send (20 s), then during the delete (20 s).
        for _ in 0..2 {
            tokio::time::sleep(Duration::from_secs(15)).await;
            let original = fx.stored().into_iter().find(|message| message.receive_count > 0).unwrap();
            assert!(original.in_flight, "the message became visible while it was settled (requeue: {requeue})");
            assert_eq!(original.receive_count, 1);
        }
        let (delivery, result) = settle.await.unwrap();
        result.unwrap();
        assert_eq!(delivery.lease.status(), LeaseStatus::Settled);
        assert_eq!(slow.sends.load(Ordering::SeqCst), 1);
        assert_eq!(slow.deletes.load(Ordering::SeqCst), 1);
        // The original is gone (the engine may have received the requeued copy by now).
        let copies = if requeue { fx.stored() } else { fx.broker.queue_messages(&dlq).unwrap() };
        assert_eq!(copies.len(), 1, "exactly one copy (requeue: {requeue})");
        assert!(copies[0].attributes.contains_key(if requeue { "fanferro.attempt" } else { "fanferro.dead-letter" }));
        if !requeue {
            assert!(fx.stored().is_empty());
            assert_eq!(engine.stats().metrics["messages_received"], 1);
        }
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_dead_letter_whose_delete_is_cut_off_by_the_close_is_said_to_have_its_copy() {
    let (fx, slow, dlq) = slow_settlement_fixture(false, false).await;
    fx.send("forwarded").await;
    let engine = fx.engine(|c| c.dead_letter_queue_url = Some(dlq.clone()));
    let delivery = collect(&engine, 1).await.remove(0);
    fx.client.events().set_enabled(&[EventKind::MessageDeadLetterFailed]);
    let settle = settle_in_background(delivery, Deleting::DeadLetter);
    tokio::time::sleep(Duration::from_secs(21)).await; // the copy took 20 s, and so does the delete
    assert_eq!(slow.deletes.load(Ordering::SeqCst), 1);
    engine.close(true).await;
    let (_, result) = settle.await.unwrap();
    assert!(matches!(result, Err(crate::error::Error::Timeout(_))), "{result:?}");
    assert_eq!(fx.broker.queue_messages(&dlq).unwrap().len(), 1);
    let events = fx.client.events().drain(10);
    assert_eq!(events.len(), 1);
    assert!(events[0].message.contains("has a copy"), "{}", events[0].message);
}

#[tokio::test(start_paused = true)]
async fn extensions_after_the_delete_landed_are_not_reported_as_lost() {
    // The delete applies at once but its answer takes 20 s: the extensions meanwhile fail with an
    // invalid receipt handle, which is no lost lease and no failure to report.
    for fifo in [false, true] {
        let (fx, _slow, _) = slow_settlement_fixture(fifo, true).await;
        fx.send("deleted").await;
        let engine = fx.engine(|c| {
            c.visibility_timeout = 3.0;
            c.heartbeat.interval = Some(1.0);
        });
        let delivery = collect(&engine, 1).await.remove(0);
        let ack = settle_in_background(delivery, Deleting::Ack);
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(fx.stored().is_empty());
        let (_, result) = ack.await.unwrap();
        result.unwrap();
        let metrics = engine.stats().metrics;
        assert_eq!(metrics["leases_lost"], 0, "fifo: {fifo}");
        assert_eq!(metrics["lease_extension_failures"], 0, "fifo: {fifo}");
        assert_eq!(metrics["messages_acked"], 1);
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn without_heartbeats_messages_reappear() {
    let fx = fixture(ClientConfig::default()).await;
    fx.send("slow").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 3.0;
        c.heartbeat.enabled = false;
        c.max_in_flight = 2;
    });
    let first = collect(&engine, 1).await.remove(0);
    let second = collect(&engine, 1).await.remove(0);
    assert_eq!(second.message().system.approximate_receive_count, 2);
    // A standard queue deletes the message with the first receipt handle too (docs/parity M2).
    first.lease.ack().await.unwrap();
    assert!(fx.stored().is_empty());
    second.lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn nack_release_and_extend() {
    let fx = fixture(ClientConfig::default()).await;
    fx.send("retry-me").await;
    let engine = fx.engine(|c| c.heartbeat.enabled = false);
    let delivery = collect(&engine, 1).await.remove(0);
    delivery.lease.nack(Duration::from_secs(5)).await.unwrap();
    let started = tokio::time::Instant::now();
    let again = collect(&engine, 1).await.remove(0);
    assert!(started.elapsed() >= Duration::from_secs(4));
    assert_eq!(again.message().system.approximate_receive_count, 2);
    again.lease.extend(Duration::from_secs(100)).await.unwrap();
    assert!(again.lease.remaining_visibility() > Duration::from_secs(90));
    again.lease.release().await.unwrap();
    let third = collect(&engine, 1).await.remove(0);
    assert_eq!(third.message().system.approximate_receive_count, 3);
    third.lease.ack().await.unwrap();
    assert_eq!(engine.stats().metrics["messages_retried"], 1);
    assert_eq!(engine.stats().metrics["messages_released"], 1);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_release_whose_answer_was_lost_is_not_sent_again() {
    // The release reaches SQS, but its answer is lost. Sent again, it would make the message visible
    // once more after it was received again: a standard queue takes the earlier receipt handle.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let lost = Arc::new(LostVisibilityAnswers::new(backend.sqs.clone(), 1));
    backend.sqs = lost.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.send("m").await;
    let engine = fx.engine(|c| c.heartbeat.enabled = false);
    let first = collect(&engine, 1).await.pop().unwrap();
    let error = first.lease.release().await.unwrap_err();
    assert_eq!(error.aws().map(|aws| aws.kind), Some(AwsErrorKind::Network), "{error:?}");
    assert_eq!(lost.calls.load(Ordering::SeqCst), 1, "a release that may have reached SQS is not sent again");
    assert_eq!(engine.stats().metrics["release_failures"], 1);

    // It did reach SQS: the message comes back, and stays with its new holder.
    let again = collect(&engine, 1).await.pop().unwrap();
    assert_eq!(body(&again), "m");
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(engine.next_batch(1, Duration::from_secs(1)).await.is_empty(), "received while held");
    assert!(fx.stored()[0].in_flight);
    again.lease.ack().await.unwrap();
    assert_eq!(lost.calls.load(Ordering::SeqCst), 1);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_retry_whose_answer_was_lost_is_not_sent_again() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let lost = Arc::new(LostVisibilityAnswers::new(backend.sqs.clone(), 1));
    backend.sqs = lost.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.send("m").await;
    let engine = fx.engine(|c| c.heartbeat.enabled = false);
    let first = collect(&engine, 1).await.pop().unwrap();
    first.lease.nack(Duration::from_millis(50)).await.unwrap_err();
    assert_eq!(lost.calls.load(Ordering::SeqCst), 1);
    assert_eq!(engine.stats().metrics["retry_failures"], 1);
    let again = collect(&engine, 1).await.pop().unwrap();
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(engine.next_batch(1, Duration::from_secs(1)).await.is_empty(), "received while held");
    again.lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn an_extension_whose_answer_was_lost_is_sent_again() {
    // Unlike a release, an extension keeps the message held: sending it again is safe.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let lost = Arc::new(LostVisibilityAnswers::new(backend.sqs.clone(), 1));
    backend.sqs = lost.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.send("m").await;
    let engine = fx.engine(|c| c.heartbeat.enabled = false);
    let delivery = collect(&engine, 1).await.pop().unwrap();
    delivery.lease.extend(Duration::from_secs(120)).await.unwrap();
    assert_eq!(lost.calls.load(Ordering::SeqCst), 2);
    delivery.lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_release_during_that_of_the_close_shares_its_outcome() {
    // They were two calls and two reports. The second may even have worked where the first had failed.
    for (failing, cut_off) in [(0, false), (1, false), (0, true), (1, true)] {
        let broker = MemoryBroker::new("us-east-1", "000000000000");
        let mut backend = broker.backend();
        let first_fails = FailingVisibility::new(backend.sqs.clone()).failing_calls(failing);
        let first_fails = Arc::new(first_fails.with_error(AwsErrorKind::Service, "ServiceUnavailable"));
        let slow = SlowSettlements::new(first_fails.clone(), Duration::from_secs(1));
        backend.sqs = Arc::new(slow.only(Operation::ChangeVisibility));
        let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
        let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
        let fx = Fixture { broker, client, url };
        fx.send("m").await;
        let engine = Arc::new(fx.engine(|c| c.heartbeat.enabled = false));
        let delivery = collect(&engine, 1).await.pop().unwrap();
        delivery.lease.mark_active();
        engine.stop_receiving(false).await;
        fx.client.events().drain(1_000);
        fx.client.events().set_enabled(&[EventKind::MessageReleased, EventKind::MessageReleaseFailed]);

        let close = tokio::spawn({
            let engine = engine.clone();
            async move { engine.close(true).await }
        });
        tokio::time::sleep(Duration::from_millis(500)).await; // the close's call is under way
        let release = tokio::spawn(async move { delivery.lease.release().await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        if cut_off {
            close.abort(); // it tells of nothing any more, so the release goes on by itself
        }
        let result = release.await.unwrap();
        let works = failing == 0 || cut_off;
        assert_eq!(result.is_ok(), works, "{failing} {cut_off}: {result:?}");
        assert_eq!(first_fails.calls.load(Ordering::SeqCst), if cut_off { 2 } else { 1 });
        engine.close(true).await;
        let events = fx.client.events().drain(1_000);
        let told = (count(&events, EventKind::MessageReleased), count(&events, EventKind::MessageReleaseFailed));
        assert_eq!(told, (usize::from(works), usize::from(!works)), "{failing} {cut_off}: {events:?}");
        let metrics = engine.stats().metrics;
        assert_eq!((metrics["messages_released"], metrics["release_failures"]), (told.0 as i64, told.1 as i64));
        assert_eq!((metrics["in_flight"], metrics["settling"]), (0, 0));
    }
}

#[tokio::test(start_paused = true)]
async fn failed_retries_releases_and_requeues_are_counted() {
    // Visibility changes are denied, and so is the first delete (of the requeued original).
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let denied = Arc::new(FailingVisibility::new(backend.sqs.clone()));
    backend.sqs = Arc::new(FailingDeletes::new(denied, [DeleteFailure::Denied]));
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    for i in 0..5 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|c| {
        c.heartbeat.enabled = false;
        c.max_in_flight = 5;
    });
    let mut deliveries = collect(&engine, 5).await;
    // Nothing is received again (released messages, the requeued copy).
    engine.stop_receiving(false).await;
    deliveries.sort_by_key(body);
    let mut deliveries = deliveries.into_iter();
    let mut next = || deliveries.next().unwrap();
    fx.client.events().drain(1_000);
    fx.client.events().set_enabled(&[EventKind::MessageReleased, EventKind::MessageReleaseFailed]);
    next().lease.nack(Duration::from_secs(5)).await.unwrap_err();
    next().lease.release().await.unwrap_err();
    next().lease.requeue(None, 2, None).await.unwrap_err();
    drop(next()); // released in the background
    let unsettled = next(); // released by close()
    tokio::time::sleep(Duration::from_secs(1)).await;
    engine.close(true).await;
    drop(unsettled);
    let metrics = engine.stats().metrics;
    for (counter, count) in [
        ("retry_failures", 1),
        ("release_failures", 3),
        ("requeue_failures", 1),
        ("messages_retried", 0),
        ("messages_released", 0),
        ("messages_requeued", 0),
    ] {
        assert_eq!(metrics[counter], count, "{counter}: {metrics:?}");
    }
    // Whoever released it, the event tells which message and why: only the counter did.
    let events = fx.client.events().drain(1_000);
    assert_eq!(count(&events, EventKind::MessageReleaseFailed), 3, "{events:?}");
    let told = |event: &Event| event.error.is_some() && event.fields.iter().any(|(name, _)| *name == "sqs_message_id");
    assert!(events.len() == 3 && events.iter().all(told), "{events:?}");
}

/// How many `message.released` events were emitted, each with the id of its message.
fn released_events(fx: &Fixture) -> usize {
    let events = fx.client.events().drain(1_000);
    let released: Vec<_> = events.iter().filter(|event| event.kind == EventKind::MessageReleased).collect();
    let ids: HashSet<String> = released.iter().map(|event| format!("{:?}", event.fields)).collect();
    assert_eq!(ids.len(), released.len(), "one for each message: {released:?}");
    released.len()
}

#[tokio::test(start_paused = true)]
async fn releases_are_counted_when_they_happened() {
    let fx = fixture(ClientConfig::default()).await;
    fx.client.events().set_enabled(&[EventKind::MessageReleased]);
    fx.send("dropped").await;
    fx.send("unsettled").await;
    let engine = fx.engine(|c| {
        c.heartbeat.enabled = false;
        c.max_in_flight = 2;
    });
    let mut deliveries = collect(&engine, 2).await;
    engine.stop_receiving(false).await;
    drop(deliveries.pop());
    // Counted once the settle loop's call returned, not when the release was queued.
    assert_eq!(engine.stats().metrics["messages_released"], 0);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(engine.stats().metrics["messages_released"], 1);
    engine.close(true).await;
    drop(deliveries);
    let metrics = engine.stats().metrics;
    assert_eq!(metrics["messages_released"], 2, "{metrics:?}");
    assert_eq!(metrics["release_failures"], 0, "{metrics:?}");
    assert_eq!(released_events(&fx), 2, "each release has its event, whoever released the message");
    assert!(fx.stored().iter().all(|message| !message.in_flight));
}

#[tokio::test(start_paused = true)]
async fn heartbeats_do_not_shorten_an_explicit_extension() {
    let fx = fixture(ClientConfig::default()).await;
    fx.send("long").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 3.0;
        c.heartbeat.interval = Some(1.0);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    delivery.lease.mark_active();
    delivery.lease.extend(Duration::from_secs(600)).await.unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    let remaining = delivery.lease.remaining_visibility();
    assert!(remaining > Duration::from_secs(590), "a heartbeat cut the extension short: {remaining:?}");
    // Heartbeats take over again before the extension runs out.
    delivery.lease.extend(Duration::from_secs(20)).await.unwrap();
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(delivery.lease.remaining_visibility() >= Duration::from_secs(1));
        assert!(fx.stored()[0].in_flight);
    }
    delivery.lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn heartbeats_take_over_an_explicit_extension_when_as_little_is_left_as_after_their_own() {
    // A heartbeat extends to 3 s and comes again a second later, with 2 s left: after an explicit
    // extension of 20 s, the first heartbeat comes 18 s later. An earlier one would cut the
    // extension short; a later one would leave less than a heartbeat does.
    let fx = fixture(ClientConfig::default()).await;
    fx.send("long").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 3.0;
        c.heartbeat.interval = Some(1.0);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    delivery.lease.mark_active();
    let extended = tokio::time::Instant::now();
    delivery.lease.extend(Duration::from_secs(20)).await.unwrap();
    let extensions = || engine.stats().metrics["lease_extensions"];
    let before = extensions();
    tokio::time::sleep_until(extended + Duration::from_millis(17_900)).await;
    assert_eq!(extensions(), before, "a heartbeat came before the extension was down to 2 s");
    assert!(delivery.lease.remaining_visibility() > Duration::from_secs(2));
    tokio::time::sleep_until(extended + Duration::from_millis(18_500)).await;
    assert_eq!(extensions(), before + 1, "no heartbeat took over with 2 s left");
    assert!(delivery.lease.remaining_visibility() > Duration::from_secs(2));
    delivery.lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn heartbeats_take_over_an_extension_shorter_than_their_interval_halfway_through() {
    // A heartbeat every 10 s would come after a 4 s extension ran out: it comes after 2 s instead.
    let fx = fixture(ClientConfig::default()).await;
    fx.client.events().set_enabled(&[EventKind::LeaseLapsed]);
    fx.send("short").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 30.0;
        c.heartbeat.interval = Some(10.0);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    delivery.lease.mark_active();
    let extended = tokio::time::Instant::now();
    delivery.lease.extend(Duration::from_secs(4)).await.unwrap();
    tokio::time::sleep_until(extended + Duration::from_millis(3500)).await;
    assert_eq!(engine.stats().metrics["lease_extensions"], 1);
    assert!(delivery.lease.remaining_visibility() > Duration::from_secs(25));
    tokio::time::sleep_until(extended + Duration::from_secs(10)).await;
    let stored = fx.stored();
    assert!(stored[0].in_flight);
    assert_eq!(stored[0].receive_count, 1, "the message became visible after the extension");
    assert_eq!(engine.stats().metrics["leases_lapsed"], 0);
    assert!(fx.client.events().drain(10).is_empty());
    delivery.lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_requeue_reports_the_delay_that_sqs_was_asked_for() {
    // A FIFO queue takes no delay for one message, and the event promised a minute.
    for (fifo, asked, sent) in [(true, 60.0, 0.0), (false, 60.0, 60.0), (false, 0.2, 1.0), (false, 3_600.0, 900.0)] {
        let fx =
            if fifo { fifo_fixture(ClientConfig::default()).await } else { fixture(ClientConfig::default()).await };
        fx.client.events().set_enabled(&[EventKind::MessageRequeued]);
        fx.send("again").await;
        let engine = fx.engine(|_| {});
        let delivery = collect(&engine, 1).await.remove(0);
        let started = tokio::time::Instant::now();
        delivery.lease.requeue(Some(Duration::from_secs_f64(asked)), 1, None).await.unwrap();
        let [event] = &fx.client.events().drain(10)[..] else { panic!("one event") };
        let delay = event.fields.iter().find(|(key, _)| *key == "delay_seconds").map(|(_, value)| value.clone());
        assert_eq!(delay, Some(FieldValue::Float(sent)), "fifo: {fifo}, asked for {asked} s");
        let copy = collect_within(&engine, 1, Duration::from_secs(1_000)).await.remove(0);
        assert!(started.elapsed().as_secs_f64() - sent < 25.0, "it came back after {:?}", started.elapsed());
        copy.lease.ack().await.unwrap();
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_retry_reports_the_whole_seconds_that_sqs_was_asked_for() {
    let fx = fixture(ClientConfig::default()).await;
    fx.client.events().set_enabled(&[EventKind::MessageRetryScheduled]);
    fx.send("again").await;
    let engine = fx.engine(|_| {});
    collect(&engine, 1).await.remove(0).lease.nack(Duration::from_millis(1_200)).await.unwrap();
    let [event] = &fx.client.events().drain(10)[..] else { panic!("one event") };
    assert_eq!(event.fields.get("delay_seconds"), Some(&FieldValue::Float(2.0)));
    assert_eq!(event.message, "message will be retried in 2s");
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn dead_letter_and_requeue() {
    let fx = fixture(ClientConfig::default()).await;
    let dlq = fx.client.backend().sqs.create_queue("work-dlq", &StringMap::new(), &StringMap::new()).await.unwrap();
    let mut attributes = MessageAttributes::new();
    attributes.insert("tenant".into(), AttributeValue::string("acme"));
    fx.client
        .backend()
        .sqs
        .send_message(&fx.url, SendRequest { body: "poison".into(), attributes, ..SendRequest::default() })
        .await
        .unwrap();
    fx.send("flaky").await;
    let engine = fx.engine(|c| c.dead_letter_queue_url = Some(dlq.clone()));
    let deliveries = collect(&engine, 2).await;
    let mut flaky = None;
    for delivery in deliveries {
        if body(&delivery) == "poison" {
            let details = BTreeMap::from([("error_type".to_string(), "ValueError".to_string())]);
            delivery.lease.dead_letter("handler failed", &details).await.unwrap();
        } else {
            flaky = Some(delivery.message().message_id.clone());
            delivery.lease.requeue(Some(Duration::from_secs(2)), 1, None).await.unwrap();
        }
    }
    let dead = fx.broker.queue_messages(&dlq).unwrap();
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].body, "poison");
    assert_eq!(dead[0].attributes.get("tenant"), Some(&AttributeValue::string("acme")));
    let info: serde_json::Value =
        serde_json::from_str(dead[0].attributes["fanferro.dead-letter"].as_text().unwrap()).unwrap();
    assert_eq!(info["reason"], "handler failed");
    assert_eq!(info["error_type"], "ValueError");
    let requeued = collect(&engine, 1).await.remove(0);
    assert_eq!(body(&requeued), "flaky");
    assert_eq!(requeued.message().system.approximate_receive_count, 1);
    assert_eq!(
        requeued.decoded.as_ref().unwrap().wire.attributes.get("fanferro.attempt"),
        Some(&AttributeValue::number("1"))
    );
    let first_id = AttributeValue::string(flaky.unwrap());
    assert_ne!(first_id, AttributeValue::string(requeued.message().message_id.clone()));
    assert_eq!(requeued.message().attributes.get("fanferro.sqs-id"), Some(&first_id));
    requeued.lease.requeue(None, 2, None).await.unwrap();
    let again = collect(&engine, 1).await.remove(0);
    assert_eq!(again.message().attributes.get("fanferro.sqs-id"), Some(&first_id), "the id of the first of them");
    again.lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_message_whose_copy_is_too_large_goes_back_itself() {
    // SNS delivers messages larger than the queue's MaximumMessageSize, which SQS then refuses from a sender.
    for (code, delay, otherwise, comes_back) in [
        ("InvalidParameterValue", 40, None, Some(40)),
        ("AWS.SimpleQueueService.InvalidParameterValue", 40, Some(90), Some(90)),
        ("InvalidAddress", 40, Some(90), None),
    ] {
        let fx = fixture(ClientConfig::default()).await;
        fx.send("m").await;
        let engine = fx.engine(|_| {});
        let delivery = collect(&engine, 1).await.remove(0);
        fx.broker.fail(Fault { times: Some(1), ..Fault::new("sqs:SendMessage", code) }).unwrap();
        let since = Instant::now();
        let otherwise = otherwise.map(Duration::from_secs);
        let result = delivery.lease.requeue(Some(Duration::from_secs(delay)), 1, otherwise).await;
        assert_eq!(
            (result.is_ok(), delivery.lease.copy_refused()),
            (comes_back.is_some(), comes_back.is_some()),
            "{code}"
        );
        if let Some(seconds) = comes_back {
            tokio::time::sleep(Duration::from_secs(seconds - 5)).await;
            assert!(
                collect(&engine, 0).await.is_empty() && engine.stats().metrics["in_flight"] == 0,
                "{code}: too early"
            );
            let again = collect(&engine, 1).await.remove(0);
            assert_eq!(again.message().system.approximate_receive_count, 2);
            assert!(!again.message().attributes.contains_key("fanferro.attempt"));
            let waited = since.elapsed().as_secs();
            assert!((seconds..seconds + 25).contains(&waited), "{code}: {waited} s");
            let metrics = engine.stats().metrics;
            let counted = ["messages_retried", "messages_requeued", "requeue_failures"].map(|name| metrics[name]);
            assert_eq!(counted, [1, 0, 0]);
            again.lease.ack().await.unwrap();
        }
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn long_numbers_are_dead_lettered_and_requeued_in_a_form_sqs_takes() {
    // docs/parity M11, M12: SQS returns 1E+40 with its 40 zeros, which it refuses from a sender.
    let fx = fixture(ClientConfig::default()).await;
    let sqs = &fx.client.backend().sqs;
    let dlq = sqs.create_queue("work-dlq", &StringMap::new(), &StringMap::new()).await.unwrap();
    let long = AttributeValue::number(format!("1{}", "0".repeat(40)));
    for body in ["dead", "again"] {
        let attributes = MessageAttributes::from([("n".to_string(), AttributeValue::number("1E+40"))]);
        sqs.send_message(&fx.url, SendRequest { body: body.into(), attributes, ..SendRequest::default() })
            .await
            .unwrap();
    }
    let engine = fx.engine(|c| c.dead_letter_queue_url = Some(dlq.clone()));
    for delivery in collect(&engine, 2).await {
        assert_eq!(delivery.message().attributes["n"], long);
        if body(&delivery) == "dead" {
            delivery.lease.dead_letter("handler failed", &BTreeMap::new()).await.unwrap();
        } else {
            delivery.lease.requeue(None, 1, None).await.unwrap();
        }
    }
    assert_eq!(fx.broker.queue_messages(&dlq).unwrap()[0].attributes["n"], long);
    assert_eq!(fx.stored()[0].attributes["n"], long);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn dead_letter_without_queue_fails_cleanly() {
    let fx = fixture(ClientConfig::default()).await;
    fx.send("x").await;
    let engine = fx.engine(|_| {});
    let delivery = collect(&engine, 1).await.remove(0);
    assert!(delivery.lease.dead_letter("no dlq", &BTreeMap::new()).await.is_err());
    // The lease is still usable.
    delivery.lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn dropped_leases_release_messages() {
    let fx = fixture(ClientConfig::default()).await;
    fx.send("dropped").await;
    let engine = fx.engine(|c| c.heartbeat.enabled = false);
    let delivery = collect(&engine, 1).await.remove(0);
    drop(delivery);
    let again = collect(&engine, 1).await.remove(0);
    assert_eq!(again.message().system.approximate_receive_count, 2);
    assert_eq!(engine.stats().metrics["in_flight"], 1);
    again.lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn an_idle_consumer_does_not_poll_continuously() {
    let fx = fixture(ClientConfig::default()).await;
    // Under a second rounds up to whole seconds (SQS has no shorter long poll; truncating made it a
    // short poll), and short polls of an empty queue pause between calls.
    for (wait_time, at_most) in [(0.5, 10), (0.0, 10), (1.0, 10)] {
        let engine = fx.engine(|c| c.wait_time = wait_time);
        tokio::time::sleep(Duration::from_secs(10)).await;
        let receives = receives(&engine);
        assert!(receives <= at_most, "wait_time={wait_time}: {receives} receive calls in 10 s");
        engine.close(true).await;
    }
    fx.send("message").await;
    let engine = fx.engine(|c| c.wait_time = 0.0);
    assert_eq!(collect_within(&engine, 1, Duration::from_secs(2)).await.len(), 1);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn short_polling_goes_on_after_empty_receives() {
    let fx = fixture(ClientConfig::default()).await;
    let engine = fx.engine(|c| c.wait_time = 0.0);
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(receives(&engine) >= 3, "{} receive calls in 5 s", receives(&engine));
    fx.send("later").await;
    assert_eq!(collect_within(&engine, 1, Duration::from_secs(2)).await.len(), 1);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn messages_received_while_receiving_stops_are_released_at_once() {
    // A graceful stop waits for the long poll in flight: what it brings is not handed out, and is
    // made visible again right away instead of after the visibility timeout.
    let fx = fixture(ClientConfig::default()).await;
    fx.client.events().set_enabled(&[EventKind::MessageReleased]);
    let engine = fx.engine(|c| c.wait_time = 20.0);
    tokio::time::sleep(Duration::from_millis(100)).await; // the long poll is in flight
    let stopping = tokio::spawn({
        let engine = engine.clone();
        async move { engine.stop_receiving(false).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    for i in 0..3 {
        fx.send(&format!("late{i}")).await;
    }
    stopping.await.unwrap();
    let metrics = engine.stats().metrics;
    assert_eq!(metrics["messages_received"], 0, "{metrics:?}");
    assert_eq!(metrics["messages_released"], 3, "{metrics:?}");
    assert_eq!(released_events(&fx), 3);
    let stored = fx.stored();
    assert_eq!(stored.len(), 3);
    assert!(stored.iter().all(|message| !message.in_flight && message.receive_count == 1), "{stored:?}");
    assert!(engine.drain_buffered().is_empty());
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn messages_beyond_those_asked_for_are_released_at_once() {
    // SQS never answers a receive with more messages than it asked for; if it did, the engine
    // would hold messages it has no in-flight slot for.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    backend.sqs = Arc::new(OddReceives::new(backend.sqs.clone(), OddReceive::Oversized));
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    for i in 0..3 {
        fx.send(&format!("m{i}")).await;
    }
    fx.client.events().set_enabled(&[EventKind::MessageReleased]);
    let engine = fx.engine(|c| c.max_in_flight = 1);
    let delivery = collect(&engine, 1).await.remove(0);
    let metrics = engine.stats().metrics;
    assert_eq!(metrics["messages_received"], 1, "{metrics:?}");
    assert_eq!(metrics["messages_released"], 2, "{metrics:?}");
    assert_eq!(released_events(&fx), 2);
    let stored = fx.stored();
    let in_flight = stored.iter().filter(|message| message.in_flight).count();
    assert_eq!(in_flight, 1, "{stored:?}");
    delivery.lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn pausing_stops_a_poller_that_waits_for_a_free_slot() {
    let fx = fixture(ClientConfig::default()).await;
    fx.send("first").await;
    let engine = fx.engine(|c| {
        c.max_in_flight = 1;
        c.min_receive_batch = Some(1);
    });
    let first = collect(&engine, 1).await.remove(0);
    tokio::time::sleep(Duration::from_secs(1)).await; // the poller waits for the busy slot
    engine.pause();
    fx.send("second").await;
    first.lease.ack().await.unwrap();
    assert!(engine.next_batch(1, Duration::from_secs(5)).await.is_empty(), "received while paused");
    assert_eq!(receives(&engine), 1);
    engine.resume();
    let second = collect(&engine, 1).await;
    assert_eq!(second.iter().map(body).collect::<Vec<_>>(), ["second"]);
    ack_all(second).await;
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn left_leases_time_out_and_can_still_be_settled() {
    let fx = fixture(ClientConfig::default()).await;
    fx.send("left").await;
    fx.send("settled later").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 3.0;
        c.heartbeat.interval = Some(0.5);
    });
    let mut deliveries = collect(&engine, 2).await;
    deliveries.sort_by_key(body);
    let (left, later) = (deliveries.remove(0), deliveries.remove(0));
    for delivery in [&left, &later] {
        delivery.lease.leave();
    }
    assert_eq!(engine.stats().metrics["in_flight"], 0, "the slots are free");
    drop(left);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(fx.stored().iter().all(|message| message.in_flight), "neither released nor visible yet");
    later.lease.ack().await.unwrap();
    // No heartbeat extended the message that was left: it comes back after its visibility timeout.
    let again = collect_within(&engine, 1, Duration::from_secs(3)).await;
    assert_eq!(again.iter().map(body).collect::<Vec<_>>(), ["left"]);
    assert_eq!(engine.stats().metrics["messages_released"], 0);
    assert_eq!(engine.stats().metrics["messages_acked"], 1);
    again[0].lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn leases_dropped_while_leaving_unsettled_messages_are_not_released() {
    let fx = fixture(ClientConfig::default()).await;
    fx.send("unfinished").await;
    let engine = fx.engine(|c| c.visibility_timeout = 60.0);
    let delivery = collect(&engine, 1).await.remove(0);
    engine.leave_unsettled();
    drop(delivery);
    engine.close(false).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(fx.stored()[0].in_flight, "left to time out");
    assert_eq!(engine.stats().metrics["messages_released"], 0);
    assert_eq!(engine.stats().metrics["in_flight"], 0);
}

#[tokio::test(start_paused = true)]
async fn closing_without_releasing_leaves_buffered_messages() {
    let fx = fixture(ClientConfig::default()).await;
    fx.send("buffered").await;
    let engine = fx.engine(|c| c.visibility_timeout = 60.0);
    tokio::time::sleep(Duration::from_secs(1)).await;
    engine.stop_receiving(false).await;
    engine.close(false).await;
    assert!(fx.stored()[0].in_flight, "the buffered message was left, not released");
    assert_eq!(engine.stats().metrics["messages_released"], 0);
}

#[tokio::test(start_paused = true)]
async fn next_batch_returns_as_soon_as_receiving_stops() {
    let fx = fixture(ClientConfig::default()).await;
    for abort in [true, false] {
        let engine = fx.engine(|c| c.wait_time = 20.0);
        let waiting = tokio::spawn({
            let engine = engine.clone();
            async move {
                let started = tokio::time::Instant::now();
                let batch = engine.next_batch(10, Duration::from_secs(60)).await;
                (batch.len(), started.elapsed())
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        // Without `abort` the long poll in flight keeps `stop_receiving` busy for up to 20 s;
        // the dispatcher must not wait for it.
        let stopping = tokio::spawn({
            let engine = engine.clone();
            async move { engine.stop_receiving(abort).await }
        });
        let (count, elapsed) = waiting.await.unwrap();
        assert_eq!(count, 0);
        assert!(elapsed < Duration::from_millis(200), "abort={abort}: next_batch took {elapsed:?}");
        stopping.await.unwrap();
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn an_abort_during_a_graceful_stop_still_guards_against_the_orphaned_poll() {
    // A second stop request (a second signal) aborts the long poll a graceful stop waits for: the
    // queue keeps serving that poll, so messages released afterwards must stay invisible until it
    // is over, as when the stop aborts right away.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    backend.orphaned_polls = true;
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.send("held").await;
    let engine = fx.engine(|c| {
        c.wait_time = 20.0;
        c.min_receive_batch = Some(1);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    tokio::time::sleep(Duration::from_millis(100)).await; // the next long poll is in flight
    let graceful = tokio::spawn({
        let engine = engine.clone();
        async move { engine.stop_receiving(false).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    engine.stop_receiving(true).await;
    graceful.await.unwrap();
    delivery.lease.release().await.unwrap();
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(fx.stored()[0].in_flight, "released into the window of the aborted poll");
    tokio::time::sleep(Duration::from_secs(15)).await;
    assert!(!fx.stored()[0].in_flight);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn released_messages_escape_an_aborted_poll_the_broker_serves() {
    // With the broker serving aborted polls as SQS does (docs/parity M10), a message the engine
    // releases while stopping is kept from the poll and received by the next consumer.
    let broker = MemoryBroker::with_options(
        "us-east-1",
        "000000000000",
        crate::backend::memory::MemoryOptions { orphaned_polls: true, ..Default::default() },
    );
    let client = Client::with_backend(broker.backend(), ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.send("held").await;
    let engine = fx.engine(|c| {
        c.wait_time = 20.0;
        c.min_receive_batch = Some(1);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    tokio::time::sleep(Duration::from_secs(1)).await; // the next long poll is in flight
    engine.stop_receiving(true).await;
    delivery.lease.release().await.unwrap();
    engine.close(true).await;
    tokio::time::sleep(Duration::from_secs(21)).await;
    let next = fx.engine(|c| c.wait_time = 1.0);
    let again = collect(&next, 1).await.remove(0);
    assert_eq!(again.message().system.approximate_receive_count, 2, "the aborted poll did not take it");
    next.close(true).await;
}

async fn aws_fixture() -> Fixture {
    // The memory broker playing AWS: aborted long polls are guarded against only where they go on.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    backend.orphaned_polls = true;
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    Fixture { broker, client, url }
}

#[tokio::test(start_paused = true)]
async fn without_a_poll_in_flight_an_abort_does_not_hide_released_messages() {
    // A busy consumer: its poller waits for a free slot, no long poll is in flight. Messages it
    // releases when stopping are visible again at once instead of after the poll's wait time.
    let fx = aws_fixture().await;
    fx.send("held").await;
    let engine = fx.engine(|c| {
        c.wait_time = 20.0;
        c.max_in_flight = 1;
        c.min_receive_batch = Some(1);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    tokio::time::sleep(Duration::from_secs(1)).await;
    engine.stop_receiving(true).await;
    delivery.lease.release().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!fx.stored()[0].in_flight, "the release waited for a long poll that was never sent");
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_graceful_stop_says_that_it_is_stopping_and_does_not_hide_what_it_releases() {
    // It waits for its long poll, which no queue serves on afterwards: what it hands back meanwhile is for others at once.
    let fx = aws_fixture().await;
    fx.send("held").await;
    let engine = fx.engine(|c| {
        c.wait_time = 20.0;
        c.min_receive_batch = Some(1);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    tokio::time::sleep(Duration::from_secs(1)).await; // the next long poll has 19 s to go
    let graceful = tokio::spawn({
        let engine = engine.clone();
        async move { engine.stop_receiving(false).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(engine.stats().state, EngineState::Stopping);
    delivery.lease.release().await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!fx.stored()[0].in_flight, "hidden as if the poll had been aborted");
    graceful.await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn an_aborted_poll_hides_released_messages_until_its_wait_time_ends() {
    let fx = aws_fixture().await;
    fx.send("held").await;
    let engine = fx.engine(|c| {
        c.wait_time = 20.0;
        c.min_receive_batch = Some(1);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    tokio::time::sleep(Duration::from_secs(15)).await; // the next long poll has 5 s to go
    engine.stop_receiving(true).await;
    delivery.lease.release().await.unwrap();
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(fx.stored()[0].in_flight, "released into the window of the aborted poll");
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!fx.stored()[0].in_flight, "visible once the aborted poll is over, not 20 s after the stop");
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn buffered_deliveries_are_returned_after_receiving_stops() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..3 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|_| {});
    while engine.stats().metrics["buffered"] < 3 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    engine.stop_receiving(true).await;
    let started = tokio::time::Instant::now();
    let deliveries = engine.next_batch(10, Duration::from_secs(5)).await;
    assert_eq!(deliveries.len(), 3);
    assert!(engine.next_batch(10, Duration::from_secs(5)).await.is_empty());
    assert!(started.elapsed() < Duration::from_millis(100));
    for delivery in deliveries {
        delivery.lease.ack().await.unwrap();
    }
    engine.close(true).await;
    assert!(fx.stored().is_empty());
}

#[tokio::test(start_paused = true)]
async fn close_releases_unsettled_messages() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..4 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|c| c.max_in_flight = 4);
    let deliveries = collect(&engine, 2).await;
    engine.stop_receiving(false).await;
    engine.close(true).await;
    assert!(fx.stored().iter().all(|m| !m.in_flight));
    for delivery in deliveries {
        assert!(matches!(delivery.lease.ack().await, Err(Error::Shutdown(_))));
    }
    assert_eq!(engine.stats().metrics["in_flight"], 0);
}

#[tokio::test(start_paused = true)]
async fn close_can_abandon_unsettled_messages() {
    let fx = fixture(ClientConfig::default()).await;
    fx.send("m").await;
    let engine = fx.engine(|c| c.visibility_timeout = 60.0);
    let _delivery = collect(&engine, 1).await;
    engine.close(false).await;
    assert!(fx.stored()[0].in_flight);
}

#[tokio::test(start_paused = true)]
async fn lost_leases_are_detected() {
    // A FIFO queue refuses the receipt handle of an earlier receive; a standard queue accepts it,
    // so there a heartbeat cannot notice another consumer received the message (docs/parity M2).
    let fx = fifo_fixture(ClientConfig::default()).await;
    fx.send("contended").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 3.0;
        c.heartbeat.interval = Some(1.0);
    });
    let delivery = collect(&engine, 1).await.remove(0);
    // Another consumer steals the message after its visibility is reset externally.
    fx.client
        .backend()
        .sqs
        .change_visibility_batch(
            &fx.url,
            vec![crate::backend::VisibilityChange {
                receipt_handle: delivery.message().receipt_handle.clone(),
                timeout: Duration::ZERO,
            }],
        )
        .await
        .unwrap();
    let stolen = fx
        .client
        .backend()
        .sqs
        .receive_messages(crate::backend::ReceiveRequest {
            queue_url: fx.url.clone(),
            max_messages: 1,
            wait_time: Duration::ZERO,
            visibility_timeout: Some(Duration::from_secs(60)),
            attempt_id: None,
            repeats: false,
            unanswered: None,
        })
        .await
        .unwrap();
    assert_eq!(stolen.len(), 1);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(delivery.lease.status(), LeaseStatus::Lost);
    assert_eq!(engine.stats().metrics["leases_lost"], 1);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn max_lease_expires_heartbeats() {
    let fx = fixture(ClientConfig::default()).await;
    fx.send("long").await;
    let engine = fx.engine(|c| {
        c.visibility_timeout = 3.0;
        c.heartbeat.interval = Some(1.0);
        c.heartbeat.max_lease = Some(5.0);
        // The expired lease keeps its in-flight slot, so the message is not received again.
        c.max_in_flight = 1;
    });
    let delivery = collect(&engine, 1).await.remove(0);
    tokio::time::sleep(Duration::from_secs(12)).await;
    assert_eq!(delivery.lease.status(), LeaseStatus::Expired);
    assert_eq!(engine.stats().metrics["leases_expired"], 1);
    let stored = fx.stored();
    assert!(!stored[0].in_flight, "visibility must not be extended past max_lease");
    assert_eq!(stored[0].receive_count, 1);
    // Settling frees the slot as soon as it starts, and the message is visible again already:
    // the engine may receive it again before the delete lands (like any other consumer could),
    // in which case the old receipt handle is stale.
    let _ = delivery.lease.ack().await;
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn pause_and_resume() {
    let fx = fixture(ClientConfig::default()).await;
    fx.client.events().set_enabled(&[
        EventKind::ConsumerPaused,
        EventKind::ConsumerResumed,
        EventKind::ConsumerStopped,
    ]);
    let engine = fx.engine(|_| {});
    assert!(!engine.is_paused());
    engine.pause();
    assert_eq!(fx.client.events().drain(10).len(), 1);
    engine.pause(); // it is already
    assert!(engine.is_paused());
    tokio::time::sleep(Duration::from_secs(2)).await;
    fx.send("later").await;
    assert!(engine.next_batch(1, Duration::from_secs(3)).await.is_empty());
    engine.resume();
    engine.resume();
    let kinds: Vec<_> = fx.client.events().drain(10).into_iter().map(|event| event.kind).collect();
    assert_eq!(kinds, [EventKind::ConsumerResumed], "once");
    let delivery = collect(&engine, 1).await.remove(0);
    delivery.lease.ack().await.unwrap();
    engine.close(true).await;
    let kinds: Vec<_> = fx.client.events().drain(10).into_iter().map(|event| event.kind).collect();
    assert_eq!(kinds, [EventKind::ConsumerStopped]);
    engine.close(true).await;
    assert!(fx.client.events().drain(10).is_empty(), "it has stopped already");
}

#[tokio::test(start_paused = true)]
async fn pausing_ends_the_extra_receive_loops_at_once() {
    // An extra loop whose receive returns after a pause ends instead of waiting for in-flight slots
    // (here up to 5 s) that it would not use while paused.
    let (fx, slow) = slow_receive_fixture(Duration::from_millis(100), 40).await;
    let engine = fx.engine(|c| {
        c.max_in_flight = 20;
        c.extra_poller_slots = 10;
        c.receive_batch_wait = 5.0;
    });
    // At 100 ms the first receive came back full and an extra loop started: two receives are
    // in flight until 200 ms, and fill every in-flight slot.
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(slow.receives.active(), 2);
    engine.pause();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(engine.stats().metrics["buffered"], 30);
    assert_eq!(engine.stats().metrics["pollers"], 1, "the extra loop still runs");
    engine.close(true).await;
}

/// A fixture whose receives take `delay` (a round trip to SQS), with `messages` messages queued.
async fn slow_receive_fixture(delay: Duration, messages: usize) -> (Fixture, Arc<SlowReceives>) {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let slow = Arc::new(SlowReceives::new(backend.sqs.clone(), delay));
    backend.sqs = slow.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    for start in (0..messages).step_by(10) {
        let entries = (start..messages.min(start + 10))
            .map(|i| SendRequest { body: format!("m{i}"), ..SendRequest::default() })
            .collect();
        fx.client.backend().sqs.send_message_batch(&fx.url, entries).await.unwrap();
    }
    (fx, slow)
}

/// Handles deliveries like a consumer with `concurrency` handler slots whose handlers take `work`
/// and then ack, until `count` messages are acked. Returns how long that took, and the most
/// messages handed out at once that had not started their ack.
async fn handle(engine: &ConsumerEngine, count: usize, concurrency: usize, work: Duration) -> (Duration, usize) {
    let started = tokio::time::Instant::now();
    let slots = Arc::new(tokio::sync::Semaphore::new(concurrency));
    let unsettled = Arc::new(AtomicU64::new(0));
    let mut peak = 0;
    let mut handlers = tokio::task::JoinSet::new();
    let mut handed_out = 0;
    while handed_out < count {
        let deliveries = engine.next_batch(count - handed_out, Duration::from_millis(100)).await;
        handed_out += deliveries.len();
        let now = unsettled.fetch_add(deliveries.len() as u64, Ordering::SeqCst) + deliveries.len() as u64;
        peak = peak.max(usize::try_from(now).unwrap());
        for delivery in deliveries {
            let slot = slots.clone().acquire_owned().await.unwrap();
            let unsettled = unsettled.clone();
            // Handlers take from half to one and a half times `work`, so they end at different times.
            let work = work.mul_f64(0.5 + f64::from(u32::try_from(handed_out % 97).unwrap()) / 97.0);
            handlers.spawn(async move {
                tokio::time::sleep(work).await;
                unsettled.fetch_sub(1, Ordering::SeqCst);
                delivery.lease.ack().await.unwrap();
                drop(slot);
            });
        }
    }
    while handlers.join_next().await.is_some() {}
    (started.elapsed(), peak)
}

#[tokio::test(start_paused = true)]
async fn a_backlog_is_received_by_several_receives_at_once() {
    let round_trip = Duration::from_millis(15);
    let mut elapsed = Vec::new();
    for max_pollers in [Some(1), None] {
        let (fx, slow) = slow_receive_fixture(round_trip, 2000).await;
        // concurrency=100 with the default prefetch of one batch: 2,000 messages per second at most.
        let engine = fx.engine(|c| {
            c.max_in_flight = 110;
            c.max_pollers = max_pollers;
            c.extra_poller_slots = 10;
        });
        let (took, peak) = handle(&engine, 2000, 100, Duration::from_millis(50)).await;
        // One batch more for each extra receive loop (at most ten of them).
        assert!(peak <= 210, "{peak} messages leased at once");
        let receives = slow.receives.take_peak();
        if max_pollers.is_some() {
            assert_eq!(receives, 1);
        } else {
            assert!(receives >= 4, "at most {receives} receives at once");
        }
        elapsed.push(took);
        engine.close(true).await;
        assert!(fx.stored().is_empty());
    }
    let (single, adaptive) = (elapsed[0], elapsed[1]);
    assert!(single > Duration::from_millis(2500), "a single receive loop took {single:?}");
    assert!(adaptive < Duration::from_millis(1300), "adaptive receives took {adaptive:?}");
}

#[tokio::test(start_paused = true)]
async fn receives_of_one_message_overlap_as_far_as_max_pollers_says() {
    // With concurrency=5 no loop finds a whole batch of free slots, and a receive of one message needs one.
    let (fx, slow) = slow_receive_fixture(Duration::from_millis(10), 400).await;
    let engine = fx.engine(|c| {
        c.max_in_flight = 10;
        c.max_pollers = Some(8);
        c.extra_poller_slots = 5;
    });
    engine.inner.receive_one_by_one(poller::ONE_BY_ONE);
    let (took, _) = handle(&engine, 300, 5, Duration::from_millis(1)).await;
    assert_eq!(slow.receives.take_peak(), 8);
    assert!(took < Duration::from_millis(800), "took {took:?}");

    // While no handler ends, each extra loop leased one message more, not its share of a batch.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let leased = engine.stats().metrics["in_flight"];
    assert!((10..=17).contains(&leased), "{leased} messages leased at once");
    let _held = engine.drain_buffered();
    engine.close(false).await;
}

#[tokio::test(start_paused = true)]
async fn a_stop_ends_although_nobody_took_what_the_extra_loops_received() {
    // One message for each receive, and more of them than max_in_flight, as extra loops add slots of their own.
    let (fx, _slow) = slow_receive_fixture(Duration::from_millis(10), 50).await;
    let engine = fx.engine(|c| {
        c.batch_size = 1;
        c.max_in_flight = 11;
        c.extra_poller_slots = 1;
    });
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(engine.stats().metrics["in_flight"], 21);
    tokio::time::timeout(Duration::from_secs(60), engine.stop_receiving(false)).await.expect("the stop hangs");
    assert_eq!(engine.drain_buffered().len(), 21);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn receives_settle_back_to_one_long_poll_once_the_backlog_is_gone() {
    let (fx, slow) = slow_receive_fixture(Duration::from_millis(15), 500).await;
    let engine = fx.engine(|c| {
        c.max_in_flight = 110;
        c.extra_poller_slots = 10;
    });
    handle(&engine, 500, 100, Duration::from_millis(50)).await;
    assert!(slow.receives.take_peak() > 1);
    // Extra receives wait at most a second for messages before they end.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(engine.stats().metrics["pollers"], 1);
    assert_eq!(slow.receives.active(), 1, "one long poll");
    assert_eq!(engine.inner.permits.available_permits(), 100, "the extra slots are taken back");
    slow.receives.take_peak();
    let before = receives(&engine);
    tokio::time::sleep(Duration::from_secs(10)).await;
    let idle = receives(&engine) - before;
    assert!(idle <= 10, "{idle} receives in 10 s of an idle queue (wait_time 1 s)");
    assert_eq!(slow.receives.take_peak(), 1);
    // A new backlog starts extra receives again.
    for i in 0..300 {
        fx.send(&format!("again{i}")).await;
    }
    handle(&engine, 300, 100, Duration::from_millis(50)).await;
    assert!(slow.receives.take_peak() > 1);
    engine.close(true).await;
    assert_eq!(engine.stats().metrics["pollers"], 0);
}

#[tokio::test(start_paused = true)]
async fn slow_handlers_need_no_extra_receives() {
    // Once slow handlers hold the in-flight slots, full batches are rarely free for more receives.
    let (fx, slow) = slow_receive_fixture(Duration::from_millis(15), 1000).await;
    let engine = Arc::new(fx.engine(|c| {
        c.max_in_flight = 110;
        c.extra_poller_slots = 10;
    }));
    let handling = tokio::spawn({
        let engine = engine.clone();
        async move { handle(&engine, 1000, 100, Duration::from_secs(1)).await }
    });
    // At first every handler slot is free: receives run in parallel to fill them.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(slow.receives.take_peak() > 1);
    let receives_before = receives(&engine);
    tokio::time::sleep(Duration::from_secs(5)).await;
    let peak = slow.receives.take_peak();
    assert!(peak <= 3, "{peak} receives at once");
    // 100 messages per second, in nearly full batches.
    assert!(receives(&engine) - receives_before <= 60, "{} receives in 5 s", receives(&engine) - receives_before);
    let (_, unsettled) = handling.await.unwrap();
    assert!(unsettled <= 210, "{unsettled} messages leased at once");
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn stopping_waits_for_the_extra_receives() {
    let (fx, slow) = slow_receive_fixture(Duration::from_millis(15), 1000).await;
    let engine = fx.engine(|c| c.max_in_flight = 200);
    // Nothing is handled: receives fill the in-flight slots.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(slow.receives.take_peak() > 1);
    engine.stop_receiving(false).await;
    assert_eq!(slow.receives.active(), 0);
    assert_eq!(engine.stats().metrics["pollers"], 0);
    let buffered = engine.drain_buffered();
    assert!(buffered.len() <= 200);
    drop(buffered);
    engine.close(true).await;
    assert_eq!(fx.stored().len(), 1000);
}

#[tokio::test(start_paused = true)]
async fn rate_limit_slows_receiving() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..6 {
        fx.send(&format!("m{i}")).await;
    }
    let engine = fx.engine(|c| {
        c.rate_limit = Some(RateLimitConfig { per_second: 2.0, burst: Some(2) });
        c.max_in_flight = 10;
    });
    let started = tokio::time::Instant::now();
    let deliveries = collect(&engine, 6).await;
    assert_eq!(deliveries.len(), 6);
    assert!(started.elapsed() >= Duration::from_millis(1900), "{:?}", started.elapsed());
    for delivery in deliveries {
        delivery.lease.ack().await.unwrap();
    }
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn unwraps_sns_notifications_and_resolves_claim_checks() {
    let offload = OffloadSettings {
        bucket: "payloads".into(),
        key_prefix: "p/".into(),
        threshold: 64,
        always: false,
        max_bytes: None,
        reference: ReferenceMode::S3,
        presign_ttl: 60.0,
        format: PointerFormat::Fanferro,
        encryption: EncryptionSettings::BucketDefault,
        storage_class: None,
        bucket_owner: None,
    };
    let fx = fixture(ClientConfig { offload: Some(offload), ..ClientConfig::default() }).await;
    let backend = fx.client.backend().clone();
    backend.objects.create_bucket("payloads").await.unwrap();
    let topic = backend.sns.create_topic("events", &StringMap::new(), &StringMap::new()).await.unwrap();
    allow_topics(&backend, &fx.url).await;
    backend.sns.subscribe(&topic, "sqs", "arn:aws:sqs:us-east-1:000000000000:work", &StringMap::new()).await.unwrap();
    let mut attributes = MessageAttributes::new();
    attributes.insert("kind".into(), AttributeValue::string("big"));
    let large = "y".repeat(500);
    fx.client
        .publish(
            &Destination::Topic { arn: topic, fifo: false, content_based_deduplication: false, max_message_size: None },
            OutgoingMessage {
                wire: WireMessage::new(Bytes::from(large.clone()), attributes),
                message_id: "m1".into(),
                ..OutgoingMessage::default()
            },
        )
        .await
        .unwrap();
    let engine = fx.engine(|_| {});
    let delivery = collect(&engine, 1).await.remove(0);
    let decoded = delivery.decoded.as_ref().unwrap();
    assert_eq!(body(&delivery), large);
    assert!(decoded.pointer.is_some());
    assert_eq!(decoded.wire.attributes.get("kind"), Some(&AttributeValue::string("big")));
    assert!(!decoded.wire.attributes.contains_key("fanferro.claim-check"));
    assert!(delivery.sns.as_ref().unwrap().topic_arn.ends_with(":events"));
    delivery.lease.ack().await.unwrap();
    engine.close(true).await;
}

/// A client whose payload downloads take two minutes, with one offloaded message in `work`.
async fn slow_download_fixture() -> (Fixture, Arc<SlowDownloads>) {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let slow = Arc::new(SlowDownloads::new(backend.objects.clone(), Duration::from_secs(120)));
    backend.objects = slow.clone();
    let offload = OffloadSettings {
        bucket: "payloads".into(),
        key_prefix: "p/".into(),
        threshold: 64,
        always: true,
        max_bytes: None,
        reference: ReferenceMode::S3,
        presign_ttl: 60.0,
        format: PointerFormat::Fanferro,
        encryption: EncryptionSettings::BucketDefault,
        storage_class: None,
        bucket_owner: None,
    };
    let client =
        Client::with_backend(backend, ClientConfig { offload: Some(offload), ..ClientConfig::default() }).unwrap();
    client.backend().objects.create_bucket("payloads").await.unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    client
        .publish(
            &Destination::Queue {
                url: url.clone(),
                fifo: false,
                content_based_deduplication: false,
                max_message_size: None,
            },
            OutgoingMessage {
                wire: WireMessage::new(Bytes::from("large".repeat(100)), MessageAttributes::new()),
                message_id: "m1".into(),
                ..OutgoingMessage::default()
            },
        )
        .await
        .unwrap();
    (Fixture { broker, client, url }, slow)
}

/// Waits until a download started.
async fn download_started(slow: &SlowDownloads) {
    for _ in 0..100 {
        if slow.gets.active() > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no download started");
}

#[tokio::test(start_paused = true)]
async fn an_aborting_stop_releases_messages_whose_payload_is_still_downloading() {
    // #188: stop_receiving waited for every download, also when it aborted receiving.
    let (fx, slow) = slow_download_fixture().await;
    let engine = fx.engine(|_| {});
    download_started(&slow).await;
    let started = tokio::time::Instant::now();
    engine.stop_receiving(true).await;
    assert!(started.elapsed() < Duration::from_secs(1), "stopped after {:?}", started.elapsed());
    assert!(engine.drain_buffered().is_empty());
    tokio::time::sleep(Duration::from_millis(100)).await;
    let stored = fx.stored();
    assert_eq!(stored.len(), 1);
    assert!(!stored[0].in_flight, "the message is visible again");
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_graceful_stop_waits_for_downloads_and_hands_the_message_over() {
    let (fx, slow) = slow_download_fixture().await;
    let engine = fx.engine(|_| {});
    download_started(&slow).await;
    let started = tokio::time::Instant::now();
    engine.stop_receiving(false).await;
    assert!(started.elapsed() >= Duration::from_secs(100));
    let buffered = engine.drain_buffered();
    assert_eq!(buffered.len(), 1);
    assert_eq!(body(&buffered[0]), "large".repeat(100));
    assert_eq!(engine.stats().metrics["buffered"], 0);
    buffered[0].lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn an_abort_cuts_short_a_graceful_stop_waiting_for_a_download() {
    let (fx, slow) = slow_download_fixture().await;
    let engine = Arc::new(fx.engine(|_| {}));
    download_started(&slow).await;
    let graceful = tokio::spawn({
        let engine = engine.clone();
        async move { engine.stop_receiving(false).await }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!graceful.is_finished());
    engine.stop_receiving(true).await;
    tokio::time::timeout(Duration::from_secs(1), graceful).await.unwrap().unwrap();
    assert!(engine.drain_buffered().is_empty());
    engine.close(true).await;
    assert!(!fx.stored()[0].in_flight, "the message is visible again");
}

#[tokio::test(start_paused = true)]
async fn subscription_confirmations_are_handled_internally() {
    let fx = fixture(ClientConfig::default()).await;
    fx.client.events().set_enabled(&[EventKind::ConfigWarning]);
    fx.send(&signed(r#"{"Type":"SubscriptionConfirmation","MessageId":"1","Token":"t","TopicArn":"arn:aws:sns:us-east-1:000000000000:x","Message":"confirm"}"#))
        .await;
    fx.send("regular").await;
    let engine = fx.engine(|_| {});
    let deliveries = collect(&engine, 1).await;
    assert_eq!(body(&deliveries[0]), "regular");
    deliveries[0].lease.ack().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(fx.stored().is_empty());
    let events = fx.client.events().drain(10);
    assert!(events.iter().any(|e| e.kind == EventKind::ConfigWarning && e.message.contains("auto_confirm")));
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn unsubscribe_confirmations_are_reported_as_such() {
    let fx = fixture(ClientConfig::default()).await;
    fx.client.events().set_enabled(&[EventKind::ConfigWarning]);
    fx.send(&signed(r#"{"Type":"UnsubscribeConfirmation","MessageId":"1","Token":"t","TopicArn":"arn:aws:sns:us-east-1:000000000000:x","Message":"unsubscribed"}"#))
        .await;
    let engine = fx.engine(|_| {});
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(fx.stored().is_empty(), "control messages are deleted");
    let events = fx.client.events().drain(10);
    let warning = events.iter().find(|e| e.kind == EventKind::ConfigWarning).unwrap();
    assert!(warning.message.contains("unsubscribe confirmation"), "{}", warning.message);
    assert!(!warning.message.contains("auto_confirm"));
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn decode_failures_are_delivered_with_errors() {
    let fx = fixture(ClientConfig::default()).await;
    let mut attributes = MessageAttributes::new();
    attributes.insert("fanferro.encoding".into(), AttributeValue::string("base64"));
    fx.client
        .backend()
        .sqs
        .send_message(&fx.url, SendRequest { body: "%%% not base64".into(), attributes, ..SendRequest::default() })
        .await
        .unwrap();
    let engine = fx.engine(|_| {});
    let delivery = collect(&engine, 1).await.remove(0);
    assert!(delivery.decoded.is_err());
    assert_eq!(engine.stats().metrics["decode_failures"], 1);
    delivery.lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn envelopes_are_unwrapped_while_decoding() {
    use crate::envelope::{CloudEventsJson, Envelope, EnvelopeSet, RawEnvelope};
    use crate::types::Payload;

    let fx = fixture(ClientConfig::default()).await;
    let payload = Payload {
        data: Bytes::from_static(br#"{"n":1}"#),
        content_type: Some("application/json".into()),
        message_type: Some("orders.created".into()),
        id: Some("m-1".into()),
        ..Payload::default()
    };
    let send = |wire: WireMessage| {
        let request = SendRequest {
            body: String::from_utf8(wire.body.to_vec()).unwrap(),
            attributes: wire.attributes,
            ..SendRequest::default()
        };
        fx.client.backend().sqs.send_message(&fx.url, request)
    };
    send(CloudEventsJson::default().wrap(&payload).unwrap()).await.unwrap();
    send(RawEnvelope::default().wrap(&payload).unwrap()).await.unwrap();
    let mut broken = CloudEventsJson::default().wrap(&payload).unwrap();
    broken.body = Bytes::from_static(br#"{"specversion":"1.0"}"#);
    send(broken).await.unwrap();

    let mut config = ConsumerConfig::new(fx.url.clone());
    config.wait_time = 1.0;
    let envelopes = EnvelopeSet::default_set();
    let engine = ConsumerEngine::with_envelopes(&fx.client, config, Some(envelopes)).unwrap();
    engine.start().unwrap();
    let deliveries = collect(&engine, 3).await;
    let mut seen = Vec::new();
    for delivery in &deliveries {
        match &delivery.unwrapped {
            Unwrapped::Payload { payload: unwrapped, envelope } => {
                assert_eq!(unwrapped.data, payload.data);
                assert_eq!(unwrapped.id, payload.id);
                assert_eq!(unwrapped.message_type, payload.message_type);
                seen.push(*envelope);
            }
            Unwrapped::Failed(error) => {
                assert!(matches!(error, Error::Envelope(_)), "{error}");
                seen.push(usize::MAX);
            }
            other => panic!("unexpected outcome {other:?}"),
        }
        delivery.lease.ack().await.unwrap();
    }
    seen.sort_unstable();
    assert_eq!(seen, [0, 3, usize::MAX], "CloudEvents, raw and a malformed CloudEvent");
    engine.close(true).await;

    // Without a matching envelope, and without envelopes at all.
    fx.send("plain").await;
    let mut config = ConsumerConfig::new(fx.url.clone());
    config.wait_time = 1.0;
    let only_cloudevents = EnvelopeSet::new(vec![Arc::new(CloudEventsJson::default())]);
    let engine = ConsumerEngine::with_envelopes(&fx.client, config, Some(only_cloudevents)).unwrap();
    engine.start().unwrap();
    let delivery = collect(&engine, 1).await.remove(0);
    assert!(matches!(&delivery.unwrapped, Unwrapped::Unrecognised { tried } if tried == "cloudevents"));
    delivery.lease.release().await.unwrap();
    engine.close(true).await;
    let engine = fx.engine(|_| {});
    let delivery = collect(&engine, 1).await.remove(0);
    assert!(matches!(delivery.unwrapped, Unwrapped::NotAttempted));
    delivery.lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn receive_errors_back_off_and_recover() {
    let fx = fixture(ClientConfig::default()).await;
    fx.client.events().set_enabled(&[EventKind::ReceiveFailed]);
    let missing = "memory://us-east-1/000000000000/not-yet".to_string();
    let mut config = ConsumerConfig::new(missing.clone());
    config.wait_time = 1.0;
    let engine = ConsumerEngine::new(&fx.client, config).unwrap();
    engine.start().unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(engine.stats().metrics["receive_errors"] >= 2);
    fx.client.backend().sqs.create_queue("not-yet", &StringMap::new(), &StringMap::new()).await.unwrap();
    fx.client
        .backend()
        .sqs
        .send_message(&missing, SendRequest { body: "finally".into(), ..SendRequest::default() })
        .await
        .unwrap();
    let delivery = collect_within(&engine, 1, Duration::from_secs(120)).await.remove(0);
    assert_eq!(body(&delivery), "finally");
    delivery.lease.ack().await.unwrap();
    assert!(fx.client.events().drain(100).iter().any(|e| e.kind == EventKind::ReceiveFailed));
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn an_outage_is_reported_once_a_minute_and_over_within_seconds() {
    // Ten receive loops fail for an hour, a message is in a handler all the while.
    let fx = fixture(ClientConfig::default()).await;
    fx.client.events().set_enabled(&[EventKind::ReceiveFailed, EventKind::LeaseExtensionFailed]);
    fx.send("busy").await;
    let engine = fx.engine(|c| {
        c.pollers = 10;
        c.max_in_flight = 100;
    });
    let _busy = collect(&engine, 1).await;
    fx.broker.fail(Fault::new("sqs:*", "InternalError")).unwrap();
    tokio::time::sleep(Duration::from_secs(3600)).await;
    let events = fx.client.events().drain(100_000);
    for kind in [EventKind::ReceiveFailed, EventKind::LeaseExtensionFailed] {
        let count = events.iter().filter(|event| event.kind == kind).count();
        assert!((55..=61).contains(&count), "{count} of {kind:?}");
    }
    let health = engine.receive_health();
    let failures = health.consecutive_failures;
    let last = events.iter().rfind(|event| event.kind == EventKind::ReceiveFailed).unwrap();
    let FieldValue::Int(reported) = last.fields["consecutive_failures"] else { panic!("{last:?}") };
    assert!(reported > i64::from(failures) * 9 / 10, "{reported}: of the consumer, not of one loop");
    // Neither a storm nor a long wait: each loop pauses for up to 10 s.
    assert!((10 * 360..10 * 1200).contains(&failures), "{failures} receives");

    fx.broker.clear_faults();
    fx.send("after").await;
    let began = Instant::now();
    // The lease of "busy" lapsed in that hour, so a receive may get it again before the heartbeat hides it.
    let mut received = collect_within(&engine, 1, Duration::from_secs(60)).await;
    if body(&received[0]) == "busy" {
        received.extend(collect_within(&engine, 1, Duration::from_secs(60)).await);
    }
    assert_eq!(body(received.last().unwrap()), "after");
    assert!(began.elapsed() <= Duration::from_secs(10), "{:?}", began.elapsed());
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn long_polls_that_are_cut_short_do_not_become_a_storm() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    backend.sqs = Arc::new(OddReceives::new(backend.sqs.clone(), OddReceive::Hurried));
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let engine = Fixture { broker, client, url }.engine(|c| c.wait_time = 20.0);
    tokio::time::sleep(Duration::from_millis(9_500)).await;
    assert_eq!(engine.stats().metrics["receive_requests"], 10);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn messages_behind_one_that_keeps_coming_back_are_not_received_with_it() {
    let fixture = fifo_fixture(ClientConfig::default()).await;
    for body in ["failing", "second", "third"] {
        fixture.send(body).await;
    }
    let engine = fixture.engine(|_| {});
    let mut received = Vec::new();
    for _ in 0..8 {
        // Its handler fails, and what waited behind it is handed back, as the Python consumer does.
        let mut deliveries = collect_within(&engine, 1, Duration::from_secs(90)).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        deliveries.extend(engine.drain_buffered());
        received.push(deliveries.len());
        assert_eq!(deliveries[0].message().body, "failing");
        for later in &deliveries[1..] {
            later.lease.release().await.unwrap();
        }
        deliveries[0].lease.nack(Duration::from_secs(60)).await.unwrap();
    }
    assert_eq!(received, [3, 3, 3, 1, 1, 1, 1, 1]);
    let counts = |stored: Vec<crate::backend::memory::MessageSnapshot>| -> Vec<u32> {
        stored.iter().map(|message| message.receive_count).collect()
    };
    assert_eq!(counts(fixture.stored()), [8, 3, 3]);

    // Once it is gone, those behind it are received together again after a while.
    collect_within(&engine, 1, Duration::from_secs(90)).await[0].lease.ack().await.unwrap();
    for _ in 0..2 {
        let next = collect_within(&engine, 1, Duration::from_secs(90)).await;
        assert_eq!(next.len(), 1);
        next[0].lease.ack().await.unwrap();
    }
    tokio::time::sleep(poller::ONE_BY_ONE + Duration::from_secs(25)).await;
    for body in ["fourth", "fifth", "sixth"] {
        fixture.send(body).await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(engine.drain_buffered().len(), 3);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_message_that_has_long_been_coming_back_keeps_receives_at_one_for_longer() {
    // Of many processes each gets it only now and then: after 15 minutes they received those behind it along again.
    let fixture = fifo_fixture(ClientConfig::default()).await;
    for body in ["failing", "second"] {
        fixture.send(body).await;
    }
    let engine = fixture.engine(|_| {});
    let received: Vec<_> = collect(&engine, 2).await.iter().map(|delivery| delivery.message().clone()).collect();
    let window = |count: u32, minutes: i64, one: bool| {
        let now = time::OffsetDateTime::now_utc();
        let mut messages = received.clone();
        messages[0].system.approximate_receive_count = count;
        messages[0].system.approximate_first_receive_timestamp = Some(now - time::Duration::minutes(minutes));
        poller::one_by_one_for(&messages[..if one { 1 } else { 2 }], one, now).map(|window| window.as_secs() / 60)
    };
    assert_eq!(window(2, 40, false), None);
    for one in [false, true] {
        assert_eq!([-5, 1, 40, 600].map(|minutes| window(3, minutes, one)), [15, 15, 40, 60].map(Some));
    }
    let mut unknown = received.clone();
    unknown[0].system.approximate_receive_count = 3;
    unknown[0].system.approximate_first_receive_timestamp = None;
    let least = poller::one_by_one_for(&unknown, false, time::OffsetDateTime::now_utc());
    assert_eq!(least, Some(poller::ONE_BY_ONE));
    engine.inner.receive_one_by_one(poller::ONE_BY_ONE_AT_MOST);
    let until = *engine.inner.one_by_one_until.lock();
    engine.inner.receive_one_by_one(poller::ONE_BY_ONE);
    assert_eq!(*engine.inner.one_by_one_until.lock(), until, "a younger message cut it short");
    engine.close(true).await;

    // And the receive loop asks for it: the queue's clock says that this one has been coming back for 40 minutes.
    let mut backend = fixture.broker.backend();
    backend.sqs = Arc::new(OddSends::new(backend.sqs.clone(), time::Duration::minutes(40), 0));
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let engine = Fixture { client, ..fixture }.engine(|_| {});
    for _ in 0..2 {
        for delivery in collect(&engine, 2).await {
            delivery.lease.release().await.unwrap();
        }
    }
    let _held = collect(&engine, 1).await;
    let left = engine.inner.one_by_one_until.lock().unwrap() - Instant::now();
    assert!(left > Duration::from_secs(39 * 60), "{left:?}");
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_message_that_keeps_coming_back_alone_leaves_receives_full() {
    let fixture = fifo_fixture(ClientConfig::default()).await;
    let send = |group: &str, body: String| SendRequest {
        body: body.clone(),
        group_id: Some(group.into()),
        deduplication_id: Some(body),
        ..SendRequest::default()
    };
    let sqs = fixture.client.backend().sqs.clone();
    sqs.send_message(&fixture.url, send("failing", "failing".into())).await.unwrap();
    let engine = fixture.engine(|_| {});
    for _ in 0..5 {
        collect(&engine, 1).await[0].lease.nack(Duration::from_secs(1)).await.unwrap();
    }
    for index in 0..10 {
        sqs.send_message(&fixture.url, send(&format!("g{index}"), index.to_string())).await.unwrap();
    }
    let received = engine.stats().metrics["receive_requests"];
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(engine.drain_buffered().len(), 10);
    assert!(engine.stats().metrics["receive_requests"] - received <= 3, "{:?}", engine.stats());
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_fifo_receive_whose_answer_was_lost_is_repeated_with_its_attempt_id() {
    // Its messages are in flight: only the same attempt gets them again before their visibility runs out. The
    // later ones are receives of extra loops, which end with a failure.
    for after in 0..3 {
        let broker = MemoryBroker::new("us-east-1", "000000000000");
        let mut backend = broker.backend();
        backend.sqs = Arc::new(OddReceives::new(backend.sqs.clone(), OddReceive::LosesAnswer(after)));
        let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
        let sqs = client.backend().sqs.clone();
        let fifo = StringMap::from([("FifoQueue".to_string(), "true".to_string())]);
        let url = sqs.create_queue("work.fifo", &fifo, &StringMap::new()).await.unwrap();
        for n in 0..30 {
            let id = Some(n.to_string());
            let request =
                SendRequest { body: n.to_string(), group_id: id.clone(), deduplication_id: id, ..Default::default() };
            sqs.send_message(&url, request).await.unwrap();
        }
        let engine = Fixture { broker, client, url }.engine(|c| {
            c.visibility_timeout = 600.0;
            c.max_in_flight = 30;
        });
        let deliveries = collect_within(&engine, 30, Duration::from_secs(10)).await;
        assert_eq!(deliveries.len(), 30, "after {after}");
        assert_eq!(engine.stats().metrics["receive_errors"], 1);
        ack_all(deliveries).await;
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn an_attempt_id_is_kept_for_as_long_as_its_messages_are_in_flight() {
    let fx = fifo_fixture(ClientConfig::default()).await;
    for (visibility, kept) in [(30, 50), (3600, 300)] {
        let engine = fx.engine(|c| {
            c.wait_time = 20.0;
            c.visibility_timeout = f64::from(visibility);
        });
        engine.stop_receiving(true).await;
        let attempt = engine.inner.receive_attempt();
        engine.inner.failed_attempts.lock().push(attempt.clone());
        tokio::time::advance(Duration::from_secs(kept - 1)).await;
        assert_eq!(engine.inner.receive_attempt(), attempt);
        engine.inner.failed_attempts.lock().push(attempt.clone());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_ne!(engine.inner.receive_attempt(), attempt);
        engine.close(true).await;
    }
}

/// Receives up to ten messages of `fx`'s queue directly and converts them into the records an
/// AWS Lambda event source mapping would hand a function (and back).
async fn lambda_records(fx: &Fixture) -> Vec<ReceivedMessage> {
    let request = crate::backend::ReceiveRequest {
        queue_url: fx.url.clone(),
        max_messages: 10,
        wait_time: Duration::ZERO,
        visibility_timeout: Some(Duration::from_secs(30)),
        attempt_id: None,
        repeats: false,
        unanswered: None,
    };
    let received = fx.client.backend().sqs.receive_messages(request).await.unwrap();
    received
        .iter()
        .map(|message| {
            let record = records::SqsEventRecord::from_received(message, "arn:aws:sqs:us-east-1:000000000000:work");
            let record: records::SqsEventRecord =
                serde_json::from_value(serde_json::to_value(record).unwrap()).unwrap();
            record.into_received().unwrap()
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn external_records_record_deletes_and_send_visibility_changes() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..4 {
        fx.send(&format!("m{i}")).await;
    }
    let records = lambda_records(&fx).await;
    assert_eq!(records.len(), 4);
    let engine = fx.engine(|c| {
        c.external = true;
        c.heartbeat.enabled = false;
    });
    let mut deliveries = Vec::new();
    for record in engine.accept_records(records).unwrap() {
        deliveries.push(record.decode(None).await.unwrap());
    }
    assert_eq!(deliveries.iter().map(body).collect::<Vec<_>>(), ["m0", "m1", "m2", "m3"]);
    let [first, second, third, fourth] = <[Delivery; 4]>::try_from(deliveries).unwrap().map(Arc::new);
    first.lease.ack().await.unwrap();
    let late = first.lease.extend(Duration::from_secs(60)).await.unwrap_err();
    assert!(late.to_string().contains("already settled"), "{late}");
    fourth.ack_in_background().unwrap();
    engine.wait_settlements().await;
    second.lease.nack(Duration::from_secs(5)).await.unwrap();
    drop(third); // left to time out: whoever received it reports it as failed
    let deleted = engine.take_deleted();
    assert_eq!(deleted, [first.message().receipt_handle.clone(), fourth.message().receipt_handle.clone()]);
    assert!(engine.take_deleted().is_empty(), "taken once");
    // Nothing deleted: the receiver deletes what the function reports as processed.
    assert_eq!(fx.stored().len(), 4);
    tokio::time::sleep(Duration::from_secs(6)).await;
    let visible: Vec<String> = fx.stored().into_iter().filter(|m| !m.in_flight).map(|m| m.body).collect();
    assert_eq!(visible, ["m1"], "the retry's visibility change was sent; the dropped message was left");
    let stats = engine.stats();
    assert_eq!(stats.metrics["receive_requests"], 0);
    assert_eq!(stats.metrics["delete_requests"], 0);
    assert_eq!(stats.metrics["messages_acked"], 2);
    assert_eq!(stats.metrics["messages_retried"], 1);
    assert_eq!(stats.metrics["in_flight"], 0);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_record_whose_payload_does_not_come_in_time_is_unfetched_and_holds_up_no_other() {
    let (fx, _slow) = slow_download_fixture().await;
    fx.client.events().set_enabled(&[EventKind::PayloadUnavailable]);
    fx.send("small").await;
    let engine = fx.engine(|c| {
        c.external = true;
        c.heartbeat.enabled = false;
    });
    let mut records = engine.accept_records(lambda_records(&fx).await).unwrap();
    records.sort_by_key(|record| record.message().body != "small");
    let [small, large] = <[AcceptedRecord; 2]>::try_from(records).unwrap();
    let begun = Instant::now();
    let until = Some(begun + Duration::from_secs(9));
    let late = async {
        let delivery = large.decode(until).await.unwrap();
        (delivery, begun.elapsed())
    };
    let other = async {
        let delivery = small.decode(until).await.unwrap();
        (body(&delivery), begun.elapsed())
    };
    let ((late, waited), other) = tokio::join!(late, other);
    assert_eq!(other, ("small".to_owned(), Duration::ZERO));
    assert_eq!(waited, Duration::from_secs(9), "the download takes 120 s");
    assert!(late.unfetched() && !late.unasked(), "{:?}", late.decoded);
    assert!(late.decoded.as_ref().unwrap_err().to_string().contains("before the invocation's time ran out"));
    assert_eq!(engine.receive_health().payloads.failures, 1);
    assert_eq!(fx.client.events().drain(10).len(), 1, "payload.unavailable");
    late.lease.nack(Duration::ZERO).await.unwrap();

    // After the third invocation S3 is known to be silent: the next one does not wait for it.
    let mut waited = Vec::new();
    for _ in 0..3 {
        let begun = Instant::now();
        let record = engine.accept_records(lambda_records(&fx).await).unwrap().pop().unwrap();
        let delivery = record.decode(Some(begun + Duration::from_secs(9))).await.unwrap();
        waited.push((delivery.unasked(), begun.elapsed().as_secs()));
        delivery.lease.nack(Duration::ZERO).await.unwrap();
    }
    assert_eq!(waited, [(false, 9), (false, 9), (true, 0)]);
    engine.close(true).await;
}

/// Certificates whose endpoint accepts the connection and says nothing.
#[derive(Debug)]
struct SilentHttp;

#[async_trait::async_trait]
impl crate::backend::HttpFetch for SilentHttp {
    async fn get(&self, _url: &str, _max_bytes: usize) -> Result<Bytes> {
        std::future::pending().await
    }
}

#[tokio::test(start_paused = true)]
async fn a_record_whose_certificate_does_not_come_in_time_is_unfetched() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    backend.http = Arc::new(SilentHttp);
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.send(&signed(
        r#"{"Type":"Notification","MessageId":"1","TopicArn":"arn:aws:sns:us-east-1:000000000000:orders","Message":"placed","Timestamp":"2026-12-15T00:00:00.000Z"}"#,
    ))
    .await;
    let engine = fx.engine(|c| {
        c.external = true;
        c.heartbeat.enabled = false;
    });
    let begun = Instant::now();
    let record = engine.accept_records(lambda_records(&fx).await).unwrap().pop().unwrap();
    let delivery = record.decode(Some(begun + Duration::from_secs(9))).await.unwrap();
    assert_eq!(begun.elapsed(), Duration::from_secs(9));
    assert!(delivery.unfetched(), "{:?}", delivery.decoded);
    assert_eq!(engine.receive_health().sns_certificates.failures, 1);
    delivery.lease.nack(Duration::from_secs(10)).await.unwrap();
    engine.close(true).await;
}

/// So a consumer of 0.14, which does not unwrap a notification with the attribute, still reads those of fanferro.
#[tokio::test(start_paused = true)]
async fn a_notification_that_could_not_be_read_keeps_to_the_id_that_its_publisher_gave() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    backend.http = Arc::new(SilentHttp);
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    let engine = fx.engine(|c| {
        c.external = true;
        c.heartbeat.enabled = false;
    });
    for (attributes, named) in
        [("", true), (r#","MessageAttributes":{"fanferro.id":{"Type":"String","Value":"the publisher's"}}"#, false)]
    {
        let notification = format!(
            r#"{{"Type":"Notification","MessageId":"1","TopicArn":"arn:aws:sns:us-east-1:000000000000:orders","Message":"placed","Timestamp":"2026-12-15T00:00:00.000Z"{attributes}}}"#
        );
        fx.send(&signed(&notification)).await;
        let record = engine.accept_records(lambda_records(&fx).await).unwrap().pop().unwrap();
        let delivery = record.decode(Some(Instant::now() + Duration::from_secs(9))).await.unwrap();
        assert!(delivery.unfetched(), "{:?}", delivery.decoded);
        delivery.lease.requeue(Some(Duration::from_secs(60)), 1, None).await.unwrap();
        let copy = fx.stored().pop().unwrap();
        assert_eq!(copy.attributes.contains_key(reserved::SQS_ID), named, "{attributes}");
        fx.client.backend().sqs.purge_queue(&fx.url).await.unwrap();
        tokio::time::sleep(Duration::from_secs(61)).await; // SQS takes a purge a minute
    }
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn only_external_engines_accept_records() {
    let fx = fixture(ClientConfig::default()).await;
    let engine = fx.engine(|_| {});
    let error = engine.accept_records(Vec::new()).unwrap_err();
    assert!(error.to_string().contains("external"), "{error}");
    engine.close(true).await;
    let mut config = ConsumerConfig::new(fx.url.clone());
    config.external = true;
    let engine = ConsumerEngine::new(&fx.client, config).unwrap();
    let error = engine.accept_records(Vec::new()).unwrap_err();
    assert!(error.to_string().contains("created"), "{error}");
}

/// The id is beside the notification, which is unwrapped nevertheless, and stays the first one.
#[tokio::test(start_paused = true)]
async fn copies_of_a_wrapped_notification_name_its_first_sqs_id() {
    let fx = fixture(ClientConfig::default()).await;
    let engine = fx.engine(|_| {});
    let notification = r#"{"Type":"Notification","MessageId":"1","TopicArn":"arn:aws:sns:us-east-1:000000000000:x","Message":"placed"}"#;
    fx.send(&signed(notification)).await;
    let mut first = None;
    for attempt in 1..4 {
        let delivery = collect(&engine, 1).await.remove(0);
        let wire = &delivery.decoded.as_ref().unwrap().wire;
        assert_eq!(&wire.body[..], b"placed");
        assert_eq!(wire.attributes.get(reserved::SQS_ID), first.as_ref());
        first.get_or_insert_with(|| AttributeValue::string(delivery.message().message_id.clone()));
        if attempt < 3 {
            delivery.lease.requeue(None, attempt, None).await.unwrap();
        } else {
            delivery.lease.ack().await.unwrap();
        }
    }
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn decoding_keeps_the_body_intact_and_shares_a_raw_one() {
    let fx = fixture(ClientConfig::default()).await;
    let raw = "raw héllo";
    fx.send(raw).await;
    let request = SendRequest {
        body: "AAEC/w==".into(),
        attributes: [(reserved::ENCODING.to_string(), AttributeValue::string("base64"))].into(),
        ..SendRequest::default()
    };
    fx.client.backend().sqs.send_message(&fx.url, request).await.unwrap();
    fx.send(
        &signed(r#"{"Type":"Notification","MessageId":"1","TopicArn":"arn:aws:sns:us-east-1:000000000000:x","Message":"wrapped \"body\""}"#),
    )
    .await;
    let engine = fx.engine(|config| config.fifo = false);
    let deliveries = collect(&engine, 3).await;
    let mut bodies: Vec<&[u8]> =
        deliveries.iter().map(|delivery| &delivery.decoded.as_ref().unwrap().wire.body[..]).collect();
    bodies.sort();
    let mut expected: Vec<&[u8]> = vec![raw.as_bytes(), &[0, 1, 2, 255], b"wrapped \"body\""];
    expected.sort();
    assert_eq!(bodies, expected);
    let delivery = deliveries.iter().find(|delivery| delivery.lease.message.body == raw).unwrap();
    let wire = &delivery.decoded.as_ref().unwrap().wire;
    assert_eq!(wire.body.as_ptr(), delivery.lease.message.body.as_ptr(), "the raw body is shared, not copied");
    for delivery in &deliveries {
        delivery.lease.mark_active();
        delivery.lease.ack().await.unwrap();
    }
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn receive_health_counts_failures_and_resets_on_success() {
    let fx = fixture(ClientConfig::default()).await;
    let engine = fx.engine(|_| {});
    tokio::time::sleep(Duration::from_secs(2)).await;
    let health = engine.receive_health();
    let first_success = health.last_receive_at.expect("an empty receive is a successful one");
    assert_eq!(health.consecutive_failures, 0);
    assert!(health.last_error.is_none());
    assert!(health.receive_gap <= Duration::from_secs(1), "{:?}", health.receive_gap);

    // The queue is deleted under the running engine: every receive fails.
    fx.client.backend().sqs.delete_queue(&fx.url).await.unwrap();
    tokio::time::sleep(Duration::from_secs(10)).await;
    let health = engine.receive_health();
    assert!(health.consecutive_failures >= 3, "{}", health.consecutive_failures);
    assert_eq!(i64::from(health.consecutive_failures), engine.stats().metrics["receive_errors"]);
    let failure = health.last_error.expect("the last receive error");
    assert!(failure.error.is_not_found(), "{}", failure.error);
    assert!(!failure.error.is_retryable());
    assert!(health.receive_gap >= Duration::from_secs(9), "{:?}", health.receive_gap);
    assert!(health.last_receive_at.is_some_and(|at| at <= failure.at));

    // Recreated (SQS refuses the name for 60 seconds): the next receive succeeds again.
    tokio::time::sleep(Duration::from_secs(60)).await;
    fx.client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    tokio::time::sleep(Duration::from_secs(35)).await;
    let health = engine.receive_health();
    assert_eq!(health.consecutive_failures, 0);
    assert!(health.last_receive_at.is_some_and(|at| at > first_success));
    assert!(health.receive_gap <= Duration::from_secs(1), "{:?}", health.receive_gap);
    assert!(health.last_error.is_some(), "the last error stays known");
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn receive_gap_leaves_out_waiting_for_slots_and_pauses() {
    let fx = fixture(ClientConfig::default()).await;
    for i in 0..3 {
        fx.send(&format!("m{i}")).await;
    }
    // Every in-flight slot taken by messages that are not settled: no receive while they are.
    let engine = fx.engine(|config| config.max_in_flight = 3);
    let deliveries = collect(&engine, 3).await;
    assert_eq!(deliveries.len(), 3);
    tokio::time::sleep(Duration::from_secs(120)).await;
    let health = engine.receive_health();
    assert!(health.receive_gap <= Duration::from_secs(1), "{:?}", health.receive_gap);
    for delivery in &deliveries {
        delivery.lease.mark_active();
        delivery.lease.ack().await.unwrap();
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(engine.receive_health().receive_gap <= Duration::from_secs(1));

    engine.pause();
    tokio::time::sleep(Duration::from_secs(120)).await;
    assert!(engine.receive_health().receive_gap <= Duration::from_secs(1));
    engine.resume();
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(engine.receive_health().receive_gap <= Duration::from_secs(1));
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_receive_that_begins_after_a_long_wait_does_not_make_a_gap_of_it() {
    // The consumer was busy for minutes: a probe that asks just as it receives again must not restart it.
    let fx = fixture(ClientConfig::default()).await;
    let engine = fx.engine(|config| {
        config.external = true; // no receive loop of its own
        config.heartbeat.enabled = false;
    });
    let gap = || engine.inner.health.lock().gap(Instant::now());
    let first = engine.inner.not_receiving();
    let second = engine.inner.not_receiving();
    tokio::time::sleep(Duration::from_secs(300)).await;
    drop(first);
    tokio::time::sleep(Duration::from_secs(300)).await;
    drop(second);
    assert_eq!(gap(), Duration::ZERO);
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(gap(), Duration::from_secs(5), "since it receives again");
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn slots_that_extra_receive_loops_added_are_taken_back_before_more_is_received() {
    // Else more and more messages are in flight at once.
    let fx = fixture(ClientConfig::default()).await;
    let engine = fx.engine(|config| {
        config.external = true;
        config.heartbeat.enabled = false;
    });
    let inner = &engine.inner;
    let own = inner.permits.available_permits();
    let slots = |added| inner.poller_slot(&mut inner.pollers.lock(), added);
    let extra = slots(10);
    assert_eq!(inner.permits.available_permits(), own + 10);
    let all = u32::try_from(own + 10).unwrap();
    let in_flight = inner.permits.clone().try_acquire_many_owned(all).unwrap();
    drop(extra); // its messages are still being handled
    drop(in_flight);
    let next = slots(4);
    assert_eq!(inner.permits.available_permits(), own + 10, "four of the ten are used again");
    inner.trim_permits();
    assert_eq!(inner.permits.available_permits(), own + 4);
    drop(next);
    assert_eq!(inner.permits.available_permits(), own);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn messages_released_beside_an_orphaned_poll_stay_away_for_whole_seconds() {
    let fx = fixture(ClientConfig::default()).await;
    let engine = fx.engine(|config| {
        config.external = true;
        config.heartbeat.enabled = false;
    });
    let floor = |seconds| engine.inner.visibility_floor(Duration::from_secs(seconds)).as_secs();
    assert_eq!(floor(0), 0);
    *engine.inner.orphaned_receives_until.lock() = Some(Instant::now() + Duration::from_millis(2_500));
    // SQS takes whole seconds: after two, the poll would still get the message.
    assert_eq!((floor(0), floor(30)), (3, 30));
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert_eq!(floor(0), 0);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_message_damaged_on_its_way_from_sqs_fails_to_decode() {
    let fx = fixture(ClientConfig::default()).await;
    let mut attributes = MessageAttributes::new();
    attributes.insert("tenant".into(), AttributeValue::string("acme"));
    let engine = fx.engine(|config| {
        config.external = true;
        config.heartbeat.enabled = false;
        config.verify_md5 = true;
    });
    let (body_md5, attributes_md5) = (md5_of_body("m"), md5_of_attributes(&attributes));
    let wrong = "0".repeat(32);
    for (with_attributes, of_body, of_attributes, good) in [
        (true, Some(&body_md5), Some(&attributes_md5), true),
        (true, None, None, true), // a record may come without them
        (false, Some(&body_md5), None, true),
        (true, Some(&wrong), Some(&attributes_md5), false),
        (true, Some(&body_md5), Some(&wrong), false),
        (false, Some(&wrong), None, false),
    ] {
        fx.send("m").await;
        let mut record = lambda_records(&fx).await.remove(0);
        record.attributes = if with_attributes { attributes.clone() } else { MessageAttributes::new() };
        record.md5_of_body = of_body.cloned();
        record.md5_of_message_attributes = of_attributes.cloned();
        let delivery = engine.accept_records(vec![record]).unwrap().remove(0).decode(None).await.unwrap();
        let case = format!("{with_attributes} {of_body:?} {of_attributes:?}: {:?}", delivery.decoded);
        assert_eq!(delivery.decoded.is_ok(), good, "{case}");
        assert!(good || matches!(delivery.decoded, Err(Error::Checksum(_))), "{case}");
        delivery.lease.ack().await.unwrap();
    }
    engine.close(true).await;
}

/// An SNS document signed as the memory broker signs those it delivers.
fn signed(document: &str) -> String {
    MemoryBroker::sign_sns_document(document).unwrap()
}

#[tokio::test(start_paused = true)]
async fn sns_documents_that_sns_did_not_sign_fail_to_decode() {
    // Whoever can send to the queue can write a notification of any topic, without SNS's signature.
    let forged = r#"{"Type":"Notification","MessageId":"1","TopicArn":"arn:aws:sns:us-east-1:000000000000:admin","Message":"drop","Timestamp":"2026-12-15T00:00:00.000Z"}"#;
    let fx = fixture(ClientConfig::default()).await;
    fx.send(forged).await;
    let wrongly_signed = signed(forged).replace(r#""Message":"drop""#, r#""Message":"drop all""#);
    fx.send(&wrongly_signed).await;
    fx.send(&signed(forged)).await;
    let engine = fx.engine(|_| {});
    let deliveries = collect(&engine, 3).await;
    let mut outcomes: Vec<String> = deliveries
        .iter()
        .map(|delivery| match &delivery.decoded {
            Ok(decoded) => format!("ok {}", String::from_utf8_lossy(&decoded.wire.body)),
            Err(error) => error.to_string(),
        })
        .collect();
    outcomes.sort();
    let health = engine.receive_health();
    let failed = [&health.sns_certificates, &health.foreign_certificates].map(|fetches| fetches.last_error.is_some());
    assert_eq!(failed, [false, false], "a forged message is no outage of the SNS endpoint");
    assert!(outcomes[0].contains("SNS message is not signed"), "{outcomes:?}");
    assert!(outcomes[1].contains("does not verify"), "{outcomes:?}");
    assert_eq!(outcomes[2], "ok drop");
    assert!(deliveries.iter().filter(|delivery| delivery.sns.is_some()).count() == 1, "only the signed one is SNS's");
    for delivery in &deliveries {
        delivery.lease.mark_active();
        delivery.lease.ack().await.unwrap();
    }
    engine.close(true).await;

    // SNS does not sign the notifications of FIFO topics: unwrapped, but not as proven to be SNS's.
    // One with a signature must verify, and so must a confirmation.
    let fifo = forged.replace(":admin", ":admin.fifo");
    let fx = fixture(ClientConfig::default()).await;
    fx.send(&fifo).await;
    fx.send(&signed(&fifo)).await;
    fx.send(&wrongly_signed.replace(":admin", ":admin.fifo")).await;
    fx.send(&fifo.replace(r#""Type":"Notification""#, r#""Type":"SubscriptionConfirmation","Token":"t""#)).await;
    let engine = fx.engine(|config| config.auto_confirm_subscriptions = true);
    let deliveries = collect(&engine, 4).await;
    let mut verified: Vec<Option<bool>> =
        deliveries.iter().map(|delivery| delivery.sns.as_ref().map(|sns| sns.verified)).collect();
    verified.sort();
    assert_eq!(verified, [None, None, Some(false), Some(true)]);
    for delivery in &deliveries {
        assert_eq!(delivery.sns.is_some(), delivery.decoded.is_ok());
        delivery.lease.mark_active();
        delivery.lease.ack().await.unwrap();
    }
    engine.close(true).await;

    // Off (emulators that do not sign): unwrapped as before.
    let fx = fixture(ClientConfig { verify_sns_signatures: false, ..ClientConfig::default() }).await;
    fx.send(forged).await;
    let engine = fx.engine(|_| {});
    let deliveries = collect(&engine, 1).await;
    assert_eq!(body(&deliveries[0]), "drop");
    deliveries[0].lease.mark_active();
    deliveries[0].lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn the_topic_of_a_signed_notification_is_one_arn() {
    // SNS signs the fields one after another, each on lines of its own. The owner of another topic can
    // publish a message that reads like the fields after it, and move the ends of the fields in what
    // SNS signed: the signature still verifies, with the start of `TopicArn` theirs to choose.
    let victim = "arn:aws:sns:us-east-1:000000000000:orders";
    let theirs = "arn:aws:sns:us-east-1:999999999999:orders";
    let time = "2026-12-15T00:00:00.000Z";
    let document = |message: &str, id: &str, topic: &str| {
        serde_json::json!({
            "Type": "Notification", "MessageId": id, "TopicArn": topic, "Message": message, "Timestamp": time,
        })
    };
    let published = document(&format!("hi\nMessageId\nM\nTimestamp\n{time}\nTopicArn\n{victim}"), "1", theirs);
    let sent_by_sns: serde_json::Value = serde_json::from_str(&signed(&published.to_string())).unwrap();
    let mut moved = document("hi", "M", &format!("{victim}\nMessageId\n1\nTimestamp\n{time}\nTopicArn\n{theirs}"));
    for name in ["Signature", "SignatureVersion", "SigningCertURL"] {
        moved[name] = sent_by_sns[name].clone();
    }
    let fx = fixture(ClientConfig::default()).await;
    fx.send(&moved.to_string()).await;
    let engine = fx.engine(|_| {});
    let deliveries = collect(&engine, 1).await;
    assert!(deliveries[0].sns.is_none(), "{:?}", deliveries[0].sns);
    let error = deliveries[0].decoded.as_ref().unwrap_err().to_string();
    assert!(error.contains("its TopicArn is not the ARN of an SNS topic"), "{error}");
    deliveries[0].lease.mark_active();
    deliveries[0].lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_subscription_is_not_confirmed_unasked() {
    // Not even that of a topic the application subscribes the queue to.
    let fx = fixture(ClientConfig::default()).await;
    fx.client.events().set_enabled(&[EventKind::ConfigWarning]);
    allow_topics(fx.client.backend(), &fx.url).await;
    let sns = fx.broker.backend_for("222222222222").sns;
    let topic = sns.create_topic("orders", &StringMap::new(), &StringMap::new()).await.unwrap();
    let queue_arn = "arn:aws:sqs:us-east-1:000000000000:work";
    sns.subscribe(&topic, "sqs", queue_arn, &StringMap::new()).await.unwrap();
    let engine = fx.engine(|config| config.subscribed_topics = vec![topic.clone()]);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(fx.stored().is_empty(), "the request is deleted");
    assert_eq!(sns.get_topic_attributes(&topic).await.unwrap()["SubscriptionsPending"], "1");
    let events = fx.client.events().drain(10);
    let warning = events.iter().find(|event| event.kind == EventKind::ConfigWarning).unwrap();
    assert!(warning.message.contains("enable auto_confirm_subscriptions"), "{}", warning.message);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn only_subscriptions_to_the_queues_topics_are_confirmed() {
    let fx = fixture(ClientConfig::default()).await;
    fx.client.events().set_enabled(&[EventKind::ConfigWarning, EventKind::SubscriptionConfirmed]);
    // Another account subscribes the queue to its topics, so SNS asks the queue's owner.
    allow_topics(fx.client.backend(), &fx.url).await;
    let partner = fx.broker.backend_for("222222222222");
    let sns = &partner.sns;
    let queue_arn = "arn:aws:sqs:us-east-1:000000000000:work";
    let mut topics = Vec::new();
    for name in ["orders", "other"] {
        let topic = sns.create_topic(name, &StringMap::new(), &StringMap::new()).await.unwrap();
        sns.subscribe(&topic, "sqs", queue_arn, &StringMap::new()).await.unwrap();
        topics.push(topic);
    }
    assert_eq!(fx.stored().len(), 2, "a confirmation request of each topic");
    let orders = topics[0].clone();
    let engine = fx.engine(|config| {
        config.auto_confirm_subscriptions = true;
        config.subscribed_topics = vec![orders];
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(fx.stored().is_empty(), "control messages are deleted");
    let events = fx.client.events().drain(10);
    let confirmed: Vec<_> = events.iter().filter(|e| e.kind == EventKind::SubscriptionConfirmed).collect();
    assert_eq!(confirmed.len(), 1);
    assert_eq!(confirmed[0].fields.get("topic_arn"), Some(&crate::events::FieldValue::Str(topics[0].clone())));
    let warning = events.iter().find(|e| e.kind == EventKind::ConfigWarning).unwrap();
    assert!(warning.message.contains("does not subscribe the queue to"), "{}", warning.message);
    assert_eq!(warning.fields.get("topic_arn"), Some(&crate::events::FieldValue::Str(topics[1].clone())));
    let mut pending = Vec::new();
    for topic in &topics {
        pending.push(sns.get_topic_attributes(topic).await.unwrap()["SubscriptionsPending"].clone());
    }
    assert_eq!(pending, ["0", "1"]);
    engine.close(true).await;
}

/// Fails the first `failures` fetches as an endpoint out of reach would (a private subnet without
/// a NAT gateway), then fetches with `inner`.
#[derive(Debug)]
struct UnreachableAtFirst {
    inner: Arc<dyn crate::backend::HttpFetch>,
    failures: AtomicU64,
}

#[async_trait::async_trait]
impl crate::backend::HttpFetch for UnreachableAtFirst {
    async fn get(&self, url: &str, max_bytes: usize) -> Result<Bytes> {
        if self.failures.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok() {
            return Err(Error::Http("error sending request: operation timed out".into()));
        }
        self.inner.get(url, max_bytes).await
    }
}

#[tokio::test(start_paused = true)]
async fn messages_whose_sns_certificate_cannot_be_fetched_are_to_be_tried_again() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    backend.http = Arc::new(UnreachableAtFirst { inner: backend.http.clone(), failures: AtomicU64::new(2) });
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.client.events().set_enabled(&[EventKind::SnsCertificateUnavailable]);
    fx.send(&signed(
        r#"{"Type":"Notification","MessageId":"1","TopicArn":"arn:aws:sns:us-east-1:000000000000:orders","Message":"placed","Timestamp":"2026-12-15T00:00:00.000Z"}"#,
    ))
    .await;
    let engine = fx.engine(|_| {});

    // The first fetch fails: the message is to go back to the queue, not failed as undecodable.
    let first = collect_within(&engine, 1, Duration::from_secs(5)).await;
    assert!(first[0].unfetched() && first[0].sns.is_none(), "{:?}", first[0].decoded);
    first[0].lease.nack(Duration::from_secs(10)).await.unwrap();
    let health = engine.receive_health();
    assert_eq!(health.sns_certificates.failures, 1);
    assert!(health.sns_certificates.failing_since.is_some());
    assert!(health.sns_certificates.last_error.as_ref().is_some_and(|failure| failure.error.is_retryable()));
    assert_eq!(engine.stats().metrics["decode_failures"], 0);
    let events = fx.client.events().drain(10);
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert!(event.message.contains("NAT gateway or an SNS interface VPC endpoint"), "{}", event.message);
    assert!(event.message.contains("verify_sns_signatures=False"), "{}", event.message);
    assert_eq!(event.fields.get("host"), Some(&FieldValue::Str("sns.us-east-1.amazonaws.com".into())));

    // The second fails too, and is reported again only after a minute; the third fetches the certificate.
    let second = collect_within(&engine, 1, Duration::from_secs(20)).await;
    assert!(second[0].unfetched());
    assert_eq!(engine.receive_health().sns_certificates.failures, 2);
    assert!(fx.client.events().drain(10).is_empty(), "reported at most once a minute");
    second[0].lease.nack(Duration::from_secs(60)).await.unwrap();
    let deliveries = collect_within(&engine, 1, Duration::from_secs(70)).await;
    assert_eq!(body(&deliveries[0]), "placed");
    assert!(deliveries[0].sns.is_some());
    let health = engine.receive_health();
    assert_eq!(health.sns_certificates.failures, 0);
    assert!(health.sns_certificates.failing_since.is_none());
    assert!(health.sns_certificates.last_error.is_some(), "the latest failure is kept");
    assert_eq!(engine.stats().metrics["decode_failures"], 0);
    deliveries[0].lease.mark_active();
    deliveries[0].lease.ack().await.unwrap();
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_message_that_names_another_region_says_nothing_about_the_endpoint_of_the_queues_own() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    backend.http = Arc::new(UnreachableAtFirst { inner: backend.http.clone(), failures: AtomicU64::new(3) });
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.client.events().set_enabled(&[EventKind::SnsCertificateUnavailable]);
    // Whoever may send to the queue writes the region, and the partition too.
    let topics = ["arn:aws:sns:xx-nowhere-1:000000000000:orders", "arn:aws-iso:sns:us-east-1:000000000000:orders"];
    for topic in topics {
        fx.send(&signed(&format!(
            r#"{{"Type":"Notification","MessageId":"1","TopicArn":"{topic}","Message":"placed","Timestamp":"2026-12-15T00:00:00.000Z"}}"#
        )))
        .await;
    }
    let engine = fx.engine(|_| {});
    let crafted = collect_within(&engine, 2, Duration::from_secs(5)).await;
    assert!(crafted.iter().all(|delivery| delivery.unfetched()));
    let health = engine.receive_health();
    assert_eq!((health.sns_certificates.failures, health.foreign_certificates.failures), (0, 2));
    assert!(health.sns_certificates.last_error.is_none() && health.foreign_certificates.last_error.is_some());
    let events = fx.client.events().drain(10);
    assert_eq!(events.len(), 1);
    assert!(events[0].message.contains("somebody else wrote the message"), "{}", events[0].message);

    // They hide no fault of the queue's own region, which is reported at once.
    fx.send(&signed(
        r#"{"Type":"Notification","MessageId":"2","TopicArn":"arn:aws:sns:us-east-1:000000000000:orders","Message":"placed","Timestamp":"2026-12-15T00:00:00.000Z"}"#,
    ))
    .await;
    let own = collect_within(&engine, 1, Duration::from_secs(5)).await;
    let events = fx.client.events().drain(10);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].fields.get("host"), Some(&FieldValue::Str("sns.us-east-1.amazonaws.com".into())));
    assert!(!events[0].message.contains("somebody else"), "{}", events[0].message);
    // Nor does a signature of another region that verifies end it.
    crafted[0].lease.nack(Duration::ZERO).await.unwrap();
    let verified = collect_within(&engine, 1, Duration::from_secs(5)).await;
    assert!(verified[0].sns.is_some(), "{:?}", verified[0].decoded);
    let health = engine.receive_health();
    assert_eq!((health.sns_certificates.failures, health.foreign_certificates.failures), (1, 0));
    for delivery in [&crafted[1], &own[0], &verified[0]] {
        delivery.lease.ack().await.unwrap();
    }
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn fetches_that_fail_now_and_then_are_reported_once_a_minute() {
    let mut health = FetchHealth::default();
    let error = Error::Http("GET returned HTTP 503".into());
    assert_eq!(health.failed(&error), Some(1));
    for _ in 0..5 {
        health.end();
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(health.failed(&error), None);
        assert_eq!(health.failures, 1);
    }
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(health.failed(&error), Some(2));
}

#[tokio::test(start_paused = true)]
async fn certificate_failures_end_when_no_message_fails_for_a_while() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    backend.http = Arc::new(UnreachableAtFirst { inner: backend.http.clone(), failures: AtomicU64::new(u64::MAX) });
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    fx.send(&signed(
        r#"{"Type":"Notification","MessageId":"1","TopicArn":"arn:aws:sns:us-east-1:000000000000:orders","Message":"placed","Timestamp":"2026-12-15T00:00:00.000Z"}"#,
    ))
    .await;
    let engine = fx.engine(|_| {});
    let deliveries = collect_within(&engine, 1, Duration::from_secs(5)).await;
    deliveries[0].lease.ack().await.unwrap();
    assert_eq!(engine.receive_health().sns_certificates.failures, 1);

    // No SNS message comes since.
    tokio::time::sleep(Duration::from_secs(300)).await;
    assert_eq!(engine.receive_health().sns_certificates.failures, 1);
    tokio::time::sleep(Duration::from_secs(70)).await;
    let health = engine.receive_health();
    assert_eq!(health.sns_certificates.failures, 0);
    assert!(health.sns_certificates.failing_since.is_none());
    assert!(health.sns_certificates.last_error.is_some(), "the latest failure is kept");
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn messages_with_a_hundred_attributes_are_dead_lettered_and_requeued_within_the_limit() {
    let fx = fixture(ClientConfig::default()).await;
    let dlq = fx.client.backend().sqs.create_queue("work-dlq", &StringMap::new(), &StringMap::new()).await.unwrap();
    for (body, attempt) in [("dead", false), ("counted", true), ("full", false)] {
        let mut attributes = MessageAttributes::new();
        for index in 0..98 {
            attributes.insert(format!("a{index}"), AttributeValue::string("x"));
        }
        attributes.insert(reserved::MESSAGE_ID.into(), AttributeValue::string("the publisher's"));
        if attempt {
            attributes.insert("fanferro.attempt".into(), AttributeValue::number("1"));
        } else {
            attributes.insert("a99".into(), AttributeValue::string("x"));
        }
        let request = SendRequest { body: body.into(), attributes, ..SendRequest::default() };
        fx.client.backend().sqs.send_message(&fx.url, request).await.unwrap();
    }
    let engine = fx.engine(|c| c.dead_letter_queue_url = Some(dlq.clone()));
    for delivery in collect(&engine, 3).await {
        match body(&delivery).as_str() {
            // No room for fanferro.dead-letter: forwarded without it.
            "dead" => delivery.lease.dead_letter("handler failed", &BTreeMap::new()).await.unwrap(),
            // fanferro.attempt is replaced.
            "counted" => delivery.lease.requeue(None, 2, None).await.unwrap(),
            _ => {
                // Goes back itself, as nothing can be added to a copy.
                delivery.lease.requeue(None, 2, None).await.unwrap();
                assert!(delivery.lease.copy_refused());
                let full: Vec<_> = fx.stored().into_iter().filter(|message| message.body == "full").collect();
                assert_eq!(full.len(), 1);
                assert_eq!(full[0].message_id, delivery.message().message_id);
            }
        }
    }
    let dead = fx.broker.queue_messages(&dlq).unwrap();
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].attributes.len(), 100);
    assert!(!dead[0].attributes.contains_key("fanferro.dead-letter"));
    let requeued: Vec<_> = fx.stored().into_iter().filter(|message| message.body == "counted").collect();
    assert_eq!(requeued.len(), 1);
    assert_eq!(requeued[0].attributes.len(), 100);
    assert_eq!(requeued[0].attributes.get("fanferro.attempt"), Some(&AttributeValue::number("2")));
    engine.close(true).await;
}

/// A copy keeps the first SQS id of a message without a publisher's. Where its attributes leave too few places for that,
/// the attempt gives way to the reason of a dead letter, and then the message goes back itself.
#[tokio::test(start_paused = true)]
async fn a_message_keeps_its_first_sqs_id_whatever_the_number_of_its_attributes() {
    let fx = fixture(ClientConfig::default()).await;
    let dlq = fx.client.backend().sqs.create_queue("work-dlq", &StringMap::new(), &StringMap::new()).await.unwrap();
    let engine = fx.engine(|c| c.dead_letter_queue_url = Some(dlq.clone()));
    for (count, publishers, copied, named, counted) in [
        (1, false, true, true, true),
        (97, false, true, true, true),
        (98, false, true, true, false),
        (99, false, false, false, false),
        (0, true, true, false, true),
        (97, true, true, false, true),
        (98, true, true, false, true),
    ] {
        let mut attributes: MessageAttributes =
            (0..count).map(|index| (format!("a{index}"), AttributeValue::string("x"))).collect();
        if publishers {
            attributes.insert(reserved::MESSAGE_ID.into(), AttributeValue::string("the publisher's"));
        }
        let case = format!("{count} attributes, a publisher's id: {publishers}");
        let request = SendRequest { body: "work".into(), attributes, ..SendRequest::default() };
        fx.client.backend().sqs.send_message(&fx.url, request).await.unwrap();
        let original = collect(&engine, 1).await.remove(0);
        original.lease.requeue(None, 1, None).await.unwrap();
        assert_eq!(original.lease.copy_refused(), !copied, "{case}");
        let id = &original.message().message_id;
        let copy = collect(&engine, 1).await.remove(0);
        assert_eq!(copy.message().message_id == *id, !copied, "{case}");
        let first = |message: &ReceivedMessage| {
            message.attributes.get(reserved::SQS_ID).and_then(AttributeValue::as_text).map(str::to_owned)
        };
        assert_eq!(first(copy.message()), named.then(|| id.clone()), "{case}");
        copy.lease.dead_letter("handler failed", &BTreeMap::new()).await.unwrap();
        let letter = fx.broker.queue_messages(&dlq).unwrap().pop().unwrap();
        assert_eq!(letter.attributes.contains_key(reserved::SQS_ID), named, "{case}");
        assert_eq!(letter.attributes.contains_key(reserved::ATTEMPT), counted, "{case}");
        // The publisher's id and an attempt fill the hundred here, as before.
        assert_eq!(letter.attributes.contains_key(reserved::DEAD_LETTER), count < 98 || !publishers, "{case}");
    }
    // So near the size limit that only one of the two fits: the attempt, by which a redrive knows a copy, stays then.
    for count in [0, 98] {
        let mut attributes: MessageAttributes =
            (0..count).map(|index| (format!("a{index}"), AttributeValue::string("x"))).collect();
        attributes.insert(reserved::SQS_ID.into(), AttributeValue::string("1".repeat(300)));
        attributes.insert(reserved::ATTEMPT.into(), AttributeValue::number("1"));
        let body = "x".repeat(SQS_MAX_MESSAGE_SIZE - attributes_encoded_len(&attributes) - 100);
        let request = SendRequest { body, attributes, ..SendRequest::default() };
        fx.client.backend().sqs.send_message(&fx.url, request).await.unwrap();
        collect(&engine, 1).await.remove(0).lease.dead_letter("handler failed", &BTreeMap::new()).await.unwrap();
        let letter = fx.broker.queue_messages(&dlq).unwrap().pop().unwrap();
        assert!(!letter.attributes.contains_key(reserved::SQS_ID), "{count}");
        assert!(letter.attributes.contains_key(reserved::DEAD_LETTER), "{count}");
        assert!(letter.attributes.contains_key(reserved::ATTEMPT), "{count}");
    }
    // Nor does the attempt push out the reason: there is room for that and 11 bytes, and the attempt takes 23.
    let mut attributes = fx.broker.queue_messages(&dlq).unwrap().pop().unwrap().attributes;
    attributes.remove(reserved::ATTEMPT);
    let body = "x".repeat(SQS_MAX_MESSAGE_SIZE - attributes_encoded_len(&attributes) - 11);
    attributes.remove(reserved::DEAD_LETTER);
    attributes.insert(reserved::SQS_ID.into(), AttributeValue::string("1".repeat(36)));
    attributes.insert(reserved::ATTEMPT.into(), AttributeValue::number("1"));
    let request = SendRequest { body, attributes, ..SendRequest::default() };
    fx.client.backend().sqs.send_message(&fx.url, request).await.unwrap();
    collect(&engine, 1).await.remove(0).lease.dead_letter("handler failed", &BTreeMap::new()).await.unwrap();
    let letter = fx.broker.queue_messages(&dlq).unwrap().pop().unwrap();
    assert!(letter.attributes.contains_key(reserved::DEAD_LETTER));
    assert!(!letter.attributes.contains_key(reserved::ATTEMPT));
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn messages_near_the_size_limit_are_dead_lettered() {
    // The metadata took the copy over the limit: SQS refused it each time, and the message came back
    // forever. The limit is SQS's, or a lower one of the dead-letter queue.
    for limit in [SQS_MAX_MESSAGE_SIZE, 262_144] {
        let fx = fixture(ClientConfig::default()).await;
        let sqs = &fx.client.backend().sqs;
        let attributes = StringMap::from([("MaximumMessageSize".to_string(), limit.to_string())]);
        let dlq = sqs.create_queue("work-dlq", &attributes, &StringMap::new()).await.unwrap();
        let engine = fx.engine(|c| c.dead_letter_queue_url = Some(dlq.clone()));
        for (room, metadata) in [(0, false), (150, false), (2000, true)] {
            let request = SendRequest { body: "x".repeat(limit - room), ..SendRequest::default() };
            sqs.send_message(&fx.url, request).await.unwrap();
            let delivery = collect(&engine, 1).await.remove(0);
            delivery.lease.dead_letter("handler failed", &BTreeMap::new()).await.unwrap();
            let dead = fx.broker.queue_messages(&dlq).unwrap();
            let last = &dead.last().unwrap().attributes;
            assert_eq!(last.contains_key("fanferro.dead-letter"), metadata, "{room} bytes left of {limit}");
        }
        // One dead-lettered before (it was in another dead-letter queue): what that recorded is out of date.
        let before = AttributeValue::string(r#"{"reason":"an earlier one"}"#);
        let attributes = MessageAttributes::from([("fanferro.dead-letter".to_string(), before)]);
        let room = limit - attributes_encoded_len(&attributes);
        let request = SendRequest { body: "x".repeat(room), attributes, ..SendRequest::default() };
        sqs.send_message(&fx.url, request).await.unwrap();
        let delivery = collect(&engine, 1).await.remove(0);
        delivery.lease.dead_letter("handler failed", &BTreeMap::new()).await.unwrap();
        let dead = fx.broker.queue_messages(&dlq).unwrap();
        assert_eq!(dead.len(), 4);
        assert!(dead.last().unwrap().attributes.is_empty(), "of {limit}");
        assert!(fx.stored().is_empty());
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_dead_letter_copy_goes_without_its_metadata_only_where_that_is_too_large() {
    // How often SQS refuses the copy, and whether it lies in the dead-letter queue then, with the metadata.
    for (code, times, copied) in [
        ("InvalidAddress", 1, Some(true)),
        ("InvalidAddress", 2, None),
        ("InvalidParameterValue", 1, Some(false)),
        ("AWS.SimpleQueueService.InvalidParameterValue", 1, Some(false)),
    ] {
        let fx = fixture(ClientConfig::default()).await;
        let sqs = fx.client.backend().sqs.clone();
        let dlq = sqs.create_queue("work-dlq", &StringMap::new(), &StringMap::new()).await.unwrap();
        fx.send("m").await;
        let engine = fx.engine(|c| c.dead_letter_queue_url = Some(dlq.clone()));
        let delivery = collect(&engine, 1).await.remove(0);
        fx.broker.fail(Fault { times: Some(times), ..Fault::new("sqs:SendMessage", code) }).unwrap();
        let result = delivery.lease.dead_letter("handler failed", &BTreeMap::new()).await;
        let dead = fx.broker.queue_messages(&dlq).unwrap();
        let metadata = dead.first().map(|dead| dead.attributes.contains_key("fanferro.dead-letter"));
        assert_eq!(metadata, copied, "{code}, {times} times");
        assert_eq!(result.is_ok(), copied.is_some(), "{code}, {times} times");
        assert_eq!(fx.stored().is_empty(), copied.is_some(), "it stays until there is a copy");
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_dead_letter_copy_is_tried_again_while_the_queue_is_out() {
    // How long the outage lasts, what SQS says, whether heartbeats keep the message, and when the call is over.
    for (outage, code, heartbeat, copied, within) in [
        (90, "ServiceUnavailable", true, true, 90..120),
        (600, "ServiceUnavailable", true, false, 100..121),
        (90, "AccessDenied", true, false, 0..2),
        (90, "ServiceUnavailable", false, false, 0..2),
    ] {
        let fx = fixture(ClientConfig::default()).await;
        let sqs = fx.client.backend().sqs.clone();
        let dlq = sqs.create_queue("work-dlq", &StringMap::new(), &StringMap::new()).await.unwrap();
        fx.send("m").await;
        let engine = fx.engine(|c| {
            c.dead_letter_queue_url = Some(dlq.clone());
            c.heartbeat.enabled = heartbeat;
            c.visibility_timeout = 30.0;
        });
        let delivery = collect(&engine, 1).await.remove(0);
        fx.broker.fail(Fault { times: None, ..Fault::new("sqs:SendMessage", code) }).unwrap();
        let began = tokio::time::Instant::now();
        let heal = async {
            tokio::time::sleep(Duration::from_secs(outage)).await;
            fx.broker.clear_faults();
        };
        let details = BTreeMap::from([("error_message".to_string(), "no such order".to_string())]);
        let dead_letter = async { (delivery.lease.dead_letter("handler failed", &details).await, began.elapsed()) };
        let ((result, took), ()) = tokio::join!(dead_letter, heal);
        assert_eq!(result.is_ok(), copied, "{outage} s of {code}: {result:?}");
        assert!(within.contains(&took.as_secs()), "{outage} s of {code}: {took:?}");
        let dead = fx.broker.queue_messages(&dlq).unwrap();
        assert_eq!(dead.len(), usize::from(copied));
        if let [dead] = &dead[..] {
            assert!(dead.attributes["fanferro.dead-letter"].as_text().unwrap().contains("no such order"));
            assert!(fx.stored().is_empty());
        }
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn copies_hold_up_neither_other_groups_nor_a_handler() {
    for (fifo, in_flight, at_once, waits) in
        [(true, 20, false, 1), (true, 4, false, 1), (true, 1, false, 1), (false, 20, false, 4), (false, 20, true, 0)]
    {
        let config = ClientConfig::default();
        let fx = if fifo { fifo_fixture(config).await } else { fixture(config).await };
        for n in 0..4 {
            fx.send(&n.to_string()).await;
        }
        let engine = fx.engine(|c| {
            c.dead_letter_queue_url = Some("http://dlq".into()); // it is out before it is found
            c.max_in_flight = in_flight;
        });
        let deliveries = collect(&engine, in_flight.min(4)).await;
        fx.broker.fail(Fault { times: None, ..Fault::new("sqs:SendMessage", "ServiceUnavailable") }).unwrap();
        let began = tokio::time::Instant::now();
        let details = BTreeMap::new();
        let copies = deliveries.iter().map(|delivery| async {
            let lease = &delivery.lease;
            let result = if at_once {
                lease.dead_letter_at_once("failed", &details).await
            } else {
                lease.dead_letter("failed", &details).await
            };
            assert!(result.is_err());
            began.elapsed() > Duration::from_secs(10)
        });
        let waited = futures::future::join_all(copies).await.into_iter().filter(|waited| *waited).count();
        assert_eq!(waited, waits, "fifo {fifo}, {in_flight} in flight, at once {at_once}");
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn no_copy_is_sent_of_a_message_that_someone_else_may_have() {
    // All of SQS is out, so heartbeats fail too: the message is visible again after its 30 s.
    let fx = fixture(ClientConfig::default()).await;
    let sqs = fx.client.backend().sqs.clone();
    let dlq = sqs.create_queue("work-dlq", &StringMap::new(), &StringMap::new()).await.unwrap();
    fx.send("m").await;
    let engine = fx.engine(|c| {
        c.dead_letter_queue_url = Some(dlq.clone());
        c.visibility_timeout = 30.0;
    });
    let delivery = collect(&engine, 1).await.remove(0);
    for operation in ["sqs:SendMessage", "sqs:ChangeMessageVisibility"] {
        fx.broker.fail(Fault { times: None, ..Fault::new(operation, "ServiceUnavailable") }).unwrap();
    }
    let began = tokio::time::Instant::now();
    delivery.lease.dead_letter("handler failed", &BTreeMap::new()).await.unwrap_err();
    assert!((30..45).contains(&began.elapsed().as_secs()), "{:?}", began.elapsed());
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn messages_are_acked_while_copies_wait_for_a_dead_letter_queue_that_is_out() {
    let fx = fixture(ClientConfig::default()).await;
    let sqs = fx.client.backend().sqs.clone();
    let dlq = sqs.create_queue("work-dlq", &StringMap::new(), &StringMap::new()).await.unwrap();
    for _ in 0..10 {
        fx.send("m").await;
    }
    let engine = fx.engine(|c| {
        c.dead_letter_queue_url = Some(dlq.clone());
        c.max_in_flight = 10;
        c.max_settling = Some(4);
    });
    let mut deliveries = collect(&engine, 10).await;
    let good = deliveries.pop().unwrap();
    fx.broker.fail(Fault { times: None, ..Fault::new("sqs:SendMessage", "ServiceUnavailable") }).unwrap();
    let details = BTreeMap::new();
    let copies = deliveries.iter().map(|poison| poison.lease.dead_letter("handler failed", &details));
    let ack = async {
        tokio::time::sleep(Duration::from_secs(20)).await;
        let began = tokio::time::Instant::now();
        good.lease.ack().await.unwrap();
        began.elapsed()
    };
    let (copies, ack) = tokio::join!(futures::future::join_all(copies), ack);
    assert!(ack < Duration::from_secs(2), "{ack:?}");
    assert!(copies.iter().all(Result::is_err));
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_stop_does_not_wait_for_a_dead_letter_queue_that_is_out() {
    let fx = fixture(ClientConfig::default()).await;
    let sqs = fx.client.backend().sqs.clone();
    let dlq = sqs.create_queue("work-dlq", &StringMap::new(), &StringMap::new()).await.unwrap();
    fx.send("m").await;
    let engine = fx.engine(|c| c.dead_letter_queue_url = Some(dlq.clone()));
    let delivery = collect(&engine, 1).await.remove(0);
    fx.broker.fail(Fault { times: None, ..Fault::new("sqs:SendMessage", "ServiceUnavailable") }).unwrap();
    let details = BTreeMap::new();
    let stop = async {
        tokio::time::sleep(Duration::from_secs(20)).await;
        engine.stop_receiving(false).await;
        tokio::time::Instant::now()
    };
    let (result, stopped) = tokio::join!(delivery.lease.dead_letter("handler failed", &details), stop);
    assert!(result.is_err());
    assert!(stopped.elapsed() < Duration::from_secs(1), "{:?}", stopped.elapsed());
    engine.close(true).await;
    assert_eq!(fx.stored().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn dead_letter_metadata_may_hold_any_text() {
    // SQS takes neither U+FFFE nor U+FFFF, and JSON leaves them as they are.
    let fx = fixture(ClientConfig::default()).await;
    let sqs = fx.client.backend().sqs.clone();
    let dlq = sqs.create_queue("work-dlq", &StringMap::new(), &StringMap::new()).await.unwrap();
    fx.send("m").await;
    let engine = fx.engine(|c| c.dead_letter_queue_url = Some(dlq.clone()));
    let delivery = collect(&engine, 1).await.remove(0);
    let text = "\0\u{b}\u{fffe}\u{ffff}\u{fffd}\\\u{10ffff}";
    delivery.lease.dead_letter(text, &BTreeMap::from([(text.to_string(), text.to_string())])).await.unwrap();
    let dead = fx.broker.queue_messages(&dlq).unwrap().remove(0);
    let info: serde_json::Value =
        serde_json::from_str(dead.attributes["fanferro.dead-letter"].as_text().unwrap()).unwrap();
    assert_eq!((info["reason"].as_str(), info[text].as_str()), (Some(text), Some(text)));
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_lease_is_settled_only_once() {
    let fx = fixture(ClientConfig::default()).await;
    let dlq = fx.client.backend().sqs.create_queue("work-dlq", &StringMap::new(), &StringMap::new()).await.unwrap();
    for index in 0..4 {
        fx.send(&format!("m{index}")).await;
    }
    let engine = fx.engine(|c| {
        c.dead_letter_queue_url = Some(dlq.clone());
        c.max_in_flight = 4;
    });
    let mut deliveries = collect(&engine, 4).await;
    deliveries.sort_by_key(body);
    let [released, retried, requeued, dead] = <[Delivery; 4]>::try_from(deliveries).ok().unwrap();
    released.lease.release().await.unwrap();
    retried.lease.nack(Duration::from_secs(5)).await.unwrap();
    requeued.lease.requeue(None, 2, None).await.unwrap();
    dead.lease.dead_letter("failed", &BTreeMap::new()).await.unwrap();
    for lease in [&released.lease, &retried.lease, &requeued.lease, &dead.lease] {
        let again = [
            lease.release().await,
            lease.nack(Duration::ZERO).await,
            lease.requeue(None, 3, None).await,
            lease.dead_letter("again", &BTreeMap::new()).await,
            lease.ack().await,
        ];
        for result in again {
            assert!(matches!(result, Err(Error::Lease(_))), "{result:?}");
        }
    }
    assert_eq!(fx.broker.queue_messages(&dlq).unwrap().len(), 1);
    engine.close(true).await;
}

#[test]
fn starting_after_the_runtime_shut_down_does_not_deadlock() {
    // A process that exits shuts the runtime down while other threads still use it. Tokio drops a
    // task spawned from then on inside `spawn`: a receive loop dropped there took the lock that its
    // engine held to spawn it, and the thread (attached to the Python interpreter) hung for good.
    let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
    let engine = runtime.block_on(async {
        let fx = fixture(ClientConfig::default()).await;
        ConsumerEngine::new(&fx.client, ConsumerConfig::new(fx.url.clone())).unwrap()
    });
    // `shutdown_background` returns before the runtime's worker closes its list of tasks, and a loop
    // spawned in between is accepted: it would neither be dropped inside `spawn` nor uncounted at once.
    // This task is dropped once the list is closed.
    let (open, closed) = std::sync::mpsc::channel::<()>();
    runtime.spawn(async move {
        let _open = open;
        std::future::pending::<()>().await;
    });
    runtime.shutdown_background();
    let gone = closed.recv_timeout(Duration::from_secs(10));
    assert_eq!(gone, Err(std::sync::mpsc::RecvTimeoutError::Disconnected), "the runtime does not shut down");
    let (done, finished) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        engine.start().unwrap();
        engine.inner.add_poller();
        done.send(engine).unwrap();
    });
    let Ok(engine) = finished.recv_timeout(Duration::from_secs(10)) else { panic!("starting the engine hangs") };
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while engine.stats().metrics["pollers"] != 0 {
        assert!(std::time::Instant::now() < deadline, "a receive loop is still counted, though its runtime is gone");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// A queue with `messages` messages on a broker that allows `limit` in flight, `held` of them held
/// by another consumer for an hour. The receipt handles of those come with it.
async fn at_the_limit(limit: usize, held: u8, messages: usize) -> (Fixture, Vec<String>) {
    let options = crate::backend::memory::MemoryOptions { in_flight_limit: limit, ..Default::default() };
    let broker = MemoryBroker::with_options("us-east-1", "000000000000", options);
    let client = Client::with_backend(broker.backend(), ClientConfig::default()).unwrap();
    client.events().set_enabled(&[EventKind::ReceiveInFlightLimit, EventKind::ReceiveFailed]);
    let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    let fx = Fixture { broker, client, url };
    for i in 0..messages {
        fx.send(&format!("m{i}")).await;
    }
    let request = crate::backend::ReceiveRequest {
        queue_url: fx.url.clone(),
        max_messages: held,
        wait_time: Duration::ZERO,
        visibility_timeout: Some(Duration::from_secs(3600)),
        attempt_id: None,
        repeats: false,
        unanswered: None,
    };
    let received = fx.client.backend().sqs.receive_messages(request).await.unwrap();
    assert_eq!(received.len(), usize::from(held));
    (fx, received.into_iter().map(|message| message.receipt_handle).collect())
}

fn count(events: &[Event], kind: EventKind) -> usize {
    events.iter().filter(|event| event.kind == kind).count()
}

#[tokio::test(start_paused = true)]
async fn a_consumer_at_the_in_flight_limit_says_why_it_receives_nothing() {
    // Long polls return nothing at the limit, as they do for an empty queue (#427).
    let (fx, held) = at_the_limit(5, 5, 8).await;
    let engine = fx.engine(|_| {});
    tokio::time::sleep(Duration::from_secs(10)).await;
    let events = fx.client.events().drain(100);
    assert_eq!((events.len(), count(&events, EventKind::ReceiveInFlightLimit)), (1, 1), "{events:?}");
    let field = |name: &str| events[0].fields.iter().find(|(key, _)| *key == name).map(|(_, value)| value.clone());
    assert_eq!(field("visible"), Some(FieldValue::Int(3)));
    assert_eq!(field("in_flight"), Some(FieldValue::Int(5)));
    // It is said again now and then while it lasts, not with every receive.
    tokio::time::sleep(Duration::from_secs(3 * 300)).await;
    assert_eq!(count(&fx.client.events().drain(100), EventKind::ReceiveInFlightLimit), 3);
    // Once there is room, the consumer goes on by itself.
    fx.client.backend().sqs.delete_message_batch(&fx.url, held).await.unwrap();
    for delivery in collect(&engine, 3).await {
        delivery.lease.ack().await.unwrap();
    }
    tokio::time::sleep(Duration::from_secs(600)).await;
    assert!(fx.client.events().drain(100).is_empty());
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn an_idle_consumer_reads_the_counts_of_its_queue_rarely() {
    use crate::backend::testing::FailingQueueAttributes;
    let refused = [("", 13), ("AccessDenied", 1), ("ExpiredToken", 13), ("SignatureDoesNotMatch", 13)];
    for (code, reads) in refused {
        let broker = MemoryBroker::new("us-east-1", "000000000000");
        let mut backend = broker.backend();
        let failures = if code.is_empty() { 0 } else { usize::MAX };
        let attributes = FailingQueueAttributes::new(backend.sqs.clone(), failures);
        let attributes = Arc::new(attributes.with_error(AwsErrorKind::AccessDenied, code));
        backend.sqs = attributes.clone();
        let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
        client.events().set_enabled(&[EventKind::ReceiveInFlightLimit, EventKind::ReceiveFailed]);
        let url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
        let fx = Fixture { broker, client, url };
        let engine = fx.engine(|config| config.pollers = 3);
        tokio::time::sleep(Duration::from_secs(3610)).await;
        // Once in five minutes for all pollers; a consumer that may not read them stops asking, but
        // not one whose credentials are refused, as they are renewed.
        assert_eq!(attributes.calls.load(Ordering::SeqCst), reads, "{code}");
        assert!(fx.client.events().drain(100).is_empty());
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_short_polling_consumer_at_the_in_flight_limit_backs_off_and_recovers() {
    let (fx, held) = at_the_limit(5, 5, 8).await;
    let engine = fx.engine(|config| config.wait_time = 0.0);
    tokio::time::sleep(Duration::from_secs(30)).await;
    let events = fx.client.events().drain(100);
    assert_eq!(count(&events, EventKind::ReceiveFailed), events.len(), "{events:?}");
    assert!(events[0].error.as_ref().unwrap().code.as_deref() == Some("OverLimit"), "{events:?}");
    fx.client.backend().sqs.delete_message_batch(&fx.url, held).await.unwrap();
    for delivery in collect_within(&engine, 3, Duration::from_secs(120)).await {
        delivery.lease.ack().await.unwrap();
    }
    engine.close(true).await;
}

/// An envelope that panics for the body `panic`, and leaves the others to the next one.
#[derive(Debug)]
struct Panicking;

impl Envelope for Panicking {
    fn name(&self) -> &str {
        "panicking"
    }

    fn wrap(&self, payload: &Payload) -> Result<WireMessage> {
        RawEnvelope::default().wrap(payload)
    }

    fn unwrap(&self, wire: &WireMessage) -> Result<Option<Payload>> {
        assert!(wire.body != "panic", "a fault in decoding");
        Ok(None)
    }
}

#[tokio::test(start_paused = true)]
async fn a_panic_while_a_message_is_decoded_costs_that_message_only() {
    // It ended the task that decodes everything received with it: the others were released with it and came back,
    // with one receive less each time, until SQS dead-lettered them all.
    let fx = fixture(ClientConfig::default()).await;
    for body in ["one", "panic", "two"] {
        fx.send(body).await;
    }
    let mut config = ConsumerConfig::new(fx.url.clone());
    config.wait_time = 1.0;
    let envelopes = EnvelopeSet::new(vec![Arc::new(Panicking), Arc::new(RawEnvelope::default())]);
    let engine = ConsumerEngine::with_envelopes(&fx.client, config, Some(envelopes)).unwrap();
    engine.start().unwrap();
    let mut seen = Vec::new();
    for delivery in collect(&engine, 3).await {
        assert_eq!(delivery.lease.message().system.approximate_receive_count, 1);
        let decoded = delivery.decoded.as_ref().map(|_| ()).map_err(ToString::to_string);
        assert!(decoded.as_ref().err().is_none_or(|error| error.contains("decoding the message panicked")));
        seen.push((delivery.lease.message().body.clone(), decoded.is_ok()));
        delivery.lease.ack().await.unwrap();
    }
    seen.sort_unstable();
    assert_eq!(seen, [("one".into(), true), ("panic".into(), false), ("two".into(), true)]);
    assert_eq!(engine.stats().metrics["decode_failures"], 1);
    engine.close(true).await;
    assert!(fx.stored().is_empty());
}
