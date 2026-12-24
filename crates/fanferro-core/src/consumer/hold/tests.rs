//! Outages of S3 (and of the SNS endpoint) at a consumer's default settings, on a virtual clock.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use rand::rngs::StdRng;
use rand::{RngExt as _, SeedableRng};

use super::*;
use crate::backend::memory::MemoryBroker;
use crate::backend::memory::faults::Fault;
use crate::backend::testing::{Forbids, StuckVisibility};
use crate::backend::{SendRequest, StringMap};
use crate::client::{Client, ClientConfig};
use crate::consumer::{ConsumerConfig, ConsumerEngine};
use crate::error::{AwsError, AwsErrorKind, Result};
use crate::events::FieldValue;
use crate::publish::{Destination, OutgoingMessage};
use crate::transport::OffloadSettings;
use crate::transport::claim_check::{EncryptionSettings, FetchPreference, NOT_YET_VALID, PointerFormat, ReferenceMode};
use crate::types::{AttributeValue, MessageAttributes, WireMessage, reserved};

const HOUR: Duration = Duration::from_secs(3600);

/// A queue whose messages SQS moves to a dead-letter queue after the default number of receives.
struct Fx {
    broker: MemoryBroker,
    client: Client,
    url: String,
    dlq: String,
    fifo: bool,
}

async fn fx(fifo: bool) -> Fx {
    let offload = OffloadSettings {
        bucket: "payloads".into(),
        key_prefix: "p/".into(),
        threshold: 100,
        always: false,
        max_bytes: None,
        reference: ReferenceMode::S3,
        presign_ttl: 60.0,
        format: PointerFormat::Fanferro,
        encryption: EncryptionSettings::BucketDefault,
        storage_class: None,
        bucket_owner: None,
    };
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let config = ClientConfig { offload: Some(offload), event_capacity: 100_000, ..ClientConfig::default() };
    let client = Client::with_backend(broker.backend(), config).unwrap();
    let backend = client.backend();
    backend.objects.create_bucket("payloads").await.unwrap();
    let suffix = if fifo { ".fifo" } else { "" };
    let mut attributes = StringMap::new();
    if fifo {
        attributes.insert("FifoQueue".into(), "true".into());
    }
    let dlq = backend.sqs.create_queue(&format!("work-dlq{suffix}"), &attributes, &StringMap::new()).await.unwrap();
    // The defaults of `DeadLetterQueue`.
    let receives = if fifo { 20 } else { 5 };
    let arn = format!("arn:aws:sqs:us-east-1:000000000000:work-dlq{suffix}");
    attributes
        .insert("RedrivePolicy".into(), format!(r#"{{"deadLetterTargetArn":"{arn}","maxReceiveCount":{receives}}}"#));
    let url = backend.sqs.create_queue(&format!("work{suffix}"), &attributes, &StringMap::new()).await.unwrap();
    client.events().set_enabled(&[EventKind::PayloadUnavailable]);
    Fx { broker, client, url, dlq, fifo }
}

impl Fx {
    /// Sends `name`, padded to be offloaded if `large`.
    async fn send(&self, name: &str, large: bool, group: &str) {
        let body = if large { format!("{name}{}", " ".repeat(200)) } else { name.to_string() };
        let message = OutgoingMessage {
            wire: WireMessage { body: body.into(), attributes: MessageAttributes::new() },
            message_id: name.into(),
            group_id: self.fifo.then(|| group.to_string()),
            deduplication_id: None,
            delay: None,
            subject: None,
            trace_header: None,
        };
        let destination = Destination::Queue {
            url: self.url.clone(),
            fifo: self.fifo,
            content_based_deduplication: false,
            max_message_size: None,
        };
        self.client.publish(&destination, message).await.unwrap();
    }

    /// With the settings that a `Consumer` has by default.
    fn engine(&self, configure: impl FnOnce(&mut ConsumerConfig)) -> ConsumerEngine {
        let mut config = ConsumerConfig::new(self.url.clone());
        config.fifo = self.fifo;
        config.max_in_flight = 20;
        config.extra_poller_slots = 10;
        config.dead_letter_queue_url = Some(self.dlq.clone());
        configure(&mut config);
        let engine = ConsumerEngine::new(&self.client, config).unwrap();
        engine.start().unwrap();
        engine
    }

    fn dead(&self) -> usize {
        self.broker.queue_messages(&self.dlq).unwrap().len()
    }

    fn left(&self) -> usize {
        self.broker.queue_messages(&self.url).unwrap().len()
    }

    fn fail(&self, code: &str) -> u64 {
        self.broker.fail(Fault::new("s3:GetObject", code)).unwrap()
    }
}

fn name(delivery: &Delivery) -> String {
    let body = &delivery.decoded.as_ref().unwrap().wire.body;
    String::from_utf8(body.to_vec()).unwrap().trim_end().to_string()
}

/// Handles what comes for `time`: the names and receive counts, with how long each took to come; errors by their text.
async fn work(engine: &ConsumerEngine, time: Duration) -> Vec<(String, u32, Duration)> {
    let began = Instant::now();
    let mut handled = Vec::new();
    while began.elapsed() < time {
        for delivery in engine.next_batch(10, Duration::from_millis(500)).await {
            delivery.lease.mark_active();
            let receives = delivery.lease.message().system.approximate_receive_count;
            let what = match &delivery.decoded {
                Ok(_) => name(&delivery),
                Err(error) => format!("failed: {error}"),
            };
            handled.push((what, receives, began.elapsed()));
            delivery.lease.ack().await.unwrap();
        }
    }
    handled
}

#[tokio::test(start_paused = true)]
async fn an_outage_of_s3_costs_no_message() {
    for code in ["ServiceUnavailable", "AccessDenied", "KMS.DisabledException"] {
        let fx = fx(false).await;
        for n in 0..50 {
            fx.send(&format!("large{n}"), true, "").await;
        }
        let fault = fx.fail(code);
        let engine = fx.engine(|_| {});
        // A sender could bring about that S3 denies access to an object: such messages wait no longer than an hour.
        let minutes = if code == "AccessDenied" { 50 } else { 180 };
        assert!(work(&engine, Duration::from_secs(minutes * 60)).await.is_empty(), "{code}");
        assert_eq!((fx.left(), fx.dead()), (50, 0), "{code}");
        let calls = fx.broker.fault_state(fault).unwrap().calls;
        if code == "ServiceUnavailable" {
            assert!((360..700).contains(&calls), "S3 is asked twice a minute, not by every message: {calls}");
        } else {
            assert!(calls < 50 * 500, "{code}: each message asks, about twice a minute: {calls}");
        }
        let health = engine.receive_health();
        // Any sender can name an object that S3 denies: that is no reason not to be ready.
        assert_eq!(health.payload_failures, if code == "AccessDenied" { 0 } else { calls }, "{code}");
        assert_eq!(health.payload_failing_since.is_some(), code != "AccessDenied", "{code}");
        assert!(health.last_payload_error.is_some(), "{code}");
        assert_eq!(engine.stats().metrics["decode_failures"], 0, "{code}");
        let events = fx.client.events().drain(1000);
        let told = u64::try_from(events.len()).unwrap();
        assert!((minutes * 5 / 6..=minutes + 1).contains(&told), "{code}: once a minute, not {told}");
        assert_eq!(events[9].fields.get("waiting"), Some(&FieldValue::Int(50)), "{:?}", events[9]);

        fx.broker.clear_fault(fault);
        let handled = work(&engine, Duration::from_secs(60)).await;
        assert_eq!(handled.len(), 50, "{code}");
        for (name, receives, after) in &handled {
            assert_eq!(*receives, 1, "{code}: {name} was received again");
            assert!(*after <= Duration::from_secs(60), "{code}: {name} came after {after:?}");
        }
        assert_eq!(engine.receive_health().payload_failures, 0);
        engine.close(true).await;
        let stats = engine.stats();
        assert_eq!((stats.leases, stats.available_permits), (0, 20), "{code}");
        assert_eq!(*engine.inner.held.borrow(), 0, "{code}");
    }
}

#[tokio::test(start_paused = true)]
async fn messages_with_nothing_to_fetch_go_on_in_an_outage_of_s3() {
    let fx = fx(false).await;
    for n in 0..300 {
        fx.send(&format!("large{n}"), true, "").await;
        fx.send(&format!("small{n}"), false, "").await;
    }
    fx.fail("ServiceUnavailable");
    let engine = fx.engine(|_| {});
    let handled = work(&engine, Duration::from_secs(60)).await;
    let last = handled.iter().map(|(_, _, after)| *after).max().unwrap();
    assert_eq!(handled.len(), 300);
    assert!(last < Duration::from_secs(10), "the last small message came after {last:?}");
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn no_more_is_received_than_can_wait() {
    let fx = fx(false).await;
    for n in 0..MAX_HELD + 100 {
        fx.send(&format!("large{n}"), true, "").await;
    }
    let fault = fx.fail("ServiceUnavailable");
    let engine = fx.engine(|_| {});
    assert!(work(&engine, HOUR).await.is_empty());
    let leases = engine.stats().leases;
    assert!((MAX_HELD..=MAX_HELD + 60).contains(&leases), "{leases}");
    let gap = engine.receive_health().receive_gap;
    assert!(gap < Duration::from_secs(60), "it does not want messages, which is no gap: {gap:?}");
    fx.broker.clear_fault(fault);
    let handled = work(&engine, Duration::from_secs(90)).await;
    assert_eq!((handled.len(), fx.left(), fx.dead()), (MAX_HELD + 100, 0, 0));
    assert!(handled.iter().all(|(_, receives, _)| *receives == 1));
    engine.close(true).await;
}

/// S3 answers 403 for an object that does not exist when the caller may not list the bucket.
#[tokio::test(start_paused = true)]
async fn a_payload_that_nobody_may_read_is_told_from_an_outage() {
    let fx = fx(false).await;
    fx.send("denied", true, "").await;
    let key = fx.broker.object_keys("payloads", "").unwrap().remove(0);
    let engine = {
        let mut backend = fx.client.backend().clone();
        backend.objects = Arc::new(Forbids::new(backend.objects.clone(), [key]));
        let config = fx.client.config().clone();
        let client = Client::with_backend(backend, config).unwrap();
        let mut config = ConsumerConfig::new(fx.url.clone());
        config.max_in_flight = 20;
        let engine = ConsumerEngine::new(&client, config).unwrap();
        engine.start().unwrap();
        engine
    };
    assert!(work(&engine, HOUR / 2).await.is_empty());
    let mut late = Vec::new();
    let mut failed = Vec::new();
    for n in 0..45 {
        fx.send(&format!("large{n}"), true, "").await;
        for (what, _, after) in work(&engine, Duration::from_secs(10)).await {
            if what.starts_with("failed") { failed.push((n, what)) } else { late.push(after) }
        }
    }
    assert_eq!((late.len(), failed.len()), (45, 0), "{failed:?}");
    let failed = work(&engine, HOUR / 2).await;
    assert!(failed.len() == 1 && failed[0].0.contains("AccessDenied"), "{failed:?}");
    assert!(late[1..].iter().all(|after| *after < Duration::from_secs(1)), "{late:?}");
    assert_eq!(engine.stats().metrics["decode_failures"], 1);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_payload_that_is_gone_is_told_at_once() {
    let fx = fx(false).await;
    fx.send("large", true, "").await;
    fx.fail("NoSuchKey");
    let engine = fx.engine(|_| {});
    let handled = work(&engine, Duration::from_secs(2)).await;
    assert!(handled[0].0.contains("NoSuchKey"), "{handled:?}");
    assert_eq!(engine.receive_health().payload_failures, 0);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_message_does_not_wait_until_sqs_deletes_it() {
    let fx = fx(false).await;
    fx.send("large", true, "").await;
    fx.fail("ServiceUnavailable");
    let engine = fx.engine(|config| config.message_retention = 4.0 * 3600.0);
    let handled = work(&engine, HOUR * 4).await;
    assert_eq!(handled.len(), 1);
    assert!((HOUR * 3..HOUR * 3 + Duration::from_secs(35)).contains(&handled[0].2), "{handled:?}");
    engine.close(true).await;
}

/// SQS lets nobody hold a message for longer than 12 hours.
#[tokio::test(start_paused = true)]
async fn a_message_outlasts_the_longest_lease() {
    let fx = fx(false).await;
    fx.send("large", true, "").await;
    let fault = fx.fail("ServiceUnavailable");
    let engine = fx.engine(|_| {});
    assert!(work(&engine, HOUR * 30).await.is_empty());
    assert_eq!(fx.dead(), 0);
    fx.broker.clear_fault(fault);
    let handled = work(&engine, Duration::from_secs(60)).await;
    assert_eq!((handled.len(), handled[0].1), (1, 4), "it goes back after 9 hours");
    assert_eq!(engine.stats().metrics["leases_expired"], 0);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_group_keeps_its_order_while_a_payload_is_awaited() {
    let fx = fx(true).await;
    for n in 0..4 {
        for group in ["a", "b", "c"] {
            // Only group c has nothing to fetch.
            fx.send(&format!("{group}{n}"), n == 1 && group != "c", group).await;
        }
    }
    let fault = fx.fail("ServiceUnavailable");
    let engine = fx.engine(|_| {});
    let handled = work(&engine, HOUR * 2).await;
    let names: Vec<_> = handled.iter().map(|(name, ..)| name.as_str()).collect();
    assert_eq!(names, ["a0", "b0", "c0", "c1", "c2", "c3"], "what is before the payload needs not wait for it");
    fx.broker.clear_fault(fault);
    let handled = work(&engine, Duration::from_secs(60)).await;
    for group in ["a", "b"] {
        let names: Vec<_> = handled.iter().map(|(name, ..)| name).filter(|name| name.starts_with(group)).collect();
        assert_eq!(names, [&format!("{group}1"), &format!("{group}2"), &format!("{group}3")]);
    }
    assert!(handled.iter().all(|(_, receives, _)| *receives == 1));
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_stop_releases_what_waits_at_once() {
    for abort in [true, false] {
        let fx = fx(false).await;
        for n in 0..50 {
            fx.send(&format!("large{n}"), true, "").await;
        }
        let fault = fx.fail("ServiceUnavailable");
        let engine = fx.engine(|config| config.wait_time = 1.0);
        assert!(work(&engine, HOUR).await.is_empty());
        let began = Instant::now();
        engine.stop_receiving(abort).await;
        engine.close(true).await;
        assert!(began.elapsed() < Duration::from_secs(3), "{abort}: {:?}", began.elapsed());
        fx.broker.clear_fault(fault);
        tokio::time::sleep(Duration::from_secs(2)).await; // an aborted long poll is over
        let engine = fx.engine(|_| {});
        assert_eq!(work(&engine, Duration::from_secs(5)).await.len(), 50, "{abort}");
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn without_heartbeats_messages_go_back_for_longer_each_time() {
    let fx = fx(false).await;
    fx.send("large", true, "").await;
    let fault = fx.fail("ServiceUnavailable");
    let engine = fx.engine(|config| config.heartbeat.enabled = false);
    assert!(work(&engine, Duration::from_secs(40 * 60)).await.is_empty());
    assert_eq!((fx.left(), fx.dead()), (1, 0));
    assert_eq!(fx.broker.fault_state(fault).unwrap().calls, 4, "after 0, 0.5, 2.5 and 10.5 minutes");
    assert_eq!(engine.stats().metrics["decode_failures"], 0);
    fx.broker.clear_fault(fault);
    assert_eq!(work(&engine, Duration::from_secs(120)).await.len(), 1);
    engine.close(true).await;
}

/// Outages of every kind at random times, single objects that fail, consumers that stop: every message is handled with
/// its payload, none is dead-lettered, and FIFO groups keep their order.
#[tokio::test(start_paused = true)]
async fn whatever_fails_nothing_is_lost() {
    let seeds: u64 = std::env::var("FANFERRO_SOAK_SEEDS").ok().and_then(|n| n.parse().ok()).unwrap_or(8);
    for seed in 0..seeds {
        let mut rng = StdRng::seed_from_u64(seed);
        let fx = fx(seed % 2 == 1).await;
        let mut sent = BTreeMap::<String, Vec<String>>::new();
        let mut seen = BTreeSet::new();
        let mut order = BTreeMap::<String, Vec<u32>>::new();
        let mut engine = fx.engine(|config| config.max_in_flight = [2, 20][usize::from(seed % 4 > 1)]);
        let mut fault = None;
        let (mut restarts, mut denied, mut denied_for) = (0, false, 0);
        for step in 0..60_u32 {
            for n in 0..rng.random_range(0..30_u32) {
                let group = format!("g{}", rng.random_range(0..5));
                let name = format!("{group}/{}", step * 100 + n);
                fx.send(&name, rng.random_bool(0.5), &group).await;
                sent.entry(group).or_default().push(name);
            }
            // Once, as messages to which access is denied for an hour are handed over with the error.
            if rng.random_bool(0.3) || denied_for > 2400 {
                denied_for = 0;
                if let Some(fault) = fault.take() {
                    fx.broker.clear_fault(fault);
                }
                if rng.random_bool(0.7) {
                    let codes = ["ServiceUnavailable", "SlowDown", "AccessDenied", "KMS.DisabledException"];
                    let code = codes[rng.random_range(0..codes.len())];
                    let code = if denied && code == "AccessDenied" { "SlowDown" } else { code };
                    denied |= code == "AccessDenied";
                    let times = rng.random_bool(0.3).then(|| rng.random_range(1..30));
                    fault = Some(fx.broker.fail(Fault { times, ..Fault::new("s3:GetObject", code) }).unwrap());
                }
            }
            if restarts < 3 && rng.random_bool(0.05) {
                restarts += 1;
                engine.stop_receiving(rng.random()).await;
                engine.close(true).await;
                engine = fx.engine(|_| {});
            }
            if step == 59 {
                fx.broker.clear_faults();
            }
            let time = if step == 59 { 120 } else { rng.random_range(1..600) };
            denied_for += time;
            for (name, ..) in work(&engine, Duration::from_secs(time)).await {
                assert!(!name.starts_with("failed"), "seed {seed}: {name}");
                let (group, number) = name.split_once('/').unwrap();
                order.entry(group.into()).or_default().push(number.parse().unwrap());
                seen.insert(name);
            }
        }
        let missing: Vec<_> = sent.values().flatten().filter(|name| !seen.contains(*name)).collect();
        assert!(missing.is_empty(), "seed {seed}: {missing:?}, {} left", fx.left());
        assert_eq!((fx.left(), fx.dead()), (0, 0), "seed {seed}");
        if fx.fifo {
            assert!(order.values().all(|numbers| numbers.is_sorted()), "seed {seed}: {order:?}");
        }
        assert_eq!(*engine.inner.held.borrow(), 0, "seed {seed}");
        assert_eq!(engine.stats().leases, 0, "seed {seed}");
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn an_sns_endpoint_out_of_reach_costs_no_message() {
    #[derive(Debug)]
    struct Unreachable(Arc<dyn crate::backend::HttpFetch>, AtomicU64);
    #[async_trait::async_trait]
    impl crate::backend::HttpFetch for Unreachable {
        async fn get(&self, url: &str, max_bytes: usize) -> Result<Bytes> {
            if self.1.load(Ordering::SeqCst) == 0 {
                return self.0.get(url, max_bytes).await;
            }
            self.1.fetch_add(1, Ordering::SeqCst);
            Err(Error::Http("operation timed out".into()))
        }
    }
    let mut fx = fx(false).await;
    let mut backend = fx.broker.backend();
    let http = Arc::new(Unreachable(backend.http.clone(), AtomicU64::new(1)));
    backend.http = http.clone();
    fx.client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    fx.client.events().set_enabled(&[EventKind::SnsCertificateUnavailable]);
    let document = MemoryBroker::sign_sns_document(
        r#"{"Type":"Notification","MessageId":"1","TopicArn":"arn:aws:sns:us-east-1:000000000000:orders","Message":"placed","Timestamp":"2026-12-15T00:00:00.000Z"}"#,
    )
    .unwrap();
    for _ in 0..20 {
        let request = SendRequest { body: document.clone(), ..SendRequest::default() };
        fx.client.backend().sqs.send_message(&fx.url, request).await.unwrap();
    }
    let engine = fx.engine(|_| {});
    assert!(work(&engine, HOUR).await.is_empty());
    assert_eq!((fx.left(), fx.dead()), (20, 0));
    let health = engine.receive_health();
    assert!(health.sns_certificate_failures > 100 && health.sns_certificate_failing_since.is_some());
    assert_eq!(health.payload_failures, 0);
    assert_eq!(fx.client.events().drain(100).len(), 60);
    http.1.store(0, Ordering::SeqCst);
    let handled = work(&engine, Duration::from_secs(35)).await;
    assert_eq!(handled.len(), 20);
    assert!(handled.iter().all(|(name, receives, _)| name == "placed" && *receives == 1), "{handled:?}");
    assert_eq!(engine.receive_health().sns_certificate_failures, 0);
    engine.close(true).await;
}

impl Fx {
    /// Makes the payloads that exist now unreadable.
    fn forbid_payloads(&mut self) -> Arc<Forbids> {
        let keys = self.broker.object_keys("payloads", "").unwrap();
        let mut backend = self.client.backend().clone();
        let forbids = Arc::new(Forbids::new(backend.objects.clone(), keys));
        backend.objects = forbids.clone();
        self.client = Client::with_backend(backend, self.client.config().clone()).unwrap();
        self.client.events().set_enabled(&[EventKind::PayloadUnavailable]);
        forbids
    }

    async fn receive(&self) -> Vec<crate::backend::ReceivedMessage> {
        let request = crate::backend::ReceiveRequest {
            queue_url: self.url.clone(),
            max_messages: 10,
            wait_time: Duration::ZERO,
            visibility_timeout: Some(Duration::from_secs(180)),
            attempt_id: None,
            repeats: false,
        };
        self.broker.backend().sqs.receive_messages(request).await.unwrap()
    }
}

/// However many payloads nobody may read, the others of the bucket don't wait for them.
#[tokio::test(start_paused = true)]
async fn payloads_that_nobody_may_read_do_not_hold_up_the_others() {
    let mut fx = fx(false).await;
    for n in 0..200 {
        fx.send(&format!("bad{n}"), true, "").await;
    }
    fx.forbid_payloads();
    let engine = fx.engine(|_| {});
    assert!(work(&engine, HOUR).await.is_empty());
    fx.client.events().drain(1000);
    for n in 0..60 {
        fx.send(&format!("good{n}"), true, "").await;
        let handled = work(&engine, Duration::from_secs(1)).await;
        assert!(handled.iter().any(|(name, ..)| *name == format!("good{n}")), "{n}: {handled:?}");
    }
    assert!(fx.client.events().drain(1000).len() <= 2, "once a minute, also when some succeed");
    engine.close(true).await;
}

/// More of them than are in flight at once, received last, with as many good ones waiting as can.
#[tokio::test(start_paused = true)]
async fn whoever_has_what_it_needs_gets_a_permit() {
    for (max_in_flight, bad) in [(20, 30), (1, 1)] {
        let mut fx = fx(false).await;
        for n in 0..bad {
            fx.send(&format!("bad{n}"), true, "").await;
        }
        fx.forbid_payloads();
        while !fx.receive().await.is_empty() {} // they come again after 3 minutes
        for n in 0..MAX_HELD {
            fx.send(&format!("good{n}"), true, "").await;
        }
        let fault = fx.fail("ServiceUnavailable");
        let engine = fx.engine(|config| {
            config.max_in_flight = max_in_flight;
            config.extra_poller_slots = 0;
        });
        assert!(work(&engine, HOUR).await.is_empty());
        fx.broker.clear_fault(fault);
        let handled = work(&engine, Duration::from_secs(120)).await;
        assert_eq!(handled.iter().filter(|(name, ..)| name.starts_with("good")).count(), MAX_HELD, "{max_in_flight}");
        engine.close(true).await;
    }
}

/// Also while others wait for a bucket that stays out.
#[tokio::test(start_paused = true)]
async fn a_bucket_that_is_back_does_not_wait_for_another() {
    let mut fx = fx(false).await;
    fx.broker.backend().objects.create_bucket("other").await.unwrap();
    let mut config = fx.client.config().clone();
    config.fetch.allowed_buckets = vec!["*".into()];
    fx.client = Client::with_backend(fx.broker.backend(), config.clone()).unwrap();
    config.offload.as_mut().unwrap().bucket = "other".into();
    let client = Client::with_backend(fx.broker.backend(), config).unwrap();
    let other = Fx { broker: fx.broker.clone(), client, url: fx.url.clone(), dlq: fx.dlq.clone(), fifo: false };
    for n in 0..10 {
        other.send(&format!("other{n}"), true, "").await;
    }
    for n in 0..MAX_HELD + 100 {
        fx.send(&format!("large{n}"), true, "").await;
    }
    let fail = |bucket: &str| {
        let fault = Fault { resource: Some(bucket.into()), ..Fault::new("s3:GetObject", "ServiceUnavailable") };
        fx.broker.fail(fault).unwrap()
    };
    fail("payloads");
    let fault = fail("other");
    let engine = fx.engine(|_| {});
    assert!(work(&engine, Duration::from_secs(600)).await.is_empty());
    fx.broker.clear_fault(fault);
    assert_eq!(work(&engine, Duration::from_secs(60)).await.len(), 10);
    engine.close(true).await;
}

/// S3's servers don't hear of a permission at the same time.
#[tokio::test(start_paused = true)]
async fn a_permission_that_comes_back_bit_by_bit_costs_no_message() {
    let mut fx = fx(false).await;
    for n in 0..300 {
        fx.send(&format!("large{n}"), true, "").await;
    }
    let forbids = fx.forbid_payloads();
    let engine = fx.engine(|_| {});
    assert!(work(&engine, HOUR / 2).await.is_empty());
    forbids.deny_only(0.8);
    let mut handled = work(&engine, Duration::from_secs(180)).await;
    forbids.deny_only(0.0);
    handled.extend(work(&engine, Duration::from_secs(120)).await);
    assert_eq!(handled.len(), 300);
    assert!(handled.iter().all(|(name, receives, _)| name.starts_with("large") && *receives == 1));
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn all_that_wait_are_handed_over_before_sqs_deletes_them() {
    let fx = fx(false).await;
    for n in 0..200 {
        fx.send(&format!("large{n}"), true, "").await;
    }
    fx.fail("ServiceUnavailable");
    let engine = fx.engine(|config| config.message_retention = 3600.0);
    let handled = work(&engine, Duration::from_secs(46 * 60)).await;
    assert_eq!(handled.len(), 200);
    assert!(handled.iter().all(|(name, ..)| name.contains("ServiceUnavailable")), "{:?}", handled[0]);
    engine.close(true).await;
}

/// An answer to one fetch tells nobody who cannot wait for it anything.
#[tokio::test(start_paused = true)]
async fn without_heartbeats_every_message_asks() {
    let blip = || Fault { times: Some(5), ..Fault::new("s3:GetObject", "ServiceUnavailable") };
    let fx = fx(false).await;
    for n in 0..50 {
        fx.send(&format!("large{n}"), true, "").await;
    }
    fx.broker.fail(blip()).unwrap();
    let engine = fx.engine(|config| config.heartbeat.enabled = false);
    let handled = work(&engine, Duration::from_secs(40)).await;
    assert_eq!(handled.iter().filter(|(_, receives, _)| *receives == 1).count(), 45);
    assert_eq!(handled.len(), 50);
    engine.close(true).await;

    // AWS Lambda: what cannot be had goes back at once, however many records there are.
    for n in 0..200 {
        fx.send(&format!("large{n}"), true, "").await;
    }
    fx.send("small", false, "").await;
    fx.fail("ServiceUnavailable");
    let mut backend = fx.client.backend().clone();
    backend.sqs = Arc::new(StuckVisibility::slow(backend.sqs.clone(), 100_000, Duration::from_millis(20)));
    let client = Client::with_backend(backend, fx.client.config().clone()).unwrap();
    let mut config = ConsumerConfig::new(fx.url.clone());
    config.external = true;
    config.heartbeat.enabled = false;
    let engine = ConsumerEngine::new(&client, config).unwrap();
    engine.start().unwrap();
    let mut records = Vec::new();
    loop {
        let received = fx.receive().await;
        if received.is_empty() {
            break;
        }
        records.extend(received);
    }
    assert_eq!(records.len(), 201);
    let began = Instant::now();
    let ready = engine.accept_records(records).await.unwrap();
    assert_eq!(ready.iter().map(name).collect::<Vec<_>>(), ["small"]);
    assert!(began.elapsed() < Duration::from_secs(1), "{:?}", began.elapsed());
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_stop_does_not_wait_for_messages_that_go_back() {
    let mut fx = fx(false).await;
    fx.send("large", true, "").await;
    fx.fail("ServiceUnavailable");
    let mut backend = fx.client.backend().clone();
    backend.sqs = Arc::new(StuckVisibility::new(backend.sqs.clone(), 1000));
    fx.client = Client::with_backend(backend, fx.client.config().clone()).unwrap();
    let engine = fx.engine(|config| config.heartbeat.enabled = false);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let stopped = tokio::time::timeout(Duration::from_secs(5), engine.stop_receiving(true)).await;
    assert!(stopped.is_ok());
}

/// What was ready before a payload that is awaited, and what gets its own, goes on.
#[tokio::test(start_paused = true)]
async fn a_message_of_a_group_does_not_wait_for_those_behind_it() {
    let mut fx = fx(true).await;
    fx.send("a1", true, "a").await;
    let first = fx.broker.object_keys("payloads", "").unwrap().remove(0);
    fx.send("a2", true, "a").await;
    fx.forbid_payloads().allow(&first);
    let fault = fx.fail("ServiceUnavailable");
    let engine = fx.engine(|_| {});
    assert!(work(&engine, Duration::from_secs(60)).await.is_empty());
    fx.broker.clear_fault(fault);
    let handled = work(&engine, Duration::from_secs(60)).await;
    assert_eq!(handled.iter().map(|(name, ..)| name.as_str()).collect::<Vec<_>>(), ["a1"]);
    engine.close(true).await;
}

/// One that is retried comes back before those behind it, which waited for their payloads meanwhile.
#[tokio::test(start_paused = true)]
async fn a_group_keeps_its_order_when_an_earlier_message_is_retried() {
    let fx = fx(true).await;
    fx.send("a1", false, "a").await;
    fx.send("a2", true, "a").await;
    fx.send("a3", false, "a").await;
    let fault = fx.fail("ServiceUnavailable");
    let engine = fx.engine(|_| {});
    let first = engine.next_batch(1, Duration::from_secs(5)).await.remove(0);
    assert_eq!(name(&first), "a1");
    fx.broker.clear_fault(fault);
    assert!(engine.next_batch(1, Duration::from_secs(60)).await.is_empty(), "a2 waits until a1 is done");
    first.lease.nack(Duration::from_secs(5)).await.unwrap();
    let handled = work(&engine, Duration::from_secs(20)).await;
    assert_eq!(handled.iter().map(|(name, ..)| name.as_str()).collect::<Vec<_>>(), ["a1", "a2", "a3"]);
    engine.close(true).await;
}

/// A group that got its payloads takes no more places in flight than it uses.
#[tokio::test(start_paused = true)]
async fn a_long_handler_does_not_keep_others_from_going_on() {
    let fx = fx(true).await;
    fx.send("long", false, "long").await;
    for n in 0..9 {
        fx.send(&format!("a{n}"), true, "a").await;
    }
    let fault = fx.fail("ServiceUnavailable");
    let engine = fx.engine(|config| {
        config.max_in_flight = 5;
        config.extra_poller_slots = 0;
    });
    let long = engine.next_batch(1, Duration::from_secs(5)).await;
    assert_eq!(long.len(), 1);
    fx.broker.clear_fault(fault);
    for n in 0..9 {
        fx.send(&format!("small{n}"), false, &format!("s{n}")).await;
    }
    assert_eq!(work(&engine, Duration::from_secs(90)).await.len(), 18);
    drop(long);
    engine.close(true).await;
}

/// A quarter of the longest lease is left for its handler.
#[tokio::test(start_paused = true)]
async fn a_message_has_time_left_for_its_handler() {
    let fx = fx(false).await;
    fx.send("large", true, "").await;
    let fault = fx.fail("ServiceUnavailable");
    let engine = fx.engine(|config| config.heartbeat.max_lease = Some(600.0));
    let began = Instant::now();
    assert!(work(&engine, Duration::from_secs(440)).await.is_empty());
    assert_eq!(fx.left(), 1);
    fx.broker.clear_fault(fault);
    let delivery = engine.next_batch(1, Duration::from_secs(60)).await.remove(0);
    let left = Duration::from_secs(600).saturating_sub(began.elapsed());
    let receives = delivery.lease.message().system.approximate_receive_count;
    assert!(receives == 2 || left >= Duration::from_secs(149), "receive {receives}, {left:?} left");
    delivery.lease.mark_active();
    tokio::time::sleep(Duration::from_secs(140)).await;
    delivery.lease.ack().await.unwrap();
    assert_eq!((fx.left(), engine.stats().metrics["leases_expired"]), (0, 0));
    engine.close(true).await;
}

/// Someone else received it: it does not wait twice.
#[tokio::test(start_paused = true)]
async fn a_message_whose_lease_ran_out_waits_no_more() {
    let fx = fx(false).await;
    for n in 0..50 {
        fx.send(&format!("large{n}"), true, "").await;
    }
    let s3 = fx.fail("ServiceUnavailable");
    let engine = fx.engine(|_| {});
    assert!(work(&engine, Duration::from_secs(300)).await.is_empty());
    let sqs = fx.broker.fail(Fault::new("sqs:ChangeMessageVisibility", "ServiceUnavailable")).unwrap();
    assert!(work(&engine, Duration::from_secs(60)).await.is_empty());
    fx.broker.clear_fault(sqs);
    assert!(work(&engine, Duration::from_secs(60)).await.is_empty());
    assert_eq!(engine.stats().leases, 50);
    fx.broker.clear_fault(s3);
    assert_eq!(work(&engine, Duration::from_secs(60)).await.len(), 50);
    engine.close(true).await;
}

/// Who reads by URL may have no access to the bucket: that is no outage.
#[tokio::test]
async fn a_url_that_expired_is_no_outage_for_who_reads_by_url() {
    let mut fx = fx(false).await;
    let mut config = fx.client.config().clone();
    let offload = config.offload.as_mut().unwrap();
    (offload.reference, offload.presign_ttl) = (ReferenceMode::Both, 1.0);
    config.fetch.prefer = FetchPreference::Url;
    fx.client = Client::with_backend(fx.client.backend().clone(), config).unwrap();
    fx.send("old", true, "").await;
    fx.forbid_payloads();
    tokio::time::sleep(Duration::from_millis(2100)).await;
    let engine = fx.engine(|config| config.wait_time = 1.0);
    let received = OffsetDateTime::now_utc();
    let delivery = engine.next_batch(1, Duration::from_secs(5)).await.remove(0);
    assert!(delivery.decoded.as_ref().unwrap_err().to_string().contains("expired"), "{:?}", delivery.decoded);
    assert!(delivery.received_at - received < Duration::from_secs(1));
    assert_eq!(engine.receive_health().payload_failures, 0);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn urls_that_are_not_valid_yet_wait_and_hold_up_no_others() {
    /// Refuses the URLs that it is asked for in the first minute until 45 have passed.
    #[derive(Debug)]
    struct Early {
        inner: Arc<dyn crate::backend::HttpFetch>,
        began: Instant,
        early: Mutex<HashSet<String>>,
    }
    #[async_trait::async_trait]
    impl crate::backend::HttpFetch for Early {
        async fn get(&self, url: &str, max_bytes: usize) -> Result<Bytes> {
            let minutes = self.began.elapsed().as_secs() / 60;
            if minutes == 0 {
                self.early.lock().insert(url.to_string());
            }
            if minutes < 45 && self.early.lock().contains(url) {
                let error = AwsError::new("s3", "GetObject", AwsErrorKind::AccessDenied, "not valid yet");
                return Err(error.with_code(NOT_YET_VALID).into());
            }
            self.inner.get(url, max_bytes).await
        }
    }
    let mut fx = fx(false).await;
    let mut config = fx.client.config().clone();
    let offload = config.offload.as_mut().unwrap();
    (offload.reference, offload.presign_ttl) = (ReferenceMode::Url, 86400.0);
    config.fetch.prefer = FetchPreference::Url;
    let mut backend = fx.client.backend().clone();
    backend.http =
        Arc::new(Early { inner: backend.http.clone(), began: Instant::now(), early: Mutex::new(HashSet::new()) });
    fx.client = Client::with_backend(backend, config).unwrap();
    for n in 0..50 {
        fx.send(&format!("early{n}"), true, "").await;
    }
    let engine = fx.engine(|_| {});
    assert!(work(&engine, Duration::from_secs(60)).await.is_empty());
    for n in 0..44 {
        fx.send(&format!("good{n}"), true, "").await;
        let handled = work(&engine, Duration::from_secs(59)).await;
        assert_eq!(handled.len(), 1, "minute {n}: {handled:?}");
        assert!(handled[0].2 < Duration::from_secs(5), "{handled:?}");
    }
    let handled = work(&engine, Duration::from_secs(120)).await;
    assert_eq!(handled.iter().filter(|(name, receives, _)| name.starts_with("early") && *receives == 1).count(), 50);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_retried_message_is_not_held_up_by_those_behind_it() {
    // Nor when the application keeps one that it left to its visibility timeout.
    for leave in [false, true] {
        let fx = fx(true).await;
        fx.send("a1", false, "a").await;
        fx.send("a2", true, "a").await;
        let fault = fx.fail("ServiceUnavailable");
        let engine = fx.engine(|_| {});
        let first = engine.next_batch(1, Duration::from_secs(5)).await.remove(0);
        let kept = if leave {
            first.lease.leave();
            Some(first)
        } else {
            first.lease.nack(Duration::from_secs(5)).await.unwrap();
            None
        };
        let handled = work(&engine, HOUR).await;
        assert_eq!(handled.iter().map(|(name, receives, _)| (&name[..], *receives)).collect::<Vec<_>>(), [("a1", 2)]);
        fx.broker.clear_fault(fault);
        assert_eq!(work(&engine, HOUR).await.len(), 1);
        drop(kept);
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn receives_that_no_handler_saw_are_counted() {
    let fx = fx(true).await;
    fx.send("a1", false, "a").await;
    fx.send("a2", true, "a").await;
    let engine = fx.engine(|_| {});
    for _ in 0..4 {
        fx.broker.fail(Fault { times: Some(1), ..Fault::new("s3:GetObject", "ServiceUnavailable") }).unwrap();
        let first = engine.next_batch(1, Duration::from_secs(60)).await.remove(0);
        assert_eq!((name(&first), first.lease.hand_backs()), ("a1".into(), 0));
        tokio::time::sleep(Duration::from_secs(30)).await;
        first.lease.nack(Duration::from_secs(1)).await.unwrap();
    }
    engine.next_batch(1, Duration::from_secs(60)).await.remove(0).lease.ack().await.unwrap();
    let second = engine.next_batch(1, Duration::from_secs(60)).await.remove(0);
    let receives = second.lease.message().system.approximate_receive_count;
    assert_eq!((name(&second), receives - second.lease.hand_backs()), ("a2".into(), 1), "of {receives}");
    assert!(receives > 1);
    second.lease.ack().await.unwrap();
    assert_eq!(engine.inner.hand_backs.of(&second.lease.message().message_id), 0);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn on_lambda_receives_behind_a_message_that_goes_back_are_counted() {
    let fx = fx(true).await;
    fx.send("a1", true, "a").await;
    fx.send("a2", false, "a").await;
    fx.fail("ServiceUnavailable");
    let mut config = ConsumerConfig::new(fx.url.clone());
    config.external = true;
    config.fifo = true;
    config.heartbeat.enabled = false;
    let engine = ConsumerEngine::new(&fx.client, config).unwrap();
    engine.start().unwrap();
    let records = fx.receive().await;
    let ids: Vec<_> = records.iter().map(|message| message.message_id.clone()).collect();
    for received in 1..=2 {
        assert!(engine.accept_records(records.clone()).await.unwrap().is_empty());
        let hand_backs: Vec<_> = ids.iter().map(|id| engine.inner.hand_backs.of(id)).collect();
        assert_eq!(hand_backs, [received, received]);
    }
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn what_fails_only_now_and_then_is_no_fault_of_a_message() {
    /// Fails most of the fetches, without an answer.
    #[derive(Debug)]
    struct Part {
        inner: Arc<dyn crate::backend::HttpFetch>,
        rng: Mutex<StdRng>,
    }
    #[async_trait::async_trait]
    impl crate::backend::HttpFetch for Part {
        async fn get(&self, url: &str, max_bytes: usize) -> Result<Bytes> {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if self.rng.lock().random_bool(0.8) {
                return Err(Error::Http("503 Slow Down".into()));
            }
            self.inner.get(url, max_bytes).await
        }
    }
    let mut fx = fx(false).await;
    let mut config = fx.client.config().clone();
    let offload = config.offload.as_mut().unwrap();
    offload.reference = ReferenceMode::Url;
    offload.presign_ttl = 86400.0;
    config.fetch.prefer = FetchPreference::Url;
    let mut backend = fx.client.backend().clone();
    backend.http = Arc::new(Part { inner: backend.http.clone(), rng: Mutex::new(StdRng::seed_from_u64(1)) });
    fx.client = Client::with_backend(backend, config).unwrap();
    let engine = fx.engine(|_| {});
    let mut handled = Vec::new();
    for n in 0..60 {
        for m in 0..10 {
            fx.send(&format!("large{n}-{m}"), true, "").await;
        }
        handled.extend(work(&engine, Duration::from_secs(30)).await);
    }
    assert!(handled.len() > 100, "{}", handled.len());
    assert!(handled.iter().all(|(name, ..)| name.starts_with("large")), "{handled:?}");
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn an_old_message_that_only_waits_for_its_turn_is_not_given_up() {
    let fx = fx(true).await;
    for n in 0..2 {
        fx.send(&format!("a{n}"), true, "a").await;
    }
    fx.broker.fail(Fault { times: Some(1), ..Fault::new("s3:GetObject", "ServiceUnavailable") }).unwrap();
    let engine = fx.engine(|config| {
        config.max_in_flight = 2;
        config.message_retention = 0.0; // older than it may get
        config.extra_poller_slots = 0;
    });
    let mut decoded = Vec::new();
    while decoded.len() < 2 {
        for delivery in engine.next_batch(10, Duration::from_secs(60)).await {
            decoded.push(delivery.decoded.is_ok());
            tokio::time::sleep(Duration::from_secs(2)).await;
            delivery.lease.ack().await.unwrap();
        }
    }
    assert_eq!(decoded, [false, true]);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn what_waited_is_handed_over_at_the_rate_limit_and_not_while_paused() {
    let fx = fx(false).await;
    for n in 0..100 {
        fx.send(&format!("large{n}"), true, "").await;
    }
    let fault = fx.fail("ServiceUnavailable");
    let engine = fx.engine(|config| {
        config.rate_limit = Some(crate::consumer::RateLimitConfig { per_second: 5.0, burst: Some(5) });
    });
    assert!(work(&engine, Duration::from_secs(600)).await.is_empty());
    engine.pause();
    fx.broker.clear_fault(fault);
    assert!(work(&engine, Duration::from_secs(600)).await.is_empty());
    engine.resume();
    let handled = work(&engine, Duration::from_secs(60)).await;
    assert_eq!(handled.len(), 100);
    let took = handled.last().unwrap().2 - handled[0].2;
    assert!((17..22).contains(&took.as_secs()), "{took:?}");
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_certificate_at_hand_says_nothing_of_a_new_one() {
    let fx = fx(false).await;
    let engine = fx.engine(|_| {});
    let [old, new] =
        ["old", "new"].map(|name| Need::Certificate(format!("https://sns.us-east-1.amazonaws.com/{name}")));
    let source = engine.inner.sources.of(&new);
    for _ in 0..20 {
        source.failed(&Error::Http("operation timed out".into()), false);
        engine.inner.sources.at_hand(&old);
    }
    assert!(source.is_out());
    assert_eq!(engine.receive_health().sns_certificate_failures, 20);
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_stop_does_not_wait_for_the_fetch_of_a_message_that_is_held() {
    #[derive(Debug)]
    struct Hangs(AtomicU64);
    #[async_trait::async_trait]
    impl crate::backend::HttpFetch for Hangs {
        async fn get(&self, _: &str, _: usize) -> Result<Bytes> {
            if self.0.fetch_add(1, Ordering::SeqCst) > 0 {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
            Err(Error::Http("operation timed out".into()))
        }
    }
    let mut fx = fx(false).await;
    let mut config = fx.client.config().clone();
    config.offload.as_mut().unwrap().reference = ReferenceMode::Url;
    config.fetch.prefer = FetchPreference::Url;
    let mut backend = fx.client.backend().clone();
    backend.http = Arc::new(Hangs(AtomicU64::new(0)));
    fx.client = Client::with_backend(backend, config).unwrap();
    fx.send("large", true, "").await;
    let engine = fx.engine(|config| config.wait_time = 1.0);
    tokio::time::sleep(Duration::from_secs(5)).await;
    let began = Instant::now();
    engine.stop_receiving(false).await;
    assert!(began.elapsed() < Duration::from_secs(2), "{:?}", began.elapsed());
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_stop_does_not_wait_for_an_application_that_takes_no_messages() {
    let fx = fx(false).await;
    for n in 0..40 {
        fx.send(&format!("small{n}"), false, "").await;
    }
    let engine = fx.engine(|config| {
        config.max_in_flight = 4;
        config.batch_size = 2;
        config.extra_poller_slots = 2;
        config.max_pollers = Some(4);
    });
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert!(tokio::time::timeout(Duration::from_secs(30), engine.stop_receiving(true)).await.is_ok());
    engine.close(true).await;
}

/// A pointer to an object that is not there, which S3 calls denied where the consumer may not list the bucket.
fn no_such_object(n: usize) -> String {
    pointer(&format!("p/none{n}"), None)
}

fn pointer(key: &str, url: Option<String>) -> String {
    let (bucket, key, sha256) = (Some("payloads".into()), Some(key.into()), Some("0".repeat(64)));
    PayloadPointer { bucket, key, url, size: Some(10), sha256, format: PointerFormat::Fanferro }.to_body().unwrap()
}

/// Whoever may send to the queue, and what they can bring about.
struct Sender<'a>(&'a Fx);

impl Sender<'_> {
    async fn send(&self, body: &str, id: &str, group: &str) {
        let mut attributes = MessageAttributes::new();
        attributes.insert(reserved::CLAIM_CHECK.into(), AttributeValue::string("v1"));
        let request = SendRequest {
            body: body.into(),
            attributes,
            group_id: self.0.fifo.then(|| group.to_string()),
            deduplication_id: self.0.fifo.then(|| id.to_string()),
            ..SendRequest::default()
        };
        self.0.client.backend().sqs.send_message(&self.0.url, request).await.unwrap();
    }
}

/// Denies what does not exist, as S3 does without `s3:ListBucket`, and answers no host but its own.
#[derive(Debug)]
struct Strict(Arc<dyn crate::backend::HttpFetch>);

#[async_trait::async_trait]
impl crate::backend::HttpFetch for Strict {
    async fn get(&self, url: &str, max_bytes: usize) -> Result<Bytes> {
        if url.starts_with("https://") {
            return Err(Error::Http("dns error: no such host".into()));
        }
        self.0.get(url, max_bytes).await
    }
}

async fn strict(fifo: bool) -> Fx {
    let mut fx = fx(fifo).await;
    let mut backend = fx.client.backend().clone();
    backend.objects = Arc::new(Forbids::missing(backend.objects.clone()));
    backend.http = Arc::new(Strict(backend.http.clone()));
    let mut config = fx.client.config().clone();
    config.fetch.allowed_url_hosts = vec!["*.example.com".into()];
    fx.client = Client::with_backend(backend, config).unwrap();
    fx
}

#[tokio::test(start_paused = true)]
async fn a_sender_does_not_stop_the_queue() {
    let fx = strict(false).await;
    let sender = Sender(&fx);
    let engine = fx.engine(|_| {});
    for n in 0..3000 {
        let body = if n % 2 == 0 {
            no_such_object(n)
        } else {
            // A host that nobody ever heard of, for which the bucket is to get the blame.
            pointer("", Some(format!("https://h{}.example.com/x", n % 300)))
        };
        sender.send(&body, &n.to_string(), "").await;
    }
    let mut failed = 0;
    for n in 0..70 {
        fx.send(&format!("large{n}"), true, "").await;
        fx.send(&format!("small{n}"), false, "").await;
        let handled = work(&engine, Duration::from_secs(60)).await;
        for kind in ["large", "small"] {
            let one = handled.iter().find(|(name, ..)| *name == format!("{kind}{n}"));
            assert!(one.is_some_and(|(_, receives, _)| *receives == 1), "minute {n}: {kind}");
            if n > 2 {
                assert!(one.unwrap().2 < Duration::from_secs(5), "minute {n}: {one:?}");
            }
        }
        failed += handled.iter().filter(|(name, ..)| name.starts_with("failed")).count();
        assert!(engine.stats().leases <= MAX_REFUSED + 60, "{}", engine.stats().leases);
    }
    let failures = work(&engine, HOUR * 2).await;
    assert_eq!((failed + failures.len(), fx.left(), fx.dead()), (3000, 0, 0));
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_host_that_never_answered_a_request_is_in_doubt() {
    // One that a URL without a checksum names, for which nobody asks it; another port of one that answers.
    let unchecked = r#"{"url":"https://h1.example.com/x","size":10}"#;
    for (first, url) in [(unchecked, "https://h1.example.com/x"), ("", "http://up.example.com:444/x")] {
        let mut fx = strict(false).await;
        let mut backend = fx.client.backend().clone();
        backend.http = Arc::new(Strict(Arc::new(Up)));
        let mut config = fx.client.config().clone();
        config.fetch.allow_http = true;
        fx.client = Client::with_backend(backend, config).unwrap();
        let sender = Sender(&fx);
        let engine = fx.engine(|_| {});
        let first = if first.is_empty() { url_only("http://up.example.com/x") } else { first.to_string() };
        sender.send(&first, "first", "").await;
        work(&engine, Duration::from_secs(5)).await;
        for n in 0..1100 {
            sender.send(&url_only(url), &n.to_string(), "").await;
        }
        work(&engine, HOUR / 6).await;
        fx.send("good", false, "").await;
        assert_eq!(work(&engine, Duration::from_secs(5)).await[0].0, "good", "{url}");
        assert_eq!(engine.receive_health().payload_failures, 0);
        work(&engine, HOUR * 3).await;
        assert_eq!(fx.left(), 0, "{url}");
        engine.close(true).await;
    }
}

fn url_only(url: &str) -> String {
    let sha256 = Some("0".repeat(64));
    let (url, size) = (Some(url.to_string()), Some(10));
    PayloadPointer { bucket: None, key: None, url, size, sha256, format: PointerFormat::Fanferro }.to_body().unwrap()
}

/// A host that refuses what it is asked for, on its usual port only.
#[derive(Debug)]
struct Up;

#[async_trait::async_trait]
impl crate::backend::HttpFetch for Up {
    async fn get(&self, url: &str, _max_bytes: usize) -> Result<Bytes> {
        if url.contains(":444") {
            return Err(Error::Http("connect timeout".into()));
        }
        let mut error = AwsError::new("s3", "GetObject", AwsErrorKind::AccessDenied, "no");
        error.status = Some(403);
        Err(error.into())
    }
}

#[tokio::test(start_paused = true)]
async fn a_policy_that_is_mended_within_the_hour_costs_no_message_of_a_backlog() {
    let fx = fx(false).await;
    for n in 0..3000 {
        fx.send(&format!("large{n}"), true, "").await;
    }
    let fault = fx.fail("AccessDenied");
    let engine = fx.engine(|_| {});
    let handled = work(&engine, HOUR * 5 / 6).await;
    assert!(handled.is_empty(), "{:?}", handled.first());
    fx.broker.clear_fault(fault);
    let handled = work(&engine, HOUR / 2).await;
    assert_eq!(handled.iter().filter(|(name, ..)| name.starts_with("large")).count(), 3000);
    assert_eq!((fx.left(), fx.dead()), (0, 0));
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_group_whose_hour_is_used_up_gets_as_much_of_it_back_as_passes() {
    let fx = strict(true).await;
    let engine = fx.engine(|_| {});
    for (n, (idle, patience)) in [(0, 60), (30, 30), (1, 1), (300, 60)].into_iter().enumerate() {
        tokio::time::sleep(Duration::from_secs(idle * 60)).await;
        Sender(&fx).send(&no_such_object(n), &n.to_string(), "a").await;
        let sent = Instant::now();
        while work(&engine, Duration::from_secs(1)).await.is_empty() {}
        let minutes = sent.elapsed().as_secs_f64() / 60.0;
        assert!((minutes - f64::from(patience)).abs() < 1.0, "{minutes} minutes after {idle} without one");
    }
    engine.close(true).await;
}

/// An object whose key is disabled, which a sender may know of, in a bucket whose other objects can be read.
#[tokio::test(start_paused = true)]
async fn a_key_that_fails_for_some_objects_only_does_not_stop_the_queue() {
    for fifo in [false, true] {
        let mut fx = fx(fifo).await;
        let mut backend = fx.client.backend().clone();
        backend.objects = Arc::new(Forbids::key_of("p/none", backend.objects.clone()));
        fx.client = Client::with_backend(backend, fx.client.config().clone()).unwrap();
        for n in 0..1100 {
            Sender(&fx).send(&no_such_object(n), &n.to_string(), if n == 0 { "a" } else { "b" }).await;
        }
        let engine = fx.engine(|_| {});
        work(&engine, HOUR / 6).await;
        for name in ["small", "large"] {
            fx.send(name, name == "large", "c").await;
            assert_eq!(work(&engine, Duration::from_secs(5)).await[0].0, name);
        }
        fx.send("behind", false, "a").await;
        let handled = work(&engine, HOUR + Duration::from_secs(120)).await;
        assert!(handled.iter().any(|(name, ..)| name == "behind"), "{fifo}");
        engine.close(true).await;
    }
}

/// What a sender names meanwhile, S3 has not: that says nothing of a policy or a key that is wrong.
#[tokio::test(start_paused = true)]
async fn an_object_that_is_not_there_costs_others_no_time() {
    for code in ["KMS.DisabledException", "AccessDenied"] {
        let mut fx = fx(false).await;
        for n in 0..20 {
            fx.send(&format!("large{n}"), true, "").await;
        }
        let forbids = fx.forbid_payloads();
        forbids.with_code(code);
        let engine = fx.engine(|_| {});
        for n in 0..50 {
            Sender(&fx).send(&no_such_object(n), &n.to_string(), "").await;
            let handled = work(&engine, Duration::from_secs(60)).await;
            assert!(handled.len() == 1 && handled[0].0.contains("NoSuchKey"), "{code}, minute {n}: {handled:?}");
        }
        assert_eq!(engine.receive_health().payload_failures > 100, code != "AccessDenied");
        forbids.deny_only(0.0);
        assert_eq!(work(&engine, Duration::from_secs(70)).await.len(), 20);
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn an_outage_is_told_from_what_a_sender_brings_about() {
    let fx = strict(false).await;
    let sender = Sender(&fx);
    let engine = fx.engine(|_| {});
    let nowhere = pointer("", Some("https://h1.example.com/x".into()));
    sender.send(&no_such_object(1), "1", "").await;
    sender.send(&nowhere, "2", "").await;
    work(&engine, HOUR / 6).await;
    let health = engine.receive_health();
    assert_eq!((health.payload_failures, health.payload_failing_since), (0, None));
    assert!(health.last_payload_error.is_some());
    // A key that is disabled is not hidden by objects that are denied meanwhile.
    let fault = fx.fail("KMS.DisabledException");
    fx.send("large", true, "").await;
    work(&engine, HOUR / 6).await;
    fx.broker.clear_fault(fault);
    work(&engine, Duration::from_secs(1)).await;
    let health = engine.receive_health();
    engine.close(true).await;
    let kind = health.last_payload_error.unwrap().error.aws().unwrap().kind;
    assert!(health.payload_failures > 5 && kind == AwsErrorKind::Kms, "{} {kind:?}", health.payload_failures);
}

#[tokio::test(start_paused = true)]
async fn a_sender_holds_up_a_group_for_an_hour() {
    for (fifo, count) in [(false, 1), (true, 1), (true, 200)] {
        let fx = strict(fifo).await;
        for n in 0..count {
            Sender(&fx).send(&no_such_object(n), &n.to_string(), "a").await;
        }
        fx.send("good", false, "a").await;
        let engine = fx.engine(|_| {});
        let handled = work(&engine, HOUR + Duration::from_secs(300)).await;
        let good = handled.iter().find(|(name, ..)| name == "good").unwrap();
        assert!(if fifo { good.2 < HOUR + Duration::from_secs(240) } else { good.2 < HOUR / 60 }, "{count}: {good:?}");
        let failed: Vec<_> = handled.iter().filter(|(name, ..)| name.contains("s3:ListBucket on the bucket")).collect();
        assert_eq!(failed.len(), count, "{handled:?}");
        assert!(failed[0].2 >= HOUR && failed[0].2 < HOUR + Duration::from_secs(60), "{:?}", failed[0]);
        engine.close(true).await;
    }
}

#[tokio::test(start_paused = true)]
async fn on_lambda_a_sender_holds_up_a_group_for_an_hour() {
    let fx = strict(true).await;
    for n in 0..20 {
        Sender(&fx).send(&no_such_object(n), &n.to_string(), "a").await;
    }
    fx.send("good", false, "a").await;
    let mut config = ConsumerConfig::new(fx.url.clone());
    (config.external, config.fifo, config.heartbeat.enabled) = (true, true, false);
    let engine = ConsumerEngine::new(&fx.client, config).unwrap();
    engine.start().unwrap();
    let began = Instant::now();
    'polls: loop {
        for delivery in engine.accept_records(fx.receive().await).await.unwrap() {
            let good = delivery.decoded.is_ok();
            // As Lambda does with what the function reports as done.
            let handle = delivery.lease.message().receipt_handle.clone();
            fx.client.backend().sqs.delete_message_batch(&fx.url, vec![handle]).await.unwrap();
            delivery.lease.ack().await.unwrap();
            if good {
                break 'polls;
            }
        }
        assert!(began.elapsed() < HOUR * 5 / 4, "{} left", fx.left());
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_message_that_was_refused_outlasts_an_outage_that_follows() {
    let fx = fx(false).await;
    let engine = fx.engine(|_| {});
    for n in 0..10 {
        fx.send(&format!("large{n}"), true, "").await;
    }
    for (code, time) in [("AccessDenied", HOUR / 2), ("ServiceUnavailable", HOUR * 3)] {
        let fault = fx.fail(code);
        let handled = work(&engine, time).await;
        assert!(handled.is_empty(), "{code}: {handled:?}");
        fx.broker.clear_fault(fault);
    }
    let handled = work(&engine, HOUR / 60).await;
    assert_eq!(handled.iter().filter(|(name, ..)| name.starts_with("large")).count(), 10, "{handled:?}");
    engine.close(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_host_that_answered_once_is_held_for_as_long_as_it_is_out() {
    let mut fx = fx(false).await;
    let mut config = fx.client.config().clone();
    let offload = config.offload.as_mut().unwrap();
    (offload.reference, offload.presign_ttl) = (ReferenceMode::Url, 6.0 * 86400.0);
    fx.client = Client::with_backend(fx.client.backend().clone(), config).unwrap();
    let engine = fx.engine(|_| {});
    fx.send("first", true, "").await;
    assert_eq!(work(&engine, Duration::from_secs(5)).await.len(), 1);
    let fault = fx.fail("ServiceUnavailable");
    fx.send("second", true, "").await;
    assert!(work(&engine, HOUR * 5).await.is_empty());
    assert!(engine.receive_health().payload_failures > 100);
    fx.broker.clear_fault(fault);
    assert_eq!(work(&engine, Duration::from_secs(40)).await[0].0, "second");
    engine.close(true).await;
}
