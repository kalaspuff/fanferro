use bytes::Bytes;

use super::*;
use crate::backend::memory::MemoryBroker;
use crate::backend::testing::{
    BatchFailure, Digest, SlowBatches, SlowUploads, ThrottledBatches, ThrottledPublishBatches, WrongDigests,
    allow_topics,
};
use crate::backend::{ReceiveRequest, StringMap};
use crate::client::ClientConfig;
use crate::events::{EventKind, FieldValue};
use crate::transport::OffloadSettings;
use crate::transport::claim_check::{EncryptionSettings, PointerFormat, ReferenceMode};
use crate::types::{AttributeValue, MessageAttributes};

async fn setup(config: ClientConfig) -> (MemoryBroker, Client) {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let client = Client::with_backend(broker.backend(), config).unwrap();
    (broker, client)
}

fn message(id: &str, body: &str) -> OutgoingMessage {
    OutgoingMessage {
        wire: WireMessage::new(Bytes::copy_from_slice(body.as_bytes()), MessageAttributes::new()),
        message_id: id.into(),
        ..OutgoingMessage::default()
    }
}

fn queue(url: &str) -> Destination {
    Destination::Queue { url: url.into(), fifo: false, content_based_deduplication: false, max_message_size: None }
}

#[tokio::test]
async fn sends_to_standard_queue() {
    let (broker, client) = setup(ClientConfig::default()).await;
    let url = client.backend().sqs.create_queue("q", &StringMap::new(), &StringMap::new()).await.unwrap();
    let mut msg = message("m1", "hello");
    msg.wire.attributes.insert("tenant".into(), AttributeValue::string("acme"));
    let receipt = client.publish(&queue(&url), msg).await.unwrap();
    assert_eq!(receipt.message_id, "m1");
    assert!(!receipt.transport_message_id.is_empty());
    let stored = broker.queue_messages(&url).unwrap();
    assert_eq!(stored[0].body, "hello");
    assert_eq!(client.metrics().messages_published.get(), 1);
}

#[tokio::test]
async fn validates_destination_options() {
    let (_, client) = setup(ClientConfig::default()).await;
    let fifo =
        Destination::Queue { url: "u".into(), fifo: true, content_based_deduplication: false, max_message_size: None };
    let err = client.publish(&fifo, message("m", "x")).await.unwrap_err();
    assert!(err.to_string().contains("group_id"));
    let mut delayed = message("m", "x");
    delayed.delay = Some(Duration::from_secs(1));
    let mut grouped = delayed.clone();
    grouped.group_id = Some("g".into());
    assert!(client.publish(&fifo, grouped).await.is_err());
    delayed.delay = Some(Duration::from_secs(901));
    assert!(client.publish(&queue("u"), delayed).await.is_err());
    let mut dedup = message("m", "x");
    dedup.deduplication_id = Some("d".into());
    assert!(client.publish(&queue("u"), dedup).await.is_err());
    let topic =
        Destination::Topic { arn: "a".into(), fifo: false, content_based_deduplication: false, max_message_size: None };
    let mut topic_delay = message("m", "x");
    topic_delay.delay = Some(Duration::from_secs(1));
    assert!(client.publish(&topic, topic_delay).await.is_err());
    let mut subject = message("m", "x");
    subject.subject = Some("s".into());
    assert!(client.publish(&queue("u"), subject).await.is_err());
    for header in ["", "Root=1-5759e988-bd862e3fe1be46a994272793\nParent=1", "Root=\u{e9}"] {
        let mut traced = message("m", "x");
        traced.trace_header = Some(header.into());
        let err = client.publish(&topic, traced).await.unwrap_err();
        assert!(err.to_string().contains("trace_header"), "{err}");
    }
}

#[tokio::test]
async fn fifo_uses_message_id_as_dedup_id() {
    let (broker, client) = setup(ClientConfig::default()).await;
    let url = client
        .backend()
        .sqs
        .create_queue("q.fifo", &StringMap::from([("FifoQueue".to_string(), "true".to_string())]), &StringMap::new())
        .await
        .unwrap();
    let destination =
        Destination::Queue { url: url.clone(), fifo: true, content_based_deduplication: false, max_message_size: None };
    let mut first = message("same-id", "a");
    first.group_id = Some("g".into());
    let a = client.publish(&destination, first.clone()).await.unwrap();
    let b = client.publish(&destination, first).await.unwrap();
    assert_eq!(a.transport_message_id, b.transport_message_id);
    assert_eq!(broker.queue_messages(&url).unwrap().len(), 1);
}

#[tokio::test]
async fn batches_split_and_report_per_entry() {
    let (broker, client) = setup(ClientConfig::default()).await;
    let url = client.backend().sqs.create_queue("q", &StringMap::new(), &StringMap::new()).await.unwrap();
    let mut messages: Vec<OutgoingMessage> = (0..23).map(|i| message(&format!("m{i}"), &format!("body {i}"))).collect();
    // An entry that fails validation does not affect the others.
    messages[5].wire.attributes.insert("bad name".into(), AttributeValue::string("x"));
    let results = client.publish_batch(&queue(&url), messages).await.unwrap();
    assert_eq!(results.len(), 23);
    assert!(results[5].is_err());
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 22);
    assert_eq!(results[22].as_ref().unwrap().message_id, "m22");
    assert_eq!(broker.queue_messages(&url).unwrap().len(), 22);
}

#[tokio::test]
async fn batch_against_missing_queue_fails_every_entry() {
    let (_, client) = setup(ClientConfig::default()).await;
    let results = client
        .publish_batch(&queue("memory://us-east-1/000000000000/missing"), vec![message("a", "x"), message("b", "y")])
        .await
        .unwrap();
    assert!(results.iter().all(|r| r.as_ref().unwrap_err().is_not_found()));
}

#[tokio::test]
async fn offloads_large_messages() {
    let offload = OffloadSettings {
        bucket: "payloads".into(),
        key_prefix: "p/".into(),
        threshold: 100,
        always: false,
        max_bytes: None,
        reference: ReferenceMode::Both,
        presign_ttl: 60.0,
        format: PointerFormat::Fanferro,
        encryption: EncryptionSettings::BucketDefault,
        storage_class: None,
        bucket_owner: None,
    };
    let (broker, client) = setup(ClientConfig { offload: Some(offload), ..ClientConfig::default() }).await;
    client.backend().objects.create_bucket("payloads").await.unwrap();
    let url = client.backend().sqs.create_queue("q", &StringMap::new(), &StringMap::new()).await.unwrap();
    let big = "x".repeat(5000);
    let receipt = client.publish(&queue(&url), message("big", &big)).await.unwrap();
    assert!(receipt.offloaded.is_some());
    let stored = broker.queue_messages(&url).unwrap();
    assert!(stored[0].body.starts_with(r#"{"fanferro":"claim-check/v1""#));
    assert!(stored[0].attributes.contains_key("fanferro.claim-check"));
    assert_eq!(client.metrics().payloads_offloaded.get(), 1);
}

/// Whatever publishing refuses before the network, a check refuses with the same error.
#[tokio::test]
async fn a_check_refuses_what_a_publish_refuses_before_the_network() {
    let (_, client) = setup(ClientConfig::default()).await;
    let queue = |fifo: bool| Destination::Queue {
        url: "https://sqs/none".into(),
        fifo,
        content_based_deduplication: false,
        max_message_size: Some(20),
    };
    let topic = Destination::Topic {
        arn: "arn:aws:sns:us-east-1:000000000000:none".into(),
        fifo: false,
        content_based_deduplication: false,
        max_message_size: None,
    };
    let valid = message("m", "hello");
    let grouped = OutgoingMessage { group_id: Some("g".into()), ..valid.clone() };
    let delayed = |seconds| Some(Duration::from_secs(seconds));
    let cases = [
        (queue(false), OutgoingMessage { message_id: String::new(), ..valid.clone() }),
        (queue(false), OutgoingMessage { trace_header: Some("\n".into()), ..valid.clone() }),
        (queue(false), OutgoingMessage { subject: Some("s".into()), ..valid.clone() }),
        (queue(false), OutgoingMessage { delay: delayed(901), ..valid.clone() }),
        (queue(false), OutgoingMessage { deduplication_id: Some("d".into()), ..valid.clone() }),
        (queue(false), OutgoingMessage { group_id: Some("a b".into()), ..valid.clone() }),
        (queue(false), message("m", "")),
        (queue(false), message("m", "longer than twenty bytes")),
        (queue(true), valid.clone()),
        (queue(true), OutgoingMessage { delay: delayed(1), ..grouped.clone() }),
        (queue(true), OutgoingMessage { deduplication_id: Some("a b".into()), ..grouped.clone() }),
        (queue(true), OutgoingMessage { message_id: "a b".into(), ..grouped.clone() }),
        (topic.clone(), OutgoingMessage { delay: delayed(1), ..valid.clone() }),
        (topic.clone(), message("m", &"x".repeat(262_145))),
    ];
    for (destination, message) in cases {
        let checked = client.check(None, &destination, &message).unwrap_err();
        let published = client.publish(&destination, message.clone()).await.unwrap_err();
        assert!(published.aws().is_none(), "{published}");
        assert_eq!(checked.to_string(), published.to_string(), "{message:?}");
    }
    for (destination, message) in [
        (queue(false), OutgoingMessage { delay: delayed(900), ..valid.clone() }),
        (queue(false), message("m", &"x".repeat(20))),
        (queue(true), grouped),
        (topic, OutgoingMessage { subject: Some("s".into()), ..message("m", &"x".repeat(262_144)) }),
    ] {
        client.check(None, &destination, &message).unwrap();
        // It gets as far as the network, where there is no such queue or topic.
        assert!(client.publish(&destination, message).await.unwrap_err().aws().is_some());
    }
    // A destination's own large payload settings count, rather than the client's.
    let settings = serde_json::from_str(r#"{"bucket": "payloads"}"#).unwrap();
    let offloading = client.transport().with_offload(Some(settings)).unwrap();
    let large = message("m", &"x".repeat(2000));
    let wide = Destination::Queue {
        url: "https://sqs/none".into(),
        fifo: false,
        content_based_deduplication: false,
        max_message_size: Some(1024),
    };
    assert!(client.check(None, &wide, &large).is_err());
    client.check(Some(&offloading), &wide, &large).unwrap();
}

#[tokio::test]
async fn too_large_messages_fail_fast() {
    let (_, client) = setup(ClientConfig::default()).await;
    let destination = Destination::Queue {
        url: "u".into(),
        fifo: false,
        content_based_deduplication: false,
        max_message_size: Some(10),
    };
    let err = client.publish(&destination, message("m", "this is longer than ten bytes")).await.unwrap_err();
    assert!(matches!(err, Error::MessageTooLarge { .. }));
}

#[tokio::test]
async fn publishes_to_topics_and_fans_out() {
    let (broker, client) = setup(ClientConfig::default()).await;
    let backend = client.backend().clone();
    let topic = backend.sns.create_topic("t", &StringMap::new(), &StringMap::new()).await.unwrap();
    let url = backend.sqs.create_queue("sub", &StringMap::new(), &StringMap::new()).await.unwrap();
    allow_topics(&backend, &url).await;
    backend
        .sns
        .subscribe(
            &topic,
            "sqs",
            "arn:aws:sqs:us-east-1:000000000000:sub",
            &StringMap::from([("RawMessageDelivery".to_string(), "true".to_string())]),
        )
        .await
        .unwrap();
    let destination =
        Destination::Topic { arn: topic, fifo: false, content_based_deduplication: false, max_message_size: None };
    let mut msg = message("m1", "event");
    msg.subject = Some("subject".into());
    client.publish(&destination, msg).await.unwrap();
    let results = client.publish_batch(&destination, vec![message("m2", "e2"), message("m3", "e3")]).await.unwrap();
    assert!(results.iter().all(Result::is_ok));
    let bodies: Vec<String> = broker.queue_messages(&url).unwrap().into_iter().map(|m| m.body).collect();
    assert_eq!(bodies, vec!["event", "e2", "e3"]);
}

#[tokio::test]
async fn batch_publishes_to_topics_split_by_trace_header_when_configured() {
    // SNS takes one trace header per PublishBatch call: the in-memory broker kept each entry's.
    const A: &str = "Root=1-5759e988-bd862e3fe1be46a994272793;Parent=53995c3f42cd8ad8;Sampled=1";
    const B: &str = "Root=1-5759e988-bd862e3fe1be46a994272794;Parent=53995c3f42cd8ad9;Sampled=1";
    let headers = [Some(A), Some(B), None, Some(A)];
    for (split, fifo) in [(false, false), (true, false), (true, true)] {
        let (_, client) = setup(ClientConfig { split_batches_by_trace_header: split, ..ClientConfig::default() }).await;
        let backend = client.backend().clone();
        let suffix = if fifo { ".fifo" } else { "" };
        let mut topic_attributes = StringMap::new();
        let mut queue_attributes = StringMap::new();
        if fifo {
            topic_attributes.insert("FifoTopic".into(), "true".into());
            queue_attributes.insert("FifoQueue".into(), "true".into());
        }
        let topic =
            backend.sns.create_topic(&format!("t{suffix}"), &topic_attributes, &StringMap::new()).await.unwrap();
        let url =
            backend.sqs.create_queue(&format!("sub{suffix}"), &queue_attributes, &StringMap::new()).await.unwrap();
        allow_topics(&backend, &url).await;
        let raw = StringMap::from([("RawMessageDelivery".to_string(), "true".to_string())]);
        let queue_arn = format!("arn:aws:sqs:us-east-1:000000000000:sub{suffix}");
        backend.sns.subscribe(&topic, "sqs", &queue_arn, &raw).await.unwrap();
        let destination =
            Destination::Topic { arn: topic, fifo, content_based_deduplication: false, max_message_size: None };
        let batch = |headers: &[Option<&str>]| -> Vec<OutgoingMessage> {
            headers
                .iter()
                .enumerate()
                .map(|(i, header)| OutgoingMessage {
                    trace_header: header.map(str::to_string),
                    group_id: fifo.then(|| "g".to_string()),
                    ..message(&format!("m{i}"), &format!("e{i}"))
                })
                .collect()
        };
        let results = client.publish_batch(&destination, batch(&headers)).await.unwrap();
        assert!(results.iter().all(Result::is_ok));
        let request = ReceiveRequest {
            queue_url: url.clone(),
            max_messages: 10,
            wait_time: Duration::ZERO,
            visibility_timeout: Some(Duration::from_secs(30)),
            attempt_id: None,
            repeats: false,
            unanswered: None,
        };
        let received = backend.sqs.receive_messages(request.clone()).await.unwrap();
        let mut seen: Vec<(String, Option<String>)> =
            received.into_iter().map(|m| (m.body, m.system.aws_trace_header)).collect();
        if fifo {
            let bodies: Vec<&str> = seen.iter().map(|(body, _)| body.as_str()).collect();
            assert_eq!(bodies, vec!["e0", "e1", "e2", "e3"], "in order");
        }
        seen.sort();
        let expected: Vec<(String, Option<String>)> = headers
            .iter()
            .enumerate()
            .map(|(i, header)| (format!("e{i}"), if split { header.map(str::to_string) } else { None }))
            .collect();
        assert_eq!(seen, expected, "split: {split}, fifo: {fifo}");
        // Entries that share their trace header keep it either way.
        if !split {
            client.publish_batch(&destination, batch(&[Some(A), Some(A)])).await.unwrap();
            let received = backend.sqs.receive_messages(request).await.unwrap();
            assert!(received.iter().all(|m| m.system.aws_trace_header.as_deref() == Some(A)));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn retried_batch_entries_stay_split_by_trace_header() {
    // Entries retried after a failed call were batched by size only: entries with different trace
    // headers went out together, in a call that sends none.
    const A: &str = "Root=1-5759e988-bd862e3fe1be46a994272793;Parent=53995c3f42cd8ad8;Sampled=1";
    const B: &str = "Root=1-5759e988-bd862e3fe1be46a994272794;Parent=53995c3f42cd8ad9;Sampled=1";
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let topic = backend.sns.create_topic("t", &StringMap::new(), &StringMap::new()).await.unwrap();
    // The entries of the first calls of all three groups fail: they are retried together.
    let throttled = std::sync::Arc::new(ThrottledPublishBatches::new(backend.sns.clone(), BatchFailure::Entries, 3));
    backend.sns = throttled.clone();
    let config = ClientConfig { split_batches_by_trace_header: true, ..ClientConfig::default() };
    let client = Client::with_backend(backend, config).unwrap();
    let destination =
        Destination::Topic { arn: topic, fifo: false, content_based_deduplication: false, max_message_size: None };
    let messages = [Some(A), Some(B), None, Some(A)]
        .iter()
        .enumerate()
        .map(|(i, header)| OutgoingMessage {
            trace_header: header.map(str::to_string),
            ..message(&format!("m{i}"), &format!("e{i}"))
        })
        .collect();
    let results = client.publish_batch(&destination, messages).await.unwrap();
    assert!(results.iter().all(Result::is_ok));
    let mut calls = throttled.calls.lock().clone();
    calls.sort();
    let header = |h: &str| Some(h.to_string());
    assert_eq!(calls, vec![vec![None], vec![header(A), header(A)], vec![header(B)]]);
}

#[test]
fn chunking_respects_count_and_size() {
    let prepared = |size: usize| Prepared {
        body: OutgoingBody { body: "x".repeat(size).into(), attributes: MessageAttributes::new(), offloaded: None },
        group_id: None,
        deduplication_id: None,
        delay: None,
        subject: None,
        trace_header: None,
        message_id: "m".into(),
        trace_left_out: Vec::new(),
    };
    let entries: Vec<(usize, Prepared)> = (0..25).map(|i| (i, prepared(10))).collect();
    let chunks = chunk_by_size(entries, 1_000_000);
    assert_eq!(chunks.iter().map(Vec::len).collect::<Vec<_>>(), vec![10, 10, 5]);
    let entries: Vec<(usize, Prepared)> = (0..4).map(|i| (i, prepared(400))).collect();
    let chunks = chunk_by_size(entries, 1000);
    assert_eq!(chunks.iter().map(Vec::len).collect::<Vec<_>>(), vec![2, 2]);
    // Entries that fill a batch exactly share it.
    let entries: Vec<(usize, Prepared)> = (0..4).map(|i| (i, prepared(500))).collect();
    let chunks = chunk_by_size(entries, 1000);
    assert_eq!(chunks.iter().map(Vec::len).collect::<Vec<_>>(), vec![2, 2]);
}

#[tokio::test(start_paused = true)]
async fn a_queues_maximum_size_does_not_split_batches() {
    // #196, docs/parity M14: a queue's MaximumMessageSize limits each message, and a call 1 MiB. A
    // topic's limits the call as well.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let client = Client::with_backend(broker.backend(), ClientConfig::default()).unwrap();
    let small = StringMap::from([("MaximumMessageSize".to_string(), "1024".to_string())]);
    let url = client.backend().sqs.create_queue("small", &small, &StringMap::new()).await.unwrap();
    let arn = client.backend().sns.create_topic("small", &small, &StringMap::new()).await.unwrap();
    let queue = |max_message_size| Destination::Queue {
        url: url.clone(),
        fifo: false,
        content_based_deduplication: false,
        max_message_size,
    };
    let topic =
        Destination::Topic { arn, fifo: false, content_based_deduplication: false, max_message_size: Some(1024) };
    let mut calls = Vec::new();
    for (destination, size) in [(queue(Some(1024)), 600), (topic.clone(), 600), (queue(None), 300_000)] {
        let mut prepared = Vec::new();
        for index in 0..10 {
            let message = message(&format!("m{index}"), &"x".repeat(size));
            prepared.push((index, client.prepare(&client.inner.transport, &destination, message).await.unwrap()));
        }
        calls.push(client.chunk(&destination, prepared).iter().map(Vec::len).collect::<Vec<_>>());
    }
    assert_eq!(calls, [vec![10], vec![1; 10], vec![3, 3, 3, 1]]);
    // And both take such calls.
    for destination in [queue(Some(1024)), topic] {
        let messages = (0..10).map(|index| message(&format!("m{index}"), &"x".repeat(600))).collect();
        let results = client.publish_batch(&destination, messages).await.unwrap();
        assert!(results.iter().all(Result::is_ok), "{results:?}");
    }
    assert_eq!(broker.queue_messages(&url).unwrap().len(), 10);
}

#[tokio::test(start_paused = true)]
async fn batch_calls_overlap_except_for_fifo_destinations() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let slow = std::sync::Arc::new(SlowBatches::new(backend.sqs.clone(), Duration::from_millis(100)));
    backend.sqs = slow.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();

    // Ten batch calls, at most eight at once: two rounds instead of ten.
    let url = client.backend().sqs.create_queue("q", &StringMap::new(), &StringMap::new()).await.unwrap();
    let messages = (0..95).map(|i| message(&format!("m{i}"), &format!("body {i}"))).collect();
    let started = tokio::time::Instant::now();
    let results = client.publish_batch(&queue(&url), messages).await.unwrap();
    assert!(results.iter().all(Result::is_ok));
    assert_eq!(results[94].as_ref().unwrap().message_id, "m94");
    assert_eq!(slow.sends.take_peak(), MAX_CONCURRENT_BATCH_CALLS);
    assert_eq!(started.elapsed(), Duration::from_millis(200));
    assert_eq!(broker.queue_messages(&url).unwrap().len(), 95);

    // FIFO: one call after another, so that the group keeps its order.
    let fifo = client
        .backend()
        .sqs
        .create_queue("q.fifo", &StringMap::from([("FifoQueue".to_string(), "true".to_string())]), &StringMap::new())
        .await
        .unwrap();
    let destination = Destination::Queue {
        url: fifo.clone(),
        fifo: true,
        content_based_deduplication: false,
        max_message_size: None,
    };
    let messages = (0..25)
        .map(|i| OutgoingMessage { group_id: Some("g".into()), ..message(&format!("f{i}"), &format!("{i}")) })
        .collect();
    let started = tokio::time::Instant::now();
    let results = client.publish_batch(&destination, messages).await.unwrap();
    assert!(results.iter().all(Result::is_ok));
    assert_eq!(slow.sends.take_peak(), 1);
    assert_eq!(started.elapsed(), Duration::from_millis(300));
    let bodies: Vec<String> = broker.queue_messages(&fifo).unwrap().into_iter().map(|m| m.body).collect();
    assert_eq!(bodies, (0..25).map(|i| i.to_string()).collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn a_slow_batch_call_does_not_hold_back_the_others() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let slow = std::sync::Arc::new(SlowBatches::new(backend.sqs.clone(), Duration::from_millis(100)));
    backend.sqs = slow.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("q", &StringMap::new(), &StringMap::new()).await.unwrap();

    // 30 calls: the first takes 1 s, the others 100 ms. While the first runs, the seven other slots
    // send the remaining 29 calls (5 rounds, 500 ms), so the batch takes as long as the slow call.
    slow.sends.delay_next(Duration::from_secs(1));
    let messages = (0..300).map(|i| message(&format!("m{i}"), &format!("body {i}"))).collect();
    let started = tokio::time::Instant::now();
    let results = client.publish_batch(&queue(&url), messages).await.unwrap();
    assert_eq!(started.elapsed(), Duration::from_secs(1));
    assert_eq!(slow.sends.take_peak(), MAX_CONCURRENT_BATCH_CALLS);
    assert!(results.iter().all(Result::is_ok));
    let ids: Vec<&str> = results.iter().map(|r| r.as_ref().unwrap().message_id.as_str()).collect();
    assert_eq!(ids, (0..300).map(|i| format!("m{i}")).collect::<Vec<_>>());
    assert_eq!(broker.queue_messages(&url).unwrap().len(), 300);
}

fn fifo_queue_destination(url: &str) -> Destination {
    Destination::Queue { url: url.into(), fifo: true, content_based_deduplication: false, max_message_size: None }
}

/// `count` messages over `groups` message groups (round robin), with bodies `<group>:<sequence>`.
fn grouped_messages(count: usize, groups: usize) -> Vec<OutgoingMessage> {
    (0..count)
        .map(|i| OutgoingMessage {
            group_id: Some(format!("g{}", i % groups)),
            ..message(&format!("m{i}"), &format!("g{}:{}", i % groups, i / groups))
        })
        .collect()
}

/// Asserts that every group's messages arrived in the order they were sent.
fn assert_group_order(bodies: &[String], count: usize, groups: usize) {
    assert_eq!(bodies.len(), count);
    let mut next = vec![0usize; groups];
    for body in bodies {
        let (group, sequence) = body.split_once(':').unwrap();
        let group: usize = group[1..].parse().unwrap();
        assert_eq!(sequence.parse::<usize>().unwrap(), next[group], "group g{group} out of order: {bodies:?}");
        next[group] += 1;
    }
}

#[test]
fn fifo_lanes_keep_each_group_in_one_lane_in_order() {
    let prepared = |group: &str| Prepared {
        body: OutgoingBody { body: "x".into(), attributes: MessageAttributes::new(), offloaded: None },
        group_id: Some(group.into()),
        deduplication_id: None,
        delay: None,
        subject: None,
        trace_header: None,
        message_id: "m".into(),
        trace_left_out: Vec::new(),
    };
    let entries = |count: usize, groups: usize| -> Vec<(usize, Prepared)> {
        (0..count).map(|i| (i, prepared(&format!("g{}", i % groups)))).collect()
    };
    // No more lanes than the batch calls the entries fill.
    assert_eq!(fifo_lanes(entries(10, 10), 8).len(), 1);
    assert_eq!(fifo_lanes(entries(25, 25), 8).len(), 3);
    assert_eq!(fifo_lanes(entries(500, 100), 8).len(), 8);
    // One group: one lane, whatever the number of entries.
    assert_eq!(fifo_lanes(entries(500, 1), 8).len(), 1);
    let lanes = fifo_lanes(entries(500, 100), 8);
    let mut seen = std::collections::HashMap::new();
    for (lane, entries) in lanes.iter().enumerate() {
        assert!(entries.windows(2).all(|pair| pair[0].0 < pair[1].0), "lane {lane} is out of input order");
        for (_, entry) in entries {
            let group = entry.group_id.clone().unwrap();
            assert_eq!(*seen.entry(group.clone()).or_insert(lane), lane, "{group} is in two lanes");
        }
    }
    assert_eq!(lanes.iter().map(Vec::len).sum::<usize>(), 500);
}

#[tokio::test(start_paused = true)]
async fn fifo_batch_calls_overlap_across_message_groups() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let slow = std::sync::Arc::new(SlowBatches::new(backend.sqs.clone(), Duration::from_millis(100)));
    backend.sqs = slow.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client
        .backend()
        .sqs
        .create_queue("q.fifo", &StringMap::from([("FifoQueue".to_string(), "true".to_string())]), &StringMap::new())
        .await
        .unwrap();
    // 200 messages over 40 groups: 20 calls one after another before, now in up to eight lanes.
    let started = tokio::time::Instant::now();
    let results = client.publish_batch(&fifo_queue_destination(&url), grouped_messages(200, 40)).await.unwrap();
    assert!(results.iter().all(Result::is_ok));
    assert_eq!(results[199].as_ref().unwrap().message_id, "m199");
    assert!(slow.sends.take_peak() > 1, "FIFO batch calls of different groups did not overlap");
    assert!(started.elapsed() < Duration::from_millis(1000), "took {:?}", started.elapsed());
    let bodies: Vec<String> = broker.queue_messages(&url).unwrap().into_iter().map(|m| m.body).collect();
    assert_group_order(&bodies, 200, 40);
}

#[tokio::test(start_paused = true)]
async fn a_retried_fifo_batch_blocks_only_its_own_lane() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    // The entries of the first batch call (the first lane's) fail: they are retried after a backoff.
    backend.sqs = std::sync::Arc::new(ThrottledBatches::new(backend.sqs.clone(), BatchFailure::Entries, 1));
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client
        .backend()
        .sqs
        .create_queue("q.fifo", &StringMap::from([("FifoQueue".to_string(), "true".to_string())]), &StringMap::new())
        .await
        .unwrap();
    let results = client.publish_batch(&fifo_queue_destination(&url), grouped_messages(200, 40)).await.unwrap();
    assert!(results.iter().all(Result::is_ok));
    let bodies: Vec<String> = broker.queue_messages(&url).unwrap().into_iter().map(|m| m.body).collect();
    assert_group_order(&bodies, 200, 40);
    // The other lanes sent everything while the first lane waited to retry its first batch.
    let first_lane = (0..40).map(|g| format!("g{g}")).find(|g| fifo_lane(Some(g), 8) == 0).unwrap();
    let in_first_lane = |body: &String| fifo_lane(body.split_once(':').map(|(group, _)| group), 8) == 0;
    let first = bodies.iter().position(in_first_lane).unwrap();
    assert!(bodies[first..].iter().all(in_first_lane), "the first lane ({first_lane}, ...) held back other lanes");
    assert!(first > 0);
}

#[tokio::test(start_paused = true)]
async fn fifo_batches_keep_their_order_when_a_batch_is_retried() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    // The entries of the first batch call fail with a retryable error: they are retried.
    backend.sqs = std::sync::Arc::new(ThrottledBatches::new(backend.sqs.clone(), BatchFailure::Entries, 1));
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client
        .backend()
        .sqs
        .create_queue("q.fifo", &StringMap::from([("FifoQueue".to_string(), "true".to_string())]), &StringMap::new())
        .await
        .unwrap();
    let destination =
        Destination::Queue { url: url.clone(), fifo: true, content_based_deduplication: false, max_message_size: None };
    let messages: Vec<OutgoingMessage> = (0..25)
        .map(|i| OutgoingMessage { group_id: Some("g".into()), ..message(&format!("m{i}"), &i.to_string()) })
        .collect();
    let results = client.publish_batch(&destination, messages).await.unwrap();
    assert!(results.iter().all(Result::is_ok));
    assert_eq!(client.metrics().publish_retries.get(), 10);
    let bodies: Vec<String> = broker.queue_messages(&url).unwrap().into_iter().map(|m| m.body).collect();
    assert_eq!(bodies, (0..25).map(|i| i.to_string()).collect::<Vec<_>>(), "a later batch overtook a retried one");
}

#[tokio::test(start_paused = true)]
async fn standard_batches_retry_failed_entries() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let throttled = std::sync::Arc::new(ThrottledBatches::new(backend.sqs.clone(), BatchFailure::Entries, 2));
    backend.sqs = throttled.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("q", &StringMap::new(), &StringMap::new()).await.unwrap();
    let messages: Vec<OutgoingMessage> = (0..25).map(|i| message(&format!("m{i}"), &i.to_string())).collect();
    let results = client.publish_batch(&queue(&url), messages).await.unwrap();
    assert!(results.iter().all(Result::is_ok));
    assert_eq!(broker.queue_messages(&url).unwrap().len(), 25);
    // Three calls, then one retrying the 20 failed entries together (two calls of 10).
    assert_eq!(*throttled.calls.lock(), 5);
    assert_eq!(client.metrics().publish_retries.get(), 20);
}

#[tokio::test(start_paused = true)]
async fn failed_entries_are_retried_up_to_publish_retry_attempts() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let throttled = std::sync::Arc::new(ThrottledBatches::new(backend.sqs.clone(), BatchFailure::Entries, usize::MAX));
    backend.sqs = throttled.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let url = client.backend().sqs.create_queue("q", &StringMap::new(), &StringMap::new()).await.unwrap();
    client.events().set_enabled(&[EventKind::PublishRetried]);
    let results = client.publish_batch(&queue(&url), vec![message("m", "x")]).await.unwrap();
    let err = results.into_iter().next().unwrap().unwrap_err();
    assert!(err.is_retryable(), "{err}");
    assert_eq!(err.aws().unwrap().operation, "SendMessageBatch");
    assert_eq!(*throttled.calls.lock(), ClientConfig::default().publish_retry.max_attempts as usize);
    let attempts: Vec<_> = client.events().drain(10).iter().map(|event| event.fields.get("attempt").cloned()).collect();
    assert_eq!(attempts, [1u64, 2, 3].map(|attempt| Some(FieldValue::from(attempt))));
}

#[tokio::test(start_paused = true)]
async fn failed_fifo_entries_are_not_sent_after_later_messages_of_their_group() {
    // SQS stores the entries of a FIFO batch independently: when the third of a group's messages
    // failed and the others were stored, sending it again stored it after the fifth. It fails
    // instead, and so do the group's messages of the batch calls after it; a failed entry with no
    // later message of its group stored is still sent again.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let flaky = std::sync::Arc::new(ThrottledBatches::new(backend.sqs.clone(), BatchFailure::Entry(2), 1));
    backend.sqs = flaky.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let attributes = StringMap::from([("FifoQueue".to_string(), "true".to_string())]);
    let url = client.backend().sqs.create_queue("q.fifo", &attributes, &StringMap::new()).await.unwrap();
    let destination =
        Destination::Queue { url: url.clone(), fifo: true, content_based_deduplication: false, max_message_size: None };
    // One group: calls of ten in input order, the third entry of the first failing.
    let messages: Vec<OutgoingMessage> = (0..15)
        .map(|i| OutgoingMessage { group_id: Some("a".to_string()), ..message(&format!("m{i}"), &i.to_string()) })
        .collect();
    let results = client.publish_batch(&destination, messages).await.unwrap();
    let failed: Vec<usize> = results.iter().enumerate().filter(|(_, r)| r.is_err()).map(|(i, _)| i).collect();
    assert_eq!(failed, [2, 10, 11, 12, 13, 14]);
    assert!(results[2].as_ref().unwrap_err().is_retryable());
    let stored: Vec<usize> =
        broker.queue_messages(&url).unwrap().iter().map(|message| message.body.parse().unwrap()).collect();
    assert_eq!(stored, [0, 1, 3, 4, 5, 6, 7, 8, 9]);
    assert_eq!(client.metrics().publish_retries.get(), 0);

    // The last of its group in the call: sent again, in order.
    let flaky = std::sync::Arc::new(ThrottledBatches::new(broker.backend().sqs.clone(), BatchFailure::Entry(4), 1));
    let mut backend = broker.backend();
    backend.sqs = flaky;
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let messages: Vec<OutgoingMessage> = (20..25)
        .map(|i| OutgoingMessage { group_id: Some("c".to_string()), ..message(&format!("m{i}"), &i.to_string()) })
        .collect();
    let results = client.publish_batch(&destination, messages).await.unwrap();
    assert!(results.iter().all(Result::is_ok));
    let stored: Vec<usize> =
        broker.queue_messages(&url).unwrap().iter().map(|message| message.body.parse().unwrap()).skip(9).collect();
    assert_eq!(stored, [20, 21, 22, 23, 24]);
    assert_eq!(client.metrics().publish_retries.get(), 1);

    // A message that fails before it is sent (here: an invalid attribute) holds back the rest of
    // its group too, not the messages of other groups.
    let mut messages: Vec<OutgoingMessage> = (30..36)
        .map(|i| OutgoingMessage {
            group_id: Some(if i % 2 == 0 { "d" } else { "e" }.to_string()),
            ..message(&format!("m{i}"), &i.to_string())
        })
        .collect();
    messages[2].wire.attributes.insert("bad name".into(), AttributeValue::string("x"));
    let results = client.publish_batch(&destination, messages).await.unwrap();
    let failed: Vec<usize> = results.iter().enumerate().filter(|(_, r)| r.is_err()).map(|(i, _)| i).collect();
    assert_eq!(failed, [2, 4]);
    assert_eq!(results[4].as_ref().unwrap_err().to_string(), results[2].as_ref().unwrap_err().to_string());
    let stored: Vec<usize> =
        broker.queue_messages(&url).unwrap().iter().map(|message| message.body.parse().unwrap()).skip(14).collect();
    assert_eq!(stored, [30, 31, 33, 35]);
}

#[tokio::test(start_paused = true)]
async fn failed_batch_calls_are_not_retried_on_top_of_the_sdk() {
    // A call that failed as a whole (throttling, a timeout, a 5xx) was already retried by the
    // SDK, within its retry quota: retrying it again multiplied the attempts during an outage and,
    // after a timeout that reached SQS, the duplicates on standard queues (#195).
    for fifo in [false, true] {
        let broker = MemoryBroker::new("us-east-1", "000000000000");
        let mut backend = broker.backend();
        let throttled = std::sync::Arc::new(ThrottledBatches::new(backend.sqs.clone(), BatchFailure::Call, 1));
        backend.sqs = throttled.clone();
        let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
        let (name, attributes) = if fifo {
            ("q.fifo", StringMap::from([("FifoQueue".to_string(), "true".to_string())]))
        } else {
            ("q", StringMap::new())
        };
        let url = client.backend().sqs.create_queue(name, &attributes, &StringMap::new()).await.unwrap();
        let destination =
            Destination::Queue { url: url.clone(), fifo, content_based_deduplication: false, max_message_size: None };
        let messages: Vec<OutgoingMessage> = (0..25)
            .map(|i| OutgoingMessage {
                group_id: fifo.then(|| "g".to_string()),
                ..message(&format!("m{i}"), &i.to_string())
            })
            .collect();
        let started = tokio::time::Instant::now();
        let results = client.publish_batch(&destination, messages).await.unwrap();
        assert_eq!(started.elapsed(), Duration::ZERO, "fifo={fifo}: waited for a retry");
        // One call per batch: the first failed and its entries report the call's error. On the
        // FIFO queue the group's later messages are not sent then (they would overtake the failed
        // ones if those were sent again): they report the same error.
        let failures = if fifo { 25 } else { 10 };
        assert_eq!(*throttled.calls.lock(), if fifo { 1 } else { 3 }, "fifo={fifo}");
        assert_eq!(client.metrics().publish_retries.get(), 0, "fifo={fifo}");
        assert_eq!(client.metrics().publish_failures.get(), failures as u64, "fifo={fifo}");
        let failed: Vec<usize> = results.iter().enumerate().filter(|(_, r)| r.is_err()).map(|(i, _)| i).collect();
        assert_eq!(failed, (0..failures).collect::<Vec<_>>(), "fifo={fifo}");
        let err = results[0].as_ref().unwrap_err();
        assert!(err.is_retryable(), "fifo={fifo}: {err}");
        assert_eq!(broker.queue_messages(&url).unwrap().len(), 25 - failures, "fifo={fifo}");
    }
}

#[tokio::test(start_paused = true)]
async fn failed_topic_batch_calls_are_not_retried() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let topic = backend.sns.create_topic("t", &StringMap::new(), &StringMap::new()).await.unwrap();
    let throttled = std::sync::Arc::new(ThrottledPublishBatches::new(backend.sns.clone(), BatchFailure::Call, 1));
    backend.sns = throttled.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let destination =
        Destination::Topic { arn: topic, fifo: false, content_based_deduplication: false, max_message_size: None };
    let messages = (0..3).map(|i| message(&format!("m{i}"), &i.to_string())).collect();
    let results = client.publish_batch(&destination, messages).await.unwrap();
    assert!(results.iter().all(Result::is_err));
    assert!(throttled.calls.lock().is_empty());
    assert_eq!(client.metrics().publish_retries.get(), 0);
}

/// A topic of at most 1024 bytes, which the destination does not know, with a raw subscription, and the
/// queue's URL.
async fn small_topic(client: &Client, fifo: bool) -> (Destination, String) {
    let backend = client.backend();
    let suffix = if fifo { ".fifo" } else { "" };
    let typed = |name: &str| if fifo { vec![(name.to_string(), "true".to_string())] } else { vec![] };
    let mut attributes = StringMap::from_iter(typed("FifoTopic"));
    attributes.insert("MaximumMessageSize".into(), "1024".into());
    let arn = backend.sns.create_topic(&format!("t{suffix}"), &attributes, &StringMap::new()).await.unwrap();
    let attributes = StringMap::from_iter(typed("FifoQueue"));
    let url = backend.sqs.create_queue(&format!("sub{suffix}"), &attributes, &StringMap::new()).await.unwrap();
    allow_topics(backend, &url).await;
    let endpoint = format!("arn:aws:sqs:us-east-1:000000000000:sub{suffix}");
    let raw = StringMap::from([("RawMessageDelivery".to_string(), "true".to_string())]);
    backend.sns.subscribe(&arn, "sqs", &endpoint, &raw).await.unwrap();
    (Destination::Topic { arn, fifo, content_based_deduplication: false, max_message_size: None }, url)
}

fn sent_ids(results: &[Result<Receipt>]) -> Vec<&str> {
    results.iter().filter_map(|result| result.as_ref().ok()).map(|receipt| receipt.message_id.as_str()).collect()
}

#[tokio::test(start_paused = true)]
async fn a_message_that_sns_refuses_does_not_fail_the_others_of_its_batch() {
    // docs/parity M12, M14: SNS refuses the whole call for one invalid entry.
    let (broker, client) = setup(ClientConfig::default()).await;
    let (destination, url) = small_topic(&client, false).await;
    let messages = (0..12).map(|i| message(&format!("m{i}"), &"x".repeat(if i == 4 { 1100 } else { 10 }))).collect();
    let results = client.publish_batch(&destination, messages).await.unwrap();
    assert_eq!(sent_ids(&results), ["m0", "m1", "m2", "m3", "m5", "m6", "m7", "m8", "m9", "m10", "m11"]);
    let error = results[4].as_ref().unwrap_err();
    assert_eq!(error.aws().unwrap().code.as_deref(), Some("BatchRequestTooLong"), "{error}");
    assert_eq!(broker.queue_messages(&url).unwrap().len(), 11);
    assert_eq!(client.metrics().publish_failures.get(), 1);

    // Messages that are too large only together all go out.
    let messages = (0..3).map(|i| message(&format!("n{i}"), &"x".repeat(600))).collect();
    let results = client.publish_batch(&destination, messages).await.unwrap();
    assert_eq!(sent_ids(&results), ["n0", "n1", "n2"]);
}

#[tokio::test(start_paused = true)]
async fn a_message_that_sns_refuses_holds_back_the_rest_of_its_fifo_group_only() {
    let (broker, client) = setup(ClientConfig::default()).await;
    let (destination, url) = small_topic(&client, true).await;
    let messages = ["a", "b", "a", "b", "a", "b"].iter().enumerate().map(|(i, group)| OutgoingMessage {
        group_id: Some((*group).to_string()),
        ..message(&format!("{group}{i}"), &if i == 2 { "x".repeat(1100) } else { format!("{group}{i}") })
    });
    let results = client.publish_batch(&destination, messages.collect()).await.unwrap();
    assert_eq!(sent_ids(&results), ["a0", "b1", "b3", "b5"]);
    assert_eq!(results[4].as_ref().unwrap_err().to_string(), results[2].as_ref().unwrap_err().to_string());
    let bodies: Vec<String> = broker.queue_messages(&url).unwrap().into_iter().map(|m| m.body).collect();
    assert_eq!(bodies, ["a0", "b1", "b3", "b5"]);
}

#[tokio::test(start_paused = true)]
async fn messages_held_back_in_a_refused_batch_get_the_error_of_their_group() {
    let (broker, client) = setup(ClientConfig::default()).await;
    let (destination, _) = small_topic(&client, true).await;
    // The call for the batch and that for a0 go through (SNS refuses both), then SNS throttles.
    let fault = crate::backend::memory::faults::Fault {
        after: 2,
        ..crate::backend::memory::faults::Fault::new("sns:Publish", "Throttling")
    };
    broker.fail(fault).unwrap();
    let messages = ["a", "b", "a", "b"].iter().enumerate().map(|(i, group)| OutgoingMessage {
        group_id: Some((*group).to_string()),
        ..message(&format!("{group}{i}"), &"x".repeat(if i == 0 { 1100 } else { 10 }))
    });
    let results = client.publish_batch(&destination, messages.collect()).await.unwrap();
    let codes: Vec<_> =
        results.iter().map(|result| result.as_ref().unwrap_err().aws().unwrap().code.clone().unwrap()).collect();
    assert_eq!(codes, ["BatchRequestTooLong", "Throttling", "BatchRequestTooLong", "Throttling"]);
    assert_eq!(client.metrics().publish_retries.get(), 2, "those sent again, not those held back");
}

#[tokio::test(start_paused = true)]
async fn a_batch_to_a_topic_arn_sns_does_not_take_is_not_sent_one_by_one() {
    let (_, client) = setup(ClientConfig::default()).await;
    let arn = "arn:aws:sns:eu-west-1:000000000000:t".to_string();
    let destination =
        Destination::Topic { arn, fifo: false, content_based_deduplication: false, max_message_size: None };
    let messages = (0..3).map(|i| message(&format!("m{i}"), "x")).collect();
    let results = client.publish_batch(&destination, messages).await.unwrap();
    assert!(results.iter().all(|result| result.as_ref().unwrap_err().to_string().contains("TopicArn")));
    assert_eq!(client.metrics().publish_retries.get(), 0);
}

#[tokio::test(start_paused = true)]
async fn an_outage_ends_the_sending_of_a_refused_batch_one_by_one() {
    let (broker, client) = setup(ClientConfig::default()).await;
    let (destination, _) = small_topic(&client, false).await;
    // The call for the batch and the first message go through, then SNS throttles.
    let fault = crate::backend::memory::faults::Fault {
        after: 2,
        ..crate::backend::memory::faults::Fault::new("sns:Publish", "Throttling")
    };
    let fault = broker.fail(fault).unwrap();
    let messages = (0..5).map(|i| message(&format!("m{i}"), &"x".repeat(600))).collect();
    let results = client.publish_batch(&destination, messages).await.unwrap();
    assert_eq!(sent_ids(&results), ["m0"]);
    assert!(results[1..].iter().all(|result| result.as_ref().unwrap_err().is_retryable()));
    assert_eq!(broker.fault_state(fault).unwrap().failures, 1, "one throttled call, not one for each message left");
}

#[tokio::test(start_paused = true)]
async fn batches_upload_a_bounded_number_of_payloads_at_once() {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let uploads = std::sync::Arc::new(SlowUploads::new(backend.objects.clone(), Duration::from_millis(50)));
    backend.objects = uploads.clone();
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
    let client =
        Client::with_backend(backend, ClientConfig { offload: Some(offload), ..ClientConfig::default() }).unwrap();
    client.backend().objects.create_bucket("payloads").await.unwrap();
    let url = client.backend().sqs.create_queue("q", &StringMap::new(), &StringMap::new()).await.unwrap();
    let big = "x".repeat(500);
    let messages: Vec<OutgoingMessage> = (0..100).map(|i| message(&format!("m{i}"), &big)).collect();
    let results = client.publish_batch(&queue(&url), messages).await.unwrap();
    assert!(results.iter().all(Result::is_ok));
    assert_eq!(client.metrics().payloads_offloaded.get(), 100);
    assert_eq!(uploads.puts.take_peak(), MAX_CONCURRENT_UPLOADS);
    assert_eq!(broker.queue_messages(&url).unwrap().len(), 100);

    // A slow upload (1 s) does not keep the other slots from uploading: the 99 others take
    // 7 rounds of 50 ms on the 15 other slots, so the batch takes as long as the slow upload.
    uploads.puts.delay_next(Duration::from_secs(1));
    let messages: Vec<OutgoingMessage> = (0..100).map(|i| message(&format!("n{i}"), &big)).collect();
    let started = tokio::time::Instant::now();
    let results = client.publish_batch(&queue(&url), messages).await.unwrap();
    assert_eq!(started.elapsed(), Duration::from_secs(1));
    assert_eq!(uploads.puts.take_peak(), MAX_CONCURRENT_UPLOADS);
    let ids: Vec<&str> = results.iter().map(|r| r.as_ref().unwrap().message_id.as_str()).collect();
    assert_eq!(ids, (0..100).map(|i| format!("n{i}")).collect::<Vec<_>>());
}

#[tokio::test]
async fn fifo_ids_are_validated_before_sending() {
    // docs/parity M8: SQS and SNS refuse group and deduplication ids that are not 1-128 ASCII
    // letters, digits and punctuation; fanferro sent them and failed at the service.
    let (_, client) = setup(ClientConfig::default()).await;
    let fifo_queue =
        Destination::Queue { url: "u".into(), fifo: true, content_based_deduplication: false, max_message_size: None };
    let fifo_topic =
        Destination::Topic { arn: "a".into(), fifo: true, content_based_deduplication: false, max_message_size: None };
    let content_based =
        Destination::Topic { arn: "a".into(), fifo: true, content_based_deduplication: true, max_message_size: None };
    for destination in [&fifo_queue, &fifo_topic] {
        for (group, deduplication, id, expected) in [
            (
                "a b",
                None,
                "m",
                "group_id must be 1-128 ASCII letters, digits and punctuation characters (no spaces), got \"a b\"",
            ),
            (&*"g".repeat(129), None, "m", "group_id must be"),
            ("gr\u{fc}n", None, "m", "group_id must be"),
            (
                "g",
                Some("d d"),
                "m",
                "deduplication_id must be 1-128 ASCII letters, digits and punctuation characters (no spaces), got \"d d\"",
            ),
            ("g", Some(""), "m", "deduplication_id must be"),
            (
                "g",
                None,
                "order 1",
                "the message id is the FIFO deduplication id unless deduplication_id is set: it must be 1-128 ASCII letters",
            ),
        ] {
            let mut outgoing = message(id, "x");
            outgoing.group_id = Some(group.into());
            outgoing.deduplication_id = deduplication.map(str::to_string);
            let err = client.publish(destination, outgoing).await.unwrap_err();
            assert!(matches!(err, Error::Validation(_)), "{err}");
            assert!(err.to_string().contains(expected), "{err}");
        }
    }
    // Content-based deduplication does not use the message id; a group id on a standard queue is
    // checked too (fair queueing).
    let mut outgoing = message("order 1", "x");
    outgoing.group_id = Some("g".into());
    let err = client.publish(&content_based, outgoing).await.unwrap_err();
    assert!(!err.to_string().contains("message id"), "{err}");
    let mut grouped = message("m", "x");
    grouped.group_id = Some("tenant a".into());
    let err = client.publish(&queue("u"), grouped).await.unwrap_err();
    assert!(err.to_string().contains("group_id must be"), "{err}");
}

#[tokio::test]
async fn fifo_ids_of_letters_digits_and_punctuation_are_sent() {
    let (broker, client) = setup(ClientConfig::default()).await;
    let fifo = StringMap::from([("FifoQueue".to_string(), "true".to_string())]);
    let url = client.backend().sqs.create_queue("q.fifo", &fifo, &StringMap::new()).await.unwrap();
    let destination =
        Destination::Queue { url: url.clone(), fifo: true, content_based_deduplication: false, max_message_size: None };
    let punctuation = "!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~";
    let mut outgoing = message(&"m".repeat(128), "x");
    outgoing.group_id = Some(format!("Group-1{punctuation}"));
    client.publish(&destination, outgoing).await.unwrap();
    let stored = broker.queue_messages(&url).unwrap();
    assert_eq!(stored[0].group_id.as_deref(), Some(format!("Group-1{punctuation}").as_str()));
    // An explicit deduplication id is checked instead of the message id, which may then be any.
    let mut deduplicated = message("order 1", "y");
    deduplicated.group_id = Some("g".into());
    deduplicated.deduplication_id = Some(format!("Dedup-1{punctuation}"));
    client.publish(&destination, deduplicated.clone()).await.unwrap();
    deduplicated.message_id = "order 2".into();
    client.publish(&destination, deduplicated).await.unwrap();
    assert_eq!(broker.queue_messages(&url).unwrap().len(), 2, "the second is a duplicate of the first");
}

#[tokio::test]
async fn delays_of_up_to_15_minutes_are_sent_to_standard_queues() {
    let (broker, client) = setup(ClientConfig::default()).await;
    let url = client.backend().sqs.create_queue("q", &StringMap::new(), &StringMap::new()).await.unwrap();
    for seconds in [0, 1, 900] {
        let mut delayed = message(&format!("m{seconds}"), "x");
        delayed.delay = Some(Duration::from_secs(seconds));
        client.publish(&queue(&url), delayed).await.unwrap();
    }
    assert_eq!(broker.queue_messages(&url).unwrap().len(), 3);
    let mut delayed = message("late", "x");
    delayed.delay = Some(MAX_DELAY + Duration::from_millis(1));
    let err = client.publish(&queue(&url), delayed).await.unwrap_err();
    assert!(err.to_string().contains("delay must be at most 15 minutes"), "{err}");
}

#[test]
fn destinations_are_addressed_by_queue_url_or_topic_arn() {
    assert_eq!(queue("https://sqs.example/q").address(), "https://sqs.example/q");
    let topic = Destination::Topic {
        arn: "arn:aws:sns:us-east-1:000000000000:t".into(),
        fifo: false,
        content_based_deduplication: false,
        max_message_size: None,
    };
    assert_eq!(topic.address(), "arn:aws:sns:us-east-1:000000000000:t");
}

/// A client with `config` that verifies digests, on a queue (FIFO if `fifo`) whose first `wrong`
/// sends answer with a wrong `digest`.
async fn wrong_digests(
    digest: Digest,
    wrong: usize,
    fifo: bool,
    config: ClientConfig,
) -> (MemoryBroker, Client, std::sync::Arc<WrongDigests>, Destination) {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let sqs = std::sync::Arc::new(WrongDigests::new(backend.sqs.clone(), digest, wrong));
    backend.sqs = sqs.clone();
    let config = ClientConfig { verify_md5: true, ..config };
    let client = Client::with_backend(backend, config).unwrap();
    let (name, attributes) = if fifo {
        ("q.fifo", StringMap::from([("FifoQueue".to_string(), "true".to_string())]))
    } else {
        ("q", StringMap::new())
    };
    let url = client.backend().sqs.create_queue(name, &attributes, &StringMap::new()).await.unwrap();
    let destination = Destination::Queue { url, fifo, content_based_deduplication: false, max_message_size: None };
    (broker, client, sqs, destination)
}

fn with_attribute(id: &str) -> OutgoingMessage {
    let mut outgoing = message(id, "x");
    outgoing.wire.attributes.insert("tenant".into(), AttributeValue::string("acme"));
    outgoing
}

#[tokio::test(start_paused = true)]
async fn sends_whose_digests_do_not_match_are_sent_again() {
    // Right digests: sent once.
    let (_, client, sqs, destination) = wrong_digests(Digest::Body, 0, false, ClientConfig::default()).await;
    client.publish(&destination, with_attribute("m")).await.unwrap();
    assert_eq!(sqs.sends.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(client.metrics().publish_retries.get(), 0);
    // A wrong digest of the body, or of the attributes: sent again.
    for digest in [Digest::Body, Digest::Attributes] {
        let (_, client, sqs, destination) = wrong_digests(digest, 1, false, ClientConfig::default()).await;
        client.publish(&destination, with_attribute("m")).await.unwrap();
        assert_eq!(sqs.sends.load(std::sync::atomic::Ordering::SeqCst), 2, "{digest:?}");
        assert_eq!(client.metrics().publish_retries.get(), 1, "{digest:?}");
    }
    // A message without attributes has no attribute digest to compare.
    let (_, client, sqs, destination) = wrong_digests(Digest::Attributes, 1, false, ClientConfig::default()).await;
    client.publish(&destination, message("m", "x")).await.unwrap();
    assert_eq!(sqs.sends.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn sends_whose_digests_never_match_fail_after_the_publish_attempts() {
    let config = ClientConfig {
        publish_retry: crate::retry::RetrySettings { max_attempts: 3, ..Default::default() },
        ..ClientConfig::default()
    };
    let (_, client, sqs, destination) = wrong_digests(Digest::Body, usize::MAX, false, config).await;
    client.events().set_enabled(&[EventKind::PublishRetried]);
    let publishing = client.publish(&destination, message("m", "x"));
    let error =
        tokio::time::timeout(Duration::from_secs(600), publishing).await.expect("retried without end").unwrap_err();
    assert!(matches!(error, Error::Checksum(_)), "{error}");
    assert_eq!(sqs.sends.load(std::sync::atomic::Ordering::SeqCst), 3);
    assert_eq!(client.metrics().publish_retries.get(), 2);
    assert_eq!(client.metrics().publish_failures.get(), 1);
    let attempts: Vec<_> = client.events().drain(10).iter().map(|event| event.fields.get("attempt").cloned()).collect();
    assert_eq!(attempts, [Some(FieldValue::from(1u64)), Some(FieldValue::from(2u64))]);
}

#[tokio::test(start_paused = true)]
async fn digests_of_fifo_sends_are_not_compared() {
    // A FIFO queue answers a deduplicated send with the digests of the message it stored first.
    let (_, client, sqs, destination) = wrong_digests(Digest::Body, usize::MAX, true, ClientConfig::default()).await;
    let mut outgoing = message("m", "x");
    outgoing.group_id = Some("g".into());
    client.publish(&destination, outgoing.clone()).await.unwrap();
    let results = client.publish_batch(&destination, vec![outgoing]).await.unwrap();
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    assert_eq!(sqs.sends.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[test]
fn failed_entries_not_blamed_on_the_sender_are_retryable() {
    let entry = |code: &str, sender_fault| {
        let failed =
            crate::backend::BatchEntryError { code: code.into(), message: Some("failed".into()), sender_fault };
        let error = entry_error("sqs", "SendMessageBatch", &failed);
        let aws = error.aws().unwrap();
        assert_eq!(aws.code.as_deref(), Some(code));
        aws.kind
    };
    let invalid = crate::backend::aws::classify(Some("InvalidParameterValue"), None, None);
    assert!(!invalid.is_retryable());
    // The sender's fault: as its code says.
    assert_eq!(entry("InvalidParameterValue", true), invalid);
    // Not the sender's fault: retryable, whatever the code; a retryable kind is kept.
    assert_eq!(entry("InvalidParameterValue", false), crate::error::AwsErrorKind::Transient);
    assert_eq!(entry("ThrottlingException", false), crate::error::AwsErrorKind::Throttling);
}

#[tokio::test]
async fn content_based_deduplication_is_left_to_the_queue() {
    // The message id is not sent as the deduplication id: copies of a body with other ids are
    // duplicates, and an id that SQS would refuse as a deduplication id is fine.
    let (broker, client) = setup(ClientConfig::default()).await;
    let attributes = StringMap::from([
        ("FifoQueue".to_string(), "true".to_string()),
        ("ContentBasedDeduplication".to_string(), "true".to_string()),
    ]);
    let url = client.backend().sqs.create_queue("q.fifo", &attributes, &StringMap::new()).await.unwrap();
    let destination =
        Destination::Queue { url: url.clone(), fifo: true, content_based_deduplication: true, max_message_size: None };
    for id in ["order 1", "order 2"] {
        let mut outgoing = message(id, "same body");
        outgoing.group_id = Some("g".into());
        client.publish(&destination, outgoing).await.unwrap();
    }
    assert_eq!(broker.queue_messages(&url).unwrap().len(), 1);
}
