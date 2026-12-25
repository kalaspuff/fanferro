use std::sync::Arc;
use std::time::Duration;

use super::hold::HELD_PER_SECOND;
use super::*;
use crate::backend::memory::MemoryBroker;
use crate::backend::memory::faults::Fault;
use crate::backend::testing::{
    DeleteFailure, FailingDeletes, FailingVisibility, LostVisibilityAnswers, OddReceive, OddReceives, OddSends,
    SlowReceives, StuckVisibility,
};
use crate::backend::{SqsApi, StringMap};
use crate::client::ClientConfig;
use crate::types::{AttributeValue, MessageAttributes};

fn client() -> (MemoryBroker, Client) {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let client = Client::with_backend(broker.backend(), ClientConfig::default()).unwrap();
    (broker, client)
}

async fn queue(client: &Client, name: &str) -> (String, String) {
    source_queue(client, name, None).await
}

/// A queue whose `RedrivePolicy` names `dead_letter_arn`, if given.
async fn source_queue(client: &Client, name: &str, dead_letter_arn: Option<&str>) -> (String, String) {
    let sqs = &client.backend().sqs;
    let mut attributes = if name.ends_with(".fifo") {
        StringMap::from([("FifoQueue".to_string(), "true".to_string())])
    } else {
        StringMap::new()
    };
    if let Some(arn) = dead_letter_arn {
        let policy = serde_json::json!({"deadLetterTargetArn": arn, "maxReceiveCount": 5});
        attributes.insert("RedrivePolicy".into(), policy.to_string());
    }
    let url = sqs.create_queue(name, &attributes, &StringMap::new()).await.unwrap();
    let arn = sqs.get_queue_attributes(&url).await.unwrap()["QueueArn"].clone();
    (url, arn)
}

/// A message as fanferro's consumer dead-letters it from `source` (after `requeues` requeues).
fn dead_lettered(body: &str, source: Option<&str>, requeues: Option<u32>) -> SendRequest {
    let mut attributes = MessageAttributes::new();
    attributes.insert("tenant".into(), AttributeValue::string("acme"));
    if let Some(attempt) = requeues {
        attributes.insert(reserved::ATTEMPT.into(), AttributeValue::number(attempt.to_string()));
    }
    let mut info = serde_json::json!({"reason": "boom", "error_type": "ValueError"});
    if let Some(source) = source {
        info["source"] = source.into();
    }
    attributes.insert(reserved::DEAD_LETTER.into(), AttributeValue::string(info.to_string()));
    SendRequest { body: body.into(), attributes, ..SendRequest::default() }
}

async fn receive_all(client: &Client, url: &str) -> Vec<ReceivedMessage> {
    let options = PeekOptions { limit: 100, wait_time: Duration::ZERO, ..PeekOptions::default() };
    client.peek(url, &options).await.unwrap()
}

fn options() -> RedriveOptions {
    RedriveOptions { wait_time: Duration::ZERO, ..RedriveOptions::default() }
}

#[tokio::test(start_paused = true)]
async fn peek_returns_distinct_messages_and_leaves_them_visible() {
    let (broker, client) = client();
    let (url, _) = queue(&client, "dlq").await;
    for i in 0..25 {
        client.backend().sqs.send_message(&url, dead_lettered(&format!("m{i}"), None, None)).await.unwrap();
    }
    let peek = PeekOptions { limit: 15, wait_time: Duration::ZERO, ..PeekOptions::default() };
    let messages = client.peek(&url, &peek).await.unwrap();
    assert_eq!(messages.len(), 15);
    let ids: HashSet<_> = messages.iter().map(|message| message.message_id.clone()).collect();
    assert_eq!(ids.len(), 15);
    // Everything is visible again right away.
    assert_eq!(receive_all(&client, &url).await.len(), 25);
    assert_eq!(broker.queue_messages(&url).unwrap().len(), 25);

    let empty = queue(&client, "empty").await.0;
    assert!(client.peek(&empty, &peek).await.unwrap().is_empty());
    let invalid = PeekOptions { visibility_timeout: Duration::ZERO, ..peek };
    assert!(matches!(client.peek(&url, &invalid).await, Err(Error::Validation(_))));
}

#[tokio::test(start_paused = true)]
async fn redrive_moves_messages_to_their_recorded_source_without_fanferro_metadata() {
    let (broker, client) = client();
    let (dlq, dlq_arn) = queue(&client, "dlq").await;
    let (orders, orders_arn) = source_queue(&client, "orders", Some(&dlq_arn)).await;
    let (billing, _) = source_queue(&client, "billing", Some(&dlq_arn)).await;
    let sqs = &client.backend().sqs;
    sqs.send_message(&dlq, dead_lettered("a", Some(&orders_arn), Some(4))).await.unwrap();
    sqs.send_message(&dlq, dead_lettered("b", Some(&orders_arn), None)).await.unwrap();
    // fanferro records the queue URL when it does not know the ARN.
    sqs.send_message(&dlq, dead_lettered("c", Some(&billing), None)).await.unwrap();

    let report = client.redrive(&dlq, &options()).await.unwrap();
    assert_eq!(report.moved, 3, "{report:?}");
    assert!(report.not_moved.is_empty() && report.not_deleted.is_empty());
    assert_eq!(report.destinations, BTreeMap::from([(orders.clone(), 2), (billing.clone(), 1)]));
    assert!(broker.queue_messages(&dlq).unwrap().is_empty());

    let mut moved = receive_all(&client, &orders).await;
    moved.sort_by(|a, b| a.body.cmp(&b.body));
    assert_eq!(moved.iter().map(|message| message.body.as_str()).collect::<Vec<_>>(), ["a", "b"]);
    for message in &moved {
        assert_eq!(message.attributes.keys().collect::<Vec<_>>(), ["tenant"]);
    }
    assert_eq!(receive_all(&client, &billing).await.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn redrive_moves_long_numbers_in_a_form_sqs_takes() {
    // docs/parity M11, M12: SQS returns 1E+40 with its 40 zeros, which it refuses from a sender.
    let (_, client) = client();
    let (dlq, _) = queue(&client, "dlq").await;
    let (orders, _) = queue(&client, "orders").await;
    let mut message = dead_lettered("a", None, None);
    message.attributes.insert("n".into(), AttributeValue::number("1E+40"));
    client.backend().sqs.send_message(&dlq, message).await.unwrap();
    let report = client.redrive(&dlq, &RedriveOptions { to: Some(orders.clone()), ..options() }).await.unwrap();
    assert_eq!(report.moved, 1, "{report:?}");
    let moved = receive_all(&client, &orders).await;
    assert_eq!(moved[0].attributes["n"], AttributeValue::number(format!("1{}", "0".repeat(40))));
}

#[tokio::test(start_paused = true)]
async fn redrive_can_keep_the_attempt_count() {
    let (_, client) = client();
    let (dlq, dlq_arn) = queue(&client, "dlq").await;
    let (orders, orders_arn) = source_queue(&client, "orders", Some(&dlq_arn)).await;
    client.backend().sqs.send_message(&dlq, dead_lettered("a", Some(&orders_arn), Some(4))).await.unwrap();
    let report = client.redrive(&dlq, &RedriveOptions { reset_attempts: false, ..options() }).await.unwrap();
    assert_eq!(report.moved, 1);
    let moved = receive_all(&client, &orders).await;
    assert_eq!(moved[0].attributes[reserved::ATTEMPT].as_text(), Some("4"));
    assert!(!moved[0].attributes.contains_key(reserved::DEAD_LETTER));
}

#[tokio::test(start_paused = true)]
async fn redrive_follows_the_source_sqs_recorded() {
    let (_, client) = client();
    let (dlq, dlq_arn) = queue(&client, "dlq").await;
    let sqs = &client.backend().sqs;
    let policy = format!(r#"{{"deadLetterTargetArn":"{dlq_arn}","maxReceiveCount":"1"}}"#);
    let attributes = StringMap::from([("RedrivePolicy".to_string(), policy)]);
    let source = sqs.create_queue("source", &attributes, &StringMap::new()).await.unwrap();
    sqs.send_message(&source, SendRequest { body: "poison".into(), ..SendRequest::default() }).await.unwrap();
    let receive = |url: &str| ReceiveRequest {
        queue_url: url.into(),
        max_messages: 1,
        wait_time: Duration::ZERO,
        visibility_timeout: Some(Duration::from_secs(1)),
        attempt_id: None,
        repeats: false,
        unanswered: None,
    };
    assert_eq!(sqs.receive_messages(receive(&source)).await.unwrap().len(), 1);
    tokio::time::advance(Duration::from_secs(2)).await;
    // The second receive moves it to the dead-letter queue.
    assert!(sqs.receive_messages(receive(&source)).await.unwrap().is_empty());
    assert_eq!(receive_all(&client, &dlq).await.len(), 1);

    let report = client.redrive(&dlq, &options()).await.unwrap();
    assert_eq!(report.destinations, BTreeMap::from([(source.clone(), 1)]));
    assert_eq!(receive_all(&client, &source).await[0].body, "poison");
}

#[tokio::test(start_paused = true)]
async fn messages_without_a_known_source_stay_until_redriven_to_a_queue() {
    let (broker, client) = client();
    let (dlq, _) = queue(&client, "dlq").await;
    let (target, _) = queue(&client, "target").await;
    let sqs = &client.backend().sqs;
    sqs.send_message(&dlq, dead_lettered("unknown", None, None)).await.unwrap();
    let missing = "arn:aws:sqs:us-east-1:000000000000:deleted";
    sqs.send_message(&dlq, dead_lettered("deleted", Some(missing), None)).await.unwrap();
    sqs.send_message(&dlq, dead_lettered("not-sqs", Some("arn:aws:sns:us-east-1:000000000000:t"), None)).await.unwrap();

    let report = client.redrive(&dlq, &options()).await.unwrap();
    assert_eq!(report.moved, 0);
    assert_eq!(report.not_moved.len(), 3);
    assert!(report.not_moved.iter().any(|left| left.error.is_not_found()));
    // They are visible again for the next run.
    assert_eq!(receive_all(&client, &dlq).await.len(), 3);

    let report = client.redrive(&dlq, &RedriveOptions { to: Some(target.clone()), ..options() }).await.unwrap();
    assert_eq!(report.moved, 3);
    assert!(broker.queue_messages(&dlq).unwrap().is_empty());
    assert_eq!(receive_all(&client, &target).await.len(), 3);

    let itself = RedriveOptions { to: Some(dlq.clone()), ..options() };
    assert!(matches!(client.redrive(&dlq, &itself).await, Err(Error::Validation(_))));
}

#[tokio::test(start_paused = true)]
async fn redrive_stops_at_the_limit_and_keeps_to_the_rate() {
    let (broker, client) = client();
    let (dlq, dlq_arn) = queue(&client, "dlq").await;
    let (orders, orders_arn) = source_queue(&client, "orders", Some(&dlq_arn)).await;
    for i in 0..30 {
        client
            .backend()
            .sqs
            .send_message(&dlq, dead_lettered(&format!("m{i}"), Some(&orders_arn), None))
            .await
            .unwrap();
    }
    let report = client.redrive(&dlq, &RedriveOptions { limit: Some(12), ..options() }).await.unwrap();
    assert_eq!(report.moved, 12);
    assert_eq!(broker.queue_messages(&dlq).unwrap().len(), 18);

    let started = Instant::now();
    let rated = RedriveOptions { max_per_second: Some(4.0), ..options() };
    let report = client.redrive(&dlq, &rated).await.unwrap();
    assert_eq!(report.moved, 18);
    // 18 messages at 4 per second: the last batch of 4 starts after 16 / 4 = 4 seconds.
    assert!(started.elapsed() >= Duration::from_secs(4), "{:?}", started.elapsed());
    assert!(started.elapsed() < Duration::from_secs(5), "{:?}", started.elapsed());
    assert_eq!(receive_all(&client, &orders).await.len(), 30);

    assert!(matches!(
        client.redrive(&dlq, &RedriveOptions { max_per_second: Some(0.0), ..options() }).await,
        Err(Error::Validation(_))
    ));
    assert!(matches!(
        client.redrive(&dlq, &RedriveOptions { limit: Some(0), ..options() }).await,
        Err(Error::Validation(_))
    ));
}

#[tokio::test(start_paused = true)]
async fn redrive_to_a_fifo_queue_keeps_message_groups_in_order() {
    let (_, client) = client();
    let (dlq, dlq_arn) = queue(&client, "dlq.fifo").await;
    let (orders, orders_arn) = source_queue(&client, "orders.fifo", Some(&dlq_arn)).await;
    let sqs = &client.backend().sqs;
    for (i, group) in ["a", "b", "a", "a", "b"].iter().enumerate() {
        let mut request = dead_lettered(&format!("{group}{i}"), Some(&orders_arn), Some(2));
        request.group_id = Some((*group).into());
        request.deduplication_id = Some(format!("d{i}"));
        sqs.send_message(&dlq, request).await.unwrap();
    }
    let report = client.redrive(&dlq, &options()).await.unwrap();
    assert_eq!(report.moved, 5, "{report:?}");
    let moved = receive_all(&client, &orders).await;
    let order = |group: &str| {
        moved
            .iter()
            .filter(|message| message.system.message_group_id.as_deref() == Some(group))
            .map(|message| message.body.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(order("a"), ["a0", "a2", "a3"]);
    assert_eq!(order("b"), ["b1", "b4"]);
}

#[tokio::test(start_paused = true)]
async fn recorded_sources_must_dead_letter_to_the_queue() {
    // The sender of a message sets its attributes, fanferro.dead-letter too: a recorded source
    // that does not dead-letter to this queue could be any queue the operator may send to.
    let (broker, client) = client();
    let (dlq, dlq_arn) = queue(&client, "dlq").await;
    let (other_dlq, other_dlq_arn) = queue(&client, "other-dlq").await;
    let (orders, orders_arn) = source_queue(&client, "orders", Some(&dlq_arn)).await;
    let (payments, payments_arn) = queue(&client, "payments").await;
    let (billing, billing_arn) = source_queue(&client, "billing", Some(&other_dlq_arn)).await;
    let sqs = &client.backend().sqs;
    for (body, source) in [("a", &orders_arn), ("b", &payments_arn), ("c", &billing_arn), ("d", &payments)] {
        sqs.send_message(&dlq, dead_lettered(body, Some(source), None)).await.unwrap();
    }
    let report = client.redrive(&dlq, &options()).await.unwrap();
    assert_eq!(report.destinations, BTreeMap::from([(orders.clone(), 1)]), "{report:?}");
    let mut errors: Vec<String> = report.not_moved.iter().map(|not_moved| not_moved.error.to_string()).collect();
    errors.sort();
    assert_eq!(errors.len(), 3);
    assert!(errors[0].contains(&format!("RedrivePolicy names {other_dlq_arn:?}")), "{errors:?}");
    assert!(errors[1..].iter().all(|error| error.contains("RedrivePolicy names none")), "{errors:?}");
    assert!(errors.iter().all(|error| error.contains("is not trusted")), "{errors:?}");
    assert_eq!(broker.queue_messages(&dlq).unwrap().len(), 3);
    assert!(receive_all(&client, &payments).await.is_empty());
    assert!(receive_all(&client, &billing).await.is_empty());
    assert!(receive_all(&client, &other_dlq).await.is_empty());

    // What SQS recorded is trusted, before what the attribute says.
    sqs.send_message(&orders, dead_lettered("e", Some(&payments_arn), None)).await.unwrap();
    for _ in 0..6 {
        let receive = ReceiveRequest {
            queue_url: orders.clone(),
            max_messages: 10,
            wait_time: Duration::ZERO,
            visibility_timeout: Some(Duration::ZERO),
            attempt_id: None,
            repeats: false,
            unanswered: None,
        };
        sqs.receive_messages(receive).await.unwrap();
    }
    assert!(receive_all(&client, &orders).await.iter().all(|message| message.body != "e"));
    let moved = receive_all(&client, &dlq).await;
    let crafted = moved.iter().find(|message| message.body == "e").unwrap();
    assert_eq!(crafted.system.dead_letter_queue_source_arn.as_deref(), Some(orders_arn.as_str()));
    // "a", which the first redrive moved to orders, went back with it.
    let report = client.redrive(&dlq, &options()).await.unwrap();
    assert_eq!(report.destinations, BTreeMap::from([(orders.clone(), 2)]), "{report:?}");
    assert_eq!(receive_all(&client, &orders).await.iter().filter(|message| message.body == "e").count(), 1);
    assert!(receive_all(&client, &payments).await.is_empty());
}

/// A dead-letter queue with `count` messages, by turns of `orders` and `billing`; returns its URL.
async fn two_sources(client: &Client, count: usize) -> String {
    let (dlq, dlq_arn) = queue(client, "dlq").await;
    let (_, orders) = source_queue(client, "orders", Some(&dlq_arn)).await;
    let (_, billing) = source_queue(client, "billing", Some(&dlq_arn)).await;
    for i in 0..count {
        let source = if i % 2 == 0 { &orders } else { &billing };
        client.backend().sqs.send_message(&dlq, dead_lettered(&format!("m{i}"), Some(source), None)).await.unwrap();
    }
    dlq
}

#[tokio::test(start_paused = true)]
async fn a_lookup_that_fails_for_a_moment_costs_its_source_nothing() {
    // One failed answer to each call, and nothing was moved.
    let (broker, client) = client();
    let dlq = two_sources(&client, 60).await;
    for action in ["sqs:GetQueueUrl", "sqs:GetQueueAttributes"] {
        broker.fail(Fault { times: Some(1), ..Fault::new(action, "ServiceUnavailable") }).unwrap();
    }
    let report = client.redrive(&dlq, &options()).await.unwrap();
    assert_eq!((report.moved, report.not_moved.len()), (60, 0), "{:?}", report.not_moved.first());
}

#[tokio::test(start_paused = true)]
async fn an_outage_of_a_source_costs_a_few_lookups_and_ends_with_it() {
    // Five at once and one 30 seconds later, or five every 30 seconds. A refusal is final.
    let cases = [
        (6, "ServiceUnavailable", 6..=6, 160..=199),
        (1000, "ServiceUnavailable", 15..=20, 100..=100),
        (1000, "AccessDenied", 1..=1, 100..=100),
    ];
    for (failures, code, failed, moved) in cases {
        let (broker, client) = client();
        let dlq = two_sources(&client, 200).await;
        let fault =
            Fault { times: Some(failures), resource: Some("orders".into()), ..Fault::new("sqs:GetQueueUrl", code) };
        let fault = broker.fail(fault).unwrap();
        // A hundred messages of the other source take 100 seconds.
        let limited = RedriveOptions { max_per_second: Some(1.0), ..options() };
        let report = client.redrive(&dlq, &limited).await.unwrap();
        let failures = broker.fault_state(fault).unwrap().failures;
        assert!(failed.contains(&failures) && moved.contains(&report.moved), "{code} {failures} {}", report.moved);
        assert_eq!(report.moved + report.not_moved.len(), 200);
        assert!(report.not_moved.iter().all(|not_moved| not_moved.error.to_string().contains(code)));
    }
}

/// A dead-letter queue with one message for each of `messages`, the number of its source; returns the client, the
/// queue's URL and the fault of each source's lookup, which fails `failures` times.
async fn failing_sources(
    failures: &[Option<u32>],
    messages: impl IntoIterator<Item = usize>,
    lookup_time: Duration,
) -> (MemoryBroker, Client, String, Vec<Option<u64>>) {
    use crate::backend::testing::{ChaosRates, ChaosSqs};
    let (broker, direct) = client();
    let (dlq, dlq_arn) = queue(&direct, "dlq").await;
    let (mut sources, mut faults) = (Vec::new(), Vec::new());
    for (n, &times) in failures.iter().enumerate() {
        let name = format!("source-{n}");
        sources.push(source_queue(&direct, &name, Some(&dlq_arn)).await.1);
        let fault = Fault { times, resource: Some(name), ..Fault::new("sqs:GetQueueUrl", "ServiceUnavailable") };
        faults.push((times != Some(0)).then(|| broker.fail(fault).unwrap()));
    }
    for source in messages {
        let message = dead_lettered(&source.to_string(), Some(&sources[source]), None);
        direct.backend().sqs.send_message(&dlq, message).await.unwrap();
    }
    let mut backend = broker.backend();
    backend.sqs = Arc::new(ChaosSqs::new(backend.sqs.clone(), ChaosRates { lookup_time, ..ChaosRates::NONE }, 1));
    (broker, Client::with_backend(backend, ClientConfig::default()).unwrap(), dlq, faults)
}

#[tokio::test(start_paused = true)]
async fn many_sources_that_cannot_be_looked_up_do_not_hold_up_the_others() {
    // The first one was due again before the last had failed, and so every message was looked up: for the five tries
    // of each, or as each answer took long.
    for (lookup_time, seconds, most) in [(0, 20, 18), (10, 1000, 80)] {
        let mut failures = [None; 15];
        failures[14] = Some(0);
        let messages = (0..20).flat_map(|_| 0..15);
        let (broker, client, dlq, faults) =
            failing_sources(&failures, messages, Duration::from_secs(lookup_time)).await;
        let started = Instant::now();
        let report = client.redrive(&dlq, &options()).await.unwrap();
        assert_eq!((report.moved, report.not_moved.len()), (20, 14 * 20));
        let lookups: u32 = faults.iter().flatten().map(|&fault| broker.fault_state(fault).unwrap().failures).sum();
        let took = started.elapsed();
        assert!(lookups <= most && took < Duration::from_secs(seconds), "{lookup_time}: {lookups} in {took:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_source_that_goes_on_failing_does_not_keep_the_others_from_being_asked_again() {
    // They take turns: one that always fails, one that fails once, and a healthy one, for 100 seconds.
    let messages = (0..100).flat_map(|_| 0..3);
    let (_broker, client, dlq, _) = failing_sources(&[None, Some(1), Some(0)], messages, Duration::ZERO).await;
    let limited = RedriveOptions { max_per_second: Some(1.0), ..options() };
    let report = client.redrive(&dlq, &limited).await.unwrap();
    assert!(report.moved > 150, "{}", report.moved);
}

#[tokio::test(start_paused = true)]
async fn an_outage_that_nobody_saw_end_leaves_later_sources_their_tries() {
    // The only message of the first source came during the outage.
    let messages = [0].into_iter().chain([1; 40]).chain([2; 10]);
    let (_broker, client, dlq, _) = failing_sources(&[None, Some(0), Some(1)], messages, Duration::ZERO).await;
    let limited = RedriveOptions { max_per_second: Some(1.0), ..options() };
    let report = client.redrive(&dlq, &limited).await.unwrap();
    assert_eq!((report.moved, report.not_moved.len()), (50, 1));
}

#[test]
fn the_source_sqs_recorded_comes_first() {
    let mut message = ReceivedMessage {
        message_id: "m".into(),
        receipt_handle: "h".into(),
        body: String::new(),
        md5_of_body: None,
        attributes: MessageAttributes::new(),
        md5_of_message_attributes: None,
        system: Default::default(),
    };
    assert_eq!(dead_letter_source(&message), None);
    message.system.dead_letter_queue_source_arn = Some("arn:aws:sqs:eu-west-1:1:sqs".into());
    assert_eq!(dead_letter_source(&message).as_deref(), Some("arn:aws:sqs:eu-west-1:1:sqs"));
    message.attributes = dead_lettered("", Some("arn:aws:sqs:eu-west-1:1:fanferro"), None).attributes;
    assert_eq!(
        dead_letter_origin(&message),
        Some(DeadLetterOrigin { queue: "arn:aws:sqs:eu-west-1:1:sqs".into(), by_sqs: true })
    );
    message.system.dead_letter_queue_source_arn = None;
    assert_eq!(
        dead_letter_origin(&message),
        Some(DeadLetterOrigin { queue: "arn:aws:sqs:eu-west-1:1:fanferro".into(), by_sqs: false })
    );
    message.attributes.insert(reserved::DEAD_LETTER.into(), AttributeValue::string("not json"));
    assert_eq!(dead_letter_source(&message), None);
}

#[tokio::test(start_paused = true)]
async fn a_redrive_that_a_failed_receive_stops_reports_what_it_did() {
    // The error was all a caller got: what was moved, and which messages were left in both
    // queues, was lost (#352).
    use crate::backend::testing::{ChaosRates, ChaosSqs};
    let rates = ChaosRates { receive_error: 0.5, ..ChaosRates::NONE };
    for seed in 1..50 {
        let broker = MemoryBroker::new("us-east-1", "000000000000");
        let mut backend = broker.backend();
        backend.sqs = Arc::new(ChaosSqs::new(backend.sqs.clone(), rates, seed));
        let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
        let direct = broker.backend().sqs;
        let dlq = direct.create_queue("dlq", &StringMap::new(), &StringMap::new()).await.unwrap();
        let target = direct.create_queue("target", &StringMap::new(), &StringMap::new()).await.unwrap();
        for i in 0..30 {
            direct.send_message(&dlq, dead_lettered(&format!("m{i}"), None, None)).await.unwrap();
        }
        let report = client.redrive(&dlq, &RedriveOptions { to: Some(target.clone()), ..options() }).await.unwrap();
        let Some(error) = &report.error else { continue };
        if report.moved == 0 {
            continue;
        }
        assert!(error.is_retryable(), "{error}");
        assert_eq!(broker.queue_messages(&target).unwrap().len(), report.moved);
        assert_eq!(report.destinations[&target], report.moved);
        assert_eq!(broker.queue_messages(&dlq).unwrap().len(), 30 - report.moved);
        return;
    }
    panic!("no seed stopped a redrive after it moved messages");
}

// -- filters --------------------------------------------------------------------------------------

fn typed(body: &str, message_type: &str) -> SendRequest {
    let mut attributes = MessageAttributes::new();
    attributes.insert(reserved::MESSAGE_TYPE.into(), AttributeValue::string(message_type));
    attributes.insert("tenant".into(), AttributeValue::string("acme"));
    SendRequest { body: body.into(), attributes, ..SendRequest::default() }
}

fn grouped(body: &str, message_type: &str, group: &str) -> SendRequest {
    SendRequest { group_id: Some(group.into()), deduplication_id: Some(body.into()), ..typed(body, message_type) }
}

fn only(message_type: &str) -> Option<MessageFilter> {
    Some(MessageFilter::of_types([message_type]))
}

fn delete(message_type: &str) -> DeleteOptions {
    DeleteOptions { wait_time: Duration::ZERO, ..DeleteOptions::new(MessageFilter::of_types([message_type])) }
}

/// A dead-letter queue `dlq` (or `dlq.fifo`) holding `requests`, and a `target`.
async fn filled(client: &Client, suffix: &str, requests: impl IntoIterator<Item = SendRequest>) -> (String, String) {
    let (dlq, _) = queue(client, &format!("dlq{suffix}")).await;
    let (target, _) = queue(client, &format!("target{suffix}")).await;
    for request in requests {
        client.backend().sqs.send_message(&dlq, request).await.unwrap();
    }
    (dlq, target)
}

fn bodies(broker: &MemoryBroker, url: &str) -> Vec<String> {
    broker.queue_messages(url).unwrap().into_iter().map(|message| message.body).collect()
}

fn in_flight(broker: &MemoryBroker, url: &str) -> usize {
    broker.queue_messages(url).unwrap().iter().filter(|message| message.in_flight).count()
}

/// 60 messages, every third of type `x`.
fn mixed() -> Vec<SendRequest> {
    (0..60).map(|i| typed(&format!("m{i}"), if i % 3 == 0 { "x" } else { "y" })).collect()
}

#[tokio::test(start_paused = true)]
async fn a_filtered_redrive_moves_one_type_and_leaves_the_others_as_they_were() {
    let (broker, client) = client();
    let (dlq, target) = filled(&client, "", mixed()).await;
    let before = broker.queue_messages(&dlq).unwrap();
    let options = RedriveOptions { to: Some(target.clone()), filter: only("x"), ..options() };
    let report = client.redrive(&dlq, &options).await.unwrap();
    assert_eq!((report.moved, report.skipped, report.unreached), (20, 40, Some(0)), "{report:?}");
    assert!(report.error.is_none() && report.not_moved.is_empty());
    assert!(
        broker
            .queue_messages(&target)
            .unwrap()
            .iter()
            .all(|m| m.attributes[reserved::MESSAGE_TYPE].as_text() == Some("x"))
    );
    // The others: the same messages, visible at once, looked at once.
    let after = broker.queue_messages(&dlq).unwrap();
    let expected: Vec<_> = before
        .into_iter()
        .filter(|m| m.attributes[reserved::MESSAGE_TYPE].as_text() == Some("y"))
        .map(|m| crate::backend::memory::MessageSnapshot { receive_count: 1, ..m })
        .collect();
    assert_eq!(after, expected);

    let report = client.redrive(&dlq, &options).await.unwrap();
    assert_eq!((report.moved, report.skipped), (0, 40), "nothing left to move");
}

#[tokio::test(start_paused = true)]
async fn held_messages_stay_hidden_however_long_the_run_takes() {
    let (broker, client) = client();
    let (dlq, target) = filled(&client, "", mixed()).await;
    let started = Instant::now();
    let options = RedriveOptions {
        to: Some(target.clone()),
        filter: only("x"),
        max_per_second: Some(0.5),
        visibility_timeout: Duration::from_secs(2),
        ..options()
    };
    let report = client.redrive(&dlq, &options).await.unwrap();
    assert!(started.elapsed() > Duration::from_secs(30));
    assert_eq!((report.moved, report.skipped), (20, 40), "{report:?}");
    let left = broker.queue_messages(&dlq).unwrap();
    assert!(left.iter().all(|m| m.receive_count == 1 && !m.in_flight), "each was received once: {left:?}");
}

#[tokio::test(start_paused = true)]
async fn the_limit_counts_matches_and_the_rate_what_is_moved() {
    let (broker, client) = client();
    // The matches come last: finding them takes a while, which must not be made up for in a burst.
    let requests = (0..40).map(|i| typed(&format!("m{i}"), if i < 20 { "y" } else { "x" }));
    let (dlq, target) = filled(&client, "", requests).await;
    let mut backend = broker.backend();
    backend.sqs = Arc::new(SlowReceives::new(broker.backend().sqs, Duration::from_secs(10)));
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let options = RedriveOptions {
        to: Some(target.clone()),
        filter: only("x"),
        limit: Some(5),
        max_per_second: Some(1.0),
        ..options()
    };
    let started = Instant::now();
    let report = client.redrive(&dlq, &options).await.unwrap();
    assert_eq!((report.moved, report.skipped), (5, 20), "{report:?}");
    assert!(started.elapsed() >= Duration::from_secs(34), "three receives, then one a second: {:?}", started.elapsed());
    assert_eq!(bodies(&broker, &target), ["m20", "m21", "m22", "m23", "m24"]);
    assert_eq!((bodies(&broker, &dlq).len(), in_flight(&broker, &dlq)), (35, 0));
}

#[tokio::test(start_paused = true)]
async fn deleting_takes_only_what_matches() {
    let (broker, client) = client();
    let mut requests = mixed();
    requests.push(SendRequest { body: "no type".into(), ..SendRequest::default() });
    let (dlq, _) = filled(&client, "", requests).await;

    let preview = client.delete_messages(&dlq, &DeleteOptions { dry_run: true, ..delete("x") }).await.unwrap();
    assert_eq!((preview.deleted, preview.skipped), (0, 41), "{preview:?}");
    assert_eq!(preview.matched, BTreeMap::from([("x".to_string(), 20)]));
    assert_eq!((bodies(&broker, &dlq).len(), in_flight(&broker, &dlq)), (61, 0));

    let limited = client.delete_messages(&dlq, &DeleteOptions { limit: Some(3), ..delete("x") }).await.unwrap();
    assert_eq!(limited.deleted, 3);
    assert_eq!((bodies(&broker, &dlq).len(), in_flight(&broker, &dlq)), (58, 0));

    let report = client.delete_messages(&dlq, &delete("x")).await.unwrap();
    assert_eq!((report.deleted, report.skipped, report.not_deleted.len()), (17, 41, 0), "{report:?}");
    let left = broker.queue_messages(&dlq).unwrap();
    assert_eq!(left.len(), 41);
    assert!(left.iter().all(|m| m.attributes.get(reserved::MESSAGE_TYPE).is_none_or(|t| t.as_text() == Some("y"))));
}

#[tokio::test(start_paused = true)]
async fn deleting_never_runs_without_a_filter() {
    let (broker, client) = client();
    let (dlq, target) = filled(&client, "", mixed()).await;
    for filter in [MessageFilter::default(), MessageFilter::of_types([""; 1]), MessageFilter::of_types([""; 0])] {
        let options = DeleteOptions { filter: filter.clone(), ..delete("x") };
        assert!(matches!(client.delete_messages(&dlq, &options).await, Err(Error::Validation(_))), "{filter:?}");
        let options = RedriveOptions { to: Some(target.clone()), filter: Some(filter), ..self::options() };
        assert!(matches!(client.redrive(&dlq, &options).await, Err(Error::Validation(_))));
    }
    let zero = DeleteOptions { limit: Some(0), ..delete("x") };
    assert!(matches!(client.delete_messages(&dlq, &zero).await, Err(Error::Validation(_))));
    assert_eq!(bodies(&broker, &dlq).len(), 60);
    assert!(broker.queue_messages(&dlq).unwrap().iter().all(|m| m.receive_count == 0));
}

#[tokio::test(start_paused = true)]
async fn messages_that_cannot_be_deleted_are_reported_and_stay() {
    use crate::backend::testing::{DeleteFailure, FailingDeletes};
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    backend.sqs =
        Arc::new(FailingDeletes::new(backend.sqs.clone(), [DeleteFailure::InvalidReceipt, DeleteFailure::Denied]));
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let (dlq, _) = filled(&client, "", (0..25).map(|i| typed(&format!("m{i}"), "x"))).await;
    let report = client.delete_messages(&dlq, &delete("x")).await.unwrap();
    // The first failure is about those messages, the second would be that of every message.
    assert_eq!((report.deleted, report.not_deleted.len(), report.matched["x"]), (0, 20, 20), "{report:?}");
    assert!(report.error.as_ref().is_some_and(|error| !error.is_retryable()), "{report:?}");
    assert_eq!((bodies(&broker, &dlq).len(), in_flight(&broker, &dlq)), (25, 0), "visible again");
    let report = client.delete_messages(&dlq, &delete("x")).await.unwrap();
    assert_eq!((report.deleted, report.error.is_none()), (25, true), "{report:?}");
}

#[tokio::test(start_paused = true)]
async fn deleting_leaves_an_offloaded_payload_in_s3() {
    let (broker, client) = client();
    client.backend().objects.create_bucket("payloads").await.unwrap();
    client.backend().objects.put_object("payloads", "k", "data".into(), &Default::default(), None).await.unwrap();
    let mut request = typed(r#"{"fanferro":"claim-check/v1","bucket":"payloads","key":"k"}"#, "x");
    request.attributes.insert(reserved::CLAIM_CHECK.into(), AttributeValue::string("v1"));
    let (dlq, _) = filled(&client, "", [request]).await;
    assert_eq!(client.delete_messages(&dlq, &delete("x")).await.unwrap().deleted, 1);
    assert!(bodies(&broker, &dlq).is_empty());
    assert_eq!(client.backend().objects.get_object("payloads", "k", 10, None, true).await.unwrap(), "data");
}

#[tokio::test(start_paused = true)]
async fn filters_are_refused_on_a_queue_with_a_redrive_policy() {
    let (broker, client) = client();
    let (_, parking_arn) = queue(&client, "parking").await;
    let (dlq, _) = source_queue(&client, "dlq", Some(&parking_arn)).await;
    client.backend().sqs.send_message(&dlq, typed("m", "x")).await.unwrap();
    let error = client.delete_messages(&dlq, &delete("x")).await.unwrap_err();
    assert!(error.to_string().contains("redrive policy of its own"), "{error}");
    let error = client.redrive(&dlq, &RedriveOptions { filter: only("x"), ..options() }).await.unwrap_err();
    assert!(error.to_string().contains("maxReceiveCount"), "{error}");
    assert_eq!(broker.queue_messages(&dlq).unwrap()[0].receive_count, 0);
}

#[tokio::test(start_paused = true)]
async fn a_message_behind_one_that_stays_is_not_moved_to_a_fifo_queue() {
    let (broker, client) = client();
    // Group a: x, then y (stays), then x. Group b: only x. Group c: 12 y, then x.
    let mut requests = vec![grouped("a0", "x", "a"), grouped("a1", "y", "a"), grouped("a2", "x", "a")];
    requests.extend((0..15).map(|i| grouped(&format!("b{i:02}"), "x", "b")));
    requests.extend((0..12).map(|i| grouped(&format!("c{i:02}"), "y", "c")));
    requests.push(grouped("c12", "x", "c"));
    let (dlq, target) = filled(&client, ".fifo", requests).await;
    let options = RedriveOptions { to: Some(target.clone()), filter: only("x"), ..options() };
    let report = client.redrive(&dlq, &options).await.unwrap();
    assert_eq!(report.moved, 16, "{report:?}");
    let mut moved = bodies(&broker, &target);
    moved.sort();
    assert_eq!(moved[0], "a0");
    assert!(moved[1..].iter().eq((0..15).map(|i| format!("b{i:02}")).collect::<Vec<_>>().iter()));
    // a2 was seen behind a1; c12 could not be seen, nor could the last y's of its group.
    assert_eq!(report.not_moved.len(), 1);
    assert!(report.not_moved[0].error.to_string().contains("order"), "{report:?}");
    assert!(report.unreached.unwrap() > 0, "{report:?}");
    assert_eq!(report.skipped + report.unreached.unwrap(), 14, "{report:?}");
    assert_eq!(in_flight(&broker, &dlq), 0);

    // A standard queue has no order to keep.
    let (standard, _) = queue(&client, "standard").await;
    let report = client.redrive(&dlq, &RedriveOptions { to: Some(standard.clone()), ..options }).await.unwrap();
    assert_eq!((report.moved, bodies(&broker, &standard)), (1, vec!["a2".to_string()]), "{report:?}");
}

/// A dead-letter queue like the one of the probe `redrive.filtered`: a group with a message further back
/// than one receive reaches, of which a run for type x moves the first and skips the others.
async fn filled_past_a_receive(client: &Client) -> (String, String) {
    let requests = (0..13).map(|i| grouped(&format!("m{i:02}"), if i == 0 { "x" } else { "y" }, "g"));
    filled(client, ".fifo", requests).await
}

#[tokio::test(start_paused = true)]
async fn counts_that_lag_do_not_pass_for_messages_out_of_reach() {
    // docs/parity M17: SQS counted all 12 messages of a queue as visible when a run ended that had
    // moved 2 and still held 8.
    for lag in [0, 2, 8] {
        let (broker, client) = client();
        broker.lag_message_counts(Duration::from_secs(lag));
        let (dlq, target) = filled_past_a_receive(&client).await;
        tokio::time::sleep(Duration::from_secs(60)).await;
        let options = RedriveOptions { to: Some(target), filter: only("x"), ..options() };
        let report = client.redrive(&dlq, &options).await.unwrap();
        assert_eq!((report.moved, report.skipped, report.unreached), (1, 9, Some(3)), "{lag} s: {report:?}");
        assert_eq!(in_flight(&broker, &dlq), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn counts_that_lag_for_long_do_not_count_what_the_run_holds() {
    let (broker, client) = client();
    broker.lag_message_counts(Duration::from_secs(60));
    let (dlq, target) = filled_past_a_receive(&client).await;
    tokio::time::sleep(Duration::from_secs(120)).await;
    let options = RedriveOptions { to: Some(target), filter: only("x"), ..options() };
    let started = Instant::now();
    let report = client.redrive(&dlq, &options).await.unwrap();
    // The one it moved may be among those SQS still counts, the nine it holds are not.
    assert_eq!((report.moved, report.skipped, report.unreached), (1, 9, Some(4)), "{report:?}");
    assert!(started.elapsed() < Duration::from_secs(20), "{:?}", started.elapsed());
}

#[tokio::test(start_paused = true)]
async fn counts_that_lag_do_not_pass_for_a_queue_seen_whole() {
    // The counts are from before the last messages arrived: those the run holds are all they show.
    let (broker, client) = client();
    let requests = |range: std::ops::Range<i32>| range.map(|i| grouped(&format!("m{i:02}"), "y", "g"));
    let (dlq, _) = filled(&client, ".fifo", requests(0..10)).await;
    broker.lag_message_counts(Duration::from_secs(60));
    for request in requests(10..13) {
        client.backend().sqs.send_message(&dlq, request).await.unwrap();
    }
    let report = client.delete_messages(&dlq, &delete("x")).await.unwrap();
    assert_eq!((report.skipped, report.unreached), (10, None), "{report:?}");
}

#[tokio::test(start_paused = true)]
async fn messages_moved_earlier_do_not_pass_for_those_the_run_holds() {
    // The counts still show the first ten messages in flight, which were moved, and the three the run
    // holds as visible: as many in flight as it holds, and more.
    let (broker, client) = client();
    let requests = (0..13).map(|i| grouped(&format!("m{i:02}"), if i < 10 { "x" } else { "y" }, &format!("g{i}")));
    let (dlq, target) = filled(&client, ".fifo", requests).await;
    tokio::time::sleep(Duration::from_secs(60)).await;
    broker.lag_message_counts(Duration::from_secs(2));
    let options = RedriveOptions {
        to: Some(target),
        filter: only("x"),
        max_per_second: Some(10.0),
        wait_time: Duration::from_secs(1),
        ..options()
    };
    let report = client.redrive(&dlq, &options).await.unwrap();
    assert_eq!((report.moved, report.skipped, report.unreached), (10, 3, Some(0)), "{report:?}");
}

#[tokio::test(start_paused = true)]
async fn counts_of_messages_moved_one_by_one_do_not_pass_for_those_the_run_holds() {
    // As the ten moves show up one after another, the count in flight falls past the number held.
    for (rate, lag, held) in [(1.0, 2, 5), (1.0, 8, 5), (1.0, 8, 3), (1.0, 9, 1), (0.5, 8, 3), (0.5, 9, 1), (0.3, 8, 2)]
    {
        let (broker, client) = client();
        let requests =
            (0..10 + held).map(|i| grouped(&format!("m{i:02}"), if i < 10 { "x" } else { "y" }, &format!("g{i}")));
        let (dlq, target) = filled(&client, ".fifo", requests).await;
        tokio::time::sleep(Duration::from_secs(60)).await;
        broker.lag_message_counts(Duration::from_secs(lag));
        let options = RedriveOptions { to: Some(target), filter: only("x"), max_per_second: Some(rate), ..options() };
        let report = client.redrive(&dlq, &options).await.unwrap();
        assert_eq!((report.moved, report.skipped, report.unreached), (10, held, Some(0)), "{rate} {lag} s: {report:?}");
    }
}

async fn hold_one(client: &Client, queue_url: &str) {
    let request = ReceiveRequest {
        queue_url: queue_url.to_owned(),
        max_messages: 1,
        wait_time: Duration::ZERO,
        visibility_timeout: Some(Duration::from_secs(300)),
        attempt_id: None,
        repeats: false,
        unanswered: None,
    };
    assert_eq!(client.backend().sqs.receive_messages(request).await.unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn messages_behind_one_that_a_consumer_has_are_unreached() {
    // The run received nothing, and said that the queue was empty.
    for lag in [0, 5] {
        let (broker, client) = client();
        let requests = ["a0", "a1", "a2"].map(|body| grouped(body, "x", "a"));
        let (dlq, target) = filled(&client, ".fifo", requests).await;
        broker.lag_message_counts(Duration::from_secs(lag));
        tokio::time::sleep(Duration::from_secs(60)).await;
        hold_one(&client, &dlq).await;
        let options = RedriveOptions { to: Some(target), ..options() };
        let report = client.redrive(&dlq, &options).await.unwrap();
        assert_eq!((report.moved, report.unreached), (0, Some(2)), "{lag} s: {report:?}");
        let report = client.delete_messages(&dlq, &delete("x")).await.unwrap();
        assert_eq!((report.deleted, report.unreached), (0, Some(2)), "{lag} s: {report:?}");
        tokio::time::sleep(Duration::from_secs(300)).await;
        let report = client.redrive(&dlq, &options).await.unwrap();
        assert_eq!((report.moved, report.unreached), (3, Some(0)), "{lag} s: {report:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_slow_run_sees_that_the_counts_hold_still() {
    // It paused for longer than counts lag, and a message that arrives at its end changes them once more.
    let (_broker, client) = client();
    let requests = [("a0", "a"), ("a1", "a"), ("a2", "a"), ("b0", "b"), ("b1", "b")];
    let (dlq, target) = filled(&client, ".fifo", requests.map(|(body, group)| grouped(body, "x", group))).await;
    hold_one(&client, &dlq).await;
    let options = RedriveOptions { to: Some(target), max_per_second: Some(0.01), ..options() };
    let started = Instant::now();
    let run = tokio::spawn(client.redrive(&dlq, &options));
    tokio::time::sleep(Duration::from_secs(175)).await;
    assert!(!run.is_finished(), "it waits for the counts");
    client.backend().sqs.send_message(&dlq, grouped("a3", "x", "a")).await.unwrap();
    let report = run.await.unwrap().unwrap();
    assert_eq!((report.moved, report.unreached), (2, Some(3)), "{report:?}");
    assert!(started.elapsed() < Duration::from_secs(290), "{:?}", started.elapsed());
}

#[tokio::test(start_paused = true)]
async fn a_run_that_got_nothing_does_not_take_old_counts_for_an_empty_queue() {
    // They are from before a consumer received the front of the group: three visible, none in flight.
    for close in [false, true] {
        let (broker, client) = client();
        let requests = ["a0", "a1", "a2"].map(|body| grouped(body, "x", "a"));
        let (dlq, target) = filled(&client, ".fifo", requests).await;
        broker.lag_message_counts(Duration::from_secs(50));
        tokio::time::sleep(Duration::from_secs(60)).await;
        hold_one(&client, &dlq).await;
        let run = tokio::spawn(client.redrive(&dlq, &RedriveOptions { to: Some(target), ..options() }));
        if close {
            tokio::time::sleep(Duration::from_secs(3)).await;
            client.stop_background().await;
        }
        let report = run.await.unwrap().unwrap();
        assert_eq!((report.moved, report.unreached), (0, None), "closed: {close}, {report:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn counts_from_the_middle_of_a_complete_run_are_no_messages_out_of_reach() {
    let (broker, client) = client();
    broker.lag_message_counts(Duration::from_secs(30));
    let requests: Vec<_> = (0..200).map(|n| grouped(&format!("m{n}"), "x", &format!("g{}", n % 20))).collect();
    let (dlq, target) = filled(&client, ".fifo", requests).await;
    tokio::time::sleep(Duration::from_secs(60)).await;
    let options = RedriveOptions { to: Some(target), max_per_second: Some(5.0), ..options() };
    let report = client.redrive(&dlq, &options).await.unwrap();
    assert_eq!((report.moved, report.unreached), (200, Some(0)), "{report:?}");
}

#[tokio::test(start_paused = true)]
async fn closing_the_client_ends_the_wait_for_the_counts() {
    let (broker, client) = client();
    broker.lag_message_counts(Duration::from_secs(60));
    let (dlq, target) = filled_past_a_receive(&client).await;
    tokio::time::sleep(Duration::from_secs(120)).await;
    let options = RedriveOptions { to: Some(target), filter: only("x"), ..options() };
    let run = tokio::spawn(client.redrive(&dlq, &options));
    tokio::time::sleep(Duration::from_secs(3)).await;
    let started = Instant::now();
    client.stop_background().await;
    assert!(started.elapsed() < Duration::from_millis(500), "{:?}", started.elapsed());
    let report = run.await.unwrap().unwrap();
    assert_eq!((report.moved, report.unreached), (1, Some(4)), "{report:?}");
}

#[tokio::test(start_paused = true)]
async fn a_message_without_a_source_keeps_its_fifo_group_in_order() {
    let (broker, client) = client();
    let (dlq, dlq_arn) = queue(&client, "dlq.fifo").await;
    let (orders, orders_arn) = source_queue(&client, "orders.fifo", Some(&dlq_arn)).await;
    for (body, source) in [("0", None), ("1", Some(orders_arn.as_str()))] {
        let mut request = dead_lettered(body, source, None);
        request.group_id = Some("g".into());
        request.deduplication_id = Some(body.into());
        client.backend().sqs.send_message(&dlq, request).await.unwrap();
    }
    let report = client.redrive(&dlq, &options()).await.unwrap();
    assert_eq!((report.moved, report.not_moved.len()), (0, 2), "{report:?}");
    assert!(bodies(&broker, &orders).is_empty());
}

#[tokio::test(start_paused = true)]
async fn deleting_takes_messages_behind_one_that_stays() {
    let (broker, client) = client();
    let requests = [("a0", "x"), ("a1", "y"), ("a2", "x"), ("a3", "y")].map(|(body, kind)| grouped(body, kind, "a"));
    let (dlq, _) = filled(&client, ".fifo", requests).await;
    let report = client.delete_messages(&dlq, &delete("x")).await.unwrap();
    assert_eq!((report.deleted, report.skipped, report.unreached), (2, 2, Some(0)), "{report:?}");
    assert_eq!(bodies(&broker, &dlq), ["a1", "a3"]);
    assert_eq!(in_flight(&broker, &dlq), 0);
}

#[tokio::test(start_paused = true)]
async fn a_failed_receive_releases_what_was_held() {
    let (broker, client) = client();
    let (dlq, target) = filled(&client, "", mixed()).await;
    let chaos = Arc::new(crate::backend::testing::ChaosSqs::new(
        broker.backend().sqs,
        crate::backend::testing::ChaosRates { receive_error: 0.3, ..crate::backend::testing::ChaosRates::NONE },
        3,
    ));
    let mut backend = broker.backend();
    backend.sqs = chaos;
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let mut stopped = 0;
    for _ in 0..10 {
        let options = RedriveOptions { to: Some(target.clone()), filter: only("x"), ..options() };
        let report = client.redrive(&dlq, &options).await.unwrap();
        stopped += usize::from(report.error.is_some() && report.skipped > 0);
        assert_eq!(in_flight(&broker, &dlq), 0, "{report:?}");
    }
    assert!(stopped > 0, "no run was stopped after it skipped messages");
}

#[tokio::test(start_paused = true)]
async fn a_dropped_redrive_finishes_its_batch_and_releases_the_rest() {
    use crate::backend::testing::SlowSettlements;
    // Dropped at any moment: what was sent is deleted too, and nothing stays hidden.
    for millis in (0..4000).step_by(130) {
        let broker = MemoryBroker::new("us-east-1", "000000000000");
        let mut backend = broker.backend();
        backend.sqs = Arc::new(SlowSettlements::new(backend.sqs.clone(), Duration::from_millis(500)));
        let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
        let (dlq, target) = filled(&client, "", mixed()).await;
        let options =
            RedriveOptions { to: Some(target.clone()), filter: only("x"), max_per_second: Some(6.0), ..options() };
        let dropped = tokio::time::timeout(Duration::from_millis(millis), client.redrive(&dlq, &options)).await;
        client.stop_background().await;
        let (moved, left) = (bodies(&broker, &target), bodies(&broker, &dlq));
        assert_eq!(moved.len() + left.len(), 60, "after {millis} ms: {dropped:?}");
        assert!(moved.iter().all(|body| !left.contains(body)), "after {millis} ms: a message is in both queues");
        assert_eq!(in_flight(&broker, &dlq), 0, "after {millis} ms");
    }
}

#[tokio::test(start_paused = true)]
async fn messages_of_a_process_that_died_come_back_after_the_visibility_timeout() {
    let (broker, client) = client();
    let (dlq, _) = filled(&client, "", mixed()).await;
    let hold = Hold::new(&client, &dlq, Duration::from_secs(60));
    let mut scan = Scan::new(&client, &dlq, &hold, CancellationToken::new(), Duration::from_secs(60), Duration::ZERO);
    while !scan.next(BATCH).await.unwrap().is_empty() {}
    let stop = CancellationToken::new();
    // Extended for ten minutes, then nobody extends or releases them.
    let _ = tokio::time::timeout(Duration::from_secs(600), hold.keep(&stop)).await;
    assert_eq!(in_flight(&broker, &dlq), 60);
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(in_flight(&broker, &dlq), 0);
}

#[tokio::test(start_paused = true)]
async fn a_run_stops_before_the_in_flight_limit() {
    let (_, client) = client();
    let (dlq, _) = filled(&client, "", mixed()).await;
    let hold = Hold::new(&client, &dlq, Duration::from_secs(60));
    let mut scan = Scan::new(&client, &dlq, &hold, CancellationToken::new(), Duration::from_secs(60), Duration::ZERO);
    scan.max_held = 30;
    for _ in 0..3 {
        assert_eq!(scan.next(BATCH).await.unwrap().len(), 10);
    }
    let error = scan.next(BATCH).await.unwrap_err();
    assert!(error.to_string().contains("30 messages held"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn a_run_ends_when_held_messages_keep_coming_back() {
    // Extensions are denied, and receives take longer than the visibility timeout.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let denied = Arc::new(FailingVisibility::new(backend.sqs.clone()));
    backend.sqs = Arc::new(SlowReceives::new(denied, Duration::from_secs(3)));
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let (dlq, _) = filled(&client, "", (0..8).map(|i| typed(&format!("m{i}"), "y"))).await;
    let options = DeleteOptions { visibility_timeout: Duration::from_secs(1), ..delete("x") };
    let report = client.delete_messages(&dlq, &options).await.unwrap();
    assert_eq!((report.skipped, report.deleted), (8, 0), "each message counts once: {report:?}");
    assert!(report.error.unwrap().to_string().contains("longer visibility_timeout"));
    assert_eq!(bodies(&broker, &dlq).len(), 8);
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_run_leaves_what_its_last_receive_brings() {
    for redrive in [false, true] {
        let (broker, client) = client();
        let (dlq, target) = filled(&client, "", []).await;
        let wait_time = Duration::from_secs(20);
        let run = async {
            if redrive {
                let options = RedriveOptions {
                    to: Some(target.clone()),
                    filter: only("x"),
                    wait_time,
                    ..RedriveOptions::default()
                };
                client.redrive(&dlq, &options).await.map(drop)
            } else {
                client.delete_messages(&dlq, &DeleteOptions { wait_time, ..delete("x") }).await.map(drop)
            }
        };
        tokio::time::timeout(Duration::from_secs(1), run).await.unwrap_err();
        client.backend().sqs.send_message(&dlq, typed("late", "x")).await.unwrap();
        client.stop_background().await;
        assert_eq!(bodies(&broker, &dlq), ["late"], "redrive: {redrive}");
        assert_eq!(in_flight(&broker, &dlq), 0, "redrive: {redrive}");
    }
}

#[tokio::test(start_paused = true)]
async fn stopping_the_background_stops_runs_that_have_a_caller() {
    let (broker, client) = client();
    let (dlq, target) = filled(&client, "", mixed()).await;
    let options =
        RedriveOptions { to: Some(target.clone()), filter: only("x"), max_per_second: Some(1.0), ..options() };
    let (report, ()) = tokio::join!(client.redrive(&dlq, &options), async {
        tokio::time::sleep(Duration::from_millis(5500)).await;
        client.stop_background().await;
        assert_eq!(in_flight(&broker, &dlq), 0);
    });
    let report = report.unwrap();
    assert!(matches!(report.error, Some(Error::Shutdown(_))), "{report:?}");
    assert_eq!(report.moved, bodies(&broker, &target).len());
    assert_eq!(report.moved + bodies(&broker, &dlq).len(), 60);
    // The client still works.
    let options = RedriveOptions { to: Some(target.clone()), filter: only("x"), ..self::options() };
    let report = client.redrive(&dlq, &options).await.unwrap();
    assert!(report.error.is_none(), "{report:?}");
    assert_eq!(bodies(&broker, &target).len(), 20);
}

#[tokio::test(start_paused = true)]
async fn a_run_that_is_starting_is_stopped_too() {
    let (broker, client) = client();
    let (dlq, target) = filled(&client, "", mixed()).await;
    let options = RedriveOptions { to: Some(target.clone()), filter: only("x"), ..options() };
    let (redrive, delete) = (client.redrive(&dlq, &options), client.delete_messages(&dlq, &delete("x")));
    client.stop_background().await;
    assert!(matches!(redrive.await.unwrap().error, Some(Error::Shutdown(_))));
    assert!(matches!(delete.await.unwrap().error, Some(Error::Shutdown(_))));
    assert_eq!((bodies(&broker, &dlq).len(), in_flight(&broker, &dlq)), (60, 0));
}

#[tokio::test(start_paused = true)]
async fn a_throttled_release_is_tried_again_and_a_failed_one_reported() {
    use crate::backend::testing::FailingVisibility;
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let throttling = FailingVisibility::new(backend.sqs.clone())
        .with_error(crate::error::AwsErrorKind::Throttling, "ThrottlingException")
        .failing_calls(4);
    backend.sqs = Arc::new(throttling);
    let throttled = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let (dlq, _) = filled(&throttled, "", mixed()).await;
    let report = throttled.delete_messages(&dlq, &delete("none")).await.unwrap();
    assert_eq!((report.skipped, report.unreleased), (60, 0), "{report:?}");
    assert_eq!(in_flight(&broker, &dlq), 0);

    let mut backend = broker.backend();
    backend.sqs = Arc::new(FailingVisibility::new(backend.sqs.clone()));
    let denied = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let report = denied.delete_messages(&dlq, &delete("none")).await.unwrap();
    assert_eq!((report.skipped, report.unreleased), (60, 60), "{report:?}");
    assert_eq!(in_flight(&broker, &dlq), 60);
    tokio::time::sleep(Duration::from_secs(61)).await;
    let options = RedriveOptions { to: Some("memory://elsewhere".into()), filter: only("none"), ..options() };
    let report = denied.redrive(&dlq, &options).await.unwrap();
    assert_eq!((report.skipped, report.unreleased), (60, 60), "{report:?}");
}

#[tokio::test(start_paused = true)]
async fn a_failed_entry_keeps_the_later_messages_of_its_fifo_group_behind_it() {
    use crate::backend::testing::{BatchFailure, ThrottledBatches};
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let (dlq, target) = filled(
        &Client::with_backend(broker.backend(), ClientConfig::default()).unwrap(),
        ".fifo",
        ["a1", "a2", "b1", "a3", "b2"].map(|body| grouped(body, "x", &body[..1])),
    )
    .await;
    let mut backend = broker.backend();
    backend.sqs = Arc::new(ThrottledBatches::new(backend.sqs.clone(), BatchFailure::Entry(0), 1));
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let options = RedriveOptions { to: Some(target.clone()), ..options() };
    let report = client.redrive(&dlq, &options).await.unwrap();
    assert_eq!((report.moved, report.not_moved.len()), (2, 3), "{report:?}");
    assert_eq!(bodies(&broker, &target), ["b1", "b2"]);
    assert_eq!(bodies(&broker, &dlq), ["a1", "a2", "a3"]);
    assert_eq!(client.redrive(&dlq, &options).await.unwrap().moved, 3);
    assert_eq!(bodies(&broker, &target), ["b1", "b2", "a1", "a2", "a3"]);
}

#[tokio::test(start_paused = true)]
async fn large_messages_are_sent_in_calls_sqs_accepts() {
    let (broker, client) = client();
    let large = "x".repeat(300 * 1024);
    let (dlq, target) = filled(&client, "", (0..10).map(|_| typed(&large, "x"))).await;
    let report = client.redrive(&dlq, &RedriveOptions { to: Some(target.clone()), ..options() }).await.unwrap();
    assert_eq!((report.moved, report.not_moved.len()), (10, 0), "{report:?}");
    assert_eq!(bodies(&broker, &target).len(), 10);
}

#[tokio::test(start_paused = true)]
async fn a_large_hold_is_extended_for_longer() {
    let (_, client) = client();
    let (dlq, _) = filled(&client, "", [typed("m", "x")]).await;
    let message = receive_all(&client, &dlq).await.remove(0);
    let hold = Hold::new(&client, &dlq, Duration::from_secs(4));
    assert_eq!(hold.timeout(), Duration::from_secs(4));
    for index in 0..HELD_PER_SECOND * 10 {
        hold.take(&ReceivedMessage { message_id: index.to_string(), ..message.clone() });
    }
    assert_eq!(hold.timeout(), Duration::from_secs(10));
}

/// A hold of ten messages whose visibility calls are counted, and fail with `error` if there is one.
async fn counted_hold(
    error: Option<crate::error::AwsErrorKind>,
) -> (Arc<crate::backend::testing::FailingVisibility>, Hold) {
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let mut backend = broker.backend();
    let visibility = crate::backend::testing::FailingVisibility::new(backend.sqs.clone());
    let visibility = Arc::new(match error {
        Some(kind) => visibility.with_error(kind, "Error"),
        None => visibility.failing_calls(0),
    });
    backend.sqs = visibility.clone();
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let (dlq, _) = filled(&client, "", (0..10).map(|i| typed(&format!("m{i}"), "x"))).await;
    let hold = Hold::new(&client, &dlq, Duration::from_secs(60));
    let token = CancellationToken::new();
    let mut scan = Scan::new(&client, &dlq, &hold, token, Duration::from_secs(60), Duration::ZERO);
    while !scan.next(BATCH).await.unwrap().is_empty() {}
    assert_eq!(hold.len(), 10);
    (visibility, hold)
}

#[tokio::test(start_paused = true)]
async fn held_messages_are_extended_at_half_of_their_timeout() {
    let (visibility, hold) = counted_hold(None).await;
    let _ = tokio::time::timeout(Duration::from_secs(600), hold.keep(&CancellationToken::new())).await;
    let calls = visibility.calls.load(std::sync::atomic::Ordering::SeqCst);
    assert!((15..=20).contains(&calls), "{calls} calls in ten minutes");
}

#[tokio::test(start_paused = true)]
async fn only_a_throttled_release_is_tried_again() {
    use crate::error::AwsErrorKind;
    // A server error may have been applied, and another consumer could have the messages by now; a
    // refused receipt handle means that they are visible or gone; throttling is given up in the end.
    for (kind, calls, unreleased) in [
        (AwsErrorKind::Transient, 1, 10),
        (AwsErrorKind::Timeout, 1, 10),
        (AwsErrorKind::ReceiptHandleInvalid, 1, 0),
        (AwsErrorKind::Throttling, 8, 10),
    ] {
        let (visibility, hold) = counted_hold(Some(kind)).await;
        assert_eq!(hold.release().await, unreleased, "{kind:?}");
        assert_eq!(visibility.calls.load(std::sync::atomic::Ordering::SeqCst), calls, "{kind:?}");
    }
}

/// A client of a broker that allows `limit` messages in flight, and one that holds messages of its
/// queues as another consumer does.
fn limited(limit: usize) -> (MemoryBroker, Client) {
    use crate::backend::memory::MemoryOptions;
    let options = MemoryOptions { in_flight_limit: limit, ..MemoryOptions::default() };
    let broker = MemoryBroker::with_options("us-east-1", "000000000000", options);
    let client = Client::with_backend(broker.backend(), ClientConfig::default()).unwrap();
    (broker, client)
}

/// Receives `count` messages, as another consumer of the queue does, and keeps them for an hour.
async fn hold_elsewhere(client: &Client, url: &str, count: usize) {
    for _ in 0..count {
        let request = ReceiveRequest {
            queue_url: url.to_owned(),
            max_messages: 1,
            wait_time: Duration::ZERO,
            visibility_timeout: Some(Duration::from_secs(3600)),
            attempt_id: None,
            repeats: false,
            unanswered: None,
        };
        assert_eq!(client.backend().sqs.receive_messages(request).await.unwrap().len(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn a_run_at_the_in_flight_limit_does_not_pass_for_finished() {
    // 60 messages, 20 of them of type x: 15 held by another consumer, and room for 30 more (#427).
    for (suffix, wait_time) in [("", 1), ("", 0), (".fifo", 1), (".fifo", 0)] {
        let wait_time = Duration::from_secs(wait_time);
        let (broker, client) = limited(45);
        let requests = (0..60).map(|i| {
            let (body, kind) = (format!("m{i}"), if i % 3 == 0 { "x" } else { "y" });
            if suffix.is_empty() { typed(&body, kind) } else { grouped(&body, kind, &body) }
        });
        let (dlq, target) = filled(&client, suffix, requests).await;
        hold_elsewhere(&client, &dlq, 15).await;

        let preview =
            client.delete_messages(&dlq, &DeleteOptions { dry_run: true, wait_time, ..delete("x") }).await.unwrap();
        assert_eq!((preview.matched.get("x"), preview.skipped), (Some(&10), 20), "{suffix} {preview:?}");
        let error = preview.error.as_ref().expect("the run did not see the whole queue");
        assert!(error.is_retryable(), "{error}");
        assert_eq!(error.aws().map(|aws| aws.kind), Some(crate::error::AwsErrorKind::Throttling));
        assert!(error.to_string().contains("45 messages in flight"), "{error}");
        assert_eq!(preview.unreached, Some(15), "{suffix} {preview:?}");
        assert_eq!(in_flight(&broker, &dlq), 15, "what the run held is visible again");

        // Moving messages makes room, so a redrive gets further, until those that stay fill it.
        let options = RedriveOptions { to: Some(target.clone()), filter: only("x"), wait_time, ..options() };
        let report = client.redrive(&dlq, &options).await.unwrap();
        assert_eq!((report.moved, report.skipped), (15, 30), "{suffix} {report:?}");
        assert!(report.error.is_none(), "every message was seen: {report:?}");
        assert_eq!(in_flight(&broker, &dlq), 15);
    }
}

#[tokio::test(start_paused = true)]
async fn a_redrive_of_everything_says_when_the_limit_stopped_it() {
    // Other consumers hold as many messages as SQS allows: nothing could be received.
    let (_, client) = limited(20);
    let (dlq, target) = filled(&client, "", mixed()).await;
    hold_elsewhere(&client, &dlq, 20).await;
    let wait_time = Duration::from_secs(1);
    let options = RedriveOptions { to: Some(target), wait_time, ..options() };
    let report = client.redrive(&dlq, &options).await.unwrap();
    assert_eq!((report.moved, report.unreached), (0, Some(40)), "{report:?}");
    let error = report.error.unwrap().to_string();
    assert!(error.contains("20 messages in flight") && error.contains("about 40"), "{error}");
    let peek = PeekOptions { wait_time, ..PeekOptions::default() };
    let error = client.peek(&dlq, &peek).await.unwrap_err();
    assert!(error.to_string().contains("20 messages in flight"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn a_finished_run_is_not_blamed_on_the_limit() {
    // As many messages in flight as SQS allows, and nothing else in the queue: a short poll fails
    // with OverLimit all the same.
    let (_, client) = limited(20);
    let (dlq, target) = filled(&client, "", mixed().into_iter().take(20)).await;
    hold_elsewhere(&client, &dlq, 20).await;
    for wait_time in [Duration::from_secs(1), Duration::ZERO] {
        let options = RedriveOptions { to: Some(target.clone()), wait_time, ..options() };
        let report = client.redrive(&dlq, &options).await.unwrap();
        assert!(report.error.is_none() && report.unreached == Some(0), "{report:?}");
        assert!(client.peek(&dlq, &PeekOptions { wait_time, ..PeekOptions::default() }).await.unwrap().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn an_over_limit_error_is_reported_when_the_counts_do_not_explain_it() {
    // An account with a lower limit, or counts that cannot be read.
    for counts in [true, false] {
        let (broker, client) = client();
        let (dlq, target) = filled(&client, "", mixed()).await;
        let fault = |action: &str, code: &str| crate::backend::memory::faults::Fault::new(action, code);
        broker.fail(fault("sqs:ReceiveMessage", "OverLimit")).unwrap();
        if !counts {
            broker.fail(fault("sqs:GetQueueAttributes", "AccessDenied")).unwrap();
        }
        let report = client.redrive(&dlq, &RedriveOptions { to: Some(target), ..options() }).await.unwrap();
        let error = client.peek(&dlq, &PeekOptions::default()).await.unwrap_err();
        for error in [report.error.unwrap(), error] {
            assert_eq!(error.aws().unwrap().code.as_deref(), Some("OverLimit"), "{error}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_run_that_cannot_read_the_counts_ends_as_before() {
    let (broker, client) = client();
    let (dlq, target) = filled(&client, "", mixed()).await;
    broker.fail(crate::backend::memory::faults::Fault::new("sqs:GetQueueAttributes", "AccessDenied")).unwrap();
    let report = client.redrive(&dlq, &RedriveOptions { to: Some(target), ..options() }).await.unwrap();
    assert_eq!(report.moved, 60, "{report:?}");
    assert!(report.error.is_none(), "{report:?}");
}

#[tokio::test(start_paused = true)]
async fn a_peek_the_in_flight_limit_cuts_short_returns_what_it_got() {
    // The peek's own messages reach the limit: a further short poll fails, a long one returns nothing.
    for (messages, wait_time) in [(3, 0), (5, 0), (3, 1), (5, 1)] {
        let (broker, client) = limited(3);
        let (dlq, _) = filled(&client, "", (0..messages).map(|i| typed(&format!("m{i}"), "x"))).await;
        let options = PeekOptions { limit: 10, wait_time: Duration::from_secs(wait_time), ..PeekOptions::default() };
        assert_eq!(client.peek(&dlq, &options).await.unwrap().len(), 3);
        assert_eq!(in_flight(&broker, &dlq), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn a_peek_gives_back_no_message_that_another_consumer_may_hold() {
    // Its second receive takes longer than the messages of the first are hidden, and a standard queue takes
    // earlier receipt handles.
    let (broker, plain) = client();
    let (dlq, _) = filled(&plain, "", (0..3).map(|i| typed(&format!("m{i}"), "x"))).await;
    let mut backend = broker.backend();
    backend.sqs = Arc::new(SlowReceives::new(backend.sqs.clone(), Duration::from_secs(3)));
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let options = PeekOptions { limit: 4, wait_time: Duration::ZERO, visibility_timeout: Duration::from_secs(2) };
    let consumer = async {
        tokio::time::sleep(Duration::from_millis(5_500)).await;
        plain.backend().sqs.receive_messages(short_poll(&dlq)).await.unwrap()
    };
    let (peeked, consumed) = tokio::join!(client.peek(&dlq, &options), consumer);
    assert_eq!((peeked.unwrap().len(), consumed.len()), (3, 3));
    assert_eq!(in_flight(&broker, &dlq), 3, "the consumer still holds them");
}

#[tokio::test(start_paused = true)]
async fn a_peek_returns_each_message_once_and_ends_when_it_gets_the_same_ones() {
    let (broker, plain) = client();
    let (dlq, _) = filled(&plain, "", (0..3).map(|i| typed(&format!("m{i}"), "x"))).await;
    let mut backend = broker.backend();
    backend.sqs = Arc::new(SlowReceives::new(backend.sqs.clone(), Duration::from_secs(3)));
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let options = PeekOptions { limit: 10, wait_time: Duration::ZERO, visibility_timeout: Duration::from_secs(2) };
    assert_eq!(client.peek(&dlq, &options).await.unwrap().len(), 3);
    assert_eq!(in_flight(&broker, &dlq), 0);
}

fn short_poll(queue_url: &str) -> ReceiveRequest {
    ReceiveRequest {
        queue_url: queue_url.to_owned(),
        max_messages: 10,
        wait_time: Duration::ZERO,
        visibility_timeout: Some(Duration::from_secs(60)),
        attempt_id: None,
        repeats: false,
        unanswered: None,
    }
}

#[tokio::test(start_paused = true)]
async fn a_fifo_queue_just_below_the_in_flight_limit_does_not_pass_for_empty() {
    // Consumers hold 19 of the 20 messages it may have in flight, and one of them was deleted since
    // the receive that returned nothing: whether the limit or the groups hid the rest is not known.
    let (_, client) = limited(20);
    let messages = (0..38).map(|i| grouped(&format!("m{i}"), "x", &format!("g{}", i % 19)));
    let (dlq, target) = filled(&client, ".fifo", messages).await;
    hold_elsewhere(&client, &dlq, 19).await;
    let options = RedriveOptions { to: Some(target), wait_time: Duration::ZERO, ..options() };
    let report = client.redrive(&dlq, &options).await.unwrap();
    assert!(report.error.is_none(), "{report:?}");
    assert_eq!((report.moved, report.unreached), (0, Some(19)), "{report:?}");
}

#[tokio::test(start_paused = true)]
async fn groups_behind_held_messages_are_not_taken_for_the_in_flight_limit() {
    // 95 groups of two, of which the filter leaves the first: the rest is out of reach, with room
    // for five more in flight.
    let (_, client) = limited(100);
    let messages = (0..190).map(|i| {
        let (kind, group) = (if i < 95 { "y" } else { "x" }, format!("g{}", i % 95));
        grouped(&format!("m{i}"), kind, &group)
    });
    let (dlq, _) = filled(&client, ".fifo", messages).await;
    let report = client.delete_messages(&dlq, &delete("x")).await.unwrap();
    assert!(report.error.is_none(), "{report:?}");
    // The last receive had room for both messages of five groups.
    assert_eq!((report.skipped, report.deleted, report.unreached), (95, 5, Some(90)), "{report:?}");
}

/// Runs a filtered redrive that holds one message for about 70 s, longer than the visibility timeout,
/// and returns how many messages it says may still be hidden, and how many are.
async fn unreleased_and_hidden(wrap: impl FnOnce(Arc<dyn SqsApi>) -> Arc<dyn SqsApi>) -> (usize, usize) {
    let (broker, plain) = client();
    let mut backend = broker.backend();
    backend.sqs = wrap(backend.sqs.clone());
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let (dlq, _) = queue(&plain, "dlq").await;
    let (to, _) = queue(&plain, "to").await;
    for kind in ["keep", "move", "move", "move", "move", "move", "move", "move"] {
        let attributes = MessageAttributes::from([(reserved::MESSAGE_TYPE.into(), AttributeValue::string(kind))]);
        let request = SendRequest { body: kind.into(), attributes, ..SendRequest::default() };
        plain.backend().sqs.send_message(&dlq, request).await.unwrap();
    }
    let options = RedriveOptions {
        to: Some(to),
        filter: Some(MessageFilter::of_types(["move"])),
        limit: Some(7),
        max_per_second: Some(1.0 / 11.0),
        ..options()
    };
    let report = client.redrive(&dlq, &options).await.unwrap();
    let hidden = broker.queue_messages(&dlq).unwrap().iter().filter(|message| message.in_flight).count();
    (report.unreleased, hidden)
}

#[tokio::test(start_paused = true)]
async fn messages_hidden_by_extensions_without_an_answer_are_counted() {
    // SQS applied the extensions, but their answers were lost: the run took the messages for visible.
    for lost in [1, 4, 6, 100] {
        let (unreleased, hidden) = unreleased_and_hidden(|sqs| Arc::new(LostVisibilityAnswers::new(sqs, lost))).await;
        assert!(unreleased >= hidden, "{lost} lost, {hidden} hidden, {unreleased} counted");
    }
}

/// A client whose visibility changes are all denied.
fn client_without_visibility_changes(broker: &MemoryBroker) -> Client {
    let mut backend = broker.backend();
    backend.sqs = Arc::new(FailingVisibility::new(backend.sqs.clone()));
    Client::with_backend(backend, ClientConfig::default()).unwrap()
}

#[tokio::test(start_paused = true)]
async fn messages_whose_extensions_were_refused_are_visible_and_not_counted() {
    let (broker, plain) = client();
    let (dlq, _) = filled(&plain, "", mixed()).await;
    let client = client_without_visibility_changes(&broker);
    let hold = Hold::new(&client, &dlq, Duration::from_secs(60));
    let mut scan = Scan::new(&client, &dlq, &hold, CancellationToken::new(), Duration::from_secs(60), Duration::ZERO);
    let messages = scan.next(BATCH).await.unwrap();
    assert!(messages.iter().all(|message| hold.is_ours(message)));
    let _ = tokio::time::timeout(Duration::from_secs(61), hold.keep(&CancellationToken::new())).await;
    assert!(!messages.iter().any(|message| hold.is_ours(message)));
    assert_eq!((hold.release().await, in_flight(&broker, &dlq)), (0, 0));
}

#[tokio::test(start_paused = true)]
async fn a_low_rate_needs_no_extensions() {
    // Each message was received as the one before it was sent, and then waited for 100 s.
    let (broker, plain) = client();
    let (dlq, target) = filled(&plain, "", (0..4).map(|i| typed(&format!("m{i}"), "x"))).await;
    let client = client_without_visibility_changes(&broker);
    let started = Instant::now();
    let slow = RedriveOptions { to: Some(target), max_per_second: Some(0.01), ..options() };
    let report = client.redrive(&dlq, &slow).await.unwrap();
    assert_eq!((report.moved, report.not_moved.len()), (4, 0), "{report:?}");
    assert!(started.elapsed() >= Duration::from_secs(300), "{:?}", started.elapsed());
}

#[tokio::test(start_paused = true)]
async fn an_extension_that_comes_too_late_does_not_make_a_message_ours_again() {
    let (broker, plain) = client();
    let (dlq, _) = filled(&plain, "", mixed()).await;
    for (took, ours) in [(4, true), (10, false)] {
        let mut backend = broker.backend();
        backend.sqs = Arc::new(StuckVisibility::slow(backend.sqs.clone(), 1, Duration::from_secs(took)));
        let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
        let minute = Duration::from_secs(60);
        let hold = Hold::new(&client, &dlq, minute);
        let mut scan = Scan::new(&client, &dlq, &hold, CancellationToken::new(), minute, Duration::ZERO);
        let messages = scan.next(BATCH).await.unwrap();
        // The extension is sent after 55 s: a standard queue takes it for a message that is visible, or received again.
        tokio::time::sleep(Duration::from_secs(50)).await;
        let _ = tokio::time::timeout(Duration::from_secs(16), hold.keep(&CancellationToken::new())).await;
        assert!(messages.iter().all(|message| hold.is_ours(message) == ours), "{took}");
        assert_eq!(in_flight(&broker, &dlq), 10, "the extension was applied");
        tokio::time::sleep(Duration::from_secs(120)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn what_another_run_may_have_moved_meanwhile_is_not_moved_again() {
    // The first run receives them all at once and sends one every 11 s; extensions are denied, so the last ones are
    // visible again before their turn comes, and the second run takes them.
    for suffix in ["", ".fifo"] {
        let (broker, plain) = client();
        let requests = (0..8).map(|i| {
            let mut request = typed(&format!("m{i}"), "x");
            if !suffix.is_empty() {
                request.group_id = Some("g".into());
                request.deduplication_id = Some(i.to_string());
            }
            request
        });
        let (dlq, target) = filled(&plain, suffix, requests).await;
        let client = client_without_visibility_changes(&broker);
        let all = RedriveOptions { to: Some(target.clone()), ..options() };
        let slow = RedriveOptions { filter: only("x"), max_per_second: Some(1.0 / 11.0), ..all.clone() };
        let (first, second) = tokio::join!(client.redrive(&dlq, &slow), async {
            tokio::time::sleep(Duration::from_secs(62)).await;
            plain.redrive(&dlq, &all).await
        });
        let (first, second) = (first.unwrap(), second.unwrap());
        assert_eq!((first.moved, second.moved), (6, 2), "{first:?}");
        assert_eq!(first.not_moved.len(), 2);
        assert!(first.not_moved[0].error.to_string().contains("become visible again"), "{first:?}");
        assert_eq!(bodies(&broker, &target), ["m0", "m1", "m2", "m3", "m4", "m5", "m6", "m7"], "{suffix}");
        assert!(bodies(&broker, &dlq).is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn a_rate_next_to_zero_waits() {
    // It panicked, and left the messages hidden.
    let (broker, client) = client();
    let (dlq, _) = queue(&client, "dlq").await;
    let (to, _) = queue(&client, "to").await;
    for body in ["a", "b"] {
        client.backend().sqs.send_message(&dlq, dead_lettered(body, None, None)).await.unwrap();
    }
    let options = RedriveOptions { to: Some(to), max_per_second: Some(1e-300), ..options() };
    let run = tokio::time::timeout(Duration::from_secs(3600), client.redrive(&dlq, &options)).await;
    assert!(run.is_err(), "still waiting: {run:?}");
    client.stop_background().await;
    let left = broker.queue_messages(&dlq).unwrap();
    assert_eq!((left.len(), left[0].in_flight), (1, false));
}

/// A client whose first deletes fail as listed.
fn client_with_failing_deletes(broker: &MemoryBroker, failures: Vec<DeleteFailure>) -> Client {
    let mut backend = broker.backend();
    backend.sqs = Arc::new(FailingDeletes::new(backend.sqs.clone(), failures));
    Client::with_backend(backend, ClientConfig::default()).unwrap()
}

#[tokio::test(start_paused = true)]
async fn a_delete_that_fails_for_a_moment_leaves_no_copy_behind() {
    // An entry that failed with an InternalError (which the SDK does not retry) left the message in both
    // queues, and the next redrive moved it a second time.
    let (broker, plain) = client();
    let (dlq, _) = queue(&plain, "dlq").await;
    let (to, _) = queue(&plain, "to").await;
    let left = |url: &str| broker.queue_messages(url).unwrap().len();
    let redrive = RedriveOptions { to: Some(to.clone()), ..options() };
    for failure in [DeleteFailure::Internal, DeleteFailure::Throttled, DeleteFailure::Unavailable] {
        for body in ["a", "b"] {
            plain.backend().sqs.send_message(&dlq, dead_lettered(body, None, None)).await.unwrap();
        }
        let client = client_with_failing_deletes(&broker, vec![failure; 2]);
        let report = client.redrive(&dlq, &redrive).await.unwrap();
        assert_eq!((report.moved, report.not_deleted.len(), left(&dlq)), (2, 0, 0), "{failure:?}: {report:?}");
    }
    assert_eq!(left(&to), 6);

    // Errors that stay are reported: at once when a retry cannot help, else after a few attempts.
    for (failure, times) in [(DeleteFailure::Denied, 1), (DeleteFailure::Internal, 100)] {
        plain.backend().sqs.send_message(&dlq, dead_lettered("c", None, None)).await.unwrap();
        let client = client_with_failing_deletes(&broker, vec![failure; times]);
        let report = client.redrive(&dlq, &redrive).await.unwrap();
        assert_eq!((report.moved, report.not_deleted.len(), left(&dlq)), (1, 1, 1), "{failure:?}: {report:?}");
        plain.purge_queue(&dlq).await.unwrap();
        tokio::time::sleep(Duration::from_secs(61)).await; // SQS takes a purge a minute
    }
}

/// A dead-letter queue and the queue it is of, FIFO queues or not, and a client whose SQS has a clock that is
/// `behind` (in seconds) and loses the answers of the first `lost` sends.
struct Rejected {
    broker: MemoryBroker,
    plain: Client,
    client: Client,
    dlq: String,
    orders: String,
    arn: String,
}

impl Rejected {
    async fn new(behind: i64, lost: usize, suffix: &str) -> Self {
        let (broker, plain) = client();
        let mut backend = broker.backend();
        backend.sqs = Arc::new(OddSends::new(backend.sqs.clone(), ::time::Duration::seconds(behind), lost));
        let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
        let (dlq, dlq_arn) = queue(&plain, &format!("dlq{suffix}")).await;
        let (orders, arn) = source_queue(&plain, &format!("orders{suffix}"), Some(&dlq_arn)).await;
        Self { broker, plain, client, dlq, orders, arn }
    }

    /// Puts a message in the dead-letter queue that a consumer rejected after `requeues` requeues.
    async fn dead_letter(&self, body: &str, id: &str, group: Option<&str>, requeues: Option<u32>) {
        let mut request = dead_lettered(body, Some(&self.arn), requeues);
        let info = serde_json::json!({"reason": "boom", "source": self.arn, "sqs_message_id": id});
        request.attributes.insert(reserved::DEAD_LETTER.into(), AttributeValue::string(info.to_string()));
        request.group_id = group.map(str::to_owned);
        request.deduplication_id = group.map(|_| id.to_owned());
        self.plain.backend().sqs.send_message(&self.dlq, request).await.unwrap();
    }

    /// Rejects every message of the source queue after `requeues` copies, as consumers do, for ever. The copies of
    /// `full` messages name their first SQS id, and the dead letters leave out the attempt for want of a place.
    async fn reject(&self, requeues: u32, full: bool, handled: &std::sync::atomic::AtomicUsize) {
        let sqs = &self.plain.backend().sqs;
        loop {
            let request = ReceiveRequest {
                queue_url: self.orders.clone(),
                max_messages: 10,
                wait_time: Duration::from_secs(1),
                visibility_timeout: None,
                attempt_id: None,
                repeats: false,
                unanswered: None,
            };
            for message in sqs.receive_messages(request).await.unwrap() {
                handled.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let attempt = message.attributes.get(reserved::ATTEMPT).and_then(|value| value.as_text());
                let attempt: u32 = attempt.map_or(0, |attempt| attempt.parse().unwrap());
                let mut copy = SendRequest {
                    body: message.body.clone(),
                    attributes: message.attributes.clone(),
                    ..SendRequest::default()
                };
                let (name, value) = if attempt < requeues {
                    (reserved::ATTEMPT, AttributeValue::number((attempt + 1).to_string()))
                } else {
                    let id = &message.message_id;
                    let info = serde_json::json!({"reason": "again", "source": self.arn, "sqs_message_id": id});
                    (reserved::DEAD_LETTER, AttributeValue::string(info.to_string()))
                };
                copy.attributes.insert(name.into(), value);
                if full && attempt < requeues {
                    let id = AttributeValue::string(message.message_id.clone());
                    copy.attributes.entry(reserved::SQS_ID.into()).or_insert(id);
                } else if full {
                    copy.attributes.remove(reserved::ATTEMPT);
                }
                let url = if attempt < requeues { &self.orders } else { &self.dlq };
                sqs.send_message(url, copy).await.unwrap();
                sqs.delete_message_batch(&self.orders, vec![message.receipt_handle.clone()]).await.unwrap();
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn messages_that_fail_again_are_moved_once() {
    let reason = || Some(MessageFilter { reason: Some("boom".into()), ..MessageFilter::default() });
    for (requeues, full, behind, lost, filter) in [
        (0, false, 0, 0, None),
        (1, false, 0, 0, None),
        (1, true, 0, 0, None),
        // By the client's clock the copies were sent before the run started.
        (1, false, 3600, 0, None),
        (1, false, -3600, 0, None),
        // They fail for another reason than the filter's.
        (0, false, 0, 0, reason()),
        (1, false, 0, 0, reason()),
        // Stored by SQS, whose answers were lost.
        (0, false, 0, 100, None),
        (1, false, 0, 100, None),
    ] {
        let case = format!(
            "{requeues} requeues, full: {full}, clock {behind} s behind, {lost} lost, filter {}",
            filter.is_some()
        );
        let fx = Rejected::new(behind, lost, "").await;
        for body in ["a", "b", "c"] {
            fx.dead_letter(body, body, None, None).await;
        }
        let handled = std::sync::atomic::AtomicUsize::new(0);
        let options =
            RedriveOptions { filter, wait_time: Duration::from_secs(2), max_per_second: Some(10.0), ..options() };
        let report = tokio::select! {
            () = fx.reject(requeues, full, &handled) => unreachable!(),
            report = fx.client.redrive(&fx.dlq, &options) => report.unwrap(),
            () = tokio::time::sleep(Duration::from_secs(300)) => panic!("{case}: did not end"),
        };
        let again = report.not_moved.iter().filter(|left| left.error.to_string().contains("failed again")).count();
        assert_eq!((again, report.skipped), (3, 0), "{case}: {report:?}");
        assert_eq!(handled.into_inner(), 3 * (requeues as usize + 1), "{case}");
        // Those whose answers were lost are there twice: nothing says that the first can go.
        let left = fx.broker.queue_messages(&fx.dlq).unwrap().len();
        assert_eq!(left, if lost > 0 { 6 } else { 3 }, "{case}");
    }
}

#[tokio::test(start_paused = true)]
async fn messages_that_only_say_the_same_are_moved() {
    // "tick" is moved, and handled this time. Another one is not taken for a copy that failed again.
    for (suffix, groups, requeues) in
        [("", [None, None], None), (".fifo", [Some("a"), Some("b")], None), (".fifo", [Some("a"), Some("b")], Some(1))]
    {
        let fx = Rejected::new(0, 0, suffix).await;
        fx.dead_letter("tick", "first", groups[0], requeues).await;
        let options = RedriveOptions { wait_time: Duration::from_secs(5), ..options() };
        let (report, ()) = tokio::join!(fx.client.redrive(&fx.dlq, &options), async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            fx.dead_letter("tick", "second", groups[1], requeues).await;
        });
        let report = report.unwrap();
        assert_eq!((report.moved, report.not_moved.len()), (2, 0), "{groups:?}, {requeues:?}: {report:?}");
    }
    // Nor is one that SQS's redrive policy moved: it kept its id, and was not requeued.
    let fx = Rejected::new(0, 0, "").await;
    let sqs = &fx.plain.backend().sqs;
    fx.dead_letter("tick", "first", None, None).await;
    let options = RedriveOptions { wait_time: Duration::from_secs(5), ..options() };
    let receive = || ReceiveRequest {
        queue_url: fx.orders.clone(),
        max_messages: 1,
        wait_time: Duration::ZERO,
        visibility_timeout: Some(Duration::ZERO),
        attempt_id: None,
        repeats: false,
        unanswered: None,
    };
    let (report, ()) = tokio::join!(fx.client.redrive(&fx.dlq, &options), async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let first = sqs.receive_messages(receive()).await.unwrap().remove(0);
        sqs.delete_message_batch(&fx.orders, vec![first.receipt_handle.clone()]).await.unwrap();
        let second = SendRequest { body: first.body, attributes: first.attributes, ..SendRequest::default() };
        sqs.send_message(&fx.orders, second).await.unwrap();
        while !sqs.receive_messages(receive()).await.unwrap().is_empty() {}
    });
    let report = report.unwrap();
    assert_eq!((report.moved, report.not_moved.len()), (2, 0), "{report:?}");
    // Nor are those that were dead-lettered before the run, requeued ones included.
    for behind in [0, 60, -60] {
        let fx = Rejected::new(behind, 0, "").await;
        for id in 0..15 {
            fx.dead_letter("tick", &id.to_string(), None, Some(1)).await;
            std::thread::sleep(Duration::from_millis(2)); // sent at different times by SQS's clock
        }
        let report = fx.client.redrive(&fx.dlq, &options).await.unwrap();
        assert_eq!((report.moved, report.not_moved.len()), (15, 0), "{behind} s behind: {report:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn messages_received_before_the_run_are_not_taken_for_copies() {
    // Nothing the first receive returns was received then for the first time, which would tell SQS's time.
    for (peeked, rate) in [(true, None), (false, None), (true, Some(1.0)), (false, Some(1.0))] {
        for suffix in ["", ".fifo"] {
            let case = format!("peeked {peeked}, rate {rate:?}, {suffix:?}");
            let fx = Rejected::new(0, 0, suffix).await;
            let sqs = &fx.plain.backend().sqs;
            let group = |id: usize| (!suffix.is_empty()).then_some(if id.is_multiple_of(2) { "a" } else { "b" });
            for id in 0..12 {
                if peeked {
                    fx.dead_letter("tick", &id.to_string(), group(id), Some(1)).await;
                } else {
                    let request = SendRequest {
                        body: "tick".into(),
                        attributes: MessageAttributes::from([(reserved::ATTEMPT.into(), AttributeValue::number("1"))]),
                        group_id: group(id).map(str::to_owned),
                        deduplication_id: group(id).map(|_| id.to_string()),
                        ..SendRequest::default()
                    };
                    sqs.send_message(&fx.orders, request).await.unwrap();
                }
                std::thread::sleep(Duration::from_millis(2)); // sent at different times by SQS's clock
                if peeked && id < 10 {
                    receive_all(&fx.plain, &fx.dlq).await;
                }
            }
            while fx.broker.queue_messages(&fx.dlq).unwrap().len() < 12 {
                // SQS's redrive policy moves them once they were received five times.
                let request = ReceiveRequest {
                    queue_url: fx.orders.clone(),
                    max_messages: 10,
                    wait_time: Duration::ZERO,
                    visibility_timeout: Some(Duration::ZERO),
                    attempt_id: None,
                    repeats: false,
                    unanswered: None,
                };
                sqs.receive_messages(request).await.unwrap();
            }
            let options = RedriveOptions { max_per_second: rate, ..options() };
            let report = fx.client.redrive(&fx.dlq, &options).await.unwrap();
            assert_eq!((report.moved, report.not_moved.len()), (12, 0), "{case}: {report:?}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_run_says_that_it_does_not_know_what_a_lost_answer_hides() {
    // SQS hid ten messages for it, the SDK received again, and the run ended without them: "nothing left".
    for (suffix, count, lost, moved) in [("", 20, 0, 10), ("", 20, 1, 10), ("", 10, 0, 0), (".fifo", 20, 0, 10)] {
        for dry_run in [false, true] {
            let (broker, plain) = client();
            let requests = (0..count).map(|n| match suffix {
                "" => typed(&n.to_string(), "x"),
                _ => grouped(&n.to_string(), "x", &format!("g{n}")),
            });
            let (dlq, to) = filled(&plain, suffix, requests).await;
            let mut backend = broker.backend();
            backend.sqs = Arc::new(OddReceives::new(backend.sqs.clone(), OddReceive::Repeats(lost)));
            let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
            let (seen, unreached) = if dry_run {
                let report = client.delete_messages(&dlq, &DeleteOptions { dry_run, ..delete("x") }).await.unwrap();
                (report.matched.values().sum(), report.unreached)
            } else {
                let report = client.redrive(&dlq, &RedriveOptions { to: Some(to), ..options() }).await.unwrap();
                (report.moved, report.unreached)
            };
            assert_eq!((seen, unreached), (moved, None), "{count}{suffix}, the {lost}. receive, dry run: {dry_run}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_run_that_outlasts_a_lost_answer_reaches_what_it_hid() {
    let (broker, plain) = client();
    let (dlq, to) = filled(&plain, "", (0..60).map(|n| dead_lettered(&n.to_string(), None, None))).await;
    let mut backend = broker.backend();
    backend.sqs = Arc::new(OddReceives::new(backend.sqs.clone(), OddReceive::Repeats(0)));
    let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let options = RedriveOptions {
        to: Some(to),
        max_per_second: Some(1.0),
        visibility_timeout: Duration::from_secs(20),
        ..options()
    };
    let report = client.redrive(&dlq, &options).await.unwrap();
    assert_eq!((report.moved, report.unreached), (60, Some(0)), "{report:?}");
}
