//! SQS's limit of messages in flight (#427), from
//! <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html#inflight-messages>:
//! at the limit a short poll of a standard queue fails with `OverLimit`, a long poll returns no
//! messages until enough of them are deleted or visible again, and a FIFO queue returns no error.

use super::*;

/// A backend whose queues have at most `limit` messages in flight, and a queue with `bodies`, on a
/// FIFO queue each in a group of its own.
async fn limited(limit: usize, fifo: bool, bodies: &[&str]) -> (MemoryBroker, Backend, String) {
    let options = MemoryOptions { in_flight_limit: limit, ..MemoryOptions::default() };
    let broker = MemoryBroker::with_options("us-east-1", "000000000000", options);
    let backend = broker.backend();
    let (name, queue) = if fifo { ("q.fifo", attributes(&[("FifoQueue", "true")])) } else { ("q", StringMap::new()) };
    let url = backend.sqs.create_queue(name, &queue, &StringMap::new()).await.unwrap();
    for body in bodies {
        let id = fifo.then(|| (*body).to_string());
        let request = SendRequest { group_id: id.clone(), deduplication_id: id, ..send(body) };
        backend.sqs.send_message(&url, request).await.unwrap();
    }
    (broker, backend, url)
}

fn long_poll(url: &str, visibility: Option<u64>) -> ReceiveRequest {
    ReceiveRequest { wait_time: Duration::from_secs(20), ..receive(url, 10, visibility) }
}

fn bodies(messages: &[ReceivedMessage]) -> Vec<&str> {
    messages.iter().map(|message| message.body.as_str()).collect()
}

#[tokio::test(start_paused = true)]
async fn a_queue_hands_out_messages_up_to_the_limit() {
    let (_, backend, url) = limited(3, false, &["a", "b", "c", "d", "e"]).await;
    let first = backend.sqs.receive_messages(receive(&url, 2, None)).await.unwrap();
    let second = backend.sqs.receive_messages(receive(&url, 10, None)).await.unwrap();
    assert_eq!((bodies(&first), bodies(&second)), (vec!["a", "b"], vec!["c"]));
    let counts = backend.sqs.get_queue_attributes(&url).await.unwrap();
    assert_eq!(counts["ApproximateNumberOfMessages"], "2");
    assert_eq!(counts["ApproximateNumberOfMessagesNotVisible"], "3");
}

#[tokio::test(start_paused = true)]
async fn a_short_poll_of_a_standard_queue_fails_with_over_limit() {
    let (_, backend, url) = limited(2, false, &["a", "b", "c"]).await;
    let held = backend.sqs.receive_messages(receive(&url, 10, None)).await.unwrap();
    let error = backend.sqs.receive_messages(receive(&url, 10, None)).await.unwrap_err();
    let aws = error.aws().unwrap();
    assert_eq!((aws.code.as_deref(), aws.status, aws.kind), (Some("OverLimit"), Some(400), AwsErrorKind::Throttling));
    assert!(error.is_retryable());
    // A delete makes room for one message.
    backend.sqs.delete_message_batch(&url, vec![held[0].receipt_handle.clone()]).await.unwrap();
    assert_eq!(bodies(&backend.sqs.receive_messages(receive(&url, 10, None)).await.unwrap()), ["c"]);
}

#[tokio::test(start_paused = true)]
async fn a_long_poll_returns_nothing_until_there_is_room() {
    for fifo in [false, true] {
        let (_, backend, url) = limited(2, fifo, &["a", "b", "c"]).await;
        let held = backend.sqs.receive_messages(receive(&url, 10, Some(300))).await.unwrap();
        let started = Instant::now();
        assert!(backend.sqs.receive_messages(long_poll(&url, None)).await.unwrap().is_empty());
        assert_eq!(started.elapsed(), Duration::from_secs(20), "it waits for its wait time");
        // A waiting poll gets a message as soon as one is deleted.
        let (sqs, poll) = (backend.sqs.clone(), long_poll(&url, Some(300)));
        let waiting = tokio::spawn(async move { sqs.receive_messages(poll).await });
        tokio::time::sleep(Duration::from_secs(5)).await;
        backend.sqs.delete_message_batch(&url, vec![held[0].receipt_handle.clone()]).await.unwrap();
        assert_eq!(bodies(&waiting.await.unwrap().unwrap()), ["c"]);
        assert_eq!(started.elapsed(), Duration::from_secs(25));
    }
}

#[tokio::test(start_paused = true)]
async fn messages_that_are_visible_again_make_room() {
    let (_, backend, url) = limited(2, false, &["a", "b", "c"]).await;
    let held = backend.sqs.receive_messages(receive(&url, 10, Some(10))).await.unwrap();
    // Released, "a" is the first in line again; both come back when their timeout runs out.
    let release = VisibilityChange { receipt_handle: held[0].receipt_handle.clone(), timeout: Duration::ZERO };
    backend.sqs.change_visibility_batch(&url, vec![release]).await.unwrap();
    assert_eq!(bodies(&backend.sqs.receive_messages(receive(&url, 10, Some(10))).await.unwrap()), ["a"]);
    let started = Instant::now();
    assert_eq!(backend.sqs.receive_messages(long_poll(&url, None)).await.unwrap().len(), 2);
    assert_eq!(started.elapsed(), Duration::from_secs(10));
}

#[tokio::test(start_paused = true)]
async fn a_fifo_queue_at_the_limit_returns_nothing_and_no_error() {
    let (_, backend, url) = limited(2, true, &["a", "b", "c"]).await;
    let held = backend.sqs.receive_messages(receive(&url, 10, None)).await.unwrap();
    assert_eq!(bodies(&held), ["a", "b"]);
    assert!(backend.sqs.receive_messages(receive(&url, 10, None)).await.unwrap().is_empty());
    backend.sqs.delete_message_batch(&url, vec![held[1].receipt_handle.clone()]).await.unwrap();
    assert_eq!(bodies(&backend.sqs.receive_messages(receive(&url, 10, None)).await.unwrap()), ["c"]);
}

#[tokio::test(start_paused = true)]
async fn delayed_messages_do_not_count_and_every_queue_has_its_own_limit() {
    let (_, backend, url) = limited(1, false, &["a"]).await;
    let delayed = SendRequest { delay: Some(Duration::from_secs(60)), ..send("later") };
    backend.sqs.send_message(&url, delayed).await.unwrap();
    assert_eq!(backend.sqs.receive_messages(receive(&url, 10, None)).await.unwrap().len(), 1);
    let other = backend.sqs.create_queue("other", &StringMap::new(), &StringMap::new()).await.unwrap();
    backend.sqs.send_message(&other, send("b")).await.unwrap();
    assert_eq!(backend.sqs.receive_messages(receive(&other, 10, None)).await.unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn an_aborted_long_poll_keeps_to_the_limit() {
    let options = MemoryOptions { orphaned_polls: true, in_flight_limit: 2 };
    let broker = MemoryBroker::with_options("us-east-1", "000000000000", options);
    let backend = broker.backend();
    let url = backend.sqs.create_queue("q", &StringMap::new(), &StringMap::new()).await.unwrap();
    backend.sqs.send_message_batch(&url, ["a", "b", "c", "d"].map(send).to_vec()).await.unwrap();
    let held = backend.sqs.receive_messages(receive(&url, 10, None)).await.unwrap();
    abort_a_long_poll(&backend, &url).await;
    // The aborted poll takes one message, as there is room for one.
    backend.sqs.delete_message_batch(&url, vec![held[0].receipt_handle.clone()]).await.unwrap();
    let stored = broker.queue_messages(&url).unwrap();
    let in_flight: Vec<_> = stored.iter().filter(|m| m.in_flight).map(|m| m.body.as_str()).collect();
    assert_eq!(in_flight, ["b", "c"]);
}

#[tokio::test(start_paused = true)]
async fn the_limit_is_the_quota_of_sqs_unless_a_test_lowers_it() {
    let (broker, backend) = broker();
    assert_eq!((broker.options().in_flight_limit, backend.in_flight_limit), (120_000, 120_000));
    let url = backend.sqs.create_queue("q", &StringMap::new(), &StringMap::new()).await.unwrap();
    for _ in 0..30 {
        backend.sqs.send_message(&url, send("m")).await.unwrap();
    }
    for _ in 0..3 {
        assert_eq!(backend.sqs.receive_messages(receive(&url, 10, None)).await.unwrap().len(), 10);
    }
}
