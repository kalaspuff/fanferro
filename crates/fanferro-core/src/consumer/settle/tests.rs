//! Tests of the settle flush: how failing deletes are retried and reported.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;

use super::*;
use crate::backend::memory::MemoryBroker;
use crate::backend::memory::faults::Fault;
use crate::backend::testing::{DeleteFailure, FailingDeletes};
use crate::backend::{ReceiveRequest, SendRequest, StringMap};
use crate::client::ClientConfig;
use crate::error::AwsErrorKind;

struct Fixture {
    broker: MemoryBroker,
    deletes: Arc<FailingDeletes>,
    context: SettleContext,
}

impl Fixture {
    /// A queue whose deletes fail as listed (one failure per call), settled without linger.
    async fn new(failures: impl IntoIterator<Item = DeleteFailure>) -> Self {
        let broker = MemoryBroker::new("us-east-1", "000000000000");
        let mut backend = broker.backend();
        let deletes = Arc::new(FailingDeletes::new(backend.sqs.clone(), failures));
        backend.sqs = deletes.clone();
        let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
        let queue_url = client.backend().sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
        let context = SettleContext {
            client,
            queue_url,
            metrics: Arc::new(ConsumerMetrics::default()),
            linger: Duration::ZERO,
            retry: RetrySettings { max_attempts: 3, ..RetrySettings::default() },
            backoff: Backoff::new(Duration::from_millis(100), Duration::from_secs(1)),
            give_up: CancellationToken::new(),
        };
        Self { broker, deletes, context }
    }

    /// Sends and receives `count` messages; returns their receipt handles.
    async fn received(&self, count: usize) -> Vec<String> {
        let sqs = &self.context.client.backend().sqs;
        for index in 0..count {
            let request = SendRequest { body: format!("m{index}"), ..SendRequest::default() };
            sqs.send_message(&self.context.queue_url, request).await.unwrap();
        }
        let received = sqs
            .receive_messages(ReceiveRequest {
                queue_url: self.context.queue_url.clone(),
                max_messages: u8::try_from(count).unwrap(),
                wait_time: Duration::ZERO,
                visibility_timeout: Some(Duration::from_secs(60)),
                attempt_id: None,
                repeats: false,
                unanswered: None,
            })
            .await
            .unwrap();
        assert_eq!(received.len(), count);
        received.into_iter().map(|message| message.receipt_handle).collect()
    }

    /// Flushes deletes of `receipt_handles`; returns each one's outcome.
    async fn delete(&self, receipt_handles: Vec<String>) -> Vec<Result<()>> {
        let (commands, replies): (Vec<_>, Vec<_>) = receipt_handles
            .into_iter()
            .map(|receipt_handle| {
                let (sender, receiver) = oneshot::channel();
                (SettleCommand::new(receipt_handle, SettleKind::Delete, Some(Reply::Channel(sender))), receiver)
            })
            .unzip();
        flush(&self.context, commands).await;
        let mut results = Vec::new();
        for reply in replies {
            results.push(reply.await.expect("every command gets a reply"));
        }
        results
    }

    fn stored(&self) -> usize {
        self.broker.queue_messages(&self.context.queue_url).unwrap().len()
    }

    fn calls(&self) -> Vec<usize> {
        self.deletes.calls.lock().clone()
    }
}

fn kind(result: &Result<()>) -> AwsErrorKind {
    result.as_ref().unwrap_err().aws().expect("an AWS error").kind
}

#[tokio::test(start_paused = true)]
async fn a_failed_delete_call_is_retried() {
    // Also when it may have been applied (a 5xx): deleting twice changes nothing.
    for failure in [DeleteFailure::Throttled, DeleteFailure::Unavailable] {
        let fx = Fixture::new([failure]).await;
        let handles = fx.received(3).await;
        let results = fx.delete(handles).await;
        assert!(results.iter().all(Result::is_ok), "{failure:?}: {results:?}");
        assert_eq!(fx.calls(), [3, 3]);
        assert_eq!(fx.stored(), 0);
        assert_eq!(fx.context.metrics.delete_requests.get(), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn failed_entries_are_retried_when_retrying_may_help() {
    let fx = Fixture::new([DeleteFailure::Internal, DeleteFailure::Internal]).await;
    let handles = fx.received(2).await;
    let results = fx.delete(handles).await;
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    assert_eq!(fx.calls(), [2, 2, 2]);
    assert_eq!(fx.stored(), 0);
}

#[tokio::test(start_paused = true)]
async fn retries_end_after_the_last_attempt() {
    for failure in [DeleteFailure::Throttled, DeleteFailure::Internal] {
        let fx = Fixture::new([failure; 3]).await;
        let handles = fx.received(2).await;
        let results = fx.delete(handles).await;
        let expected =
            if failure == DeleteFailure::Throttled { AwsErrorKind::Throttling } else { AwsErrorKind::Transient };
        assert!(results.iter().all(|result| kind(result) == expected), "{results:?}");
        assert_eq!(fx.calls(), [2, 2, 2], "{failure:?}");
        assert_eq!(fx.stored(), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn failures_retrying_cannot_fix_are_reported_at_once() {
    let fx = Fixture::new([DeleteFailure::InvalidReceipt]).await;
    let handles = fx.received(2).await;
    let results = fx.delete(handles).await;
    assert!(results.iter().all(|result| kind(result) == AwsErrorKind::ReceiptHandleInvalid), "{results:?}");
    assert_eq!(fx.calls(), [2]);

    let fx = Fixture::new([DeleteFailure::Denied]).await;
    let handles = fx.received(2).await;
    let results = fx.delete(handles).await;
    assert!(results.iter().all(|result| kind(result) == AwsErrorKind::AccessDenied), "{results:?}");
    assert_eq!(fx.calls(), [2]);
    assert_eq!(fx.stored(), 2);
}

/// Queues a delete of `receipt_handle`; returns the receiver of its outcome.
fn queue_delete(
    queue: &SettleQueue,
    receipt_handle: String,
    configure: impl FnOnce(&mut SettleCommand),
) -> oneshot::Receiver<Result<()>> {
    let (sender, receiver) = oneshot::channel();
    let mut command = SettleCommand::new(receipt_handle, SettleKind::Delete, Some(Reply::Channel(sender)));
    configure(&mut command);
    assert!(queue.push(command).is_ok());
    receiver
}

#[tokio::test(start_paused = true)]
async fn settlements_that_cannot_wait_are_sent_before_the_linger_ends() {
    let mut fx = Fixture::new([]).await;
    fx.context.linger = Duration::from_secs(10);
    let handles = fx.received(4).await;
    let more = fx.received(10).await;
    let Fixture { context, .. } = fx;
    let queue = Arc::new(SettleQueue::default());
    let settling = tokio::spawn(settle_loop(context, queue.clone()));
    let soon = Duration::from_secs(1);

    // Two handlers wait for a settlement each: the second awaited one completes the batch.
    let first = queue_delete(&queue, handles[0].clone(), |command| {
        command.awaited = true;
        command.waiting_handlers = Some(2);
    });
    tokio::task::yield_now().await;
    let second = queue_delete(&queue, handles[1].clone(), |command| command.awaited = true);
    let sent = tokio::time::timeout(soon, async { (first.await, second.await) }).await;
    let (first, second) = sent.expect("the batch is sent once both awaited settlements are queued");
    assert!(first.unwrap().is_ok() && second.unwrap().is_ok());

    // An urgent settlement sends what lingers.
    let lingering = queue_delete(&queue, handles[2].clone(), |_| {});
    tokio::task::yield_now().await;
    let urgent = queue_delete(&queue, handles[3].clone(), |command| command.urgent = true);
    let sent = tokio::time::timeout(soon, async { (lingering.await, urgent.await) }).await;
    let (lingering, urgent) = sent.expect("an urgent settlement does not wait for the linger");
    assert!(lingering.unwrap().is_ok() && urgent.unwrap().is_ok());

    // A full batch is sent at once, however the loop saw the settlements before it.
    let mut replies = Vec::new();
    for handle in more {
        replies.push(queue_delete(&queue, handle, |_| {}));
        tokio::task::yield_now().await;
    }
    let sent = tokio::time::timeout(soon, futures::future::join_all(replies)).await;
    assert!(sent.expect("a full batch does not wait for the linger").into_iter().all(|reply| reply.is_ok()));

    queue.close();
    settling.await.unwrap();
}

#[test]
fn failed_entries_the_sender_did_not_cause_are_retryable() {
    let entry = |code: &str, sender_fault| BatchEntryError { code: code.into(), message: None, sender_fault };
    assert!(entry_error("DeleteMessageBatch", &entry("SomethingNew", false)).is_retryable());
    assert!(!entry_error("DeleteMessageBatch", &entry("SomethingNew", true)).is_retryable());
    assert!(!entry_error("DeleteMessageBatch", &entry("ReceiptHandleIsInvalid", true)).is_retryable());
}

#[tokio::test(start_paused = true)]
async fn a_throttled_visibility_change_is_sent_again() {
    // Throttling says for sure that SQS did not apply the call (unlike a 5xx or a timeout).
    let fx = Fixture::new([]).await;
    let handles = fx.received(1).await;
    let Fixture { mut context, .. } = fx;
    let mut backend = context.client.backend().clone();
    let throttled = Arc::new(
        crate::backend::testing::FailingVisibility::new(backend.sqs.clone())
            .with_error(AwsErrorKind::Throttling, "ThrottlingException")
            // One call, not a time span: the retries' backoff is jittered, so a span could cover them all.
            .failing_calls(1),
    );
    backend.sqs = throttled.clone();
    context.client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    let (sender, receiver) = oneshot::channel();
    let command =
        SettleCommand::new(handles[0].clone(), SettleKind::Visibility(Duration::ZERO), Some(Reply::Channel(sender)));
    flush(&context, vec![command]).await;
    assert!(receiver.await.unwrap().is_ok(), "the release was sent again after the throttling");
    assert_eq!(throttled.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn a_throttled_visibility_change_is_not_sent_again_once_another_consumer_may_hold_the_message() {
    let fx = Fixture::new([]).await;
    let handles = fx.received(2).await;
    let Fixture { mut context, .. } = fx;
    let mut backend = context.client.backend().clone();
    let throttled = Arc::new(
        crate::backend::testing::FailingVisibility::new(backend.sqs.clone())
            .with_error(AwsErrorKind::Throttling, "ThrottlingException")
            .failing_calls(1),
    );
    backend.sqs = throttled.clone();
    context.client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    // The visibility of the first runs out before the second try, that of the other later. An extension goes on: its
    // message is held, whatever the clock says.
    let change = |handle: usize, kind, visible_for| {
        let (sender, receiver) = oneshot::channel();
        let mut command = SettleCommand::new(handles[handle].clone(), kind, Some(Reply::Channel(sender)));
        command.visible_until = Some(Instant::now() + visible_for);
        (command, receiver)
    };
    let release = SettleKind::Visibility(Duration::ZERO);
    let (late, late_result) = change(0, release, Duration::from_nanos(1));
    let (in_time, in_time_result) = change(1, release, Duration::from_secs(3600));
    let (extension, extension_result) = change(0, SettleKind::Extend(Duration::from_secs(30)), Duration::ZERO);
    flush(&context, vec![late, in_time, extension]).await;
    let error = late_result.await.unwrap().unwrap_err();
    assert!(matches!(&error, Error::Lease(text) if text.contains("ThrottlingException")), "{error:?}");
    in_time_result.await.unwrap().unwrap();
    extension_result.await.unwrap().unwrap();
    assert_eq!(throttled.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn a_visibility_change_refused_for_the_clock_is_sent_again() {
    // The host's clock was set, or it slept: AWS refuses the first call after that unread, and the SDK, which makes
    // only one of visibility changes, learns the time from the answer.
    let fx = Fixture::new([]).await;
    let handles = fx.received(1).await;
    let refusal = Fault {
        message: Some("Signature expired: 20260101T000000Z is now earlier than 20260101T000500Z".into()),
        times: Some(1),
        ..Fault::new("sqs:ChangeMessageVisibility", "InvalidSignatureException")
    };
    fx.broker.fail(refusal).unwrap();
    let (sender, receiver) = oneshot::channel();
    let command =
        SettleCommand::new(handles[0].clone(), SettleKind::Visibility(Duration::ZERO), Some(Reply::Channel(sender)));
    flush(&fx.context, vec![command]).await;
    receiver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_visibility_change_whose_entry_may_have_been_applied_is_not_sent_again() {
    // SQS failed over the entry, or its answer lacks it: the message may be visible, and another consumer's by now.
    for code in ["InternalError", "MissingBatchResult"] {
        let fx = Fixture::new([]).await;
        let handles = fx.received(2).await;
        let Fixture { mut context, .. } = fx;
        let mut backend = context.client.backend().clone();
        let failing = Arc::new(
            crate::backend::testing::FailingVisibility::new(backend.sqs.clone())
                .with_error(AwsErrorKind::Transient, code)
                .failing_entries()
                .failing_calls(1),
        );
        backend.sqs = failing.clone();
        context.client = Client::with_backend(backend, ClientConfig::default()).unwrap();
        let mut outcomes = Vec::new();
        let kinds = [SettleKind::Visibility(Duration::ZERO), SettleKind::Extend(Duration::from_secs(30))];
        let commands = handles.into_iter().zip(kinds).map(|(handle, kind)| {
            let (sender, receiver) = oneshot::channel();
            outcomes.push(receiver);
            SettleCommand::new(handle, kind, Some(Reply::Channel(sender)))
        });
        let commands = commands.collect();
        flush(&context, commands).await;
        assert!(outcomes.remove(0).await.unwrap().is_err(), "{code}: the release");
        assert!(outcomes.remove(0).await.unwrap().is_ok(), "{code}: the extension, which nobody else can suffer from");
        assert_eq!(failing.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn a_refused_extension_is_not_sent_again() {
    let fx = Fixture::new([]).await;
    let handles = fx.received(1).await;
    let Fixture { mut context, .. } = fx;
    let mut backend = context.client.backend().clone();
    let denied = Arc::new(crate::backend::testing::FailingVisibility::new(backend.sqs.clone()));
    backend.sqs = denied.clone();
    context.client = Client::with_backend(backend, ClientConfig::default()).unwrap();
    // Without jitter the second call comes 100 ms later, after the throttling ended.
    context.backoff.jitter = false;
    let (sender, receiver) = oneshot::channel();
    let command = SettleCommand::new(
        handles[0].clone(),
        SettleKind::Extend(Duration::from_secs(30)),
        Some(Reply::Channel(sender)),
    );
    flush(&context, vec![command]).await;
    assert_eq!(kind(&receiver.await.unwrap()), AwsErrorKind::AccessDenied);
    assert_eq!(denied.calls.load(std::sync::atomic::Ordering::SeqCst), 1, "access denied is final");
}
