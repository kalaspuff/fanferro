//! Test helpers for backends (compiled for tests only).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;

use bytes::Bytes;

use super::{
    BatchEntryError, BatchResult, ObjectStoreApi, PublishOutput, PublishRequest, PutOptions, ReceiveRequest,
    ReceivedMessage, SendOutput, SendRequest, SnsApi, SqsApi, StringMap, SubscriptionInfo, VisibilityChange,
};
use crate::error::{AwsError, AwsErrorKind, Result};

/// Calls in progress, and the most there were at once.
#[derive(Debug, Default)]
pub(crate) struct Overlap {
    active: AtomicUsize,
    peak: AtomicUsize,
    next_delay: parking_lot::Mutex<Option<Duration>>,
}

impl Overlap {
    /// The most calls that were in progress at once (reset to zero).
    pub(crate) fn take_peak(&self) -> usize {
        self.peak.swap(0, Ordering::SeqCst)
    }

    /// Makes the next call take `delay` instead of the usual delay (a stuck connection, a large upload).
    pub(crate) fn delay_next(&self, delay: Duration) {
        *self.next_delay.lock() = Some(delay);
    }

    async fn around<T>(&self, delay: Duration, call: impl Future<Output = T>) -> T {
        let delay = self.next_delay.lock().take().unwrap_or(delay);
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        tokio::time::sleep(delay).await;
        let result = call.await;
        self.active.fetch_sub(1, Ordering::SeqCst);
        result
    }
}

/// S3 whose uploads take `delay` each (and that records their overlap).
#[derive(Debug)]
pub(crate) struct SlowUploads {
    inner: Arc<dyn ObjectStoreApi>,
    delay: Duration,
    /// `PutObject` calls.
    pub(crate) puts: Overlap,
}

impl SlowUploads {
    pub(crate) fn new(inner: Arc<dyn ObjectStoreApi>, delay: Duration) -> Self {
        Self { inner, delay, puts: Overlap::default() }
    }
}

#[async_trait]
impl ObjectStoreApi for SlowUploads {
    async fn put_object(
        &self,
        bucket: &str,
        key: &str,
        data: Bytes,
        options: &PutOptions,
        owner: Option<&str>,
    ) -> Result<()> {
        self.puts.around(self.delay, self.inner.put_object(bucket, key, data, options, owner)).await
    }
    async fn get_object(&self, bucket: &str, key: &str, max_bytes: usize, owner: Option<&str>) -> Result<Bytes> {
        self.inner.get_object(bucket, key, max_bytes, owner).await
    }
    async fn delete_object(&self, bucket: &str, key: &str, owner: Option<&str>) -> Result<()> {
        self.inner.delete_object(bucket, key, owner).await
    }
    async fn presign_get(&self, bucket: &str, key: &str, ttl: Duration) -> Result<String> {
        self.inner.presign_get(bucket, key, ttl).await
    }
    async fn bucket_exists(&self, bucket: &str, owner: Option<&str>) -> Result<bool> {
        self.inner.bucket_exists(bucket, owner).await
    }
    async fn create_bucket(&self, bucket: &str) -> Result<()> {
        self.inner.create_bucket(bucket).await
    }
}

/// S3 whose downloads take `delay` each (a large payload over a slow link).
#[derive(Debug)]
pub(crate) struct SlowDownloads {
    inner: Arc<dyn ObjectStoreApi>,
    delay: Duration,
    /// `GetObject` calls.
    pub(crate) gets: Overlap,
}

impl SlowDownloads {
    pub(crate) fn new(inner: Arc<dyn ObjectStoreApi>, delay: Duration) -> Self {
        Self { inner, delay, gets: Overlap::default() }
    }
}

#[async_trait]
impl ObjectStoreApi for SlowDownloads {
    async fn put_object(
        &self,
        bucket: &str,
        key: &str,
        data: Bytes,
        options: &PutOptions,
        owner: Option<&str>,
    ) -> Result<()> {
        self.inner.put_object(bucket, key, data, options, owner).await
    }
    async fn get_object(&self, bucket: &str, key: &str, max_bytes: usize, owner: Option<&str>) -> Result<Bytes> {
        self.gets.around(self.delay, self.inner.get_object(bucket, key, max_bytes, owner)).await
    }
    async fn delete_object(&self, bucket: &str, key: &str, owner: Option<&str>) -> Result<()> {
        self.inner.delete_object(bucket, key, owner).await
    }
    async fn presign_get(&self, bucket: &str, key: &str, ttl: Duration) -> Result<String> {
        self.inner.presign_get(bucket, key, ttl).await
    }
    async fn bucket_exists(&self, bucket: &str, owner: Option<&str>) -> Result<bool> {
        self.inner.bucket_exists(bucket, owner).await
    }
    async fn create_bucket(&self, bucket: &str) -> Result<()> {
        self.inner.create_bucket(bucket).await
    }
}

/// SQS whose first `stuck` visibility changes never complete (a connection that stopped
/// answering), or complete only after a delay (a slow connection: the change still applies).
#[derive(Debug)]
pub(crate) struct StuckVisibility {
    inner: Arc<dyn SqsApi>,
    stuck: parking_lot::Mutex<usize>,
    delay: Option<Duration>,
    /// Stuck or slow calls that started.
    pub(crate) started: std::sync::atomic::AtomicUsize,
}

impl StuckVisibility {
    pub(crate) fn new(inner: Arc<dyn SqsApi>, stuck: usize) -> Self {
        Self { inner, stuck: parking_lot::Mutex::new(stuck), delay: None, started: Default::default() }
    }

    /// The first `slow` visibility changes take `delay` before they reach `inner`.
    pub(crate) fn slow(inner: Arc<dyn SqsApi>, slow: usize, delay: Duration) -> Self {
        Self { delay: Some(delay), ..Self::new(inner, slow) }
    }
}

#[async_trait]
impl SqsApi for StuckVisibility {
    async fn send_message(&self, queue_url: &str, request: SendRequest) -> Result<SendOutput> {
        self.inner.send_message(queue_url, request).await
    }
    async fn send_message_batch(&self, queue_url: &str, entries: Vec<SendRequest>) -> Result<BatchResult<SendOutput>> {
        self.inner.send_message_batch(queue_url, entries).await
    }
    async fn receive_messages(&self, request: ReceiveRequest) -> Result<Vec<ReceivedMessage>> {
        self.inner.receive_messages(request).await
    }
    async fn delete_message_batch(&self, queue_url: &str, receipt_handles: Vec<String>) -> Result<BatchResult<()>> {
        self.inner.delete_message_batch(queue_url, receipt_handles).await
    }
    async fn change_visibility_batch(
        &self,
        queue_url: &str,
        entries: Vec<VisibilityChange>,
    ) -> Result<BatchResult<()>> {
        let stuck = {
            let mut stuck = self.stuck.lock();
            *stuck > 0 && {
                *stuck -= 1;
                true
            }
        };
        if stuck {
            self.started.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            match self.delay {
                Some(delay) => tokio::time::sleep(delay).await,
                None => std::future::pending::<()>().await,
            }
        }
        self.inner.change_visibility_batch(queue_url, entries).await
    }
    async fn get_queue_url(&self, name: &str, owner_account_id: Option<&str>) -> Result<String> {
        self.inner.get_queue_url(name, owner_account_id).await
    }
    async fn get_queue_attributes(&self, queue_url: &str) -> Result<StringMap> {
        self.inner.get_queue_attributes(queue_url).await
    }
    async fn create_queue(&self, name: &str, attributes: &StringMap, tags: &StringMap) -> Result<String> {
        self.inner.create_queue(name, attributes, tags).await
    }
    async fn set_queue_attributes(&self, queue_url: &str, attributes: &StringMap) -> Result<()> {
        self.inner.set_queue_attributes(queue_url, attributes).await
    }
    async fn list_queue_tags(&self, queue_url: &str) -> Result<StringMap> {
        self.inner.list_queue_tags(queue_url).await
    }
    async fn tag_queue(&self, queue_url: &str, tags: &StringMap) -> Result<()> {
        self.inner.tag_queue(queue_url, tags).await
    }
    async fn delete_queue(&self, queue_url: &str) -> Result<()> {
        self.inner.delete_queue(queue_url).await
    }
    async fn purge_queue(&self, queue_url: &str) -> Result<()> {
        self.inner.purge_queue(queue_url).await
    }
}

/// SQS whose receives take `delay` (a network round trip) before they reach `inner`, and that
/// records their overlap.
#[derive(Debug)]
pub(crate) struct SlowReceives {
    inner: Arc<dyn SqsApi>,
    delay: Duration,
    /// `ReceiveMessage` calls.
    pub(crate) receives: Overlap,
}

impl SlowReceives {
    pub(crate) fn new(inner: Arc<dyn SqsApi>, delay: Duration) -> Self {
        Self { inner, delay, receives: Overlap::default() }
    }
}

impl Overlap {
    /// Calls in progress now.
    pub(crate) fn active(&self) -> usize {
        self.active.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl SqsApi for SlowReceives {
    async fn send_message(&self, queue_url: &str, request: SendRequest) -> Result<SendOutput> {
        self.inner.send_message(queue_url, request).await
    }
    async fn send_message_batch(&self, queue_url: &str, entries: Vec<SendRequest>) -> Result<BatchResult<SendOutput>> {
        self.inner.send_message_batch(queue_url, entries).await
    }
    async fn receive_messages(&self, request: ReceiveRequest) -> Result<Vec<ReceivedMessage>> {
        self.receives.around(self.delay, self.inner.receive_messages(request)).await
    }
    async fn delete_message_batch(&self, queue_url: &str, receipt_handles: Vec<String>) -> Result<BatchResult<()>> {
        self.inner.delete_message_batch(queue_url, receipt_handles).await
    }
    async fn change_visibility_batch(
        &self,
        queue_url: &str,
        entries: Vec<VisibilityChange>,
    ) -> Result<BatchResult<()>> {
        self.inner.change_visibility_batch(queue_url, entries).await
    }
    async fn get_queue_url(&self, name: &str, owner_account_id: Option<&str>) -> Result<String> {
        self.inner.get_queue_url(name, owner_account_id).await
    }
    async fn get_queue_attributes(&self, queue_url: &str) -> Result<StringMap> {
        self.inner.get_queue_attributes(queue_url).await
    }
    async fn create_queue(&self, name: &str, attributes: &StringMap, tags: &StringMap) -> Result<String> {
        self.inner.create_queue(name, attributes, tags).await
    }
    async fn set_queue_attributes(&self, queue_url: &str, attributes: &StringMap) -> Result<()> {
        self.inner.set_queue_attributes(queue_url, attributes).await
    }
    async fn list_queue_tags(&self, queue_url: &str) -> Result<StringMap> {
        self.inner.list_queue_tags(queue_url).await
    }
    async fn tag_queue(&self, queue_url: &str, tags: &StringMap) -> Result<()> {
        self.inner.tag_queue(queue_url, tags).await
    }
    async fn delete_queue(&self, queue_url: &str) -> Result<()> {
        self.inner.delete_queue(queue_url).await
    }
    async fn purge_queue(&self, queue_url: &str) -> Result<()> {
        self.inner.purge_queue(queue_url).await
    }
}

/// How a [`ThrottledBatches`] or [`ThrottledPublishBatches`] call fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BatchFailure {
    /// The whole call fails with a throttling error (as after the SDK's own retries).
    Call,
    /// The call succeeds, but the service reports every entry as failed with a retryable
    /// `InternalError`.
    Entries,
}

fn failed_entries<T>(count: usize) -> BatchResult<T> {
    (0..count)
        .map(|_| {
            Err(BatchEntryError {
                code: "InternalError".into(),
                message: Some("internal error".into()),
                sender_fault: false,
            })
        })
        .collect()
}

/// SQS whose first `failures` batch sends fail with a retryable error (`failure`), and that counts
/// the batch sends it was asked for.
#[derive(Debug)]
pub(crate) struct ThrottledBatches {
    inner: Arc<dyn SqsApi>,
    failure: BatchFailure,
    failures: parking_lot::Mutex<usize>,
    /// `SendMessageBatch` calls made, failed ones included.
    pub(crate) calls: parking_lot::Mutex<usize>,
}

impl ThrottledBatches {
    pub(crate) fn new(inner: Arc<dyn SqsApi>, failure: BatchFailure, failures: usize) -> Self {
        Self { inner, failure, failures: parking_lot::Mutex::new(failures), calls: parking_lot::Mutex::new(0) }
    }

    fn take_failure(&self) -> bool {
        let mut failures = self.failures.lock();
        *failures > 0 && {
            *failures -= 1;
            true
        }
    }
}

#[async_trait]
impl SqsApi for ThrottledBatches {
    async fn send_message(&self, queue_url: &str, request: SendRequest) -> Result<SendOutput> {
        self.inner.send_message(queue_url, request).await
    }
    async fn send_message_batch(&self, queue_url: &str, entries: Vec<SendRequest>) -> Result<BatchResult<SendOutput>> {
        *self.calls.lock() += 1;
        if self.take_failure() {
            return match self.failure {
                BatchFailure::Call => {
                    Err(AwsError::new("sqs", "SendMessageBatch", AwsErrorKind::Throttling, "Rate exceeded").into())
                }
                BatchFailure::Entries => Ok(failed_entries(entries.len())),
            };
        }
        self.inner.send_message_batch(queue_url, entries).await
    }
    async fn receive_messages(&self, request: ReceiveRequest) -> Result<Vec<ReceivedMessage>> {
        self.inner.receive_messages(request).await
    }
    async fn delete_message_batch(&self, queue_url: &str, receipt_handles: Vec<String>) -> Result<BatchResult<()>> {
        self.inner.delete_message_batch(queue_url, receipt_handles).await
    }
    async fn change_visibility_batch(
        &self,
        queue_url: &str,
        entries: Vec<VisibilityChange>,
    ) -> Result<BatchResult<()>> {
        self.inner.change_visibility_batch(queue_url, entries).await
    }
    async fn get_queue_url(&self, name: &str, owner_account_id: Option<&str>) -> Result<String> {
        self.inner.get_queue_url(name, owner_account_id).await
    }
    async fn get_queue_attributes(&self, queue_url: &str) -> Result<StringMap> {
        self.inner.get_queue_attributes(queue_url).await
    }
    async fn create_queue(&self, name: &str, attributes: &StringMap, tags: &StringMap) -> Result<String> {
        self.inner.create_queue(name, attributes, tags).await
    }
    async fn set_queue_attributes(&self, queue_url: &str, attributes: &StringMap) -> Result<()> {
        self.inner.set_queue_attributes(queue_url, attributes).await
    }
    async fn list_queue_tags(&self, queue_url: &str) -> Result<StringMap> {
        self.inner.list_queue_tags(queue_url).await
    }
    async fn tag_queue(&self, queue_url: &str, tags: &StringMap) -> Result<()> {
        self.inner.tag_queue(queue_url, tags).await
    }
    async fn delete_queue(&self, queue_url: &str) -> Result<()> {
        self.inner.delete_queue(queue_url).await
    }
    async fn purge_queue(&self, queue_url: &str) -> Result<()> {
        self.inner.purge_queue(queue_url).await
    }
}

/// SQS whose batch sends and batch deletes take `delay` each (and that records their overlap).
#[derive(Debug)]
pub(crate) struct SlowBatches {
    inner: Arc<dyn SqsApi>,
    delay: Duration,
    /// `SendMessageBatch` calls.
    pub(crate) sends: Overlap,
    /// `DeleteMessageBatch` calls.
    pub(crate) deletes: Overlap,
}

impl SlowBatches {
    pub(crate) fn new(inner: Arc<dyn SqsApi>, delay: Duration) -> Self {
        Self { inner, delay, sends: Overlap::default(), deletes: Overlap::default() }
    }
}

#[async_trait]
impl SqsApi for SlowBatches {
    async fn send_message(&self, queue_url: &str, request: SendRequest) -> Result<SendOutput> {
        self.inner.send_message(queue_url, request).await
    }
    async fn send_message_batch(&self, queue_url: &str, entries: Vec<SendRequest>) -> Result<BatchResult<SendOutput>> {
        self.sends.around(self.delay, self.inner.send_message_batch(queue_url, entries)).await
    }
    async fn receive_messages(&self, request: ReceiveRequest) -> Result<Vec<ReceivedMessage>> {
        self.inner.receive_messages(request).await
    }
    async fn delete_message_batch(&self, queue_url: &str, receipt_handles: Vec<String>) -> Result<BatchResult<()>> {
        self.deletes.around(self.delay, self.inner.delete_message_batch(queue_url, receipt_handles)).await
    }
    async fn change_visibility_batch(
        &self,
        queue_url: &str,
        entries: Vec<VisibilityChange>,
    ) -> Result<BatchResult<()>> {
        self.inner.change_visibility_batch(queue_url, entries).await
    }
    async fn get_queue_url(&self, name: &str, owner_account_id: Option<&str>) -> Result<String> {
        self.inner.get_queue_url(name, owner_account_id).await
    }
    async fn get_queue_attributes(&self, queue_url: &str) -> Result<StringMap> {
        self.inner.get_queue_attributes(queue_url).await
    }
    async fn create_queue(&self, name: &str, attributes: &StringMap, tags: &StringMap) -> Result<String> {
        self.inner.create_queue(name, attributes, tags).await
    }
    async fn set_queue_attributes(&self, queue_url: &str, attributes: &StringMap) -> Result<()> {
        self.inner.set_queue_attributes(queue_url, attributes).await
    }
    async fn list_queue_tags(&self, queue_url: &str) -> Result<StringMap> {
        self.inner.list_queue_tags(queue_url).await
    }
    async fn tag_queue(&self, queue_url: &str, tags: &StringMap) -> Result<()> {
        self.inner.tag_queue(queue_url, tags).await
    }
    async fn delete_queue(&self, queue_url: &str) -> Result<()> {
        self.inner.delete_queue(queue_url).await
    }
    async fn purge_queue(&self, queue_url: &str) -> Result<()> {
        self.inner.purge_queue(queue_url).await
    }
}

/// SNS whose first `failures` batch publishes fail with a retryable error (`failure`), and that
/// records the trace header of every `PublishBatch` call that reached `inner`.
#[derive(Debug)]
pub(crate) struct ThrottledPublishBatches {
    inner: Arc<dyn SnsApi>,
    failure: BatchFailure,
    failures: parking_lot::Mutex<usize>,
    /// The trace headers of the entries of each call that reached `inner`.
    pub(crate) calls: parking_lot::Mutex<Vec<Vec<Option<String>>>>,
}

impl ThrottledPublishBatches {
    pub(crate) fn new(inner: Arc<dyn SnsApi>, failure: BatchFailure, failures: usize) -> Self {
        Self { inner, failure, failures: parking_lot::Mutex::new(failures), calls: parking_lot::Mutex::default() }
    }
}

#[async_trait]
impl SnsApi for ThrottledPublishBatches {
    async fn publish(&self, topic_arn: &str, request: PublishRequest) -> Result<PublishOutput> {
        self.inner.publish(topic_arn, request).await
    }
    async fn publish_batch(&self, topic_arn: &str, entries: Vec<PublishRequest>) -> Result<BatchResult<PublishOutput>> {
        let fail = {
            let mut failures = self.failures.lock();
            *failures > 0 && {
                *failures -= 1;
                true
            }
        };
        if fail {
            return match self.failure {
                BatchFailure::Call => {
                    Err(AwsError::new("sns", "PublishBatch", AwsErrorKind::Throttling, "Rate exceeded").into())
                }
                BatchFailure::Entries => Ok(failed_entries(entries.len())),
            };
        }
        self.calls.lock().push(entries.iter().map(|entry| entry.trace_header.clone()).collect());
        self.inner.publish_batch(topic_arn, entries).await
    }
    async fn create_topic(&self, name: &str, attributes: &StringMap, tags: &StringMap) -> Result<String> {
        self.inner.create_topic(name, attributes, tags).await
    }
    async fn get_topic_attributes(&self, topic_arn: &str) -> Result<StringMap> {
        self.inner.get_topic_attributes(topic_arn).await
    }
    async fn set_topic_attribute(&self, topic_arn: &str, name: &str, value: &str) -> Result<()> {
        self.inner.set_topic_attribute(topic_arn, name, value).await
    }
    async fn list_topic_tags(&self, topic_arn: &str) -> Result<StringMap> {
        self.inner.list_topic_tags(topic_arn).await
    }
    async fn tag_topic(&self, topic_arn: &str, tags: &StringMap) -> Result<()> {
        self.inner.tag_topic(topic_arn, tags).await
    }
    async fn delete_topic(&self, topic_arn: &str) -> Result<()> {
        self.inner.delete_topic(topic_arn).await
    }
    async fn subscribe(
        &self,
        topic_arn: &str,
        protocol: &str,
        endpoint: &str,
        attributes: &StringMap,
    ) -> Result<String> {
        self.inner.subscribe(topic_arn, protocol, endpoint, attributes).await
    }
    async fn list_subscriptions_by_topic(&self, topic_arn: &str) -> Result<Vec<SubscriptionInfo>> {
        self.inner.list_subscriptions_by_topic(topic_arn).await
    }
    async fn get_subscription_attributes(&self, subscription_arn: &str) -> Result<StringMap> {
        self.inner.get_subscription_attributes(subscription_arn).await
    }
    async fn set_subscription_attribute(&self, subscription_arn: &str, name: &str, value: &str) -> Result<()> {
        self.inner.set_subscription_attribute(subscription_arn, name, value).await
    }
    async fn unsubscribe(&self, subscription_arn: &str) -> Result<()> {
        self.inner.unsubscribe(subscription_arn).await
    }
    async fn confirm_subscription(&self, topic_arn: &str, token: &str) -> Result<String> {
        self.inner.confirm_subscription(topic_arn, token).await
    }
}

/// Takes one of a number of failures, while some are left.
#[derive(Debug)]
struct Failures(parking_lot::Mutex<usize>);

impl Failures {
    fn new(count: usize) -> Self {
        Self(parking_lot::Mutex::new(count))
    }

    fn take(&self) -> bool {
        let mut left = self.0.lock();
        *left > 0 && {
            *left -= 1;
            true
        }
    }
}

/// SQS whose first `failures` `GetQueueAttributes` and `SetQueueAttributes` calls fail with `error`
/// (by default `NonExistentQueue`, as SQS answers for a queue created a moment earlier); it counts
/// the calls.
#[derive(Debug)]
pub(crate) struct FailingQueueAttributes {
    inner: Arc<dyn SqsApi>,
    failures: Failures,
    error: AwsError,
    /// `GetQueueAttributes` and `SetQueueAttributes` calls, failed ones included.
    pub(crate) calls: AtomicUsize,
}

impl FailingQueueAttributes {
    pub(crate) fn new(inner: Arc<dyn SqsApi>, failures: usize) -> Self {
        let error =
            AwsError::new("sqs", "GetQueueAttributes", AwsErrorKind::NotFound, "The specified queue does not exist.")
                .with_code("AWS.SimpleQueueService.NonExistentQueue");
        Self { inner, failures: Failures::new(failures), error, calls: AtomicUsize::new(0) }
    }

    pub(crate) fn with_error(mut self, kind: AwsErrorKind, code: &str) -> Self {
        self.error = AwsError::new("sqs", "GetQueueAttributes", kind, code).with_code(code);
        self
    }

    fn fail(&self) -> Result<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.failures.take() { Err(self.error.clone().into()) } else { Ok(()) }
    }
}

#[async_trait]
impl SqsApi for FailingQueueAttributes {
    async fn send_message(&self, queue_url: &str, request: SendRequest) -> Result<SendOutput> {
        self.inner.send_message(queue_url, request).await
    }
    async fn send_message_batch(&self, queue_url: &str, entries: Vec<SendRequest>) -> Result<BatchResult<SendOutput>> {
        self.inner.send_message_batch(queue_url, entries).await
    }
    async fn receive_messages(&self, request: ReceiveRequest) -> Result<Vec<ReceivedMessage>> {
        self.inner.receive_messages(request).await
    }
    async fn delete_message_batch(&self, queue_url: &str, receipt_handles: Vec<String>) -> Result<BatchResult<()>> {
        self.inner.delete_message_batch(queue_url, receipt_handles).await
    }
    async fn change_visibility_batch(
        &self,
        queue_url: &str,
        entries: Vec<VisibilityChange>,
    ) -> Result<BatchResult<()>> {
        self.inner.change_visibility_batch(queue_url, entries).await
    }
    async fn get_queue_url(&self, name: &str, owner_account_id: Option<&str>) -> Result<String> {
        self.inner.get_queue_url(name, owner_account_id).await
    }
    async fn get_queue_attributes(&self, queue_url: &str) -> Result<StringMap> {
        self.fail()?;
        self.inner.get_queue_attributes(queue_url).await
    }
    async fn create_queue(&self, name: &str, attributes: &StringMap, tags: &StringMap) -> Result<String> {
        self.inner.create_queue(name, attributes, tags).await
    }
    async fn set_queue_attributes(&self, queue_url: &str, attributes: &StringMap) -> Result<()> {
        self.fail()?;
        self.inner.set_queue_attributes(queue_url, attributes).await
    }
    async fn list_queue_tags(&self, queue_url: &str) -> Result<StringMap> {
        self.inner.list_queue_tags(queue_url).await
    }
    async fn tag_queue(&self, queue_url: &str, tags: &StringMap) -> Result<()> {
        self.inner.tag_queue(queue_url, tags).await
    }
    async fn delete_queue(&self, queue_url: &str) -> Result<()> {
        self.inner.delete_queue(queue_url).await
    }
    async fn purge_queue(&self, queue_url: &str) -> Result<()> {
        self.inner.purge_queue(queue_url).await
    }
}

/// SQS that answers every `ChangeMessageVisibilityBatch` call with `error` (by default access
/// denied, as for a policy without `sqs:ChangeMessageVisibility`), and counts the calls.
#[derive(Debug)]
pub(crate) struct FailingVisibility {
    inner: Arc<dyn SqsApi>,
    error: AwsError,
    /// Calls fail until then (always when not set), and are passed through afterwards.
    until: Option<tokio::time::Instant>,
    /// `ChangeMessageVisibilityBatch` calls.
    pub(crate) calls: AtomicUsize,
}

impl FailingVisibility {
    pub(crate) fn new(inner: Arc<dyn SqsApi>) -> Self {
        let error = AwsError::new(
            "sqs",
            "ChangeMessageVisibilityBatch",
            AwsErrorKind::AccessDenied,
            "User is not authorized to perform: sqs:changemessagevisibility",
        )
        .with_code("AccessDenied");
        Self { inner, error, until: None, calls: AtomicUsize::new(0) }
    }

    pub(crate) fn with_error(mut self, kind: AwsErrorKind, code: &str) -> Self {
        self.error = AwsError::new("sqs", "ChangeMessageVisibilityBatch", kind, code).with_code(code);
        self
    }

    /// Fails the calls made until `until` only (an outage that ends).
    pub(crate) fn until(mut self, until: tokio::time::Instant) -> Self {
        self.until = Some(until);
        self
    }
}

#[async_trait]
impl SqsApi for FailingVisibility {
    async fn send_message(&self, queue_url: &str, request: SendRequest) -> Result<SendOutput> {
        self.inner.send_message(queue_url, request).await
    }
    async fn send_message_batch(&self, queue_url: &str, entries: Vec<SendRequest>) -> Result<BatchResult<SendOutput>> {
        self.inner.send_message_batch(queue_url, entries).await
    }
    async fn receive_messages(&self, request: ReceiveRequest) -> Result<Vec<ReceivedMessage>> {
        self.inner.receive_messages(request).await
    }
    async fn delete_message_batch(&self, queue_url: &str, receipt_handles: Vec<String>) -> Result<BatchResult<()>> {
        self.inner.delete_message_batch(queue_url, receipt_handles).await
    }
    async fn change_visibility_batch(
        &self,
        queue_url: &str,
        entries: Vec<VisibilityChange>,
    ) -> Result<BatchResult<()>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.until.is_some_and(|until| tokio::time::Instant::now() >= until) {
            return self.inner.change_visibility_batch(queue_url, entries).await;
        }
        Err(self.error.clone().into())
    }
    async fn get_queue_url(&self, name: &str, owner_account_id: Option<&str>) -> Result<String> {
        self.inner.get_queue_url(name, owner_account_id).await
    }
    async fn get_queue_attributes(&self, queue_url: &str) -> Result<StringMap> {
        self.inner.get_queue_attributes(queue_url).await
    }
    async fn create_queue(&self, name: &str, attributes: &StringMap, tags: &StringMap) -> Result<String> {
        self.inner.create_queue(name, attributes, tags).await
    }
    async fn set_queue_attributes(&self, queue_url: &str, attributes: &StringMap) -> Result<()> {
        self.inner.set_queue_attributes(queue_url, attributes).await
    }
    async fn list_queue_tags(&self, queue_url: &str) -> Result<StringMap> {
        self.inner.list_queue_tags(queue_url).await
    }
    async fn tag_queue(&self, queue_url: &str, tags: &StringMap) -> Result<()> {
        self.inner.tag_queue(queue_url, tags).await
    }
    async fn delete_queue(&self, queue_url: &str) -> Result<()> {
        self.inner.delete_queue(queue_url).await
    }
    async fn purge_queue(&self, queue_url: &str) -> Result<()> {
        self.inner.purge_queue(queue_url).await
    }
}

/// SNS whose first `failures` `ListSubscriptionsByTopic` calls are throttled (after the SDK's own
/// retries), as when many subscriptions of a topic are provisioned at once.
#[derive(Debug)]
pub(crate) struct ThrottledSubscriptionLookups {
    inner: Arc<dyn SnsApi>,
    failures: Failures,
}

impl ThrottledSubscriptionLookups {
    pub(crate) fn new(inner: Arc<dyn SnsApi>, failures: usize) -> Self {
        Self { inner, failures: Failures::new(failures) }
    }
}

#[async_trait]
impl SnsApi for ThrottledSubscriptionLookups {
    async fn publish(&self, topic_arn: &str, request: PublishRequest) -> Result<PublishOutput> {
        self.inner.publish(topic_arn, request).await
    }
    async fn publish_batch(&self, topic_arn: &str, entries: Vec<PublishRequest>) -> Result<BatchResult<PublishOutput>> {
        self.inner.publish_batch(topic_arn, entries).await
    }
    async fn create_topic(&self, name: &str, attributes: &StringMap, tags: &StringMap) -> Result<String> {
        self.inner.create_topic(name, attributes, tags).await
    }
    async fn get_topic_attributes(&self, topic_arn: &str) -> Result<StringMap> {
        self.inner.get_topic_attributes(topic_arn).await
    }
    async fn set_topic_attribute(&self, topic_arn: &str, name: &str, value: &str) -> Result<()> {
        self.inner.set_topic_attribute(topic_arn, name, value).await
    }
    async fn list_topic_tags(&self, topic_arn: &str) -> Result<StringMap> {
        self.inner.list_topic_tags(topic_arn).await
    }
    async fn tag_topic(&self, topic_arn: &str, tags: &StringMap) -> Result<()> {
        self.inner.tag_topic(topic_arn, tags).await
    }
    async fn delete_topic(&self, topic_arn: &str) -> Result<()> {
        self.inner.delete_topic(topic_arn).await
    }
    async fn subscribe(
        &self,
        topic_arn: &str,
        protocol: &str,
        endpoint: &str,
        attributes: &StringMap,
    ) -> Result<String> {
        self.inner.subscribe(topic_arn, protocol, endpoint, attributes).await
    }
    async fn list_subscriptions_by_topic(&self, topic_arn: &str) -> Result<Vec<SubscriptionInfo>> {
        if self.failures.take() {
            return Err(AwsError::new("sns", "ListSubscriptionsByTopic", AwsErrorKind::Throttling, "Rate exceeded")
                .with_code("Throttling")
                .into());
        }
        self.inner.list_subscriptions_by_topic(topic_arn).await
    }
    async fn get_subscription_attributes(&self, subscription_arn: &str) -> Result<StringMap> {
        self.inner.get_subscription_attributes(subscription_arn).await
    }
    async fn set_subscription_attribute(&self, subscription_arn: &str, name: &str, value: &str) -> Result<()> {
        self.inner.set_subscription_attribute(subscription_arn, name, value).await
    }
    async fn unsubscribe(&self, subscription_arn: &str) -> Result<()> {
        self.inner.unsubscribe(subscription_arn).await
    }
    async fn confirm_subscription(&self, topic_arn: &str, token: &str) -> Result<String> {
        self.inner.confirm_subscription(topic_arn, token).await
    }
}

/// SQS whose `DeleteMessageBatch` and `SendMessage` calls take `delay` each (a slow link, or the
/// SDK retrying), and that counts them. By default a call reaches `inner` after the delay; with
/// [`SlowSettlements::answering_late`] it applies at once and only its answer is late.
#[derive(Debug)]
pub(crate) struct SlowSettlements {
    inner: Arc<dyn SqsApi>,
    delay: Duration,
    answer_late: bool,
    /// `DeleteMessageBatch` calls.
    pub(crate) deletes: AtomicUsize,
    /// `SendMessage` calls.
    pub(crate) sends: AtomicUsize,
}

impl SlowSettlements {
    pub(crate) fn new(inner: Arc<dyn SqsApi>, delay: Duration) -> Self {
        Self { inner, delay, answer_late: false, deletes: AtomicUsize::new(0), sends: AtomicUsize::new(0) }
    }

    /// Applies the calls at once and answers them after the delay.
    pub(crate) fn answering_late(mut self) -> Self {
        self.answer_late = true;
        self
    }

    async fn slow<T>(&self, call: impl Future<Output = T>) -> T {
        if self.answer_late {
            let result = call.await;
            tokio::time::sleep(self.delay).await;
            result
        } else {
            tokio::time::sleep(self.delay).await;
            call.await
        }
    }
}

#[async_trait]
impl SqsApi for SlowSettlements {
    async fn send_message(&self, queue_url: &str, request: SendRequest) -> Result<SendOutput> {
        self.sends.fetch_add(1, Ordering::SeqCst);
        self.slow(self.inner.send_message(queue_url, request)).await
    }
    async fn send_message_batch(&self, queue_url: &str, entries: Vec<SendRequest>) -> Result<BatchResult<SendOutput>> {
        self.inner.send_message_batch(queue_url, entries).await
    }
    async fn receive_messages(&self, request: ReceiveRequest) -> Result<Vec<ReceivedMessage>> {
        self.inner.receive_messages(request).await
    }
    async fn delete_message_batch(&self, queue_url: &str, receipt_handles: Vec<String>) -> Result<BatchResult<()>> {
        self.deletes.fetch_add(1, Ordering::SeqCst);
        self.slow(self.inner.delete_message_batch(queue_url, receipt_handles)).await
    }
    async fn change_visibility_batch(
        &self,
        queue_url: &str,
        entries: Vec<VisibilityChange>,
    ) -> Result<BatchResult<()>> {
        self.inner.change_visibility_batch(queue_url, entries).await
    }
    async fn get_queue_url(&self, name: &str, owner_account_id: Option<&str>) -> Result<String> {
        self.inner.get_queue_url(name, owner_account_id).await
    }
    async fn get_queue_attributes(&self, queue_url: &str) -> Result<StringMap> {
        self.inner.get_queue_attributes(queue_url).await
    }
    async fn create_queue(&self, name: &str, attributes: &StringMap, tags: &StringMap) -> Result<String> {
        self.inner.create_queue(name, attributes, tags).await
    }
    async fn set_queue_attributes(&self, queue_url: &str, attributes: &StringMap) -> Result<()> {
        self.inner.set_queue_attributes(queue_url, attributes).await
    }
    async fn list_queue_tags(&self, queue_url: &str) -> Result<StringMap> {
        self.inner.list_queue_tags(queue_url).await
    }
    async fn tag_queue(&self, queue_url: &str, tags: &StringMap) -> Result<()> {
        self.inner.tag_queue(queue_url, tags).await
    }
    async fn delete_queue(&self, queue_url: &str) -> Result<()> {
        self.inner.delete_queue(queue_url).await
    }
    async fn purge_queue(&self, queue_url: &str) -> Result<()> {
        self.inner.purge_queue(queue_url).await
    }
}

/// How a [`FailingDeletes`] call fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeleteFailure {
    /// The whole call is throttled (retryable).
    Throttled,
    /// The whole call is refused (access denied: not retryable).
    Denied,
    /// Every entry fails with a retryable `InternalError`.
    Internal,
    /// Every entry fails with `ReceiptHandleIsInvalid` (not retryable).
    InvalidReceipt,
}

/// SQS whose `DeleteMessageBatch` calls fail as listed, one failure per call in order (the calls
/// after them reach `inner`), and that counts the calls and the entries they carried.
#[derive(Debug)]
pub(crate) struct FailingDeletes {
    inner: Arc<dyn SqsApi>,
    failures: parking_lot::Mutex<std::collections::VecDeque<DeleteFailure>>,
    /// The number of entries of each `DeleteMessageBatch` call, in order.
    pub(crate) calls: parking_lot::Mutex<Vec<usize>>,
}

impl FailingDeletes {
    pub(crate) fn new(inner: Arc<dyn SqsApi>, failures: impl IntoIterator<Item = DeleteFailure>) -> Self {
        Self {
            inner,
            failures: parking_lot::Mutex::new(failures.into_iter().collect()),
            calls: parking_lot::Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl SqsApi for FailingDeletes {
    async fn send_message(&self, queue_url: &str, request: SendRequest) -> Result<SendOutput> {
        self.inner.send_message(queue_url, request).await
    }
    async fn send_message_batch(&self, queue_url: &str, entries: Vec<SendRequest>) -> Result<BatchResult<SendOutput>> {
        self.inner.send_message_batch(queue_url, entries).await
    }
    async fn receive_messages(&self, request: ReceiveRequest) -> Result<Vec<ReceivedMessage>> {
        self.inner.receive_messages(request).await
    }
    async fn delete_message_batch(&self, queue_url: &str, receipt_handles: Vec<String>) -> Result<BatchResult<()>> {
        self.calls.lock().push(receipt_handles.len());
        let failure = self.failures.lock().pop_front();
        let entries = |code: &str, message: &str, sender_fault: bool| -> BatchResult<()> {
            receipt_handles
                .iter()
                .map(|_| Err(BatchEntryError { code: code.into(), message: Some(message.into()), sender_fault }))
                .collect()
        };
        match failure {
            None => self.inner.delete_message_batch(queue_url, receipt_handles).await,
            Some(DeleteFailure::Throttled) => {
                Err(AwsError::new("sqs", "DeleteMessageBatch", AwsErrorKind::Throttling, "Rate exceeded").into())
            }
            Some(DeleteFailure::Denied) => Err(AwsError::new(
                "sqs",
                "DeleteMessageBatch",
                AwsErrorKind::AccessDenied,
                "User is not authorized to perform: sqs:deletemessage",
            )
            .with_code("AccessDenied")
            .into()),
            Some(DeleteFailure::Internal) => Ok(entries("InternalError", "internal error", false)),
            Some(DeleteFailure::InvalidReceipt) => {
                Ok(entries("ReceiptHandleIsInvalid", "The receipt handle has expired", true))
            }
        }
    }
    async fn change_visibility_batch(
        &self,
        queue_url: &str,
        entries: Vec<VisibilityChange>,
    ) -> Result<BatchResult<()>> {
        self.inner.change_visibility_batch(queue_url, entries).await
    }
    async fn get_queue_url(&self, name: &str, owner_account_id: Option<&str>) -> Result<String> {
        self.inner.get_queue_url(name, owner_account_id).await
    }
    async fn get_queue_attributes(&self, queue_url: &str) -> Result<StringMap> {
        self.inner.get_queue_attributes(queue_url).await
    }
    async fn create_queue(&self, name: &str, attributes: &StringMap, tags: &StringMap) -> Result<String> {
        self.inner.create_queue(name, attributes, tags).await
    }
    async fn set_queue_attributes(&self, queue_url: &str, attributes: &StringMap) -> Result<()> {
        self.inner.set_queue_attributes(queue_url, attributes).await
    }
    async fn list_queue_tags(&self, queue_url: &str) -> Result<StringMap> {
        self.inner.list_queue_tags(queue_url).await
    }
    async fn tag_queue(&self, queue_url: &str, tags: &StringMap) -> Result<()> {
        self.inner.tag_queue(queue_url, tags).await
    }
    async fn delete_queue(&self, queue_url: &str) -> Result<()> {
        self.inner.delete_queue(queue_url).await
    }
    async fn purge_queue(&self, queue_url: &str) -> Result<()> {
        self.inner.purge_queue(queue_url).await
    }
}
