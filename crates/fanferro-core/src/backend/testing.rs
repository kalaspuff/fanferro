//! Test helpers for backends (compiled for tests only).

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;

use bytes::Bytes;

use super::{
    Backend, BatchEntryError, BatchResult, ObjectStoreApi, PublishOutput, PublishRequest, PutOptions, ReceiveRequest,
    ReceivedMessage, SendOutput, SendRequest, SnsApi, SqsApi, StringMap, SubscriptionInfo, VisibilityChange,
};
use crate::error::{AwsError, AwsErrorKind, Result};

/// Lets every topic send to a queue, as provisioning a subscription lets its topic.
pub(crate) async fn allow_topics(backend: &Backend, queue_url: &str) {
    let policy = r#"{"Version":"2012-10-17","Statement":{"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage","Resource":"*"}}"#;
    let attributes = StringMap::from([("Policy".to_string(), policy.to_string())]);
    backend.sqs.set_queue_attributes(queue_url, &attributes).await.unwrap();
}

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
    async fn get_object(
        &self,
        bucket: &str,
        key: &str,
        max_bytes: usize,
        owner: Option<&str>,
        verify: bool,
    ) -> Result<Bytes> {
        self.inner.get_object(bucket, key, max_bytes, owner, verify).await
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

/// S3 that denies access to some objects, as it does to those of another account, or encrypted with a key of its own.
#[derive(Debug)]
pub(crate) struct Forbids {
    inner: Arc<dyn ObjectStoreApi>,
    keys: parking_lot::Mutex<HashSet<String>>,
    /// The part of the requests that are denied, of 1,000.
    denied: AtomicUsize,
    requests: AtomicUsize,
    /// Whether it says so of an object that does not exist too, as S3 does without `s3:ListBucket`.
    unlisted: bool,
    /// Objects whose KMS key is disabled, by how their keys begin.
    keyless: Option<&'static str>,
    /// Whether it is the KMS key that it denies.
    kms: AtomicBool,
}

impl Forbids {
    pub(crate) fn missing(inner: Arc<dyn ObjectStoreApi>) -> Self {
        Self { unlisted: true, ..Self::new(inner, []) }
    }

    pub(crate) fn key_of(prefix: &'static str, inner: Arc<dyn ObjectStoreApi>) -> Self {
        Self { keyless: Some(prefix), kms: AtomicBool::new(true), ..Self::new(inner, []) }
    }

    pub(crate) fn with_code(&self, code: &str) {
        self.kms.store(code.starts_with("KMS."), Ordering::SeqCst);
    }

    pub(crate) fn new(inner: Arc<dyn ObjectStoreApi>, keys: impl IntoIterator<Item = String>) -> Self {
        let keys = parking_lot::Mutex::new(keys.into_iter().collect());
        let (denied, kms) = (AtomicUsize::new(1000), AtomicBool::new(false));
        Self { inner, keys, denied, requests: AtomicUsize::new(0), unlisted: false, keyless: None, kms }
    }

    pub(crate) fn allow(&self, key: &str) {
        self.keys.lock().remove(key);
    }

    /// Denies only a part of the requests, evenly spread.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    pub(crate) fn deny_only(&self, part: f64) {
        self.denied.store((part * 1000.0) as usize, Ordering::SeqCst);
    }

    fn denies(&self, key: &str) -> bool {
        // 617 and 1,000 have no common divisor: every remainder comes up once.
        let drawn = self.requests.fetch_add(1, Ordering::SeqCst) * 617 % 1000;
        self.keys.lock().contains(key) && drawn < self.denied.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ObjectStoreApi for Forbids {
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
    async fn get_object(
        &self,
        bucket: &str,
        key: &str,
        max_bytes: usize,
        owner: Option<&str>,
        verify: bool,
    ) -> Result<Bytes> {
        let refused = |kind, code: &str, status| {
            Err(AwsError::new("s3", "GetObject", kind, "Access Denied").with_code(code).with_status(status).into())
        };
        if self.denies(key) || self.keyless.is_some_and(|prefix| key.starts_with(prefix)) {
            if self.kms.load(Ordering::SeqCst) {
                return refused(AwsErrorKind::Kms, "KMS.DisabledException", 400);
            }
            return refused(AwsErrorKind::AccessDenied, "AccessDenied", 403);
        }
        if self.unlisted && key.is_empty() {
            return refused(AwsErrorKind::InvalidRequest, "InvalidRequest", 400);
        }
        match self.inner.get_object(bucket, key, max_bytes, owner, verify).await {
            Err(error) if self.unlisted && error.is_not_found() => {
                refused(AwsErrorKind::AccessDenied, "AccessDenied", 403)
            }
            result => result,
        }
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
    /// Whether each `GetObject` call asked to verify S3's checksum.
    pub(crate) verified: parking_lot::Mutex<Vec<bool>>,
    /// Makes the next download arrive damaged.
    pub(crate) damage_next: std::sync::atomic::AtomicBool,
}

impl SlowDownloads {
    pub(crate) fn new(inner: Arc<dyn ObjectStoreApi>, delay: Duration) -> Self {
        Self {
            inner,
            delay,
            gets: Overlap::default(),
            verified: parking_lot::Mutex::default(),
            damage_next: std::sync::atomic::AtomicBool::default(),
        }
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
    async fn get_object(
        &self,
        bucket: &str,
        key: &str,
        max_bytes: usize,
        owner: Option<&str>,
        verify: bool,
    ) -> Result<Bytes> {
        self.verified.lock().push(verify);
        let data = self.gets.around(self.delay, self.inner.get_object(bucket, key, max_bytes, owner, verify)).await?;
        if self.damage_next.swap(false, std::sync::atomic::Ordering::Relaxed) {
            return Ok(Bytes::from(vec![b'?'; data.len()]));
        }
        Ok(data)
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

/// Which digest of a send [`WrongDigests`] gets wrong.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Digest {
    /// `MD5OfMessageBody`.
    Body,
    /// `MD5OfMessageAttributes` (also of a message without attributes).
    Attributes,
}

/// SQS that answers the first `wrong` sends (single sends and batch entries) with a wrong digest,
/// as if the message was altered on its way, and counts the sends.
#[derive(Debug)]
pub(crate) struct WrongDigests {
    inner: Arc<dyn SqsApi>,
    digest: Digest,
    wrong: parking_lot::Mutex<usize>,
    /// Messages sent (batch entries counted one by one).
    pub(crate) sends: AtomicUsize,
}

impl WrongDigests {
    pub(crate) fn new(inner: Arc<dyn SqsApi>, digest: Digest, wrong: usize) -> Self {
        Self { inner, digest, wrong: parking_lot::Mutex::new(wrong), sends: AtomicUsize::new(0) }
    }

    fn answer(&self, mut output: SendOutput) -> SendOutput {
        self.sends.fetch_add(1, Ordering::SeqCst);
        let wrong = {
            let mut wrong = self.wrong.lock();
            *wrong > 0 && {
                *wrong -= 1;
                true
            }
        };
        if wrong {
            let digest = Some("0".repeat(32));
            match self.digest {
                Digest::Body => output.md5_of_body = digest,
                Digest::Attributes => output.md5_of_message_attributes = digest,
            }
        }
        output
    }
}

#[async_trait]
impl SqsApi for WrongDigests {
    async fn send_message(&self, queue_url: &str, request: SendRequest) -> Result<SendOutput> {
        self.inner.send_message(queue_url, request).await.map(|output| self.answer(output))
    }
    async fn send_message_batch(&self, queue_url: &str, entries: Vec<SendRequest>) -> Result<BatchResult<SendOutput>> {
        let results = self.inner.send_message_batch(queue_url, entries).await?;
        Ok(results.into_iter().map(|result| result.map(|output| self.answer(output))).collect())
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

/// What [`OddReceives`] does to receives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OddReceive {
    /// Answers with up to ten messages, however few were asked for (which SQS does not do: it checks that the
    /// engine does not hold more messages than it asked for).
    Oversized,
    /// Never waits, however long the poll was asked to.
    Hurried,
    /// Of the receives that get messages, the one after so many others fails: its answer is lost. A FIFO queue gives it to the next receive
    /// with the same attempt id.
    LosesAnswer(usize),
}

/// SQS whose receives are odd.
#[derive(Debug)]
pub(crate) struct OddReceives {
    inner: Arc<dyn SqsApi>,
    odd: OddReceive,
    answered: AtomicUsize,
    lost: parking_lot::Mutex<Option<(Option<String>, Vec<ReceivedMessage>)>>,
}

impl OddReceives {
    pub(crate) fn new(inner: Arc<dyn SqsApi>, odd: OddReceive) -> Self {
        Self { inner, odd, answered: Default::default(), lost: Default::default() }
    }
}

#[async_trait]
impl SqsApi for OddReceives {
    async fn send_message(&self, queue_url: &str, request: SendRequest) -> Result<SendOutput> {
        self.inner.send_message(queue_url, request).await
    }
    async fn send_message_batch(&self, queue_url: &str, entries: Vec<SendRequest>) -> Result<BatchResult<SendOutput>> {
        self.inner.send_message_batch(queue_url, entries).await
    }
    async fn receive_messages(&self, request: ReceiveRequest) -> Result<Vec<ReceivedMessage>> {
        let request = match self.odd {
            OddReceive::Oversized => ReceiveRequest { max_messages: 10, ..request },
            OddReceive::Hurried => ReceiveRequest { wait_time: Duration::ZERO, ..request },
            OddReceive::LosesAnswer(_) => request,
        };
        let attempt = request.attempt_id.clone();
        if let Some((_, messages)) = self.lost.lock().as_ref().filter(|(id, _)| id.is_some() && *id == attempt) {
            return Ok(messages.clone());
        }
        let messages = self.inner.receive_messages(request).await?;
        if self.odd != OddReceive::Oversized {
            tokio::time::sleep(Duration::from_millis(10)).await; // a round trip, in which other loops receive
        }
        if let OddReceive::LosesAnswer(after) = self.odd
            && !messages.is_empty()
            && self.answered.fetch_add(1, Ordering::SeqCst) == after
        {
            *self.lost.lock() = Some((attempt, messages));
            return Err(crate::error::Error::Timeout("the answer was lost".into()));
        }
        Ok(messages)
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
    /// The service reports the entry at this position as failed (a retryable `InternalError`) and
    /// stores the others.
    Entry(usize),
}

/// Sends `entries` without the one at `position`, which is reported failed in its place.
async fn without_entry<E, T, F>(mut entries: Vec<E>, position: usize, send: F) -> Result<BatchResult<T>>
where
    F: AsyncFnOnce(Vec<E>) -> Result<BatchResult<T>>,
{
    if position >= entries.len() {
        return send(entries).await;
    }
    entries.remove(position);
    let mut results = if entries.is_empty() { Vec::new() } else { send(entries).await? };
    results.insert(position, failed_entries(1).pop().expect("one failed entry"));
    Ok(results)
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
                BatchFailure::Entry(position) => {
                    without_entry(entries, position, async |entries| {
                        self.inner.send_message_batch(queue_url, entries).await
                    })
                    .await
                }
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
                BatchFailure::Entry(position) => {
                    without_entry(entries, position, async |entries| self.inner.publish_batch(topic_arn, entries).await)
                        .await
                }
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
    /// Calls fail until then (always when neither this nor `failing_calls` is set), and are passed
    /// through afterwards.
    until: Option<tokio::time::Instant>,
    /// Only that many calls fail, and the later ones are passed through.
    failing_calls: Option<usize>,
    /// The calls answer, failing each entry with `error`'s code instead of failing as a whole.
    failing_entries: bool,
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
        Self { inner, error, until: None, failing_calls: None, failing_entries: false, calls: AtomicUsize::new(0) }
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

    /// Fails the first `calls` calls only (an outage that ends, whatever the backoff between calls).
    pub(crate) fn failing_calls(mut self, calls: usize) -> Self {
        self.failing_calls = Some(calls);
        self
    }

    /// Fails each entry of a failing call with the error's code (the call itself succeeds).
    pub(crate) fn failing_entries(mut self) -> Self {
        self.failing_entries = true;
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
        let earlier = self.calls.fetch_add(1, Ordering::SeqCst);
        if self.until.is_some_and(|until| tokio::time::Instant::now() >= until)
            || self.failing_calls.is_some_and(|failing| earlier >= failing)
        {
            return self.inner.change_visibility_batch(queue_url, entries).await;
        }
        if self.failing_entries {
            let error = BatchEntryError {
                code: self.error.code.clone().unwrap_or_default(),
                message: self.error.message.clone(),
                sender_fault: false,
            };
            return Ok(entries.iter().map(|_| Err(error.clone())).collect());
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

/// A call that settles a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Operation {
    Delete,
    Send,
    ChangeVisibility,
}

/// SQS whose `DeleteMessageBatch` and `SendMessage` calls (or `only` those of one operation) take `delay` each (a slow link, or the
/// SDK retrying), and that counts them. By default a call reaches `inner` after the delay; with
/// [`SlowSettlements::answering_late`] it applies at once and only its answer is late.
#[derive(Debug)]
pub(crate) struct SlowSettlements {
    inner: Arc<dyn SqsApi>,
    delay: Duration,
    answer_late: bool,
    only: Option<Operation>,
    /// `DeleteMessageBatch` calls.
    pub(crate) deletes: AtomicUsize,
    /// `SendMessage` calls.
    pub(crate) sends: AtomicUsize,
}

impl SlowSettlements {
    pub(crate) fn new(inner: Arc<dyn SqsApi>, delay: Duration) -> Self {
        Self { inner, delay, answer_late: false, only: None, deletes: AtomicUsize::new(0), sends: AtomicUsize::new(0) }
    }

    /// Applies the calls at once and answers them after the delay.
    pub(crate) fn answering_late(mut self) -> Self {
        self.answer_late = true;
        self
    }

    /// Slows down the calls of `operation` alone.
    pub(crate) fn only(mut self, operation: Operation) -> Self {
        self.only = Some(operation);
        self
    }

    async fn slow<T>(&self, operation: Operation, call: impl Future<Output = T>) -> T {
        if self.only.map_or(operation == Operation::ChangeVisibility, |only| only != operation) {
            call.await
        } else if self.answer_late {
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
        self.slow(Operation::Send, self.inner.send_message(queue_url, request)).await
    }
    async fn send_message_batch(&self, queue_url: &str, entries: Vec<SendRequest>) -> Result<BatchResult<SendOutput>> {
        self.inner.send_message_batch(queue_url, entries).await
    }
    async fn receive_messages(&self, request: ReceiveRequest) -> Result<Vec<ReceivedMessage>> {
        self.inner.receive_messages(request).await
    }
    async fn delete_message_batch(&self, queue_url: &str, receipt_handles: Vec<String>) -> Result<BatchResult<()>> {
        self.deletes.fetch_add(1, Ordering::SeqCst);
        self.slow(Operation::Delete, self.inner.delete_message_batch(queue_url, receipt_handles)).await
    }
    async fn change_visibility_batch(
        &self,
        queue_url: &str,
        entries: Vec<VisibilityChange>,
    ) -> Result<BatchResult<()>> {
        self.slow(Operation::ChangeVisibility, self.inner.change_visibility_batch(queue_url, entries)).await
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
    /// The whole call fails with a 503 (retryable; it may have been applied).
    Unavailable,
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
            Some(DeleteFailure::Unavailable) => {
                Err(AwsError::new("sqs", "DeleteMessageBatch", AwsErrorKind::Transient, "Service Unavailable")
                    .with_code("ServiceUnavailable")
                    .into())
            }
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

/// The odds of each fault a [`ChaosSqs`] injects, per call (or per entry, for entry failures).
#[derive(Clone, Copy, Debug)]
pub(crate) struct ChaosRates {
    /// A call takes up to `max_delay` before it reaches SQS (and its answer as long again after).
    pub(crate) slow: f64,
    /// The longest delay of a slow call, each way.
    pub(crate) max_delay: Duration,
    /// `ReceiveMessage` is throttled.
    pub(crate) receive_error: f64,
    /// A whole `ChangeMessageVisibilityBatch` / `DeleteMessageBatch` / `SendMessageBatch` call is
    /// throttled.
    pub(crate) batch_call_error: f64,
    /// An entry of a batch fails with a retryable `InternalError` (not applied).
    pub(crate) entry_error: f64,
    /// A batch call reaches SQS, but its answer is lost (a connection reset): it fails though applied.
    pub(crate) lost_answer: f64,
    /// `SendMessage` (requeues and dead-letter forwards) is throttled.
    pub(crate) send_error: f64,
}

impl ChaosRates {
    /// No faults.
    pub(crate) const NONE: Self = Self {
        slow: 0.0,
        max_delay: Duration::ZERO,
        receive_error: 0.0,
        batch_call_error: 0.0,
        entry_error: 0.0,
        lost_answer: 0.0,
        send_error: 0.0,
    };
}

/// What a [`ChaosSqs`] injected.
#[derive(Debug, Default)]
pub(crate) struct ChaosCounts {
    pub(crate) slow: AtomicUsize,
    pub(crate) receive_errors: AtomicUsize,
    pub(crate) batch_call_errors: AtomicUsize,
    pub(crate) entry_errors: AtomicUsize,
    pub(crate) lost_answers: AtomicUsize,
    pub(crate) send_errors: AtomicUsize,
    /// Receipt handles of `DeleteMessageBatch` calls that did not delete them (a failed entry, a
    /// throttled call).
    pub(crate) deletes_not_applied: AtomicUsize,
}

/// SQS that fails, throttles and slows calls at random (from a seed, so that a run can be repeated
/// on a paused clock), for soak tests of the consumer and the publisher.
#[derive(Debug)]
pub(crate) struct ChaosSqs {
    inner: Arc<dyn SqsApi>,
    rates: parking_lot::Mutex<ChaosRates>,
    state: parking_lot::Mutex<u64>,
    pub(crate) counts: ChaosCounts,
    /// What happened to each receipt handle's settlements and extensions, in order.
    pub(crate) log: parking_lot::Mutex<Vec<String>>,
}

impl ChaosSqs {
    pub(crate) fn new(inner: Arc<dyn SqsApi>, rates: ChaosRates, seed: u64) -> Self {
        Self {
            inner,
            rates: parking_lot::Mutex::new(rates),
            state: parking_lot::Mutex::new(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1),
            counts: ChaosCounts::default(),
            log: parking_lot::Mutex::new(Vec::new()),
        }
    }

    fn note(&self, entry: String) {
        self.log.lock().push(format!("{:?} {entry}", tokio::time::Instant::now()));
    }

    /// Changes the odds (e.g. to none, to let a run settle what is left).
    pub(crate) fn set_rates(&self, rates: ChaosRates) {
        *self.rates.lock() = rates;
    }

    /// A number in `0..1` (xorshift64*).
    pub(crate) fn random(&self) -> f64 {
        let mut state = self.state.lock();
        *state ^= *state >> 12;
        *state ^= *state << 25;
        *state ^= *state >> 27;
        let value = state.wrapping_mul(0x2545_F491_4F6C_DD1D);
        #[allow(clippy::cast_precision_loss)]
        let unit = (value >> 11) as f64 / (1u64 << 53) as f64;
        unit
    }

    fn happens(&self, odds: f64) -> bool {
        odds > 0.0 && self.random() < odds
    }

    async fn maybe_slow(&self) {
        let rates = *self.rates.lock();
        if self.happens(rates.slow) {
            self.counts.slow.fetch_add(1, Ordering::Relaxed);
            tokio::time::sleep(rates.max_delay.mul_f64(self.random())).await;
        }
    }

    fn throttled(operation: &'static str) -> crate::error::Error {
        AwsError::new("sqs", operation, AwsErrorKind::Throttling, "Rate exceeded").into()
    }

    /// Runs a batch call with call failures and lost answers (entry failures: see [`Self::split`]).
    async fn batch<T, F>(&self, operation: &'static str, call: F) -> Result<BatchResult<T>>
    where
        F: std::future::Future<Output = Result<BatchResult<T>>>,
    {
        let rates = *self.rates.lock();
        self.maybe_slow().await;
        if self.happens(rates.batch_call_error) {
            self.counts.batch_call_errors.fetch_add(1, Ordering::Relaxed);
            return Err(Self::throttled(operation));
        }
        let lost = self.happens(rates.lost_answer);
        let result = call.await;
        self.maybe_slow().await;
        if lost {
            self.counts.lost_answers.fetch_add(1, Ordering::Relaxed);
            return Err(AwsError::new("sqs", operation, AwsErrorKind::Network, "connection reset by peer").into());
        }
        result
    }

    /// Splits `items` into those that reach SQS and the positions of those that fail.
    fn split<I>(&self, items: Vec<I>) -> (Vec<I>, Vec<bool>) {
        let rates = *self.rates.lock();
        let mut passed = Vec::new();
        let mut failed = Vec::new();
        for item in items {
            let fails = self.happens(rates.entry_error);
            failed.push(fails);
            if !fails {
                passed.push(item);
            }
        }
        (passed, failed)
    }

    /// Merges the results of the entries that reached SQS with internal errors for the others.
    fn merge<T>(&self, failed: &[bool], results: BatchResult<T>) -> BatchResult<T> {
        let mut results = results.into_iter();
        failed
            .iter()
            .map(|fails| {
                if *fails {
                    self.counts.entry_errors.fetch_add(1, Ordering::Relaxed);
                    Err(BatchEntryError {
                        code: "InternalError".into(),
                        message: Some("We encountered an internal error. Please try again.".into()),
                        sender_fault: false,
                    })
                } else {
                    results.next().expect("one result per entry")
                }
            })
            .collect()
    }
}

#[async_trait]
impl SqsApi for ChaosSqs {
    async fn send_message(&self, queue_url: &str, request: SendRequest) -> Result<SendOutput> {
        self.maybe_slow().await;
        if self.happens(self.rates.lock().send_error) {
            self.counts.send_errors.fetch_add(1, Ordering::Relaxed);
            return Err(Self::throttled("SendMessage"));
        }
        self.inner.send_message(queue_url, request).await
    }
    async fn send_message_batch(&self, queue_url: &str, entries: Vec<SendRequest>) -> Result<BatchResult<SendOutput>> {
        let (passed, failed) = self.split(entries);
        let results = self
            .batch("SendMessageBatch", async {
                if passed.is_empty() { Ok(Vec::new()) } else { self.inner.send_message_batch(queue_url, passed).await }
            })
            .await?;
        Ok(self.merge(&failed, results))
    }
    async fn receive_messages(&self, request: ReceiveRequest) -> Result<Vec<ReceivedMessage>> {
        self.maybe_slow().await;
        if self.happens(self.rates.lock().receive_error) {
            self.counts.receive_errors.fetch_add(1, Ordering::Relaxed);
            return Err(Self::throttled("ReceiveMessage"));
        }
        self.inner.receive_messages(request).await
    }
    async fn delete_message_batch(&self, queue_url: &str, receipt_handles: Vec<String>) -> Result<BatchResult<()>> {
        let (passed, failed) = self.split(receipt_handles.clone());
        let passed_count = passed.len();
        let started = tokio::time::Instant::now();
        let results = self
            .batch("DeleteMessageBatch", async {
                if passed.is_empty() {
                    Ok(Vec::new())
                } else {
                    self.inner.delete_message_batch(queue_url, passed).await
                }
            })
            .await;
        self.note(format!(
            "delete {receipt_handles:?} (sent at {started:?}): failed entries {failed:?}, {:?}",
            results.as_ref().map(|_| ())
        ));
        let throttled = results
            .as_ref()
            .err()
            .and_then(|error| error.aws())
            .is_some_and(|aws| aws.kind == AwsErrorKind::Throttling);
        let unapplied = failed.iter().filter(|fails| **fails).count() + if throttled { passed_count } else { 0 };
        self.counts.deletes_not_applied.fetch_add(unapplied, Ordering::Relaxed);
        Ok(self.merge(&failed, results?))
    }
    async fn change_visibility_batch(
        &self,
        queue_url: &str,
        entries: Vec<VisibilityChange>,
    ) -> Result<BatchResult<()>> {
        let (passed, failed) = self.split(entries);
        let results = self
            .batch("ChangeMessageVisibilityBatch", async {
                if passed.is_empty() {
                    Ok(Vec::new())
                } else {
                    let applied = tokio::time::Instant::now();
                    let result = self.inner.change_visibility_batch(queue_url, passed.clone()).await;
                    for (entry, outcome) in passed.iter().zip(result.iter().flatten()) {
                        self.note(format!(
                            "visibility {} -> {:?} applied at {applied:?}: {outcome:?}",
                            entry.receipt_handle, entry.timeout
                        ));
                    }
                    result
                }
            })
            .await;
        let results = match results {
            Ok(results) => results,
            Err(error) => {
                self.note(format!("visibility call {:?} failed: {error}", failed));
                return Err(error);
            }
        };
        Ok(self.merge(&failed, results))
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

/// SQS whose first `lost` `ChangeMessageVisibilityBatch` calls reach `inner` (and apply), but
/// whose answers are lost: the caller gets a network error, as when a connection resets after the
/// request was sent. Counts the calls.
#[derive(Debug)]
pub(crate) struct LostVisibilityAnswers {
    inner: Arc<dyn SqsApi>,
    lost: parking_lot::Mutex<usize>,
    /// `ChangeMessageVisibilityBatch` calls made.
    pub(crate) calls: AtomicUsize,
}

impl LostVisibilityAnswers {
    pub(crate) fn new(inner: Arc<dyn SqsApi>, lost: usize) -> Self {
        Self { inner, lost: parking_lot::Mutex::new(lost), calls: AtomicUsize::new(0) }
    }
}

#[async_trait]
impl SqsApi for LostVisibilityAnswers {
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
        let result = self.inner.change_visibility_batch(queue_url, entries).await;
        let lose = {
            let mut lost = self.lost.lock();
            *lost > 0 && {
                *lost -= 1;
                true
            }
        };
        if lose {
            return Err(AwsError::new(
                "sqs",
                "ChangeMessageVisibilityBatch",
                AwsErrorKind::Network,
                "connection reset by peer",
            )
            .into());
        }
        result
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

/// SQS whose clock is `behind` that of the client, and whose first `lost` `SendMessageBatch` calls reach
/// `inner` (and store the messages), but whose answers are lost.
#[derive(Debug)]
pub(crate) struct OddSends {
    inner: Arc<dyn SqsApi>,
    behind: ::time::Duration,
    lost: parking_lot::Mutex<usize>,
}

impl OddSends {
    pub(crate) fn new(inner: Arc<dyn SqsApi>, behind: ::time::Duration, lost: usize) -> Self {
        Self { inner, behind, lost: parking_lot::Mutex::new(lost) }
    }
}

#[async_trait]
impl SqsApi for OddSends {
    async fn send_message(&self, queue_url: &str, request: SendRequest) -> Result<SendOutput> {
        self.inner.send_message(queue_url, request).await
    }
    async fn send_message_batch(&self, queue_url: &str, entries: Vec<SendRequest>) -> Result<BatchResult<SendOutput>> {
        let answer = self.inner.send_message_batch(queue_url, entries).await;
        let mut lost = self.lost.lock();
        if *lost > 0 {
            *lost -= 1;
            return Err(AwsError::new("sqs", "SendMessageBatch", AwsErrorKind::Network, "connection reset").into());
        }
        answer
    }
    async fn receive_messages(&self, request: ReceiveRequest) -> Result<Vec<ReceivedMessage>> {
        let mut messages = self.inner.receive_messages(request).await?;
        for system in messages.iter_mut().map(|message| &mut message.system) {
            for time in [&mut system.sent_timestamp, &mut system.approximate_first_receive_timestamp] {
                *time = time.map(|time| time - self.behind);
            }
        }
        Ok(messages)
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

/// How a `SetQueueAttributes` call of [`OddAttributeWrites`] fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AttributeWriteFailure {
    /// It does not apply.
    Throttled,
    /// It applies, but its answer is lost.
    Unanswered,
}

/// SQS whose next `SetQueueAttributes` call fails when told to.
#[derive(Debug)]
pub(crate) struct OddAttributeWrites {
    inner: Arc<dyn SqsApi>,
    next: parking_lot::Mutex<Option<AttributeWriteFailure>>,
}

impl OddAttributeWrites {
    pub(crate) fn new(inner: Arc<dyn SqsApi>) -> Self {
        Self { inner, next: parking_lot::Mutex::new(None) }
    }

    pub(crate) fn fail_next(&self, failure: AttributeWriteFailure) {
        *self.next.lock() = Some(failure);
    }
}

#[async_trait]
impl SqsApi for OddAttributeWrites {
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
        self.inner.get_queue_attributes(queue_url).await
    }
    async fn create_queue(&self, name: &str, attributes: &StringMap, tags: &StringMap) -> Result<String> {
        self.inner.create_queue(name, attributes, tags).await
    }
    async fn set_queue_attributes(&self, queue_url: &str, attributes: &StringMap) -> Result<()> {
        let failure = self.next.lock().take();
        if failure == Some(AttributeWriteFailure::Throttled) {
            return Err(AwsError::new("sqs", "SetQueueAttributes", AwsErrorKind::Throttling, "slow down").into());
        }
        self.inner.set_queue_attributes(queue_url, attributes).await?;
        match failure {
            Some(_) => {
                Err(AwsError::new("sqs", "SetQueueAttributes", AwsErrorKind::Network, "connection reset").into())
            }
            None => Ok(()),
        }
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
