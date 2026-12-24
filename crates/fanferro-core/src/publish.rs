//! Sending to queues and publishing to topics.
//!
//! Idempotency: every outgoing message carries a client-generated message id that is
//! stable across retries. FIFO destinations use it as the deduplication id unless one is
//! given or content-based deduplication is enabled, so retried sends are deduplicated by
//! SQS/SNS. Standard destinations rely on consumers deduplicating by message id.

use std::collections::HashMap;
use std::time::Duration;

use futures::StreamExt as _;
use serde::Deserialize;

use crate::backend::aws::classify;
use crate::backend::{BatchEntryError, PublishOutput, PublishRequest, SendOutput, SendRequest};
use crate::client::Client;
use crate::error::{AwsError, Error, Result};
use crate::events::{Event, EventKind};
use crate::retry::Backoff;
use crate::transport::{
    OutgoingBody, PayloadPointer, SNS_DEFAULT_MAX_MESSAGE_SIZE, SQS_MAX_BATCH_SIZE, SQS_MAX_MESSAGE_SIZE, Transport,
};
use crate::types::WireMessage;
use crate::types::attributes::{md5_of_attributes, md5_of_body};

/// Maximum entries per batch call.
pub const MAX_BATCH_ENTRIES: usize = 10;
/// Batch calls of one `publish_batch` in flight at once. FIFO destinations split their entries into
/// up to this many lanes by message group, and each lane sends its batches one after another,
/// retrying a batch's failed entries before its next batch, so that message groups keep their order.
pub const MAX_CONCURRENT_BATCH_CALLS: usize = 8;
/// Messages of one `publish_batch` prepared at once: each may upload its payload to S3, and a large
/// batch must not open a connection per message.
pub const MAX_CONCURRENT_UPLOADS: usize = 16;
/// Maximum per-message delay for SQS standard queues.
pub const MAX_DELAY: Duration = Duration::from_secs(900);

/// Where a message goes.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Destination {
    /// An SQS queue.
    Queue {
        /// Queue URL.
        url: String,
        /// FIFO queue.
        #[serde(default)]
        fifo: bool,
        /// Content-based deduplication enabled on the queue.
        #[serde(default)]
        content_based_deduplication: bool,
        /// Maximum message size (defaults to 1 MiB).
        #[serde(default)]
        max_message_size: Option<usize>,
    },
    /// An SNS topic.
    Topic {
        /// Topic ARN.
        arn: String,
        /// FIFO topic.
        #[serde(default)]
        fifo: bool,
        /// Content-based deduplication enabled on the topic.
        #[serde(default)]
        content_based_deduplication: bool,
        /// Maximum message size (defaults to 256 KiB).
        #[serde(default)]
        max_message_size: Option<usize>,
    },
}

impl Destination {
    /// Queue or topic identifier (URL or ARN).
    pub fn address(&self) -> &str {
        match self {
            Self::Queue { url, .. } => url,
            Self::Topic { arn, .. } => arn,
        }
    }

    /// Whether the destination is FIFO.
    pub fn is_fifo(&self) -> bool {
        match self {
            Self::Queue { fifo, .. } | Self::Topic { fifo, .. } => *fifo,
        }
    }

    fn content_based_deduplication(&self) -> bool {
        match self {
            Self::Queue { content_based_deduplication, .. } | Self::Topic { content_based_deduplication, .. } => {
                *content_based_deduplication
            }
        }
    }

    /// Maximum encoded message size.
    pub fn max_message_size(&self) -> usize {
        match self {
            Self::Queue { max_message_size, .. } => max_message_size.unwrap_or(SQS_MAX_MESSAGE_SIZE),
            Self::Topic { max_message_size, .. } => max_message_size.unwrap_or(SNS_DEFAULT_MAX_MESSAGE_SIZE),
        }
    }

    /// Maximum size of the messages of one batch call together.
    ///
    /// SQS takes 1 MiB whatever the queue's `MaximumMessageSize`, which limits each message; SNS
    /// checks the total against the topic's (docs/parity M14).
    pub fn max_batch_size(&self) -> usize {
        match self {
            Self::Queue { .. } => SQS_MAX_BATCH_SIZE,
            Self::Topic { .. } => self.max_message_size(),
        }
    }

    fn service(&self) -> &'static str {
        match self {
            Self::Queue { .. } => "sqs",
            Self::Topic { .. } => "sns",
        }
    }
}

/// A message to send/publish.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct OutgoingMessage {
    /// Body and attributes (output of an envelope).
    pub wire: WireMessage,
    /// fanferro message id (also used as claim-check key and default FIFO dedup id).
    pub message_id: String,
    /// FIFO message group id (also allowed on standard queues for fair queueing).
    pub group_id: Option<String>,
    /// FIFO deduplication id.
    pub deduplication_id: Option<String>,
    /// Delivery delay (standard queues only, at most 15 minutes).
    pub delay: Option<Duration>,
    /// SNS subject (topics only).
    pub subject: Option<String>,
    /// X-Ray trace header.
    pub trace_header: Option<String>,
    /// Names of the attributes that carry trace context: left out, the last one first, as far as the message is too
    /// large with them.
    pub trace_attributes: Vec<String>,
}

/// The result of a successful send/publish.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    /// fanferro message id.
    pub message_id: String,
    /// SQS/SNS message id.
    pub transport_message_id: String,
    /// FIFO sequence number.
    pub sequence_number: Option<String>,
    /// Pointer to the offloaded payload, if it was offloaded.
    pub offloaded: Option<PayloadPointer>,
    /// Encoded size in bytes.
    pub size: usize,
    /// The [`OutgoingMessage::trace_attributes`] that were left out.
    pub trace_left_out: Vec<String>,
}

/// One batch entry's raw outcome: `(transport message id, sequence number, SQS send output)`.
type EntryOutcome = std::result::Result<(String, Option<String>, Option<SendOutput>), BatchEntryError>;

/// How failed batch entries are retried.
struct BatchRetry {
    backoff: Backoff,
    max_attempts: u32,
}

struct Prepared {
    body: OutgoingBody,
    group_id: Option<String>,
    deduplication_id: Option<String>,
    delay: Option<Duration>,
    subject: Option<String>,
    trace_header: Option<String>,
    message_id: String,
    trace_left_out: Vec<String>,
}

fn validate(destination: &Destination, message: &OutgoingMessage) -> Result<()> {
    if message.message_id.is_empty() {
        return Err(Error::validation("message_id must not be empty"));
    }
    if let Some(header) = &message.trace_header
        && (header.is_empty() || !header.bytes().all(|byte| matches!(byte, b' '..=b'~')))
    {
        return Err(Error::validation(format!(
            "trace_header must be an AWS X-Ray trace header (printable ASCII), got {header:?}"
        )));
    }
    match destination {
        Destination::Queue { fifo, .. } => {
            if message.subject.is_some() {
                return Err(Error::validation("subject is only supported when publishing to SNS topics"));
            }
            if let Some(delay) = message.delay {
                if *fifo {
                    return Err(Error::validation("per-message delay is not supported by FIFO queues"));
                }
                if delay > MAX_DELAY {
                    return Err(Error::validation("delay must be at most 15 minutes"));
                }
            }
        }
        Destination::Topic { .. } => {
            if message.delay.is_some() {
                return Err(Error::validation("delay is only supported when sending to SQS queues"));
            }
        }
    }
    if destination.is_fifo() {
        if message.group_id.as_deref().is_none_or(str::is_empty) {
            return Err(Error::validation(format!(
                "FIFO destination {} requires a group_id (message group id)",
                destination.address()
            )));
        }
        match &message.deduplication_id {
            Some(id) if !is_fifo_id(id) => {
                return Err(Error::validation(format!("deduplication_id must be {FIFO_ID_RULE}, got {id:?}")));
            }
            None if !destination.content_based_deduplication() && !is_fifo_id(&message.message_id) => {
                return Err(Error::validation(format!(
                    "the message id is the FIFO deduplication id unless deduplication_id is set: it must be {FIFO_ID_RULE}, got {:?}",
                    message.message_id
                )));
            }
            _ => {}
        }
    } else if message.deduplication_id.is_some() {
        return Err(Error::validation("deduplication_id is only supported by FIFO queues and topics"));
    }
    if let Some(group_id) = &message.group_id
        && !is_fifo_id(group_id)
    {
        return Err(Error::validation(format!("group_id must be {FIFO_ID_RULE}, got {group_id:?}")));
    }
    Ok(())
}

/// What SQS and SNS accept as a message group id and a deduplication id (docs/parity M8).
const FIFO_ID_RULE: &str = "1-128 ASCII letters, digits and punctuation characters (no spaces)";

/// Whether SQS and SNS accept `id` as a message group or deduplication id.
pub(crate) fn is_fifo_id(id: &str) -> bool {
    (1..=128).contains(&id.len()) && id.bytes().all(|byte| byte.is_ascii_graphic())
}

pub(crate) fn entry_error(service: &'static str, operation: &'static str, error: &BatchEntryError) -> Error {
    let mut kind = classify(Some(&error.code), error.message.as_deref(), None);
    if !error.sender_fault && !kind.is_retryable() {
        kind = crate::error::AwsErrorKind::Transient;
    }
    let mut aws = AwsError::new(service, operation, kind, error.message.clone().unwrap_or_default());
    aws.code = Some(error.code.clone());
    Error::from(aws)
}

impl Client {
    /// Checks `message` as [`Client::publish_with`] does before it calls AWS, without sending it: a message
    /// stored to be published later (in an outbox) fails before it is stored.
    ///
    /// Tells what this client would refuse, with `transport` (the client's own by default) and with what
    /// `destination` says about the resource, not what AWS would.
    ///
    /// Returns whether the payload will be offloaded.
    pub fn check(
        &self,
        transport: Option<&Transport>,
        destination: &Destination,
        message: &OutgoingMessage,
    ) -> Result<bool> {
        validate(destination, message)?;
        let transport = transport.unwrap_or(&self.inner.transport);
        transport.check(&message.wire, &message.message_id, destination.max_message_size())
    }

    async fn prepare(
        &self,
        transport: &Transport,
        destination: &Destination,
        message: OutgoingMessage,
    ) -> Result<Prepared> {
        validate(destination, &message)?;
        let OutgoingMessage {
            wire,
            message_id,
            group_id,
            deduplication_id,
            delay,
            subject,
            trace_header,
            trace_attributes,
        } = message;
        let payload_len = wire.body.len();
        let mut kept = trace_attributes.clone();
        let body = transport.encode_traced(wire, &mut kept, &message_id, destination.max_message_size()).await?;
        let trace_left_out = trace_attributes[kept.len()..].to_vec();
        if let Some(pointer) = &body.offloaded {
            self.inner.metrics.payloads_offloaded.inc();
            self.inner.metrics.bytes_offloaded.add(payload_len as u64);
            self.inner.events.emit(EventKind::PayloadOffloaded, || {
                Event::new(EventKind::PayloadOffloaded, "payload offloaded")
                    .field("message_id", &message_id)
                    .field("destination", destination.address())
                    .field("size", payload_len)
                    .field_opt("bucket", pointer.bucket.clone())
                    .field_opt("key", pointer.key.clone())
                    .field("presigned_url", pointer.url.is_some())
            });
        }
        let deduplication_id = match (deduplication_id, destination.is_fifo()) {
            (Some(id), _) => Some(id),
            (None, true) if !destination.content_based_deduplication() => Some(message_id.clone()),
            _ => None,
        };
        Ok(Prepared { body, group_id, deduplication_id, delay, subject, trace_header, message_id, trace_left_out })
    }

    fn verify_send(&self, destination: &Destination, prepared: &Prepared, output: &SendOutput) -> Result<()> {
        // FIFO queues answer a deduplicated send with the digests of the originally stored
        // message, which legitimately differ when the retried body changed (e.g. a new
        // envelope timestamp), so digests are only comparable for standard queues.
        if !self.inner.config.verify_md5 || destination.is_fifo() {
            return Ok(());
        }
        if let Some(md5) = &output.md5_of_body
            && !md5.eq_ignore_ascii_case(&md5_of_body(&prepared.body.body))
        {
            return Err(Error::Checksum("MD5 of the message body returned by SQS does not match".into()));
        }
        if let Some(md5) = &output.md5_of_message_attributes
            && !prepared.body.attributes.is_empty()
            && !md5.eq_ignore_ascii_case(&md5_of_attributes(&prepared.body.attributes))
        {
            return Err(Error::Checksum("MD5 of the message attributes returned by SQS does not match".into()));
        }
        Ok(())
    }

    fn send_request(prepared: &Prepared) -> SendRequest {
        SendRequest {
            body: prepared.body.text(),
            attributes: prepared.body.attributes.clone(),
            delay: prepared.delay,
            group_id: prepared.group_id.clone(),
            deduplication_id: prepared.deduplication_id.clone(),
            trace_header: prepared.trace_header.clone(),
        }
    }

    fn publish_request(prepared: &Prepared) -> PublishRequest {
        PublishRequest {
            message: prepared.body.text(),
            attributes: prepared.body.attributes.clone(),
            subject: prepared.subject.clone(),
            group_id: prepared.group_id.clone(),
            deduplication_id: prepared.deduplication_id.clone(),
            trace_header: prepared.trace_header.clone(),
        }
    }

    fn receipt(prepared: &Prepared, transport_message_id: String, sequence_number: Option<String>) -> Receipt {
        Receipt {
            message_id: prepared.message_id.clone(),
            transport_message_id,
            sequence_number,
            offloaded: prepared.body.offloaded.clone(),
            size: prepared.body.encoded_len(),
            trace_left_out: prepared.trace_left_out.clone(),
        }
    }

    /// Sends `prepared` once, moving its body and attributes into the request (no copies): for
    /// sends that are never retried.
    async fn send_owned(&self, destination: &Destination, prepared: Prepared) -> Result<Receipt> {
        let Prepared { body, group_id, deduplication_id, delay, subject, trace_header, message_id, trace_left_out } =
            prepared;
        let size = body.encoded_len();
        let (transport_message_id, sequence_number) = match destination {
            Destination::Queue { url, .. } => {
                let request = SendRequest {
                    body: OutgoingBody::into_text(body.body),
                    attributes: body.attributes,
                    delay,
                    group_id,
                    deduplication_id,
                    trace_header,
                };
                let output = self.inner.backend.sqs.send_message(url, request).await?;
                (output.message_id, output.sequence_number)
            }
            Destination::Topic { arn, .. } => {
                let request = PublishRequest {
                    message: OutgoingBody::into_text(body.body),
                    attributes: body.attributes,
                    subject,
                    group_id,
                    deduplication_id,
                    trace_header,
                };
                let output = self.inner.backend.sns.publish(arn, request).await?;
                (output.message_id, output.sequence_number)
            }
        };
        Ok(Receipt {
            message_id,
            transport_message_id,
            sequence_number,
            offloaded: body.offloaded,
            size,
            trace_left_out,
        })
    }

    async fn send_once(&self, destination: &Destination, prepared: &Prepared) -> Result<Receipt> {
        match destination {
            Destination::Queue { url, .. } => {
                let output = self.inner.backend.sqs.send_message(url, Self::send_request(prepared)).await?;
                self.verify_send(destination, prepared, &output)?;
                Ok(Self::receipt(prepared, output.message_id, output.sequence_number))
            }
            Destination::Topic { arn, .. } => {
                let output: PublishOutput =
                    self.inner.backend.sns.publish(arn, Self::publish_request(prepared)).await?;
                Ok(Self::receipt(prepared, output.message_id, output.sequence_number))
            }
        }
    }

    /// Sends one message, using the client-wide transport settings.
    pub async fn publish(&self, destination: &Destination, message: OutgoingMessage) -> Result<Receipt> {
        self.publish_with(&self.inner.transport, destination, message).await
    }

    /// Sends one message using a specific transport (per-destination offload settings).
    pub async fn publish_with(
        &self,
        transport: &Transport,
        destination: &Destination,
        message: OutgoingMessage,
    ) -> Result<Receipt> {
        let result = async {
            let prepared = self.prepare(transport, destination, message).await?;
            // Only a checksum mismatch is retried here (individual calls are retried by the SDK),
            // and only standard queues are checked: other sends need no copy of the message.
            let checked = self.inner.config.verify_md5 && matches!(destination, Destination::Queue { fifo: false, .. });
            if !checked {
                return self.send_owned(destination, prepared).await;
            }
            let backoff = self.inner.config.publish_retry.backoff()?;
            let max_attempts = self.inner.config.publish_retry.max_attempts.max(1);
            let mut attempt = 0;
            loop {
                match self.send_once(destination, &prepared).await {
                    Err(Error::Checksum(reason)) if attempt + 1 < max_attempts => {
                        self.inner.metrics.publish_retries.inc();
                        self.inner.events.emit(EventKind::PublishRetried, || {
                            Event::new(EventKind::PublishRetried, "retrying publish after checksum mismatch")
                                .field("message_id", &prepared.message_id)
                                .field("destination", destination.address())
                                .field("reason", reason.clone())
                                .field("attempt", u64::from(attempt + 1))
                        });
                        tokio::time::sleep(backoff.delay(attempt)).await;
                        attempt += 1;
                    }
                    other => break other,
                }
            }
        }
        .await;
        match &result {
            Ok(receipt) => {
                self.inner.metrics.messages_published.inc();
                self.inner.metrics.bytes_published.add(receipt.size as u64);
            }
            Err(_) => self.inner.metrics.publish_failures.inc(),
        }
        result
    }

    /// Sends many messages with batch calls (10 per call, split by size; up to
    /// [`MAX_CONCURRENT_BATCH_CALLS`] at once), retrying entries that the service reported as failed
    /// with retryable errors, or did not report at all. FIFO destinations send each message group's
    /// entries in one lane of calls made one after another, with the retries of a call before the
    /// lane's next call, so that no message overtakes an earlier one of its group; lanes run in
    /// parallel. A FIFO entry that failed is not retried when a later entry of its group in the same
    /// call was sent (it would be stored after it), and once an entry failed, the later entries of
    /// its group are not sent (they get its error). Failed batch calls are not retried: the SDK has
    /// retried them already, so their error is the result of each of their entries, as
    /// [`Client::publish`] passes it through. The exception is a call that SNS refuses as invalid, which
    /// it does for a single invalid entry: its entries are sent one by one, so that only those SNS
    /// refuses fail. Results are returned in input order.
    pub async fn publish_batch(
        &self,
        destination: &Destination,
        messages: Vec<OutgoingMessage>,
    ) -> Result<Vec<Result<Receipt>>> {
        self.publish_batch_with(&self.inner.transport, destination, messages).await
    }

    /// Batch variant of [`Client::publish_with`].
    pub async fn publish_batch_with(
        &self,
        transport: &Transport,
        destination: &Destination,
        messages: Vec<OutgoingMessage>,
    ) -> Result<Vec<Result<Receipt>>> {
        let count = messages.len();
        // FIFO groups, to hold back the rest of a group whose message fails to prepare.
        let groups: Vec<Option<String>> = if destination.is_fifo() {
            messages.iter().map(|message| message.group_id.clone()).collect()
        } else {
            Vec::new()
        };
        // Unordered, so that a slow upload does not keep the other slots from starting theirs;
        // each result keeps its index, and `pending` is put back in input order below.
        let mut prepared: Vec<(usize, Result<Prepared>)> = futures::stream::iter(
            messages
                .into_iter()
                .enumerate()
                .map(|(index, message)| async move { (index, self.prepare(transport, destination, message).await) }),
        )
        .buffer_unordered(MAX_CONCURRENT_UPLOADS)
        .collect()
        .await;
        prepared.sort_unstable_by_key(|(index, _)| *index);
        let mut results: Vec<Option<Result<Receipt>>> = (0..count).map(|_| None).collect();
        let mut pending: Vec<(usize, Prepared)> = Vec::new();
        // As after a failed send (see the lanes below): a FIFO group's messages after one that
        // failed to prepare are not sent, so that sending it again does not put it after them.
        let mut failed_groups: HashMap<Option<String>, Error> = HashMap::new();
        for (index, entry) in prepared {
            match entry {
                Ok(prepared) => match failed_groups.get(&prepared.group_id) {
                    Some(error) => results[index] = Some(Err(error.clone())),
                    None => pending.push((index, prepared)),
                },
                Err(err) => {
                    if let Some(group) = groups.get(index) {
                        failed_groups.entry(group.clone()).or_insert_with(|| err.clone());
                    }
                    results[index] = Some(Err(err));
                }
            }
        }
        let retry = BatchRetry {
            backoff: self.inner.config.publish_retry.backoff()?,
            max_attempts: self.inner.config.publish_retry.max_attempts.max(1),
        };
        let sent = if destination.is_fifo() {
            // Each lane's calls and their retries are sent one after another: entries sent later
            // must not overtake earlier ones of their message group, which never leaves its lane.
            let retry = &retry;
            let lanes = fifo_lanes(pending, MAX_CONCURRENT_BATCH_CALLS);
            let lanes = lanes.into_iter().map(|lane| {
                let chunks = self.chunk(destination, lane);
                async move {
                    let mut sent = Vec::new();
                    // Once a message of a group failed, the group's later messages are not sent
                    // (they get its error): they would overtake it if it were sent again.
                    let mut failed_groups: HashMap<Option<String>, Error> = HashMap::new();
                    for chunk in chunks {
                        let (blocked, chunk): (Vec<_>, Vec<_>) =
                            chunk.into_iter().partition(|(_, prepared)| failed_groups.contains_key(&prepared.group_id));
                        for (index, prepared) in blocked {
                            sent.push((index, Err(failed_groups[&prepared.group_id].clone())));
                        }
                        if chunk.is_empty() {
                            continue;
                        }
                        let groups: HashMap<usize, Option<String>> =
                            chunk.iter().map(|(index, prepared)| (*index, prepared.group_id.clone())).collect();
                        for (index, outcome) in self.send_with_retries(destination, vec![chunk], 1, retry).await {
                            if let Err(error) = &outcome {
                                failed_groups.entry(groups[&index].clone()).or_insert_with(|| error.clone());
                            }
                            sent.push((index, outcome));
                        }
                    }
                    sent
                }
            });
            futures::future::join_all(lanes).await.into_iter().flatten().collect()
        } else {
            let chunks = self.chunk(destination, pending);
            self.send_with_retries(destination, chunks, MAX_CONCURRENT_BATCH_CALLS, &retry).await
        };
        for (index, outcome) in sent {
            results[index] = Some(outcome);
        }
        let results: Vec<Result<Receipt>> = results
            .into_iter()
            .map(|slot| slot.unwrap_or_else(|| Err(Error::validation("batch entry was not processed"))))
            .collect();
        for result in &results {
            match result {
                Ok(receipt) => {
                    self.inner.metrics.messages_published.inc();
                    self.inner.metrics.bytes_published.add(receipt.size as u64);
                }
                Err(_) => self.inner.metrics.publish_failures.inc(),
            }
        }
        Ok(results)
    }

    /// Splits entries into batch calls: by size, and by trace header for topics when the client's
    /// `split_batches_by_trace_header` is set (the first calls and those of retries alike).
    fn chunk(&self, destination: &Destination, entries: Vec<(usize, Prepared)>) -> Vec<Vec<(usize, Prepared)>> {
        if self.inner.config.split_batches_by_trace_header && destination.service() == "sns" {
            chunk_by_trace_header(entries, destination.is_fifo(), destination.max_batch_size())
        } else {
            chunk_by_size(entries, destination.max_batch_size())
        }
    }

    /// Sends `chunks` (up to `concurrency` batch calls at once), then retries the entries that
    /// failed with retryable errors, all of them together, until they succeed or run out of attempts.
    /// Entries of a call that failed as a whole are not retried (the SDK's retries gave up on it).
    /// Returns the outcome of every entry by its input index.
    async fn send_with_retries(
        &self,
        destination: &Destination,
        mut chunks: Vec<Vec<(usize, Prepared)>>,
        concurrency: usize,
        retry: &BatchRetry,
    ) -> Vec<(usize, Result<Receipt>)> {
        let mut results = Vec::new();
        let mut attempt = 0;
        loop {
            let mut failed: Vec<(usize, Prepared, Error)> = Vec::new();
            // The last message of each FIFO group sent in this round.
            let mut last_sent: HashMap<Option<String>, usize> = HashMap::new();
            // Unordered: every outcome carries its index, and a slow call must not keep the other
            // slots from starting the next calls.
            let mut calls = futures::stream::iter(chunks.into_iter().map(|chunk| self.send_chunk(destination, chunk)))
                .buffer_unordered(concurrency);
            while let Some(sent) = calls.next().await {
                for (index, prepared, outcome) in sent {
                    match outcome {
                        Outcome::Sent(receipt) => {
                            if destination.is_fifo() {
                                let last = last_sent.entry(prepared.group_id.clone()).or_insert(index);
                                *last = (*last).max(index);
                            }
                            results.push((index, Ok(receipt)));
                        }
                        Outcome::EntryFailed(err) if err.is_retryable() && attempt + 1 < retry.max_attempts => {
                            failed.push((index, prepared, err));
                        }
                        Outcome::EntryFailed(err) | Outcome::CallFailed(err) => results.push((index, Err(err))),
                    }
                }
            }
            drop(calls);
            // SQS and SNS store the entries of a FIFO batch independently: a failed entry whose
            // group had a later entry stored in the same call would be stored after it if it were
            // sent again, so it fails instead (the caller can send the group's rest again in order).
            if !last_sent.is_empty() {
                let (overtaken, retried): (Vec<_>, Vec<_>) = failed.into_iter().partition(|(index, prepared, _)| {
                    last_sent.get(&prepared.group_id).is_some_and(|last| last > index)
                });
                results.extend(overtaken.into_iter().map(|(index, _, error)| (index, Err(error))));
                failed = retried;
            }
            if failed.is_empty() {
                return results;
            }
            // Calls finish in any order: retry the entries in input order all the same.
            failed.sort_unstable_by_key(|(index, _, _)| *index);
            self.inner.metrics.publish_retries.add(failed.len() as u64);
            self.inner.events.emit(EventKind::PublishRetried, || {
                Event::new(EventKind::PublishRetried, "retrying failed batch entries")
                    .field("destination", destination.address())
                    .field("entries", failed.len())
                    .field("attempt", u64::from(attempt + 1))
                    .error(&failed[0].2)
            });
            tokio::time::sleep(retry.backoff.delay(attempt)).await;
            attempt += 1;
            let pending = failed.into_iter().map(|(index, prepared, _)| (index, prepared)).collect();
            chunks = self.chunk(destination, pending);
        }
    }

    /// Sends the entries of `chunk` in one batch call, or, when SNS refuses that call for one of them,
    /// each in a call of its own.
    async fn send_chunk(
        &self,
        destination: &Destination,
        chunk: Vec<(usize, Prepared)>,
    ) -> Vec<(usize, Prepared, Outcome)> {
        let several = chunk.len() > 1;
        let sent = self.send_call(destination, chunk).await;
        match &sent[..] {
            [(.., Outcome::CallFailed(error)), ..] if several && refused_for_an_entry(destination, error) => {
                self.inner.events.emit(EventKind::PublishRetried, || {
                    Event::new(EventKind::PublishRetried, "sending the entries of a refused batch call one by one")
                        .field("destination", destination.address())
                        .field("entries", sent.len())
                        .error(error)
                });
                self.send_apart(destination, sent.into_iter().map(|(index, prepared, _)| (index, prepared))).await
            }
            _ => sent,
        }
    }

    /// Sends each of `entries` in a call of its own, one after another. Once one of a FIFO group failed,
    /// the group's later ones are not sent (they get its outcome); once a call failed for another reason
    /// than its message, neither is what is left.
    async fn send_apart(
        &self,
        destination: &Destination,
        entries: impl Iterator<Item = (usize, Prepared)>,
    ) -> Vec<(usize, Prepared, Outcome)> {
        let mut outcomes: Vec<(usize, Prepared, Outcome)> = Vec::new();
        let mut failed_groups: HashMap<Option<String>, Outcome> = HashMap::new();
        let mut stopped: Option<Error> = None;
        for (index, prepared) in entries {
            if let Some(failure) = failed_groups.get(&prepared.group_id) {
                outcomes.push((index, prepared, failure.clone()));
                continue;
            }
            if let Some(error) = &stopped {
                outcomes.push((index, prepared, Outcome::CallFailed(error.clone())));
                continue;
            }
            self.inner.metrics.publish_retries.inc();
            for (index, prepared, outcome) in self.send_call(destination, vec![(index, prepared)]).await {
                if let Outcome::CallFailed(error) = &outcome
                    && !refused_for_an_entry(destination, error)
                {
                    stopped = Some(error.clone());
                }
                if destination.is_fifo() && !matches!(outcome, Outcome::Sent(_)) {
                    failed_groups.insert(prepared.group_id.clone(), outcome.clone());
                }
                outcomes.push((index, prepared, outcome));
            }
        }
        outcomes
    }

    /// Sends `chunk` in one batch call.
    async fn send_call(
        &self,
        destination: &Destination,
        chunk: Vec<(usize, Prepared)>,
    ) -> Vec<(usize, Prepared, Outcome)> {
        let service = destination.service();
        let call: Result<Vec<EntryOutcome>> = match destination {
            Destination::Queue { url, .. } => {
                let requests = chunk.iter().map(|(_, prepared)| Self::send_request(prepared)).collect();
                self.inner.backend.sqs.send_message_batch(url, requests).await.map(|results| {
                    results
                        .into_iter()
                        .map(|r| r.map(|o| (o.message_id.clone(), o.sequence_number.clone(), Some(o))))
                        .collect()
                })
            }
            Destination::Topic { arn, .. } => {
                let requests = chunk.iter().map(|(_, prepared)| Self::publish_request(prepared)).collect();
                self.inner.backend.sns.publish_batch(arn, requests).await.map(|results| {
                    results.into_iter().map(|r| r.map(|o| (o.message_id, o.sequence_number, None))).collect()
                })
            }
        };
        let operation = if service == "sqs" { "SendMessageBatch" } else { "PublishBatch" };
        match call {
            Err(err) => {
                chunk.into_iter().map(|(index, prepared)| (index, prepared, Outcome::CallFailed(err.clone()))).collect()
            }
            Ok(outputs) => chunk
                .into_iter()
                .zip(outputs)
                .map(|((index, prepared), output)| {
                    let result = match output {
                        Ok((message_id, sequence_number, send_output)) => match send_output {
                            Some(send_output) => self
                                .verify_send(destination, &prepared, &send_output)
                                .map(|()| Self::receipt(&prepared, message_id, sequence_number)),
                            None => Ok(Self::receipt(&prepared, message_id, sequence_number)),
                        },
                        Err(entry) => Err(entry_error(service, operation, &entry)),
                    };
                    (index, prepared, result.map_or_else(Outcome::EntryFailed, Outcome::Sent))
                })
                .collect(),
        }
    }
}

/// Whether a batch call may have been refused because of one of its entries: SNS refuses the whole
/// `PublishBatch` for an entry it finds invalid, where SQS fails that entry (docs/parity M12, M14).
/// Nothing of a refused call was stored. A topic ARN it does not take (docs/parity S3) fails every entry.
fn refused_for_an_entry(destination: &Destination, error: &Error) -> bool {
    matches!(destination, Destination::Topic { .. })
        && error.aws().is_some_and(|aws| {
            aws.kind == crate::error::AwsErrorKind::InvalidRequest
                && !aws.message.as_deref().is_some_and(|text| text.contains("TopicArn"))
        })
}

/// What became of one entry of a batch call.
#[derive(Clone)]
enum Outcome {
    /// Sent (and its checksums verified, if asked for).
    Sent(Receipt),
    /// The service reported this entry as failed (or did not report it), or its checksums did not
    /// match: retried when the error is retryable.
    EntryFailed(Error),
    /// The whole call failed after the SDK's own retries: never retried.
    CallFailed(Error),
}

/// Splits FIFO entries into lanes by a hash of their message group id, keeping input order within
/// each lane: every group stays in one lane. Up to `max_lanes`, and no more than the batch calls the
/// entries fill, so that spreading groups over lanes does not make more calls than needed. Empty
/// lanes are left out.
fn fifo_lanes(entries: Vec<(usize, Prepared)>, max_lanes: usize) -> Vec<Vec<(usize, Prepared)>> {
    let count = entries.len().div_ceil(MAX_BATCH_ENTRIES).clamp(1, max_lanes.max(1));
    let mut lanes: Vec<Vec<(usize, Prepared)>> = (0..count).map(|_| Vec::new()).collect();
    for entry in entries {
        let lane = fifo_lane(entry.1.group_id.as_deref(), count);
        lanes[lane].push(entry);
    }
    lanes.retain(|lane| !lane.is_empty());
    lanes
}

/// The lane (below `lanes`) of a message group: the same in every call, since
/// `DefaultHasher::new()` has fixed keys.
fn fifo_lane(group_id: Option<&str>, lanes: usize) -> usize {
    use std::hash::{Hash as _, Hasher as _};
    let mut hasher = std::hash::DefaultHasher::new();
    group_id.hash(&mut hasher);
    usize::try_from(hasher.finish() % lanes.max(1) as u64).unwrap_or(0)
}

fn chunk_by_size(entries: Vec<(usize, Prepared)>, max_total: usize) -> Vec<Vec<(usize, Prepared)>> {
    let mut chunks = Vec::new();
    let mut current: Vec<(usize, Prepared)> = Vec::new();
    let mut current_size = 0;
    for entry in entries {
        let size = entry.1.body.encoded_len();
        if !current.is_empty() && (current.len() == MAX_BATCH_ENTRIES || current_size + size > max_total) {
            chunks.push(std::mem::take(&mut current));
            current_size = 0;
        }
        current_size += size;
        current.push(entry);
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

/// Batch calls whose entries have the same trace header, each [`chunk_by_size`]: runs of
/// consecutive entries when `ordered` (FIFO: the chunks are sent in order), otherwise one group per
/// header, in the order of first appearance.
fn chunk_by_trace_header(
    entries: Vec<(usize, Prepared)>,
    ordered: bool,
    max_total: usize,
) -> Vec<Vec<(usize, Prepared)>> {
    let mut groups: Vec<Vec<(usize, Prepared)>> = Vec::new();
    for entry in entries {
        let header = entry.1.trace_header.as_deref();
        let group = if ordered {
            groups.last_mut().filter(|group| group[0].1.trace_header.as_deref() == header)
        } else {
            groups.iter_mut().find(|group| group[0].1.trace_header.as_deref() == header)
        };
        match group {
            Some(group) => group.push(entry),
            None => groups.push(vec![entry]),
        }
    }
    groups.into_iter().flat_map(|group| chunk_by_size(group, max_total)).collect()
}

#[cfg(test)]
mod soak;
#[cfg(test)]
mod tests;
