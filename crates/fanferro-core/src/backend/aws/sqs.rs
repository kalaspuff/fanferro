//! SQS adapter.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use aws_config::retry::RetryConfig;
use aws_sdk_sqs::types::{
    ChangeMessageVisibilityBatchRequestEntry, DeleteMessageBatchRequestEntry, MessageAttributeValue,
    MessageSystemAttributeName, MessageSystemAttributeNameForSends, MessageSystemAttributeValue, QueueAttributeName,
    SendMessageBatchRequestEntry,
};
use aws_smithy_runtime::client::retries::RetryPartition;
use aws_smithy_runtime_api::client::interceptors::context::{Error as ContextError, InterceptorContext};
use aws_smithy_runtime_api::client::orchestrator::{HttpResponse, OrchestratorError};
use aws_smithy_runtime_api::client::result::ConnectorError;
use aws_smithy_runtime_api::client::retries::classifiers::{ClassifyRetry, RetryAction, RetryClassifierPriority};
use aws_smithy_types::Blob;
use aws_smithy_types::timeout::TimeoutConfig;
use bytes::Bytes;
use time::OffsetDateTime;
use tokio::time::Instant;

use super::answers::is_foreign;
use super::errors::map_sdk_error;
use super::{ARRIVAL, upload_timeouts};
use crate::backend::{
    BatchEntryError, BatchResult, ReceiveRequest, ReceivedMessage, SendOutput, SendRequest, SqsApi, StringMap,
    SystemAttributes, VisibilityChange,
};
use crate::error::{Error, Result};
use crate::types::attributes::attributes_encoded_len;
use crate::types::{AttributeData, AttributeValue, MessageAttributes};
use crate::util::whole_seconds;

/// SQS backed by the AWS SDK.
#[derive(Clone, Debug)]
pub struct AwsSqs {
    client: aws_sdk_sqs::Client,
    receives: RetryPartition,
}

impl AwsSqs {
    /// Wraps an SDK client. `receives` is the retry quota of repeated receives: in an outage they use theirs up,
    /// which must not leave the other calls without retries.
    pub fn new(client: aws_sdk_sqs::Client, receives: RetryPartition) -> Self {
        Self { client, receives }
    }
}

/// How often the SDK tries a receive that its caller repeats: once more, for a connection that broke or a
/// failure in passing, which nobody needs to hear of.
const REPEATED_ATTEMPTS: u32 = 2;

/// How soon a receive that its caller repeats must have failed for the SDK to try it again by itself.
const SOON: Duration = Duration::from_secs(5);

/// How long the answer to a receive may take beyond the wait for messages, at least.
const ANSWER: Duration = Duration::from_secs(15);

/// The time that a retry of a receive must have beyond the wait for messages.
const MARGIN: Duration = Duration::from_secs(5);

/// Whether a receive that failed is tried again, besides what others say of the failure.
#[derive(Clone, Debug)]
struct Repeats {
    /// Not after this moment.
    until: Option<Instant>,
    /// Until when it is although there was no answer; `None` for not at all. A long poll waits for one for 35 s: with
    /// the SDK's five attempts, a receive loop whose network is gone would know, and say, nothing of it for three
    /// minutes, and whoever called `peek()` would wait as long.
    after_silence: Option<Instant>,
    /// See [`ReceiveRequest::unanswered`].
    unanswered: Option<Arc<AtomicBool>>,
}

impl Repeats {
    /// For a receive that begins now.
    fn new(repeats: bool, wait: Duration, timeouts: &TimeoutConfig) -> Self {
        let now = Instant::now();
        // One that is cut off in the middle goes on at SQS, and the messages it takes stay invisible.
        let enough = timeouts.operation_timeout().map(|operation| now + operation.saturating_sub(wait + MARGIN));
        let soon = repeats.then(|| now + SOON);
        // Time for one attempt without an answer, not for two.
        let after_silence = (!repeats).then(|| now + timeouts.read_timeout().unwrap_or(wait + ANSWER).mul_f64(1.5));
        Self { until: enough.into_iter().chain(soon).min(), after_silence, unanswered: None }
    }
}

/// Whether SQS itself says that it did not do what it was asked: not a proxy on the way to it, nor a server error.
fn is_refusal(error: &OrchestratorError<ContextError>, response: Option<&HttpResponse>) -> bool {
    error.is_operation_error()
        && response.is_some_and(|response| response.status().is_client_error() && !is_foreign(response, false))
}

impl ClassifyRetry for Repeats {
    fn name(&self) -> &'static str {
        "fanferro::Repeats"
    }

    fn priority(&self) -> RetryClassifierPriority {
        // After `Refusals` and `Answers`, whose say this overrules.
        RetryClassifierPriority::run_after(RetryClassifierPriority::run_after(
            RetryClassifierPriority::transient_error_classifier(),
        ))
    }

    fn classify_retry(&self, context: &InterceptorContext) -> RetryAction {
        let Some(Err(error)) = context.output_or_error() else { return RetryAction::NoActionIndicated };
        if let Some(unanswered) = &self.unanswered
            && !is_refusal(error, context.response())
        {
            unanswered.store(true, Ordering::SeqCst);
        }
        let silence = error.is_timeout_error() || error.as_connector_error().is_some_and(ConnectorError::is_timeout);
        let now = Instant::now();
        if self.until.is_some_and(|until| now > until) || silence && self.after_silence.is_none_or(|until| now > until)
        {
            RetryAction::RetryForbidden
        } else {
            RetryAction::NoActionIndicated
        }
    }
}

fn duration_secs_i32(duration: Duration) -> i32 {
    i32::try_from(duration.as_secs()).unwrap_or(i32::MAX)
}

/// A visibility timeout, delay or wait time in whole seconds, rounded up (never shorter than
/// requested).
fn timeout_secs_i32(duration: Duration) -> i32 {
    duration_secs_i32(whole_seconds(duration))
}

/// Converts an attribute for a request (moving its strings, without copying them).
fn to_sdk_attribute(value: AttributeValue) -> Result<MessageAttributeValue> {
    let (data_type, data) = value.into_parts();
    let builder = MessageAttributeValue::builder().data_type(data_type);
    let builder = match data {
        AttributeData::Text(text) => builder.string_value(text),
        AttributeData::Binary(bytes) => builder.binary_value(Blob::new(Vec::from(bytes))),
    };
    builder.build().map_err(|err| Error::validation(format!("invalid message attribute: {err}")))
}

fn to_sdk_attributes(attributes: MessageAttributes) -> Result<Option<HashMap<String, MessageAttributeValue>>> {
    if attributes.is_empty() {
        return Ok(None);
    }
    attributes.into_iter().map(|(name, value)| Ok((name, to_sdk_attribute(value)?))).collect::<Result<_>>().map(Some)
}

/// Converts a received attribute (moving its strings, without copying them).
fn from_sdk_attribute(value: MessageAttributeValue) -> Option<AttributeValue> {
    let data = match (value.string_value, value.binary_value) {
        (Some(text), _) => AttributeData::Text(text),
        (None, Some(binary)) => AttributeData::Binary(Bytes::from(binary.into_inner())),
        (None, None) => return None,
    };
    AttributeValue::with_type(value.data_type, data).ok()
}

fn trace_header_attribute(header: &str) -> Result<MessageSystemAttributeValue> {
    MessageSystemAttributeValue::builder()
        .data_type("String")
        .string_value(header)
        .build()
        .map_err(|err| Error::validation(format!("invalid trace header: {err}")))
}

fn millis_to_time(value: Option<&String>) -> Option<OffsetDateTime> {
    let millis: i128 = value?.parse().ok()?;
    OffsetDateTime::from_unix_timestamp_nanos(millis.checked_mul(1_000_000)?).ok()
}

/// Converts a received message, moving its strings (bodies of up to 1 MiB) instead of copying them.
fn to_received(message: aws_sdk_sqs::types::Message) -> Option<ReceivedMessage> {
    let mut system = message.attributes.unwrap_or_default();
    let mut take = |name: MessageSystemAttributeName| system.remove(&name);
    let attributes = message
        .message_attributes
        .map(|attrs| attrs.into_iter().filter_map(|(name, value)| Some((name, from_sdk_attribute(value)?))).collect())
        .unwrap_or_default();
    Some(ReceivedMessage {
        message_id: message.message_id?,
        receipt_handle: message.receipt_handle?,
        body: message.body.unwrap_or_default(),
        md5_of_body: message.md5_of_body,
        attributes,
        md5_of_message_attributes: message.md5_of_message_attributes,
        system: SystemAttributes {
            approximate_receive_count: take(MessageSystemAttributeName::ApproximateReceiveCount)
                .and_then(|v| v.parse().ok())
                .unwrap_or(1),
            sent_timestamp: millis_to_time(take(MessageSystemAttributeName::SentTimestamp).as_ref()),
            approximate_first_receive_timestamp: millis_to_time(
                take(MessageSystemAttributeName::ApproximateFirstReceiveTimestamp).as_ref(),
            ),
            sender_id: take(MessageSystemAttributeName::SenderId),
            message_group_id: take(MessageSystemAttributeName::MessageGroupId),
            message_deduplication_id: take(MessageSystemAttributeName::MessageDeduplicationId),
            sequence_number: take(MessageSystemAttributeName::SequenceNumber),
            aws_trace_header: take(MessageSystemAttributeName::AwsTraceHeader),
            dead_letter_queue_source_arn: take(MessageSystemAttributeName::DeadLetterQueueSourceArn),
        },
    })
}

fn batch_error(entry: &aws_sdk_sqs::types::BatchResultErrorEntry) -> BatchEntryError {
    BatchEntryError {
        code: entry.code().to_string(),
        message: entry.message().map(str::to_string),
        sender_fault: entry.sender_fault(),
    }
}

/// Builds per-entry results from successful ids and failures (ids are entry indexes).
fn collect_batch<T>(
    count: usize,
    successes: impl IntoIterator<Item = (String, T)>,
    failures: impl IntoIterator<Item = (String, BatchEntryError)>,
) -> BatchResult<T> {
    let mut results: Vec<Option<std::result::Result<T, BatchEntryError>>> = (0..count).map(|_| None).collect();
    for (id, value) in successes {
        if let Some(slot) = id.parse::<usize>().ok().and_then(|index| results.get_mut(index)) {
            *slot = Some(Ok(value));
        }
    }
    for (id, error) in failures {
        if let Some(slot) = id.parse::<usize>().ok().and_then(|index| results.get_mut(index)) {
            *slot = Some(Err(error));
        }
    }
    results
        .into_iter()
        .map(|slot| {
            slot.unwrap_or_else(|| {
                Err(BatchEntryError {
                    code: "MissingBatchResult".into(),
                    message: Some("the service returned no result for this entry".into()),
                    sender_fault: false,
                })
            })
        })
        .collect()
}

fn to_string_map(attributes: Option<&HashMap<QueueAttributeName, String>>) -> StringMap {
    attributes.map(|map| map.iter().map(|(k, v)| (k.as_str().to_string(), v.clone())).collect()).unwrap_or_default()
}

fn to_queue_attributes(attributes: &StringMap) -> Option<HashMap<QueueAttributeName, String>> {
    if attributes.is_empty() {
        return None;
    }
    Some(attributes.iter().map(|(k, v)| (QueueAttributeName::from(k.as_str()), v.clone())).collect())
}

#[async_trait]
impl SqsApi for AwsSqs {
    async fn send_message(&self, queue_url: &str, request: SendRequest) -> Result<SendOutput> {
        let size = request.body.len() + attributes_encoded_len(&request.attributes);
        let mut call = self
            .client
            .send_message()
            .queue_url(queue_url)
            .message_body(request.body)
            .set_message_attributes(to_sdk_attributes(request.attributes)?)
            .set_delay_seconds(request.delay.map(timeout_secs_i32))
            .set_message_group_id(request.group_id)
            .set_message_deduplication_id(request.deduplication_id);
        if let Some(header) = &request.trace_header {
            call = call.message_system_attributes(
                MessageSystemAttributeNameForSends::AwsTraceHeader,
                trace_header_attribute(header)?,
            );
        }
        let output = match upload_timeouts(self.client.config().timeout_config(), size) {
            Some(timeouts) => {
                let timeouts = aws_sdk_sqs::config::Builder::default().timeout_config(timeouts);
                call.customize().config_override(timeouts).send().await
            }
            None => call.send().await,
        }
        .map_err(|err| map_sdk_error("sqs", "SendMessage", err))?;
        Ok(SendOutput {
            message_id: output.message_id().unwrap_or_default().to_string(),
            sequence_number: output.sequence_number().map(str::to_string),
            md5_of_body: output.md5_of_message_body().map(str::to_string),
            md5_of_message_attributes: output.md5_of_message_attributes().map(str::to_string),
        })
    }

    async fn send_message_batch(&self, queue_url: &str, entries: Vec<SendRequest>) -> Result<BatchResult<SendOutput>> {
        let count = entries.len();
        let size = entries.iter().map(|entry| entry.body.len() + attributes_encoded_len(&entry.attributes)).sum();
        let mut sdk_entries = Vec::with_capacity(count);
        for (index, entry) in entries.into_iter().enumerate() {
            let mut builder = SendMessageBatchRequestEntry::builder()
                .id(index.to_string())
                .message_body(entry.body)
                .set_message_attributes(to_sdk_attributes(entry.attributes)?)
                .set_delay_seconds(entry.delay.map(timeout_secs_i32))
                .set_message_group_id(entry.group_id)
                .set_message_deduplication_id(entry.deduplication_id);
            if let Some(header) = &entry.trace_header {
                builder = builder.message_system_attributes(
                    MessageSystemAttributeNameForSends::AwsTraceHeader,
                    trace_header_attribute(header)?,
                );
            }
            sdk_entries.push(builder.build().map_err(|err| Error::validation(format!("invalid batch entry: {err}")))?);
        }
        let call = self.client.send_message_batch().queue_url(queue_url).set_entries(Some(sdk_entries));
        let output = match upload_timeouts(self.client.config().timeout_config(), size) {
            Some(timeouts) => {
                let timeouts = aws_sdk_sqs::config::Builder::default().timeout_config(timeouts);
                call.customize().config_override(timeouts).send().await
            }
            None => call.send().await,
        }
        .map_err(|err| map_sdk_error("sqs", "SendMessageBatch", err))?;
        Ok(collect_batch(
            count,
            output.successful().iter().map(|entry| {
                (
                    entry.id().to_string(),
                    SendOutput {
                        message_id: entry.message_id().to_string(),
                        sequence_number: entry.sequence_number().map(str::to_string),
                        md5_of_body: Some(entry.md5_of_message_body().to_string()),
                        md5_of_message_attributes: entry.md5_of_message_attributes().map(str::to_string),
                    },
                )
            }),
            output.failed().iter().map(|entry| (entry.id().to_string(), batch_error(entry))),
        ))
    }

    async fn receive_messages(&self, request: ReceiveRequest) -> Result<Vec<ReceivedMessage>> {
        let wait = request.wait_time.min(Duration::from_secs(20));
        let timeouts = receive_timeouts(self.client.config().timeout_config(), wait);
        let repeats = Repeats { unanswered: request.unanswered, ..Repeats::new(request.repeats, wait, &timeouts) };
        let mut override_config =
            aws_sdk_sqs::config::Builder::default().timeout_config(timeouts).retry_classifier(repeats);
        if request.repeats {
            let retries = self.client.config().retry_config().cloned().unwrap_or_else(RetryConfig::standard);
            let attempts = retries.max_attempts().min(REPEATED_ATTEMPTS);
            override_config = override_config
                .retry_config(retries.with_max_attempts(attempts))
                .retry_partition(self.receives.clone());
        }
        let output = self
            .client
            .receive_message()
            .queue_url(&request.queue_url)
            .max_number_of_messages(i32::from(request.max_messages.clamp(1, 10)))
            .wait_time_seconds(timeout_secs_i32(wait))
            .set_visibility_timeout(request.visibility_timeout.map(timeout_secs_i32))
            .set_receive_request_attempt_id(request.attempt_id)
            .message_system_attribute_names(MessageSystemAttributeName::All)
            .message_attribute_names("All")
            .customize()
            .config_override(override_config)
            .send()
            .await
            .map_err(|err| map_sdk_error("sqs", "ReceiveMessage", err))?;
        Ok(output.messages.unwrap_or_default().into_iter().filter_map(to_received).collect())
    }

    async fn delete_message_batch(&self, queue_url: &str, receipt_handles: Vec<String>) -> Result<BatchResult<()>> {
        let count = receipt_handles.len();
        let entries = receipt_handles
            .into_iter()
            .enumerate()
            .map(|(index, handle)| {
                DeleteMessageBatchRequestEntry::builder()
                    .id(index.to_string())
                    .receipt_handle(handle)
                    .build()
                    .map_err(|err| Error::validation(format!("invalid delete entry: {err}")))
            })
            .collect::<Result<Vec<_>>>()?;
        let output = self
            .client
            .delete_message_batch()
            .queue_url(queue_url)
            .set_entries(Some(entries))
            .send()
            .await
            .map_err(|err| map_sdk_error("sqs", "DeleteMessageBatch", err))?;
        Ok(collect_batch(
            count,
            output.successful().iter().map(|entry| (entry.id().to_string(), ())),
            output.failed().iter().map(|entry| (entry.id().to_string(), batch_error(entry))),
        ))
    }

    async fn change_visibility_batch(
        &self,
        queue_url: &str,
        entries: Vec<VisibilityChange>,
    ) -> Result<BatchResult<()>> {
        let count = entries.len();
        let sdk_entries = entries
            .into_iter()
            .enumerate()
            .map(|(index, entry)| {
                ChangeMessageVisibilityBatchRequestEntry::builder()
                    .id(index.to_string())
                    .receipt_handle(entry.receipt_handle)
                    .visibility_timeout(timeout_secs_i32(entry.timeout))
                    .build()
                    .map_err(|err| Error::validation(format!("invalid visibility entry: {err}")))
            })
            .collect::<Result<Vec<_>>>()?;
        // Not retried by the SDK: a change whose answer was lost may have been applied, and sent
        // again it could make visible a message that was received again since (a standard queue
        // takes earlier receipt handles). Heartbeats and the settle loop retry what they can.
        let output = self
            .client
            .change_message_visibility_batch()
            .queue_url(queue_url)
            .set_entries(Some(sdk_entries))
            .customize()
            .config_override(aws_sdk_sqs::config::Builder::default().retry_config(RetryConfig::disabled()))
            .send()
            .await
            .map_err(|err| map_sdk_error("sqs", "ChangeMessageVisibilityBatch", err))?;
        Ok(collect_batch(
            count,
            output.successful().iter().map(|entry| (entry.id().to_string(), ())),
            output.failed().iter().map(|entry| (entry.id().to_string(), batch_error(entry))),
        ))
    }

    async fn get_queue_url(&self, name: &str, owner_account_id: Option<&str>) -> Result<String> {
        let output = self
            .client
            .get_queue_url()
            .queue_name(name)
            .set_queue_owner_aws_account_id(owner_account_id.map(str::to_string))
            .send()
            .await
            .map_err(|err| map_sdk_error("sqs", "GetQueueUrl", err))?;
        output.queue_url().map(str::to_string).ok_or_else(|| Error::validation("GetQueueUrl returned no URL"))
    }

    async fn get_queue_attributes(&self, queue_url: &str) -> Result<StringMap> {
        let output = self
            .client
            .get_queue_attributes()
            .queue_url(queue_url)
            .attribute_names(QueueAttributeName::All)
            .send()
            .await
            .map_err(|err| map_sdk_error("sqs", "GetQueueAttributes", err))?;
        Ok(to_string_map(output.attributes()))
    }

    async fn create_queue(&self, name: &str, attributes: &StringMap, tags: &StringMap) -> Result<String> {
        let output = self
            .client
            .create_queue()
            .queue_name(name)
            .set_attributes(to_queue_attributes(attributes))
            .set_tags((!tags.is_empty()).then(|| tags.iter().map(|(k, v)| (k.clone(), v.clone())).collect()))
            .send()
            .await
            .map_err(|err| map_sdk_error("sqs", "CreateQueue", err))?;
        output.queue_url().map(str::to_string).ok_or_else(|| Error::validation("CreateQueue returned no URL"))
    }

    async fn set_queue_attributes(&self, queue_url: &str, attributes: &StringMap) -> Result<()> {
        if attributes.is_empty() {
            return Ok(());
        }
        self.client
            .set_queue_attributes()
            .queue_url(queue_url)
            .set_attributes(to_queue_attributes(attributes))
            .send()
            .await
            .map_err(|err| map_sdk_error("sqs", "SetQueueAttributes", err))?;
        Ok(())
    }

    async fn list_queue_tags(&self, queue_url: &str) -> Result<StringMap> {
        let output = self
            .client
            .list_queue_tags()
            .queue_url(queue_url)
            .send()
            .await
            .map_err(|err| map_sdk_error("sqs", "ListQueueTags", err))?;
        Ok(output.tags().map(|tags| tags.iter().map(|(k, v)| (k.clone(), v.clone())).collect()).unwrap_or_default())
    }

    async fn tag_queue(&self, queue_url: &str, tags: &StringMap) -> Result<()> {
        if tags.is_empty() {
            return Ok(());
        }
        self.client
            .tag_queue()
            .queue_url(queue_url)
            .set_tags(Some(tags.iter().map(|(k, v)| (k.clone(), v.clone())).collect()))
            .send()
            .await
            .map_err(|err| map_sdk_error("sqs", "TagQueue", err))?;
        Ok(())
    }

    async fn delete_queue(&self, queue_url: &str) -> Result<()> {
        self.client
            .delete_queue()
            .queue_url(queue_url)
            .send()
            .await
            .map_err(|err| map_sdk_error("sqs", "DeleteQueue", err))?;
        Ok(())
    }

    async fn purge_queue(&self, queue_url: &str) -> Result<()> {
        self.client
            .purge_queue()
            .queue_url(queue_url)
            .send()
            .await
            .map_err(|err| map_sdk_error("sqs", "PurgeQueue", err))?;
        Ok(())
    }
}

/// The timeouts of a receive that waits for messages this long.
///
/// Long polls must not be cut short by user-configured read, attempt or operation timeouts (unset fields of an
/// override inherit the client's): a poll cut short stays open on the server, where it may still take messages that
/// then stay invisible.
fn receive_timeouts(configured: Option<&TimeoutConfig>, wait: Duration) -> TimeoutConfig {
    let budget = wait + ANSWER;
    let at_least = |timeout: Option<Duration>, budget: Duration| timeout.map_or(budget, |timeout| timeout.max(budget));
    let read = at_least(configured.and_then(TimeoutConfig::read_timeout), budget);
    // After the read timeout, which tells a silence from a consumer that stops (see `connections`).
    let attempt = read + Duration::from_secs(1);
    // The default is no wish of anybody's: messages of an answer that took so long would be visible to others again.
    let wished = configured.and_then(|configured| {
        let default = configured.read_timeout().map(|read| read + Duration::from_secs_f64(ARRIVAL));
        configured.operation_attempt_timeout().filter(|attempt| Some(*attempt) != default)
    });
    let mut timeouts = TimeoutConfig::builder().read_timeout(read).operation_attempt_timeout(at_least(wished, attempt));
    if let Some(operation) = configured.and_then(TimeoutConfig::operation_timeout) {
        timeouts = timeouts.operation_timeout(operation.max(attempt));
    }
    timeouts.build()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use aws_smithy_runtime_api::client::interceptors::context::Input;
    use aws_smithy_runtime_api::client::orchestrator::OrchestratorError;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    use super::*;
    use crate::backend::aws::answers::tests::{answering, connect};
    use crate::backend::aws::{
        AwsConfig, RetrySettings, StaticCredentials, TimeoutSettings, connect_for_test, timeout_config,
    };

    /// A server that answers every request with a server error, and counts them.
    async fn failing_server() -> (String, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let counted = requests.clone();
        tokio::spawn(async move {
            while let Ok((connection, _)) = listener.accept().await {
                let requests = counted.clone();
                tokio::spawn(async move {
                    let mut connection = BufReader::new(connection);
                    loop {
                        let mut length = 0;
                        loop {
                            let mut line = String::new();
                            if connection.read_line(&mut line).await.unwrap_or(0) == 0 {
                                return;
                            }
                            let line = line.trim_end();
                            if line.is_empty() {
                                break;
                            }
                            if let Some((name, value)) = line.split_once(':')
                                && name.eq_ignore_ascii_case("content-length")
                            {
                                length = value.trim().parse().unwrap();
                            }
                        }
                        let mut body = vec![0; length];
                        connection.read_exact(&mut body).await.unwrap();
                        requests.fetch_add(1, Ordering::SeqCst);
                        let error = r#"{"__type":"InternalError","message":"internal error"}"#;
                        let response = format!(
                            "HTTP/1.1 500 Internal Server Error\r\nContent-Type: application/x-amz-json-1.0\r\n\
                             Content-Length: {}\r\n\r\n{error}",
                            error.len()
                        );
                        connection.get_mut().write_all(response.as_bytes()).await.unwrap();
                    }
                });
            }
        });
        (format!("http://{address}"), requests)
    }

    #[tokio::test]
    async fn visibility_changes_are_not_retried_by_the_sdk() {
        let (endpoint, requests) = failing_server().await;
        let config = AwsConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some(endpoint.clone()),
            credentials: Some(StaticCredentials {
                access_key_id: "test".into(),
                secret_access_key: "test".into(),
                session_token: None,
            }),
            retry: RetrySettings {
                max_attempts: 3,
                initial_backoff: 0.01,
                max_backoff: 0.01,
                ..RetrySettings::default()
            },
            ..AwsConfig::default()
        };
        let backend = connect_for_test(&config).await.unwrap();
        let queue_url = format!("{endpoint}/000000000000/work");
        // Other calls are retried.
        backend.sqs.get_queue_attributes(&queue_url).await.unwrap_err();
        assert_eq!(requests.swap(0, Ordering::SeqCst), 3);
        let entries = vec![VisibilityChange { receipt_handle: "h".into(), timeout: Duration::ZERO }];
        let error = backend.sqs.change_visibility_batch(&queue_url, entries).await.unwrap_err();
        assert!(error.is_retryable(), "{error:?}");
        assert_eq!(requests.load(Ordering::SeqCst), 1, "a change that may have been applied is not sent again");
    }

    #[test]
    fn timestamps_out_of_range_are_left_out() {
        // 38 digits fit an i128, but not once multiplied into nanoseconds.
        let huge = "9".repeat(38);
        assert_eq!(millis_to_time(Some(&huge)), None);
        assert_eq!(millis_to_time(Some(&format!("-{huge}"))), None);
        assert_eq!(millis_to_time(Some(&"1545082649183".to_string())).map(|time| time.year()), Some(2018));
    }

    #[test]
    fn collect_batch_aligns_results_by_id() {
        let results = collect_batch(
            3,
            vec![("2".to_string(), "c"), ("0".to_string(), "a")],
            vec![("1".to_string(), BatchEntryError { code: "X".into(), message: None, sender_fault: true })],
        );
        assert_eq!(results[0], Ok("a"));
        assert!(results[1].is_err());
        assert_eq!(results[2], Ok("c"));
    }

    #[test]
    fn missing_results_are_retryable_errors() {
        let results: BatchResult<()> = collect_batch(2, vec![("0".to_string(), ())], vec![]);
        let error = results[1].clone().unwrap_err();
        assert!(error.is_retryable());
    }

    #[test]
    fn timestamps_are_parsed_from_millis() {
        let parsed = millis_to_time(Some(&"1700000000123".to_string())).unwrap();
        assert_eq!(parsed.unix_timestamp(), 1_700_000_000);
        assert_eq!(parsed.millisecond(), 123);
        assert!(millis_to_time(Some(&"nope".to_string())).is_none());
    }

    #[test]
    fn a_receive_without_an_answer_ends_with_the_read_timeout() {
        let seconds = Duration::from_secs;
        let short = TimeoutConfig::builder()
            .read_timeout(seconds(10))
            .operation_attempt_timeout(seconds(5))
            .operation_timeout(seconds(5));
        let long = TimeoutConfig::builder().read_timeout(seconds(60)).operation_attempt_timeout(seconds(90));
        for (configured, read, attempt, operation) in [
            (None, 35, 36, None),
            (Some(short.build()), 35, 36, Some(36)),
            (Some(long.build()), 60, 90, None),
            (Some(TimeoutConfig::builder().read_timeout(seconds(60)).build()), 60, 61, None),
            (Some(timeout_config(&TimeoutSettings::default()).unwrap()), 35, 36, None),
        ] {
            let timeouts = receive_timeouts(configured.as_ref(), seconds(20));
            assert_eq!(timeouts.read_timeout(), Some(seconds(read)), "{configured:?}");
            assert_eq!(timeouts.operation_attempt_timeout(), Some(seconds(attempt)), "{configured:?}");
            assert_eq!(timeouts.operation_timeout(), operation.map(seconds), "{configured:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_receive_is_tried_again_only_while_there_is_time_for_all_of_it() {
        let seconds = Duration::from_secs;
        let mut context = InterceptorContext::new(Input::erase(()));
        context.set_output_or_error(Err(OrchestratorError::timeout("16 s".into())));
        let [none, short, long] = [None, Some(17), Some(60)].map(|operation: Option<u64>| {
            let mut timeouts = TimeoutConfig::builder().read_timeout(seconds(16));
            timeouts.set_operation_timeout(operation.map(seconds));
            Repeats::new(false, seconds(1), &timeouts.build())
        });
        for (elapsed, tight) in [(11, RetryAction::NoActionIndicated), (5, RetryAction::RetryForbidden)] {
            tokio::time::advance(seconds(elapsed)).await;
            assert_eq!(short.classify_retry(&context), tight, "of 17 s, {elapsed} s later");
            assert_eq!(long.classify_retry(&context), RetryAction::NoActionIndicated);
            assert_eq!(none.classify_retry(&context), RetryAction::NoActionIndicated);
        }
        // Two attempts without an answer, 16 s each, are enough to say so.
        tokio::time::advance(seconds(16)).await;
        assert_eq!(none.classify_retry(&context), RetryAction::RetryForbidden);
        context.set_output_or_error(Err(OrchestratorError::connector(ConnectorError::io("reset".into()))));
        assert_eq!(none.classify_retry(&context), RetryAction::NoActionIndicated, "that is an answer of a kind");
        // Two of whatever length somebody chose.
        context.set_output_or_error(Err(OrchestratorError::timeout("60 s".into())));
        let long = Repeats::new(false, seconds(1), &TimeoutConfig::builder().read_timeout(seconds(60)).build());
        tokio::time::advance(seconds(60)).await;
        assert_eq!(long.classify_retry(&context), RetryAction::NoActionIndicated);
        tokio::time::advance(seconds(60)).await;
        assert_eq!(long.classify_retry(&context), RetryAction::RetryForbidden);
    }

    #[tokio::test]
    async fn a_receive_that_is_repeated_anyway_is_tried_again_once() {
        // What broke in passing is mended without a word; more is for the receive loop to say.
        for (repeats, attempts) in [(false, 3), (true, 2)] {
            let (endpoint, requests) = answering("503 Service Unavailable", "").await;
            let request = ReceiveRequest {
                queue_url: "http://sqs/1/q".into(),
                max_messages: 10,
                wait_time: Duration::from_secs(20),
                visibility_timeout: None,
                attempt_id: None,
                repeats,
                unanswered: None,
            };
            connect(endpoint).await.sqs.receive_messages(request).await.unwrap_err();
            assert_eq!(requests.load(Ordering::SeqCst), attempts, "repeats: {repeats}");
        }
    }

    #[tokio::test]
    async fn a_receive_tells_whether_sqs_may_have_taken_messages_without_an_answer() {
        const DENIED: &str = r#"{"__type": "com.amazonaws.sqs#AccessDeniedException", "message": "no"}"#;
        for (status, body, lost) in [
            ("503 Service Unavailable", "", true),
            ("200 OK", "<html>", true),
            ("403 Forbidden", "<html>", true), // a proxy's
            ("400 Bad Request", DENIED, false),
            ("200 OK", "{}", false),
        ] {
            let (endpoint, _) = answering(status, body).await;
            let unanswered = Arc::new(AtomicBool::new(false));
            let request = ReceiveRequest {
                queue_url: "http://sqs/1/q".into(),
                max_messages: 10,
                wait_time: Duration::ZERO,
                visibility_timeout: None,
                attempt_id: None,
                repeats: false,
                unanswered: Some(unanswered.clone()),
            };
            let _ = connect(endpoint).await.sqs.receive_messages(request).await;
            assert_eq!(unanswered.load(Ordering::SeqCst), lost, "{status} {body}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_receive_that_is_repeated_anyway_is_not_tried_again_after_a_silence() {
        type Failure = OrchestratorError<aws_smithy_runtime_api::client::interceptors::context::Error>;
        let repeats = Repeats::new(true, Duration::from_secs(20), &TimeoutConfig::disabled());
        let classify = |error: Failure| {
            let mut context = InterceptorContext::new(Input::erase(()));
            context.set_output_or_error(Err(error));
            repeats.classify_retry(&context)
        };
        // No answer within the time of the call, no connection within its own, and one that was reset.
        assert_eq!(classify(OrchestratorError::timeout("35 s".into())), RetryAction::RetryForbidden);
        let connecting = ConnectorError::timeout("3 s".into());
        assert_eq!(classify(OrchestratorError::connector(connecting)), RetryAction::RetryForbidden);
        let reset = || OrchestratorError::connector(ConnectorError::io("reset".into()));
        assert_eq!(classify(reset()), RetryAction::NoActionIndicated);
        // Nor when it took long to fail, as with a gateway that gives up on it.
        tokio::time::advance(Duration::from_secs(30)).await;
        assert_eq!(classify(reset()), RetryAction::RetryForbidden);
    }
}
