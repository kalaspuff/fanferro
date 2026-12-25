//! In-memory backend: an in-process broker with SQS, SNS and S3 semantics.
//!
//! It exists for fast, deterministic tests (fanferro's own and its users'), so it models
//! the behaviour that matters to message processing rather than every API detail:
//!
//! * SQS: visibility timeouts, receipt handles, receive counts, long polling, per-message
//!   and queue delays (in whole seconds, rounded up as the AWS adapter rounds them), redrive to a
//!   dead-letter queue (`RedrivePolicy`), FIFO ordering per message group, FIFO deduplication
//!   (explicit and content based, per queue or per message group as `DeduplicationScope` says),
//!   batch operations, MD5 digests.
//! * SNS: topics (standard and FIFO), SQS subscriptions with raw and notification (JSON)
//!   delivery, filter policies (see [`filter_policy`]), FIFO deduplication, dead-letter queues of
//!   subscriptions for what their queues do not take, and the confirmation of subscriptions made
//!   by someone else than the queue's owner.
//! * S3: buckets and objects, presigned URLs (`memory://` scheme, resolvable only by the
//!   in-memory HTTP fetcher).
//!
//! Calls can be made to fail as AWS would fail them, for tests (see [`faults`]).
//!
//! Queues, topics, subscriptions and buckets belong to accounts, and every client acts as one
//! ([`MemoryBroker::backend_for`]): what it does with another account's queues and topics, and what
//! SNS delivers (to queues of the topic's own account too), needs their policies' permission
//! (see `access`). IAM policies of users and roles and the policies of KMS keys are not modelled.
//!
//! Time uses `tokio::time::Instant`, so tests can pause and advance the clock.

mod access;
mod delivery;
pub mod faults;
pub mod filter_policy;
mod sns_signing;
mod store;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tokio::sync::Notify;
use tokio::time::Instant;

use super::{
    Backend, BackendKind, BatchEntryError, BatchResult, HttpFetch, IN_FLIGHT_LIMIT, IdentityApi, ObjectStoreApi,
    PublishOutput, PublishRequest, PutOptions, ReceiveRequest, ReceivedMessage, SendOutput, SendRequest, SnsApi,
    SqsApi, StringMap, SubscriptionInfo, SystemAttributes, VisibilityChange,
};
use crate::error::{AwsError, AwsErrorKind, Error, Result};
use crate::transport::SQS_MAX_BATCH_SIZE;
use crate::transport::sns_signature::{SignedDocument, is_fifo_topic};
use crate::types::attributes::BaseType;
use crate::types::attributes::{
    MAX_ATTRIBUTES, NumberRefusal, attributes_encoded_len, md5_of_attributes, md5_of_body, number_refusal,
    validate_each_attribute,
};
use crate::types::text::is_sqs_safe_text;
use crate::types::{AttributeData, AttributeValue, MessageAttributes, arn};
use crate::util::whole_seconds;
use access::{Caller, Decision, Policy, Request};
use delivery::{Confirmation, Notice, Subscription, account_of, dead_letter_target};
use faults::{Fault, FaultState, Faults, queue_name, subscription_topic, topic_name};
use filter_policy::{FilterPolicy, FilterScope};
use store::{Dedup, Messages, StoredMessage};

const DEFAULT_MAX_MESSAGE_SIZE: usize = 1_048_576;
const DEFAULT_TOPIC_MAX_MESSAGE_SIZE: usize = 262_144;

fn aws_error(
    service: &'static str,
    operation: &'static str,
    kind: AwsErrorKind,
    code: &str,
    message: impl Into<String>,
) -> Error {
    let status = match kind {
        AwsErrorKind::NotFound => 404,
        AwsErrorKind::AccessDenied => 403,
        _ => 400,
    };
    Error::from(AwsError::new(service, operation, kind, message).with_code(code).with_status(status))
}

/// How long SQS refuses to create a queue again after deleting it, and to purge a queue again.
const SQS_COOLDOWN: Duration = Duration::from_secs(60);

/// What a resource's policy refuses, with IAM's text. SQS writes the action in lower case, SNS its
/// own name in upper case.
fn access_denied(
    service: &'static str,
    operation: &'static str,
    account: &str,
    action: &str,
    resource: &str,
    decision: Decision,
) -> Error {
    let code = if service == "sns" { "AuthorizationError" } else { "AccessDenied" };
    let because = if decision == Decision::Denied {
        "with an explicit deny in a resource-based policy".to_string()
    } else {
        format!("because no resource-based policy allows the {action} action")
    };
    aws_error(
        service,
        operation,
        AwsErrorKind::AccessDenied,
        code,
        format!(
            "User: {} is not authorized to perform: {action} on resource: {resource} {because}",
            access::client_arn(account)
        ),
    )
}

fn queue_not_found(operation: &'static str) -> Error {
    // SQS answers with 400 (SNS and S3 with 404).
    Error::from(
        AwsError::new("sqs", operation, AwsErrorKind::NotFound, "The specified queue does not exist.")
            .with_code("AWS.SimpleQueueService.NonExistentQueue")
            .with_status(400),
    )
}

/// The answer to a short poll of a standard queue with as many messages in flight as SQS allows.
/// AWS documents the code and the status, not the message of the answer.
fn over_limit() -> Error {
    aws_error(
        "sqs",
        "ReceiveMessage",
        AwsErrorKind::Throttling,
        "OverLimit",
        "The maximum number of in flight messages is reached: no more messages can be received until some of them are \
         deleted or visible again.",
    )
}

/// The entry error of a batch call: the service's code and text, without fanferro's formatting.
fn entry_error(error: &Error) -> BatchEntryError {
    match error.aws() {
        Some(aws) => BatchEntryError {
            code: aws.code.clone().unwrap_or_else(|| "InternalError".into()),
            message: aws.message.clone(),
            sender_fault: !aws.kind.is_retryable(),
        },
        None => BatchEntryError { code: "InternalError".into(), message: Some(error.to_string()), sender_fault: false },
    }
}

fn invalid(service: &'static str, operation: &'static str, message: impl Into<String>) -> Error {
    aws_error(service, operation, AwsErrorKind::InvalidRequest, "InvalidParameterValue", message)
}

/// Queue attributes holding whole seconds or bytes, with the values SQS accepts.
const QUEUE_RANGES: [(&str, u64, u64); 6] = [
    ("DelaySeconds", 0, 900),
    ("KmsDataKeyReusePeriodSeconds", 60, 86_400),
    ("MaximumMessageSize", 1024, 1_048_576),
    ("MessageRetentionPeriod", 60, 1_209_600),
    ("ReceiveMessageWaitTimeSeconds", 0, 20),
    ("VisibilityTimeout", 0, 43_200),
];

fn unknown_queue_attribute(operation: &'static str, name: &str) -> Error {
    aws_error(
        "sqs",
        operation,
        AwsErrorKind::InvalidRequest,
        "InvalidAttributeName",
        format!("Unknown Attribute {name}."),
    )
}

fn invalid_queue_attribute(operation: &'static str, name: &str) -> Error {
    aws_error(
        "sqs",
        operation,
        AwsErrorKind::InvalidRequest,
        "InvalidAttributeValue",
        format!("Invalid value for the parameter {name}."),
    )
}

/// As [`invalid_queue_attribute`], with the reason SQS gives.
fn invalid_queue_attribute_because(operation: &'static str, name: &str, reason: &str) -> Error {
    aws_error(
        "sqs",
        operation,
        AwsErrorKind::InvalidRequest,
        "InvalidAttributeValue",
        format!("Invalid value for the parameter {name}. Reason: {reason}"),
    )
}

/// Validates attributes of `CreateQueue` (`existing` is `None`) or `SetQueueAttributes` like SQS:
/// names it does not know, FIFO attributes of a standard queue and `FifoQueue` on an existing queue
/// are unknown attributes; values must be in range. Redrive policies are validated separately.
fn validate_queue_attributes(
    operation: &'static str,
    attributes: &StringMap,
    fifo: bool,
    queue_arn: &str,
    existing: Option<&StringMap>,
) -> Result<()> {
    for (name, value) in attributes {
        let value = value.as_str();
        let valid = if let Some((_, min, max)) = QUEUE_RANGES.iter().find(|(known, ..)| known == name) {
            value.parse::<u64>().is_ok_and(|seconds| (*min..=*max).contains(&seconds))
        } else {
            match name.as_str() {
                "FifoQueue" if existing.is_none() => matches!(value, "true" | "false"),
                "ContentBasedDeduplication" if fifo => matches!(value, "true" | "false"),
                "DeduplicationScope" if fifo => matches!(value, "queue" | "messageGroup"),
                "FifoThroughputLimit" if fifo => matches!(value, "perQueue" | "perMessageGroupId"),
                "SqsManagedSseEnabled" => matches!(value, "true" | "false"),
                "RedriveAllowPolicy" | "Policy" if value.is_empty() => true,
                "RedriveAllowPolicy" => {
                    RedriveAllowPolicy::parse(value, queue_arn).map_err(|refusal| refusal.error(operation, value))?;
                    true
                }
                "Policy" => {
                    Policy::of_queue(value).map_err(|refusal| queue_policy_refused(operation, &refusal))?;
                    true
                }
                "RedrivePolicy" | "KmsMasterKeyId" => true,
                _ => return Err(unknown_queue_attribute(operation, name)),
            }
        };
        if !valid {
            return Err(invalid_queue_attribute(operation, name));
        }
    }
    let current = |name: &str| {
        attributes.get(name).or_else(|| existing.and_then(|existing| existing.get(name))).map(String::as_str)
    };
    if fifo
        && current("FifoThroughputLimit") == Some("perMessageGroupId")
        && current("DeduplicationScope").unwrap_or("queue") != "messageGroup"
    {
        return Err(invalid_queue_attribute_because(
            operation,
            "FifoThroughputLimit",
            "To set FifoThroughputLimit to perMessageGroupId, the DeduplicationScope must be messageGroup.",
        ));
    }
    Ok(())
}

/// SQS's answer to a `Policy` it refuses (docs/parity X7). What it says about the other quotas is not
/// known.
fn queue_policy_refused(operation: &'static str, refusal: &access::Refusal) -> Error {
    match refusal {
        access::Refusal::Statements { count, quota } => invalid(
            "sqs",
            operation,
            format!("{count} statements were found in the submitted policy, max allowed is {quota}"),
        ),
        access::Refusal::Bytes { .. } => invalid("sqs", operation, "Submitted policy is over max allowed size."),
        access::Refusal::NoResource => {
            invalid_queue_attribute_because(operation, "Policy", "Missing required field Resource.")
        }
        _ => invalid_queue_attribute(operation, "Policy"),
    }
}

/// A queue encrypted with a KMS key is not encrypted with SQS managed keys (SQS reports
/// `SqsManagedSseEnabled=false`), unless the request sets that attribute itself.
fn sse_follows_kms(attributes: &mut StringMap, requested: &StringMap) {
    let kms = attributes.get("KmsMasterKeyId").is_some_and(|key| !key.is_empty());
    if kms && !requested.contains_key("SqsManagedSseEnabled") {
        attributes.insert("SqsManagedSseEnabled".into(), "false".into());
    }
}

#[derive(Debug)]
struct Queue {
    name: String,
    url: String,
    arn: String,
    /// The account that owns the queue.
    owner: String,
    fifo: bool,
    attributes: StringMap,
    /// The `Policy` attribute.
    policy: Option<Policy>,
    tags: StringMap,
    messages: Messages,
    /// How many messages can be in flight ([`MemoryOptions::in_flight_limit`]).
    in_flight_limit: usize,
    /// FIFO deduplication key (see [`Queue::dedup_key`]) -> message id and sequence number.
    dedup: Dedup<(String, Option<String>)>,
    notify: Arc<Notify>,
    /// When the queue was purged last (SQS allows one purge every 60 seconds).
    purged_at: Option<Instant>,
    /// Long polls their clients aborted, which take messages until their wait time ends
    /// ([`MemoryOptions::orphaned_polls`]), oldest first.
    orphans: Vec<Orphan>,
    /// While reads of attributes lag ([`MemoryBroker::lag_queue_attributes`]): when each recent
    /// `SetQueueAttributes` applied, with the attributes from before it, oldest first.
    attribute_history: Vec<(Instant, StringMap)>,
}

/// A `ReceiveMessage` long poll whose client went away while it waited.
#[derive(Clone, Debug)]
struct Orphan {
    /// When the client aborted the poll, or the latest moment the broker served the aborted
    /// polls as of since: it takes a message as of then at the earliest.
    since: Instant,
    until: Instant,
    max_messages: u8,
    visibility_timeout: Option<Duration>,
}

impl Queue {
    /// What a FIFO message is deduplicated by: its deduplication id, within its message group when
    /// the queue's `DeduplicationScope` is `messageGroup` (the same id in two groups is two messages).
    fn dedup_key(&self, group_id: Option<&str>, deduplication_id: &str) -> String {
        match group_id {
            Some(group) if self.attributes.get("DeduplicationScope").map(String::as_str) == Some("messageGroup") => {
                // Neither id may contain a NUL character, so the key cannot be ambiguous.
                format!("{group}\0{deduplication_id}")
            }
            _ => deduplication_id.to_string(),
        }
    }

    /// How many more messages can be in flight.
    fn in_flight_room(&self) -> usize {
        self.in_flight_limit.saturating_sub(self.messages.counts().1)
    }

    fn attribute_secs(&self, name: &str, default: u64) -> u64 {
        self.attributes.get(name).and_then(|value| value.parse().ok()).unwrap_or(default)
    }

    fn max_message_size(&self) -> usize {
        self.attributes.get("MaximumMessageSize").and_then(|v| v.parse().ok()).unwrap_or(DEFAULT_MAX_MESSAGE_SIZE)
    }

    /// Whether the queue's `RedriveAllowPolicy` lets `source_arn` use it as its dead-letter queue.
    fn allows_redrive_from(&self, source_arn: &str) -> bool {
        self.attributes
            .get("RedriveAllowPolicy")
            .and_then(|allow| RedriveAllowPolicy::parse(allow, &self.arn).ok())
            .is_none_or(|allow| allow.allows(source_arn))
    }
}

#[derive(Debug)]
struct Topic {
    /// The account that owns the topic.
    owner: String,
    fifo: bool,
    attributes: StringMap,
    /// The `Policy` attribute.
    policy: Policy,
    tags: StringMap,
    /// FIFO deduplication id -> message id.
    dedup: Dedup<String>,
}

impl Topic {
    fn max_message_size(&self) -> usize {
        self.attributes.get("MaximumMessageSize").and_then(|v| v.parse().ok()).unwrap_or(DEFAULT_TOPIC_MAX_MESSAGE_SIZE)
    }
}

#[derive(Debug, Clone)]
struct StoredObject {
    data: Bytes,
}

/// A bucket and the account that owns it.
#[derive(Debug, Default)]
struct Bucket {
    owner: String,
    objects: BTreeMap<String, StoredObject>,
}

#[derive(Debug, Default)]
struct State {
    queues: BTreeMap<String, Queue>,
    topics: BTreeMap<String, Topic>,
    subscriptions: BTreeMap<String, Arc<Subscription>>,
    /// Subscriptions removed by someone else than their owner, and when: SNS keeps them as deleted for
    /// a while, and their tokens, if the queue got one, restore them.
    unsubscribed: Vec<(Instant, Subscription)>,
    buckets: BTreeMap<String, Bucket>,
    /// When queues were deleted, by URL (SQS refuses to create them again for 60 seconds).
    deleted_queues: HashMap<String, Instant>,
    sequence: u64,
    /// How far reads of queue attributes lag behind their writes ([`MemoryBroker::lag_queue_attributes`]).
    attribute_lag: Duration,
    /// How far the message counts of `GetQueueAttributes` lag ([`MemoryBroker::lag_message_counts`]).
    count_lag: Duration,
}

impl State {
    fn next_sequence(&mut self) -> String {
        self.sequence += 1;
        format!("{:020}", self.sequence)
    }

    fn queue_url_by_arn(&self, queue_arn: &str) -> Option<String> {
        let mut parts = queue_arn.splitn(6, ':').skip(3);
        let url = queue_url(parts.next()?, parts.next()?, parts.next()?);
        self.queues.get(&url).filter(|queue| queue.arn == queue_arn).map(|_| url)
    }
}

fn queue_url(region: &str, account: &str, name: &str) -> String {
    format!("memory://{region}/{account}/{name}")
}

struct Inner {
    state: Mutex<State>,
    region: String,
    account: String,
    options: MemoryOptions,
    faults: Faults,
    signing: sns_signing::Signing,
}

/// How many resources a [`MemoryBroker`] holds (see [`MemoryBroker::resource_counts`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResourceCounts {
    /// Queues.
    pub queues: usize,
    /// Topics.
    pub topics: usize,
    /// Subscriptions.
    pub subscriptions: usize,
    /// Buckets.
    pub buckets: usize,
}

/// Options of a [`MemoryBroker`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryOptions {
    /// Serve long polls whose client aborted them until their wait time ends, as SQS does: a
    /// message that arrives meanwhile is received by nobody and stays invisible for its visibility
    /// timeout (docs/parity M10, ADR 0007). Off by default, so that tests that stop a consumer and
    /// go on at once do not wait for visibility timeouts; turn it on to test shutdowns and
    /// deployments as they behave on SQS.
    pub orphaned_polls: bool,
    /// How many messages of a queue can be in flight (received, and not deleted or visible again
    /// yet): SQS's quota is about 120,000 ([`IN_FLIGHT_LIMIT`]). At the limit a receive returns no
    /// messages; a short poll of a standard queue fails with `OverLimit`. Lower it to test what
    /// happens there.
    pub in_flight_limit: usize,
}

impl Default for MemoryOptions {
    fn default() -> Self {
        Self { orphaned_polls: false, in_flight_limit: IN_FLIGHT_LIMIT }
    }
}

impl fmt::Debug for Inner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryBroker")
            .field("region", &self.region)
            .field("account", &self.account)
            .finish_non_exhaustive()
    }
}

/// A snapshot of a stored message (for test assertions).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageSnapshot {
    /// SQS message id.
    pub message_id: String,
    /// Body.
    pub body: String,
    /// Attributes.
    pub attributes: MessageAttributes,
    /// Receive count so far.
    pub receive_count: u32,
    /// Whether the message is currently in flight (invisible after a receive).
    pub in_flight: bool,
    /// Whether the message was sent with a delay that has not run out yet (it was never received).
    pub delayed: bool,
    /// FIFO group id.
    pub group_id: Option<String>,
}

/// The in-memory broker. Cheap to clone; clones share state.
#[derive(Clone, Debug)]
pub struct MemoryBroker {
    inner: Arc<Inner>,
}

impl MemoryBroker {
    /// Creates an empty broker for `region` and `account`.
    pub fn new(region: impl Into<String>, account: impl Into<String>) -> Self {
        Self::with_options(region, account, MemoryOptions::default())
    }

    /// Creates an empty broker for `region` and `account` with `options`.
    pub fn with_options(region: impl Into<String>, account: impl Into<String>, options: MemoryOptions) -> Self {
        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(State::default()),
                region: region.into(),
                account: account.into(),
                options,
                faults: Faults::default(),
                signing: sns_signing::Signing::of_process(),
            }),
        }
    }

    /// The broker's options.
    pub fn options(&self) -> MemoryOptions {
        self.inner.options
    }

    /// A [`Backend`] whose services all use this broker, as its account.
    pub fn backend(&self) -> Backend {
        self.backend_for(&self.inner.account)
    }

    /// A [`Backend`] whose services all use this broker, as `account`: what it creates belongs to
    /// that account, and queues and topics of other accounts are used as their policies allow.
    pub fn backend_for(&self, account: &str) -> Backend {
        let (inner, account) = (&self.inner, Arc::<str>::from(account));
        Backend {
            kind: BackendKind::Memory,
            region: inner.region.clone(),
            endpoint_url: None,
            orphaned_polls: inner.options.orphaned_polls,
            in_flight_limit: inner.options.in_flight_limit,
            sqs: Arc::new(MemorySqs { inner: inner.clone(), account: account.clone() }),
            sns: Arc::new(MemorySns { inner: inner.clone(), account: account.clone() }),
            objects: Arc::new(MemoryObjects { inner: inner.clone(), account: account.clone() }),
            http: Arc::new(MemoryHttp(inner.clone())),
            identity: Arc::new(MemoryIdentity(account.to_string())),
        }
    }

    /// Messages currently stored in a queue (visible, delayed and in flight), in order.
    pub fn queue_messages(&self, queue_url: &str) -> Result<Vec<MessageSnapshot>> {
        let mut state = self.inner.state.lock();
        let now = Instant::now();
        serve_orphans(&mut state, queue_url, now);
        let queue = state.queues.get_mut(queue_url).ok_or_else(|| queue_not_found("Snapshot"))?;
        queue.messages.promote(now);
        Ok(queue
            .messages
            .iter()
            .map(|m| MessageSnapshot {
                message_id: m.message_id.clone(),
                body: m.body.clone(),
                attributes: m.attributes.clone(),
                receive_count: m.receive_count,
                in_flight: m.in_flight && m.available_at > now,
                delayed: !m.in_flight && m.available_at > now,
                group_id: m.group_id.clone(),
            })
            .collect())
    }

    /// URLs of all queues.
    pub fn queue_urls(&self) -> Vec<String> {
        self.inner.state.lock().queues.keys().cloned().collect()
    }

    /// How many queues, topics, subscriptions and buckets the broker holds.
    pub fn resource_counts(&self) -> ResourceCounts {
        let state = self.inner.state.lock();
        ResourceCounts {
            queues: state.queues.len(),
            topics: state.topics.len(),
            subscriptions: state.subscriptions.len(),
            buckets: state.buckets.len(),
        }
    }

    /// Signs an SNS document (a notification or subscription confirmation, as JSON) as the broker
    /// signs those it delivers, so that consumers of its clients accept it: for tests that craft
    /// SNS messages. (Notifications of FIFO topics are accepted without: SNS does not sign them.)
    pub fn sign_sns_document(document: &str) -> Result<String> {
        Self::sns_document_signer()(document)
    }

    /// What [`Self::sign_sns_document`] signs with. Taking it is instant but locks, so a process
    /// that forks takes it where no thread forks meanwhile; signing itself may happen anywhere.
    pub fn sns_document_signer() -> impl Fn(&str) -> Result<String> + Send + Sync {
        let signing = sns_signing::Signing::of_process();
        move |document| {
            let mut document: serde_json::Value = serde_json::from_str(document)
                .map_err(|err| Error::validation(format!("an SNS document must be a JSON object: {err}")))?;
            if !document.is_object() {
                return Err(Error::validation("an SNS document must be a JSON object"));
            }
            sns_signing::sign(&mut document, &signing);
            Ok(document.to_string())
        }
    }

    /// Creates a bucket, owned by `owner` (the broker's account when `None`), as infrastructure
    /// created outside the application would: for tests of claim checks, S3 notifications and
    /// buckets of other accounts. Creating a bucket that exists with the same owner does nothing.
    ///
    /// # Errors
    ///
    /// `BucketAlreadyExists` if the bucket exists with another owner.
    pub fn create_bucket(&self, bucket: &str, owner: Option<&str>) -> Result<()> {
        let owner = owner.unwrap_or(&self.inner.account);
        let mut state = self.inner.state.lock();
        match state.buckets.get(bucket) {
            Some(found) if found.owner != owner => Err(bucket_already_exists()),
            Some(_) => Ok(()),
            None => {
                state.buckets.insert(bucket.to_string(), Bucket { owner: owner.to_string(), objects: BTreeMap::new() });
                Ok(())
            }
        }
    }

    /// Creates a queue, owned by `owner` (the broker's account when `None`), as infrastructure
    /// created outside the application would, and returns its URL: for tests with queues of other
    /// accounts. Its `Policy` says who else may use it, and which topics may deliver to it.
    ///
    /// # Errors
    ///
    /// Those of `CreateQueue`, and a validation error for an owner that is not an account id.
    pub fn create_queue(&self, name: &str, owner: Option<&str>, attributes: &StringMap) -> Result<String> {
        self.inner.create_queue(self.owner_id(owner)?, name, attributes, &StringMap::new())
    }

    /// Creates a topic, owned by `owner` (the broker's account when `None`), as infrastructure
    /// created outside the application would, and returns its ARN: for tests with topics of other
    /// accounts. Its `Policy` says who else may subscribe and publish to it.
    ///
    /// # Errors
    ///
    /// Those of `CreateTopic`, and a validation error for an owner that is not an account id.
    pub fn create_topic(&self, name: &str, owner: Option<&str>, attributes: &StringMap) -> Result<String> {
        self.inner.create_topic(self.owner_id(owner)?, name, attributes, &StringMap::new())
    }

    fn owner_id<'a>(&'a self, owner: Option<&'a str>) -> Result<&'a str> {
        match owner {
            None => Ok(&self.inner.account),
            Some(owner) if owner.len() == 12 && owner.bytes().all(|byte| byte.is_ascii_digit()) => Ok(owner),
            Some(owner) => {
                Err(Error::validation(format!("the owner must be an account id of 12 digits, not {owner:?}")))
            }
        }
    }

    /// Stores an object in a bucket, replacing one with the same key, whoever owns the bucket.
    ///
    /// # Errors
    ///
    /// `NoSuchBucket` if the bucket does not exist.
    pub fn put_object(&self, bucket: &str, key: &str, data: Bytes) -> Result<()> {
        let mut state = self.inner.state.lock();
        let found = state.buckets.get_mut(bucket).ok_or_else(|| no_such_bucket("PutObject"))?;
        found.objects.insert(key.to_string(), StoredObject { data });
        Ok(())
    }

    /// The data of an object, or `None` if the bucket has no object with the key.
    ///
    /// # Errors
    ///
    /// `NoSuchBucket` if the bucket does not exist.
    pub fn get_object(&self, bucket: &str, key: &str) -> Result<Option<Bytes>> {
        let state = self.inner.state.lock();
        let found = state.buckets.get(bucket).ok_or_else(|| no_such_bucket("GetObject"))?;
        Ok(found.objects.get(key).map(|object| object.data.clone()))
    }

    /// The keys of a bucket's objects that start with `prefix`, in order.
    ///
    /// # Errors
    ///
    /// `NoSuchBucket` if the bucket does not exist.
    pub fn object_keys(&self, bucket: &str, prefix: &str) -> Result<Vec<String>> {
        let state = self.inner.state.lock();
        let found = state.buckets.get(bucket).ok_or_else(|| no_such_bucket("ListObjectsV2"))?;
        Ok(found.objects.keys().filter(|key| key.starts_with(prefix)).cloned().collect())
    }

    /// Removes every queue, topic, subscription and bucket, and clears every fault.
    pub fn reset(&self) {
        *self.inner.state.lock() = State::default();
        self.inner.faults.clear_all();
    }

    /// Makes calls fail as `fault` says, until it is used up or cleared, and returns its id (see
    /// [`faults`]).
    ///
    /// # Errors
    ///
    /// A validation error for an unknown action, a blank code, `times` of 0 or a status that is
    /// not an HTTP error status.
    pub fn fail(&self, fault: Fault) -> Result<u64> {
        self.inner.faults.add(fault)
    }

    /// What the fault `id` has done so far (`None` for an id this broker never returned, or one
    /// cleared long ago).
    pub fn fault_state(&self, id: u64) -> Option<FaultState> {
        self.inner.faults.state(id)
    }

    /// Clears the fault `id`: calls no longer fail because of it.
    pub fn clear_fault(&self, id: u64) {
        self.inner.faults.clear(id);
    }

    /// Clears every fault.
    pub fn clear_faults(&self) {
        self.inner.faults.clear_all();
    }

    /// Makes `GetQueueAttributes` answer with the attributes a queue had `lag` ago, as SQS may for
    /// up to 60 seconds after `SetQueueAttributes` ("the change can take up to 60 seconds for most
    /// of the attributes to propagate"): for tests of code that reads, changes and writes back an
    /// attribute such as a queue's `Policy`. Message counts stay current (see
    /// [`lag_message_counts`](Self::lag_message_counts)). A zero `lag` turns it off
    /// (as does [`reset`](Self::reset)); writes made before it was turned on are not delayed.
    pub fn lag_queue_attributes(&self, lag: Duration) {
        let mut state = self.inner.state.lock();
        state.attribute_lag = lag;
        if lag.is_zero() {
            for queue in state.queues.values_mut() {
                queue.attribute_history.clear();
            }
        }
    }

    /// Makes `GetQueueAttributes` answer with the message counts (`ApproximateNumberOfMessages` and
    /// its two siblings) a queue had `lag` ago, as SQS may for about a minute (docs/parity M17): for
    /// tests of code that waits for a count or decides by one. A zero `lag` turns it off (as does
    /// [`reset`](Self::reset)); changes made before it was turned on are not delayed.
    pub fn lag_message_counts(&self, lag: Duration) {
        let mut state = self.inner.state.lock();
        let now = Instant::now();
        state.count_lag = lag;
        for queue in state.queues.values_mut() {
            queue.messages.set_count_lag(lag, now);
        }
    }
}

/// SQS as `account` uses it.
#[derive(Debug)]
struct MemorySqs {
    inner: Arc<Inner>,
    account: Arc<str>,
}

/// SNS as `account` uses it.
#[derive(Debug)]
struct MemorySns {
    inner: Arc<Inner>,
    account: Arc<str>,
}

/// S3 as `account` uses it.
#[derive(Debug)]
struct MemoryObjects {
    inner: Arc<Inner>,
    account: Arc<str>,
}

#[derive(Debug)]
struct MemoryHttp(Arc<Inner>);

#[derive(Debug)]
struct MemoryIdentity(String);

fn content_dedup_id(body: &str) -> String {
    hex::encode(Sha256::digest(body.as_bytes()))
}

struct Enqueue {
    body: String,
    attributes: MessageAttributes,
    delay: Option<Duration>,
    group_id: Option<String>,
    deduplication_id: Option<String>,
    trace_header: Option<String>,
    /// Set when a redrive policy moves the message from another queue.
    redriven: Option<Redriven>,
    message_id: Option<String>,
    sent: Option<OffsetDateTime>,
}

impl Enqueue {
    /// A message sent now, with a new id.
    fn new(body: String, attributes: MessageAttributes) -> Self {
        Self {
            body,
            attributes,
            delay: None,
            group_id: None,
            deduplication_id: None,
            trace_header: None,
            redriven: None,
            message_id: None,
            sent: None,
        }
    }
}

/// What a message moved to a dead-letter queue by a redrive policy keeps from its source queue.
struct Redriven {
    source_arn: String,
    /// SQS counts receives across all queues.
    receive_count: u32,
    first_receive: Option<OffsetDateTime>,
}

/// A queue's `RedrivePolicy`.
struct RedrivePolicy {
    target_arn: String,
    max_receive_count: u32,
}

impl RedrivePolicy {
    /// Parses a policy like SQS: a JSON object with a `deadLetterTargetArn` and a
    /// `maxReceiveCount` of 1-1000 (a number or a string). The error is the reason SQS gives.
    fn parse(raw: &str) -> std::result::Result<Self, String> {
        let policy: serde_json::Value =
            serde_json::from_str(raw).map_err(|_| "the policy is not a JSON object".to_string())?;
        let target_arn = policy["deadLetterTargetArn"]
            .as_str()
            .ok_or_else(|| "Value for deadLetterTargetArn is missing".to_string())?
            .to_string();
        let max_receive_count = match &policy["maxReceiveCount"] {
            serde_json::Value::Number(n) => n.as_u64(),
            serde_json::Value::String(s) => s.parse().ok(),
            serde_json::Value::Null => return Err("Value for maxReceiveCount is missing".into()),
            _ => None,
        }
        .and_then(|count| u32::try_from(count).ok())
        .filter(|count| (1..=1000).contains(count))
        .ok_or_else(|| {
            format!(
                "Invalid value for maxReceiveCount: {}, valid values are from 1 to 1000 both inclusive.",
                policy["maxReceiveCount"]
            )
        })?;
        Ok(Self { target_arn, max_receive_count })
    }

    /// Validates a policy set on the queue `source_arn` (FIFO or not) like SQS: its target must
    /// exist (in the queue's account), be of the same type and let the queue name it (its
    /// `RedriveAllowPolicy`).
    fn validate(state: &State, operation: &'static str, raw: &str, fifo: bool, source_arn: &str) -> Result<()> {
        // How SQS quotes the policy: as it was given, or its own rendering for a RedriveAllowPolicy
        // (docs/parity Q4, Q11).
        let mut quoted = raw.to_string();
        let reason = Self::parse(raw).and_then(|policy| {
            let target = state
                .queue_url_by_arn(&policy.target_arn)
                .and_then(|url| state.queues.get(&url))
                .filter(|target| account_of(source_arn) == Some(&target.owner));
            match target {
                None => Err("Dead letter target does not exist.".to_string()),
                Some(target) if target.fifo != fifo => {
                    // SQS's text, with its two full stops.
                    Err("Dead-letter queue must be same type of queue as the source..".to_string())
                }
                Some(target) if !target.allows_redrive_from(source_arn) => {
                    quoted = format!(
                        "RedrivePolicy(maxReceiveCount={}, deadLetterTargetArn={})",
                        policy.max_receive_count, policy.target_arn
                    );
                    Err("The value for the dead-letter queue's RedriveAllowPolicy attribute prevents you from completing this request.".to_string())
                }
                Some(_) => Ok(()),
            }
        });
        reason.map_err(|reason| {
            invalid(
                "sqs",
                operation,
                format!("Value {quoted} for parameter RedrivePolicy is invalid. Reason: {reason}"),
            )
        })
    }
}

/// A dead-letter queue's `RedriveAllowPolicy`: which source queues may name it as their
/// dead-letter queue in their `RedrivePolicy`.
#[derive(Debug, PartialEq, Eq)]
enum RedriveAllowPolicy {
    /// Any queue (of the account and Region): the default.
    AllowAll,
    /// No queue.
    DenyAll,
    /// The queues of `sourceQueueArns` (at most 10).
    ByQueue(Vec<String>),
}

/// Why SQS refuses a `RedriveAllowPolicy`.
#[derive(Debug, PartialEq, Eq)]
enum RedriveAllowRefusal {
    /// It is no such document.
    Format,
    /// It is one, but not a valid one.
    Reason(&'static str),
}

impl RedriveAllowRefusal {
    fn error(&self, operation: &'static str, raw: &str) -> Error {
        match self {
            Self::Format => invalid_queue_attribute_because(
                operation,
                "RedriveAllowPolicy",
                "Amazon SQS can't create the redrive allow policy, as it\u{2019}s in an unsupported format.",
            ),
            Self::Reason(reason) => invalid(
                "sqs",
                operation,
                format!(
                    "Value {raw} for parameter RedriveAllowPolicy is invalid. Reason: Amazon SQS can't create the redrive allow policy. {reason}"
                ),
            ),
        }
    }
}

impl RedriveAllowPolicy {
    /// Most source queues a `byQueue` policy may name.
    const MAX_SOURCE_QUEUES: usize = 10;

    /// Parses the policy of the queue `queue_arn` as SQS does (docs/parity Q11): a JSON object with a
    /// `redrivePermission`, and with `sourceQueueArns`, 1 to 10 queues of the same account and Region,
    /// for `byQueue` alone. They need not exist. The order of the checks is not known.
    fn parse(raw: &str, queue_arn: &str) -> std::result::Result<Self, RedriveAllowRefusal> {
        use RedriveAllowRefusal::{Format, Reason};
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields, rename_all = "camelCase")]
        struct Document {
            redrive_permission: String,
            // Not `null` either, which is no list.
            #[serde(default, deserialize_with = "some")]
            source_queue_arns: Option<Vec<String>>,
        }
        fn some<'de, D: serde::Deserializer<'de>>(value: D) -> std::result::Result<Option<Vec<String>>, D::Error> {
            serde::Deserialize::deserialize(value).map(Some)
        }
        // A sequence would do for serde too.
        if !raw.trim_start().starts_with('{') {
            return Err(Format);
        }
        let policy: Document = serde_json::from_str(raw).map_err(|_| Format)?;
        let sources = match (policy.redrive_permission.as_str(), policy.source_queue_arns) {
            ("allowAll", None) => return Ok(Self::AllowAll),
            ("denyAll", None) => return Ok(Self::DenyAll),
            ("allowAll" | "denyAll", Some(_)) => {
                return Err(Reason(
                    "To specify one or more source queue ARNs, you must set redrivePermission to byQueue.",
                ));
            }
            ("byQueue", sources) => sources.unwrap_or_default(),
            _ => return Err(Format),
        };
        if sources.is_empty() {
            return Err(Reason(
                "When you specify the byQueue permission type, you must also specify one or more sourceQueueArns values.",
            ));
        }
        if sources.len() > Self::MAX_SOURCE_QUEUES {
            return Err(Reason("The maximum number of source queue ARNs you can specify is 10."));
        }
        let parse = |arn: &str| arn::Arn::parse(arn).ok().filter(|arn| arn.service == "sqs");
        let Some(arns) = sources.iter().map(|arn| parse(arn)).collect::<Option<Vec<_>>>() else {
            return Err(Reason("One or more of the specified source queue ARNs are not valid ARNs."));
        };
        if let Some(own) = parse(queue_arn) {
            if arns.iter().any(|arn| arn.region != own.region) {
                return Err(Reason("All source queue ARNs must be in the same region as the current SQS queue."));
            }
            if arns.iter().any(|arn| arn.account != own.account) {
                // SQS's text, without the verb.
                return Err(Reason("The source queue ARNs and the current SQS queue must in the same AWS account."));
            }
        }
        Ok(Self::ByQueue(sources))
    }

    /// Whether the queue `source_arn` may name the dead-letter queue.
    fn allows(&self, source_arn: &str) -> bool {
        match self {
            Self::AllowAll => true,
            Self::DenyAll => false,
            Self::ByQueue(sources) => sources.iter().any(|arn| arn == source_arn),
        }
    }
}

fn enqueue(state: &mut State, queue_url: &str, operation: &'static str, request: Enqueue) -> Result<SendOutput> {
    // Aborted polls catch up first: what became visible before this message arrived is theirs
    // without it, as a waiting poll would have answered with it alone.
    serve_orphans(state, queue_url, Instant::now());
    let sequence = state.next_sequence();
    let queue = state.queues.get_mut(queue_url).ok_or_else(|| queue_not_found(operation))?;
    if request.body.is_empty() {
        return Err(aws_error(
            "sqs",
            operation,
            AwsErrorKind::InvalidRequest,
            "MissingParameter",
            "The request must contain the parameter MessageBody.",
        ));
    }
    if !is_sqs_safe_text(&request.body) {
        let character = request.body.chars().find(|c| !is_sqs_safe_text(c.encode_utf8(&mut [0; 4]))).unwrap_or('\0');
        return Err(aws_error(
            "sqs",
            operation,
            AwsErrorKind::InvalidRequest,
            "InvalidMessageContents",
            format!(
                "Invalid binary character '#x{:X}' was found in the message body, the set of allowed characters is #x9 | #xA | #xD | [#x20-#xD7FF] | [#xE000-#xFFFD] | [#x10000-#x10FFFF].",
                u32::from(character)
            ),
        ));
    }
    // A message SQS moves to a dead-letter queue keeps its numbers as SQS wrote them, in full: they
    // were checked when it was sent.
    if request.redriven.is_none() {
        for (name, value) in &request.attributes {
            if let (BaseType::Number, AttributeData::Text(text)) = (value.base_type(), value.data())
                && let Some(refusal) = number_refusal(text)
            {
                // docs/parity M11, M12
                let reason = match refusal {
                    NumberRefusal::Precision => "must contain fewer than 38 precision digits.",
                    NumberRefusal::Range => "must be between 10^-128 and 10^126.",
                };
                return Err(invalid(
                    "sqs",
                    operation,
                    format!("Message (user) attribute '{name}' number value [{text}] {reason}"),
                ));
            }
        }
    }
    if request.attributes.len() > MAX_ATTRIBUTES {
        // docs/parity M13
        return Err(invalid(
            "sqs",
            operation,
            format!(
                "Number of message attributes [{}] exceeds the allowed maximum [{MAX_ATTRIBUTES}].",
                request.attributes.len()
            ),
        ));
    }
    validate_each_attribute(&request.attributes).map_err(|err| invalid("sqs", operation, err.to_string()))?;
    let size = request.body.len() + attributes_encoded_len(&request.attributes);
    // What SNS delivers may be longer than the queue takes from senders: a raw message of 2,000 bytes
    // arrived in a queue of at most 1,024, and a notification that quotes a message of 1 MiB in one of
    // 1 MiB (docs/parity M14). Assumed: SQS moves such a notification to a dead-letter queue too, but
    // none longer than a lower maximum of that queue.
    let unlimited = match operation {
        "SnsDelivery" => true,
        "Redrive" => queue.max_message_size() == DEFAULT_MAX_MESSAGE_SIZE,
        _ => false,
    };
    if size > queue.max_message_size() && !unlimited {
        return Err(invalid(
            "sqs",
            operation,
            format!(
                "One or more parameters are invalid. Reason: Message must be shorter than {} bytes.",
                queue.max_message_size()
            ),
        ));
    }
    for (parameter, id) in
        [("MessageGroupId", &request.group_id), ("MessageDeduplicationId", &request.deduplication_id)]
    {
        if let Some(id) = id
            && !crate::publish::is_fifo_id(id)
        {
            return Err(invalid(
                "sqs",
                operation,
                format!(
                    "Value {id} for parameter {parameter} is invalid. Reason: {parameter} can only include alphanumeric and punctuation characters. 1 to 128 in length."
                ),
            ));
        }
    }
    let now = Instant::now();
    let mut deduplication_id = request.deduplication_id;
    // SQS moves messages to a dead-letter queue without deduplicating them.
    let deduplicate = request.redriven.is_none();
    if queue.fifo {
        if request.group_id.is_none() {
            return Err(aws_error(
                "sqs",
                operation,
                AwsErrorKind::InvalidRequest,
                "MissingParameter",
                "The request must contain the parameter MessageGroupId.",
            ));
        }
        if request.delay.is_some_and(|d| !d.is_zero()) {
            return Err(invalid(
                "sqs",
                operation,
                "Value for parameter DelaySeconds is invalid. Reason: The request include parameter that is not valid for this queue type.",
            ));
        }
        if deduplication_id.is_none() && deduplicate {
            if queue.attributes.get("ContentBasedDeduplication").map(String::as_str) == Some("true") {
                deduplication_id = Some(content_dedup_id(&request.body));
            } else {
                return Err(invalid(
                    "sqs",
                    operation,
                    "The queue should either have ContentBasedDeduplication enabled or MessageDeduplicationId provided explicitly",
                ));
            }
        }
        if let Some(id) = &deduplication_id
            && deduplicate
            && let Some((message_id, sequence_number)) =
                queue.dedup.get(&queue.dedup_key(request.group_id.as_deref(), id), now)
        {
            return Ok(SendOutput {
                message_id: message_id.clone(),
                sequence_number: sequence_number.clone(),
                md5_of_body: Some(md5_of_body(&request.body)),
                md5_of_message_attributes: (!request.attributes.is_empty())
                    .then(|| md5_of_attributes(&request.attributes)),
            });
        }
    }
    let delay =
        request.delay.map_or_else(|| Duration::from_secs(queue.attribute_secs("DelaySeconds", 0)), whole_seconds);
    let message_id = request.message_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let sequence_number = queue.fifo.then_some(sequence);
    if let Some(id) = &deduplication_id
        && queue.fifo
        && deduplicate
    {
        let key = queue.dedup_key(request.group_id.as_deref(), id);
        queue.dedup.insert(key, now, (message_id.clone(), sequence_number.clone()));
    }
    let md5_body = md5_of_body(&request.body);
    // SendMessage reports the MD5 of the attributes as sent; SQS stores numbers normalised, and
    // a receive reports the MD5 of the attributes as stored.
    let md5_attributes = (!request.attributes.is_empty()).then(|| md5_of_attributes(&request.attributes));
    let stored_attributes = normalized_numbers(request.attributes);
    let stored_md5_attributes = (!stored_attributes.is_empty()).then(|| md5_of_attributes(&stored_attributes));
    let (receive_count, first_receive, dead_letter_source) = match request.redriven {
        Some(redriven) => (redriven.receive_count, redriven.first_receive, Some(redriven.source_arn)),
        None => (0, None, None),
    };
    queue.messages.push(
        StoredMessage {
            message_id: message_id.clone(),
            body: request.body,
            attributes: stored_attributes,
            md5_of_body: md5_body.clone(),
            md5_of_attributes: stored_md5_attributes,
            sent: request.sent.unwrap_or_else(OffsetDateTime::now_utc),
            available_at: now + delay,
            receive_count,
            first_receive,
            receipt_handle: None,
            earlier_receipts: HashSet::new(),
            received_at: None,
            in_flight: false,
            group_id: request.group_id,
            deduplication_id,
            sequence_number: sequence_number.clone(),
            trace_header: request.trace_header,
            dead_letter_source,
        },
        now,
    );
    queue.notify.notify_waiters();
    serve_orphans(state, queue_url, now);
    Ok(SendOutput {
        message_id,
        sequence_number,
        md5_of_body: Some(md5_body),
        md5_of_message_attributes: md5_attributes,
    })
}

/// Hands messages to the long polls of `queue_url` whose clients aborted them, oldest first: such
/// a poll takes what it can, like any receive, and returns to nobody. The broker has no timer, so
/// every operation that looks at the queue catches up first: a poll takes what it could receive at
/// the first moment during its wait time that it could receive anything (as of that moment), or
/// nothing.
fn serve_orphans(state: &mut State, queue_url: &str, now: Instant) {
    loop {
        let Some(queue) = state.queues.get_mut(queue_url) else { return };
        let Some(orphan) = queue.orphans.first().cloned() else { return };
        // The poll's wait time ends at `until`: a message visible from then on is not for it.
        let ended = orphan.until <= now;
        let last = if ended { orphan.until.checked_sub(Duration::from_millis(1)).unwrap_or(orphan.until) } else { now };
        // The moments messages became (or become) visible while the poll waited, earliest first: a
        // message it cannot receive (its FIFO group is busy) must not keep it from later ones.
        let moments: BTreeSet<Instant> = queue
            .messages
            .iter()
            .map(|message| message.available_at.max(orphan.since))
            .filter(|at| *at <= last)
            .collect();
        let request = ReceiveRequest {
            queue_url: queue_url.to_string(),
            max_messages: orphan.max_messages,
            wait_time: Duration::ZERO,
            visibility_timeout: orphan.visibility_timeout,
            attempt_id: None,
            repeats: false,
            unanswered: None,
        };
        let took =
            moments.into_iter().find(|at| try_receive(state, &request, *at).is_ok_and(|received| !received.is_empty()));
        let Some(queue) = state.queues.get_mut(queue_url) else { return };
        // The queue is as of `took` (or `last`) now: the polls behind this one take nothing as of
        // an earlier moment, or they would see the messages it released and received then (a FIFO
        // group's later message received ahead of one in flight until then). One still waiting
        // looked at every moment until now: what it can take from here on becomes receivable
        // later, by time (a moment above) or by a call, which serves it again.
        let looked = match took {
            Some(at) => at,
            None if ended => last,
            None => now,
        };
        for waiting in &mut queue.orphans {
            waiting.since = waiting.since.max(looked);
        }
        if took.is_none() && !ended {
            return;
        }
        queue.orphans.remove(0);
    }
}

/// A `ReceiveMessage` call of the broker while it waits: when its future is dropped (the client
/// aborted the call), the poll goes on as an [`Orphan`] if the broker serves them.
struct PollInFlight {
    inner: Arc<Inner>,
    queue_url: String,
    until: Instant,
    max_messages: u8,
    visibility_timeout: Option<Duration>,
    answered: bool,
}

impl Drop for PollInFlight {
    fn drop(&mut self) {
        let now = Instant::now();
        if self.answered || !self.inner.options.orphaned_polls || now >= self.until {
            return;
        }
        let mut state = self.inner.state.lock();
        let Some(queue) = state.queues.get_mut(&self.queue_url) else { return };
        queue.orphans.push(Orphan {
            since: now,
            until: self.until,
            max_messages: self.max_messages,
            visibility_timeout: self.visibility_timeout,
        });
        serve_orphans(&mut state, &self.queue_url, now);
    }
}

/// The attributes with their `Number` values as SQS stores them (see [`normalized_number`]).
fn normalized_numbers(mut attributes: MessageAttributes) -> MessageAttributes {
    for value in attributes.values_mut() {
        if let (BaseType::Number, AttributeData::Text(text)) = (value.base_type(), value.data())
            && let Some(normalized) = normalized_number(text)
            && normalized != *text
            && let Ok(stored) =
                AttributeValue::with_type(value.data_type().to_string(), AttributeData::Text(normalized))
        {
            *value = stored;
        }
    }
    attributes
}

/// A `Number` value as SQS stores it: without leading and trailing zeros, in plain notation
/// (`1.50` as `1.5`, `3.0` as `3`, `007` as `7`, `1.0E2` as `100`). `None` for a value that is no
/// decimal number (left as it is).
fn normalized_number(value: &str) -> Option<String> {
    let (negative, unsigned) = match value.as_bytes().first()? {
        b'-' => (true, &value[1..]),
        b'+' => (false, &value[1..]),
        _ => (false, value),
    };
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(at) => (&unsigned[..at], unsigned[at + 1..].parse::<i64>().ok()?),
        None => (unsigned, 0),
    };
    let (integer, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let is_digits = |part: &str| part.bytes().all(|byte| byte.is_ascii_digit());
    if (integer.is_empty() && fraction.is_empty()) || !is_digits(integer) || !is_digits(fraction) {
        return None;
    }
    let digits = format!("{integer}{fraction}");
    let significant = digits.trim_start_matches('0');
    // Where the decimal point is, counted from the first significant digit.
    let point = i64::try_from(integer.len()).ok()? + exponent - i64::try_from(digits.len() - significant.len()).ok()?;
    let significant = significant.trim_end_matches('0');
    if significant.is_empty() {
        return Some("0".into());
    }
    if point.abs() > 300 {
        return None; // far outside what SQS accepts
    }
    let length = i64::try_from(significant.len()).ok()?;
    let plain = if point <= 0 {
        format!("0.{}{significant}", "0".repeat(usize::try_from(-point).ok()?))
    } else if point >= length {
        format!("{significant}{}", "0".repeat(usize::try_from(point - length).ok()?))
    } else {
        let (whole, part) = significant.split_at(usize::try_from(point).ok()?);
        format!("{whole}.{part}")
    };
    Some(if negative { format!("-{plain}") } else { plain })
}

/// Moves messages that exhausted `maxReceiveCount` to the dead-letter queue.
///
/// A message stays in the source queue when the dead-letter queue does not exist (any more), when its
/// `RedriveAllowPolicy` does not allow the source queue (any more: docs/parity Q11), or when it refuses
/// the message, for example because it is larger than the dead-letter queue's `MaximumMessageSize`.
fn apply_redrive(state: &mut State, queue_url: &str) {
    let Some(queue) = state.queues.get(queue_url) else { return };
    let Some(policy) = queue.attributes.get("RedrivePolicy").and_then(|raw| RedrivePolicy::parse(raw).ok()) else {
        return;
    };
    let Some(target_url) = state.queue_url_by_arn(&policy.target_arn) else { return };
    let source_arn = queue.arn.clone();
    // Probed with a policy that became `denyAll`; assumed for a `byQueue` list that lost the queue.
    if state.queues.get(&target_url).is_some_and(|target| !target.allows_redrive_from(&source_arn)) {
        return;
    }
    // Only messages received before can have reached the count.
    let exhausted: Vec<(u64, Enqueue)> = queue
        .messages
        .redelivered()
        .filter(|(_, message)| message.receive_count >= policy.max_receive_count)
        .map(|(sequence, message)| {
            let request = Enqueue {
                body: message.body.clone(),
                attributes: message.attributes.clone(),
                delay: None,
                group_id: message.group_id.clone(),
                deduplication_id: message.deduplication_id.clone(),
                trace_header: message.trace_header.clone(),
                redriven: Some(Redriven {
                    source_arn: source_arn.clone(),
                    receive_count: message.receive_count,
                    first_receive: message.first_receive,
                }),
                message_id: Some(message.message_id.clone()),
                sent: Some(message.sent),
            };
            (sequence, request)
        })
        .collect();
    for (sequence, request) in exhausted {
        if enqueue(state, &target_url, "Redrive", request).is_ok()
            && let Some(queue) = state.queues.get_mut(queue_url)
        {
            queue.messages.remove(sequence);
        }
    }
}

/// Receives what `request` asks for as of `now`, up to the queue's limit of messages in flight.
fn try_receive(state: &mut State, request: &ReceiveRequest, now: Instant) -> Result<Vec<ReceivedMessage>> {
    state.queues.get_mut(&request.queue_url).ok_or_else(|| queue_not_found("ReceiveMessage"))?.messages.promote(now);
    apply_redrive(state, &request.queue_url);
    let queue = state.queues.get_mut(&request.queue_url).ok_or_else(|| queue_not_found("ReceiveMessage"))?;
    let visibility = request
        .visibility_timeout
        .map_or_else(|| Duration::from_secs(queue.attribute_secs("VisibilityTimeout", 30)), whole_seconds);
    let max = usize::from(request.max_messages.clamp(1, 10)).min(queue.in_flight_room());
    // FIFO: a group with a message in flight is blocked (messages received now block it afterwards).
    let fifo = queue.fifo;
    let sequences: Vec<u64> = queue
        .messages
        .visible()
        // An aborted poll catching up receives as of an earlier moment (see `serve_orphans`).
        .filter(|(_, message)| message.available_at <= now)
        .filter(|(_, message)| {
            !(fifo && message.group_id.as_deref().is_some_and(|g| queue.messages.group_in_flight(g)))
        })
        .map(|(sequence, _)| sequence)
        .take(max)
        .collect();
    let mut received = Vec::with_capacity(sequences.len());
    for sequence in sequences {
        let Some(message) = queue.messages.receive(sequence, now, now + visibility) else { continue };
        received.push(ReceivedMessage {
            message_id: message.message_id.clone(),
            receipt_handle: message.receipt_handle.clone().unwrap_or_default(),
            body: message.body.clone(),
            md5_of_body: Some(message.md5_of_body.clone()),
            attributes: message.attributes.clone(),
            md5_of_message_attributes: message.md5_of_attributes.clone(),
            system: SystemAttributes {
                approximate_receive_count: message.receive_count,
                sent_timestamp: Some(message.sent),
                approximate_first_receive_timestamp: message.first_receive,
                sender_id: Some("AIDAMEMORYBACKEND".into()),
                message_group_id: message.group_id.clone(),
                message_deduplication_id: message.deduplication_id.clone(),
                sequence_number: message.sequence_number.clone(),
                aws_trace_header: message.trace_header.clone(),
                dead_letter_queue_source_arn: message.dead_letter_source.clone(),
            },
        });
    }
    Ok(received)
}

fn receipt_error(code: &str, message: &str) -> BatchEntryError {
    BatchEntryError { code: code.into(), message: Some(message.into()), sender_fault: true }
}

/// The longest visibility timeout, also counted from the receive.
const MAX_VISIBILITY: Duration = Duration::from_secs(43_200);

/// A FIFO queue's answer to the receipt handle of an earlier receive.
fn expired_receipt() -> BatchEntryError {
    receipt_error("ReceiptHandleIsInvalid", "The receipt handle has expired")
}

fn invalid_receipt(handle: &str) -> BatchEntryError {
    receipt_error(
        "ReceiptHandleIsInvalid",
        &format!("The input receipt handle \"{handle}\" is not a valid receipt handle."),
    )
}

/// What a receipt handle refers to in a queue.
enum Receipt {
    /// The handle of the message's latest receive.
    Current(u64),
    /// The handle of an earlier receive of a message that was received again since.
    Earlier(u64),
    /// A handle of a message that is gone (deleted, or moved by a redrive policy).
    Gone,
    /// No receipt handle the broker handed out.
    Invalid,
}

impl Receipt {
    fn of(queue: &Queue, handle: &str) -> Self {
        if let Some(sequence) = queue.messages.by_receipt(handle) {
            return Self::Current(sequence);
        }
        // The broker's handles are `<message id>#<uuid>`.
        let Some((message_id, _)) = handle.split_once('#') else {
            return Self::Invalid;
        };
        match queue.messages.by_id(message_id) {
            Some(sequence)
                if queue.messages.get(sequence).is_some_and(|message| message.earlier_receipts.contains(handle)) =>
            {
                Self::Earlier(sequence)
            }
            Some(_) => Self::Invalid,
            None => Self::Gone,
        }
    }
}

impl MemorySqs {
    /// Whether the client's account may do `action` with the queue: its owner may, others as the
    /// queue's policy says. `None` is an action SQS never lets other accounts do. A queue that does
    /// not exist is left to the operation.
    fn authorize(
        &self,
        state: &State,
        queue_url: &str,
        operation: &'static str,
        action: Option<&'static str>,
    ) -> Result<()> {
        let Some(queue) = state.queues.get(queue_url).filter(|queue| *queue.owner != *self.account) else {
            return Ok(());
        };
        let decision = match (action, &queue.policy) {
            (Some(action), Some(policy)) => policy.decide(&Request {
                caller: Caller::Account(&self.account),
                action,
                resource: &queue.arn,
                keys: &[],
            }),
            _ => Decision::NotAllowed,
        };
        if decision == Decision::Allowed {
            return Ok(());
        }
        let action = action.map_or_else(|| format!("sqs:{operation}"), str::to_string).to_ascii_lowercase();
        Err(access_denied("sqs", operation, &self.account, &action, &queue.arn, decision))
    }

    /// Waits until messages can be received from the queue, or `deadline` (a long poll).
    async fn wait_for_messages(&self, request: &ReceiveRequest, deadline: Instant) -> Result<Vec<ReceivedMessage>> {
        loop {
            let notify = {
                let state = self.inner.state.lock();
                self.authorize(&state, &request.queue_url, "ReceiveMessage", Some("sqs:ReceiveMessage"))?;
                state.queues.get(&request.queue_url).ok_or_else(|| queue_not_found("ReceiveMessage"))?.notify.clone()
            };
            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let now = Instant::now();
            let next_change = {
                let mut state = self.inner.state.lock();
                // Polls aborted earlier wait longer: they take the messages first.
                serve_orphans(&mut state, &request.queue_url, now);
                let messages = try_receive(&mut state, request, now)?;
                if !messages.is_empty() {
                    return Ok(messages);
                }
                let queue = state.queues.get(&request.queue_url);
                // A long poll does not say that the queue is at its limit, nor does a FIFO queue.
                if request.wait_time.is_zero() && queue.is_some_and(|queue| !queue.fifo && queue.in_flight_room() == 0)
                {
                    return Err(over_limit());
                }
                queue.and_then(|queue| queue.messages.next_change())
            };
            if now >= deadline {
                return Ok(Vec::new());
            }
            let wake_at = next_change.map_or(deadline, |at| at.min(deadline));
            tokio::select! {
                () = &mut notified => {}
                () = tokio::time::sleep_until(wake_at) => {}
            }
        }
    }
}

#[async_trait]
impl SqsApi for MemorySqs {
    async fn send_message(&self, queue_url: &str, request: SendRequest) -> Result<SendOutput> {
        self.inner.faults.check("sqs", "SendMessage", Some(queue_name(queue_url)))?;
        let mut state = self.inner.state.lock();
        self.authorize(&state, queue_url, "SendMessage", Some("sqs:SendMessage"))?;
        enqueue(
            &mut state,
            queue_url,
            "SendMessage",
            Enqueue {
                delay: request.delay,
                group_id: request.group_id,
                deduplication_id: request.deduplication_id,
                trace_header: request.trace_header,
                ..Enqueue::new(request.body, request.attributes)
            },
        )
    }

    async fn send_message_batch(&self, queue_url: &str, entries: Vec<SendRequest>) -> Result<BatchResult<SendOutput>> {
        self.inner.faults.check("sqs", "SendMessageBatch", Some(queue_name(queue_url)))?;
        if entries.is_empty() || entries.len() > 10 {
            return Err(invalid("sqs", "SendMessageBatch", "a batch must contain 1-10 entries"));
        }
        let size: usize = entries.iter().map(|e| e.body.len() + attributes_encoded_len(&e.attributes)).sum();
        if size > SQS_MAX_BATCH_SIZE {
            return Err(aws_error(
                "sqs",
                "SendMessageBatch",
                AwsErrorKind::InvalidRequest,
                "AWS.SimpleQueueService.BatchRequestTooLong",
                format!("Batch requests cannot be longer than {SQS_MAX_BATCH_SIZE} bytes. You have sent {size} bytes."),
            ));
        }
        let mut state = self.inner.state.lock();
        self.authorize(&state, queue_url, "SendMessageBatch", Some("sqs:SendMessage"))?;
        if !state.queues.contains_key(queue_url) {
            return Err(queue_not_found("SendMessageBatch"));
        }
        Ok(entries
            .into_iter()
            .enumerate()
            .map(|(index, request)| {
                if request.body.is_empty() {
                    return Err(BatchEntryError {
                        code: "EmptyValue".into(),
                        message: Some(format!(
                            "No Value Found for SendMessageBatchRequestEntry.{}.MessageBody.",
                            index + 1
                        )),
                        sender_fault: true,
                    });
                }
                enqueue(
                    &mut state,
                    queue_url,
                    "SendMessageBatch",
                    Enqueue {
                        delay: request.delay,
                        group_id: request.group_id,
                        deduplication_id: request.deduplication_id,
                        trace_header: request.trace_header,
                        ..Enqueue::new(request.body, request.attributes)
                    },
                )
                .map_err(|err| entry_error(&err))
            })
            .collect())
    }

    async fn receive_messages(&self, request: ReceiveRequest) -> Result<Vec<ReceivedMessage>> {
        self.inner.faults.check("sqs", "ReceiveMessage", Some(queue_name(&request.queue_url)))?;
        let deadline = Instant::now() + request.wait_time.min(Duration::from_secs(20));
        let mut poll = PollInFlight {
            inner: self.inner.clone(),
            queue_url: request.queue_url.clone(),
            until: deadline,
            max_messages: request.max_messages,
            visibility_timeout: request.visibility_timeout,
            answered: false,
        };
        let received = self.wait_for_messages(&request, deadline).await;
        poll.answered = true;
        received
    }

    async fn delete_message_batch(&self, queue_url: &str, receipt_handles: Vec<String>) -> Result<BatchResult<()>> {
        self.inner.faults.check("sqs", "DeleteMessageBatch", Some(queue_name(queue_url)))?;
        let mut state = self.inner.state.lock();
        self.authorize(&state, queue_url, "DeleteMessageBatch", Some("sqs:DeleteMessage"))?;
        // Aborted polls catch up first: a message this delete unblocks is theirs as of now.
        serve_orphans(&mut state, queue_url, Instant::now());
        let State { queues, .. } = &mut *state;
        let queue = queues.get_mut(queue_url).ok_or_else(|| queue_not_found("DeleteMessageBatch"))?;
        // Deleting can unblock a FIFO message group: wake long polls like SQS would.
        queue.notify.notify_waiters();
        let results = receipt_handles
            .into_iter()
            .map(|handle| match Receipt::of(queue, &handle) {
                Receipt::Current(sequence) => {
                    queue.messages.remove(sequence);
                    Ok(())
                }
                // A standard queue deletes the message with the handle of an earlier receive too.
                Receipt::Earlier(sequence) if !queue.fifo => {
                    queue.messages.remove(sequence);
                    Ok(())
                }
                Receipt::Earlier(_) => Err(expired_receipt()),
                // Deleted already (with this handle or another one): deleting again succeeds.
                Receipt::Gone => Ok(()),
                Receipt::Invalid => Err(invalid_receipt(&handle)),
            })
            .collect();
        serve_orphans(&mut state, queue_url, Instant::now());
        Ok(results)
    }

    async fn change_visibility_batch(
        &self,
        queue_url: &str,
        entries: Vec<VisibilityChange>,
    ) -> Result<BatchResult<()>> {
        self.inner.faults.check("sqs", "ChangeMessageVisibilityBatch", Some(queue_name(queue_url)))?;
        let mut state = self.inner.state.lock();
        self.authorize(&state, queue_url, "ChangeMessageVisibilityBatch", Some("sqs:ChangeMessageVisibility"))?;
        let now = Instant::now();
        // Aborted polls catch up first: a message this change releases (or unblocks) is theirs as
        // of now.
        serve_orphans(&mut state, queue_url, now);
        let State { queues, .. } = &mut *state;
        let queue = queues.get_mut(queue_url).ok_or_else(|| queue_not_found("ChangeMessageVisibilityBatch"))?;
        // Messages whose visibility timeout expired are no longer in flight.
        queue.messages.promote(now);
        let mut changed = false;
        let results = entries
            .into_iter()
            .map(|entry| {
                let timeout = whole_seconds(entry.timeout);
                if timeout > MAX_VISIBILITY {
                    return Err(receipt_error(
                        "InvalidParameterValue",
                        &format!(
                            "Value {} for parameter VisibilityTimeout is invalid. Reason: VisibilityTimeout must be an integer between 0 and 43200.",
                            timeout.as_secs()
                        ),
                    ));
                }
                let sequence = match Receipt::of(queue, &entry.receipt_handle) {
                    Receipt::Current(sequence) => sequence,
                    // A standard queue applies the handle of an earlier receive too.
                    Receipt::Earlier(sequence) if !queue.fifo => sequence,
                    Receipt::Earlier(_) => return Err(expired_receipt()),
                    Receipt::Gone => {
                        return Err(receipt_error(
                            "InvalidParameterValue",
                            &format!(
                                "Value {} for parameter ReceiptHandle is invalid. Reason: Message does not exist or is not available for visibility timeout change.",
                                entry.receipt_handle
                            ),
                        ));
                    }
                    Receipt::Invalid => return Err(invalid_receipt(&entry.receipt_handle)),
                };
                let Some(message) = queue.messages.get(sequence) else { return Err(invalid_receipt(&entry.receipt_handle)) };
                // A standard queue changes the visibility of a message that is visible again too
                // (hiding it); a FIFO queue expires the handle once the message is visible
                // (docs/parity M6).
                if queue.fifo && !message.in_flight {
                    return Err(expired_receipt());
                }
                // The visibility of a received message ends at most 12 hours after the receive.
                if message.received_at.is_some_and(|at| now.duration_since(at) + timeout > MAX_VISIBILITY) {
                    return Err(receipt_error(
                        "InvalidParameterValue",
                        &format!(
                            "Value {} for parameter VisibilityTimeout is invalid. Reason: Total VisibilityTimeout for the message is beyond the limit [43200 seconds].",
                            timeout.as_secs()
                        ),
                    ));
                }
                queue.messages.change_visibility(sequence, now, timeout);
                changed = true;
                Ok(())
            })
            .collect();
        // A message can become visible sooner than a waiting long poll planned to look again:
        // wake them all, they compute their next wake-up again.
        if changed {
            queue.notify.notify_waiters();
            serve_orphans(&mut state, queue_url, now);
        }
        Ok(results)
    }

    async fn get_queue_url(&self, name: &str, owner_account_id: Option<&str>) -> Result<String> {
        self.inner.faults.check("sqs", "GetQueueUrl", Some(name))?;
        let state = self.inner.state.lock();
        let url = queue_url(&self.inner.region, owner_account_id.unwrap_or(&self.account), name);
        if !state.queues.contains_key(&url) {
            return Err(queue_not_found("GetQueueUrl"));
        }
        self.authorize(&state, &url, "GetQueueUrl", Some("sqs:GetQueueUrl"))?;
        Ok(url)
    }

    async fn get_queue_attributes(&self, queue_url: &str) -> Result<StringMap> {
        self.inner.faults.check("sqs", "GetQueueAttributes", Some(queue_name(queue_url)))?;
        let mut state = self.inner.state.lock();
        self.authorize(&state, queue_url, "GetQueueAttributes", Some("sqs:GetQueueAttributes"))?;
        let now = Instant::now();
        serve_orphans(&mut state, queue_url, now);
        let lag = state.attribute_lag;
        let queue = state.queues.get_mut(queue_url).ok_or_else(|| queue_not_found("GetQueueAttributes"))?;
        queue.messages.promote(now);
        // With a lag, the attributes from before the oldest write made less than `lag` ago.
        let since = now.checked_sub(lag);
        let mut attributes = (!lag.is_zero())
            .then(|| queue.attribute_history.iter().find(|(at, _)| since.is_none_or(|since| *at > since)))
            .flatten()
            .map_or_else(|| queue.attributes.clone(), |(_, before)| before.clone());
        let (visible, in_flight, delayed) = queue.messages.reported_counts(now);
        attributes.insert("ApproximateNumberOfMessages".into(), visible.to_string());
        attributes.insert("ApproximateNumberOfMessagesNotVisible".into(), in_flight.to_string());
        attributes.insert("ApproximateNumberOfMessagesDelayed".into(), delayed.to_string());
        Ok(attributes)
    }

    async fn create_queue(&self, name: &str, attributes: &StringMap, tags: &StringMap) -> Result<String> {
        self.inner.faults.check("sqs", "CreateQueue", Some(name))?;
        self.inner.create_queue(&self.account, name, attributes, tags)
    }

    async fn set_queue_attributes(&self, queue_url: &str, attributes: &StringMap) -> Result<()> {
        self.inner.faults.check("sqs", "SetQueueAttributes", Some(queue_name(queue_url)))?;
        let mut state = self.inner.state.lock();
        self.authorize(&state, queue_url, "SetQueueAttributes", None)?;
        let queue = state.queues.get(queue_url).ok_or_else(|| queue_not_found("SetQueueAttributes"))?;
        let (fifo, source_arn) = (queue.fifo, queue.arn.clone());
        validate_queue_attributes("SetQueueAttributes", attributes, fifo, &source_arn, Some(&queue.attributes))?;
        if let Some(policy) = attributes.get("RedrivePolicy")
            && !policy.is_empty()
        {
            RedrivePolicy::validate(&state, "SetQueueAttributes", policy, fifo, &source_arn)?;
        }
        let lag = state.attribute_lag;
        let queue = state.queues.get_mut(queue_url).ok_or_else(|| queue_not_found("SetQueueAttributes"))?;
        if !lag.is_zero() {
            let now = Instant::now();
            queue.attribute_history.retain(|(at, _)| now.checked_sub(lag).is_none_or(|since| *at > since));
            queue.attribute_history.push((now, queue.attributes.clone()));
        }
        for (key, value) in attributes {
            if value.is_empty() {
                queue.attributes.remove(key);
            } else {
                queue.attributes.insert(key.clone(), value.clone());
            }
        }
        if attributes.contains_key("Policy") {
            queue.policy = policy_of(&queue.attributes);
        }
        sse_follows_kms(&mut queue.attributes, attributes);
        queue.attributes.insert("LastModifiedTimestamp".into(), OffsetDateTime::now_utc().unix_timestamp().to_string());
        queue.notify.notify_waiters();
        Ok(())
    }

    async fn list_queue_tags(&self, queue_url: &str) -> Result<StringMap> {
        self.inner.faults.check("sqs", "ListQueueTags", Some(queue_name(queue_url)))?;
        let state = self.inner.state.lock();
        self.authorize(&state, queue_url, "ListQueueTags", None)?;
        Ok(state.queues.get(queue_url).ok_or_else(|| queue_not_found("ListQueueTags"))?.tags.clone())
    }

    async fn tag_queue(&self, queue_url: &str, tags: &StringMap) -> Result<()> {
        self.inner.faults.check("sqs", "TagQueue", Some(queue_name(queue_url)))?;
        let mut state = self.inner.state.lock();
        self.authorize(&state, queue_url, "TagQueue", None)?;
        state.queues.get_mut(queue_url).ok_or_else(|| queue_not_found("TagQueue"))?.tags.extend(tags.clone());
        Ok(())
    }

    async fn delete_queue(&self, queue_url: &str) -> Result<()> {
        self.inner.faults.check("sqs", "DeleteQueue", Some(queue_name(queue_url)))?;
        let mut state = self.inner.state.lock();
        self.authorize(&state, queue_url, "DeleteQueue", None)?;
        let queue = state.queues.remove(queue_url).ok_or_else(|| queue_not_found("DeleteQueue"))?;
        queue.notify.notify_waiters();
        let now = Instant::now();
        state.deleted_queues.retain(|_, at| now.duration_since(*at) < SQS_COOLDOWN);
        state.deleted_queues.insert(queue.url, now);
        Ok(())
    }

    async fn purge_queue(&self, queue_url: &str) -> Result<()> {
        self.inner.faults.check("sqs", "PurgeQueue", Some(queue_name(queue_url)))?;
        let mut state = self.inner.state.lock();
        self.authorize(&state, queue_url, "PurgeQueue", Some("sqs:PurgeQueue"))?;
        let queue = state.queues.get_mut(queue_url).ok_or_else(|| queue_not_found("PurgeQueue"))?;
        let now = Instant::now();
        if queue.purged_at.is_some_and(|at| now.duration_since(at) < SQS_COOLDOWN) {
            return Err(Error::from(
                AwsError::new(
                    "sqs",
                    "PurgeQueue",
                    AwsErrorKind::Throttling,
                    format!("Only one PurgeQueue operation on {} is allowed every 60 seconds.", queue.name),
                )
                .with_code("AWS.SimpleQueueService.PurgeQueueInProgress")
                .with_status(403),
            ));
        }
        queue.purged_at = Some(now);
        queue.messages.clear();
        Ok(())
    }
}

impl Inner {
    /// `CreateQueue`, by `account`.
    fn create_queue(&self, account: &str, name: &str, attributes: &StringMap, tags: &StringMap) -> Result<String> {
        let fifo_attribute = attributes.get("FifoQueue").map(String::as_str) == Some("true");
        // Only a queue created with FifoQueue=true may (and must) end with .fifo.
        let base = if fifo_attribute { name.strip_suffix(".fifo") } else { Some(name) };
        let valid_name = base.is_some_and(|base| {
            !base.is_empty()
                && name.len() <= 80
                && base.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        });
        if !valid_name {
            return Err(invalid(
                "sqs",
                "CreateQueue",
                if fifo_attribute {
                    "The name of a FIFO queue can only include alphanumeric characters, hyphens, or underscores, must end with .fifo suffix and be 1 to 80 in length."
                } else {
                    "Can only include alphanumeric characters, hyphens, or underscores. 1 to 80 in length"
                },
            ));
        }
        let url = queue_url(&self.region, account, name);
        let queue_arn = arn::queue_arn(&self.region, account, name);
        validate_queue_attributes("CreateQueue", attributes, fifo_attribute, &queue_arn, None)?;
        let mut state = self.state.lock();
        if let Some(policy) = attributes.get("RedrivePolicy") {
            RedrivePolicy::validate(&state, "CreateQueue", policy, fifo_attribute, &queue_arn)?;
        }
        if state.deleted_queues.get(&url).is_some_and(|at| at.elapsed() < SQS_COOLDOWN) {
            return Err(aws_error(
                "sqs",
                "CreateQueue",
                AwsErrorKind::Throttling,
                "AWS.SimpleQueueService.QueueDeletedRecently",
                "You must wait 60 seconds after deleting a queue before you can create another with the same name.",
            ));
        }
        if let Some(existing) = state.queues.get(&url) {
            if let Some((key, _)) = attributes.iter().find(|(key, value)| existing.attributes.get(*key) != Some(value))
            {
                return Err(aws_error(
                    "sqs",
                    "CreateQueue",
                    AwsErrorKind::InvalidRequest,
                    "QueueAlreadyExists",
                    format!("A queue already exists with the same name and a different value for attribute {key}"),
                ));
            }
            return Ok(url);
        }
        let now = OffsetDateTime::now_utc().unix_timestamp().to_string();
        let mut all = StringMap::from([
            ("VisibilityTimeout".to_string(), "30".to_string()),
            ("MessageRetentionPeriod".to_string(), "345600".to_string()),
            ("DelaySeconds".to_string(), "0".to_string()),
            ("MaximumMessageSize".to_string(), DEFAULT_MAX_MESSAGE_SIZE.to_string()),
            ("ReceiveMessageWaitTimeSeconds".to_string(), "0".to_string()),
            ("SqsManagedSseEnabled".to_string(), "true".to_string()),
            ("QueueArn".to_string(), queue_arn.clone()),
            ("CreatedTimestamp".to_string(), now.clone()),
            ("LastModifiedTimestamp".to_string(), now),
        ]);
        if fifo_attribute {
            all.insert("ContentBasedDeduplication".into(), "false".into());
            all.insert("DeduplicationScope".into(), "queue".into());
            all.insert("FifoThroughputLimit".into(), "perQueue".into());
        }
        all.extend(attributes.clone());
        sse_follows_kms(&mut all, attributes);
        let messages = Messages::new(state.count_lag);
        state.queues.insert(
            url.clone(),
            Queue {
                name: name.to_string(),
                url: url.clone(),
                arn: queue_arn,
                owner: account.to_string(),
                policy: policy_of(&all),
                fifo: fifo_attribute,
                attributes: all,
                tags: tags.clone(),
                messages,
                in_flight_limit: self.options.in_flight_limit,
                dedup: Dedup::default(),
                notify: Arc::new(Notify::new()),
                purged_at: None,
                orphans: Vec::new(),
                attribute_history: Vec::new(),
            },
        );
        Ok(url)
    }

    /// `CreateTopic`, by `account`.
    fn create_topic(&self, account: &str, name: &str, attributes: &StringMap, tags: &StringMap) -> Result<String> {
        let fifo = attributes.get("FifoTopic").map(String::as_str) == Some("true");
        // Only a topic created with FifoTopic=true may (and must) end with .fifo.
        let base = if fifo { name.strip_suffix(".fifo") } else { Some(name) };
        let valid_name = base.is_some_and(|base| {
            !base.is_empty()
                && name.len() <= 256
                && base.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        });
        if !valid_name {
            return Err(sns_invalid("CreateTopic", "Invalid parameter: Topic Name"));
        }
        for (key, value) in attributes {
            validate_topic_attribute("CreateTopic", fifo, key, value)?;
        }
        let topic_arn = arn::topic_arn(&self.region, account, name);
        let mut state = self.state.lock();
        if let Some(existing) = state.topics.get(&topic_arn) {
            if attributes.iter().any(|(key, value)| existing.attributes.get(key) != Some(value)) {
                return Err(sns_invalid(
                    "CreateTopic",
                    "Invalid parameter: Attributes Reason: Topic already exists with different attributes",
                ));
            }
            return Ok(topic_arn);
        }
        let mut all = StringMap::from([
            ("TopicArn".to_string(), topic_arn.clone()),
            ("Owner".to_string(), account.to_string()),
            ("DisplayName".to_string(), String::new()),
            ("Policy".to_string(), default_topic_policy(&topic_arn, account)),
            ("EffectiveDeliveryPolicy".to_string(), DEFAULT_DELIVERY_POLICY.to_string()),
        ]);
        if fifo {
            all.insert("ContentBasedDeduplication".into(), "false".into());
        }
        all.extend(attributes.clone());
        let policy = topic_policy("CreateTopic", &all["Policy"], &topic_arn)?;
        state.topics.insert(
            topic_arn.clone(),
            Topic {
                owner: account.to_string(),
                fifo,
                attributes: all,
                policy,
                tags: tags.clone(),
                dedup: Dedup::default(),
            },
        );
        Ok(topic_arn)
    }
}

/// The parsed `Policy` attribute of a queue (validated when it was set).
fn policy_of(attributes: &StringMap) -> Option<Policy> {
    attributes.get("Policy").and_then(|policy| Policy::of_queue(policy).ok())
}

/// Parses a topic's `Policy`, refusing a malformed one.
fn topic_policy(operation: &'static str, policy: &str, topic_arn: &str) -> Result<Policy> {
    Policy::of_topic(policy, topic_arn).map_err(|refusal| {
        let prefix = if operation == "CreateTopic" { "Attributes Reason: " } else { "" };
        // docs/parity X7; the texts for the other rules are the broker's.
        let text = match refusal {
            access::Refusal::Malformed(_) | access::Refusal::NoResource => "Policy Error: null".to_string(),
            access::Refusal::Sns(reason) => format!("{prefix}{reason}"),
            access::Refusal::Rule(reason) => format!("{prefix}Policy Error: {reason}"),
            access::Refusal::Statements { count, quota } => {
                format!("{prefix}Policy Error: {count} statements, of which {quota} are allowed")
            }
            access::Refusal::Bytes { count, quota } => {
                format!("{prefix}Policy Error: {count} bytes, of which {quota} are allowed")
            }
        };
        sns_invalid(operation, format!("Invalid parameter: {text}"))
    })
}

/// SNS refuses FIFO group and deduplication ids that SQS refuses, with its own text
/// (docs/parity M8, S11).
fn check_fifo_ids(operation: &'static str, request: &PublishRequest) -> Result<()> {
    for (parameter, id) in
        [("MessageGroupId", &request.group_id), ("MessageDeduplicationId", &request.deduplication_id)]
    {
        if let Some(id) = id
            && !crate::publish::is_fifo_id(id)
        {
            return Err(sns_invalid(
                operation,
                format!(
                    "Invalid parameter: The {parameter} parameter can only include alphanumeric and punctuation characters. 1 to 128 in length"
                ),
            ));
        }
    }
    Ok(())
}

/// SNS refuses `Number` attributes that SQS refuses, with its own text (docs/parity M11, M12).
fn check_numbers(operation: &'static str, attributes: &MessageAttributes) -> Result<()> {
    for (name, value) in attributes {
        if let (BaseType::Number, AttributeData::Text(text)) = (value.base_type(), value.data())
            && let Some(refusal) = number_refusal(text)
        {
            let reason = match refusal {
                NumberRefusal::Precision => "must have less than 38 precision digits.",
                NumberRefusal::Range => "scale must be 10^-128 and 10^126.",
            };
            return Err(aws_error(
                "sns",
                operation,
                AwsErrorKind::InvalidRequest,
                "ParameterValueInvalid",
                format!("Message attribute '{name}' number value [{text}] {reason}"),
            ));
        }
    }
    Ok(())
}

/// SNS refuses requests with the code `InvalidParameter` (SQS with `InvalidParameterValue`).
fn sns_invalid(operation: &'static str, message: impl Into<String>) -> Error {
    aws_error("sns", operation, AwsErrorKind::InvalidRequest, "InvalidParameter", message)
}

/// SNS's default access policy of a topic: the owner's account may use it. The text is SNS's, keys
/// in its order (docs/parity S2).
fn default_topic_policy(topic_arn: &str, account: &str) -> String {
    format!(
        r#"{{"Version":"2008-10-17","Id":"__default_policy_ID","Statement":[{{"Sid":"__default_statement_ID","Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["SNS:GetTopicAttributes","SNS:SetTopicAttributes","SNS:AddPermission","SNS:RemovePermission","SNS:DeleteTopic","SNS:Subscribe","SNS:ListSubscriptionsByTopic","SNS:Publish"],"Resource":"{topic_arn}","Condition":{{"StringEquals":{{"AWS:SourceOwner":"{account}"}}}}}}]}}"#
    )
}

/// SNS's default delivery policy of a topic, as `EffectiveDeliveryPolicy` reports it.
const DEFAULT_DELIVERY_POLICY: &str = r#"{"http":{"defaultHealthyRetryPolicy":{"minDelayTarget":20,"maxDelayTarget":20,"numRetries":3,"numMaxDelayRetries":0,"numNoDelayRetries":0,"numMinDelayRetries":0,"backoffFunction":"linear"},"disableSubscriptionOverrides":false,"defaultRequestPolicy":{"headerContentType":"text/plain; charset=UTF-8"}}}"#;

/// Topic attributes only FIFO topics have.
const FIFO_TOPIC_ATTRIBUTES: [&str; 3] = ["ContentBasedDeduplication", "FifoThroughputScope", "ArchivePolicy"];

/// Validates a topic attribute like SNS; `reason` makes the text of `CreateTopic`
/// ("Attributes Reason: ...") or of `SetTopicAttributes`.
fn validate_topic_attribute(operation: &'static str, fifo: bool, name: &str, value: &str) -> Result<()> {
    let create = operation == "CreateTopic";
    let prefix = if create { "Invalid parameter: Attributes Reason: " } else { "Invalid parameter: " };
    if !fifo && FIFO_TOPIC_ATTRIBUTES.contains(&name) {
        return Err(sns_invalid(
            operation,
            if create {
                format!("{prefix}Unknown attribute {name}")
            } else {
                "Invalid parameter: AttributeName".into()
            },
        ));
    }
    if name == "SignatureVersion" && value != "1" && value != "2" {
        return Err(sns_invalid(
            operation,
            format!("{prefix}SignatureVersion: Invalid value '[{value}]'. Must be 1 or 2."),
        ));
    }
    if name == "MaximumMessageSize" && !value.parse::<usize>().is_ok_and(|size| (1024..=1_048_576).contains(&size)) {
        // docs/parity S1
        return Err(sns_invalid(
            operation,
            format!("{prefix}MaximumMessageSize: {value} is not an integer between 1024 and 1048576 bytes"),
        ));
    }
    Ok(())
}

fn topic_not_found(operation: &'static str) -> Error {
    aws_error("sns", operation, AwsErrorKind::NotFound, "NotFound", "Topic does not exist")
}

fn subscription_not_found(operation: &'static str) -> Error {
    aws_error("sns", operation, AwsErrorKind::NotFound, "NotFound", "Subscription does not exist")
}

fn format_timestamp(time: OffsetDateTime) -> String {
    time.replace_nanosecond(time.millisecond() as u32 * 1_000_000)
        .ok()
        .and_then(|t| t.format(&Rfc3339).ok())
        .unwrap_or_default()
}

/// What every notification of one publish shares: SNS gives them the same `MessageId` and
/// `Timestamp`, and so the same signature, which the broker makes once (outside its lock when the
/// topic had a subscription without raw delivery as the publish began). Those of FIFO topics have none.
struct Notification {
    message_id: String,
    timestamp: String,
    signature: Option<sns_signing::Signature>,
    signing: sns_signing::Signing,
}

impl Notification {
    fn new(inner: &Inner) -> Self {
        Self {
            message_id: uuid::Uuid::new_v4().to_string(),
            timestamp: format_timestamp(OffsetDateTime::now_utc()),
            signature: None,
            signing: inner.signing.clone(),
        }
    }

    /// A notification of `request`, signed now if a subscription of the topic delivers documents.
    fn prepare(inner: &Inner, topic_arn: &str, request: &PublishRequest) -> Self {
        let mut notification = Self::new(inner);
        let wrapped = {
            let state = inner.state.lock();
            state
                .subscriptions
                .values()
                .any(|s| s.topic_arn == topic_arn && s.protocol == "sqs" && s.confirmed && !s.raw())
        };
        if wrapped && !request.message.is_empty() && !is_fifo_topic(topic_arn) {
            notification.sign(topic_arn, request);
        }
        notification
    }

    fn sign(&mut self, topic_arn: &str, request: &PublishRequest) -> &sns_signing::Signature {
        self.signature.get_or_insert_with(|| {
            let fields = SignedDocument {
                kind: "Notification".into(),
                message: Some(request.message.clone()),
                message_id: self.message_id.clone(),
                subject: request.subject.clone(),
                timestamp: Some(self.timestamp.clone()),
                topic_arn: topic_arn.to_string(),
                ..SignedDocument::default()
            };
            sns_signing::Signature::of(&fields, &self.signing)
        })
    }
}

fn notification_body(
    region: &str,
    topic_arn: &str,
    subscription_arn: &str,
    notification: &mut Notification,
    sequence_number: Option<&str>,
    request: &PublishRequest,
) -> String {
    let mut attributes = serde_json::Map::new();
    for (name, value) in &request.attributes {
        let rendered = match value.data() {
            AttributeData::Text(text) => text.clone(),
            AttributeData::Binary(bytes) => BASE64.encode(bytes),
        };
        attributes.insert(name.clone(), serde_json::json!({"Type": value.data_type(), "Value": rendered}));
    }
    let mut document = serde_json::json!({
        "Type": "Notification",
        "MessageId": notification.message_id,
        "TopicArn": topic_arn,
        "Message": request.message,
        "Timestamp": notification.timestamp,
        "UnsubscribeURL": format!("https://sns.{region}.amazonaws.com/?Action=Unsubscribe&SubscriptionArn={subscription_arn}"),
    });
    if let Some(subject) = &request.subject {
        document["Subject"] = serde_json::Value::String(subject.clone());
    }
    if let Some(sequence) = sequence_number {
        document["SequenceNumber"] = serde_json::Value::String(sequence.to_string());
    }
    if !attributes.is_empty() {
        document["MessageAttributes"] = serde_json::Value::Object(attributes);
    }
    // SNS does not sign these (docs/parity S12).
    if !is_fifo_topic(topic_arn) {
        notification.sign(topic_arn, request).add_to(&mut document);
    }
    document.to_string()
}

fn publish_locked(
    inner: &Inner,
    state: &mut State,
    topic_arn: &str,
    request: PublishRequest,
    mut notification: Notification,
) -> Result<PublishOutput> {
    let sequence = state.next_sequence();
    let topic = state.topics.get_mut(topic_arn).ok_or_else(|| topic_not_found("Publish"))?;
    if request.message.is_empty() {
        return Err(aws_error(
            "sns",
            "Publish",
            AwsErrorKind::InvalidRequest,
            "InvalidParameter",
            "Invalid parameter: Empty message",
        ));
    }
    if !is_sqs_safe_text(&request.message) {
        return Err(aws_error(
            "sns",
            "Publish",
            AwsErrorKind::InvalidRequest,
            "InvalidParameter",
            "Invalid parameter: Message contains invalid characters",
        ));
    }
    check_numbers("Publish", &request.attributes)?;
    // No limit on their number: SNS takes more than a hundred, and drops the message for its raw
    // subscriptions, whose queues refuse it (docs/parity M13).
    validate_each_attribute(&request.attributes).map_err(|err| sns_invalid("Publish", err.to_string()))?;
    let limit = topic.max_message_size();
    let size = request.message.len() + attributes_encoded_len(&request.attributes);
    if size > limit {
        return Err(aws_error(
            "sns",
            "Publish",
            AwsErrorKind::InvalidRequest,
            "InvalidParameter",
            // SNS does not say the size (at most `limit`).
            "Invalid parameter: Message too long",
        ));
    }
    let now = Instant::now();
    let mut deduplication_id = request.deduplication_id.clone();
    let sequence_number = topic.fifo.then_some(sequence);
    if topic.fifo {
        if request.group_id.is_none() {
            return Err(aws_error(
                "sns",
                "Publish",
                AwsErrorKind::InvalidRequest,
                "InvalidParameter",
                "Invalid parameter: The MessageGroupId parameter is required for FIFO topics",
            ));
        }
        check_fifo_ids("Publish", &request)?;
        if deduplication_id.is_none() {
            if topic.attributes.get("ContentBasedDeduplication").map(String::as_str) == Some("true") {
                deduplication_id = Some(content_dedup_id(&request.message));
            } else {
                return Err(aws_error(
                    "sns",
                    "Publish",
                    AwsErrorKind::InvalidRequest,
                    "InvalidParameter",
                    "Invalid parameter: The topic should either have ContentBasedDeduplication enabled or MessageDeduplicationId provided explicitly",
                ));
            }
        }
        if let Some(message_id) = deduplication_id.as_ref().and_then(|id| topic.dedup.get(id, now)) {
            return Ok(PublishOutput { message_id: message_id.clone(), sequence_number });
        }
    }
    let message_id = notification.message_id.clone();
    if let (true, Some(id)) = (topic.fifo, &deduplication_id) {
        topic.dedup.insert(id.clone(), now, message_id.clone());
    }
    let active = topic.attributes.get("TracingConfig").map(String::as_str) == Some("Active");
    let trace_header =
        if active { request.trace_header.as_deref().map(sns_trace_header) } else { request.trace_header.clone() };
    let subscriptions: Vec<Arc<Subscription>> = state
        .subscriptions
        .values()
        .filter(|s| s.topic_arn == topic_arn && s.protocol == "sqs" && s.confirmed)
        .cloned()
        .collect();
    for subscription in subscriptions {
        if subscription.filter.as_ref().is_some_and(|filter| !filter.matches(&request.attributes, &request.message)) {
            continue;
        }
        delivery::deliver_or_dead_letter(state, &subscription, |fifo_queue| {
            let (body, attributes) = if subscription.raw() {
                (request.message.clone(), request.attributes.clone())
            } else {
                let body = notification_body(
                    &inner.region,
                    topic_arn,
                    &subscription.arn,
                    &mut notification,
                    sequence_number.as_deref(),
                    &request,
                );
                (body, MessageAttributes::new())
            };
            Enqueue {
                group_id: fifo_queue.then(|| request.group_id.clone().unwrap_or_else(|| "sns".into())),
                deduplication_id: fifo_queue.then(|| deduplication_id.clone().unwrap_or_else(|| message_id.clone())),
                trace_header: trace_header.clone(),
                ..Enqueue::new(body, attributes)
            }
        });
    }
    Ok(PublishOutput { message_id, sequence_number })
}

/// The trace header SNS passes on: with active tracing, SNS records a segment of its own and
/// makes it the parent; the root and the sampling decision stay (docs/parity S7).
fn sns_trace_header(header: &str) -> String {
    let parent = format!("Parent={}", &uuid::Uuid::new_v4().simple().to_string()[..16]);
    let mut parts: Vec<String> = header.split(';').map(str::to_string).collect();
    match parts.iter_mut().find(|part| part.starts_with("Parent=")) {
        Some(part) => *part = parent,
        None => parts.insert(1.min(parts.len()), parent),
    }
    parts.join(";")
}

/// Validates a subscription's filter policy like SNS (for its scope) and compiles it.
fn filter_of(
    policy: Option<&String>,
    scope: Option<&String>,
    operation: &'static str,
) -> Result<Option<Arc<FilterPolicy>>> {
    let Some(policy) = policy.filter(|policy| !policy.is_empty()) else { return Ok(None) };
    match FilterPolicy::parse(policy, FilterScope::from_attribute(scope.map(String::as_str))) {
        Ok(filter) => Ok(Some(Arc::new(filter))),
        Err(reason) => {
            // Subscribe says "Attributes Reason:" before the reason; the scope is no FilterPolicy one.
            let prefix =
                if operation == "Subscribe" { "Invalid parameter: Attributes Reason: " } else { "Invalid parameter: " };
            let attribute = if reason == filter_policy::NESTED_IN_ATTRIBUTE_SCOPE { "" } else { "FilterPolicy: " };
            Err(sns_invalid(operation, format!("{prefix}{attribute}{reason}")))
        }
    }
}

fn validate_subscription_attribute(name: &str, value: &str) -> Result<()> {
    match name {
        "RawMessageDelivery" if value != "true" && value != "false" => {
            Err(sns_invalid("SetSubscriptionAttributes", "RawMessageDelivery must be true or false"))
        }
        "DeliveryPolicy" if !value.is_empty() && serde_json::from_str::<serde_json::Value>(value).is_err() => {
            Err(sns_invalid("SetSubscriptionAttributes", format!("Invalid parameter: {name} is not valid JSON")))
        }
        "FilterPolicyScope" if value != "MessageAttributes" && value != "MessageBody" => {
            Err(sns_invalid("SetSubscriptionAttributes", "FilterPolicyScope must be MessageAttributes or MessageBody"))
        }
        _ => Ok(()),
    }
}

/// Validates a subscription's `RedrivePolicy`: its dead-letter queue must be of the account and
/// Region of the subscription, and a FIFO queue if the topic is a FIFO topic ("FIFO topic
/// subscriptions use FIFO queues, and standard topic subscriptions use standard queues").
fn validate_subscription_redrive(
    operation: &'static str,
    policy: &str,
    region: &str,
    account: &str,
    topic_arn: &str,
) -> Result<()> {
    if policy.is_empty() {
        return Ok(());
    }
    let refused = |reason: &str| {
        let prefix = if operation == "Subscribe" { "Attributes Reason: " } else { "" };
        Err(sns_invalid(operation, format!("Invalid parameter: {prefix}RedrivePolicy: {reason}")))
    };
    let Some(target) = dead_letter_target(policy) else {
        return refused("must be a JSON object with a deadLetterTargetArn");
    };
    match arn::Arn::parse(&target) {
        Ok(target) if target.service != "sqs" => refused("deadLetterTargetArn must be the ARN of an SQS queue"),
        Ok(target) if target.region == region && target.account == account => {
            if target.resource.ends_with(".fifo") == topic_arn.ends_with(".fifo") {
                Ok(())
            } else {
                refused("a FIFO topic needs a FIFO queue as dead-letter queue, a standard topic a standard queue")
            }
        }
        // docs/parity X3; the text for another Region is not known.
        Ok(target) if target.account != account => {
            refused("deadLetterTargetArn must belong to the same account as the subscription")
        }
        Ok(_) => refused("deadLetterTargetArn must be in the same Region as the subscription"),
        Err(_) => refused("deadLetterTargetArn must be the ARN of an SQS queue"),
    }
}

impl MemorySns {
    /// Whether the client's account may do `action` (`SNS:Publish`) with the topic: its owner may,
    /// others as the topic's policy says. `None` is an action no topic policy can allow. A topic
    /// that does not exist is left to the operation.
    fn authorize(
        &self,
        state: &State,
        topic_arn: &str,
        operation: &'static str,
        action: Option<&'static str>,
        keys: &[(&str, &str)],
    ) -> Result<()> {
        let Some(topic) = state.topics.get(topic_arn).filter(|topic| *topic.owner != *self.account) else {
            return Ok(());
        };
        let decision = action.map_or(Decision::NotAllowed, |action| {
            topic.policy.decide(&Request { caller: Caller::Account(&self.account), action, resource: topic_arn, keys })
        });
        if decision == Decision::Allowed {
            return Ok(());
        }
        let action = action.map_or_else(|| format!("SNS:{operation}"), str::to_string);
        Err(access_denied("sns", operation, &self.account, &action, topic_arn, decision))
    }

    /// Only the account that made a subscription reads and changes its attributes.
    fn authorize_owner(&self, subscription: &Subscription, operation: &'static str) -> Result<()> {
        if *subscription.owner == *self.account {
            return Ok(());
        }
        let action = format!("SNS:{operation}");
        Err(access_denied("sns", operation, &self.account, &action, &subscription.arn, Decision::NotAllowed))
    }

    /// SNS refuses a topic ARN of another region than the client's, in every operation
    /// (docs/parity S3).
    fn check_region(&self, operation: &'static str, topic_arn: &str) -> Result<()> {
        match arn::Arn::parse(topic_arn) {
            Ok(parsed) if parsed.region != self.inner.region => {
                Err(sns_invalid(operation, "Invalid parameter: TopicArn"))
            }
            _ => Ok(()),
        }
    }
}

#[async_trait]
impl SnsApi for MemorySns {
    async fn publish(&self, topic_arn: &str, request: PublishRequest) -> Result<PublishOutput> {
        self.inner.faults.check("sns", "Publish", Some(topic_name(topic_arn)))?;
        self.check_region("Publish", topic_arn)?;
        let notification = Notification::prepare(&self.inner, topic_arn, &request);
        let mut state = self.inner.state.lock();
        self.authorize(&state, topic_arn, "Publish", Some("SNS:Publish"), &[])?;
        publish_locked(&self.inner, &mut state, topic_arn, request, notification)
    }

    async fn publish_batch(&self, topic_arn: &str, entries: Vec<PublishRequest>) -> Result<BatchResult<PublishOutput>> {
        self.inner.faults.check("sns", "PublishBatch", Some(topic_name(topic_arn)))?;
        self.check_region("PublishBatch", topic_arn)?;
        if entries.is_empty() || entries.len() > 10 {
            return Err(sns_invalid("PublishBatch", "a batch must contain 1-10 entries"));
        }
        let mut notifications: Vec<Notification> =
            entries.iter().map(|entry| Notification::prepare(&self.inner, topic_arn, entry)).collect();
        let mut state = self.inner.state.lock();
        self.authorize(&state, topic_arn, "PublishBatch", Some("SNS:Publish"), &[])?;
        let topic = state.topics.get(topic_arn).ok_or_else(|| topic_not_found("PublishBatch"))?;
        // An invalid FIFO id fails the whole call, not its entry (docs/parity S11).
        if topic.fifo {
            for entry in &entries {
                check_fifo_ids("PublishBatch", entry)?;
            }
        }
        // So does an invalid number (docs/parity M12).
        for entry in &entries {
            check_numbers("PublishBatch", &entry.attributes)?;
        }
        // The topic's limit is on the entries together (docs/parity M14).
        let size: usize =
            entries.iter().map(|entry| entry.message.len() + attributes_encoded_len(&entry.attributes)).sum();
        if size > topic.max_message_size() {
            return Err(aws_error(
                "sns",
                "PublishBatch",
                AwsErrorKind::InvalidRequest,
                "BatchRequestTooLong",
                "The length of all the messages put together is more than the limit.",
            ));
        }
        // Like SNS: one trace header per call, kept only when every entry has the same one.
        let trace_header = crate::backend::shared_trace_header(&entries).map(str::to_string);
        Ok(entries
            .into_iter()
            .zip(notifications.drain(..))
            .map(|(entry, notification)| {
                let entry = PublishRequest { trace_header: trace_header.clone(), ..entry };
                publish_locked(&self.inner, &mut state, topic_arn, entry, notification).map_err(|err| entry_error(&err))
            })
            .collect())
    }

    async fn create_topic(&self, name: &str, attributes: &StringMap, tags: &StringMap) -> Result<String> {
        self.inner.faults.check("sns", "CreateTopic", Some(name))?;
        self.inner.create_topic(&self.account, name, attributes, tags)
    }

    async fn get_topic_attributes(&self, topic_arn: &str) -> Result<StringMap> {
        self.inner.faults.check("sns", "GetTopicAttributes", Some(topic_name(topic_arn)))?;
        self.check_region("GetTopicAttributes", topic_arn)?;
        let mut state = self.inner.state.lock();
        self.authorize(&state, topic_arn, "GetTopicAttributes", Some("SNS:GetTopicAttributes"), &[])?;
        state.expire_confirmations(Instant::now());
        let topic = state.topics.get(topic_arn).ok_or_else(|| topic_not_found("GetTopicAttributes"))?;
        let mut attributes = topic.attributes.clone();
        let (confirmed, pending): (Vec<_>, Vec<_>) =
            state.subscriptions.values().filter(|s| s.topic_arn == topic_arn).partition(|s| s.confirmed);
        attributes.insert("SubscriptionsConfirmed".into(), confirmed.len().to_string());
        attributes.insert("SubscriptionsPending".into(), pending.len().to_string());
        let deleted = state.unsubscribed.iter().filter(|(_, sub)| sub.topic_arn == topic_arn).count();
        attributes.insert("SubscriptionsDeleted".into(), deleted.to_string());
        Ok(attributes)
    }

    async fn set_topic_attribute(&self, topic_arn: &str, name: &str, value: &str) -> Result<()> {
        self.inner.faults.check("sns", "SetTopicAttributes", Some(topic_name(topic_arn)))?;
        self.check_region("SetTopicAttributes", topic_arn)?;
        if name == "FifoTopic" {
            return Err(sns_invalid("SetTopicAttributes", "Invalid parameter: AttributeName"));
        }
        let mut state = self.inner.state.lock();
        self.authorize(&state, topic_arn, "SetTopicAttributes", Some("SNS:SetTopicAttributes"), &[])?;
        let topic = state.topics.get_mut(topic_arn).ok_or_else(|| topic_not_found("SetTopicAttributes"))?;
        validate_topic_attribute("SetTopicAttributes", topic.fifo, name, value)?;
        if name == "Policy" {
            topic.policy = topic_policy("SetTopicAttributes", value, topic_arn)?;
        }
        topic.attributes.insert(name.to_string(), value.to_string());
        Ok(())
    }

    async fn list_topic_tags(&self, topic_arn: &str) -> Result<StringMap> {
        self.inner.faults.check("sns", "ListTagsForResource", Some(topic_name(topic_arn)))?;
        self.check_region("ListTagsForResource", topic_arn)?;
        let state = self.inner.state.lock();
        self.authorize(&state, topic_arn, "ListTagsForResource", Some("SNS:ListTagsForResource"), &[])?;
        Ok(state.topics.get(topic_arn).ok_or_else(|| topic_not_found("ListTagsForResource"))?.tags.clone())
    }

    async fn tag_topic(&self, topic_arn: &str, tags: &StringMap) -> Result<()> {
        self.inner.faults.check("sns", "TagResource", Some(topic_name(topic_arn)))?;
        self.check_region("TagResource", topic_arn)?;
        let mut state = self.inner.state.lock();
        self.authorize(&state, topic_arn, "TagResource", None, &[])?;
        state.topics.get_mut(topic_arn).ok_or_else(|| topic_not_found("TagResource"))?.tags.extend(tags.clone());
        Ok(())
    }

    async fn delete_topic(&self, topic_arn: &str) -> Result<()> {
        self.inner.faults.check("sns", "DeleteTopic", Some(topic_name(topic_arn)))?;
        self.check_region("DeleteTopic", topic_arn)?;
        let mut state = self.inner.state.lock();
        self.authorize(&state, topic_arn, "DeleteTopic", Some("SNS:DeleteTopic"), &[])?;
        state.topics.remove(topic_arn);
        state.subscriptions.retain(|_, sub| sub.topic_arn != topic_arn);
        state.unsubscribed.retain(|(_, sub)| sub.topic_arn != topic_arn);
        Ok(())
    }

    async fn subscribe(
        &self,
        topic_arn: &str,
        protocol: &str,
        endpoint: &str,
        attributes: &StringMap,
    ) -> Result<String> {
        self.inner.faults.check("sns", "Subscribe", Some(topic_name(topic_arn)))?;
        self.check_region("Subscribe", topic_arn)?;
        for (name, value) in attributes {
            validate_subscription_attribute(name, value)?;
        }
        if let Some(policy) = attributes.get("RedrivePolicy") {
            validate_subscription_redrive("Subscribe", policy, &self.inner.region, &self.account, topic_arn)?;
        }
        let filter = filter_of(attributes.get("FilterPolicy"), attributes.get("FilterPolicyScope"), "Subscribe")?;
        let mut state = self.inner.state.lock();
        state.expire_confirmations(Instant::now());
        let keys = [("sns:endpoint", endpoint), ("sns:protocol", protocol)];
        self.authorize(&state, topic_arn, "Subscribe", Some("SNS:Subscribe"), &keys)?;
        let topic = state.topics.get(topic_arn).ok_or_else(|| topic_not_found("Subscribe"))?;
        // SNS delivers to FIFO queues from FIFO topics only (a FIFO topic may deliver to standard queues).
        if protocol == "sqs" && endpoint.ends_with(".fifo") && !topic.fifo {
            // SNS's text, with "Invalid parameter:" twice.
            return Err(sns_invalid(
                "Subscribe",
                "Invalid parameter: Invalid parameter: Endpoint Reason: FIFO SQS Queues can not be subscribed to standard SNS topics",
            ));
        }
        // Whoever subscribes someone else's queue needs its owner to confirm it.
        let confirmed = protocol != "sqs" || account_of(endpoint).is_none_or(|owner| *owner == *self.account);
        if let Some(existing) = state
            .subscriptions
            .values_mut()
            .find(|s| s.topic_arn == topic_arn && s.protocol == protocol && s.endpoint == endpoint)
        {
            if attributes.iter().any(|(key, value)| existing.attributes.get(key) != Some(value)) {
                return Err(sns_invalid(
                    "Subscribe",
                    "Invalid parameter: Attributes Reason: Subscription already exists with different attributes",
                ));
            }
            if confirmed && !existing.confirmed {
                Arc::make_mut(existing).confirmed = true;
            }
            let existing = existing.clone();
            if !existing.confirmed {
                delivery::send_notice(&mut state, &self.inner, &existing, Notice::SubscriptionConfirmation);
            }
            return Ok(existing.arn.clone());
        }
        if state.unsubscribed.iter().any(|(_, s)| {
            s.topic_arn == topic_arn && s.protocol == protocol && s.endpoint == endpoint && *s.owner == *self.account
        }) {
            return Err(sns_invalid(
                "Subscribe",
                "Invalid parameter: Endpoint Reason: The subscription of this endpoint was deleted by another account: \
                 it can only be restored for now",
            ));
        }
        let subscription_arn = format!("{topic_arn}:{}", uuid::Uuid::new_v4());
        let mut all = StringMap::from([("RawMessageDelivery".to_string(), "false".to_string())]);
        all.extend(attributes.clone());
        let subscription = Arc::new(Subscription {
            arn: subscription_arn.clone(),
            topic_arn: topic_arn.to_string(),
            protocol: protocol.to_string(),
            endpoint: endpoint.to_string(),
            attributes: all,
            filter,
            owner: self.account.to_string(),
            confirmed,
            authenticate_on_unsubscribe: confirmed,
            confirmation: (!confirmed).then(Confirmation::request),
        });
        state.subscriptions.insert(subscription_arn.clone(), subscription.clone());
        if !confirmed {
            delivery::send_notice(&mut state, &self.inner, &subscription, Notice::SubscriptionConfirmation);
        }
        Ok(subscription_arn)
    }

    async fn list_subscriptions_by_topic(&self, topic_arn: &str) -> Result<Vec<SubscriptionInfo>> {
        self.inner.faults.check("sns", "ListSubscriptionsByTopic", Some(topic_name(topic_arn)))?;
        self.check_region("ListSubscriptionsByTopic", topic_arn)?;
        let mut state = self.inner.state.lock();
        state.expire_confirmations(Instant::now());
        self.authorize(&state, topic_arn, "ListSubscriptionsByTopic", Some("SNS:ListSubscriptionsByTopic"), &[])?;
        if !state.topics.contains_key(topic_arn) {
            return Err(topic_not_found("ListSubscriptionsByTopic"));
        }
        // The status of a subscription nobody confirmed yet, or that was removed, stands for its ARN.
        let current = state
            .subscriptions
            .values()
            .map(|s| (&**s, if s.confirmed { s.arn.as_str() } else { "PendingConfirmation" }));
        let deleted = state.unsubscribed.iter().map(|(_, s)| (s, "Deleted"));
        Ok(current
            .chain(deleted)
            .filter(|(s, _)| s.topic_arn == topic_arn)
            .map(|(s, arn)| SubscriptionInfo {
                subscription_arn: arn.to_string(),
                owner: s.owner.clone(),
                protocol: s.protocol.clone(),
                endpoint: s.endpoint.clone(),
                topic_arn: s.topic_arn.clone(),
            })
            .collect())
    }

    async fn get_subscription_attributes(&self, subscription_arn: &str) -> Result<StringMap> {
        self.inner.faults.check("sns", "GetSubscriptionAttributes", Some(subscription_topic(subscription_arn)))?;
        let mut state = self.inner.state.lock();
        state.expire_confirmations(Instant::now());
        let subscription = state
            .subscriptions
            .get(subscription_arn)
            .ok_or_else(|| subscription_not_found("GetSubscriptionAttributes"))?;
        self.authorize_owner(subscription, "GetSubscriptionAttributes")?;
        let mut attributes = subscription.attributes.clone();
        attributes.insert("SubscriptionArn".into(), subscription.arn.clone());
        attributes.insert("TopicArn".into(), subscription.topic_arn.clone());
        attributes.insert("Protocol".into(), subscription.protocol.clone());
        attributes.insert("Endpoint".into(), subscription.endpoint.clone());
        attributes.insert("Owner".into(), subscription.owner.clone());
        attributes.insert("PendingConfirmation".into(), (!subscription.confirmed).to_string());
        attributes.insert("ConfirmationWasAuthenticated".into(), subscription.confirmed.to_string());
        // Who subscribed (the broker knows the account, not who in it).
        attributes.insert("SubscriptionPrincipal".into(), access::root_arn(&subscription.owner));
        // A filter policy applies to the attributes unless its scope says otherwise.
        if attributes.get("FilterPolicy").is_some_and(|policy| !policy.is_empty()) {
            attributes.entry("FilterPolicyScope".into()).or_insert_with(|| "MessageAttributes".into());
        }
        Ok(attributes)
    }

    async fn set_subscription_attribute(&self, subscription_arn: &str, name: &str, value: &str) -> Result<()> {
        self.inner.faults.check("sns", "SetSubscriptionAttributes", Some(subscription_topic(subscription_arn)))?;
        validate_subscription_attribute(name, value)?;
        let mut state = self.inner.state.lock();
        state.expire_confirmations(Instant::now());
        let subscription = state
            .subscriptions
            .get_mut(subscription_arn)
            .ok_or_else(|| subscription_not_found("SetSubscriptionAttributes"))?;
        self.authorize_owner(subscription, "SetSubscriptionAttributes")?;
        if name == "RedrivePolicy" {
            validate_subscription_redrive(
                "SetSubscriptionAttributes",
                value,
                &self.inner.region,
                &subscription.owner,
                &subscription.topic_arn,
            )?;
        }
        let subscription = Arc::make_mut(subscription);
        let mut attributes = subscription.attributes.clone();
        if value.is_empty() {
            attributes.remove(name);
        } else {
            attributes.insert(name.to_string(), value.to_string());
        }
        if name == "FilterPolicy" || name == "FilterPolicyScope" {
            subscription.filter = filter_of(
                attributes.get("FilterPolicy"),
                attributes.get("FilterPolicyScope"),
                "SetSubscriptionAttributes",
            )?;
        }
        subscription.attributes = attributes;
        Ok(())
    }

    async fn unsubscribe(&self, subscription_arn: &str) -> Result<()> {
        self.inner.faults.check("sns", "Unsubscribe", Some(subscription_topic(subscription_arn)))?;
        let mut state = self.inner.state.lock();
        state.expire_confirmations(Instant::now());
        let Some(subscription) = state.subscriptions.get(subscription_arn) else { return Ok(()) };
        let owner = *subscription.owner == *self.account;
        let topic_owner = account_of(&subscription.topic_arn).is_some_and(|account| *account == *self.account);
        if !owner && !topic_owner && (subscription.authenticate_on_unsubscribe || !subscription.confirmed) {
            return self.authorize_owner(subscription, "Unsubscribe");
        }
        if !subscription.confirmed {
            return Err(sns_invalid(
                "Unsubscribe",
                "Invalid parameter: SubscriptionArn Reason: Cannot unsubscribe a subscription that is pending confirmation",
            ));
        }
        let notify = !owner && !subscription.authenticate_on_unsubscribe;
        if let Some(removed) = state.subscriptions.remove(subscription_arn).filter(|_| !owner) {
            let confirmation = notify.then(Confirmation::request);
            let removed = Subscription { confirmation, ..Arc::unwrap_or_clone(removed) };
            delivery::send_notice(&mut state, &self.inner, &removed, Notice::UnsubscribeConfirmation);
            state.unsubscribed.push((Instant::now(), removed));
        }
        Ok(())
    }

    async fn confirm_subscription(&self, topic_arn: &str, token: &str) -> Result<String> {
        self.inner.faults.check("sns", "ConfirmSubscription", Some(topic_name(topic_arn)))?;
        self.check_region("ConfirmSubscription", topic_arn)?;
        let mut state = self.inner.state.lock();
        if !state.topics.contains_key(topic_arn) {
            return Err(topic_not_found("ConfirmSubscription"));
        }
        // The token is the permission: SNS sends it to the queue, whoever calls.
        state
            .confirm(topic_arn, token, Instant::now())
            .ok_or_else(|| sns_invalid("ConfirmSubscription", "Invalid parameter: Token"))
    }
}

fn bucket_already_exists() -> Error {
    aws_error(
        "s3",
        "CreateBucket",
        AwsErrorKind::InvalidRequest,
        "BucketAlreadyExists",
        "The requested bucket name is not available. The bucket namespace is shared by all users of the system. \
         Please select a different name and try again.",
    )
}

fn no_such_bucket(operation: &'static str) -> Error {
    aws_error("s3", operation, AwsErrorKind::NotFound, "NoSuchBucket", "The specified bucket does not exist")
}

impl MemoryObjects {
    /// The bucket, if it exists and `expected_owner` (when given) owns it, with S3's errors.
    fn bucket<'a>(
        state: &'a mut State,
        bucket: &str,
        expected_owner: Option<&str>,
        operation: &'static str,
    ) -> Result<Option<&'a mut Bucket>> {
        if let Some(owner) = expected_owner
            && (owner.len() != 12 || !owner.bytes().all(|b| b.is_ascii_digit()))
        {
            return Err(aws_error(
                "s3",
                operation,
                AwsErrorKind::InvalidRequest,
                "InvalidBucketOwnerAWSAccountID",
                format!("The value of the expected bucket owner parameter must be an AWS Account ID... [{owner}]"),
            ));
        }
        match state.buckets.get_mut(bucket) {
            Some(found) if expected_owner.is_some_and(|owner| owner != found.owner) => {
                Err(aws_error("s3", operation, AwsErrorKind::AccessDenied, "AccessDenied", "Access Denied"))
            }
            found => Ok(found),
        }
    }
}

fn encode_key(key: &str) -> String {
    key.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => (b as char).to_string(),
            other => format!("%{other:02X}"),
        })
        .collect()
}

fn decode_key(encoded: &str) -> Option<String> {
    let bytes = encoded.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let hex = encoded.get(index + 1..index + 3)?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).ok()
}

#[async_trait]
impl ObjectStoreApi for MemoryObjects {
    async fn put_object(
        &self,
        bucket: &str,
        key: &str,
        data: Bytes,
        options: &PutOptions,
        expected_owner: Option<&str>,
    ) -> Result<()> {
        self.inner.faults.check("s3", "PutObject", Some(bucket))?;
        if let Some(expected) = &options.sha256
            && !hex::encode(Sha256::digest(&data)).eq_ignore_ascii_case(expected)
        {
            return Err(aws_error(
                "s3",
                "PutObject",
                AwsErrorKind::InvalidRequest,
                "BadDigest",
                "The SHA256 you specified did not match the calculated checksum.",
            ));
        }
        // A copy: the data may be shared with a Python object (a published message's body), which
        // must not be released by whichever thread drops the broker's object.
        let data = Bytes::copy_from_slice(&data);
        let mut state = self.inner.state.lock();
        let found = Self::bucket(&mut state, bucket, expected_owner, "PutObject")?;
        found.ok_or_else(|| no_such_bucket("PutObject"))?.objects.insert(key.to_string(), StoredObject { data });
        Ok(())
    }

    async fn get_object(
        &self,
        bucket: &str,
        key: &str,
        max_bytes: usize,
        expected_owner: Option<&str>,
        _verify_checksum: bool,
    ) -> Result<Bytes> {
        self.inner.faults.check("s3", "GetObject", Some(bucket))?;
        let mut state = self.inner.state.lock();
        let found = Self::bucket(&mut state, bucket, expected_owner, "GetObject")?;
        let object = found.ok_or_else(|| no_such_bucket("GetObject"))?.objects.get(key).ok_or_else(|| {
            aws_error("s3", "GetObject", AwsErrorKind::NotFound, "NoSuchKey", "The specified key does not exist.")
        })?;
        if object.data.len() > max_bytes {
            return Err(Error::Payload(format!(
                "payload of {} bytes exceeds the limit of {max_bytes} bytes",
                object.data.len()
            )));
        }
        Ok(object.data.clone())
    }

    async fn delete_object(&self, bucket: &str, key: &str, expected_owner: Option<&str>) -> Result<()> {
        self.inner.faults.check("s3", "DeleteObject", Some(bucket))?;
        let mut state = self.inner.state.lock();
        if let Some(found) = Self::bucket(&mut state, bucket, expected_owner, "DeleteObject")? {
            found.objects.remove(key);
        }
        Ok(())
    }

    async fn presign_get(&self, bucket: &str, key: &str, ttl: Duration) -> Result<String> {
        let expires = OffsetDateTime::now_utc().unix_timestamp() + i64::try_from(ttl.as_secs()).unwrap_or(i64::MAX / 2);
        Ok(format!("memory://s3/{bucket}/{}?expires={expires}", encode_key(key)))
    }

    async fn bucket_exists(&self, bucket: &str, expected_owner: Option<&str>) -> Result<bool> {
        self.inner.faults.check("s3", "HeadBucket", Some(bucket))?;
        Ok(Self::bucket(&mut self.inner.state.lock(), bucket, expected_owner, "HeadBucket")?.is_some())
    }

    async fn create_bucket(&self, bucket: &str) -> Result<()> {
        self.inner.faults.check("s3", "CreateBucket", Some(bucket))?;
        let mut state = self.inner.state.lock();
        match state.buckets.get(bucket) {
            Some(found) if *found.owner != *self.account => Err(bucket_already_exists()),
            Some(_) => Ok(()),
            None => {
                let owner = self.account.to_string();
                state.buckets.insert(bucket.to_string(), Bucket { owner, objects: BTreeMap::new() });
                Ok(())
            }
        }
    }
}

#[async_trait]
impl HttpFetch for MemoryHttp {
    async fn get(&self, url: &str, max_bytes: usize) -> Result<Bytes> {
        if let Some(certificate) = self.0.signing.certificate_at(url) {
            return Ok(certificate);
        }
        let Some(rest) = url.strip_prefix("memory://s3/") else {
            return Err(Error::Http("the in-memory backend can only fetch memory:// URLs".into()));
        };
        let (path, query) = rest.split_once('?').unwrap_or((rest, ""));
        let expires: Option<i64> =
            query.split('&').find_map(|pair| pair.strip_prefix("expires=")).and_then(|v| v.parse().ok());
        if let Some(at) = expires.filter(|at| *at < OffsetDateTime::now_utc().unix_timestamp()) {
            let expired_at = OffsetDateTime::from_unix_timestamp(at).unwrap_or(OffsetDateTime::UNIX_EPOCH);
            return Err(crate::transport::claim_check::expired_url_error(expired_at));
        }
        let (bucket, key) = path.split_once('/').ok_or_else(|| Error::Http("malformed memory URL".into()))?;
        let key = decode_key(key).ok_or_else(|| Error::Http("malformed memory URL".into()))?;
        MemoryObjects { inner: self.0.clone(), account: self.0.account.as_str().into() }
            .get_object(bucket, &key, max_bytes, None, true)
            .await
            .map_err(|err| {
                if err.is_not_found() {
                    Error::Payload("payload URL is not accessible (HTTP 404 Not Found); it may have expired".into())
                } else {
                    err
                }
            })
    }
}

#[async_trait]
impl IdentityApi for MemoryIdentity {
    async fn account_id(&self) -> Result<String> {
        Ok(self.0.clone())
    }
}

#[cfg(test)]
mod tests;
