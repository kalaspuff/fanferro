//! Fault injection: make calls to a [`MemoryBroker`](super::MemoryBroker) fail as AWS would.
//!
//! For tests of how code behaves when AWS fails partway: a publish that is throttled, a receive
//! whose queue is gone, a claim check whose upload is denied. Each [`Fault`] names an IAM action
//! (`"sqs:SendMessage"`), the AWS error code to answer with, and which calls fail: those to one
//! queue, topic or bucket (`resource`), after the first `after` matching calls, `times` times (or
//! until it is cleared). Unlike the seeded chaos of fanferro's own soak tests, faults are explicit
//! and deterministic.
//!
//! Errors are built and classified as the AWS adapter builds them from the SDK's errors (code,
//! HTTP status, retry classification), so code under test sees what it would see on AWS after the
//! SDK's own retries: an injected fault is the error a call returns in the end.

use parking_lot::Mutex;

use crate::backend::aws::errors::classify;
use crate::error::{AwsError, AwsErrorKind, Error, Result};

/// The IAM actions faults can name, with the API operations of the backend that each covers
/// (batch operations are authorized by the action of their single form, as on AWS).
const ACTIONS: &[(&str, &[&str])] = &[
    ("sqs:SendMessage", &["SendMessage", "SendMessageBatch"]),
    ("sqs:ReceiveMessage", &["ReceiveMessage"]),
    ("sqs:DeleteMessage", &["DeleteMessageBatch"]),
    ("sqs:ChangeMessageVisibility", &["ChangeMessageVisibilityBatch"]),
    ("sqs:GetQueueUrl", &["GetQueueUrl"]),
    ("sqs:GetQueueAttributes", &["GetQueueAttributes"]),
    ("sqs:SetQueueAttributes", &["SetQueueAttributes"]),
    ("sqs:CreateQueue", &["CreateQueue"]),
    ("sqs:DeleteQueue", &["DeleteQueue"]),
    ("sqs:PurgeQueue", &["PurgeQueue"]),
    ("sqs:ListQueueTags", &["ListQueueTags"]),
    ("sqs:TagQueue", &["TagQueue"]),
    ("sns:Publish", &["Publish", "PublishBatch"]),
    ("sns:CreateTopic", &["CreateTopic"]),
    ("sns:DeleteTopic", &["DeleteTopic"]),
    ("sns:GetTopicAttributes", &["GetTopicAttributes"]),
    ("sns:SetTopicAttributes", &["SetTopicAttributes"]),
    ("sns:ListTagsForResource", &["ListTagsForResource"]),
    ("sns:TagResource", &["TagResource"]),
    ("sns:Subscribe", &["Subscribe"]),
    ("sns:Unsubscribe", &["Unsubscribe"]),
    ("sns:ConfirmSubscription", &["ConfirmSubscription"]),
    ("sns:ListSubscriptionsByTopic", &["ListSubscriptionsByTopic"]),
    ("sns:GetSubscriptionAttributes", &["GetSubscriptionAttributes"]),
    ("sns:SetSubscriptionAttributes", &["SetSubscriptionAttributes"]),
    ("s3:PutObject", &["PutObject"]),
    ("s3:GetObject", &["GetObject"]),
    ("s3:DeleteObject", &["DeleteObject"]),
    ("s3:ListBucket", &["HeadBucket"]),
    ("s3:CreateBucket", &["CreateBucket"]),
];

/// A fault to inject (see the [module](self) documentation).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fault {
    /// The IAM action whose calls fail, such as `"sqs:SendMessage"` (which covers
    /// `SendMessageBatch` too), or every action of a service (`"sqs:*"`).
    pub action: String,
    /// The AWS error code to answer with, such as `"ThrottlingException"`.
    pub code: String,
    /// The error message (a default one names the fault).
    pub message: Option<String>,
    /// The HTTP status (by default the one AWS answers the code with).
    pub status: Option<u16>,
    /// Only calls to this queue, topic or bucket (by name) fail; calls about a subscription
    /// (`sns:Unsubscribe`, its attributes) are calls to its topic.
    pub resource: Option<String>,
    /// How many calls fail; `None`: every one until the fault is cleared.
    pub times: Option<u32>,
    /// How many matching calls succeed before the first one fails.
    pub after: u32,
}

impl Fault {
    /// A fault that answers every call of `action` with `code`, until it is cleared.
    pub fn new(action: impl Into<String>, code: impl Into<String>) -> Self {
        Self {
            action: action.into(),
            code: code.into(),
            message: None,
            status: None,
            resource: None,
            times: None,
            after: 0,
        }
    }
}

/// What a fault has done so far (see [`MemoryBroker::fault_state`](super::MemoryBroker::fault_state)).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FaultState {
    /// Calls that matched the fault (its action and resource), failed or not.
    pub calls: u32,
    /// Calls the fault failed.
    pub failures: u32,
    /// Whether the fault may still fail calls (not cleared, `times` not used up).
    pub active: bool,
}

#[derive(Debug)]
struct Rule {
    id: u64,
    fault: Fault,
    /// `None` for a whole service (`"sqs:*"`).
    operations: Option<&'static [&'static str]>,
    service: String,
    kind: AwsErrorKind,
    status: u16,
    state: FaultState,
}

/// The faults of a broker, in the order they were added.
#[derive(Debug, Default)]
pub(super) struct Faults {
    inner: Mutex<FaultList>,
}

#[derive(Debug, Default)]
struct FaultList {
    rules: Vec<Rule>,
    /// States of rules that were removed (cleared or used up), by id.
    finished: Vec<(u64, FaultState)>,
    next_id: u64,
    requests: u64,
}

impl Faults {
    /// Adds a fault and returns its id.
    pub(super) fn add(&self, fault: Fault) -> Result<u64> {
        let (service, action) = fault.action.split_once(':').ok_or_else(|| unknown_action(&fault.action))?;
        let operations = if action == "*" {
            if !ACTIONS.iter().any(|(name, _)| name.split_once(':').is_some_and(|(s, _)| s == service)) {
                return Err(unknown_action(&fault.action));
            }
            None
        } else {
            let (_, operations) =
                ACTIONS.iter().find(|(name, _)| *name == fault.action).ok_or_else(|| unknown_action(&fault.action))?;
            Some(*operations)
        };
        let code = fault.code.trim();
        if code.is_empty() || code.chars().any(char::is_whitespace) {
            return Err(Error::validation(format!(
                "a fault needs an AWS error code such as \"ThrottlingException\", not {:?}",
                fault.code
            )));
        }
        if fault.times == Some(0) {
            return Err(Error::validation("a fault's times must be at least 1 (or None: until it is cleared)"));
        }
        if let Some(status) = fault.status
            && !(400..=599).contains(&status)
        {
            return Err(Error::validation(format!(
                "a fault's status must be an HTTP error status (400-599), not {status}"
            )));
        }
        let service = service.to_string();
        // Classified as the AWS adapter classifies what the SDK reports: code, message and status.
        let status = fault.status.unwrap_or_else(|| default_status(&service, code));
        let kind = classify(Some(code), fault.message.as_deref(), Some(status));
        let mut list = self.inner.lock();
        list.next_id += 1;
        let id = list.next_id;
        let state = FaultState { calls: 0, failures: 0, active: true };
        list.rules.push(Rule { id, fault, operations, service, kind, status, state });
        Ok(id)
    }

    /// What the fault `id` has done so far (`None` for an unknown id).
    pub(super) fn state(&self, id: u64) -> Option<FaultState> {
        let list = self.inner.lock();
        list.rules
            .iter()
            .find(|rule| rule.id == id)
            .map(|rule| rule.state)
            .or_else(|| list.finished.iter().find(|(finished, _)| *finished == id).map(|(_, state)| *state))
    }

    /// Clears the fault `id` (nothing if it was cleared or used up already).
    pub(super) fn clear(&self, id: u64) {
        let mut list = self.inner.lock();
        if let Some(index) = list.rules.iter().position(|rule| rule.id == id) {
            let rule = list.rules.remove(index);
            list.finish(rule);
        }
    }

    /// Clears every fault.
    pub(super) fn clear_all(&self) {
        let mut list = self.inner.lock();
        for rule in std::mem::take(&mut list.rules) {
            list.finish(rule);
        }
    }

    /// The error of the first fault that fails this call, if any. Every fault the call matches
    /// counts it (a fault waiting for its `after` calls counts calls that another fault failed).
    pub(super) fn check(&self, service: &'static str, operation: &'static str, resource: Option<&str>) -> Result<()> {
        let mut list = self.inner.lock();
        if list.rules.is_empty() {
            return Ok(());
        }
        let mut failed: Option<usize> = None;
        for (index, rule) in list.rules.iter_mut().enumerate() {
            if rule.service != service
                || rule.operations.is_some_and(|operations| !operations.contains(&operation))
                || rule.fault.resource.as_deref().is_some_and(|wanted| Some(wanted) != resource)
            {
                continue;
            }
            rule.state.calls += 1;
            if failed.is_none() && rule.state.calls > rule.fault.after {
                rule.state.failures += 1;
                failed = Some(index);
            }
        }
        let Some(index) = failed else { return Ok(()) };
        list.requests += 1;
        let request_id = format!("memory-fault-{:08}", list.requests);
        let rule = &list.rules[index];
        let message = rule.fault.message.clone().unwrap_or_else(|| {
            format!("{} (fault injected into the memory broker for {})", rule.fault.code, rule.fault.action)
        });
        let mut error = AwsError::new(service, operation, rule.kind, message).with_code(rule.fault.code.trim());
        error = error.with_status(rule.status);
        error.request_id = Some(request_id);
        if rule.fault.times.is_some_and(|times| rule.state.failures >= times) {
            let rule = list.rules.remove(index);
            list.finish(rule);
        }
        Err(Error::from(error))
    }
}

impl FaultList {
    fn finish(&mut self, mut rule: Rule) {
        rule.state.active = false;
        self.finished.push((rule.id, rule.state));
        // Bounded: a test suite that adds faults all day keeps only the recent ones' states.
        if self.finished.len() > 1024 {
            self.finished.drain(..512);
        }
    }
}

fn unknown_action(action: &str) -> Error {
    let known: Vec<&str> = ACTIONS.iter().map(|(name, _)| *name).collect();
    Error::validation(format!(
        "unknown fault action {action:?}: name an IAM action ({}), or a service's every action (\"sqs:*\", \"sns:*\", \"s3:*\")",
        known.join(", ")
    ))
}

/// The HTTP status AWS answers `code` with: SQS answers most errors with 400 (a missing queue
/// too), S3 throttling with 503, server errors are 5xx, and other codes 400.
fn default_status(service: &str, code: &str) -> u16 {
    let short = code.rsplit('.').next().unwrap_or(code);
    match (classify(Some(code), None, None), short) {
        (_, "SlowDown" | "ServiceUnavailable" | "ServiceUnavailableException") => 503,
        (_, "TooManyRequestsException") => 429,
        (AwsErrorKind::NotFound, _) if service == "sqs" => 400,
        (AwsErrorKind::NotFound, _) => 404,
        (AwsErrorKind::AccessDenied, _) => 403,
        (AwsErrorKind::Transient, _) => 500,
        _ => 400,
    }
}

/// The name of the queue of a queue URL (its last path segment).
pub(super) fn queue_name(queue_url: &str) -> &str {
    queue_url.rsplit('/').next().unwrap_or(queue_url)
}

/// The name of the topic of a subscription ARN (`arn:aws:sns:<region>:<account>:<topic>:<id>`).
pub(super) fn subscription_topic(subscription_arn: &str) -> &str {
    subscription_arn.rsplit(':').nth(1).unwrap_or(subscription_arn)
}

/// The name of the topic of a topic ARN (its last segment).
pub(super) fn topic_name(topic_arn: &str) -> &str {
    topic_arn.rsplit(':').next().unwrap_or(topic_arn)
}
