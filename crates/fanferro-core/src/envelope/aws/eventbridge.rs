//! EventBridge events that a rule sends to an SQS queue or SNS topic.
//!
//! Every EventBridge event, whether an AWS service, a SaaS partner or an application (`PutEvents`)
//! sent it, has the same wrapper:
//!
//! ```json
//! {"version": "0", "id": "...", "detail-type": "ECS Task State Change", "source": "aws.ecs",
//!  "account": "111122223333", "time": "2026-11-01T12:00:00Z", "region": "eu-north-1",
//!  "resources": ["arn:..."], "detail": {...}}
//! ```
//!
//! It is an envelope like a CloudEvent: the payload is the `detail` (a slice of the body, not a
//! copy), the message id the event's `id` (kept when EventBridge delivers it again), its time
//! the event's `time` and its source the event's `source`. `detail-type`, `account`, `region` and
//! `resources` (comma-separated) become headers. The message type is:
//!
//! * `aws.<service>.<event>` for AWS services (`source` `aws.<service>`): the snake-cased
//!   `detail-type` without a leading `aws_` or `<service>_` (`ECS Task State Change` from `aws.ecs`
//!   is `aws.ecs.task_state_change`, `AWS Health Event` from `aws.health` is `aws.health.event`).
//!   SES email events keep the types of SES's notifications (`aws.ses.bounce`, ...), which their
//!   `detail` is.
//! * the `detail-type` as it is for every other source (SaaS partners, applications), which
//!   names the event as its producer does.
//!
//! Publishing wraps payloads in such an event (see [`wrap`]), so that tests can send events as
//! EventBridge delivers them.

use std::borrow::Cow;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use super::{AWS_SES_TYPE_PREFIX, lambda_invocation_type, parse_timestamp, snake_case};
use crate::envelope::share;
use crate::error::{Error, Result};
use crate::types::{HeaderValue, Headers, Payload};

/// The source and `detail-type` of the EventBridge events of AWS services that `fanferro.aws` has
/// classes for, by the message type [`message_type`] gives them: what [`wrap`] builds the event of a
/// payload of that type from.
pub(super) const AWS_EVENTS: &[(&str, &str, &str)] = &[
    ("aws.events.scheduled_event", "aws.events", "Scheduled Event"),
    ("aws.ecs.task_state_change", "aws.ecs", "ECS Task State Change"),
    ("aws.states.step_functions_execution_status_change", "aws.states", "Step Functions Execution Status Change"),
    ("aws.ec2.spot_instance_interruption_warning", "aws.ec2", "EC2 Spot Instance Interruption Warning"),
    ("aws.ec2.instance_rebalance_recommendation", "aws.ec2", "EC2 Instance Rebalance Recommendation"),
    ("aws.ec2.instance_state_change_notification", "aws.ec2", "EC2 Instance State-change Notification"),
    ("aws.autoscaling.ec2_instance_launch_lifecycle_action", "aws.autoscaling", "EC2 Instance-launch Lifecycle Action"),
    (
        "aws.autoscaling.ec2_instance_terminate_lifecycle_action",
        "aws.autoscaling",
        "EC2 Instance-terminate Lifecycle Action",
    ),
    ("aws.health.event", "aws.health", "AWS Health Event"),
    ("aws.health.abuse_event", "aws.health", "AWS Health Abuse Event"),
    ("aws.cloudwatch.alarm_state_change", "aws.cloudwatch", "CloudWatch Alarm State Change"),
    ("aws.cloudwatch.alarm_contributor_state_change", "aws.cloudwatch", "CloudWatch Alarm Contributor State Change"),
    ("aws.lambda.invocation_success", "lambda", "Lambda Function Invocation Result - Success"),
    ("aws.lambda.invocation_failure", "lambda", "Lambda Function Invocation Result - Failure"),
    ("aws.s3.object_created", "aws.s3", "Object Created"),
    ("aws.s3.object_deleted", "aws.s3", "Object Deleted"),
    ("aws.s3.object_restore_initiated", "aws.s3", "Object Restore Initiated"),
    ("aws.s3.object_restore_completed", "aws.s3", "Object Restore Completed"),
    ("aws.s3.object_restore_expired", "aws.s3", "Object Restore Expired"),
    ("aws.s3.object_tags_added", "aws.s3", "Object Tags Added"),
    ("aws.s3.object_tags_deleted", "aws.s3", "Object Tags Deleted"),
    ("aws.s3.object_acl_updated", "aws.s3", "Object ACL Updated"),
    ("aws.s3.object_storage_class_changed", "aws.s3", "Object Storage Class Changed"),
    ("aws.s3.object_access_tier_changed", "aws.s3", "Object Access Tier Changed"),
    ("aws.s3.object_annotation_created", "aws.s3", "Object Annotation Created"),
    ("aws.s3.object_annotation_removed", "aws.s3", "Object Annotation Removed"),
    ("aws.s3.object_retention_updated", "aws.s3", "Object Retention Updated"),
];

/// The source and `detail-type` of the events of an AWS service whose message type is `message_type`.
fn aws_event(message_type: &str) -> Option<(&'static str, &'static str)> {
    AWS_EVENTS.iter().find(|(name, ..)| *name == message_type).map(|(_, source, detail_type)| (*source, *detail_type))
}

/// The wrapper [`wrap`] writes, in the order of EventBridge's fields.
#[derive(Serialize)]
struct OutgoingEvent<'a> {
    version: &'static str,
    id: &'a str,
    #[serde(rename = "detail-type")]
    detail_type: &'a str,
    source: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    account: Option<&'a str>,
    time: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    region: Option<&'a str>,
    resources: Vec<&'a str>,
    detail: &'a RawValue,
}

const JSON_CONTENT_TYPE: &str = "application/json";

/// The wrapper of an EventBridge event (the fields every delivered event has are required).
#[derive(Deserialize)]
struct Event<'a> {
    #[serde(borrow)]
    id: Cow<'a, str>,
    #[serde(rename = "detail-type", borrow)]
    detail_type: Cow<'a, str>,
    #[serde(borrow)]
    source: Cow<'a, str>,
    #[serde(borrow)]
    time: Cow<'a, str>,
    #[serde(borrow)]
    detail: &'a RawValue,
    #[serde(borrow, default)]
    account: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    region: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    resources: Vec<Cow<'a, str>>,
}

/// The `eventType` of SES email events' `detail`.
#[derive(Deserialize)]
struct SesDetail<'a> {
    #[serde(rename = "eventType", borrow, default)]
    event_type: Option<Cow<'a, str>>,
}

/// Lowercase words joined by `_`: `CloudWatch Alarm State Change` -> `cloudwatch_alarm_state_change`.
///
/// Detail types are words separated by spaces (`EC2 Instance State-change Notification`), so words
/// in camel case stay whole; one without spaces (`DeliveryDelay`) is snake-cased by its capitals.
fn words(text: &str) -> String {
    if !text.contains(' ') {
        return snake_case(text);
    }
    let mut result = String::with_capacity(text.len());
    for word in text.split(|c: char| !c.is_ascii_alphanumeric()).filter(|word| !word.is_empty()) {
        if !result.is_empty() {
            result.push('_');
        }
        result.push_str(&word.to_ascii_lowercase());
    }
    result
}

/// The message type of an event of `source` and `detail_type`.
pub fn message_type(source: &str, detail_type: &str, detail: &str) -> String {
    // Lambda's destinations send their records with the source `lambda`.
    if source == "lambda" {
        match detail_type {
            "Lambda Function Invocation Result - Success" => return lambda_invocation_type(true).to_string(),
            "Lambda Function Invocation Result - Failure" => return lambda_invocation_type(false).to_string(),
            _ => {}
        }
    }
    if source == "aws.ses"
        && let Ok(SesDetail { event_type: Some(event_type) }) = serde_json::from_str::<SesDetail<'_>>(detail)
        && !event_type.is_empty()
    {
        return format!("{AWS_SES_TYPE_PREFIX}{}", snake_case(&event_type));
    }
    match source.strip_prefix("aws.") {
        Some(service) if !service.is_empty() && !service.starts_with("partner/") => {
            let snake = words(detail_type);
            let service_prefix = format!("{}_", words(service));
            let event = snake.strip_prefix("aws_").unwrap_or(&snake);
            let event = event.strip_prefix(&service_prefix).filter(|event| !event.is_empty()).unwrap_or(event);
            format!("aws.{service}.{event}")
        }
        _ => detail_type.to_string(),
    }
}

/// The payload of `body` if it is an EventBridge event.
pub(super) fn unwrap(body: &Bytes) -> Option<Payload> {
    let event = serde_json::from_slice::<Event<'_>>(body).ok()?;
    if event.detail_type.is_empty() || event.source.is_empty() {
        return None;
    }
    let mut headers = Headers::new();
    headers.insert("detail-type".into(), HeaderValue::String(event.detail_type.to_string()));
    if let Some(account) = &event.account {
        headers.insert("account".into(), HeaderValue::String(account.to_string()));
    }
    if let Some(region) = &event.region {
        headers.insert("region".into(), HeaderValue::String(region.to_string()));
    }
    if !event.resources.is_empty() {
        headers.insert("resources".into(), HeaderValue::String(event.resources.join(",")));
    }
    Some(Payload {
        data: share(body, event.detail.get()),
        content_type: Some(JSON_CONTENT_TYPE.to_string()),
        message_type: Some(message_type(&event.source, &event.detail_type, event.detail.get())),
        id: Some(event.id.to_string()).filter(|id| !id.is_empty()),
        time: parse_timestamp(&event.time),
        source: Some(event.source.into_owned()),
        subject: None,
        data_schema: None,
        headers,
    })
}

/// The EventBridge event of `payload` (a JSON document, its `detail`), or `None` when it is not one.
///
/// A payload is an event when it has a `detail-type` header (its source is the payload's source,
/// and its `account`, `region` and `resources` headers become the event's, as [`unwrap`] gives
/// them), or when its message type is that of an AWS service's event ([`AWS_EVENTS`]) and
/// `notification()` says that the document is not a notification AWS sends to SNS and SQS
/// directly (Auto Scaling's lifecycle hooks and Lambda's destinations send theirs either way).
/// The event's id is the payload's, its time the payload's or now.
pub(super) fn wrap(payload: &Payload, notification: impl FnOnce() -> bool) -> Result<Option<Bytes>> {
    let header = |name: &str| match payload.headers.get(name) {
        Some(HeaderValue::String(value)) => Some(value.as_str()),
        _ => None,
    };
    let (source, detail_type) = match header("detail-type") {
        Some(detail_type) => {
            let source = payload.source.as_deref().filter(|source| !source.is_empty()).ok_or_else(|| {
                Error::Envelope(
                    "an EventBridge event (a message with a detail-type header) needs a source: set the message's source"
                        .to_string(),
                )
            })?;
            (source, detail_type)
        }
        None => match payload.message_type.as_deref().and_then(aws_event) {
            Some(event) if !notification() => event,
            _ => return Ok(None),
        },
    };
    if detail_type.is_empty() {
        return Err(Error::Envelope("the detail-type header of an EventBridge event must not be empty".to_string()));
    }
    let detail = serde_json::from_slice::<&RawValue>(&payload.data)
        .map_err(|err| Error::Envelope(format!("the detail of an EventBridge event must be JSON: {err}")))?;
    let generated;
    let id = match payload.id.as_deref().filter(|id| !id.is_empty()) {
        Some(id) => id,
        None => {
            generated = uuid::Uuid::new_v4().to_string();
            &generated
        }
    };
    // EventBridge writes whole seconds in UTC: `2026-11-01T12:00:00Z`.
    let time = payload
        .time
        .unwrap_or_else(OffsetDateTime::now_utc)
        .to_offset(time::UtcOffset::UTC)
        .replace_nanosecond(0)
        .unwrap_or_else(|_| OffsetDateTime::now_utc())
        .format(&Rfc3339)
        .map_err(|err| Error::Envelope(format!("the time of an EventBridge event cannot be written: {err}")))?;
    let event = OutgoingEvent {
        version: "0",
        id,
        detail_type,
        source,
        account: header("account"),
        time,
        region: header("region"),
        resources: header("resources")
            .map(|resources| resources.split(',').filter(|arn| !arn.is_empty()).collect())
            .unwrap_or_default(),
        detail,
    };
    serde_json::to_vec(&event)
        .map(|body| Some(Bytes::from(body)))
        .map_err(|err| Error::Envelope(format!("the EventBridge event cannot be written: {err}")))
}
