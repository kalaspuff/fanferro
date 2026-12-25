//! Unwrapping SNS notifications delivered to SQS without raw message delivery.
//!
//! When an SQS queue subscribes to a topic with `RawMessageDelivery=false` (the SNS
//! default), each SQS message body is a JSON document:
//!
//! ```json
//! {"Type":"Notification","MessageId":"...","TopicArn":"...","Message":"<original body>",
//!  "MessageAttributes":{"name":{"Type":"String","Value":"..."}}, ...}
//! ```
//!
//! fanferro unwraps it so handlers see the original body and attributes either way.
//! Subscription confirmation messages (cross-account subscriptions) are recognised as
//! control messages and never reach handlers.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use serde::Deserialize;
use time::OffsetDateTime;

use super::sns_signature::SignedDocument;
use crate::error::{Error, Result};
use crate::types::{AttributeData, AttributeValue, MessageAttributes, reserved};
use crate::util::received_time;

/// Whether to unwrap SNS notification bodies.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnsUnwrap {
    /// Detect SNS notifications and unwrap them (default).
    #[default]
    Auto,
    /// Never unwrap (bodies are passed through as-is).
    Never,
}

/// The kind of SNS message found in the body.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnsMessageKind {
    /// A regular notification.
    Notification,
    /// A subscription confirmation request (cross-account subscriptions).
    SubscriptionConfirmation,
    /// An unsubscribe confirmation.
    UnsubscribeConfirmation,
}

/// Metadata of an unwrapped SNS message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnsInfo {
    /// Kind of SNS message.
    pub kind: SnsMessageKind,
    /// SNS message id.
    pub message_id: String,
    /// Topic the message was published to, as the document says.
    pub topic_arn: String,
    /// Whether a signature of SNS proves that (`false` until it was checked; SNS signs no
    /// notification of a FIFO topic).
    pub verified: bool,
    /// Subject, when published with one.
    pub subject: Option<String>,
    /// Publish timestamp.
    pub timestamp: Option<OffsetDateTime>,
    /// FIFO sequence number.
    pub sequence_number: Option<String>,
    /// Confirmation token (confirmation messages only).
    pub token: Option<String>,
}

/// The result of unwrapping.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unwrapped {
    /// The original message body.
    pub message: String,
    /// The original message attributes.
    pub attributes: MessageAttributes,
    /// SNS metadata.
    pub info: SnsInfo,
    /// The signed fields, to verify the signature with
    /// [`sns_signature::verify`](super::sns_signature::verify).
    pub signed: SignedDocument,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct RawNotification {
    #[serde(rename = "Type")]
    kind: String,
    message_id: String,
    topic_arn: String,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    subject: Option<String>,
    #[serde(default)]
    timestamp: Option<String>,
    #[serde(default)]
    sequence_number: Option<String>,
    #[serde(default)]
    token: Option<String>,
    #[serde(default, rename = "SubscribeURL")]
    subscribe_url: Option<String>,
    #[serde(default)]
    signature_version: Option<String>,
    #[serde(default)]
    signature: Option<String>,
    #[serde(default, rename = "SigningCertURL")]
    signing_cert_url: Option<String>,
    #[serde(default)]
    message_attributes: Option<std::collections::BTreeMap<String, RawAttribute>>,
}

#[derive(Deserialize)]
struct RawAttribute {
    #[serde(rename = "Type")]
    data_type: String,
    #[serde(rename = "Value")]
    value: serde_json::Value,
}

/// Whether a received message with these SQS message attributes may be an SNS notification.
///
/// SNS sets no message attributes when it wraps a message (they are in the document), and fanferro
/// adds only `fanferro.attempt`, `fanferro.sqs-id` and `fanferro.dead-letter` when it sends such a message on
/// (requeues, dead-letter forwards). A body shaped like a notification that arrives with others was
/// sent as it is (to the queue, or through a subscription with raw delivery): unwrapping it would
/// replace the attributes SNS filter policies matched with the ones it holds, and set the topic
/// and type its sender chose.
pub fn may_be_wrapped(attributes: &MessageAttributes) -> bool {
    attributes.keys().all(|name| [reserved::ATTEMPT, reserved::SQS_ID, reserved::DEAD_LETTER].contains(&name.as_str()))
}

/// Whether a consumer that unwraps notifications takes this received message for one, signed by SNS or not.
///
/// Up to and including 0.14 consumers know only `fanferro.attempt` and `fanferro.dead-letter` beside a notification and hand the whole
/// document to a handler if there is another attribute, so copies of such a message get no `fanferro.sqs-id` (ADR 0028).
pub fn is_wrapped(body: &str, attributes: &MessageAttributes) -> bool {
    may_be_wrapped(attributes) && !matches!(unwrap(body, SnsUnwrap::Auto), Ok(None))
}

/// Unwraps `body` if it is an SNS notification (or confirmation) document.
///
/// Check [`may_be_wrapped`] first: whoever can send to the queue can send such a document.
///
/// Returns `Ok(None)` for anything else. SQS message attributes are ignored because SNS
/// does not set any when it wraps messages.
pub fn unwrap(body: &str, mode: SnsUnwrap) -> Result<Option<Unwrapped>> {
    if mode == SnsUnwrap::Never {
        return Ok(None);
    }
    let trimmed = body.trim_start();
    if !trimmed.starts_with('{') || !body.contains("\"TopicArn\"") || !body.contains("\"Type\"") {
        return Ok(None);
    }
    let Ok(raw) = serde_json::from_str::<RawNotification>(body) else {
        return Ok(None);
    };
    let kind = match raw.kind.as_str() {
        "Notification" => SnsMessageKind::Notification,
        "SubscriptionConfirmation" => SnsMessageKind::SubscriptionConfirmation,
        "UnsubscribeConfirmation" => SnsMessageKind::UnsubscribeConfirmation,
        _ => return Ok(None),
    };
    if !raw.topic_arn.starts_with("arn:") {
        return Ok(None);
    }
    let mut attributes = MessageAttributes::new();
    for (name, attribute) in raw.message_attributes.unwrap_or_default() {
        let text = match attribute.value {
            serde_json::Value::String(text) => text,
            other => other.to_string(),
        };
        let data = if attribute.data_type.starts_with("Binary") {
            AttributeData::Binary(Bytes::from(BASE64.decode(text.trim()).map_err(|err| {
                Error::Envelope(format!("invalid binary attribute {name:?} in SNS notification: {err}"))
            })?))
        } else {
            AttributeData::Text(text)
        };
        let value = AttributeValue::with_type(attribute.data_type, data)?;
        attributes.insert(name, value);
    }
    let signed = SignedDocument {
        kind: raw.kind,
        message: raw.message.clone(),
        message_id: raw.message_id.clone(),
        subject: raw.subject.clone(),
        sequence_number: raw.sequence_number.clone(),
        subscribe_url: raw.subscribe_url,
        timestamp: raw.timestamp.clone(),
        token: raw.token.clone(),
        topic_arn: raw.topic_arn.clone(),
        signature_version: raw.signature_version,
        signature: raw.signature,
        signing_cert_url: raw.signing_cert_url,
    };
    Ok(Some(Unwrapped {
        message: raw.message.unwrap_or_default(),
        attributes,
        info: SnsInfo {
            kind,
            message_id: raw.message_id,
            topic_arn: raw.topic_arn,
            verified: false,
            subject: raw.subject,
            timestamp: raw.timestamp.and_then(|t| received_time(&t)),
            sequence_number: raw.sequence_number,
            token: raw.token,
        },
        signed,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_messages_without_attributes_of_their_own_may_be_wrapped() {
        let mut attributes = MessageAttributes::new();
        assert!(may_be_wrapped(&attributes));
        attributes.insert(reserved::ATTEMPT.into(), AttributeValue::number("2"));
        attributes.insert(reserved::SQS_ID.into(), AttributeValue::string("22b80b92"));
        attributes.insert(reserved::DEAD_LETTER.into(), AttributeValue::string("{}"));
        assert!(may_be_wrapped(&attributes), "fanferro's own, on requeued and dead-lettered copies");
        attributes.insert("kind".into(), AttributeValue::string("public.event"));
        assert!(!may_be_wrapped(&attributes));
    }

    const NOTIFICATION: &str = r#"{
      "Type" : "Notification",
      "MessageId" : "22b80b92-fdea-4c2c-8f9d-bdfb0c7bf324",
      "TopicArn" : "arn:aws:sns:us-west-2:123456789012:MyTopic",
      "Subject" : "My First Message",
      "Message" : "{\"specversion\":\"1.0\"}",
      "Timestamp" : "2012-05-02T00:54:06.655Z",
      "SignatureVersion" : "1",
      "Signature" : "EXAMPLEw6JRN",
      "SigningCertURL" : "https://sns.us-west-2.amazonaws.com/SimpleNotificationService-f3ecfb7224c7233fe7bb5f59f96de52f.pem",
      "UnsubscribeURL" : "https://sns.us-west-2.amazonaws.com/?Action=Unsubscribe",
      "MessageAttributes" : {
        "content-type" : {"Type":"String","Value":"application/cloudevents+json"},
        "count" : {"Type":"Number","Value":"5"},
        "blob" : {"Type":"Binary","Value":"AQID"}
      }
    }"#;

    #[test]
    fn unwraps_notifications() {
        let unwrapped = unwrap(NOTIFICATION, SnsUnwrap::Auto).unwrap().unwrap();
        assert_eq!(unwrapped.message, r#"{"specversion":"1.0"}"#);
        assert_eq!(unwrapped.info.kind, SnsMessageKind::Notification);
        assert_eq!(unwrapped.info.subject.as_deref(), Some("My First Message"));
        assert_eq!(unwrapped.info.topic_arn, "arn:aws:sns:us-west-2:123456789012:MyTopic");
        assert!(unwrapped.info.timestamp.is_some());
        assert_eq!(unwrapped.attributes.get("count"), Some(&AttributeValue::number("5")));
        assert_eq!(unwrapped.attributes.get("blob"), Some(&AttributeValue::binary(vec![1u8, 2, 3])));
    }

    #[test]
    fn ignores_other_bodies() {
        assert!(unwrap("hello", SnsUnwrap::Auto).unwrap().is_none());
        assert!(unwrap(r#"{"Type":"Notification"}"#, SnsUnwrap::Auto).unwrap().is_none());
        assert!(unwrap(r#"{"Type":"Other","TopicArn":"arn:x","MessageId":"1"}"#, SnsUnwrap::Auto).unwrap().is_none());
        assert!(unwrap(NOTIFICATION, SnsUnwrap::Never).unwrap().is_none());
    }

    #[test]
    fn recognises_confirmations() {
        let body = r#"{"Type":"SubscriptionConfirmation","MessageId":"1","Token":"tok","TopicArn":"arn:aws:sns:us-east-1:1:t","Message":"confirm","SubscribeURL":"https://x"}"#;
        let unwrapped = unwrap(body, SnsUnwrap::Auto).unwrap().unwrap();
        assert_eq!(unwrapped.info.kind, SnsMessageKind::SubscriptionConfirmation);
        assert_eq!(unwrapped.info.token.as_deref(), Some("tok"));
    }

    #[test]
    fn invalid_binary_attribute_errors() {
        let body = r#"{"Type":"Notification","MessageId":"1","TopicArn":"arn:aws:sns:us-east-1:1:t","Message":"m","MessageAttributes":{"b":{"Type":"Binary","Value":"***"}}}"#;
        assert!(unwrap(body, SnsUnwrap::Auto).is_err());
    }
}
