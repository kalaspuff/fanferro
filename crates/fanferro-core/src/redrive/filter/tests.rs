use std::sync::Arc;

use proptest::prelude::*;

use super::*;
use crate::envelope::{CloudEventsJson, CloudEventsProtobuf, Envelope, RawEnvelope};
use crate::properties::{any_attributes, any_payload, any_text};
use crate::types::Payload;

fn message(body: &str, attributes: &[(&str, &str)]) -> ReceivedMessage {
    let attributes = attributes.iter().map(|(name, value)| ((*name).into(), AttributeValue::string(*value))).collect();
    received(body.into(), attributes)
}

fn received(body: String, attributes: MessageAttributes) -> ReceivedMessage {
    ReceivedMessage {
        message_id: "m".into(),
        receipt_handle: "h".into(),
        body,
        md5_of_body: None,
        attributes,
        md5_of_message_attributes: None,
        system: Default::default(),
    }
}

/// The message as the transport sends it (binary bodies in base64).
fn sent(mut wire: WireMessage) -> ReceivedMessage {
    use base64::Engine as _;
    let body = match crate::types::text::as_sqs_safe_text(&wire.body) {
        Some(text) => text.to_owned(),
        None => {
            wire.attributes.insert(reserved::ENCODING.into(), AttributeValue::string("base64"));
            base64::engine::general_purpose::STANDARD.encode(&wire.body)
        }
    };
    received(body, wire.attributes)
}

/// The type the default filter reads (`Some("")`: none).
fn type_of(message: &ReceivedMessage) -> String {
    let every = MessageFilter::default();
    every.matches(message).expect("a filter without conditions takes everything")
}

fn payload() -> Payload {
    Payload {
        data: Bytes::from_static(br#"{"a":1}"#),
        content_type: Some("application/json".into()),
        message_type: Some("orders.created".into()),
        id: Some("1".into()),
        ..Payload::default()
    }
}

#[test]
fn the_type_is_the_one_the_envelope_recorded() {
    let envelopes: [Box<dyn Envelope>; 5] = [
        Box::new(RawEnvelope::default()),
        Box::new(CloudEventsJson::default()),
        Box::new(CloudEventsJson { content_type_attribute: false, type_attribute: None, ..Default::default() }),
        Box::new(CloudEventsProtobuf::default()),
        Box::new(CloudEventsProtobuf { type_attribute: None, ..Default::default() }),
    ];
    for envelope in envelopes {
        assert_eq!(type_of(&sent(envelope.wrap(&payload()).unwrap())), "orders.created", "{envelope:?}");
    }
    let s3 = r#"{"Records":[{"eventSource":"aws:s3","eventName":"ObjectCreated:Put"}]}"#;
    assert_eq!(type_of(&message(s3, &[])), "aws.s3.event");
    // Dead-lettered by fanferro: the attribute it adds does not hide what the body is.
    assert_eq!(type_of(&message(s3, &[(reserved::DEAD_LETTER, r#"{"reason":"boom"}"#)])), "aws.s3.event");
}

#[test]
fn the_type_inside_an_sns_notification_counts() {
    let notification = |kind: &str, attributes: serde_json::Value| {
        serde_json::json!({
            "Type": kind, "MessageId": "1", "TopicArn": "arn:aws:sns:us-east-1:1:t", "Message": "{}",
            "MessageAttributes": attributes,
        })
        .to_string()
    };
    let typed = serde_json::json!({"fanferro.type": {"Type": "String", "Value": "orders.created"}});
    assert_eq!(type_of(&message(&notification("Notification", typed.clone()), &[])), "orders.created");
    // Not a message of the application, and a document SNS cannot have written.
    assert_eq!(type_of(&message(&notification("SubscriptionConfirmation", typed.clone()), &[])), "");
    let broken = serde_json::json!({"b": {"Type": "Binary", "Value": "***"}});
    assert_eq!(type_of(&message(&notification("Notification", broken), &[])), "");
    // Sent with attributes of its own, the document is the message's body.
    assert_eq!(type_of(&message(&notification("Notification", typed), &[("tenant", "acme")])), "");
}

#[test]
fn offloaded_payloads_are_not_fetched() {
    let pointer = r#"{"fanferro":"claim-check/v1","bucket":"b","key":"k"}"#;
    let claim_check = (reserved::CLAIM_CHECK, "v1");
    assert_eq!(type_of(&message(pointer, &[claim_check, (reserved::MESSAGE_TYPE, "big")])), "big");
    let cloudevents = (reserved::CONTENT_TYPE, "application/cloudevents+json");
    assert_eq!(type_of(&message(pointer, &[claim_check, cloudevents, (reserved::MESSAGE_TYPE, "big")])), "big");
    // Its type is in the payload: unknown, unless the consumer that dead-lettered it recorded it.
    assert_eq!(type_of(&message(pointer, &[claim_check, cloudevents])), "");
    let recorded = (reserved::DEAD_LETTER, r#"{"reason":"boom","message_type":"big"}"#);
    assert_eq!(type_of(&message(pointer, &[claim_check, cloudevents, recorded])), "big");
}

#[test]
fn the_type_the_consumer_recorded_comes_first() {
    // An envelope only the application knows: its consumer read the type, the core cannot.
    let recorded = (reserved::DEAD_LETTER, r#"{"reason":"boom","message_type":"legacy.order"}"#);
    assert_eq!(type_of(&message(r#"{"kind":"order"}"#, &[recorded])), "legacy.order");
    let filter = MessageFilter { envelopes: EnvelopeSet::new(vec![]), ..MessageFilter::of_types(["x"]) };
    assert_eq!(filter.matches(&message("{}", &[(reserved::MESSAGE_TYPE, "x")])).as_deref(), Some("x"));
}

#[test]
fn a_message_a_custom_envelope_may_claim_has_no_type_but_the_recorded_one() {
    let cloudevents = || EnvelopeSet::new(vec![Arc::new(CloudEventsJson::default())]);
    let before_raw = MessageFilter {
        envelopes: cloudevents(),
        custom_envelopes: true,
        ..MessageFilter::of_types(["orders.created"])
    };
    // Claimed before the custom envelope is asked.
    let sent_as_cloudevent = sent(CloudEventsJson::default().wrap(&payload()).unwrap());
    assert_eq!(before_raw.matches(&sent_as_cloudevent).as_deref(), Some("orders.created"));
    // The custom one may read another type than the attribute says.
    let raw = (reserved::MESSAGE_TYPE, "orders.created");
    assert_eq!(before_raw.matches(&message("{}", &[raw])), None);
    let recorded = (reserved::DEAD_LETTER, r#"{"reason":"boom","message_type":"orders.created"}"#);
    assert_eq!(before_raw.matches(&message("{}", &[recorded])).as_deref(), Some("orders.created"));
    let other = (reserved::DEAD_LETTER, r#"{"reason":"boom","message_type":"orders.created.v2"}"#);
    assert_eq!(before_raw.matches(&message("{}", &[raw, other])), None);
}

#[test]
fn messages_without_a_readable_type_match_no_type() {
    let any = MessageFilter::of_types(["message", "orders.created"]);
    let damaged = [
        message("hello", &[]),
        message("{}", &[(reserved::DEAD_LETTER, "not json")]),
        message("{}", &[(reserved::DEAD_LETTER, r#"["orders.created"]"#)]),
        message("***", &[(reserved::ENCODING, "base64")]),
        message("{}", &[(reserved::ENCODING, "rot13")]),
        message("{}", &[(reserved::CONTENT_TYPE, "application/cloudevents+json")]),
        message("{}", &[(reserved::MESSAGE_TYPE, "")]),
    ];
    for message in damaged {
        assert_eq!(any.matches(&message), None, "{message:?}");
        assert_eq!(type_of(&message), "", "{message:?}");
    }
    // The attribute names the type of a message whose body is damaged.
    let attributes = [(reserved::CONTENT_TYPE, "application/cloudevents+json"), (reserved::MESSAGE_TYPE, "message")];
    assert_eq!(any.matches(&message("{}", &attributes)).as_deref(), Some("message"));
}

#[test]
fn types_match_exactly_and_with_the_reason() {
    let typed = |name: &str, reason: &str| {
        let info = serde_json::json!({"reason": reason}).to_string();
        message("{}", &[(reserved::MESSAGE_TYPE, name), (reserved::DEAD_LETTER, &info)])
    };
    let filter = MessageFilter::of_types(["a", "b"]);
    assert!(filter.matches(&typed("a", "x")).is_some() && filter.matches(&typed("b", "x")).is_some());
    for other in ["A", "ab", "a.v1", " a"] {
        assert!(filter.matches(&typed(other, "x")).is_none(), "{other}");
    }
    let both = MessageFilter { reason: Some("decode failed".into()), ..filter };
    assert!(both.matches(&typed("a", "decode failed")).is_some());
    assert!(both.matches(&typed("a", "retries exhausted")).is_none());
    assert!(both.matches(&typed("c", "decode failed")).is_none());
    let reason = MessageFilter { types: None, ..both };
    assert_eq!(reason.matches(&typed("c", "decode failed")).as_deref(), Some("c"));
    // SQS's redrive policy moved it: there is no reason.
    assert!(reason.matches(&message("{}", &[])).is_none());
}

#[test]
fn filters_without_a_condition_are_refused() {
    assert!(MessageFilter::default().validate().is_err());
    assert!(MessageFilter::of_types(Vec::<String>::new()).validate().is_err());
    assert!(MessageFilter::of_types(["a", ""]).validate().is_err());
    assert!(MessageFilter { reason: Some(String::new()), ..MessageFilter::of_types(["a"]) }.validate().is_err());
    assert!(MessageFilter { reason: Some("x".into()), ..MessageFilter::default() }.validate().is_ok());
    assert!(MessageFilter::of_types(["a"]).validate().is_ok());
}

proptest! {
    /// Whatever is in the queue, a filter looks at it without a panic.
    #[test]
    fn any_message_is_matched_without_panicking(body in any_text(), attributes in any_attributes()) {
        let _ = MessageFilter::of_types(["a"]).matches(&received(body, attributes));
    }

    #[test]
    fn a_type_that_was_sent_is_matched(payload in any_payload()) {
        for envelope in [&CloudEventsJson::default() as &dyn Envelope, &CloudEventsProtobuf::default()] {
            let Ok(wire) = envelope.wrap(&payload) else { continue };
            let expected = payload.message_type.clone().filter(|t| !t.is_empty()).unwrap_or("message".into());
            prop_assert_eq!(type_of(&sent(wire)), expected);
        }
    }
}
