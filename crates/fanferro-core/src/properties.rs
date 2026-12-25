//! Property-based tests (proptest) across modules: strategies shared by the submodules.
//!
//! Each property runs `PROPTEST_CASES` cases (256 by default); raise it to search longer, e.g.
//! `PROPTEST_CASES=20000 cargo test -p fanferro-core --lib properties`.

mod envelopes;
mod filter_policy;
mod memory_sqs;
mod transport;
mod types;

use bytes::Bytes;
use proptest::prelude::*;
use time::OffsetDateTime;

use crate::types::{AttributeData, AttributeValue, HeaderValue, Headers, MessageAttributes, Payload, WireMessage};

/// Text of any characters, short.
pub(crate) fn any_text() -> impl Strategy<Value = String> {
    prop_oneof![
        3 => "[a-zA-Z0-9._:/ -]{0,16}",
        1 => any::<String>().prop_map(|text| text.chars().take(16).collect()),
        1 => Just(String::new()),
    ]
}

/// Bytes that are sometimes JSON, sometimes text, sometimes anything.
pub(crate) fn any_body() -> impl Strategy<Value = Bytes> {
    prop_oneof![
        2 => proptest::collection::vec(any::<u8>(), 0..64).prop_map(Bytes::from),
        2 => any_json().prop_map(|value| Bytes::from(value.to_string())),
        1 => any_text().prop_map(Bytes::from),
    ]
}

/// JSON values of a bounded depth.
pub(crate) fn any_json() -> impl Strategy<Value = serde_json::Value> {
    let leaf = prop_oneof![
        Just(serde_json::Value::Null),
        any::<bool>().prop_map(serde_json::Value::Bool),
        any::<i64>().prop_map(serde_json::Value::from),
        any::<f64>().prop_filter("finite", |f| f.is_finite()).prop_map(serde_json::Value::from),
        any_text().prop_map(serde_json::Value::String),
    ];
    leaf.prop_recursive(3, 24, 6, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..6).prop_map(serde_json::Value::Array),
            proptest::collection::btree_map(any_key(), inner, 0..6)
                .prop_map(|map| serde_json::Value::Object(map.into_iter().collect())),
        ]
    })
}

/// Keys that the decoders look for, and others.
fn any_key() -> impl Strategy<Value = String> {
    prop_oneof![
        3 => proptest::sample::select(&[
            "specversion", "id", "source", "type", "datacontenttype", "dataschema", "subject", "time", "data",
            "data_base64", "Type", "MessageId", "TopicArn", "Message", "MessageAttributes", "Timestamp", "Value",
            "Records", "eventSource", "eventTime", "Event", "Service", "notificationType", "eventType", "mail",
            "detail-type", "detail", "account", "region", "resources", "version", "metadata", "protocol_version",
            "message_uuid", "topic", "timestamp", "data_encoding", "service", "name", "uuid", "envelope",
            "fanferro", "bucket", "key", "url", "size", "sha256", "AlarmName", "NewStateValue",
            "requestContext", "responsePayload", "LifecycleTransition",
        ][..]).prop_map(str::to_string),
        1 => "[a-z]{1,6}",
    ]
}

/// Attribute values of every type, valid or not.
pub(crate) fn any_attribute() -> impl Strategy<Value = AttributeValue> {
    prop_oneof![
        any_text().prop_map(AttributeValue::string),
        prop_oneof!["-?[0-9]{1,20}(\\.[0-9]{0,6})?", any_text()].prop_map(AttributeValue::number),
        proptest::collection::vec(any::<u8>(), 0..8).prop_map(AttributeValue::binary),
        ("(String|Number)\\.[a-z]{1,5}", any_text())
            .prop_map(|(data_type, text)| { AttributeValue::with_type(data_type, AttributeData::Text(text)).unwrap() }),
    ]
}

/// Attribute names the decoders read, and others.
fn any_attribute_name() -> impl Strategy<Value = String> {
    prop_oneof![
        2 => proptest::sample::select(&[
            "content-type", "fanferro.type", "fanferro.id", "fanferro.encoding", "fanferro.claim-check",
            "fanferro.attempt", "fanferro.sqs-id", "fanferro.dead-letter", "ExtendedPayloadSize", "SQSLargePayloadSize",
            "traceparent", "RequestID", "ErrorCode", "ErrorMessage", "detail-type",
        ][..]).prop_map(str::to_string),
        1 => "[a-zA-Z][a-zA-Z0-9_.-]{0,8}",
    ]
}

/// Content types the decoders recognise, and others.
pub(crate) fn any_content_type() -> impl Strategy<Value = String> {
    prop_oneof![
        proptest::sample::select(
            &[
                "application/json",
                "application/cloudevents+json",
                "application/cloudevents+protobuf",
                "text/plain",
                "application/x-protobuf",
                "application/octet-stream",
                "Application/JSON; charset=utf-8",
                "application/xml",
            ][..]
        )
        .prop_map(str::to_string),
        any_text(),
    ]
}

/// Attributes, sometimes with a content type the envelopes look at.
pub(crate) fn any_attributes() -> impl Strategy<Value = MessageAttributes> {
    (
        proptest::collection::btree_map(any_attribute_name(), any_attribute(), 0..5),
        proptest::option::of(any_content_type()),
    )
        .prop_map(|(mut attributes, content_type)| {
            if let Some(content_type) = content_type {
                attributes.insert("content-type".into(), AttributeValue::string(content_type));
            }
            attributes
        })
}

/// Wire messages of any body and attributes.
pub(crate) fn any_wire() -> impl Strategy<Value = WireMessage> {
    (any_body(), any_attributes()).prop_map(|(body, attributes)| WireMessage { body, attributes })
}

/// Header names valid as CloudEvents extensions (lowercase letters and digits), not core ones.
pub(crate) fn extension_name() -> impl Strategy<Value = String> {
    "[a-z][a-z0-9]{0,8}".prop_filter("not a CloudEvents core attribute", |name| {
        !["specversion", "id", "source", "type", "datacontenttype", "dataschema", "subject", "time", "data"]
            .contains(&name.as_str())
    })
}

/// Header values of every kind.
pub(crate) fn header_value() -> impl Strategy<Value = HeaderValue> {
    prop_oneof![
        any_text().prop_map(HeaderValue::String),
        any::<i64>().prop_map(HeaderValue::Integer),
        any::<bool>().prop_map(HeaderValue::Boolean),
    ]
}

/// Headers with valid extension names.
pub(crate) fn headers() -> impl Strategy<Value = Headers> {
    proptest::collection::btree_map(extension_name(), header_value(), 0..4)
}

/// A time with whole microseconds within the years 1970-2200.
pub(crate) fn any_time() -> impl Strategy<Value = OffsetDateTime> {
    (0i64..7_258_118_400, 0u32..1_000_000).prop_map(|(seconds, micros)| {
        OffsetDateTime::from_unix_timestamp(seconds).unwrap() + time::Duration::microseconds(i64::from(micros))
    })
}

/// A non-empty single-line identifier.
pub(crate) fn identifier() -> impl Strategy<Value = String> {
    prop_oneof!["[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,20}", any::<String>().prop_filter("non-empty", |s| !s.is_empty())]
}

/// Payloads as codecs produce them: data with a matching content type.
pub(crate) fn any_payload() -> impl Strategy<Value = Payload> {
    let data = prop_oneof![
        any_json().prop_map(|value| (Bytes::from(value.to_string()), Some("application/json".to_string()))),
        any_text().prop_map(|text| (Bytes::from(text), Some("text/plain".to_string()))),
        proptest::collection::vec(any::<u8>(), 0..48)
            .prop_map(|data| (Bytes::from(data), Some("application/x-protobuf".to_string()))),
        proptest::collection::vec(any::<u8>(), 0..48).prop_map(|data| (Bytes::from(data), None)),
        any_json().prop_map(|value| (Bytes::from(value.to_string()), None)),
    ];
    (
        data,
        proptest::option::of(identifier()),
        proptest::option::of(identifier()),
        proptest::option::of(any_time()),
        proptest::option::of(identifier()),
        proptest::option::of(any_text()),
        proptest::option::of(identifier()),
        headers(),
    )
        .prop_map(|((data, content_type), message_type, id, time, source, subject, data_schema, headers)| {
            Payload { data, content_type, message_type, id, time, source, subject, data_schema, headers }
        })
}
