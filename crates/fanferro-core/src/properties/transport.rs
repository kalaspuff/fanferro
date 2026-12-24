//! The transport layer: what is encoded decodes to what went in, and received bodies, SNS
//! notifications and claim-check pointers of any shape decode without a panic.

use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use proptest::prelude::*;

use super::{any_attribute, any_attributes, any_body, any_json, any_text};
use crate::backend::memory::MemoryBroker;
use crate::error::Error;
use crate::transport::claim_check::{EncryptionSettings, ReferenceMode};
use crate::transport::sns_notification::{self, SnsUnwrap};
use crate::transport::{FetchSettings, OffloadSettings, PayloadPointer, PointerFormat, Transport};
use crate::types::attributes::{MAX_ATTRIBUTES, validate_attributes};
use crate::types::text::{as_sqs_safe_text, is_sqs_safe_char};
use crate::types::{AttributeData, AttributeValue, MessageAttributes, WireMessage};

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
}

fn offload_settings(threshold: usize, format: PointerFormat, reference: ReferenceMode) -> OffloadSettings {
    OffloadSettings {
        bucket: "payloads".into(),
        key_prefix: "p/".into(),
        threshold,
        always: false,
        max_bytes: None,
        reference,
        presign_ttl: 60.0,
        format,
        encryption: EncryptionSettings::BucketDefault,
        storage_class: None,
        bucket_owner: None,
    }
}

/// Offload settings, or none.
fn any_offload() -> impl Strategy<Value = Option<OffloadSettings>> {
    proptest::option::of(
        (
            1usize..96,
            prop_oneof![Just(PointerFormat::Fanferro), Just(PointerFormat::AwsExtended)],
            prop_oneof![Just(ReferenceMode::S3), Just(ReferenceMode::Url), Just(ReferenceMode::Both)],
            proptest::bool::weighted(0.2),
            proptest::option::weighted(0.2, 1u64..300),
        )
            .prop_map(|(threshold, format, reference, always, max_bytes)| {
                // The AWS extended client's pointers name the bucket and key.
                let reference = if format == PointerFormat::AwsExtended { ReferenceMode::S3 } else { reference };
                OffloadSettings { always, max_bytes, ..offload_settings(threshold, format, reference) }
            }),
    )
}

/// An attribute value that SQS accepts.
fn valid_attribute() -> impl Strategy<Value = AttributeValue> {
    let text =
        any::<String>().prop_map(|text| text.chars().filter(|c| is_sqs_safe_char(*c)).take(12).collect::<String>());
    prop_oneof![
        text.prop_filter("non-empty", |text| !text.is_empty()).prop_map(AttributeValue::string),
        "-?[0-9]{1,20}(\\.[0-9]{1,6})?".prop_map(AttributeValue::number),
        proptest::collection::vec(any::<u8>(), 1..8).prop_map(AttributeValue::binary),
        ("(String|Number|Binary)\\.[a-z]{1,5}", "[a-z0-9]{1,6}").prop_map(|(data_type, value)| {
            let data = if data_type.starts_with("Binary") {
                AttributeData::Binary(Bytes::from(value))
            } else {
                AttributeData::Text(if data_type.starts_with("Number") { value.len().to_string() } else { value })
            };
            AttributeValue::with_type(data_type, data).unwrap()
        }),
    ]
}

/// Message attributes that SQS accepts, without the transport's: a few of every kind, or about as
/// many as a message may carry.
fn valid_attributes() -> impl Strategy<Value = MessageAttributes> {
    let few = proptest::collection::btree_map(
        "[a-zA-Z][a-zA-Z0-9_-]{0,8}",
        prop_oneof![9 => valid_attribute(), 1 => any_attribute()],
        0..10,
    );
    let many = (MAX_ATTRIBUTES - 3..=MAX_ATTRIBUTES, valid_attribute())
        .prop_map(|(count, value)| (0..count).map(|index| (format!("a{index}"), value.clone())).collect());
    prop_oneof![4 => few, 1 => many]
        .prop_filter("valid attributes", |attributes: &MessageAttributes| validate_attributes(attributes).is_ok())
}

/// A body that is as long as `len` at least, for offloading.
fn long_body() -> impl Strategy<Value = Bytes> {
    prop_oneof![
        any_body(),
        (any::<u8>(), 0usize..300).prop_map(|(byte, len)| Bytes::from(vec![byte; len])),
        ("[a-z]{0,8}", 0usize..200).prop_map(|(text, times)| Bytes::from(text.repeat(times))),
    ]
}

/// The transport's view of an SNS notification of `message` with `attributes`.
fn notification(message: &str, attributes: &MessageAttributes, kind: &str) -> String {
    let attributes: serde_json::Map<String, serde_json::Value> = attributes
        .iter()
        .map(|(name, value)| {
            let text = match value.data() {
                AttributeData::Text(text) => text.clone(),
                AttributeData::Binary(bytes) => BASE64.encode(bytes),
            };
            (name.clone(), serde_json::json!({"Type": value.data_type(), "Value": text}))
        })
        .collect();
    serde_json::json!({
        "Type": kind,
        "MessageId": "6d6f6a6f-0000-4000-8000-000000000000",
        "TopicArn": "arn:aws:sns:us-east-1:000000000000:orders",
        "Message": message,
        "Timestamp": "2026-12-15T00:00:00.000Z",
        "MessageAttributes": attributes,
    })
    .to_string()
}

proptest! {
    #[test]
    fn encoded_messages_decode_to_themselves(
        body in long_body(),
        attributes in valid_attributes(),
        offload in any_offload(),
        limit in prop_oneof![Just(262_144usize), 64usize..512, 1usize..2048],
    ) {
        runtime().block_on(async {
            let backend = MemoryBroker::new("us-east-1", "000000000000").backend();
            backend.objects.create_bucket("payloads").await.unwrap();
            let offloads = offload.is_some();
            let wire = WireMessage { body, attributes };
            let presigned = offload.as_ref().is_some_and(|settings| settings.reference != ReferenceMode::S3);
            let transport = Transport::new(backend, offload, FetchSettings::default()).unwrap();
            let checked = transport.check(&wire, "message-1", limit);
            let encoded = match transport.encode(wire.clone(), "message-1", limit).await {
                Ok(encoded) => encoded,
                Err(error) => {
                    if let Error::MessageTooLarge { size, limit: reported, offloaded } = error {
                        prop_assert!(offloads || !offloaded);
                        prop_assert_eq!(reported, limit);
                        prop_assert!(size > limit);
                        // It is refused for a size that it has: with more room it is sent, and larger than the limit.
                        if let Ok(wide) = transport.encode(wire.clone(), "message-1", 1 << 20).await {
                            prop_assert!(wide.encoded_len() > limit, "{} fits into {limit}", wide.encoded_len());
                        }
                    }
                    // What cannot be sent is refused by the check too, and for the same reason: but for a
                    // presigned URL that is too long.
                    match checked {
                        Err(checked) => prop_assert_eq!(checked.to_string(), error.to_string()),
                        Ok(()) => {
                            let too_long = matches!(error, Error::MessageTooLarge { offloaded: true, .. });
                            prop_assert!(presigned && too_long, "only the publish refuses it: {error}");
                        }
                    }
                    return Ok(());
                }
            };
            prop_assert!(checked.is_ok(), "{checked:?}");
            prop_assert!(encoded.encoded_len() <= limit, "{} > {limit}", encoded.encoded_len());
            prop_assert!(as_sqs_safe_text(&encoded.body).is_some(), "the body is SQS text");
            prop_assert!(encoded.attributes.len() <= MAX_ATTRIBUTES);
            let decoded = transport.decode(encoded.body, encoded.attributes).await.unwrap();
            prop_assert_eq!(decoded.wire, wire);
            Ok(())
        })?;
    }

    #[test]
    fn received_bodies_decode_without_panicking(body in any_body(), attributes in any_attributes()) {
        runtime().block_on(async {
            let backend = MemoryBroker::new("us-east-1", "000000000000").backend();
            let transport = Transport::new(backend, None, FetchSettings::default()).unwrap();
            let _ = transport.decode(body, attributes).await;
        });
    }

    #[test]
    fn pointers_decode_without_panicking(document in any_json(), size in any_attribute()) {
        runtime().block_on(async {
            let backend = MemoryBroker::new("us-east-1", "000000000000").backend();
            let transport = Transport::new(backend, None, FetchSettings::default()).unwrap();
            let body = Bytes::from(document.to_string());
            for name in ["fanferro.claim-check", "ExtendedPayloadSize", "SQSLargePayloadSize"] {
                let attributes = MessageAttributes::from([(name.to_string(), size.clone())]);
                let _ = transport.decode(body.clone(), attributes).await;
            }
        });
    }

    #[test]
    fn pointers_parse_what_they_write(
        bucket in proptest::option::of(any_text()),
        key in proptest::option::of(any_text()),
        url in proptest::option::of(any_text()),
        size in proptest::option::of(any::<u64>()),
        sha256 in proptest::option::of("[0-9a-f]{64}"),
    ) {
        let pointer = PayloadPointer { bucket, key, url, size, sha256, format: PointerFormat::Fanferro };
        let body = pointer.to_body().unwrap();
        match PayloadPointer::parse_fanferro(&body) {
            Ok(parsed) => prop_assert_eq!(&parsed, &pointer),
            Err(_) => prop_assert!(pointer.url.is_none() && (pointer.bucket.is_none() || pointer.key.is_none())),
        }
        if let (Some(bucket), Some(key)) = (&pointer.bucket, &pointer.key) {
            let aws = PayloadPointer { url: None, sha256: None, format: PointerFormat::AwsExtended, ..pointer.clone() };
            let body = aws.to_body().unwrap();
            let parsed = PayloadPointer::parse_aws(&body, pointer.size).unwrap();
            prop_assert_eq!(parsed.bucket.as_deref(), Some(bucket.as_str()));
            prop_assert_eq!(parsed.key.as_deref(), Some(key.as_str()));
        }
    }

    #[test]
    fn sns_notifications_unwrap_to_what_was_published(
        message in any::<String>(),
        attributes in valid_attributes(),
        kind in proptest::sample::select(&["Notification", "SubscriptionConfirmation", "UnsubscribeConfirmation"][..]),
    ) {
        let body = notification(&message, &attributes, kind);
        let unwrapped = sns_notification::unwrap(&body, SnsUnwrap::Auto).unwrap().unwrap();
        prop_assert_eq!(unwrapped.message, message);
        prop_assert_eq!(unwrapped.attributes, attributes);
        prop_assert!(unwrapped.info.timestamp.is_some());
    }

    #[test]
    fn any_text_unwraps_as_sns_without_panicking(document in any_json(), text in any::<String>()) {
        let _ = sns_notification::unwrap(&document.to_string(), SnsUnwrap::Auto);
        let _ = sns_notification::unwrap(&text, SnsUnwrap::Auto);
        let mut shaped = document;
        if let serde_json::Value::Object(map) = &mut shaped {
            map.insert("Type".into(), "Notification".into());
            map.insert("TopicArn".into(), "arn:aws:sns:us-east-1:1:t".into());
            map.insert("MessageId".into(), "1".into());
        }
        let _ = sns_notification::unwrap(&shaped.to_string(), SnsUnwrap::Auto);
    }
}

#[test]
fn transport_is_shared_across_threads() {
    // The strategies above build a transport per case; this keeps the type Send + Sync.
    fn assert_send_sync<T: Send + Sync>(_: &T) {}
    let backend = MemoryBroker::new("us-east-1", "000000000000").backend();
    assert_send_sync(&Arc::new(Transport::new(backend, None, FetchSettings::default()).unwrap()));
    let _ = AttributeValue::string("x");
}
