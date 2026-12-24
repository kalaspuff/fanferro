//! Envelopes: any wire message unwraps without a panic, and wrapped payloads unwrap to themselves.

use std::sync::Arc;

use bytes::Bytes;
use proptest::prelude::*;

use super::{any_body, any_json, any_payload, any_wire};
use crate::envelope::{
    AwsNotifications, CloudEventsJson, CloudEventsProtobuf, DEFAULT_MESSAGE_TYPE, DEFAULT_SOURCE, Envelope,
    EnvelopeSet, MetadataProtobuf, RawEnvelope, TomodachiDestination, TomodachiJson, TomodachiProtobuf,
    is_json_content_type,
};
use crate::types::{HeaderValue, Payload, WireMessage};

/// Every built-in envelope, with its default settings.
fn every_envelope() -> Vec<Arc<dyn Envelope>> {
    vec![
        Arc::new(CloudEventsJson::default()),
        Arc::new(CloudEventsProtobuf::default()),
        Arc::new(AwsNotifications),
        Arc::new(TomodachiJson::default()),
        Arc::new(TomodachiProtobuf::default()),
        Arc::new(MetadataProtobuf::new("envelope")),
        Arc::new(RawEnvelope::default()),
    ]
}

/// A wire message of a built-in format, from any payload.
fn wrapped() -> impl Strategy<Value = WireMessage> {
    (any_payload(), 0..9usize).prop_filter_map("the payload has a valid wire format", |(payload, which)| {
        let topic = TomodachiDestination::Topic("orders");
        match which {
            0 => CloudEventsJson::default().wrap(&payload),
            1 => CloudEventsProtobuf::default().wrap(&payload),
            2 => RawEnvelope::default().wrap(&payload),
            3 => TomodachiJson::default().wrap_for(&payload, topic),
            4 => TomodachiJson::default().wrap_for(&payload, TomodachiDestination::Queue),
            5 => TomodachiProtobuf::default().wrap_for(&payload, topic),
            6 => TomodachiProtobuf::default().wrap_for(&payload, TomodachiDestination::Queue),
            7 => MetadataProtobuf::new("envelope").wrap_for(&payload, topic),
            _ => MetadataProtobuf::new("envelope").wrap_for(&payload, TomodachiDestination::Queue),
        }
        .ok()
    })
}

/// Replaces the JSON value at a path of `value` chosen by `choices`.
fn replace_somewhere(value: &mut serde_json::Value, choices: &[usize], replacement: serde_json::Value) {
    let Some((&choice, rest)) = choices.split_first() else {
        *value = replacement;
        return;
    };
    match value {
        serde_json::Value::Object(map) if !map.is_empty() => {
            let key = map.keys().nth(choice % map.len()).cloned().unwrap();
            if rest.is_empty() && choice % 3 == 0 {
                map.remove(&key);
            } else {
                replace_somewhere(map.get_mut(&key).unwrap(), rest, replacement);
            }
        }
        serde_json::Value::Array(items) if !items.is_empty() => {
            let len = items.len();
            replace_somewhere(&mut items[choice % len], rest, replacement);
        }
        _ => *value = replacement,
    }
}

/// Wire messages of a built-in format with one part changed: a JSON value replaced (in the body or
/// in a JSON document in one of its strings), bytes flipped, or an attribute dropped.
fn mutated() -> impl Strategy<Value = WireMessage> {
    (wrapped(), proptest::collection::vec(any::<usize>(), 1..5), any_json(), any::<u8>(), 0..4usize).prop_map(
        |(mut wire, choices, replacement, byte, how)| {
            match how {
                0 => {
                    if let Ok(mut document) = serde_json::from_slice::<serde_json::Value>(&wire.body) {
                        replace_somewhere(&mut document, &choices, replacement);
                        wire.body = Bytes::from(document.to_string());
                    }
                }
                1 if !wire.body.is_empty() => {
                    let mut body = wire.body.to_vec();
                    let at = choices[0] % body.len();
                    body[at] ^= byte | 1;
                    wire.body = Bytes::from(body);
                }
                2 if !wire.body.is_empty() => {
                    let at = choices[0] % wire.body.len();
                    wire.body = wire.body.slice(..at);
                }
                _ => {
                    if !wire.attributes.is_empty() {
                        let key = wire.attributes.keys().nth(choices[0] % wire.attributes.len()).cloned().unwrap();
                        wire.attributes.remove(&key);
                    }
                }
            }
            wire
        },
    )
}

proptest! {
    #[test]
    fn any_wire_message_unwraps_without_panicking(wire in any_wire()) {
        for envelope in every_envelope() {
            let _ = envelope.unwrap(&wire);
        }
        let _ = EnvelopeSet::default_set().unwrap(&wire);
    }

    #[test]
    fn mutated_messages_unwrap_without_panicking(wire in mutated()) {
        for envelope in every_envelope() {
            let _ = envelope.unwrap(&wire);
        }
    }

    #[test]
    fn json_documents_unwrap_without_panicking(document in any_json(), body in any_body()) {
        let wire = WireMessage { body: Bytes::from(document.to_string()), attributes: Default::default() };
        for envelope in every_envelope() {
            let _ = envelope.unwrap(&wire);
        }
        let _ = EnvelopeSet::default_set().unwrap(&WireMessage { body, attributes: Default::default() });
    }

    #[test]
    fn payloads_of_any_time_wrap_again_without_panicking(
        year in prop_oneof![Just("0000"), Just("0001"), Just("9999"), Just("2026")],
        day in prop_oneof![Just("01-01"), Just("12-31")],
        time in prop_oneof![Just("00:00:00"), Just("23:59:59.999999999"), Just("23:59:60")],
        offset in "Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9]",
    ) {
        let time = format!("{year}-{day}T{time}{offset}");
        for document in [
            serde_json::json!({"specversion": "1.0", "id": "1", "source": "s", "type": "t", "time": time, "data": 1}),
            serde_json::json!({"id": "1", "detail-type": "t", "source": "s", "time": time, "detail": {}}),
        ] {
            let wire = WireMessage { body: Bytes::from(document.to_string()), attributes: Default::default() };
            let payload = EnvelopeSet::default_set().unwrap(&wire).unwrap().0;
            for envelope in every_envelope() {
                let _ = envelope.wrap(&payload);
            }
        }
    }

    #[test]
    fn cloudevents_json_round_trip(payload in any_payload()) {
        let envelope = CloudEventsJson::default();
        let wire = envelope.wrap(&payload).unwrap();
        let unwrapped = envelope.unwrap(&wire).unwrap().unwrap();
        let expected = expected_cloudevent(&payload, &unwrapped, true);
        prop_assert_eq!(&unwrapped, &expected);
        // Consumers that find no content-type attribute recognise the event by its body.
        let bare = WireMessage { body: wire.body.clone(), attributes: Default::default() };
        let sniffed = envelope.unwrap(&bare).unwrap().unwrap();
        prop_assert_eq!(sniffed, expected);
    }

    #[test]
    fn cloudevents_protobuf_round_trip(payload in any_payload()) {
        let envelope = CloudEventsProtobuf::default();
        let wire = envelope.wrap(&payload).unwrap();
        let unwrapped = envelope.unwrap(&wire).unwrap().unwrap();
        let expected = expected_cloudevent(&payload, &unwrapped, false);
        prop_assert_eq!(unwrapped, expected);
    }

    #[test]
    fn default_set_picks_the_envelope_that_wrapped(payload in any_payload()) {
        let set = EnvelopeSet::default_set();
        let wire = CloudEventsJson::default().wrap(&payload).unwrap();
        prop_assert_eq!(set.unwrap(&wire).unwrap().1, "cloudevents");
        let wire = CloudEventsProtobuf::default().wrap(&payload).unwrap();
        prop_assert_eq!(set.unwrap(&wire).unwrap().1, "cloudevents-protobuf");
    }

    #[test]
    fn raw_round_trip(mut payload in any_payload(), id in super::identifier()) {
        // Published messages always have an id.
        payload.id.get_or_insert(id);
        let envelope = RawEnvelope::default();
        let wire = envelope.wrap(&payload).unwrap();
        let unwrapped = envelope.unwrap(&wire).unwrap().unwrap();
        prop_assert_eq!(&unwrapped.data, &payload.data);
        prop_assert_eq!(&unwrapped.id, &payload.id);
        prop_assert_eq!(&unwrapped.message_type, &payload.message_type.clone().filter(|t| !t.is_empty()));
        // Without a content-type attribute a message from a fanferro producer has the implicit one
        // (Python codecs always give one).
        let content_type = if payload.content_type.is_none() { Some("application/json".to_string()) } else { payload.content_type.clone() };
        prop_assert_eq!(&unwrapped.content_type, &content_type);
        for (name, value) in &payload.headers {
            let text = value.to_text();
            prop_assert_eq!(wire.attributes.get(name).and_then(|a| a.as_text()), Some(text.as_str()));
        }
    }
}

/// What a CloudEvents envelope gives back for `payload` (`json`: the JSON event format).
fn expected_cloudevent(payload: &Payload, unwrapped: &Payload, json: bool) -> Payload {
    let mut expected = payload.clone();
    // Generated when missing.
    if payload.id.as_deref().is_none_or(str::is_empty) {
        expected.id = unwrapped.id.clone();
    }
    if payload.time.is_none() {
        expected.time = unwrapped.time;
    }
    expected.message_type =
        Some(payload.message_type.clone().filter(|t| !t.is_empty()).unwrap_or_else(|| DEFAULT_MESSAGE_TYPE.into()));
    expected.source = Some(payload.source.clone().filter(|s| !s.is_empty()).unwrap_or_else(|| DEFAULT_SOURCE.into()));
    if json {
        // JSON data is embedded as it is, without the whitespace around it.
        if payload.content_type.as_deref().is_none_or(is_json_content_type)
            && serde_json::from_slice::<serde_json::Value>(&payload.data).is_ok()
        {
            expected.data = payload.data.slice_ref(payload.data.trim_ascii());
        }
        // JSON data without a content type is JSON.
        if payload.content_type.is_none()
            && !payload.data.is_empty()
            && serde_json::from_slice::<serde_json::Value>(&payload.data).is_ok_and(|value| !value.is_null())
        {
            expected.content_type = Some("application/json".into());
        }
    } else {
        // The protobuf format carries 32-bit integers: larger ones travel as text.
        for value in expected.headers.values_mut() {
            if let HeaderValue::Integer(number) = value
                && i32::try_from(*number).is_err()
            {
                *value = HeaderValue::String(number.to_string());
            }
        }
    }
    expected
}

/// Topics a tomodachi envelope writes, as a destination and the type consumers read from them.
fn tomodachi_destination() -> impl Strategy<Value = (Option<&'static str>, Option<usize>)> {
    (
        proptest::sample::select(&[Some("orders"), Some("orders___2e_created"), None][..]),
        proptest::option::of(0usize..64),
    )
}

/// The message type consumers read from a tomodachi message: the promoted attribute, else the topic.
fn tomodachi_type(payload: &Payload, topic: Option<&str>) -> Option<String> {
    payload
        .message_type
        .clone()
        .filter(|t| !t.is_empty())
        .or_else(|| topic.map(|topic| crate::envelope::decode_tomodachi_topic(topic).into_owned()))
}

/// tomodachi writes times as float seconds: they come back within the precision of an `f64` (about
/// a microsecond until the year 2200).
fn close_in_time(left: Option<time::OffsetDateTime>, right: Option<time::OffsetDateTime>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => (left - right).abs() <= time::Duration::microseconds(2),
        (left, right) => left == right,
    }
}

fn destination(topic: Option<&str>) -> TomodachiDestination<'_> {
    topic.map_or(TomodachiDestination::Queue, TomodachiDestination::Topic)
}

proptest! {
    #[test]
    fn tomodachi_json_round_trip(
        mut payload in any_payload(),
        id in super::identifier(),
        (topic, compress_threshold) in tomodachi_destination(),
    ) {
        payload.id.get_or_insert(id);
        let envelope = TomodachiJson { compress_threshold, ..TomodachiJson::default() };
        let Ok(wire) = envelope.wrap_for(&payload, destination(topic)) else {
            // It carries JSON and text only.
            let text = std::str::from_utf8(&payload.data).is_ok();
            let binary = payload.content_type.as_deref().is_some_and(|ct| !crate::envelope::is_text_content_type(ct));
            prop_assert!(!text || binary);
            return Ok(());
        };
        let unwrapped = envelope.unwrap(&wire).unwrap().unwrap();
        let json = serde_json::from_slice::<serde_json::Value>(&payload.data).ok().filter(|_| {
            payload.content_type.as_deref().is_none_or(is_json_content_type)
        });
        let expected_data = match json {
            Some(value) => value,
            // Text travels as a JSON string.
            None => serde_json::Value::String(String::from_utf8(payload.data.to_vec()).unwrap()),
        };
        prop_assert_eq!(serde_json::from_slice::<serde_json::Value>(&unwrapped.data).unwrap(), expected_data);
        prop_assert_eq!(unwrapped.content_type.as_deref(), Some("application/json"));
        prop_assert_eq!(&unwrapped.id, &payload.id.clone().filter(|id| !id.is_empty()));
        prop_assert_eq!(unwrapped.message_type, tomodachi_type(&payload, topic).filter(|t| !t.is_empty()));
        prop_assert_eq!(unwrapped.source, payload.source.clone().filter(|s| !s.is_empty()));
        if payload.time.is_some() {
            prop_assert!(close_in_time(unwrapped.time, payload.time), "times differ: {:?} and {:?}", unwrapped.time, payload.time);
        }
    }

    #[test]
    fn tomodachi_protobuf_round_trip(
        mut payload in any_payload(),
        id in super::identifier(),
        (topic, compress_threshold) in tomodachi_destination(),
    ) {
        payload.id.get_or_insert(id);
        let envelope = TomodachiProtobuf { compress_threshold, ..TomodachiProtobuf::default() };
        let Ok(wire) = envelope.wrap_for(&payload, destination(topic)) else {
            prop_assert!(payload.content_type.as_deref().is_some_and(crate::envelope::is_text_content_type));
            return Ok(());
        };
        let unwrapped = envelope.unwrap(&wire).unwrap().unwrap();
        prop_assert_eq!(&unwrapped.data, &payload.data);
        prop_assert_eq!(unwrapped.content_type.as_deref(), Some("application/x-protobuf"));
        prop_assert_eq!(&unwrapped.id, &payload.id.clone().filter(|id| !id.is_empty()));
        prop_assert_eq!(unwrapped.message_type, tomodachi_type(&payload, topic).filter(|t| !t.is_empty()));
        prop_assert_eq!(unwrapped.source, payload.source.clone().filter(|s| !s.is_empty()));
        if payload.time.is_some() {
            prop_assert!(close_in_time(unwrapped.time, payload.time), "times differ: {:?} and {:?}", unwrapped.time, payload.time);
        }
    }

    #[test]
    fn metadata_protobuf_round_trip(
        mut payload in any_payload(),
        id in super::identifier(),
        (topic, compress_threshold) in tomodachi_destination(),
    ) {
        payload.id.get_or_insert(id);
        let envelope = MetadataProtobuf { compress_threshold, ..MetadataProtobuf::new("envelope") };
        let Ok(wire) = envelope.wrap_for(&payload, destination(topic)) else {
            return Ok(());
        };
        let unwrapped = envelope.unwrap(&wire).unwrap().unwrap();
        prop_assert_eq!(&unwrapped.data, &payload.data);
        prop_assert_eq!(&unwrapped.id, &payload.id.clone().filter(|id| !id.is_empty()));
        prop_assert_eq!(unwrapped.message_type, tomodachi_type(&payload, topic).filter(|t| !t.is_empty()));
        prop_assert_eq!(unwrapped.source, payload.source.clone().filter(|s| !s.is_empty()));
        prop_assert_eq!(unwrapped.data_schema, payload.data_schema.clone().filter(|s| !s.is_empty()));
        if payload.time.is_some() {
            prop_assert_eq!(unwrapped.time, payload.time);
        }
        let content_type = match payload.content_type.as_deref() {
            Some(ct) if is_json_content_type(ct) => "application/json",
            Some("text/plain") => "text/plain; charset=utf-8",
            Some("application/x-protobuf") => "application/x-protobuf",
            _ => "application/octet-stream",
        };
        prop_assert_eq!(unwrapped.content_type.as_deref(), Some(content_type));
    }
}

proptest! {
    #[test]
    fn eventbridge_events_round_trip(
        detail in any_json(),
        detail_type in super::identifier(),
        source in prop_oneof![super::identifier(), "aws\\.[a-z]{1,8}".prop_map(String::from)],
        id in proptest::option::of(super::identifier()),
        time in super::any_time(),
        account in proptest::option::of("[0-9]{12}"),
        region in proptest::option::of("[a-z]{2}-[a-z]{4,7}-[1-3]"),
        resources in proptest::collection::vec("arn:aws:[a-z0-9]{1,6}:[a-z0-9:/-]{0,16}", 0..3),
    ) {
        let mut headers = crate::types::Headers::new();
        headers.insert("detail-type".into(), HeaderValue::String(detail_type.clone()));
        for (name, value) in [("account", account.clone()), ("region", region.clone())] {
            if let Some(value) = value {
                headers.insert(name.into(), HeaderValue::String(value));
            }
        }
        if !resources.is_empty() {
            headers.insert("resources".into(), HeaderValue::String(resources.join(",")));
        }
        let payload = Payload {
            data: Bytes::from(detail.to_string()),
            content_type: Some("application/json".into()),
            id: id.clone(),
            time: Some(time),
            source: Some(source.clone()),
            headers: headers.clone(),
            ..Payload::default()
        };
        let wire = AwsNotifications.wrap(&payload).unwrap();
        let unwrapped = AwsNotifications.unwrap(&wire).unwrap().unwrap();
        prop_assert_eq!(&unwrapped.data, &payload.data);
        prop_assert_eq!(unwrapped.source.as_deref(), Some(source.as_str()));
        if let Some(id) = id {
            prop_assert_eq!(unwrapped.id, Some(id));
        }
        prop_assert_eq!(unwrapped.time, Some(time.replace_nanosecond(0).unwrap()));
        prop_assert_eq!(unwrapped.headers, headers);
        let expected_type = crate::envelope::eventbridge_message_type(&source, &detail_type, &detail.to_string());
        prop_assert_eq!(unwrapped.message_type, Some(expected_type));
        // The default consumer set reads it as the same event.
        prop_assert_eq!(EnvelopeSet::default_set().unwrap(&wire).unwrap().1, "aws");
    }
}
