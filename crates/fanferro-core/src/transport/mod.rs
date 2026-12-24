//! The transport layer: wire messages <-> SQS/SNS request bodies.
//!
//! Outgoing ([`Transport::encode`]):
//! 1. bodies that are not valid SQS text are base64 encoded (`fanferro.encoding=base64`);
//! 2. messages larger than the offload threshold or the destination limit (or all, with
//!    `always`) are stored in S3 and replaced by a pointer ([`claim_check`]);
//! 3. messages still over the destination limit fail fast with [`Error::MessageTooLarge`], and
//!    payloads over the offload settings' `max_bytes` with [`Error::PayloadTooLarge`];
//! 4. attributes are validated (names, values, at most 100; for offloaded messages before the
//!    upload, with one left for the pointer).
//!
//! Incoming ([`Transport::decode`], after [`sns_notification::unwrap`]): pointers are
//! resolved, base64 bodies decoded, and transport attributes removed again.

pub mod claim_check;
mod silence;
pub mod sns_notification;
pub mod sns_signature;

use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use tokio::time::Instant;

use crate::backend::Backend;
use crate::error::{Error, Result};
use crate::types::attributes::{MAX_ATTRIBUTES, attributes_encoded_len, make_numbers_sendable, validate_attributes};
use crate::types::text::as_sqs_safe_text;
use crate::types::{AttributeValue, MessageAttributes, WireMessage, reserved};
pub use claim_check::{FetchSettings, OffloadSettings, PayloadPointer, PointerFormat};
use silence::Silences;

/// Maximum SQS message size (body plus attributes).
pub const SQS_MAX_MESSAGE_SIZE: usize = 1_048_576;
/// Most bytes (bodies and attributes) one `SendMessageBatch` call takes, whatever the queue's
/// `MaximumMessageSize` (docs/parity M14).
pub const SQS_MAX_BATCH_SIZE: usize = 1_048_576;
/// Default maximum SNS message size (topics may raise it with `MaximumMessageSize`).
pub const SNS_DEFAULT_MAX_MESSAGE_SIZE: usize = 262_144;

/// A message ready to be sent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutgoingBody {
    /// SQS/SNS-safe body text (UTF-8), shared with the wire message it was encoded from when that
    /// was text already: it is copied into a `String` only for the request ([`OutgoingBody::text`]).
    pub body: Bytes,
    /// Attributes including transport attributes.
    pub attributes: MessageAttributes,
    /// Set when the payload was offloaded.
    pub offloaded: Option<PayloadPointer>,
}

impl OutgoingBody {
    /// Encoded size in bytes (body plus attributes) as counted by SQS/SNS.
    pub fn encoded_len(&self) -> usize {
        self.body.len() + attributes_encoded_len(&self.attributes)
    }

    /// The body as a `String`, for a request (a copy: the body stays for another attempt).
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    /// The body as a `String`, without a copy when nothing else shares it and it was built in
    /// Rust (base64 bodies, pointers).
    pub fn into_text(body: Bytes) -> String {
        String::from_utf8(Vec::from(body))
            .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned())
    }
}

/// A received message body after transport decoding.
#[derive(Clone, Debug, PartialEq)]
pub struct DecodedBody {
    /// The wire message (body bytes and attributes without transport attributes).
    pub wire: WireMessage,
    /// The pointer the body was fetched from, if it was offloaded.
    pub pointer: Option<PayloadPointer>,
}

/// How [`Transport::encode`] sends a message, decided before anything is uploaded.
enum Plan<'a> {
    /// As it is; a body that is not SQS-safe text in base64.
    Inline { base64: bool },
    /// Its body in S3, and a pointer to it in the message.
    Offload(&'a OffloadSettings),
}

/// SQS (`MissingParameter`) and SNS (`Empty message`) refuse an empty body: refused before the
/// network.
fn empty_body() -> Error {
    Error::validation("the message body is empty, which SQS and SNS refuse: send at least one byte")
}

fn refuse_transport_attributes(attributes: &MessageAttributes) -> Result<()> {
    for name in [
        reserved::ENCODING,
        reserved::CLAIM_CHECK,
        reserved::EXTENDED_PAYLOAD_SIZE,
        reserved::LEGACY_EXTENDED_PAYLOAD_SIZE,
    ] {
        if attributes.contains_key(name) {
            return Err(Error::validation(format!("attribute {name:?} is reserved for the transport layer")));
        }
    }
    Ok(())
}

/// Encodes and decodes message bodies for transport.
#[derive(Clone, Debug)]
pub struct Transport {
    backend: Backend,
    offload: Option<Arc<OffloadSettings>>,
    fetch: Arc<FetchSettings>,
    silences: Silences,
}

impl Transport {
    /// Creates a transport; validates the offload settings, and adds their bucket to
    /// [`FetchSettings::own_buckets`] (which pointers may name without
    /// [`FetchSettings::allowed_buckets`]).
    pub fn new(backend: Backend, offload: Option<OffloadSettings>, fetch: FetchSettings) -> Result<Self> {
        if let Some(settings) = &offload {
            settings.validate()?;
            fetch.own_buckets.add(&settings.bucket, settings.bucket_owner.as_deref());
        }
        fetch.validate()?;
        Ok(Self { backend, offload: offload.map(Arc::new), fetch: Arc::new(fetch), silences: Silences::default() })
    }

    /// Allows pointers to name `bucket` when [`FetchSettings::allowed_buckets`] is empty: a bucket
    /// that a destination of the client offloads payloads to.
    /// `owner` is the account that owns it, when that is not the client's own.
    pub fn add_own_bucket(&self, bucket: &str, owner: Option<&str>) {
        self.fetch.own_buckets.add(bucket, owner);
    }

    /// The offload settings, if offloading is enabled.
    pub fn offload_settings(&self) -> Option<&OffloadSettings> {
        self.offload.as_deref()
    }

    /// The fetch settings.
    pub fn fetch_settings(&self) -> &FetchSettings {
        &self.fetch
    }

    /// Returns a copy with different offload settings (per-destination overrides), which shares
    /// the [`FetchSettings::own_buckets`] of this one.
    pub fn with_offload(&self, offload: Option<OffloadSettings>) -> Result<Self> {
        Self::new(self.backend.clone(), offload, (*self.fetch).clone())
    }

    /// Checks `wire` as [`Transport::encode`] does before it uploads or returns anything, for messages
    /// encoded later (prepared ones stored in an outbox), so that they fail where they are built.
    ///
    /// What it accepts, `encode` can still refuse for one reason: a presigned URL, whose length is known
    /// once it is signed, that does not fit into the message.
    ///
    /// Returns whether the payload will be offloaded.
    pub fn check(&self, wire: &WireMessage, message_id: &str, limit: usize) -> Result<bool> {
        let plan = self.plan(&wire.body, &mut wire.attributes.clone(), message_id, limit)?;
        Ok(matches!(plan, Plan::Offload(_)))
    }

    /// Decides how a message is sent, and refuses one that cannot be. Brings `attributes` into the form in
    /// which they are sent, except for the pointer's own.
    fn plan(
        &self,
        body: &Bytes,
        attributes: &mut MessageAttributes,
        message_id: &str,
        limit: usize,
    ) -> Result<Plan<'_>> {
        refuse_transport_attributes(attributes)?;
        make_numbers_sendable(attributes);
        let is_text = as_sqs_safe_text(body).is_some();
        let inline_body_len = if is_text { body.len() } else { base64_len(body.len()) };
        if !is_text {
            attributes.insert(reserved::ENCODING.into(), AttributeValue::string("base64"));
        }
        let size = inline_body_len + attributes_encoded_len(attributes);

        // Offloading also takes messages the destination could not take inline, however high the
        // threshold is (an SNS topic's 256 KiB, a queue's lower MaximumMessageSize).
        if let Some(settings) = self.offload.as_deref()
            && (settings.always || size > settings.threshold.min(limit))
        {
            attributes.remove(reserved::ENCODING);
            // Before the upload, so that nothing is stored for a message that cannot be sent; the
            // pointer adds one attribute (counted first, so that the error gives the right limit).
            if attributes.len() >= MAX_ATTRIBUTES {
                return Err(Error::validation(format!(
                    "a message whose payload is offloaded can carry at most {} attributes, fanferro's own included (the \
                     pointer to the payload needs one), got {}",
                    MAX_ATTRIBUTES - 1,
                    attributes.len(),
                )));
            }
            validate_attributes(attributes)?;
            // Before hashing and uploading: consumers would refuse it, and S3 takes at most 5 GiB.
            let payload_limit = settings.payload_limit();
            if body.len() as u64 > payload_limit {
                return Err(Error::PayloadTooLarge { size: body.len() as u64, limit: payload_limit });
            }
            let pointer = PayloadPointer::unsigned(settings, message_id, body.len());
            let outgoing = pointed(attributes.clone(), &pointer)?;
            // The pointer names the object, whose key holds the message id.
            if as_sqs_safe_text(&outgoing.body).is_none() {
                return Err(Error::validation(format!(
                    "the payload of message {message_id:?} cannot be offloaded: its id (or the key_prefix of the large \
                     payloads) is part of the pointer to it and contains characters that SQS/SNS do not accept"
                )));
            }
            let size = outgoing.encoded_len();
            if size > limit {
                return Err(Error::MessageTooLarge { size, limit, offloaded: true });
            }
            return Ok(Plan::Offload(settings));
        }
        if size > limit {
            return Err(Error::MessageTooLarge { size, limit, offloaded: false });
        }
        if body.is_empty() {
            return Err(empty_body());
        }
        validate_attributes(attributes)?;
        Ok(Plan::Inline { base64: !is_text })
    }

    /// Encodes `wire` for a destination whose size limit is `limit` bytes. Takes the wire message,
    /// so that its body and attributes are moved, not copied, into the outgoing body (or the upload
    /// of an offloaded payload).
    pub async fn encode(&self, wire: WireMessage, message_id: &str, limit: usize) -> Result<OutgoingBody> {
        self.encode_once(wire, message_id, limit, &mut None).await
    }

    /// [`Transport::encode`], which leaves out the attributes named in `trace` as far as the message is too large
    /// with them, the last one first, and takes the names of those it left out from `trace`.
    ///
    /// Decided here rather than before, as only here the length of a presigned URL is known. A message that is over
    /// the threshold only for its trace may so go inline although its payload was uploaded.
    pub async fn encode_traced(
        &self,
        mut wire: WireMessage,
        trace: &mut Vec<String>,
        message_id: &str,
        limit: usize,
    ) -> Result<OutgoingBody> {
        let mut stored = None;
        loop {
            let without = trace.last().map(|name| {
                let mut without = wire.clone();
                without.attributes.remove(name);
                without
            });
            match (self.encode_once(wire, message_id, limit, &mut stored).await, without) {
                (Err(Error::MessageTooLarge { .. }), Some(without)) => {
                    trace.pop();
                    wire = without;
                }
                (result, _) => return result,
            }
        }
    }

    /// Encodes `wire`; `stored` is the pointer to its payload once that is uploaded.
    async fn encode_once(
        &self,
        wire: WireMessage,
        message_id: &str,
        limit: usize,
        stored: &mut Option<PayloadPointer>,
    ) -> Result<OutgoingBody> {
        let WireMessage { body, mut attributes } = wire;
        match self.plan(&body, &mut attributes, message_id, limit)? {
            Plan::Inline { base64 } => {
                let body = if base64 { Bytes::from(BASE64.encode(&body)) } else { body };
                Ok(OutgoingBody { body, attributes, offloaded: None })
            }
            Plan::Offload(settings) => {
                let pointer = match stored {
                    Some(pointer) => pointer,
                    None => stored.insert(claim_check::offload(&self.backend, settings, message_id, body).await?),
                };
                let outgoing = pointed(attributes, pointer)?;
                validate_attributes(&outgoing.attributes)?;
                let size = outgoing.encoded_len();
                if size > limit {
                    return Err(Error::MessageTooLarge { size, limit, offloaded: true });
                }
                Ok(outgoing)
            }
        }
    }

    /// Decodes a received body (already unwrapped from an SNS notification, if any).
    ///
    /// `body` is the received text; a body sent inline becomes the wire message's body without
    /// a copy (pass it as `Bytes` over the received message, see `Bytes::from_owner`).
    pub async fn decode(&self, body: Bytes, attributes: MessageAttributes) -> Result<DecodedBody> {
        self.decode_until(body, attributes, None).await
    }

    /// [`Self::decode`], which fails with an error that may pass when an offloaded payload is not there by `until`.
    pub async fn decode_until(
        &self,
        body: Bytes,
        mut attributes: MessageAttributes,
        until: Option<Instant>,
    ) -> Result<DecodedBody> {
        let pointer = if attributes.contains_key(reserved::CLAIM_CHECK) {
            attributes.remove(reserved::CLAIM_CHECK);
            Some(PayloadPointer::parse_fanferro(pointer_text(&body)?)?)
        } else if let Some(size) = attributes
            .get(reserved::EXTENDED_PAYLOAD_SIZE)
            .or_else(|| attributes.get(reserved::LEGACY_EXTENDED_PAYLOAD_SIZE))
        {
            let size = size.as_text().and_then(|text| text.parse::<u64>().ok());
            attributes.remove(reserved::EXTENDED_PAYLOAD_SIZE);
            attributes.remove(reserved::LEGACY_EXTENDED_PAYLOAD_SIZE);
            Some(PayloadPointer::parse_aws(pointer_text(&body)?, size)?)
        } else {
            None
        };
        if let Some(pointer) = pointer {
            let fetching = claim_check::fetch(&self.backend, &self.fetch, &pointer);
            let data = self.silences.ask(&pointer.source(), until, fetching).await?;
            attributes.remove(reserved::ENCODING);
            return Ok(DecodedBody { wire: WireMessage { body: data, attributes }, pointer: Some(pointer) });
        }
        let body = decode_inline(body, &mut attributes)?;
        Ok(DecodedBody { wire: WireMessage { body, attributes }, pointer: None })
    }

    /// Deletes an offloaded payload object (only possible for S3 pointers). Refuses buckets
    /// outside [`FetchSettings::allowed_buckets`]: a pointer read by URL names a bucket and key
    /// that were never checked, and a crafted one could name any object.
    pub async fn delete_payload(&self, pointer: &PayloadPointer) -> Result<()> {
        match (&pointer.bucket, &pointer.key) {
            (Some(bucket), Some(key)) => claim_check::delete_object(&self.backend, &self.fetch, bucket, key).await,
            _ => Ok(()),
        }
    }
}

/// The message that carries `pointer` in place of its payload.
fn pointed(mut attributes: MessageAttributes, pointer: &PayloadPointer) -> Result<OutgoingBody> {
    match pointer.format {
        PointerFormat::Fanferro => {
            attributes.insert(reserved::CLAIM_CHECK.into(), AttributeValue::string("v1"));
        }
        PointerFormat::AwsExtended => {
            let size = pointer.size.unwrap_or_default();
            attributes.insert(reserved::EXTENDED_PAYLOAD_SIZE.into(), AttributeValue::number(size.to_string()));
        }
    }
    Ok(OutgoingBody { body: Bytes::from(pointer.to_body()?), attributes, offloaded: Some(pointer.clone()) })
}

/// Whether a received message's body is a pointer to an offloaded payload (fanferro's format or the
/// AWS extended client's).
pub(crate) fn is_offloaded(attributes: &MessageAttributes) -> bool {
    [reserved::CLAIM_CHECK, reserved::EXTENDED_PAYLOAD_SIZE, reserved::LEGACY_EXTENDED_PAYLOAD_SIZE]
        .iter()
        .any(|name| attributes.contains_key(*name))
}

/// Undoes the transport encoding of a body sent inline, and removes its attribute.
pub(crate) fn decode_inline(body: Bytes, attributes: &mut MessageAttributes) -> Result<Bytes> {
    match attributes.remove(reserved::ENCODING).as_ref().and_then(AttributeValue::as_text) {
        Some("base64") => Ok(Bytes::from(
            BASE64
                .decode(body.trim_ascii())
                .map_err(|err| Error::Envelope(format!("invalid base64 message body: {err}")))?,
        )),
        Some(other) => Err(Error::Envelope(format!("unsupported body encoding {other:?}"))),
        None => Ok(body),
    }
}

/// A pointer body as text (SQS and SNS deliver only text; a pointer that is not is invalid).
fn pointer_text(body: &[u8]) -> Result<&str> {
    std::str::from_utf8(body).map_err(|_| Error::Payload("invalid payload pointer: the body is not UTF-8".into()))
}

fn base64_len(len: usize) -> usize {
    len.div_ceil(3) * 4
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    use crate::backend::PutOptions;
    use crate::backend::memory::MemoryBroker;
    use crate::error::AwsErrorKind;
    use crate::transport::claim_check::{EncryptionSettings, ReferenceMode};

    fn transport(offload: Option<OffloadSettings>) -> (Transport, Backend) {
        let backend = MemoryBroker::new("us-east-1", "000000000000").backend();
        (Transport::new(backend.clone(), offload, FetchSettings::default()).unwrap(), backend)
    }

    fn offload(threshold: usize, format: PointerFormat) -> OffloadSettings {
        OffloadSettings {
            bucket: "payloads".into(),
            key_prefix: "x/".into(),
            threshold,
            always: false,
            max_bytes: None,
            reference: ReferenceMode::S3,
            presign_ttl: 60.0,
            format,
            encryption: EncryptionSettings::BucketDefault,
            storage_class: None,
            bucket_owner: None,
        }
    }

    /// S3 that never answers.
    #[derive(Debug, Default)]
    struct Silent(std::sync::atomic::AtomicUsize);

    #[async_trait::async_trait]
    impl crate::backend::HttpFetch for Silent {
        async fn get(&self, _: &str, _: usize) -> Result<Bytes> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_secs(50)).await;
            Err(Error::Http("operation timed out".into()))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn payloads_of_a_silent_source_do_not_all_wait_for_it() {
        let mut backend = MemoryBroker::new("us-east-1", "000000000000").backend();
        let http = Arc::new(Silent::default());
        backend.http = http.clone();
        let fetch = FetchSettings { allowed_url_hosts: vec!["*.example.com".into()], ..FetchSettings::default() };
        let transport = Transport::new(backend, None, fetch).unwrap();
        let decode = async |host: &str| {
            let body = format!(
                r#"{{"fanferro":"claim-check/v1","url":"https://{host}.example.com/k?secret=1","sha256":"00"}}"#
            );
            let attributes = MessageAttributes::from([(reserved::CLAIM_CHECK.into(), AttributeValue::string("v1"))]);
            transport.clone().decode(body.into(), attributes).await.unwrap_err()
        };
        for _ in 0..3 {
            let error = decode("a").await;
            assert!(error.to_string().contains("timed out"), "{error}");
        }
        let begun = tokio::time::Instant::now();
        for _ in 0..20 {
            let error = decode("a").await;
            assert!(error.is_retryable() && error.to_string().contains("a.example.com did not answer"), "{error}");
            assert!(!error.to_string().contains("secret"), "{error}");
        }
        assert!(begun.elapsed().is_zero());
        assert!(decode("b").await.to_string().contains("timed out"), "another source is asked");
        assert_eq!(http.0.load(std::sync::atomic::Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn payloads_over_max_bytes_fail_before_anything_is_uploaded() {
        let broker = MemoryBroker::new("us-east-1", "000000000000");
        let mut backend = broker.backend();
        let uploads =
            Arc::new(crate::backend::testing::SlowUploads::new(backend.objects.clone(), std::time::Duration::ZERO));
        backend.objects = uploads.clone();
        backend.objects.create_bucket("payloads").await.unwrap();
        let settings = OffloadSettings { max_bytes: Some(1000), ..offload(100, PointerFormat::Fanferro) };
        let transport = Transport::new(backend, Some(settings), FetchSettings::default()).unwrap();

        let wire = WireMessage::new(Bytes::from(vec![b'x'; 1001]), MessageAttributes::new());
        let error = transport.encode(wire, "big", 262_144).await.unwrap_err();
        assert!(matches!(error, Error::PayloadTooLarge { size: 1001, limit: 1000 }), "{error:?}");
        assert!(error.to_string().contains("LargePayloads.max_bytes"), "{error}");
        assert_eq!(error.category(), "message_too_large");
        assert_eq!(uploads.puts.take_peak(), 0, "nothing was uploaded");

        // At the limit it is offloaded; binary bodies count by their bytes, not their base64.
        let wire = WireMessage::new(Bytes::from(vec![0u8; 1000]), MessageAttributes::new());
        let out = transport.encode(wire.clone(), "fits", 262_144).await.unwrap();
        assert_eq!(out.offloaded.as_ref().and_then(|pointer| pointer.size), Some(1000));
        assert_eq!(uploads.puts.take_peak(), 1);
        assert_eq!(transport.decode(out.body, out.attributes).await.unwrap().wire, wire);
    }

    #[tokio::test]
    async fn a_pointer_that_does_not_fit_is_refused_before_the_upload() {
        let mut backend = MemoryBroker::new("us-east-1", "000000000000").backend();
        let uploads =
            Arc::new(crate::backend::testing::SlowUploads::new(backend.objects.clone(), std::time::Duration::ZERO));
        backend.objects = uploads.clone();
        backend.objects.create_bucket("payloads").await.unwrap();
        for format in [PointerFormat::Fanferro, PointerFormat::AwsExtended] {
            let transport =
                Transport::new(backend.clone(), Some(offload(100, format)), FetchSettings::default()).unwrap();
            let attributes = MessageAttributes::from([("a".into(), AttributeValue::string("x".repeat(500)))]);
            let wire = WireMessage::new(Bytes::from(vec![b'x'; 5000]), attributes);
            let fits = transport.encode(wire.clone(), "id", 1 << 20).await.unwrap().encoded_len();
            assert_eq!(uploads.puts.take_peak(), 1);
            transport.check(&wire, "id", fits).unwrap();
            assert_eq!(transport.encode(wire.clone(), "id", fits).await.unwrap().encoded_len(), fits);
            assert_eq!(uploads.puts.take_peak(), 1);
            let expected = Error::MessageTooLarge { size: fits, limit: fits - 1, offloaded: true }.to_string();
            assert_eq!(transport.check(&wire, "id", fits - 1).unwrap_err().to_string(), expected);
            assert_eq!(transport.encode(wire, "id", fits - 1).await.unwrap_err().to_string(), expected);
            assert_eq!(uploads.puts.take_peak(), 0, "nothing was uploaded");
        }
    }

    #[tokio::test]
    async fn a_check_leaves_the_length_of_a_presigned_url_to_the_upload() {
        let backend = MemoryBroker::new("us-east-1", "000000000000").backend();
        backend.objects.create_bucket("payloads").await.unwrap();
        for reference in [ReferenceMode::Url, ReferenceMode::Both] {
            let settings = OffloadSettings { reference, ..offload(100, PointerFormat::Fanferro) };
            let transport = Transport::new(backend.clone(), Some(settings), FetchSettings::default()).unwrap();
            let wire = WireMessage::new(Bytes::from(vec![b'x'; 5000]), MessageAttributes::new());
            let sent = transport.encode(wire.clone(), "id", 1 << 20).await.unwrap();
            let fits = sent.encoded_len();
            let url = sent.offloaded.unwrap().url.unwrap();
            // Refused too early, it would not be refused by a client that sends it.
            transport.check(&wire, "id", fits).unwrap();
            transport.check(&wire, "id", fits - url.len()).unwrap();
            assert_eq!(transport.encode(wire.clone(), "id", fits).await.unwrap().encoded_len(), fits);
            let refused = transport.encode(wire.clone(), "id", fits - 1).await.unwrap_err();
            assert!(matches!(refused, Error::MessageTooLarge { size, offloaded: true, .. } if size == fits));
            // What the pointer takes without its URL is known.
            assert!(transport.check(&wire, "id", fits - url.len() - 20).is_err());
        }
    }

    #[tokio::test]
    async fn trace_attributes_are_left_out_as_far_as_a_presigned_pointer_needs_the_room() {
        let broker = MemoryBroker::new("us-east-1", "000000000000");
        let backend = broker.backend();
        backend.objects.create_bucket("payloads").await.unwrap();
        let settings = OffloadSettings { reference: ReferenceMode::Url, ..offload(2000, PointerFormat::Fanferro) };
        let transport = Transport::new(backend, Some(settings), FetchSettings::default()).unwrap();
        let bare = WireMessage::new(
            Bytes::from(vec![b'x'; 100]),
            [("note".to_string(), AttributeValue::string("n".repeat(1800)))].into_iter().collect(),
        );
        let mut traced = bare.clone();
        traced.attributes.insert("traceparent".into(), AttributeValue::string("p".repeat(100)));
        traced.attributes.insert("tracestate".into(), AttributeValue::string("s".repeat(200)));
        let sent = |limit: usize| {
            let (transport, traced) = (transport.clone(), traced.clone());
            async move {
                let mut trace = vec!["traceparent".to_string(), "tracestate".to_string()];
                transport.encode_traced(traced, &mut trace, "id", limit).await.map(|sent| (sent, trace))
            }
        };
        let (all, kept) = sent(1 << 20).await.unwrap();
        assert_eq!(kept.len(), 2);
        assert!(all.offloaded.is_some());
        let most = all.encoded_len();
        let (one, kept) = sent(most - 1).await.unwrap();
        assert_eq!((kept, one.offloaded.is_some()), (vec!["traceparent".to_string()], true));
        assert!(!one.attributes.contains_key("tracestate"));
        // It is not over the threshold without its trace: it needs no pointer.
        let (inline, kept) = sent(one.encoded_len() - 1).await.unwrap();
        assert_eq!((inline.body, inline.attributes, kept), (bare.body, bare.attributes, vec![]));
        let error = sent(1000).await.unwrap_err();
        assert!(matches!(error, Error::MessageTooLarge { limit: 1000, .. }), "{error}");
    }

    #[tokio::test]
    async fn an_id_that_sqs_does_not_take_in_a_pointer_is_refused_before_the_upload() {
        let backend = MemoryBroker::new("us-east-1", "000000000000").backend();
        for format in [PointerFormat::Fanferro, PointerFormat::AwsExtended] {
            let transport =
                Transport::new(backend.clone(), Some(offload(100, format)), FetchSettings::default()).unwrap();
            let wire = WireMessage::new(Bytes::from(vec![b'x'; 5000]), MessageAttributes::new());
            let checked = transport.check(&wire, "a\u{FFFE}", 1 << 20).unwrap_err();
            assert!(matches!(&checked, Error::Validation(text) if text.contains("its id")), "{checked}");
            // There is no bucket: an upload would have failed for that.
            let refused = transport.encode(wire, "a\u{FFFE}", 1 << 20).await.unwrap_err();
            assert_eq!(refused.to_string(), checked.to_string());
        }
    }

    #[test]
    fn max_bytes_is_validated_and_defaults_to_what_consumers_download() {
        let settings: OffloadSettings = serde_json::from_str(r#"{"bucket": "b"}"#).unwrap();
        assert_eq!(settings.max_bytes, Some(claim_check::DEFAULT_MAX_PAYLOAD_BYTES));
        assert_eq!(settings.max_bytes, Some(FetchSettings::default().max_bytes as u64));
        let unlimited: OffloadSettings = serde_json::from_str(r#"{"bucket": "b", "max_bytes": null}"#).unwrap();
        assert_eq!(unlimited.payload_limit(), claim_check::S3_MAX_PUT_OBJECT_BYTES);
        unlimited.validate().unwrap();
        for max_bytes in [0, claim_check::S3_MAX_PUT_OBJECT_BYTES + 1] {
            let settings = OffloadSettings { max_bytes: Some(max_bytes), ..offload(100, PointerFormat::Fanferro) };
            assert!(matches!(settings.validate(), Err(Error::Config(_))), "{max_bytes}");
        }
    }

    #[tokio::test]
    async fn text_bodies_pass_through() {
        let (transport, _) = transport(None);
        let wire = WireMessage::new(Bytes::from_static(b"hello"), MessageAttributes::new());
        let out = transport.encode(wire.clone(), "id", 1000).await.unwrap();
        assert_eq!(out.body, "hello");
        assert!(out.attributes.is_empty());
        let decoded = transport.decode(out.body, out.attributes).await.unwrap();
        assert_eq!(decoded.wire, wire);
    }

    #[tokio::test]
    async fn binary_bodies_are_base64_encoded() {
        let (transport, _) = transport(None);
        let wire = WireMessage::new(Bytes::from_static(&[0, 1, 2, 255]), MessageAttributes::new());
        let out = transport.encode(wire.clone(), "id", 1000).await.unwrap();
        assert_eq!(out.body, "AAEC/w==");
        assert_eq!(out.attributes.get(reserved::ENCODING), Some(&AttributeValue::string("base64")));
        let decoded = transport.decode(out.body, out.attributes).await.unwrap();
        assert_eq!(decoded.wire, wire);
    }

    #[tokio::test]
    async fn check_refuses_what_an_inline_encode_refuses() {
        let (transport, _) = transport(None);
        let attributes = |count: usize| -> MessageAttributes {
            (0..count).map(|i| (format!("a{i}"), AttributeValue::string("x"))).collect()
        };
        let cases = [
            WireMessage::new(Bytes::from_static(b"text"), attributes(100)),
            WireMessage::new(Bytes::from_static(b"text"), attributes(101)),
            WireMessage::new(Bytes::from_static(&[0, 255]), attributes(99)),
            WireMessage::new(Bytes::from_static(&[0, 255]), attributes(100)),
            WireMessage::new(Bytes::from_static(b"text"), [("a".into(), AttributeValue::string(""))].into()),
            WireMessage::new(Bytes::from_static(b"text"), [("AWS.x".into(), AttributeValue::string("x"))].into()),
            WireMessage::new(
                Bytes::from_static(b"text"),
                [(reserved::ENCODING.into(), AttributeValue::string("base64"))].into(),
            ),
            WireMessage::new(Bytes::new(), attributes(1)),
        ];
        let valid: Vec<bool> = cases.iter().map(|wire| transport.check(wire, "id", 1 << 20).is_ok()).collect();
        assert_eq!(valid, [true, false, true, false, false, false, false, false]);
        for (wire, valid) in cases.iter().zip(valid) {
            assert_eq!(transport.encode(wire.clone(), "id", 1 << 20).await.is_ok(), valid, "{wire:?}");
        }
    }

    #[tokio::test]
    async fn too_large_without_offloading_fails_fast() {
        let (transport, _) = transport(None);
        let wire = WireMessage::new(Bytes::from(vec![b'a'; 100]), MessageAttributes::new());
        let err = transport.encode(wire.clone(), "id", 50).await.unwrap_err();
        assert!(matches!(err, Error::MessageTooLarge { size: 100, limit: 50, offloaded: false }));
    }

    #[tokio::test]
    async fn large_bodies_are_offloaded_and_resolved() {
        for format in [PointerFormat::Fanferro, PointerFormat::AwsExtended] {
            let (transport, backend) = transport(Some(offload(10, format)));
            backend.objects.create_bucket("payloads").await.unwrap();
            let mut attributes = MessageAttributes::new();
            attributes.insert("tenant".into(), AttributeValue::string("acme"));
            let wire = WireMessage::new(Bytes::from(vec![0u8; 64]), attributes);
            let out = transport.encode(wire.clone(), "msg-1", 1000).await.unwrap();
            assert!(out.offloaded.is_some());
            assert!(!out.attributes.contains_key(reserved::ENCODING));
            let decoded = transport.decode(out.body, out.attributes).await.unwrap();
            assert_eq!(decoded.wire, wire, "{format:?}");
            let key = decoded.pointer.unwrap().key.unwrap();
            assert_eq!(key, format!("x/msg-1/{}", hex::encode(Sha256::digest(&wire.body))), "{format:?}");
        }
    }

    #[tokio::test]
    async fn bodies_over_the_destination_limit_are_offloaded_below_the_threshold() {
        // A queue with a smaller MaximumMessageSize, or an SNS topic (256 KiB) when the threshold
        // was raised for SQS (1 MiB): offloading is enabled, so the message must not be refused.
        let (transport, backend) = transport(Some(offload(1000, PointerFormat::Fanferro)));
        backend.objects.create_bucket("payloads").await.unwrap();
        let wire = WireMessage::new(Bytes::from(vec![b'a'; 600]), MessageAttributes::new());
        let out = transport.encode(wire.clone(), "over-limit", 500).await.unwrap();
        assert!(out.offloaded.is_some());
        assert!(out.encoded_len() <= 500);
        assert_eq!(transport.decode(out.body, out.attributes).await.unwrap().wire, wire);
        let inline = transport.encode(wire.clone(), "under-limit", 800).await.unwrap();
        assert!(inline.offloaded.is_none(), "under both the limit and the threshold");
    }

    #[tokio::test]
    async fn a_message_published_again_with_another_body_keeps_the_first_payload() {
        // A publish retried with the same message id but other bytes (CloudEvents stamp the time):
        // replacing the first object broke the copy that points to it (its SHA-256 no longer fit).
        let (transport, backend) = transport(Some(offload(10, PointerFormat::Fanferro)));
        backend.objects.create_bucket("payloads").await.unwrap();
        let first = WireMessage::new(Bytes::from(vec![b'a'; 64]), MessageAttributes::new());
        let second = WireMessage::new(Bytes::from(vec![b'b'; 64]), MessageAttributes::new());
        let first_out = transport.encode(first.clone(), "same-id", 1000).await.unwrap();
        let second_out = transport.encode(second.clone(), "same-id", 1000).await.unwrap();
        assert_eq!(transport.decode(first_out.body, first_out.attributes).await.unwrap().wire, first);
        assert_eq!(transport.decode(second_out.body, second_out.attributes).await.unwrap().wire, second);
        // The same bytes again share the object (retries do not pile up objects).
        let again = transport.encode(first.clone(), "same-id", 1000).await.unwrap();
        assert_eq!(again.offloaded.unwrap().key, first_out.offloaded.unwrap().key);
    }

    #[tokio::test]
    async fn attributes_are_checked_before_a_payload_is_uploaded() {
        // No bucket: an upload would fail with NoSuchBucket. A message that cannot be sent must
        // fail before anything is stored (it left an orphaned object).
        let (transport, _) = transport(Some(offload(10, PointerFormat::Fanferro)));
        let body = Bytes::from(vec![b'a'; 64]);
        for count in [100, 101] {
            let attributes: MessageAttributes =
                (0..count).map(|i| (format!("a{i}"), AttributeValue::string("v"))).collect();
            let error = transport.encode(WireMessage::new(body.clone(), attributes), "id", 100_000).await.unwrap_err();
            assert!(matches!(error, Error::Validation(_)), "{error:?}");
            assert!(error.to_string().contains("at most 99 attributes"), "{count}: {error}");
        }
        let mut reserved_name = MessageAttributes::new();
        reserved_name.insert("AWS.trace".into(), AttributeValue::string("v"));
        let error = transport.encode(WireMessage::new(body.clone(), reserved_name), "id", 100_000).await.unwrap_err();
        assert!(matches!(error, Error::Validation(_)), "{error:?}");
        let mut huge = MessageAttributes::new();
        huge.insert("note".into(), AttributeValue::string("x".repeat(2000)));
        let error = transport.encode(WireMessage::new(body, huge), "id", 1000).await.unwrap_err();
        assert!(matches!(error, Error::MessageTooLarge { offloaded: true, .. }), "{error:?}");
        assert!(error.to_string().contains("even with its payload offloaded"), "{error}");
        assert!(error.to_string().contains("send fewer or smaller attributes"), "{error}");
    }

    #[tokio::test]
    async fn small_bodies_stay_inline_unless_always() {
        let (transport, backend) = transport(Some(offload(1000, PointerFormat::Fanferro)));
        backend.objects.create_bucket("payloads").await.unwrap();
        let wire = WireMessage::new(Bytes::from_static(b"tiny"), MessageAttributes::new());
        assert!(transport.encode(wire.clone(), "a", 5000).await.unwrap().offloaded.is_none());
        let always = transport
            .with_offload(Some(OffloadSettings { always: true, ..offload(1000, PointerFormat::Fanferro) }))
            .unwrap();
        let out = always.encode(wire.clone(), "b", 5000).await.unwrap();
        assert!(out.offloaded.is_some());
        assert_eq!(always.decode(out.body, out.attributes).await.unwrap().wire, wire);
    }

    #[tokio::test]
    async fn reserved_attributes_are_rejected() {
        let (transport, _) = transport(None);
        // SQSLargePayloadSize was accepted, and every consumer then parsed the body as a pointer.
        for name in [
            reserved::ENCODING,
            reserved::CLAIM_CHECK,
            reserved::EXTENDED_PAYLOAD_SIZE,
            reserved::LEGACY_EXTENDED_PAYLOAD_SIZE,
        ] {
            let mut attributes = MessageAttributes::new();
            attributes.insert(name.into(), AttributeValue::string("1"));
            let wire = WireMessage::new(Bytes::from_static(b"x"), attributes);
            let err = transport.encode(wire.clone(), "id", 100).await.unwrap_err();
            assert!(err.to_string().contains("reserved for the transport layer"), "{name}: {err}");
        }
    }

    #[tokio::test]
    async fn legacy_extended_client_pointers_are_resolved() {
        let (transport, backend) = transport(Some(offload(1000, PointerFormat::AwsExtended)));
        backend.objects.create_bucket("payloads").await.unwrap();
        let options = PutOptions::default();
        backend
            .objects
            .put_object("payloads", "legacy", Bytes::from_static(b"{\"n\":1}"), &options, None)
            .await
            .unwrap();
        let mut attributes = MessageAttributes::new();
        attributes.insert(reserved::LEGACY_EXTENDED_PAYLOAD_SIZE.into(), AttributeValue::number("7"));
        attributes.insert("tenant".into(), AttributeValue::string("acme"));
        let body = r#"["com.amazon.sqs.javamessaging.MessageS3Pointer",{"s3BucketName":"payloads","s3Key":"legacy"}]"#;
        let decoded = transport.decode(Bytes::from_static(body.as_bytes()), attributes).await.unwrap();
        assert_eq!(&decoded.wire.body[..], b"{\"n\":1}");
        assert_eq!(decoded.wire.attributes.keys().collect::<Vec<_>>(), ["tenant"]);
        assert_eq!(decoded.pointer.unwrap().size, Some(7));
    }

    #[tokio::test]
    async fn invalid_encodings_are_reported() {
        let (transport, _) = transport(None);
        let mut attributes = MessageAttributes::new();
        attributes.insert(reserved::ENCODING.into(), AttributeValue::string("rot13"));
        assert!(transport.decode(Bytes::from_static(b"x"), attributes).await.is_err());
        let mut attributes = MessageAttributes::new();
        attributes.insert(reserved::ENCODING.into(), AttributeValue::string("base64"));
        assert!(transport.decode(Bytes::from_static(b"!!!"), attributes).await.is_err());
    }

    /// A crafted pointer names a bucket and key: by default, consumers read and delete objects only
    /// in the bucket they offload to themselves, not in any bucket their credentials allow.
    #[tokio::test]
    async fn pointers_name_only_the_offload_bucket_by_default() {
        let options = PutOptions::default();
        let pointer = |bucket: &str| PayloadPointer {
            bucket: Some(bucket.into()),
            key: Some("k".into()),
            format: PointerFormat::AwsExtended,
            ..PayloadPointer::default()
        };
        let body = |bucket: &str| Bytes::from(pointer(bucket).to_body().unwrap());
        let attributes =
            || -> MessageAttributes { [(reserved::EXTENDED_PAYLOAD_SIZE.into(), AttributeValue::number("4"))].into() };
        for offload_settings in [None, Some(offload(10, PointerFormat::Fanferro))] {
            let (transport, backend) = transport(offload_settings.clone());
            for bucket in ["payloads", "records"] {
                backend.objects.create_bucket(bucket).await.unwrap();
                backend.objects.put_object(bucket, "k", Bytes::from_static(b"data"), &options, None).await.unwrap();
            }
            let error = transport.decode(body("records"), attributes()).await.unwrap_err();
            assert!(error.to_string().contains("refusing to read a payload from bucket \"records\""), "{error}");
            let error = transport.delete_payload(&pointer("records")).await.unwrap_err();
            assert!(error.to_string().contains("refusing to delete a payload from bucket \"records\""), "{error}");
            assert_eq!(&backend.objects.get_object("records", "k", 100, None, true).await.unwrap()[..], b"data");
            if offload_settings.is_some() {
                let decoded = transport.decode(body("payloads"), attributes()).await.unwrap();
                assert_eq!(&decoded.wire.body[..], b"data");
            } else {
                let error = transport.decode(body("payloads"), attributes()).await.unwrap_err();
                assert!(error.to_string().contains("allowed_buckets"), "{error}");
            }
        }

        // The buckets of destinations count too, once known (their transports share the set).
        let (transport, backend) = transport(None);
        backend.objects.create_bucket("records").await.unwrap();
        backend.objects.put_object("records", "k", Bytes::from_static(b"data"), &options, None).await.unwrap();
        assert!(transport.decode(body("records"), attributes()).await.is_err());
        let destination = transport.with_offload(Some(offload(10, PointerFormat::Fanferro))).unwrap();
        assert!(transport.decode(body("records"), attributes()).await.is_err());
        transport.add_own_bucket("records", None);
        assert_eq!(&transport.decode(body("records"), attributes()).await.unwrap().wire.body[..], b"data");
        assert!(destination.fetch_settings().own_buckets.contains("payloads"));
        assert!(transport.fetch_settings().own_buckets.contains("payloads"), "shared with the destination's");

        // "*" allows any bucket the credentials allow, as an empty list did.
        let backend = MemoryBroker::new("us-east-1", "000000000000").backend();
        let fetch = FetchSettings { allowed_buckets: vec!["*".into()], ..FetchSettings::default() };
        let transport = Transport::new(backend.clone(), None, fetch).unwrap();
        backend.objects.create_bucket("records").await.unwrap();
        backend.objects.put_object("records", "k", Bytes::from_static(b"data"), &options, None).await.unwrap();
        assert_eq!(&transport.decode(body("records"), attributes()).await.unwrap().wire.body[..], b"data");
        transport.delete_payload(&pointer("records")).await.unwrap();
    }

    #[tokio::test]
    async fn payload_buckets_must_belong_to_the_expected_account() {
        let broker = MemoryBroker::new("us-east-1", "000000000000");
        let backend = broker.backend();
        // A payload bucket name that another account registered: nothing is uploaded to it.
        broker.create_bucket("payloads", Some("111111111111")).unwrap();
        let transport =
            Transport::new(backend.clone(), Some(offload(10, PointerFormat::Fanferro)), FetchSettings::default())
                .unwrap();
        let body = Bytes::from_static(b"a body larger than ten bytes");
        let error =
            transport.encode(WireMessage::new(body.clone(), MessageAttributes::new()), "m1", 1000).await.unwrap_err();
        let message = error.to_string();
        assert!(message.contains("to be owned by account 000000000000"), "{message}");
        assert!(message.contains("LargePayloads.bucket_owner"), "{message}");
        assert_eq!(error.aws().map(|aws| aws.kind), Some(AwsErrorKind::AccessDenied));
        assert!(backend.objects.get_object("payloads", "x/m1", 100, None, true).await.is_err(), "nothing uploaded");

        // Configured as the other account's bucket, it is used, and read back with that owner.
        let settings =
            OffloadSettings { bucket_owner: Some("111111111111".into()), ..offload(10, PointerFormat::Fanferro) };
        let transport = Transport::new(backend.clone(), Some(settings), FetchSettings::default()).unwrap();
        let outgoing =
            transport.encode(WireMessage::new(body.clone(), MessageAttributes::new()), "m1", 1000).await.unwrap();
        let decoded = transport.decode(outgoing.body.clone(), outgoing.attributes.clone()).await.unwrap();
        assert_eq!(decoded.wire.body, body);
        transport.delete_payload(decoded.pointer.as_ref().unwrap()).await.unwrap();

        // Consumers allowed to read the bucket check its owner too: bucket_owners names it.
        let outgoing =
            transport.encode(WireMessage::new(body.clone(), MessageAttributes::new()), "m2", 1000).await.unwrap();
        let allowed = || FetchSettings { allowed_buckets: vec!["payloads".into()], ..FetchSettings::default() };
        let consumer = Transport::new(backend.clone(), None, allowed()).unwrap();
        let error = consumer.decode(outgoing.body.clone(), outgoing.attributes.clone()).await.unwrap_err();
        assert!(error.to_string().contains("PayloadFetch.bucket_owners"), "{error}");
        let pointer =
            PayloadPointer { bucket: Some("payloads".into()), key: Some("k".into()), ..PayloadPointer::default() };
        assert!(
            consumer.delete_payload(&pointer).await.unwrap_err().to_string().contains("PayloadFetch.bucket_owners")
        );
        let owners = [("payloads".to_string(), "111111111111".to_string())].into();
        let consumer =
            Transport::new(backend.clone(), None, FetchSettings { bucket_owners: owners, ..allowed() }).unwrap();
        let decoded = consumer.decode(outgoing.body, outgoing.attributes).await.unwrap();
        assert_eq!(decoded.wire.body, body);
    }

    #[test]
    fn bucket_owners_are_account_ids() {
        let backend = MemoryBroker::new("us-east-1", "000000000000").backend();
        let settings = OffloadSettings { bucket_owner: Some("me".into()), ..offload(10, PointerFormat::Fanferro) };
        let error = Transport::new(backend.clone(), Some(settings), FetchSettings::default()).unwrap_err();
        assert!(error.to_string().contains("bucket_owner must be a 12-digit AWS account id"), "{error}");
        let owners = [("payloads".to_string(), "12345".to_string())].into();
        let fetch = FetchSettings { bucket_owners: owners, ..FetchSettings::default() };
        let error = Transport::new(backend, None, fetch).unwrap_err();
        assert!(error.to_string().contains("bucket_owners[\"payloads\"] must be a 12-digit"), "{error}");
    }

    #[tokio::test]
    async fn payloads_are_deleted_only_from_allowed_buckets() {
        let backend = MemoryBroker::new("us-east-1", "000000000000").backend();
        let fetch = FetchSettings { allowed_buckets: vec!["payloads".into()], ..FetchSettings::default() };
        let transport = Transport::new(backend.clone(), None, fetch).unwrap();
        let options = PutOptions::default();
        for bucket in ["payloads", "records"] {
            backend.objects.create_bucket(bucket).await.unwrap();
            backend.objects.put_object(bucket, "k", Bytes::from_static(b"data"), &options, None).await.unwrap();
        }
        let pointer = |bucket: &str| PayloadPointer {
            bucket: Some(bucket.into()),
            key: Some("k".into()),
            ..PayloadPointer::default()
        };
        let error = transport.delete_payload(&pointer("records")).await.unwrap_err();
        assert!(error.to_string().contains("refusing to delete a payload from bucket \"records\""), "{error}");
        assert_eq!(&backend.objects.get_object("records", "k", 100, None, true).await.unwrap()[..], b"data");
        transport.delete_payload(&pointer("payloads")).await.unwrap();
        assert!(backend.objects.get_object("payloads", "k", 100, None, true).await.is_err());
    }
}
