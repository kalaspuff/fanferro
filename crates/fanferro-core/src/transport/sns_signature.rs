//! Verifying the signatures of SNS messages delivered to SQS without raw message delivery.
//!
//! SNS signs the notifications of standard topics and the subscription confirmations it sends with the
//! private key of a certificate it serves over HTTPS (`SigningCertURL`). Whoever can send to a queue, or publish to
//! a topic subscribed with raw delivery, can write a document shaped like a notification of any
//! topic: its signature is what tells a real one apart. As the AWS SDKs' message validators do,
//! the certificate is fetched only over HTTPS from the SNS endpoint of the topic's region
//! (`sns.<region>.amazonaws.com`, or the endpoint domain of the region's partition), and the
//! signature is checked over SNS's canonical string: SHA1withRSA for `SignatureVersion` 1, the
//! default, and SHA256withRSA for 2. Certificates are cached per URL, with their public key parsed
//! once for each version: parsing a key costs about a tenth of a verification.
//!
//! The TLS connection to the SNS endpoint authenticates the certificate, so its chain is not
//! verified again; the message's age is not checked either, since a genuine notification may wait
//! in a queue for its whole retention period.
//!
//! SNS signs no notification of a FIFO topic (docs/parity S12), so nothing in one proves which topic
//! it is from: see [`SignedDocument::is_unsigned_fifo_notification`].

use std::collections::HashMap;
use std::sync::Arc;

use aws_lc_rs::signature::{ParsedPublicKey, RSA_PKCS1_2048_8192_SHA1_FOR_LEGACY_USE_ONLY, RSA_PKCS1_2048_8192_SHA256};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use parking_lot::Mutex;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, alg_id};
use tokio::time::Instant;

use crate::backend::Backend;
use crate::error::{Error, Result};
use crate::transport::claim_check::url_host;
use crate::transport::silence::Silences;
use crate::types::arn::{Arn, dns_suffix, partition_for_region};

/// The largest signing certificate fetched (SNS's are about 2 KiB).
const MAX_CERTIFICATE_BYTES: usize = 64 * 1024;
/// How many signing certificates are cached (SNS uses one per region at a time).
const MAX_CACHED_CERTIFICATES: usize = 64;

/// The signed fields of an SNS document, as SNS's canonical string orders them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SignedDocument {
    /// `Type`.
    pub kind: String,
    /// `Message`.
    pub message: Option<String>,
    /// `MessageId`.
    pub message_id: String,
    /// `Subject` (notifications published with one).
    pub subject: Option<String>,
    /// `SequenceNumber` (notifications of FIFO topics).
    pub sequence_number: Option<String>,
    /// `SubscribeURL` (confirmations).
    pub subscribe_url: Option<String>,
    /// `Timestamp`.
    pub timestamp: Option<String>,
    /// `Token` (confirmations).
    pub token: Option<String>,
    /// `TopicArn`.
    pub topic_arn: String,
    /// `SignatureVersion`.
    pub signature_version: Option<String>,
    /// `Signature` (base64).
    pub signature: Option<String>,
    /// `SigningCertURL`.
    pub signing_cert_url: Option<String>,
}

impl SignedDocument {
    /// The strings SNS may have signed. A notification signs `Message`, `MessageId`, `Subject`
    /// (when present), `Timestamp`, `TopicArn` and `Type`; confirmations sign `Message`,
    /// `MessageId`, `SubscribeURL`, `Timestamp`, `Token`, `TopicArn` and `Type`. SNS does not sign
    /// notifications of FIFO topics; should one have a signature, it is checked with and without the
    /// `SequenceNumber`.
    pub fn canonical_strings(&self) -> Vec<String> {
        let field = |out: &mut String, name: &str, value: Option<&str>| {
            if let Some(value) = value {
                out.push_str(name);
                out.push('\n');
                out.push_str(value);
                out.push('\n');
            }
        };
        let build = |with_sequence: bool| {
            let mut out = String::new();
            field(&mut out, "Message", self.message.as_deref());
            field(&mut out, "MessageId", Some(&self.message_id));
            if self.kind == "Notification" {
                if with_sequence {
                    field(&mut out, "SequenceNumber", self.sequence_number.as_deref());
                }
                field(&mut out, "Subject", self.subject.as_deref());
            } else {
                field(&mut out, "SubscribeURL", self.subscribe_url.as_deref());
            }
            field(&mut out, "Timestamp", self.timestamp.as_deref());
            if self.kind != "Notification" {
                field(&mut out, "Token", self.token.as_deref());
            }
            field(&mut out, "TopicArn", Some(&self.topic_arn));
            field(&mut out, "Type", Some(&self.kind));
            out
        };
        let mut strings = vec![build(false)];
        if self.kind == "Notification" && self.sequence_number.is_some() {
            strings.push(build(true));
        }
        strings
    }

    /// Whether this is a notification of a FIFO topic as SNS delivers it: without a signature.
    ///
    /// Whoever can send to the queue can write one, so its `TopicArn` is only what the sender says. A
    /// document with any of the signature's fields is none, nor is one of a standard topic or a
    /// confirmation: those have to verify.
    pub fn is_unsigned_fifo_notification(&self) -> bool {
        let unsigned = self.signature.is_none() && self.signature_version.is_none() && self.signing_cert_url.is_none();
        unsigned && self.kind == "Notification" && is_fifo_topic(&self.topic_arn)
    }
}

/// Whether `topic_arn` is the ARN of an SNS FIFO topic: their names, and no others, end in `.fifo`.
pub fn is_fifo_topic(topic_arn: &str) -> bool {
    parse_topic_arn(topic_arn).is_some_and(|arn| arn.resource.ends_with(".fifo"))
}

/// Parses the ARN of an SNS topic; `None` for anything else, such as one with a line break: SNS signs
/// the fields as lines, so a field that holds several could have been others when SNS signed them.
fn parse_topic_arn(topic_arn: &str) -> Option<Arn> {
    let word = |text: &str| !text.is_empty() && text.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b));
    let arn = Arn::parse(topic_arn).ok()?;
    let name = arn.resource.strip_suffix(".fifo").unwrap_or(&arn.resource);
    let valid = arn.service == "sns" && [arn.partition.as_str(), &arn.region, &arn.account, name].into_iter().all(word);
    valid.then_some(arn)
}

/// The public key of a signing certificate, parsed for each `SignatureVersion`.
struct SigningKey {
    /// SHA1withRSA (`SignatureVersion` 1).
    sha1: ParsedPublicKey,
    /// SHA256withRSA (`SignatureVersion` 2).
    sha256: ParsedPublicKey,
}

impl std::fmt::Debug for SigningKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SigningKey").finish_non_exhaustive()
    }
}

impl SigningKey {
    /// Parses the RSA public key of `pem`, a signing certificate.
    fn from_pem(pem: &[u8]) -> Result<Self> {
        let invalid = |reason: &str| Error::Envelope(format!("invalid SNS signing certificate: {reason}"));
        let certificate = CertificateDer::from_pem_slice(pem).map_err(|_| {
            Error::Envelope("the signing certificate of an SNS message is not a PEM certificate".into())
        })?;
        let certificate = webpki::EndEntityCert::try_from(&certificate).map_err(|err| invalid(&err.to_string()))?;
        let spki = certificate.subject_public_key_info();
        if !is_rsa_encryption(spki.as_ref()) {
            return Err(invalid("its key is not an RSA key"));
        }
        let parse = |algorithm| ParsedPublicKey::new(algorithm, spki.as_ref()).map_err(|err| invalid(&err.to_string()));
        Ok(Self {
            sha1: parse(&RSA_PKCS1_2048_8192_SHA1_FOR_LEGACY_USE_ONLY)?,
            sha256: parse(&RSA_PKCS1_2048_8192_SHA256)?,
        })
    }
}

/// Whether `spki`, a DER `SubjectPublicKeyInfo`, holds an `rsaEncryption` key (as webpki's RSA
/// PKCS#1 algorithms require), rather than one aws-lc would also parse as RSA (RSASSA-PSS).
fn is_rsa_encryption(spki: &[u8]) -> bool {
    // SEQUENCE { SEQUENCE { rsaEncryption, NULL }, BIT STRING }
    let Some((0x30, contents)) = der_element(spki) else { return false };
    matches!(der_element(contents), Some((0x30, algorithm)) if algorithm == alg_id::RSA_ENCRYPTION.as_ref())
}

/// The tag and the contents of the DER element `input` starts with.
fn der_element(input: &[u8]) -> Option<(u8, &[u8])> {
    let (&tag, rest) = input.split_first()?;
    let (&first, rest) = rest.split_first()?;
    let (length, rest) = if first < 0x80 {
        (usize::from(first), rest)
    } else {
        let count = usize::from(first & 0x7f);
        if count == 0 || count > 4 || rest.len() < count {
            return None;
        }
        let (bytes, rest) = rest.split_at(count);
        (bytes.iter().fold(0usize, |length, &byte| (length << 8) | usize::from(byte)), rest)
    };
    Some((tag, rest.get(..length)?))
}

/// Signing keys by certificate URL, shared by a client's consumers.
#[derive(Debug, Default)]
pub struct CertificateCache {
    keys: Mutex<HashMap<String, Arc<SigningKey>>>,
    silences: Silences,
}

impl CertificateCache {
    fn get(&self, url: &str) -> Option<Arc<SigningKey>> {
        self.keys.lock().get(url).cloned()
    }

    fn insert(&self, url: &str, key: Arc<SigningKey>) {
        let mut keys = self.keys.lock();
        if keys.len() >= MAX_CACHED_CERTIFICATES {
            keys.clear();
        }
        keys.insert(url.to_string(), key);
    }
}

/// What to do about messages of an emulator, which AWS did not sign.
const FOR_EMULATORS: &str = "a client of an emulator, and no other, sets verify_sns_signatures=False";

/// The longest URL of a certificate; SNS's have about 110 characters. SNS answers a much longer one with an empty 400.
const MAX_URL_LENGTH: usize = 1024;

/// The host of the SNS endpoint of `region` in `partition`.
fn endpoint_host(partition: &str, region: &str) -> String {
    format!("sns.{region}.{}", dns_suffix(partition))
}

/// Whether the certificate at `url` is served by the SNS endpoint of `region`. A document may name a topic of any
/// region, also of one that does not exist; only what the endpoint of the consumer's own does tells of the consumer.
pub fn is_served_in(url: &str, region: &str) -> bool {
    url_host(url).is_some_and(|host| host == endpoint_host(partition_for_region(region), region))
}

/// Fails unless `url` is an HTTPS URL of a `.pem` file on the SNS endpoint of the region of
/// `topic_arn`, without credentials, a port other than 443 or a query.
pub fn check_signing_cert_url(url: &str, topic_arn: &str) -> Result<()> {
    let invalid = |reason: &str| {
        Err(Error::Envelope(format!("SNS message has an untrusted SigningCertURL: {reason} ({FOR_EMULATORS})")))
    };
    let Some(arn) = parse_topic_arn(topic_arn) else { return invalid("its TopicArn is not the ARN of an SNS topic") };
    let Ok(parsed) = reqwest::Url::parse(url) else { return invalid("not a URL") };
    if parsed.scheme() != "https" {
        return invalid("not HTTPS");
    }
    let region_ok =
        !arn.region.is_empty() && arn.region.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    let expected = endpoint_host(&arn.partition, &arn.region);
    if !region_ok || parsed.host_str() != Some(expected.as_str()) {
        return invalid(&format!("not on {expected}, the SNS endpoint of the topic's region"));
    }
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.port().is_some_and(|port| port != 443)
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || !parsed.path().ends_with(".pem")
        || url.len() > MAX_URL_LENGTH
    {
        return invalid("not the URL of a certificate");
    }
    Ok(())
}

/// Verifies the signature of an SNS document, fetching its signing certificate (once per URL)
/// through `backend`'s HTTP client, which has time `until` then.
pub async fn verify(
    backend: &Backend,
    cache: &CertificateCache,
    document: &SignedDocument,
    until: Option<Instant>,
) -> Result<()> {
    let unsigned =
        || Error::Envelope(format!("SNS message is not signed (no Signature or SigningCertURL; {FOR_EMULATORS})"));
    let url = document.signing_cert_url.as_deref().ok_or_else(unsigned)?;
    let signature = document.signature.as_deref().ok_or_else(unsigned)?;
    let sha256 = match document.signature_version.as_deref() {
        None | Some("1") => false,
        Some("2") => true,
        // Sender-chosen values are left out of errors (they end up in logs).
        Some(_) => return Err(Error::Envelope("SNS message has a SignatureVersion other than 1 and 2".into())),
    };
    let signature = BASE64
        .decode(signature.trim())
        .map_err(|_| Error::Envelope("SNS message has a Signature that is not base64".into()))?;
    check_signing_cert_url(url, &document.topic_arn)?;
    let key = match cache.get(url) {
        Some(key) => key,
        None => {
            let fetching = backend.http.get(url, MAX_CERTIFICATE_BYTES);
            let endpoint = url_host(url).unwrap_or_default();
            let pem = cache.silences.ask(&endpoint, until, fetching).await.map_err(|err| {
                // A network failure, a timeout or an error of the SNS endpoint stays retryable:
                // the consumer releases the message (see `ConsumerEngine::receive_health`) rather
                // than failing it as undecodable.
                if matches!(err, Error::NotAsked(_)) {
                    err
                } else if err.is_retryable() {
                    Error::Http(format!("cannot fetch the signing certificate of an SNS message: {err}"))
                } else {
                    Error::Envelope(
                        "the SNS endpoint does not serve the signing certificate an SNS message names (it answered \
                         with an error that is not transient): SNS did not sign the message, or a proxy refuses the request"
                            .into(),
                    )
                }
            })?;
            // Parsed once here, so that a certificate that cannot be used is not cached.
            let key = Arc::new(SigningKey::from_pem(&pem)?);
            cache.insert(url, key.clone());
            key
        }
    };
    let key = if sha256 { &key.sha256 } else { &key.sha1 };
    // RSA keys of 2048 to 8192 bits.
    let verified =
        document.canonical_strings().iter().any(|canonical| key.verify_sig(canonical.as_bytes(), &signature).is_ok());
    if verified {
        Ok(())
    } else {
        Err(Error::Envelope(
            "the signature of an SNS message does not verify: SNS did not send it, or it was altered".into(),
        ))
    }
}

#[cfg(test)]
mod tests;
