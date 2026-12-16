//! Verifying the signatures of SNS messages delivered to SQS without raw message delivery.
//!
//! SNS signs every notification and subscription confirmation it sends with the private key of a
//! certificate it serves over HTTPS (`SigningCertURL`). Whoever can send to a queue, or publish to
//! a topic subscribed with raw delivery, can write a document shaped like a notification of any
//! topic: its signature is what tells a real one apart. As the AWS SDKs' message validators do,
//! the certificate is fetched only over HTTPS from the SNS endpoint of the topic's region
//! (`sns.<region>.amazonaws.com`, or the endpoint domain of the region's partition), and the
//! signature is checked over SNS's canonical string: SHA1withRSA for `SignatureVersion` 1, the
//! default, and SHA256withRSA for 2. Certificates are cached per URL.
//!
//! The TLS connection to the SNS endpoint authenticates the certificate, so its chain is not
//! verified again; the message's age is not checked either, since a genuine notification may wait
//! in a queue for its whole retention period.

use std::collections::HashMap;
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use parking_lot::Mutex;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{AlgorithmIdentifier, CertificateDer, InvalidSignature, SignatureVerificationAlgorithm, alg_id};

use crate::backend::Backend;
use crate::error::{Error, Result};
use crate::types::arn::{Arn, dns_suffix};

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
    /// `MessageId`, `SubscribeURL`, `Timestamp`, `Token`, `TopicArn` and `Type`. A notification of a
    /// FIFO topic is checked with and without its `SequenceNumber`, which AWS does not document as
    /// signed or not.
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
}

/// Signing certificates by URL, shared by a client's consumers.
#[derive(Debug, Default)]
pub struct CertificateCache(Mutex<HashMap<String, Arc<CertificateDer<'static>>>>);

impl CertificateCache {
    fn get(&self, url: &str) -> Option<Arc<CertificateDer<'static>>> {
        self.0.lock().get(url).cloned()
    }

    fn insert(&self, url: &str, certificate: Arc<CertificateDer<'static>>) {
        let mut certificates = self.0.lock();
        if certificates.len() >= MAX_CACHED_CERTIFICATES {
            certificates.clear();
        }
        certificates.insert(url.to_string(), certificate);
    }
}

/// Fails unless `url` is an HTTPS URL of a `.pem` file on the SNS endpoint of the region of
/// `topic_arn`, without credentials, a port other than 443 or a query.
pub fn check_signing_cert_url(url: &str, topic_arn: &str) -> Result<()> {
    let invalid = |reason: &str| Err(Error::Envelope(format!("SNS message has an untrusted SigningCertURL: {reason}")));
    let Ok(arn) = Arn::parse(topic_arn) else { return invalid("its TopicArn is not an ARN") };
    let Ok(parsed) = reqwest::Url::parse(url) else { return invalid("not a URL") };
    if parsed.scheme() != "https" {
        return invalid("not HTTPS");
    }
    let region_ok =
        !arn.region.is_empty() && arn.region.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    let expected = format!("sns.{}.{}", arn.region, dns_suffix(&arn.partition));
    if !region_ok || parsed.host_str() != Some(expected.as_str()) {
        return invalid(&format!("not on {expected}, the SNS endpoint of the topic's region"));
    }
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.port().is_some_and(|port| port != 443)
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || !parsed.path().ends_with(".pem")
    {
        return invalid("not the URL of a certificate");
    }
    Ok(())
}

/// Verifies the signature of an SNS document, fetching its signing certificate (once per URL)
/// through `backend`'s HTTP client.
pub async fn verify(backend: &Backend, cache: &CertificateCache, document: &SignedDocument) -> Result<()> {
    let unsigned = || Error::Envelope("SNS message is not signed (no Signature or SigningCertURL)".into());
    let url = document.signing_cert_url.as_deref().ok_or_else(unsigned)?;
    let signature = document.signature.as_deref().ok_or_else(unsigned)?;
    let algorithm: &dyn SignatureVerificationAlgorithm = match document.signature_version.as_deref() {
        None | Some("1") => &RSA_PKCS1_SHA1,
        Some("2") => &RSA_PKCS1_SHA256,
        // Sender-chosen values are left out of errors (they end up in logs).
        Some(_) => return Err(Error::Envelope("SNS message has a SignatureVersion other than 1 and 2".into())),
    };
    let signature = BASE64
        .decode(signature.trim())
        .map_err(|_| Error::Envelope("SNS message has a Signature that is not base64".into()))?;
    check_signing_cert_url(url, &document.topic_arn)?;
    let certificate = match cache.get(url) {
        Some(certificate) => certificate,
        None => {
            let pem = backend.http.get(url, MAX_CERTIFICATE_BYTES).await.map_err(|err| {
                // A network failure, a timeout or an error of the SNS endpoint stays retryable:
                // the consumer releases the message (see `ConsumerEngine::receive_health`) rather
                // than failing it as undecodable.
                if err.is_retryable() {
                    Error::Http(format!("cannot fetch the signing certificate of an SNS message: {err}"))
                } else {
                    Error::Envelope(
                        "the SNS endpoint does not serve the signing certificate an SNS message names (it answered \
                         with an error that is not transient): SNS did not sign the message, or a proxy refuses the request"
                            .into(),
                    )
                }
            })?;
            let certificate = CertificateDer::from_pem_slice(&pem).map_err(|_| {
                Error::Envelope("the signing certificate of an SNS message is not a PEM certificate".into())
            })?;
            // Parsed once here, so that a certificate that cannot be used is not cached.
            webpki::EndEntityCert::try_from(&certificate)
                .map_err(|err| Error::Envelope(format!("invalid SNS signing certificate: {err}")))?;
            let certificate = Arc::new(certificate);
            cache.insert(url, certificate.clone());
            certificate
        }
    };
    let certificate = webpki::EndEntityCert::try_from(&*certificate)
        .map_err(|err| Error::Envelope(format!("invalid SNS signing certificate: {err}")))?;
    let verified = document
        .canonical_strings()
        .iter()
        .any(|canonical| certificate.verify_signature(algorithm, canonical.as_bytes(), &signature).is_ok());
    if verified {
        Ok(())
    } else {
        Err(Error::Envelope(
            "the signature of an SNS message does not verify: SNS did not send it, or it was altered".into(),
        ))
    }
}

/// RSA PKCS#1 v1.5 signatures of SNS (2048 to 8192 bit keys).
#[derive(Debug)]
struct RsaPkcs1 {
    parameters: &'static aws_lc_rs::signature::RsaParameters,
    signature_alg_id: AlgorithmIdentifier,
}

impl SignatureVerificationAlgorithm for RsaPkcs1 {
    fn verify_signature(
        &self,
        public_key: &[u8],
        message: &[u8],
        signature: &[u8],
    ) -> std::result::Result<(), InvalidSignature> {
        aws_lc_rs::signature::UnparsedPublicKey::new(self.parameters, public_key)
            .verify(message, signature)
            .map_err(|_| InvalidSignature)
    }

    fn public_key_alg_id(&self) -> AlgorithmIdentifier {
        alg_id::RSA_ENCRYPTION
    }

    fn signature_alg_id(&self) -> AlgorithmIdentifier {
        self.signature_alg_id
    }
}

/// `sha1WithRSAEncryption` (1.2.840.113549.1.1.5) with NULL parameters, without its SEQUENCE.
const SHA1_WITH_RSA: &[u8] = &[0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x05, 0x05, 0x00];

/// SHA1withRSA (`SignatureVersion` 1).
static RSA_PKCS1_SHA1: RsaPkcs1 = RsaPkcs1 {
    parameters: &aws_lc_rs::signature::RSA_PKCS1_2048_8192_SHA1_FOR_LEGACY_USE_ONLY,
    signature_alg_id: AlgorithmIdentifier::from_slice(SHA1_WITH_RSA),
};

/// SHA256withRSA (`SignatureVersion` 2).
static RSA_PKCS1_SHA256: RsaPkcs1 = RsaPkcs1 {
    parameters: &aws_lc_rs::signature::RSA_PKCS1_2048_8192_SHA256,
    signature_alg_id: alg_id::RSA_PKCS1_SHA256,
};

#[cfg(test)]
mod tests;
