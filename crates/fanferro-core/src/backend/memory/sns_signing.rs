//! Signing the SNS documents the in-memory broker delivers, as SNS does, so that consumers verify
//! them as they would on AWS.
//!
//! The key is generated once per process (an RSA key of 2048 bits) with a self-signed certificate,
//! which the broker's HTTP client serves at the `SigningCertURL` it writes: an `https://` URL on the
//! SNS endpoint of the topic's region, which only the broker resolves. Documents are signed with
//! SHA256withRSA (`SignatureVersion` 2): SNS signs with SHA1withRSA (1) unless a topic sets its
//! `SignatureVersion` attribute to 2, but no SHA1 signing is at hand (docs/parity S12).

use std::sync::{Arc, OnceLock};

use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::rsa::{KeyPair, KeySize};
use aws_lc_rs::signature::{KeyPair as _, RSA_PKCS1_SHA256};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use parking_lot::Mutex;
use serde_json::Value;

use crate::fork;
use crate::transport::sns_signature::SignedDocument;
use crate::types::arn::{Arn, dns_suffix};

/// The path of the broker's signing certificate on the SNS endpoints.
const CERTIFICATE_PATH: &str = "/SimpleNotificationService-fanferro-memory-broker.pem";

struct Signer {
    key: KeyPair,
    certificate_pem: String,
}

/// The signer of a broker: the brokers of a process share one, whose key the first signature makes.
#[derive(Clone)]
pub(super) struct Signing(Arc<OnceLock<Signer>>);

impl std::fmt::Debug for Signing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Signing")
    }
}

impl Signing {
    /// The signer of this process. A child made by `fork()` has one of its own: a runtime thread of
    /// the parent may have been making the key, which nobody would finish in the child.
    pub(super) fn of_process() -> Self {
        // Not taken to sign: only where brokers are created, on threads that call `fork()` or keep
        // it waiting (attached to the interpreter), so no child finds it locked.
        static SIGNING: Mutex<Option<(u32, Signing)>> = Mutex::new(None);
        let pid = std::process::id();
        let mut signing = SIGNING.lock();
        match &*signing {
            Some((of, shared)) if *of == pid => shared.clone(),
            _ => {
                let own = Self(Arc::default());
                *signing = Some((pid, own.clone()));
                own
            }
        }
    }

    fn signer(&self) -> &Signer {
        self.0.get_or_init(|| {
            let (key, certificate) = fork::drawing(|| {
                let key = KeyPair::generate(KeySize::Rsa2048).expect("generating an RSA key");
                let certificate = self_signed_certificate(&key);
                (key, certificate)
            });
            let encoded = BASE64.encode(certificate);
            let mut certificate_pem = String::from("-----BEGIN CERTIFICATE-----\n");
            for line in encoded.as_bytes().chunks(64) {
                certificate_pem.push_str(std::str::from_utf8(line).unwrap_or_default());
                certificate_pem.push('\n');
            }
            certificate_pem.push_str("-----END CERTIFICATE-----\n");
            Signer { key, certificate_pem }
        })
    }

    /// The signing certificate (PEM) if `url` is where the broker serves it.
    pub(super) fn certificate_at(&self, url: &str) -> Option<Bytes> {
        let rest = url.strip_prefix("https://sns.")?;
        let (_, path) = rest.split_once('/')?;
        (format!("/{path}") == CERTIFICATE_PATH)
            .then(|| Bytes::copy_from_slice(self.signer().certificate_pem.as_bytes()))
    }
}

/// What signing an SNS document adds to it: `SignatureVersion`, `Signature` and `SigningCertURL`.
#[derive(Clone, Debug)]
pub(super) struct Signature {
    signature: String,
    signing_cert_url: String,
}

impl Signature {
    /// Signs `fields` (SHA256withRSA, about a millisecond: callers sign outside the broker's lock
    /// where they can, and once for every document with the same signed fields).
    pub(super) fn of(fields: &SignedDocument, signing: &Signing) -> Self {
        let signer = signing.signer();
        let mut signature = vec![0; signer.key.public_modulus_len()];
        let canonical = fields.canonical_strings().swap_remove(0);
        // Blinding draws random bytes.
        fork::drawing(|| {
            signer.key.sign(&RSA_PKCS1_SHA256, &SystemRandom::new(), canonical.as_bytes(), &mut signature)
        })
        .expect("signing with RSA");
        let host = match Arn::parse(&fields.topic_arn) {
            Ok(arn) => format!("sns.{}.{}", arn.region, dns_suffix(&arn.partition)),
            Err(_) => "sns.us-east-1.amazonaws.com".into(),
        };
        Self { signature: BASE64.encode(signature), signing_cert_url: format!("https://{host}{CERTIFICATE_PATH}") }
    }

    /// Adds the signature to `document`.
    pub(super) fn add_to(&self, document: &mut Value) {
        document["SignatureVersion"] = Value::from("2");
        document["Signature"] = Value::from(self.signature.as_str());
        document["SigningCertURL"] = Value::from(self.signing_cert_url.as_str());
    }
}

/// Adds `SignatureVersion`, `Signature` and `SigningCertURL` to an SNS document.
pub(super) fn sign(document: &mut Value, signing: &Signing) {
    let text = |name: &str| document.get(name).and_then(Value::as_str).map(str::to_string);
    let fields = SignedDocument {
        kind: text("Type").unwrap_or_default(),
        message: text("Message"),
        message_id: text("MessageId").unwrap_or_default(),
        subject: text("Subject"),
        sequence_number: None,
        subscribe_url: text("SubscribeURL"),
        timestamp: text("Timestamp"),
        token: text("Token"),
        topic_arn: text("TopicArn").unwrap_or_default(),
        ..SignedDocument::default()
    };
    Signature::of(&fields, signing).add_to(document);
}

/// A DER element.
fn der(tag: u8, content: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    let length = content.len();
    if length < 0x80 {
        out.push(length as u8);
    } else {
        let bytes: Vec<u8> = length.to_be_bytes().into_iter().skip_while(|byte| *byte == 0).collect();
        out.push(0x80 | bytes.len() as u8);
        out.extend(bytes);
    }
    out.extend_from_slice(content);
    out
}

/// A minimal X.509 v3 certificate of `key`'s public key, signed by itself.
fn self_signed_certificate(key: &KeyPair) -> Vec<u8> {
    const RSA_ENCRYPTION: &[u8] = &[0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01];
    const SHA256_WITH_RSA: &[u8] = &[0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x0b];
    const COMMON_NAME: &[u8] = &[0x06, 0x03, 0x55, 0x04, 0x03];
    const NULL: &[u8] = &[0x05, 0x00];
    let signature_algorithm = der(0x30, &[SHA256_WITH_RSA, NULL].concat());
    let name = der(0x30, &der(0x31, &der(0x30, &[COMMON_NAME, &der(0x0c, b"fanferro memory broker")].concat())));
    let validity = der(0x30, &[der(0x17, b"250101000000Z"), der(0x18, b"99991231235959Z")].concat());
    let public_key = der(0x03, &[&[0x00], key.public_key().as_ref()].concat());
    let spki = der(0x30, &[der(0x30, &[RSA_ENCRYPTION, NULL].concat()), public_key].concat());
    let tbs = der(
        0x30,
        &[
            der(0xa0, &der(0x02, &[0x02])),
            der(0x02, &[0x01]),
            signature_algorithm.clone(),
            name.clone(),
            validity,
            name,
            spki,
        ]
        .concat(),
    );
    let mut signature = vec![0; key.public_modulus_len()];
    key.sign(&RSA_PKCS1_SHA256, &SystemRandom::new(), &tbs, &mut signature).expect("signing with RSA");
    der(0x30, &[tbs, signature_algorithm, der(0x03, &[&[0x00], signature.as_slice()].concat())].concat())
}
