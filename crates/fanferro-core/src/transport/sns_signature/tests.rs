use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use bytes::Bytes;

use super::*;
use crate::backend::HttpFetch;
use crate::backend::memory::MemoryBroker;

/// A self-signed certificate (`openssl req -x509 -newkey rsa:2048`) whose key, thrown away since,
/// signed the canonical strings of [`notification`] and [`confirmation`] below.
const CERTIFICATE: &str = "-----BEGIN CERTIFICATE-----
MIIDLzCCAhegAwIBAgIUIB/oZEvPSHXfU2FTlGlqtw3cfcowDQYJKoZIhvcNAQEL
BQAwJjEkMCIGA1UEAwwbc25zLnVzLXdlc3QtMi5hbWF6b25hd3MuY29tMCAXDTI2
MTIxNTIxNTgzMVoYDzIxMjYxMTIxMjE1ODMxWjAmMSQwIgYDVQQDDBtzbnMudXMt
d2VzdC0yLmFtYXpvbmF3cy5jb20wggEiMA0GCSqGSIb3DQEBAQUAA4IBDwAwggEK
AoIBAQDW44tKlj51QL2D/5mSsGDW2sMv023Gz2z8JVE8iItp7tX/hBNidttrcuOg
5dL/nSWpbMOa5IimyVSR7qYojw3r4erLNL+j1npH14rBB4tO3F02wH1d+p+QcOgP
BC4QdkyLWg2sGDaNFt4PINPBh2XsTjgxQmjOSDWme2wOUQnOu8x+G/qRWg/jHeQ9
N7JTpDpOgaABoq6jzD1HTGRu4HeZLNugw2jhq06uHm72DWGtHMDUAeb5SI1tCajW
WTZpHYVeuJarg9VpB71P2sbO71tTBMkVRlP82hBd0OOgYxg7Q8JlbajgMgv/zbtH
+EUbCQf2ag6ZgwR3NoFb2jmSdt13AgMBAAGjUzBRMB0GA1UdDgQWBBSw0cQOcr2/
P6d/2pukv3iG7lk/ATAfBgNVHSMEGDAWgBSw0cQOcr2/P6d/2pukv3iG7lk/ATAP
BgNVHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUAA4IBAQAzsPd5uWMik8WIWxMa
5K9Vw3Q31iPYjrQODCxn+fjyJccowhzn6V34nE1ANcNzuHisxgwOVSxmhiZxP9GS
dPTKLyB9OeEeAfeqrzdxltB21Dmza06oCMr2TSllE5lKSUb3HID0b57dNM5KioNz
CQex6G1bWl4ja2HMU/Z3+EgY3KCDKXLy+2IXTW7BIogzP5UYZzKtW0vWfO8xIp8h
IKUlBnUgFzC7yJr4F7H9xfIry3rpTvKiDdHa8TBBN6Axhe9Djt/LeVXy1yvlSG7E
L0brqoF/vJ1SEtKftJcg8vrq7i8rrlR7aNf0Ryd6KCyXbJcop3MSsB4NYMUEKZ9w
/O6r
-----END CERTIFICATE-----
";
const NOTIFICATION_SHA1: &str = "VEdRGP6rqDcQlbouG6/An6MDFT1zdzx2IrGlXb28YVACfRtsRgRCpUNPR511WS/8RADUPJejzvmeXWaoGkqMKfxnTjqI6XHH513Lw86QKwnZsBUziBukzeeMogwnYHKNDzhSj7FzG7uhVxFO3Z/04zTSAn9I5pDEmiWDcYQ96shPbnpppDGgDryGmr0ThF2hEmwK+os64bwbBAt4ttqDT5R/kd8exXN7FBrclDHECqoT1KqBQA8wR9b9gOJY0GIBzkchIYDU9JHAXU1QhX/LHOgNy7EtXPsdQCRJx9c0vyzBGnyTblA6wcnz3pDhmge1FArOLHyuC3qyP+fNM47JUg==";
const NOTIFICATION_SHA256: &str = "D8OTwA05apIj0tpSkLmYcLliarUb+nDZngubL2ndwNRjM8SbY8UmFG3ClEeZjhWIuHJrsCbsAaQU9iPr4UPAcYnIt+G7fepTtTf1jVrgKZDrpFPy3Yinj7Yws2llamWIG94hS9aO0pdQQrD2EtbBpI5wxhx5ofZFanBLJoxyoTvKGUPRTaAVmN1m6QqU2vao0tN9TRjVnuaEHZbYvUxmqftjZo9kIbEHa4h0wBMVEtFw4H4dtip6Rdb1IIMpLgVSDxMnAJLsUWo9uyqQQGrpQzawlksfrmXko1JJzTQ7zRqhPqlqCMVCNFpbnYExXS/2NFPe3q7RnRErMd96MXSMAQ==";
const CONFIRMATION_SHA1: &str = "iVnIn1m2rSfIGZwG9T1VPN4nr7EPkbTnXvwmMRzOP4qc3i8jXjgE/XLlSwCrWSOqQ5b0Mde/A9yEULfuiNQIqctyeO12Co6J5T8lAaX8nH2If22pPZbZW02i5ZCUMY4jEeH2nimF3vk0a1lh0b4G2UCWKqYmUj5YA6l918xEGlSItBBAGrIAskkhAHz2YOYHFlCjrlQQ5VTcrCCzz0dyDU3o0rv5O+ce4A5iPWX3veuCVL0kTnytE/TIzV2YNlqC245q7+Hy2ly8K4YUG2Td07rjRXZ0cNP2hbOO7Q1QpQXtbCU7BH1SvwmOHG5QukWshlfQ7AEp2YH3iViCBtIPwQ==";
const CONFIRMATION_SHA256: &str = "LUSsmthNG5GoyCci4mFlEENvLY4IKPAaTx0gYeH/0vTnUv6J2Q2rWgSq5nFivrkvGLMqyvltB9PJtr9LTJ2rcaTeB/jxnbvA7BlPFdwhHuZ26Qh1rSfovl/DziZdIyq7Hs4n9LWSJvbHvUzGFtHRZhpb7FKj5QlRWjTtPErAh2d0s0GasmYDweGupSQIgii0a0aQ+ERqNqEBbGxE5jdKdPdIdnNJu1AjSWsrB7lmBR+NvcI52fJZ+OstVbSPI0lKLZ7qtrukS2xPF89hfOSFIuF8uzyCsur1W51GHJQypSSECzQcKlUJIN0VmMhl9M0MGPqGrh5RIC0gd7qChnb2jA==";
const CERT_URL: &str =
    "https://sns.us-west-2.amazonaws.com/SimpleNotificationService-f3ecfb7224c7233fe7bb5f59f96de52f.pem";
const TOPIC: &str = "arn:aws:sns:us-west-2:123456789012:MyTopic";

fn notification(version: &str, signature: &str) -> SignedDocument {
    SignedDocument {
        kind: "Notification".into(),
        message: Some("Hello from SNS".into()),
        message_id: "22b80b92-fdea-4c2c-8f9d-bdfb0c7bf324".into(),
        subject: Some("My First Message".into()),
        timestamp: Some("2012-05-02T00:54:06.655Z".into()),
        topic_arn: TOPIC.into(),
        signature_version: Some(version.into()),
        signature: Some(signature.into()),
        signing_cert_url: Some(CERT_URL.into()),
        ..SignedDocument::default()
    }
}

fn confirmation(version: &str, signature: &str) -> SignedDocument {
    SignedDocument {
        kind: "SubscriptionConfirmation".into(),
        message: Some(format!("You have chosen to subscribe to the topic {TOPIC}.")),
        message_id: "165545c9-2a5c-472c-8df2-7ff2be2b3b1b".into(),
        subscribe_url: Some(format!(
            "https://sns.us-west-2.amazonaws.com/?Action=ConfirmSubscription&TopicArn={TOPIC}&Token=2336412f37"
        )),
        timestamp: Some("2012-04-26T20:45:04.751Z".into()),
        token: Some("2336412f37".into()),
        topic_arn: TOPIC.into(),
        signature_version: Some(version.into()),
        signature: Some(signature.into()),
        signing_cert_url: Some(CERT_URL.into()),
        ..SignedDocument::default()
    }
}

/// Serves [`CERTIFICATE`] at [`CERT_URL`], counting the fetches.
#[derive(Debug, Default)]
struct Certificates(AtomicUsize);

#[async_trait]
impl HttpFetch for Certificates {
    async fn get(&self, url: &str, _max_bytes: usize) -> crate::error::Result<Bytes> {
        self.0.fetch_add(1, Ordering::SeqCst);
        if url == CERT_URL {
            Ok(Bytes::from_static(CERTIFICATE.as_bytes()))
        } else {
            Err(Error::Http("HTTP 404".into()))
        }
    }
}

fn backend() -> (Backend, Arc<Certificates>) {
    let mut backend = MemoryBroker::new("us-west-2", "123456789012").backend();
    let certificates = Arc::new(Certificates::default());
    backend.http = certificates.clone();
    (backend, certificates)
}

#[test]
fn canonical_strings_follow_sns() {
    let document = notification("1", "");
    assert_eq!(
        document.canonical_strings(),
        [concat!(
            "Message\nHello from SNS\nMessageId\n22b80b92-fdea-4c2c-8f9d-bdfb0c7bf324\nSubject\nMy First Message\n",
            "Timestamp\n2012-05-02T00:54:06.655Z\nTopicArn\narn:aws:sns:us-west-2:123456789012:MyTopic\nType\nNotification\n"
        )]
    );
    let without_subject = SignedDocument { subject: None, ..notification("1", "") };
    assert!(!without_subject.canonical_strings()[0].contains("Subject"));
    let fifo = SignedDocument { sequence_number: Some("1000".into()), ..notification("1", "") };
    let strings = fifo.canonical_strings();
    assert_eq!(strings.len(), 2);
    assert!(strings[1].contains("MessageId\n22b80b92-fdea-4c2c-8f9d-bdfb0c7bf324\nSequenceNumber\n1000\nSubject\n"));
    let strings = confirmation("1", "").canonical_strings();
    assert!(strings[0].starts_with("Message\nYou have chosen"));
    assert!(strings[0].contains("\nSubscribeURL\nhttps://"));
    assert!(strings[0].ends_with(
        "Token\n2336412f37\nTopicArn\narn:aws:sns:us-west-2:123456789012:MyTopic\nType\nSubscriptionConfirmation\n"
    ));
}

#[tokio::test]
async fn signatures_of_both_versions_verify() {
    let (backend, certificates) = backend();
    let cache = CertificateCache::default();
    for document in [
        notification("1", NOTIFICATION_SHA1),
        notification("2", NOTIFICATION_SHA256),
        confirmation("1", CONFIRMATION_SHA1),
        confirmation("2", CONFIRMATION_SHA256),
        // SignatureVersion 1 is the default.
        SignedDocument { signature_version: None, ..notification("1", NOTIFICATION_SHA1) },
    ] {
        verify(&backend, &cache, &document).await.unwrap();
    }
    assert_eq!(certificates.0.load(Ordering::SeqCst), 1, "the certificate is fetched once");
}

#[tokio::test]
async fn altered_and_unsigned_messages_fail() {
    let (backend, _) = backend();
    let cache = CertificateCache::default();
    let failure = |document: SignedDocument| {
        let (backend, cache) = (&backend, &cache);
        async move { verify(backend, cache, &document).await.unwrap_err().to_string() }
    };
    let altered =
        SignedDocument { message: Some("Hello from someone else".into()), ..notification("1", NOTIFICATION_SHA1) };
    assert!(failure(altered).await.contains("does not verify"));
    let other_topic = SignedDocument {
        topic_arn: "arn:aws:sns:us-west-2:123456789012:Admin".into(),
        ..notification("1", NOTIFICATION_SHA1)
    };
    assert!(failure(other_topic).await.contains("does not verify"));
    // The version says which hash was signed.
    assert!(failure(notification("2", NOTIFICATION_SHA1)).await.contains("does not verify"));
    assert!(failure(notification("3", NOTIFICATION_SHA1)).await.contains("SignatureVersion other than 1 and 2"));
    assert!(failure(notification("1", "not base64!")).await.contains("not base64"));
    assert!(failure(SignedDocument { signature: None, ..notification("1", "") }).await.contains("not signed"));
    assert!(failure(SignedDocument { signing_cert_url: None, ..notification("1", "") }).await.contains("not signed"));
    // A certificate URL on the SNS endpoint that serves none.
    let missing = SignedDocument {
        signing_cert_url: Some("https://sns.us-west-2.amazonaws.com/SimpleNotificationService-forged.pem".into()),
        ..notification("1", NOTIFICATION_SHA1)
    };
    assert!(failure(missing).await.contains("cannot fetch the signing certificate"));
}

#[test]
fn signing_certificates_come_only_from_the_sns_endpoint_of_the_topic_region() {
    let check = |url: &str, topic: &str| check_signing_cert_url(url, topic).map_err(|err| err.to_string());
    check(CERT_URL, TOPIC).unwrap();
    check("https://sns.cn-north-1.amazonaws.com.cn/SimpleNotificationService-a.pem", "arn:aws-cn:sns:cn-north-1:1:t")
        .unwrap();
    check(
        "https://sns.us-gov-west-1.amazonaws.com/SimpleNotificationService-a.pem",
        "arn:aws-us-gov:sns:us-gov-west-1:1:t",
    )
    .unwrap();
    check("https://sns.us-west-2.amazonaws.com:443/SimpleNotificationService-a.pem", TOPIC).unwrap();
    for url in [
        "http://sns.us-west-2.amazonaws.com/SimpleNotificationService-a.pem",
        "https://sns.us-east-1.amazonaws.com/SimpleNotificationService-a.pem",
        "https://sns.us-west-2.amazonaws.com.evil.example/SimpleNotificationService-a.pem",
        "https://evil.example/sns.us-west-2.amazonaws.com/a.pem",
        "https://sqs.us-west-2.amazonaws.com/a.pem",
        "https://user@sns.us-west-2.amazonaws.com/a.pem",
        "https://sns.us-west-2.amazonaws.com:8443/a.pem",
        "https://sns.us-west-2.amazonaws.com/a.pem?x=1",
        "https://sns.us-west-2.amazonaws.com/?Action=Unsubscribe",
        "https://169.254.169.254/latest/meta-data/a.pem",
        "not a url",
    ] {
        assert!(check(url, TOPIC).unwrap_err().contains("untrusted SigningCertURL"), "{url}");
    }
    assert!(check(CERT_URL, "arn:aws:sns:us-west-2.evil:1:t").is_err(), "a region that is not a DNS label");
    assert!(check(CERT_URL, "not an arn").is_err());
}

/// Fails the first fetch as the network would, then serves [`CERTIFICATE`].
#[derive(Debug, Default)]
struct FlakyCertificates(AtomicUsize);

#[async_trait]
impl HttpFetch for FlakyCertificates {
    async fn get(&self, _url: &str, _max_bytes: usize) -> crate::error::Result<Bytes> {
        if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
            Err(Error::Http("connection reset".into()))
        } else {
            Ok(Bytes::from_static(CERTIFICATE.as_bytes()))
        }
    }
}

#[tokio::test]
async fn certificates_that_cannot_be_fetched_for_now_fail_retryably() {
    let mut backend = MemoryBroker::new("us-west-2", "123456789012").backend();
    backend.http = Arc::new(FlakyCertificates::default());
    let cache = CertificateCache::default();
    let document = notification("2", NOTIFICATION_SHA256);
    let error = verify(&backend, &cache, &document).await.unwrap_err();
    assert!(error.is_retryable(), "{error}");
    verify(&backend, &cache, &document).await.expect("verifies once the certificate is fetched");
}
