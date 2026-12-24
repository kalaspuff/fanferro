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

#[test]
fn the_endpoint_of_a_region_is_that_of_its_partition() {
    let served =
        |host: &str, region: &str| is_served_in(&format!("https://{host}/SimpleNotificationService-1.pem"), region);
    assert!(served("sns.eu-west-1.amazonaws.com", "eu-west-1"));
    assert!(served("sns.cn-north-1.amazonaws.com.cn", "cn-north-1"));
    assert!(served("sns.eusc-de-east-1.amazonaws.eu", "eusc-de-east-1"));
    assert!(!served("sns.eu-west-1.amazonaws.com", "eu-west-2"));
    assert!(!served("sns.cn-north-1.amazonaws.com", "cn-north-1"));
    assert!(!served("sns.eu-west-1.amazonaws.com:8443", "eu-west-1"));
    assert!(!is_served_in("", "eu-west-1"));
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
        verify(&backend, &cache, &document, None).await.unwrap();
    }
    assert_eq!(certificates.0.load(Ordering::SeqCst), 1, "the certificate is fetched once");
}

#[tokio::test]
async fn altered_and_unsigned_messages_fail() {
    let (backend, _) = backend();
    let cache = CertificateCache::default();
    let failure = |document: SignedDocument| {
        let (backend, cache) = (&backend, &cache);
        async move { verify(backend, cache, &document, None).await.unwrap_err().to_string() }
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
        "https://sns.us-west-2.amazonaws.com/SimpleNotificationService-a.txt",
        "https://sns.us-west-2.amazonaws.com/",
        "https://sns.us-west-2.amazonaws.com/SimpleNotificationService-a.pem#x",
        "https://169.254.169.254/latest/meta-data/a.pem",
        &format!("https://sns.us-west-2.amazonaws.com/{}.pem", "a".repeat(1100)),
        "not a url",
    ] {
        assert!(check(url, TOPIC).unwrap_err().contains("untrusted SigningCertURL"), "{url}");
    }
    // What an emulator's messages hold: the error names the option.
    let emulated = check("http://localhost:4566/cert.pem", TOPIC).unwrap_err();
    assert!(emulated.contains("verify_sns_signatures=False"), "{emulated}");
    assert!(check(CERT_URL, "arn:aws:sns:us-west-2.evil:1:t").is_err(), "a region that is not a DNS label");
    // Not even on the endpoint its region names: a region that is not a DNS label is no region.
    let evil = check("https://sns.us-west-2.evil.amazonaws.com/a.pem", "arn:aws:sns:us-west-2.evil:1:t").unwrap_err();
    assert!(evil.contains("its TopicArn is not the ARN of an SNS topic"), "{evil}");
    for (region, url) in [
        ("EU-WEST-1", "https://sns.EU-WEST-1.amazonaws.com/a.pem"),
        ("eu_west_1", "https://sns.eu_west_1.amazonaws.com/a.pem"),
    ] {
        let error = check(url, &format!("arn:aws:sns:{region}:1:t")).unwrap_err();
        assert!(error.contains("the SNS endpoint of the topic's region"), "{region}: {error}");
    }
    for topic in
        ["not an arn", "arn:aws:sqs:us-west-2:1:t", "arn:aws:sns:us-west-2:1:t:id", "arn:aws:sns:us-west-2:1:t\nx"]
    {
        let error = check(CERT_URL, topic).unwrap_err();
        assert!(error.contains("its TopicArn is not the ARN of an SNS topic"), "{topic}: {error}");
    }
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
    let error = verify(&backend, &cache, &document, None).await.unwrap_err();
    assert!(error.is_retryable(), "{error}");
    verify(&backend, &cache, &document, None).await.expect("verifies once the certificate is fetched");
}

/// Serves one certificate (PEM) at every URL.
#[derive(Debug)]
struct Serves(&'static str);

#[async_trait]
impl HttpFetch for Serves {
    async fn get(&self, _url: &str, _max_bytes: usize) -> crate::error::Result<Bytes> {
        Ok(Bytes::from_static(self.0.as_bytes()))
    }
}

/// Self-signed certificates (`openssl req -x509`) of keys SNS does not sign with.
const EC_CERTIFICATE: &str = "-----BEGIN CERTIFICATE-----
MIIBojCCAUmgAwIBAgIUQvHAa34HYOeDYJesA5/IoX3F8PUwCgYIKoZIzj0EAwIw
JjEkMCIGA1UEAwwbc25zLnVzLXdlc3QtMi5hbWF6b25hd3MuY29tMCAXDTI2MTIx
NjAxMTk0N1oYDzIxMjYxMTIyMDExOTQ3WjAmMSQwIgYDVQQDDBtzbnMudXMtd2Vz
dC0yLmFtYXpvbmF3cy5jb20wWTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAARV/CwG
5sMpbbg4LzIMrYUuZIinIQtiYSBxhTctArfSlw3Gnh3FJ3HxznN4E1RrOJ1brj7a
7h2H5elBUs1HWj5to1MwUTAdBgNVHQ4EFgQUutO7bsK7UHzLJpHezy3KGLQP+C0w
HwYDVR0jBBgwFoAUutO7bsK7UHzLJpHezy3KGLQP+C0wDwYDVR0TAQH/BAUwAwEB
/zAKBggqhkjOPQQDAgNHADBEAiBfpEH6NNa63h0CWLV5l2In7BO6unr2280SBVcd
hNLe1QIgSSLqpuCcLKKlocAEYRelkjX+WrWWg66fdPuf5wBubt4=
-----END CERTIFICATE-----
";
const RSA_PSS_CERTIFICATE: &str = "-----BEGIN CERTIFICATE-----
MIIDlTCCAkmgAwIBAgIUEv2POxFwGI9l7oGJhJ+BFKKeHGwwQQYJKoZIhvcNAQEK
MDSgDzANBglghkgBZQMEAgEFAKEcMBoGCSqGSIb3DQEBCDANBglghkgBZQMEAgEF
AKIDAgEgMCYxJDAiBgNVBAMMG3Nucy51cy13ZXN0LTIuYW1hem9uYXdzLmNvbTAg
Fw0yNjEyMTYwMTE5NDdaGA8yMTI2MTEyMjAxMTk0N1owJjEkMCIGA1UEAwwbc25z
LnVzLXdlc3QtMi5hbWF6b25hd3MuY29tMIIBIDALBgkqhkiG9w0BAQoDggEPADCC
AQoCggEBAMMvCAEP4BxrHw/+oNWqKcckTKaEm6idK9FMZ7BvZyHcTv16LOHbyTU/
mKxxdWr4VaVaFWGWWkBW0qMDTF4dNbT0MFf+9xlEtjPXlD88zlv+jgr2bPjLItUn
c2DuFkqoqeF1ArcrzV8rHox+TDzdB9Zn8jveHAzvmW1WGqLq41z+vY9FsAJLVMX7
sq+c0yLge5qF6GfrA0/eKAyBYe1qFenyIVcV4ptEkU7c5TDjH4QG39cy7RX6dBoz
88o4bowVW8B1Nmr72Nv/7c2NrQLY0wVHZtUowryfkuDgJGVRRU4FtpmgnpON/lMs
r4M/6ab9pcneEjvBc3jD1XP/+pc+wwsCAwEAAaNTMFEwHQYDVR0OBBYEFF7HIOjV
dOMdO0ED197vpByS9BItMB8GA1UdIwQYMBaAFF7HIOjVdOMdO0ED197vpByS9BIt
MA8GA1UdEwEB/wQFMAMBAf8wQQYJKoZIhvcNAQEKMDSgDzANBglghkgBZQMEAgEF
AKEcMBoGCSqGSIb3DQEBCDANBglghkgBZQMEAgEFAKIDAgEgA4IBAQCDH0kf5vWo
cLoPgatHLJYcbnCpuu2pGHz1CEeSbFkcRFP+HCzGoZHULX+tPY3xXoWrOjJEyXUb
PxzuLKGsSx30UpCJeNlbICe+rPEuniB34NGp8SSAa16uwag1T/DD64KEXttS+h3C
qckkg7IFOLTRP3/SjI4nLljx6hi81d+O9ZTvbkqIOIehZzugrg0VnkLf+imgicZ1
DAzA3DS/7yj6+7Bgg/Kl71EPF9xj5sud7R03/TuzrR9g7Adu5GWBzosIipBur4pC
a3fUFGlUPjx6LA3mfMSSWhBZv82jpMh7StV1OiWnkEssu5fkZD1yTXihK4MMxkye
qm8s1Ct9uxlN
-----END CERTIFICATE-----
";
const RSA_1024_CERTIFICATE: &str = "-----BEGIN CERTIFICATE-----
MIICKjCCAZOgAwIBAgIUcBEBXQNWN/WZI96OLOkdMdrFFwYwDQYJKoZIhvcNAQEL
BQAwJjEkMCIGA1UEAwwbc25zLnVzLXdlc3QtMi5hbWF6b25hd3MuY29tMCAXDTI2
MTIxNjAxMTk0N1oYDzIxMjYxMTIyMDExOTQ3WjAmMSQwIgYDVQQDDBtzbnMudXMt
d2VzdC0yLmFtYXpvbmF3cy5jb20wgZ8wDQYJKoZIhvcNAQEBBQADgY0AMIGJAoGB
AMFcTUfLfLYhdVdl1hSDNrM9TP7GKQuHrYodhdmjeCOgxNgZpAKeH5bPh0nUv5iZ
IdW5IxXERgHrwLPaFxeGqWgPnnTCoJNAprYv6zPqmV5z0Z4CwL4Hv0X8ReHRbBOo
8Qno8/+Aw7rOcY5J50OEro6ImhDC4L5obKbwd1A2bTDzAgMBAAGjUzBRMB0GA1Ud
DgQWBBTR5cnYlWKs/MHtcO8lhLnYhqnWjjAfBgNVHSMEGDAWgBTR5cnYlWKs/MHt
cO8lhLnYhqnWjjAPBgNVHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUAA4GBADYj
dShEHCjULPaxEoEVktklFu1ujUJpRlT0s2JY38ECK03RpvBAKOP/UEvq62iWAi2i
SPEAVan1LkJubVNzjx9iI2n6vLgRI093Kjcq3FMuYLiq/kxLX4tenuvP76SLZZpj
VGKKjdqWv6IGjr8uhnltQK1BE20vT87iQXNwLTXr
-----END CERTIFICATE-----
";

#[tokio::test]
async fn certificates_of_other_keys_than_rsa_of_2048_bits_or_more_fail() {
    let document = notification("1", NOTIFICATION_SHA1);
    for (certificate, expected) in [
        (EC_CERTIFICATE, "its key is not an RSA key"),
        (RSA_PSS_CERTIFICATE, "its key is not an RSA key"),
        (RSA_1024_CERTIFICATE, "does not verify"),
        ("-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n", "invalid SNS signing certificate"),
        ("no PEM", "not a PEM certificate"),
    ] {
        let mut backend = MemoryBroker::new("us-west-2", "123456789012").backend();
        backend.http = Arc::new(Serves(certificate));
        let error = verify(&backend, &CertificateCache::default(), &document, None).await.unwrap_err();
        assert!(!error.is_retryable(), "{error}");
        assert!(error.to_string().contains(expected), "{expected}: {error}");
    }
}

#[test]
fn der_elements_are_read_within_their_input() {
    assert_eq!(der_element(&[0x30, 0x01, 0xff]), Some((0x30, &[0xff][..])));
    assert_eq!(der_element(&[0x30, 0x81, 0x01, 0xff]), Some((0x30, &[0xff][..])));
    for truncated in
        [&[][..], &[0x30], &[0x30, 0x02, 0xff], &[0x30, 0x82, 0x01], &[0x30, 0x80], &[0x30, 0x85, 1, 1, 1, 1, 1]]
    {
        assert_eq!(der_element(truncated), None, "{truncated:?}");
    }
    assert!(!is_rsa_encryption(&[0x30, 0x00]));
}

#[test]
fn der_lengths_of_one_to_four_bytes_are_read() {
    let contents = [0xab; 300];
    let element = |length: &[u8]| [&[0x30], length, &contents[..]].concat();
    // Long-form lengths, big-endian (a 2048-bit key's SubjectPublicKeyInfo has 0x82 0x01 0x22).
    for (length, expected) in [
        (&[0x82, 0x01, 0x00][..], 256),
        (&[0x82, 0x01, 0x22], 290),
        (&[0x81, 0x80], 128),
        (&[0x81, 0x00], 0),
        (&[0x84, 0x00, 0x00, 0x01, 0x00], 256),
    ] {
        let input = element(length);
        assert_eq!(der_element(&input), Some((0x30, &contents[..expected])), "{length:x?}");
    }
    // A length whose bytes end the input.
    assert_eq!(der_element(&[0x30, 0x81, 0x00]), Some((0x30, &[][..])));
    // 0x80 (an indefinite length, which DER does not have) and lengths of more than four bytes are
    // refused, even with the input to read.
    for length in [&[0x80][..], &[0x85, 0x00, 0x00, 0x00, 0x00, 0x01]] {
        assert_eq!(der_element(&element(length)), None, "{length:x?}");
    }
}

#[test]
fn the_certificate_cache_is_cleared_when_full() {
    let key = Arc::new(SigningKey::from_pem(CERTIFICATE.as_bytes()).unwrap());
    let cache = CertificateCache::default();
    let url = |i: usize| format!("https://sns.us-west-2.amazonaws.com/{i}.pem");
    for i in 0..MAX_CACHED_CERTIFICATES {
        cache.insert(&url(i), key.clone());
    }
    assert_eq!(cache.keys.lock().len(), MAX_CACHED_CERTIFICATES);
    assert!((0..MAX_CACHED_CERTIFICATES).all(|i| cache.get(&url(i)).is_some()));
    cache.insert(&url(MAX_CACHED_CERTIFICATES), key);
    assert_eq!(cache.keys.lock().len(), 1);
    assert!(cache.get(&url(MAX_CACHED_CERTIFICATES)).is_some());
}

/// Serves a certificate (PEM) at every URL, failing as the HTTP client does when it is larger than
/// the caller takes.
#[derive(Debug)]
struct Limited(String);

#[async_trait]
impl HttpFetch for Limited {
    async fn get(&self, _url: &str, max_bytes: usize) -> crate::error::Result<Bytes> {
        if self.0.len() > max_bytes {
            return Err(Error::Http(format!("the body exceeds {max_bytes} bytes")));
        }
        Ok(Bytes::from(self.0.clone()))
    }
}

#[tokio::test]
async fn signing_certificates_of_up_to_64_kib_are_fetched() {
    let document = notification("1", NOTIFICATION_SHA1);
    // PEM text outside the certificate's lines is skipped.
    let padded = |size: usize| format!("{}\n{CERTIFICATE}", "x".repeat(size - CERTIFICATE.len() - 1));
    let mut backend = MemoryBroker::new("us-west-2", "123456789012").backend();
    backend.http = Arc::new(Limited(padded(64 * 1024)));
    verify(&backend, &CertificateCache::default(), &document, None).await.unwrap();
    backend.http = Arc::new(Limited(padded(64 * 1024 + 1)));
    let error = verify(&backend, &CertificateCache::default(), &document, None).await.unwrap_err();
    assert!(error.to_string().contains("cannot fetch the signing certificate"), "{error}");
}

/// How long a verification takes, with the certificate cached (about 25 µs for a 2048-bit key
/// on a 2026 laptop or CI runner, nearly all of it RSA): `cargo test -p fanferro-core --profile
/// editable --lib verification_cost -- --ignored --nocapture`.
#[tokio::test]
#[ignore = "a measurement, not a test"]
async fn verification_cost() {
    let (backend, _) = backend();
    let cache = CertificateCache::default();
    for document in [notification("1", NOTIFICATION_SHA1), notification("2", NOTIFICATION_SHA256)] {
        verify(&backend, &cache, &document, None).await.unwrap();
        let rounds = 20_000;
        let start = std::time::Instant::now();
        for _ in 0..rounds {
            verify(&backend, &cache, &document, None).await.unwrap();
        }
        let version = document.signature_version.unwrap_or_default();
        eprintln!("SignatureVersion {version}: {:.1} µs", start.elapsed().as_secs_f64() * 1e6 / f64::from(rounds));
    }
}

#[test]
fn only_notifications_of_fifo_topics_may_lack_a_signature() {
    let arn = "arn:aws:sns:us-east-1:123456789012:orders.fifo";
    let unsigned = |topic_arn: &str| SignedDocument {
        kind: "Notification".into(),
        message: Some("m".into()),
        message_id: "1".into(),
        topic_arn: topic_arn.into(),
        ..SignedDocument::default()
    };
    assert!(unsigned(arn).is_unsigned_fifo_notification());
    assert!(unsigned("arn:aws-cn:sns:cn-north-1:123456789012:a_b-C.fifo").is_unsigned_fifo_notification());
    for other in [
        "arn:aws:sns:us-east-1:123456789012:orders",
        "arn:aws:sns:us-east-1:123456789012:.fifo",
        "arn:aws:sns:us-east-1:123456789012:orders.FIFO",
        "arn:aws:sns:us-east-1:123456789012:orders.fifo ",
        "arn:aws:sns:us-east-1:123456789012:orders:x.fifo",
        "arn:aws:sns:us-east-1:123456789012:orders/x.fifo",
        "arn:aws:sns:us-east-1:123456789012:orders.fifo:8a21d249-4329-4871-acc6-7be709c6ea7f",
        "arn:aws:sns:us-east-1::orders.fifo",
        "arn:aws:sns:us-east-1:1\n2:orders.fifo",
        "arn:aws:sqs:us-east-1:123456789012:orders.fifo",
        "orders.fifo",
    ] {
        assert!(!unsigned(other).is_unsigned_fifo_notification(), "{other}");
    }
    // What has a part of a signature must verify, and confirmations are signed.
    for document in [
        SignedDocument { signature: Some(String::new()), ..unsigned(arn) },
        SignedDocument { signature_version: Some("1".into()), ..unsigned(arn) },
        SignedDocument { signing_cert_url: Some("https://x".into()), ..unsigned(arn) },
        SignedDocument { kind: "SubscriptionConfirmation".into(), ..unsigned(arn) },
        SignedDocument { kind: "UnsubscribeConfirmation".into(), ..unsigned(arn) },
    ] {
        assert!(!document.is_unsigned_fifo_notification(), "{document:?}");
    }
}
