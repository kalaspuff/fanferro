//! Fetching by URL: payloads that a pointer names with a presigned URL, and the certificates that SNS signs with.

use std::time::Duration;

use async_trait::async_trait;
use aws_smithy_types::DateTime;
use aws_smithy_types::date_time::Format;
use bytes::Bytes;
use parking_lot::Mutex;
use time::macros::format_description;
use time::{OffsetDateTime, PrimitiveDateTime};
use tokio::time::Instant;

use super::PayloadBuffer;
use super::errors::classify;
use crate::backend::HttpFetch;
use crate::error::{AwsError, AwsErrorKind, CREDENTIAL_REFUSALS, Error, Result};
use crate::retry::Backoff;

/// The code of the error for a presigned URL that S3 will accept later, since the clock that it was signed by is ahead.
const NOT_YET_VALID: &str = "UrlNotYetValid";

/// How far ahead the clock of who signed a request may be for S3.
const CLOCK_SKEW: time::Duration = time::Duration::minutes(15);

/// How often a URL is asked for: calls of the AWS SDK have five attempts.
const ATTEMPTS: u32 = 5;

/// How long the server may say nothing, before its answer or in the middle of it (as `Timeouts.read`).
const SILENCE: Duration = Duration::from_secs(10);

/// How long connecting may take (as `Timeouts.connect`).
const CONNECT: Duration = Duration::from_millis(3100);

/// How long a URL is asked for again although no attempt got any data: the caller may have another way to the
/// payload, or a deadline of its own (an AWS Lambda function).
const PATIENCE: Duration = Duration::from_secs(15);

/// How long the document of a refusal may take.
const REFUSAL: Duration = Duration::from_secs(3);

/// How long a fetch may take in all, for a server that sends a little at a time.
const LONGEST: Duration = Duration::from_secs(300);

/// `reqwest`-based fetcher for presigned URLs. Its client is built on first use: building it loads
/// the system's root certificates (milliseconds), which most applications never need.
///
/// Redirects are not followed: the transport checks the URL of a pointer against the allowed hosts
/// before fetching it, and a redirect would lead the request to a host it never checked.
#[derive(Debug)]
pub(super) struct ReqwestFetch {
    client: Mutex<Current>,
    silence: Duration,
    patience: Duration,
    longest: Duration,
    backoff: Backoff,
}

#[derive(Debug, Default)]
struct Current {
    client: Option<reqwest::Client>,
    /// How often it was given up.
    generation: u64,
}

/// Why an attempt failed.
struct Failure {
    error: Error,
    /// Whether another one may do better.
    passes: bool,
    /// Whether it had received some of the payload.
    progressed: bool,
}

impl From<Error> for Failure {
    /// One that lasts.
    fn from(error: Error) -> Self {
        Self { error, passes: false, progressed: false }
    }
}

impl Default for ReqwestFetch {
    fn default() -> Self {
        let backoff = Backoff::new(Duration::from_millis(200), Duration::from_secs(5));
        Self { client: Mutex::default(), silence: SILENCE, patience: PATIENCE, longest: LONGEST, backoff }
    }
}

impl ReqwestFetch {
    /// The client, and which one it is.
    fn client(&self) -> Result<(reqwest::Client, u64)> {
        let mut current = self.client.lock();
        if let Some(client) = &current.client {
            return Ok((client.clone(), current.generation));
        }
        let built = reqwest::Client::builder()
            .connect_timeout(CONNECT)
            .read_timeout(self.silence)
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("fanferro/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|err| Error::config(format!("cannot build HTTP client: {err}")))?;
        current.client = Some(built.clone());
        Ok((built, current.generation))
    }

    /// Drops the idle connections, unless that happened since `generation`.
    fn start_over(&self, generation: u64) {
        let mut current = self.client.lock();
        if current.generation == generation {
            *current = Current { client: None, generation: generation + 1 };
        }
    }

    async fn try_get(&self, url: &str, max_bytes: usize, limit: Duration) -> std::result::Result<Bytes, Failure> {
        let (client, generation) = self.client()?;
        let broken = |err: reqwest::Error, progressed: bool| {
            if err.is_timeout() && !err.is_connect() {
                // The connections that lie idle are likely as dead (see `connections`).
                self.start_over(generation);
            }
            // One that cannot even be sent is no good, now or ever.
            let error = redact_url_error(&err);
            if err.is_builder() {
                return Failure::from(Error::Payload(format!("payload URL cannot be requested: {error}")));
            }
            Failure { error: Error::Http(error), passes: true, progressed }
        };
        let mut response = client.get(url).timeout(limit).send().await.map_err(|err| broken(err, false))?;
        let status = response.status();
        if status.is_redirection() {
            return Err(Failure::from(Error::Payload(format!(
                "payload URL answered with a redirect (HTTP {status}); redirects are not followed, so that a \
                 pointer cannot lead to a host outside the allowed hosts"
            ))));
        }
        if !status.is_success() {
            if !status.is_client_error() || matches!(status.as_u16(), 408 | 429) {
                let error = Error::Http(format!("GET returned HTTP {status}"));
                return Err(Failure { error, passes: true, progressed: false });
            }
            let Some(refusal) = Refusal::read(&mut response).await else {
                let kind = response.headers().get("content-type").and_then(|kind| kind.to_str().ok());
                let kind = kind.map(|kind| format!(" ({kind})")).unwrap_or_default();
                let error = Error::Http(format!(
                    "GET returned HTTP {status}{kind} without an error of AWS's, perhaps from a proxy on the way to it"
                ));
                return Err(Failure { error, passes: true, progressed: false });
            };
            return Err(Failure::from(refusal.error(url)));
        }
        let mut buffer = PayloadBuffer::new(response.content_length(), max_bytes)?;
        let mut progressed = false;
        while let Some(chunk) = response.chunk().await.map_err(|err| broken(err, progressed))? {
            buffer.push(&chunk)?;
            progressed = true;
        }
        Ok(buffer.finish())
    }
}

#[async_trait]
impl HttpFetch for ReqwestFetch {
    async fn get(&self, url: &str, max_bytes: usize) -> Result<Bytes> {
        let began = Instant::now();
        let mut attempt = 0;
        // Up to when another attempt may begin: a while after there was data, or since the first.
        let mut patience = self.patience;
        loop {
            let failure = match self.try_get(url, max_bytes, self.longest.saturating_sub(began.elapsed())).await {
                Ok(data) => return Ok(data),
                Err(failure) => failure,
            };
            let pause = self.backoff.delay(attempt);
            attempt += 1;
            if failure.progressed {
                patience = began.elapsed() + self.patience;
            }
            if !failure.passes || attempt == ATTEMPTS || began.elapsed() + pause >= patience.min(self.longest) {
                return Err(failure.error);
            }
            tokio::time::sleep(pause).await;
        }
    }
}

/// What AWS, or a store that speaks S3, said when it refused a URL.
#[derive(Debug)]
struct Refusal {
    status: reqwest::StatusCode,
    code: Option<String>,
    message: String,
    /// Whether its document broke off, or did not come in time.
    cut: bool,
    /// The store's time, by which it judges a URL: this host's clock may be wrong.
    now: OffsetDateTime,
}

impl Refusal {
    /// Reads the document of a refusal. There is none for one that is not of the store, but a proxy's page, say, which
    /// says nothing about what the URL names: the store says for which request it is, or has an error document.
    async fn read(response: &mut reqwest::Response) -> Option<Self> {
        let named = ["x-amz-request-id", "x-amzn-requestid"].iter().any(|name| response.headers().contains_key(*name));
        let date = response.headers().get("date").and_then(|date| date.to_str().ok());
        let now = date
            .and_then(|date| DateTime::from_str(date, Format::HttpDate).ok())
            .and_then(|date| OffsetDateTime::from_unix_timestamp(date.secs()).ok())
            .unwrap_or_else(OffsetDateTime::now_utc);
        // The document is a few hundred bytes long.
        let mut start = Vec::new();
        let reading = async {
            while start.len() < 1024 {
                match response.chunk().await {
                    Ok(Some(chunk)) => start.extend_from_slice(&chunk),
                    end => return end.is_err(),
                }
            }
            false
        };
        let cut = tokio::time::timeout(REFUSAL, reading).await.unwrap_or(true);
        let document = String::from_utf8_lossy(&start);
        let element = |name: &str| {
            let (_, rest) = document.split_once(&format!("<{name}>"))?;
            Some(rest.split_once("</")?.0.trim().to_string())
        };
        let code = document.contains("<Error").then(|| element("Code")).flatten();
        let message = element("Message").unwrap_or_default();
        (named || code.is_some()).then(|| Self { status: response.status(), code, message, cut, now })
    }

    /// What it means for the payload. The URL itself is left out: it carries credentials.
    fn error(self, url: &str) -> Error {
        let Self { status, code, message, cut, now } = self;
        let parsed = reqwest::Url::parse(url).ok();
        let parameter = |name: &str| {
            parsed.as_ref()?.query_pairs().find(|(key, _)| key == name).map(|(_, value)| value.into_owned())
        };
        let signed_at = parameter("X-Amz-Date")
            .and_then(|date| {
                let format = format_description!("[year][month][day]T[hour][minute][second]Z");
                PrimitiveDateTime::parse(&date, format).ok()
            })
            .map(PrimitiveDateTime::assume_utc);
        let lifetime = parameter("X-Amz-Expires").and_then(|seconds| seconds.parse::<i64>().ok());
        // The URL is the message's: such numbers may be anything.
        let expired_at =
            signed_at.zip(lifetime).and_then(|(at, lifetime)| at.checked_add(time::Duration::seconds(lifetime)));
        let forbidden = status.as_u16() == 403;
        if let Some(expired_at) = expired_at.filter(|at| forbidden && *at <= now) {
            return crate::transport::claim_check::expired_url_error(expired_at);
        }
        let kind = classify(code.as_deref(), Some(&message), Some(status.as_u16()));
        let refused = |kind, code: Option<String>, text: String| {
            let mut error = AwsError::new("s3", "GetObject", kind, text);
            error.code = code;
            Error::from(error.with_status(status.as_u16()))
        };
        if forbidden && signed_at.is_some_and(|at| at - now > CLOCK_SKEW) {
            // It will be: the clock of who signed it is ahead.
            let text = "the payload URL is not valid yet: it was signed by a clock that is ahead".to_string();
            return refused(AwsErrorKind::AccessDenied, Some(NOT_YET_VALID.to_string()), text);
        }
        if cut && code.is_none() && !forbidden && status.as_u16() != 404 {
            return Error::Http(format!("GET returned HTTP {status}, and not why"));
        }
        let expired = message.to_ascii_lowercase().starts_with("request has expired")
            || code.as_deref().is_some_and(|code| code.contains("Expired"));
        // What it was signed with is no good, now or ever.
        let credentials = code.as_deref().is_some_and(|code| {
            CREDENTIAL_REFUSALS.contains(&code) || matches!(code, "SignatureDoesNotMatch" | "InvalidSecurity")
        });
        // Not about the URL, but a policy or a KMS key, say: whoever repairs that makes it work again.
        let elsewhere = kind.is_retryable()
            || matches!(kind, AwsErrorKind::AccessDenied | AwsErrorKind::Kms | AwsErrorKind::Service);
        if elsewhere && !expired && !credentials {
            return refused(kind, code, format!("payload URL refused: {message}"));
        }
        let named = code.as_deref().filter(|code| *code != "NoSuchKey");
        let named = named.map(|code| format!(", {code}")).unwrap_or_default();
        let reason = match (parameter("X-Amz-Security-Token").is_some(), expired) {
            (true, true) => "it was signed with temporary credentials, which have expired",
            (true, false) => "it was signed with temporary credentials, which may have expired",
            (false, true) => "it has expired",
            (false, false) => "it may have expired",
        };
        Error::Payload(format!("payload URL is not accessible (HTTP {status}{named}); {reason}"))
    }
}

/// Formats a reqwest error without the URL (presigned URLs contain credentials).
fn redact_url_error(err: &reqwest::Error) -> String {
    let mut text = err.to_string();
    if let Some(url) = err.url() {
        text = text.replace(url.as_str(), "<redacted url>");
    }
    if err.is_timeout() {
        text.push_str(" (timeout)");
    }
    text
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use time::macros::datetime;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    /// What the server does with a request.
    #[derive(Clone, Copy, Debug)]
    enum Does {
        Answers(&'static str),
        /// Answers, and closes the connection in the middle or after it.
        Closes(&'static str),
        SaysNothing,
        /// Announces a payload and sends a byte of it every 20 ms.
        Drips,
    }

    const PAYLOAD: Does = Does::Answers("HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\ndata");

    /// A server that does these things with its first requests and then answers, and how many it got.
    async fn server(does: &'static [Does]) -> (String, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/payload", listener.local_addr().unwrap());
        let requests = Arc::new(AtomicUsize::new(0));
        let counted = requests.clone();
        tokio::spawn(async move {
            while let Ok((mut connection, _)) = listener.accept().await {
                let requests = counted.clone();
                tokio::spawn(async move {
                    let mut request = [0; 4096];
                    while connection.read(&mut request).await.is_ok_and(|read| read > 0) {
                        let number = requests.fetch_add(1, Ordering::SeqCst);
                        match does.get(number).copied().unwrap_or(PAYLOAD) {
                            Does::Answers(answer) => connection.write_all(answer.as_bytes()).await.unwrap(),
                            Does::Closes(answer) => return connection.write_all(answer.as_bytes()).await.unwrap(),
                            Does::SaysNothing => std::future::pending().await,
                            Does::Drips => {
                                let head = b"HTTP/1.1 200 OK\r\ncontent-length: 1000\r\n\r\n";
                                connection.write_all(head).await.unwrap();
                                while connection.write_all(b"x").await.is_ok() {
                                    tokio::time::sleep(Duration::from_millis(20)).await;
                                }
                                return;
                            }
                        }
                    }
                });
            }
        });
        (url, requests)
    }

    fn quick() -> ReqwestFetch {
        let backoff = Backoff::new(Duration::from_millis(1), Duration::from_millis(1));
        ReqwestFetch { silence: Duration::from_millis(300), backoff, ..ReqwestFetch::default() }
    }

    #[tokio::test]
    async fn a_fault_in_passing_does_not_fail_a_fetch() {
        const FAULTS: [&[Does]; 7] = [
            &[Does::SaysNothing],
            &[Does::Closes("")],
            &[Does::Closes("HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\nda")],
            // Half of the payload, and then nothing.
            &[Does::Answers("HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\nda")],
            &[Does::Answers("HTTP/1.1 503 Slow Down\r\ncontent-length: 0\r\n\r\n"); 4],
            // S3 says so itself: that is no refusal of the URL.
            &[Does::Answers(
                "HTTP/1.1 503 Slow Down\r\nx-amz-request-id: 1\r\ncontent-length: 36\r\n\r\n\
                 <Error><Code>SlowDown</Code></Error>",
            )],
            &[Does::Answers("HTTP/1.1 429 Too Many Requests\r\nx-amz-request-id: 1\r\ncontent-length: 0\r\n\r\n")],
        ];
        for faults in FAULTS {
            let (url, requests) = server(faults).await;
            let fetched = tokio::time::timeout(Duration::from_secs(10), quick().get(&url, 1024)).await;
            assert_eq!(&fetched.expect("it hangs").unwrap()[..], b"data", "{faults:?}");
            assert_eq!(requests.load(Ordering::SeqCst), faults.len() + 1, "{faults:?}");
        }
    }

    #[tokio::test]
    async fn a_server_that_stays_away_fails_a_fetch_with_an_error_to_retry() {
        let (url, requests) = server(&[Does::Closes(""); 20]).await;
        let error = quick().get(&url, 1024).await.unwrap_err();
        assert!(error.is_retryable(), "{error:?}");
        assert_eq!(requests.load(Ordering::SeqCst), ATTEMPTS as usize);
    }

    #[tokio::test]
    async fn a_server_without_an_answer_is_given_up_before_all_attempts() {
        let (url, requests) = server(&[Does::SaysNothing; 20]).await;
        let fetch = ReqwestFetch { patience: Duration::from_millis(500), ..quick() };
        let error = fetch.get(&url, 1024).await.unwrap_err();
        assert!(error.is_retryable(), "{error:?}");
        assert_eq!(requests.load(Ordering::SeqCst), 2, "no attempt begins after the first half second");
    }

    #[tokio::test]
    async fn a_payload_that_stops_in_the_middle_gets_all_attempts() {
        let half = Does::Answers("HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\nda");
        let (url, requests) = server(Vec::leak(vec![half; 4])).await;
        let fetch = ReqwestFetch { patience: Duration::from_millis(500), ..quick() };
        assert_eq!(&fetch.get(&url, 1024).await.unwrap()[..], b"data");
        assert_eq!(requests.load(Ordering::SeqCst), 5);
    }

    #[tokio::test]
    async fn a_long_download_that_breaks_off_survives_another_fault() {
        // The first two attempts take 600 ms, longer than the patience.
        const UNAVAILABLE: Does = Does::Answers("HTTP/1.1 503 Slow Down\r\ncontent-length: 0\r\n\r\n");
        let half = Does::Answers("HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\nda");
        let (url, requests) = server(Vec::leak(vec![half, half, UNAVAILABLE])).await;
        let fetch = ReqwestFetch { patience: Duration::from_millis(500), ..quick() };
        assert_eq!(&fetch.get(&url, 1024).await.unwrap()[..], b"data");
        assert_eq!(requests.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn a_payload_that_takes_too_long_is_not_downloaded_again() {
        let (url, requests) = server(&[Does::Drips; 20]).await;
        let fetch = ReqwestFetch { longest: Duration::from_secs(1), silence: SILENCE, ..quick() };
        let error = fetch.get(&url, 1024).await.unwrap_err();
        assert!(error.is_retryable(), "{error:?}");
        assert_eq!(requests.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_timeout_gives_up_only_the_connections_of_its_time() {
        let fetch = ReqwestFetch::default();
        let (_, first) = fetch.client().unwrap();
        fetch.start_over(first);
        let (_, second) = fetch.client().unwrap();
        fetch.start_over(first);
        assert!(fetch.client.lock().client.is_some(), "a call of the first client came back later");
        fetch.start_over(second);
        assert!(fetch.client.lock().client.is_none());
    }

    #[tokio::test]
    async fn only_a_server_that_falls_silent_costs_the_idle_connections() {
        for (fault, given_up) in [(Does::SaysNothing, 1), (Does::Closes(""), 0)] {
            let (url, _) = server(Vec::leak(vec![fault])).await;
            let fetch = quick();
            fetch.get(&url, 1024).await.unwrap();
            assert_eq!(fetch.client.lock().generation, given_up, "{fault:?}");
        }
    }

    #[tokio::test]
    async fn an_answer_that_will_not_change_is_not_asked_for_again() {
        for answer in [
            "HTTP/1.1 403 Forbidden\r\nx-amz-request-id: 1\r\ncontent-length: 0\r\n\r\n",
            "HTTP/1.1 404 Not Found\r\ncontent-length: 37\r\n\r\n<Error><Code>NoSuchKey</Code></Error>",
            "HTTP/1.1 400 Bad Request\r\nx-amz-request-id: 1\r\ncontent-length: 0\r\n\r\n",
            "HTTP/1.1 200 OK\r\ncontent-length: 5000\r\n\r\n",
        ] {
            let (url, requests) = server(Vec::leak(vec![Does::Answers(answer)])).await;
            assert!(quick().get(&url, 1024).await.is_err(), "{answer}");
            assert_eq!(requests.load(Ordering::SeqCst), 1, "{answer}");
        }
    }

    #[tokio::test]
    async fn a_refusal_that_is_not_of_the_store_passes() {
        for answer in [
            "HTTP/1.1 403 Forbidden\r\ncontent-type: text/html\r\ncontent-length: 6\r\n\r\n<html>",
            "HTTP/1.1 404 Not Found\r\ncontent-type: text/html\r\ncontent-length: 0\r\n\r\n",
            // Its page never comes.
            "HTTP/1.1 407 Proxy Authentication Required\r\ncontent-type: text/html\r\ncontent-length: 9\r\n\r\n",
        ] {
            let (url, requests) = server(Vec::leak(vec![Does::Answers(answer)])).await;
            assert_eq!(&quick().get(&url, 1024).await.unwrap()[..], b"data", "{answer}");
            assert_eq!(requests.load(Ordering::SeqCst), 2, "{answer}");
            let (url, _) = server(Vec::leak(vec![Does::Answers(answer); 20])).await;
            let error = quick().get(&url, 1024).await.unwrap_err();
            assert!(error.is_retryable(), "{error}");
            assert!(error.to_string().contains("(text/html) without an error of AWS's"), "{error}");
        }
    }

    #[tokio::test]
    async fn payload_urls_are_not_redirected() {
        use std::sync::atomic::AtomicBool;

        async fn answer(listener: tokio::net::TcpListener, response: String) {
            let (mut connection, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 1024];
            let _ = connection.read(&mut request).await.unwrap();
            connection.write_all(response.as_bytes()).await.unwrap();
        }

        // An allowed host that redirects to another one: the transport checked only the first.
        let target = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_address = target.local_addr().unwrap();
        let visited = Arc::new(AtomicBool::new(false));
        let target = tokio::spawn({
            let visited = visited.clone();
            async move {
                let (mut connection, _) = target.accept().await.unwrap();
                visited.store(true, Ordering::SeqCst);
                let mut request = [0u8; 1024];
                let _ = connection.read(&mut request).await.unwrap();
                let response = "HTTP/1.1 200 OK\r\nContent-Length: 6\r\nConnection: close\r\n\r\nsecret";
                connection.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let redirecting = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = redirecting.local_addr().unwrap();
        let redirect = format!(
            "HTTP/1.1 302 Found\r\nLocation: http://{target_address}/latest/meta-data/\r\n\
             Content-Length: 0\r\nConnection: close\r\n\r\n"
        );
        let server = tokio::spawn(answer(redirecting, redirect));
        let result = ReqwestFetch::default().get(&format!("http://{address}/payload"), 1024).await;
        server.await.unwrap();
        target.abort();
        assert!(!visited.load(Ordering::SeqCst), "the redirect target was requested");
        let error = result.unwrap_err();
        assert!(matches!(error, Error::Payload(_)), "{error:?}");
        assert!(error.to_string().contains("HTTP 302"), "{error}");
        assert!(!error.is_retryable(), "a redirect is not transient");
    }

    fn url_with(url: &str, more: &str) -> String {
        if more.contains("Expires") { url.replace("&X-Amz-Expires=3600", more) } else { format!("{url}{more}") }
    }

    /// What a store's refusal makes of a URL signed at 12:00 for an hour.
    fn refused(status: u16, code: &str, message: &str, now: OffsetDateTime, more: &str) -> Error {
        let url = "https://b.s3.amazonaws.com/k?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20261016T120000Z\
                   &X-Amz-Expires=3600&X-Amz-Signature=abc";
        let status = reqwest::StatusCode::from_u16(status).unwrap();
        let code = Some(code.to_string()).filter(|code| !code.is_empty());
        Refusal { status, code, message: message.into(), cut: false, now }.error(&url_with(url, more))
    }

    #[test]
    fn a_refused_url_is_gone_or_waits() {
        let (soon, late) = (datetime!(2026-10-16 12:30 UTC), datetime!(2026-10-16 13:00 UTC));
        let token = "&X-Amz-Security-Token=token";
        for (status, code, message, now, more, says) in [
            (403, "AccessDenied", "Request has expired", late, "", "expired at 2026-10-16T13:00:00Z"),
            // Signed for longer than its credentials lasted.
            (400, "ExpiredToken", "The provided token has expired.", soon, token, "credentials, which have expired"),
            (403, "InvalidAccessKeyId", "The key does not exist", soon, token, "which may have expired"),
            (403, "SignatureDoesNotMatch", "", soon, "", "(HTTP 403 Forbidden, SignatureDoesNotMatch)"),
            (400, "AuthorizationQueryParametersError", "", soon, "", "HTTP 400"),
            (400, "AuthorizationQueryParametersError", "", soon, "&X-Amz-Expires=9223372036854775807", "HTTP 400"),
            (404, "NoSuchKey", "The specified key does not exist.", soon, "", "(HTTP 404 Not Found); it may"),
        ] {
            let error = refused(status, code, message, now, more);
            assert!(matches!(error, Error::Payload(_)), "{code}: {error:?}");
            assert!(error.to_string().contains(says), "{error}");
            assert!(!error.to_string().contains("abc"), "the URL is left out: {error}");
        }
        let denied = "User: arn:aws:iam::1:user/u is not authorized to perform: s3:GetObject on resource: \
                      \"arn:aws:s3:::expired-orders/k\" because no identity-based policy allows it";
        for (status, code, message, kind) in [
            (403, "AccessDenied", "Access Denied", AwsErrorKind::AccessDenied),
            (403, "AccessDenied", denied, AwsErrorKind::AccessDenied),
            (403, "AccountProblem", "", AwsErrorKind::AccessDenied),
            (403, "", "", AwsErrorKind::AccessDenied),
            (400, "KMS.DisabledException", "The key is disabled", AwsErrorKind::Kms),
            (400, "KMS.ThrottlingException", "", AwsErrorKind::Throttling),
        ] {
            let error = refused(status, code, message, soon, token);
            assert_eq!(error.aws().map(|aws| aws.kind), Some(kind), "{code}: {error:?}");
        }
        // It gives no reason, as for a URL that is far too long.
        assert!(!refused(400, "", "", soon, "").is_retryable());
        let status = reqwest::StatusCode::BAD_REQUEST;
        let error = Refusal { status, code: None, message: String::new(), cut: true, now: soon }.error("https://b/k");
        assert!(error.is_retryable(), "its document broke off");
        // The clock of the publisher is ahead. That says nothing of S3, which is not out.
        for message in ["Request is not yet valid", "Request is not valid yet"] {
            let error = refused(403, "AccessDenied", message, datetime!(2026-10-16 11:00 UTC), "");
            assert_eq!(error.aws().unwrap().code.as_deref(), Some(NOT_YET_VALID));
            assert!(!error.is_retryable() && error.to_string().contains("not valid yet"), "{error}");
        }
        // By less than S3 minds: it was refused for what S3 says.
        let error = refused(403, "SignatureDoesNotMatch", "", datetime!(2026-10-16 11:50 UTC), "");
        assert!(matches!(error, Error::Payload(_)) && error.to_string().contains("SignatureDoesNotMatch"), "{error}");
        let error =
            Refusal { status: 404_u16.try_into().unwrap(), code: None, message: String::new(), cut: false, now: soon };
        assert!(error.error("not a url").to_string().contains("HTTP 404"));
    }

    #[tokio::test]
    async fn a_url_expires_by_the_clock_of_the_store() {
        let answer = |date: &str| {
            let document = "<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>";
            let answer = format!(
                "HTTP/1.1 403 Forbidden\r\ndate: {date}\r\ncontent-length: {}\r\n\r\n{document}",
                document.len()
            );
            Does::Answers(String::leak(answer))
        };
        for (date, expired) in [("Fri, 16 Oct 2026 12:59:59 GMT", false), ("Fri, 16 Oct 2026 13:00:00 GMT", true)] {
            let (url, requests) = server(Vec::leak(vec![answer(date)])).await;
            let url = format!("{url}?X-Amz-Date=20261016T120000Z&X-Amz-Expires=3600");
            let error = quick().get(&url, 1024).await.unwrap_err();
            assert_eq!(matches!(error, Error::Payload(_)), expired, "{date}: {error}");
            assert_eq!(error.aws().is_none(), expired, "{date}: {error}");
            assert_eq!(requests.load(Ordering::SeqCst), 1);
        }
    }
}
