//! The HTTP connections of the AWS clients.
//!
//! A connection can die without either side hearing of it: a NAT gateway or firewall that failed over forgets it, a
//! route is lost, the service moves to other addresses. The SDK keeps such connections for the next calls, and each
//! call that takes one waits for the read timeout (10 s). It then leaves out that connection alone, so that after an
//! interruption without any calls a client with 20 idle connections failed its first call after five attempts and
//! 50 seconds, although the network had long been back, and the next ones waited too.

use std::sync::Arc;
use std::time::Duration;

use aws_smithy_http_client::proxy::ProxyConfig;
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::connector_metadata::ConnectorMetadata;
use aws_smithy_runtime_api::client::http::{
    HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpClient, SharedHttpConnector,
};
use aws_smithy_runtime_api::client::orchestrator::HttpRequest;
use aws_smithy_runtime_api::client::result::ConnectorError;
use aws_smithy_runtime_api::client::runtime_components::{RuntimeComponents, RuntimeComponentsBuilder};
use aws_smithy_types::config_bag::ConfigBag;
use aws_smithy_types::timeout::TimeoutConfig;
use parking_lot::Mutex;
use tokio::time::Instant;

use super::credential_source::http_client;
use super::credentials::error_chain;

/// How long a call that is abandoned (by an attempt timeout, or a caller that was cancelled) must have waited to
/// count as one without an answer, at most. AWS answers within milliseconds, other than long polls and big payloads.
const ABANDONED: Duration = Duration::from_secs(1);

/// [`ABANDONED`], or a little less than an attempt may take if that is shorter.
fn abandoned(timeouts: Option<&TimeoutConfig>) -> Duration {
    let shortest = timeouts.and_then(|timeouts| {
        [timeouts.operation_attempt_timeout(), timeouts.operation_timeout()].into_iter().flatten().min()
    });
    shortest.map_or(ABANDONED, |timeout| timeout.mul_f64(0.8).min(ABANDONED))
}

/// The SDK's HTTP client, which starts over with new connections once a call on one of them got no answer: those
/// that lie idle are likely as dead. Calls in flight keep theirs.
#[derive(Clone, Debug)]
pub struct Connections {
    current: Arc<Mutex<Current>>,
    abandoned: Duration,
}

#[derive(Debug)]
struct Current {
    client: SharedHttpClient,
    /// How often it was replaced.
    generation: u64,
}

impl Connections {
    /// For a client with these timeouts.
    pub fn new(timeouts: Option<&TimeoutConfig>) -> Self {
        let current = Current { client: http_client(ProxyConfig::from_env), generation: 0 };
        Self { current: Arc::new(Mutex::new(current)), abandoned: abandoned(timeouts) }
    }

    /// Drops the idle connections, unless that happened since `generation`.
    fn start_over(&self, generation: u64) {
        let mut current = self.current.lock();
        if current.generation == generation {
            *current = Current { client: http_client(ProxyConfig::from_env), generation: generation + 1 };
        }
    }
}

impl HttpClient for Connections {
    fn http_connector(&self, settings: &HttpConnectorSettings, components: &RuntimeComponents) -> SharedHttpConnector {
        let (client, generation) = {
            let current = self.current.lock();
            (current.client.clone(), current.generation)
        };
        let connector = client.http_connector(settings, components);
        SharedHttpConnector::new(Connector { connector, generation, connections: self.clone() })
    }

    fn validate_base_client_config(
        &self,
        components: &RuntimeComponentsBuilder,
        config: &ConfigBag,
    ) -> Result<(), BoxError> {
        let client = self.current.lock().client.clone();
        client.validate_base_client_config(components, config)
    }

    fn connector_metadata(&self) -> Option<ConnectorMetadata> {
        self.current.lock().client.connector_metadata()
    }
}

#[derive(Debug)]
struct Connector {
    connector: SharedHttpConnector,
    generation: u64,
    connections: Connections,
}

impl HttpConnector for Connector {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        // A long poll is abandoned when its consumer stops, however well the network does.
        let polls = request.headers().get("x-amz-target").is_some_and(|target| target.ends_with(".ReceiveMessage"));
        let mut unanswered = Unanswered {
            connections: self.connections.clone(),
            generation: self.generation,
            since: (!polls).then(Instant::now),
        };
        let answer = self.connector.call(request);
        HttpConnectorFuture::new(async move {
            let result = answer.await;
            unanswered.since = None;
            if result.as_ref().is_err_and(is_silence) {
                unanswered.connections.start_over(unanswered.generation);
            }
            result
        })
    }
}

/// Whether a connection that was there gave no answer in time (rather than that there was none to be had).
fn is_silence(error: &ConnectorError) -> bool {
    error.is_timeout() && error_chain(error).any(|error| error.to_string().starts_with("HTTP read timeout"))
}

/// Starts over when a call is dropped that waited for too long.
struct Unanswered {
    connections: Connections,
    generation: u64,
    since: Option<Instant>,
}

impl Drop for Unanswered {
    fn drop(&mut self) {
        if self.since.is_some_and(|since| since.elapsed() >= self.connections.abandoned) {
            self.connections.start_over(self.generation);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::time::{sleep, timeout};

    use super::*;
    use crate::backend::aws::{AwsConfig, RetrySettings, StaticCredentials, TimeoutSettings, connect_for_test};
    use crate::backend::{Backend, ReceiveRequest};

    const ANSWERS: usize = 0;
    const SILENT: usize = 1;
    const CLOSES: usize = 2;

    /// A server and a client with one attempt for each call, which is over after 600 ms without an answer.
    struct Setup {
        backend: Backend,
        url: String,
        /// What the server does with a request.
        does: Arc<AtomicUsize>,
        /// How many connections it was asked for.
        opened: Arc<AtomicUsize>,
    }

    impl Setup {
        async fn new(attempt: Option<f64>) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let (does, opened) = (Arc::new(AtomicUsize::new(ANSWERS)), Arc::new(AtomicUsize::new(0)));
            let (behaviour, counted) = (does.clone(), opened.clone());
            tokio::spawn(async move {
                while let Ok((connection, _)) = listener.accept().await {
                    counted.fetch_add(1, Ordering::SeqCst);
                    tokio::spawn(serve(BufReader::new(connection), behaviour.clone()));
                }
            });
            let test = || "test".to_string();
            let config = AwsConfig {
                region: Some("us-east-1".into()),
                endpoint_url: Some(url.clone()),
                credentials: Some(StaticCredentials {
                    access_key_id: test(),
                    secret_access_key: test(),
                    session_token: None,
                }),
                retry: RetrySettings { max_attempts: 1, ..RetrySettings::default() },
                timeouts: TimeoutSettings {
                    read: Some(attempt.map_or(0.6, |s| s + 1.0)),
                    attempt,
                    ..TimeoutSettings::default()
                },
                ..AwsConfig::default()
            };
            Self { backend: connect_for_test(&config).await.unwrap(), url, does, opened }
        }

        async fn call(&self) -> bool {
            self.backend.sqs.get_queue_attributes(&format!("{}/1/q", self.url)).await.is_ok()
        }

        /// Leaves two idle connections.
        async fn warm_up(&self) {
            self.does.store(ANSWERS, Ordering::SeqCst);
            while self.opened.load(Ordering::SeqCst) < 2 {
                assert_eq!(tokio::join!(self.call(), self.call()), (true, true));
            }
        }

        /// Whether a call that is answered finds an idle connection.
        async fn finds_one(&self) -> bool {
            self.does.store(ANSWERS, Ordering::SeqCst);
            let before = self.opened.load(Ordering::SeqCst);
            assert!(self.call().await);
            self.opened.load(Ordering::SeqCst) == before
        }
    }

    async fn serve(mut connection: BufReader<tokio::net::TcpStream>, does: Arc<AtomicUsize>) {
        loop {
            let mut length = 0;
            loop {
                let mut line = String::new();
                if connection.read_line(&mut line).await.unwrap_or(0) == 0 {
                    return;
                }
                if line.trim_end().is_empty() {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            connection.read_exact(&mut vec![0; length]).await.unwrap();
            match does.load(Ordering::SeqCst) {
                ANSWERS => {
                    // So that two calls at once need two connections.
                    sleep(Duration::from_millis(50)).await;
                    let answer =
                        b"HTTP/1.1 200 OK\r\nx-amzn-requestid: 1\r\ncontent-type: application/x-amz-json-1.0\r\n\
                                   content-length: 35\r\n\r\n{\"Attributes\":{\"DelaySeconds\":\"0\"}}";
                    connection.get_mut().write_all(answer).await.unwrap();
                }
                SILENT => std::future::pending().await,
                _ => return,
            }
        }
    }

    #[tokio::test]
    async fn only_silence_gives_up_the_idle_connections() {
        let setup = Setup::new(None).await;
        setup.warm_up().await;
        setup.does.store(CLOSES, Ordering::SeqCst);
        assert!(!setup.call().await);
        assert!(setup.finds_one().await, "one that was closed says nothing of the others");

        let setup = Setup::new(None).await;
        setup.warm_up().await;
        setup.does.store(SILENT, Ordering::SeqCst);
        assert!(!setup.call().await);
        assert!(!setup.finds_one().await, "the others are likely as dead");
    }

    #[tokio::test]
    async fn a_call_given_up_midway_was_silent_if_it_waited_for_long() {
        let millis = Duration::from_millis;
        // With an attempt of 2 s, a wait of 1 s is long.
        let setup = Setup::new(Some(2.0)).await;
        setup.warm_up().await;
        setup.does.store(SILENT, Ordering::SeqCst);
        timeout(millis(50), setup.call()).await.unwrap_err();
        assert!(setup.finds_one().await, "its caller was in a hurry");

        let setup = Setup::new(Some(2.0)).await;
        setup.warm_up().await;
        setup.does.store(SILENT, Ordering::SeqCst);
        let poll = ReceiveRequest {
            queue_url: format!("{}/1/q", setup.url),
            max_messages: 10,
            wait_time: Duration::from_secs(20),
            visibility_timeout: None,
            attempt_id: None,
            repeats: true,
            unanswered: None,
        };
        timeout(millis(1500), setup.backend.sqs.receive_messages(poll)).await.unwrap_err();
        assert!(setup.finds_one().await, "a long poll waits, however well the network does");

        let setup = Setup::new(Some(2.0)).await;
        setup.warm_up().await;
        setup.does.store(SILENT, Ordering::SeqCst);
        timeout(millis(1500), setup.call()).await.unwrap_err();
        assert!(!setup.finds_one().await);
    }

    #[tokio::test]
    async fn a_late_silence_of_the_old_connections_does_not_give_up_the_new() {
        let setup = Setup::new(None).await;
        setup.warm_up().await;
        setup.does.store(SILENT, Ordering::SeqCst);
        let late = async {
            sleep(Duration::from_millis(300)).await;
            setup.call().await
        };
        let first = async {
            assert!(!setup.call().await);
            assert!(!setup.finds_one().await, "a new one, idle from now on");
        };
        let (late, ()) = tokio::join!(late, first);
        assert!(!late);
        assert!(setup.finds_one().await);
    }

    #[test]
    fn a_call_cut_off_by_its_timeout_counts_as_unanswered_however_short_that_is() {
        let millis = Duration::from_millis;
        let timeouts = TimeoutConfig::builder();
        assert_eq!(abandoned(None), ABANDONED);
        assert_eq!(abandoned(Some(&timeouts.clone().read_timeout(millis(100)).build())), ABANDONED);
        assert_eq!(abandoned(Some(&timeouts.clone().operation_attempt_timeout(millis(500)).build())), millis(400));
        assert_eq!(abandoned(Some(&timeouts.clone().operation_timeout(millis(500)).build())), millis(400));
        let both = timeouts.operation_timeout(millis(9000)).operation_attempt_timeout(millis(5000)).build();
        assert_eq!(abandoned(Some(&both)), ABANDONED);
    }
}
