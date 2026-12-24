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
use parking_lot::Mutex;
use tokio::time::Instant;

use super::credential_source::http_client;
use super::credentials::error_chain;

/// How long a call that is abandoned (by an attempt timeout, or a caller that was cancelled) must have waited to
/// count as one without an answer. AWS answers within milliseconds, other than long polls and big payloads.
const ABANDONED: Duration = Duration::from_secs(1);

/// The SDK's HTTP client, which starts over with new connections once a call on one of them got no answer: those
/// that lie idle are likely as dead. Calls in flight keep theirs.
#[derive(Clone, Debug)]
pub struct Connections(Arc<Mutex<Current>>);

#[derive(Debug)]
struct Current {
    client: SharedHttpClient,
    /// How often it was replaced.
    generation: u64,
}

impl Connections {
    pub fn new() -> Self {
        Self(Arc::new(Mutex::new(Current { client: http_client(ProxyConfig::from_env), generation: 0 })))
    }

    /// Drops the idle connections, unless that happened since `generation`.
    fn start_over(&self, generation: u64) {
        let mut current = self.0.lock();
        if current.generation == generation {
            *current = Current { client: http_client(ProxyConfig::from_env), generation: generation + 1 };
        }
    }
}

impl HttpClient for Connections {
    fn http_connector(&self, settings: &HttpConnectorSettings, components: &RuntimeComponents) -> SharedHttpConnector {
        let (client, generation) = {
            let current = self.0.lock();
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
        let client = self.0.lock().client.clone();
        client.validate_base_client_config(components, config)
    }

    fn connector_metadata(&self) -> Option<ConnectorMetadata> {
        self.0.lock().client.connector_metadata()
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
        if self.since.is_some_and(|since| since.elapsed() >= ABANDONED) {
            self.connections.start_over(self.generation);
        }
    }
}
