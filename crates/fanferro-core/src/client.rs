//! The core client: backend, transport, events and metrics bundled together.

use std::sync::Arc;

use serde::Deserialize;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::backend::Backend;
use crate::backend::aws::{self, AwsConfig};
use crate::error::{Error, Result};
use crate::events::EventBus;
use crate::metrics::ClientMetrics;
use crate::provision::recent_writes::QueuePolicies;
use crate::retry::RetrySettings;
use crate::transport::sns_signature::{self, CertificateCache, SignedDocument};
use crate::transport::{FetchSettings, OffloadSettings, Transport};

fn default_event_capacity() -> usize {
    10_000
}

/// The largest event buffer: the bound of the channel that holds the events (Tokio's semaphores
/// panic beyond it).
pub const MAX_EVENT_CAPACITY: usize = tokio::sync::Semaphore::MAX_PERMITS;

/// Client-wide settings (deserialized from the Python configuration).
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientConfig {
    /// Large payload offloading for outgoing messages (`None` disables it).
    #[serde(default)]
    pub offload: Option<OffloadSettings>,
    /// How incoming payload pointers are resolved.
    #[serde(default)]
    pub fetch: FetchSettings,
    /// Retries for batch entries the service reports as failed (or leaves out of its response)
    /// and for checksum mismatches; failed batch calls are retried by the SDK only, except that the
    /// entries of one SNS refuses as invalid are sent one by one.
    #[serde(default)]
    pub publish_retry: RetrySettings,
    /// Verify the MD5 digests returned by SQS for sent and received messages (opt-in: TLS
    /// already protects messages in transit).
    #[serde(default)]
    pub verify_md5: bool,
    /// Split batch publishes to topics so that the entries of each `PublishBatch` call have the
    /// same trace header: SNS takes one `X-Amzn-Trace-Id` per call, so a call whose entries
    /// differ sends none. Off by default: one call per ten entries, as for queues.
    #[serde(default)]
    pub split_batches_by_trace_header: bool,
    /// Maximum number of buffered events before new ones are dropped.
    #[serde(default = "default_event_capacity")]
    pub event_capacity: usize,
    /// Verify the signatures of SNS notifications and subscription confirmations before
    /// consumers unwrap them (on by default; emulators that do not sign need it off).
    #[serde(default = "default_true")]
    pub verify_sns_signatures: bool,
}

fn default_true() -> bool {
    true
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            offload: None,
            fetch: FetchSettings::default(),
            publish_retry: RetrySettings::default(),
            verify_md5: false,
            split_batches_by_trace_header: false,
            event_capacity: default_event_capacity(),
            verify_sns_signatures: true,
        }
    }
}

pub(crate) struct ClientInner {
    pub(crate) backend: Backend,
    pub(crate) transport: Transport,
    pub(crate) events: Arc<EventBus>,
    pub(crate) metrics: Arc<ClientMetrics>,
    pub(crate) config: ClientConfig,
    /// SNS signing certificates, by URL.
    pub(crate) sns_certificates: CertificateCache,
    /// The queue policies this client wrote recently, and the turns of their read-modify-writes.
    pub(crate) queue_policies: QueuePolicies,
    /// Redrives and filtered deletes in progress: tasks of their own, so that cancelling the caller
    /// neither splits a send from its delete nor leaves messages hidden (see [`crate::redrive`]).
    pub(crate) background: TaskTracker,
    /// Stops the tasks of `background` ([`Client::stop_background`] replaces it).
    pub(crate) background_stop: parking_lot::Mutex<CancellationToken>,
}

/// Entry point of the core. Cheap to clone.
#[derive(Clone)]
pub struct Client {
    pub(crate) inner: Arc<ClientInner>,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("backend", &self.inner.backend.kind)
            .field("region", &self.inner.backend.region)
            .finish()
    }
}

fn event_bus(config: &ClientConfig) -> Result<Arc<EventBus>> {
    if config.event_capacity > MAX_EVENT_CAPACITY {
        return Err(Error::config(format!(
            "event_buffer must be at most {MAX_EVENT_CAPACITY}, got {}",
            config.event_capacity
        )));
    }
    Ok(Arc::new(EventBus::new(config.event_capacity)))
}

impl Client {
    /// Connects to AWS (or an AWS-compatible endpoint).
    pub async fn connect(aws_config: &AwsConfig, config: ClientConfig) -> Result<Self> {
        let events = event_bus(&config)?;
        let backend = aws::connect(aws_config, &events).await?;
        Self::with_events(backend, config, events)
    }

    /// Creates a client over an existing backend (e.g. the in-memory broker).
    pub fn with_backend(backend: Backend, config: ClientConfig) -> Result<Self> {
        let events = event_bus(&config)?;
        Self::with_events(backend, config, events)
    }

    fn with_events(backend: Backend, config: ClientConfig, events: Arc<EventBus>) -> Result<Self> {
        let transport = Transport::new(backend.clone(), config.offload.clone(), config.fetch.clone())?;
        config.publish_retry.backoff()?;
        let background = TaskTracker::new();
        background.close(); // `wait()` returns whenever no task runs; tasks can still be spawned
        Ok(Self {
            inner: Arc::new(ClientInner {
                backend,
                transport,
                events,
                metrics: Arc::new(ClientMetrics::default()),
                config,
                sns_certificates: CertificateCache::default(),
                queue_policies: QueuePolicies::default(),
                background,
                background_stop: parking_lot::Mutex::default(),
            }),
        })
    }

    /// Verifies the signature of an SNS document when the client is configured to
    /// ([`ClientConfig::verify_sns_signatures`]). Whether the document is proven to be SNS's: `false`
    /// when signatures are not verified, and for notifications of FIFO topics, which SNS does not sign.
    pub async fn verify_sns_signature(&self, document: &SignedDocument) -> Result<bool> {
        if !self.inner.config.verify_sns_signatures || document.is_unsigned_fifo_notification() {
            return Ok(false);
        }
        sns_signature::verify(&self.inner.backend, &self.inner.sns_certificates, document).await.map(|()| true)
    }

    /// Whether checking a document's signature fetches the certificate it names.
    pub(crate) fn needs_sns_certificate(&self, document: &SignedDocument) -> bool {
        self.inner.config.verify_sns_signatures
            && !document.is_unsigned_fifo_notification()
            && document
                .signing_cert_url
                .as_deref()
                .is_some_and(|url| !sns_signature::is_cached(&self.inner.sns_certificates, url))
    }

    /// Stops the redrives and deletes in progress and waits until they, and those whose caller went
    /// away (was cancelled) before, finished their current step and released the messages they held.
    /// Those with a caller report [`Error::Shutdown`]. New ones can be started afterwards.
    pub async fn stop_background(&self) {
        std::mem::take(&mut *self.inner.background_stop.lock()).cancel();
        self.inner.background.wait().await;
    }

    /// The backend.
    pub fn backend(&self) -> &Backend {
        &self.inner.backend
    }

    /// The transport (with the client-wide offload settings).
    pub fn transport(&self) -> &Transport {
        &self.inner.transport
    }

    /// The event bus.
    pub fn events(&self) -> &Arc<EventBus> {
        &self.inner.events
    }

    /// Client metrics.
    pub fn metrics(&self) -> &Arc<ClientMetrics> {
        &self.inner.metrics
    }

    /// The configuration.
    pub fn config(&self) -> &ClientConfig {
        &self.inner.config
    }

    /// The region of the backend.
    pub fn region(&self) -> &str {
        &self.inner.backend.region
    }

    /// The account id of the caller (cached).
    pub async fn account_id(&self) -> Result<String> {
        self.inner.backend.identity.account_id().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::memory::MemoryBroker;

    #[tokio::test]
    async fn event_buffers_beyond_the_channel_bound_are_refused() {
        // The channel's semaphore panicked ("a semaphore may not have more than MAX_PERMITS
        // permits"), and the panic reached Python as pyo3's PanicException.
        let broker = MemoryBroker::new("us-east-1", "000000000000");
        for capacity in [MAX_EVENT_CAPACITY + 1, usize::MAX] {
            let config = ClientConfig { event_capacity: capacity, ..ClientConfig::default() };
            let error = Client::with_backend(broker.backend(), config).unwrap_err();
            assert!(error.to_string().contains("event_buffer must be at most"), "{error}");
        }
        let config = ClientConfig { event_capacity: MAX_EVENT_CAPACITY, ..ClientConfig::default() };
        assert!(Client::with_backend(broker.backend(), config).is_ok());
    }
}
