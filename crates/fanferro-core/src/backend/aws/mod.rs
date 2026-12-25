//! AWS SDK for Rust implementation of the backend traits.
//!
//! Works against AWS and AWS-compatible endpoints (MiniStack and similar emulators) by
//! setting [`AwsConfig::endpoint_url`]. Retries for individual API calls are delegated to
//! the SDK (standard or adaptive retry mode with jittered exponential backoff); fanferro
//! adds its own retries on top only where the SDK cannot (partial batch failures, the
//! receive loop, settlement).

mod answers;
mod connections;
mod credential_source;
mod credentials;
pub(crate) mod errors;
mod fetch;
mod s3;
mod sns;
mod sqs;

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use aws_config::BehaviorVersion;
use aws_config::retry::RetryConfig;
use aws_config::timeout::TimeoutConfig;
use aws_credential_types::Credentials;
use aws_smithy_runtime::client::retries::{ClientRateLimiter, RetryPartition, TokenBucket};
use aws_smithy_runtime_api::client::orchestrator::HttpRequest;
use aws_types::app_name::AppName;
use aws_types::region::Region;
use aws_types::sdk_config::SdkConfig;
use aws_types::service_config::ServiceConfigKey;
use bytes::{Bytes, BytesMut};
use futures::FutureExt as _;
use futures::future::{Shared, WeakShared};
use serde::Deserialize;
use tokio::sync::OnceCell;

use answers::Answers;
use connections::Connections;
use credential_source::{Chain, ProviderHttp};
use credentials::{Cache, Refusals};
pub(crate) use errors::classify;
use errors::map_sdk_error;
use fetch::ReqwestFetch;
pub use s3::AwsObjectStore;
pub use sns::AwsSns;
pub use sqs::AwsSqs;

use super::{Backend, BackendKind, IN_FLIGHT_LIMIT, IdentityApi};
use crate::error::{Error, Result};
use crate::events::EventBus;
use crate::util::duration_from_secs;

/// Static credentials (useful for emulators and tests).
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StaticCredentials {
    /// Access key id.
    pub access_key_id: String,
    /// Secret access key.
    pub secret_access_key: String,
    /// Optional session token.
    #[serde(default)]
    pub session_token: Option<String>,
}

impl std::fmt::Debug for StaticCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StaticCredentials").field("access_key_id", &self.access_key_id).finish_non_exhaustive()
    }
}

/// SDK retry mode.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RetryMode {
    /// Standard mode: jittered exponential backoff with a retry quota.
    #[default]
    Standard,
    /// Adaptive mode: standard plus client-side rate limiting when throttled.
    Adaptive,
}

/// Retry settings for individual AWS API calls.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RetrySettings {
    /// Maximum attempts per call (including the first). `1` disables retries.
    pub max_attempts: u32,
    /// Retry mode.
    pub mode: RetryMode,
    /// Initial backoff in seconds.
    pub initial_backoff: f64,
    /// Maximum backoff in seconds.
    pub max_backoff: f64,
}

impl Default for RetrySettings {
    fn default() -> Self {
        Self { max_attempts: 5, mode: RetryMode::Standard, initial_backoff: 0.2, max_backoff: 20.0 }
    }
}

/// Timeouts for AWS API calls (seconds). `None` for no timeout, except for `connect` and `attempt`.
///
/// Long polls get at least their wait time plus 15 seconds for `read`, `attempt` and `operation`,
/// and requests that upload a large body (payload objects, big messages) one more second per
/// 64 KiB, rounded up to a power of two seconds. Transfers that stall are cut off by the SDK's stalled-stream protection.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TimeoutSettings {
    /// TCP/TLS connect timeout.
    pub connect: Option<f64>,
    /// Time until the response starts to arrive, counted from when the request is sent.
    pub read: Option<f64>,
    /// Total time for a call including retries.
    pub operation: Option<f64>,
    /// Time for a single attempt, its answer included. `None`: 50 seconds more than `read` (no limit without `read`).
    pub attempt: Option<f64>,
}

impl Default for TimeoutSettings {
    fn default() -> Self {
        Self { connect: Some(3.1), read: Some(10.0), operation: None, attempt: None }
    }
}

/// Upload rate the timeouts of a request with a large body allow for: one more second per this
/// many bytes, so that a slow but working upload is not cut short.
const UPLOAD_BYTES_PER_SECOND: usize = 64 * 1024;

/// How long a body of `bytes` may take on its way, besides the time that any call may take: a power of two seconds, one
/// for each 64 KiB at least.
fn transfer_time(bytes: usize) -> Duration {
    let steps = u64::try_from(bytes / UPLOAD_BYTES_PER_SECOND).unwrap_or(u64::MAX);
    Duration::from_secs(if steps == 0 { 0 } else { steps.checked_next_power_of_two().unwrap_or(u64::MAX) })
}

/// The configured read, attempt and operation timeouts, extended for a request that uploads
/// `bytes`. `None` when the request is small or has no such timeouts.
///
/// The extension is rounded up to a power of two seconds, so that requests share a few sizes:
/// the SDK's HTTP client keeps a connector, with a connection pool and TLS configuration of its
/// own, for every distinct read timeout of a request and never drops it. One second per 64 KiB
/// exactly opened a pool per 64 KiB of size, up to about a thousand for S3 uploads (#174); this
/// way SQS and SNS requests use at most 5 extended timeouts and uploads up to 64 MiB 11. Keep any
/// other per-request timeout override to a few values for the same reason.
pub(crate) fn upload_timeouts(configured: Option<&TimeoutConfig>, bytes: usize) -> Option<TimeoutConfig> {
    let configured = configured.filter(|_| bytes >= UPLOAD_BYTES_PER_SECOND)?;
    let extra = transfer_time(bytes);
    // Only what is configured: unset fields of an override inherit the client's.
    let mut builder = TimeoutConfig::builder();
    if let Some(timeout) = configured.read_timeout() {
        builder = builder.read_timeout(timeout.saturating_add(extra));
    }
    if let Some(timeout) = configured.operation_attempt_timeout() {
        builder = builder.operation_attempt_timeout(timeout.saturating_add(extra));
    }
    if let Some(timeout) = configured.operation_timeout() {
        builder = builder.operation_timeout(timeout.saturating_add(extra));
    }
    let timeouts = builder.build();
    timeouts.has_timeouts().then_some(timeouts)
}

/// The buffer a payload is downloaded into: presized from the length the server announced, so
/// that it is filled without growing (growing by doubling copied a 64 MiB payload about 64 MiB
/// more and briefly needed close to twice its size), and refusing more than `max_bytes`.
pub(crate) struct PayloadBuffer {
    buffer: BytesMut,
    max_bytes: usize,
}

impl PayloadBuffer {
    /// A buffer for a payload of `content_length` bytes, if announced; refuses one over `max_bytes`.
    pub(crate) fn new(content_length: Option<u64>, max_bytes: usize) -> Result<Self> {
        if let Some(length) = content_length
            && length > max_bytes as u64
        {
            return Err(Error::Payload(format!("payload of {length} bytes exceeds the limit of {max_bytes} bytes")));
        }
        let capacity = content_length.map_or(0, |length| usize::try_from(length).unwrap_or(max_bytes));
        Ok(Self { buffer: BytesMut::with_capacity(capacity), max_bytes })
    }

    /// Appends a chunk of the payload.
    pub(crate) fn push(&mut self, chunk: &[u8]) -> Result<()> {
        if self.buffer.len() + chunk.len() > self.max_bytes {
            return Err(Error::Payload(format!("payload exceeds the limit of {} bytes", self.max_bytes)));
        }
        self.buffer.extend_from_slice(chunk);
        Ok(())
    }

    /// The payload.
    pub(crate) fn finish(self) -> Bytes {
        self.buffer.freeze()
    }
}

/// How to connect to AWS (or an AWS-compatible emulator).
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AwsConfig {
    /// Region; falls back to the standard provider chain (env, profile, IMDS).
    pub region: Option<String>,
    /// Custom endpoint, e.g. `http://localhost:4566` for MiniStack.
    pub endpoint_url: Option<String>,
    /// Named profile from `~/.aws/config`.
    pub profile: Option<String>,
    /// Static credentials; falls back to the standard provider chain.
    pub credentials: Option<StaticCredentials>,
    /// Account id; when unset it is looked up with STS `GetCallerIdentity` when needed.
    pub account_id: Option<String>,
    /// Application name added to the user agent.
    pub app_name: Option<String>,
    /// Per-call retry settings.
    pub retry: RetrySettings,
    /// Per-call timeouts.
    pub timeouts: TimeoutSettings,
    /// Use path-style S3 addressing (defaults to `true` when `endpoint_url` is set).
    pub s3_force_path_style: Option<bool>,
}

/// Checks an endpoint URL as the SDK will read it, and returns it without its user, password, query
/// and fragment: the SDK sends none of them, but quotes them in errors.
///
/// The error here doesn't quote it.
pub fn endpoint_without_secrets(endpoint: &str) -> Result<String> {
    let refusal = || {
        Error::config(
            "endpoint_url must be an http:// or https:// URL, such as http://localhost:4566, with special characters \
             in a user name or password percent-encoded",
        )
    };
    HttpRequest::empty().uri_mut().set_endpoint(endpoint).map_err(|_| refusal())?;
    let url = endpoint.split(['?', '#']).next().unwrap_or(endpoint);
    let (scheme, rest) = url.split_once("://").ok_or_else(refusal)?;
    let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    let host = authority.rsplit('@').next().unwrap_or(authority);
    let (name, port) = match host.rsplit_once(':') {
        Some((name, port)) if !port.ends_with(']') => (name, port),
        _ => (host, ""),
    };
    // No number for a port, or an @ behind the host: a password with a slash, a question mark or a #,
    // which ended the host too early.
    let behind = if path.is_empty() { &endpoint[url.len()..] } else { path };
    let port_is_valid = port.is_empty() || port.parse::<u16>().is_ok();
    let is_http = ["http", "https"].iter().any(|http| scheme.eq_ignore_ascii_case(http));
    if !is_http || name.is_empty() || !port_is_valid || behind.contains('@') {
        return Err(refusal());
    }
    Ok(format!("{scheme}://{host}{path}"))
}

/// The endpoint for one service (`aws_sdk_sqs`) of the environment or the profile.
///
/// One that is no URL does no harm until the service is used. The SDK then says so, and quotes what
/// is returned here in its place.
fn environment_endpoint(service: &str, sdk_config: &SdkConfig) -> Option<String> {
    let service = service.trim_start_matches("aws_sdk_").to_uppercase();
    let key = ServiceConfigKey::builder().service_id(&service).env("AWS_ENDPOINT_URL").profile("endpoint_url");
    let endpoint = key
        .build()
        .ok()
        .and_then(|key| sdk_config.service_config()?.load_config(key))
        .or_else(|| sdk_config.endpoint_url().map(str::to_owned))?;
    Some(
        endpoint_without_secrets(&endpoint).unwrap_or_else(|_| {
            format!("<AWS_ENDPOINT_URL, AWS_ENDPOINT_URL_{service} or endpoint_url of the AWS profile: no http:// or https:// URL>")
        }),
    )
}

/// Builds a [`Backend`] from an [`AwsConfig`]. `events` hears of credentials that cannot be loaded.
pub async fn connect(config: &AwsConfig, events: &Arc<EventBus>) -> Result<Backend> {
    let endpoint_url = config.endpoint_url.as_deref().map(endpoint_without_secrets).transpose()?;
    let provider_http = ProviderHttp::new();
    // Its HTTP client asks the instance metadata service for the region; the services get the SDK's own.
    let mut loader = aws_config::defaults(BehaviorVersion::latest()).http_client(provider_http.clone());
    if let Some(region) = &config.region {
        loader = loader.region(Region::new(region.clone()));
    }
    if let Some(profile) = &config.profile {
        loader = loader.profile_name(profile);
    }
    if let Some(endpoint) = &endpoint_url {
        loader = loader.endpoint_url(endpoint);
    }
    if let Some(credentials) = &config.credentials {
        loader = loader.credentials_provider(Credentials::new(
            credentials.access_key_id.clone(),
            credentials.secret_access_key.clone(),
            credentials.session_token.clone(),
            None,
            "fanferro-static",
        ));
    } else {
        // Never used: the credentials come from the cache below. The SDK signs nothing without a
        // provider, and would build its chain here.
        loader = loader.credentials_provider(Credentials::new("", "", None, None, "chain"));
    }
    let app_name = config.app_name.clone().unwrap_or_else(|| "fanferro".to_string());
    let app_name =
        AppName::new(app_name.clone()).map_err(|err| Error::config(format!("invalid app_name {app_name:?}: {err}")))?;
    loader = loader.app_name(app_name.clone());
    loader = loader.retry_config(retry_config(&config.retry)?);
    loader = loader.timeout_config(timeout_config(&config.timeouts)?);
    let sdk_config = loader.load().await;
    let region = sdk_config
        .region()
        .map(ToString::to_string)
        .ok_or_else(|| Error::config("no AWS region configured; pass region=... or set AWS_REGION"))?;

    // One for all clients.
    let credentials = config.credentials.is_none().then(|| {
        let chain = Chain::new(sdk_config.region().cloned(), config.profile.clone(), app_name, provider_http);
        Cache::new(chain, Arc::clone(events))
    });
    let mut sdk_config = sdk_config.into_builder();
    sdk_config.set_http_client(None);
    if let Some(credentials) = &credentials {
        sdk_config = sdk_config.identity_cache(credentials.clone());
    }
    let sdk_config = sdk_config.build();
    let refusals = Refusals(credentials);

    // A macro, since the services' configurations are types of their own.
    macro_rules! service_config {
        ($service:ident) => {
            service_config!($service, rate_limiter())
        };
        ($service:ident, $rate:expr) => {{
            let mut builder = $service::config::Builder::from(&sdk_config);
            let endpoint = endpoint_url.clone().or_else(|| environment_endpoint(stringify!($service), &sdk_config));
            builder.set_endpoint_url(endpoint);
            builder
                .retry_partition(retry_partition(stringify!($service), &$rate))
                .http_client(Connections::new(sdk_config.timeout_config()))
                .interceptor(refusals.clone())
                .retry_classifier(refusals.clone())
                .interceptor(Answers)
                .retry_classifier(Answers)
        }};
    }
    let sqs_rate = rate_limiter();
    let sqs_client = aws_sdk_sqs::Client::from_conf(service_config!(aws_sdk_sqs, sqs_rate).build());
    let sns_client = aws_sdk_sns::Client::from_conf(service_config!(aws_sdk_sns).build());
    let force_path_style = config.s3_force_path_style.unwrap_or(config.endpoint_url.is_some());
    let s3_config = service_config!(aws_sdk_s3).force_path_style(force_path_style);
    let sts_client = aws_sdk_sts::Client::from_conf(service_config!(aws_sdk_sts).build());

    let identity = AwsIdentity::new(sts_client);
    if let Some(account_id) = &config.account_id {
        identity.account_id.set(account_id.clone()).ok();
    }
    Ok(Backend {
        kind: BackendKind::Aws,
        region,
        endpoint_url,
        orphaned_polls: true,
        in_flight_limit: IN_FLIGHT_LIMIT,
        sqs: Arc::new(AwsSqs::new(sqs_client, retry_partition("sqs-receives", &sqs_rate))),
        sns: Arc::new(AwsSns::new(sns_client)),
        objects: Arc::new(AwsObjectStore::new(s3_config)),
        http: Arc::new(ReqwestFetch::default()),
        identity: Arc::new(identity),
    })
}

/// [`connect`] for tests that don't look at events.
#[cfg(test)]
async fn connect_for_test(config: &AwsConfig) -> Result<Backend> {
    connect(config, &Arc::new(EventBus::new(16))).await
}

/// The retry quota of a service's calls, for one client. A retry takes 14 tokens (5 after throttling). The SDK
/// gives them back when it succeeds, but of retries at the same time only the last one's; a call that succeeds at
/// once adds one.
///
/// It is there to spare a service that fails: once it is used up, calls fail without a retry. The SDK's own holds
/// 500 tokens for all clients of the process, and only calls that succeed fill it: of 60 calls whose connections
/// broke at once 25 failed for good, and after an outage had emptied it, a call that met a broken connection failed
/// too, for the next hundreds of calls. This one lets about 350 calls retry at once, and time fills it: in an outage
/// it allows some four retries per second (ten of throttled calls), and it is full again within two minutes.
fn retry_partition(name: &'static str, rate: &ClientRateLimiter) -> RetryPartition {
    let quota = TokenBucket::builder()
        .capacity(5_000)
        .refill_rate(50.0)
        .retry_cost(14)
        .timeout_retry_cost(14)
        .throttling_retry_cost(5)
        .build();
    RetryPartition::custom(name).token_bucket(quota).client_rate_limiter(rate.clone()).build()
}

/// What the adaptive mode slows a service's calls down with, as the SDK makes it.
fn rate_limiter() -> ClientRateLimiter {
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default();
    ClientRateLimiter::new(now.as_secs_f64())
}

fn retry_config(settings: &RetrySettings) -> Result<RetryConfig> {
    if settings.max_attempts == 0 {
        return Err(Error::config("retry.max_attempts must be at least 1"));
    }
    let base = match settings.mode {
        RetryMode::Standard => RetryConfig::standard(),
        RetryMode::Adaptive => RetryConfig::adaptive(),
    };
    Ok(base
        .with_max_attempts(settings.max_attempts)
        .with_initial_backoff(duration_from_secs(settings.initial_backoff, "retry.initial_backoff")?)
        .with_max_backoff(duration_from_secs(settings.max_backoff, "retry.max_backoff")?))
}

/// How long an answer may take to arrive once it began, for a server or a network that delivers a little at a time.
/// The SDK's stalled-stream protection cuts it off only when nothing comes at all.
const ARRIVAL: f64 = 50.0;

fn timeout_config(settings: &TimeoutSettings) -> Result<TimeoutConfig> {
    let mut builder = TimeoutConfig::builder();
    if let Some(secs) = settings.connect {
        builder = builder.connect_timeout(duration_from_secs(secs, "timeouts.connect")?);
    }
    if let Some(secs) = settings.read {
        builder = builder.read_timeout(duration_from_secs(secs, "timeouts.read")?);
    }
    if let Some(secs) = settings.operation {
        builder = builder.operation_timeout(duration_from_secs(secs, "timeouts.operation")?);
    }
    if let Some(secs) = settings.attempt.or_else(|| settings.read.map(|read| read + ARRIVAL)) {
        builder = builder.operation_attempt_timeout(duration_from_secs(secs, "timeouts.attempt")?);
    }
    Ok(builder.build())
}

/// A lookup of the account id that several callers may wait for.
type Lookup = futures::future::BoxFuture<'static, Result<String>>;

/// How long after it began a failed lookup still counts for those who join it.
const TOGETHER: Duration = Duration::from_secs(1);

/// STS-backed identity with a cached account id.
#[derive(Debug)]
struct AwsIdentity {
    client: aws_sdk_sts::Client,
    account_id: OnceCell<String>,
    /// The lookup in progress, which whoever asks meanwhile joins: one after the other, each would wait for an STS that
    /// does not answer. Its callers drive it, and it ends with the last of them.
    lookup: parking_lot::Mutex<Option<(WeakShared<Lookup>, tokio::time::Instant)>>,
}

impl AwsIdentity {
    fn new(client: aws_sdk_sts::Client) -> Self {
        Self { client, account_id: OnceCell::new(), lookup: parking_lot::Mutex::new(None) }
    }

    /// The lookup in progress, or a new one, and whether it had begun a while ago.
    fn lookup(&self) -> (Shared<Lookup>, bool) {
        let mut current = self.lookup.lock();
        if let Some((lookup, began)) = current.as_ref()
            && let Some(lookup) = lookup.upgrade().filter(|lookup| lookup.peek().is_none())
        {
            return (lookup, began.elapsed() > TOGETHER);
        }
        let call = self.client.get_caller_identity();
        let lookup = async move {
            let output = call.send().await.map_err(|err| map_sdk_error("sts", "GetCallerIdentity", err))?;
            Ok(output.account().unwrap_or_default().to_string())
        }
        .boxed()
        .shared();
        *current = lookup.downgrade().map(|lookup| (lookup, tokio::time::Instant::now()));
        (lookup, false)
    }
}

#[async_trait]
impl IdentityApi for AwsIdentity {
    async fn account_id(&self) -> Result<String> {
        if let Some(account_id) = self.account_id.get() {
            return Ok(account_id.clone());
        }
        let (lookup, late) = self.lookup();
        let mut found = lookup.await;
        if late && found.is_err() {
            // It began long before this caller asked. Its failure would come early here, and look like a quick answer to
            // those who tell a silent source by the time it takes (`Silences`).
            found = self.lookup().0.await;
        }
        let account_id = found?;
        Ok(self.account_id.get_or_init(|| async { account_id }).await.clone())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicIsize, Ordering};

    use futures::StreamExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::backend::{ReceiveRequest, SendRequest};
    use crate::error::AwsErrorKind;

    #[test]
    fn calls_have_a_read_timeout_by_default() {
        let timeouts = timeout_config(&TimeoutSettings::default()).unwrap();
        assert_eq!(timeouts.read_timeout(), Some(Duration::from_secs(10)));
        assert_eq!(timeouts.connect_timeout(), Some(Duration::from_millis(3100)));
        assert_eq!(timeouts.operation_attempt_timeout(), Some(Duration::from_secs(60)));
        let own = timeout_config(&TimeoutSettings { attempt: Some(5.0), ..TimeoutSettings::default() }).unwrap();
        assert_eq!(own.operation_attempt_timeout(), Some(Duration::from_secs(5)));
        let off = timeout_config(&TimeoutSettings { read: None, ..TimeoutSettings::default() }).unwrap();
        assert_eq!((off.read_timeout(), off.operation_attempt_timeout()), (None, None));
    }

    #[test]
    fn endpoints_are_read_as_the_sdk_does_and_shown_without_secrets() {
        for (endpoint, shown) in [
            ("http://localhost:4566", "http://localhost:4566"),
            ("HTTP://my_service:4566/", "HTTP://my_service:4566/"),
            ("http://[::1]:4566/aws/", "http://[::1]:4566/aws/"),
            ("http://[::1]", "http://[::1]"),
            ("https://user:hidden@proxy.example:8443/aws?key=hidden#hidden", "https://proxy.example:8443/aws"),
            ("http://127.0.0.1:9/?token=hidden@hidden", "http://127.0.0.1:9/"),
            ("http://user:hidden@hidden@proxy.example", "http://proxy.example"),
            ("http://queue.1:4566", "http://queue.1:4566"),
            ("http://user:hid%20den@proxy.example", "http://proxy.example"),
        ] {
            assert_eq!(endpoint_without_secrets(endpoint).unwrap(), shown, "{endpoint}");
        }
        let refused = [
            "",
            "http://user:12/hidden@proxy.example",
            "http://user:hidden?hidden@proxy.example",
            "http://hidden#hidden@proxy.example",
            "http://proxy.example:99999",
            "http://user:hidden@",
            "localhost:4566",
            "user:hidden@proxy.example",
            "//hidden",
            "ftp://hidden",
            "http://",
            "http://:1",
        ];
        let characters = [" ", "\n", "\u{e9}", "{", "|", "^", "\\", "/"]
            .map(|character| format!("http://user:hidden{character}hidden@proxy.example:4566"));
        for endpoint in refused.into_iter().map(str::to_owned).chain(characters).chain([
            "http://user:hidden@proxy.example:4566\n".to_owned(),
            " http://user:hidden@proxy.example:4566".to_owned(),
        ]) {
            let error = endpoint_without_secrets(&endpoint).expect_err(&endpoint).to_string();
            assert!(error.contains("must be an http://") && !error.contains("hidden"), "{error}");
        }
    }

    #[test]
    fn payload_buffers_are_presized_and_capped() {
        let chunks = [vec![1u8; 300], vec![2u8; 700]];
        let mut buffer = PayloadBuffer::new(Some(1000), 4096).unwrap();
        let start = buffer.buffer.as_ptr();
        for chunk in &chunks {
            buffer.push(chunk).unwrap();
        }
        assert_eq!(buffer.buffer.as_ptr(), start, "filled without growing");
        let payload = buffer.finish();
        assert_eq!(payload.len(), 1000);
        assert_eq!(&payload[..300], &chunks[0][..]);
        // No announced length: the buffer grows as chunks arrive.
        let mut growing = PayloadBuffer::new(None, 4096).unwrap();
        growing.push(&chunks[1]).unwrap();
        assert_eq!(&growing.finish()[..], &chunks[1][..]);
        let error = PayloadBuffer::new(Some(4097), 4096).err().unwrap();
        assert!(error.to_string().contains("payload of 4097 bytes exceeds the limit of 4096 bytes"), "{error}");
        // A server that sends more than it announced is still cut off at the limit.
        let mut lying = PayloadBuffer::new(Some(10), 500).unwrap();
        lying.push(&chunks[0]).unwrap();
        let error = lying.push(&chunks[0]).unwrap_err();
        assert!(error.to_string().contains("payload exceeds the limit of 500 bytes"), "{error}");
    }

    #[test]
    fn large_uploads_get_more_time() {
        let seconds = Duration::from_secs;
        let configured = TimeoutConfig::builder().read_timeout(seconds(10)).build();
        assert!(upload_timeouts(Some(&configured), 64 * 1024 - 1).is_none(), "small requests keep the timeouts");
        let extended = upload_timeouts(Some(&configured), 1024 * 1024).unwrap();
        assert_eq!(extended.read_timeout(), Some(seconds(26)), "one more second per 64 KiB");
        let extended = upload_timeouts(Some(&configured), 1024 * 1024 + 64 * 1024).unwrap();
        assert_eq!(extended.read_timeout(), Some(seconds(42)), "rounded up to a power of two");
        assert_eq!(extended.operation_attempt_timeout(), None, "unset timeouts are left to the client's");
        let all = TimeoutConfig::builder()
            .read_timeout(seconds(10))
            .operation_attempt_timeout(seconds(30))
            .operation_timeout(seconds(60))
            .build();
        let extended = upload_timeouts(Some(&all), 640 * 1024).unwrap();
        assert_eq!(extended.operation_attempt_timeout(), Some(seconds(46)));
        assert_eq!(extended.operation_timeout(), Some(seconds(76)));
        assert!(upload_timeouts(Some(&TimeoutConfig::builder().build()), 1024 * 1024).is_none());
        assert!(upload_timeouts(None, 1024 * 1024).is_none());
    }

    #[test]
    fn large_uploads_share_a_few_timeouts() {
        // The SDK keeps a connection pool per distinct read timeout (#174).
        let configured = TimeoutConfig::builder().read_timeout(Duration::from_secs(10)).build();
        let distinct = |max: usize| {
            (0..=max)
                .step_by(4 * 1024)
                .filter_map(|bytes| upload_timeouts(Some(&configured), bytes)?.read_timeout())
                .collect::<std::collections::BTreeSet<_>>()
                .len()
        };
        assert_eq!(distinct(1024 * 1024), 5, "SQS bodies up to 1 MiB");
        assert_eq!(distinct(64 * 1024 * 1024), 11, "payload uploads up to 64 MiB");
    }

    #[tokio::test]
    async fn a_call_without_a_response_times_out() {
        // The server takes requests and never answers: without a read timeout, the call would wait
        // for as long as the connection stays open.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut connections = Vec::new();
            while let Ok((connection, _)) = listener.accept().await {
                connections.push(connection);
            }
        });
        let config = AwsConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some(format!("http://{address}")),
            credentials: Some(StaticCredentials {
                access_key_id: "test".into(),
                secret_access_key: "test".into(),
                session_token: None,
            }),
            retry: RetrySettings { max_attempts: 1, ..RetrySettings::default() },
            timeouts: TimeoutSettings { read: Some(0.5), ..TimeoutSettings::default() },
            ..AwsConfig::default()
        };
        let backend = connect_for_test(&config).await.unwrap();
        let queue_url = format!("http://{address}/000000000000/q");
        let delete = backend.sqs.delete_message_batch(&queue_url, vec!["h".into()]);
        let error = tokio::time::timeout(Duration::from_secs(10), delete)
            .await
            .expect("the call times out instead of waiting for a response")
            .unwrap_err();
        assert_eq!(error.aws().map(|aws| aws.kind), Some(AwsErrorKind::Timeout), "{error:?}");
        server.abort();
    }

    /// A backend whose SQS closes the connection instead of answering for as many requests as the counter says.
    async fn breaking() -> (Backend, Arc<AtomicIsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let breaks = Arc::new(AtomicIsize::new(0));
        let left = breaks.clone();
        tokio::spawn(async move {
            while let Ok((mut connection, _)) = listener.accept().await {
                let left = left.clone();
                tokio::spawn(async move {
                    let mut request = [0; 8192];
                    // Each request comes in one piece.
                    while connection.read(&mut request).await.is_ok_and(|read| read > 0) {
                        if left.fetch_sub(1, Ordering::SeqCst) > 0 {
                            return;
                        }
                        let body = r#"{"QueueUrl":"http://q/1/q"}"#;
                        let answer = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n{body}", body.len());
                        connection.write_all(answer.as_bytes()).await.unwrap();
                    }
                });
            }
        });
        (answers::tests::connect(endpoint).await, breaks)
    }

    /// How many of so many calls fail, `at_once` of them at a time (each takes two of the process's file descriptors).
    async fn failures(backend: &Backend, calls: usize, at_once: usize) -> usize {
        let calls = futures::stream::iter(0..calls).map(|_| backend.sqs.get_queue_url("q", None));
        calls.buffer_unordered(at_once).filter(|result| std::future::ready(result.is_err())).count().await
    }

    #[tokio::test]
    async fn many_calls_whose_connections_break_at_once_are_all_retried() {
        let (backend, breaks) = breaking().await;
        breaks.store(40, Ordering::SeqCst);
        assert_eq!(failures(&backend, 40, 40).await, 0);
    }

    #[tokio::test]
    async fn an_outage_uses_up_the_retries_only_for_seconds() {
        let (backend, breaks) = breaking().await;
        breaks.store(isize::MAX, Ordering::SeqCst);
        assert_eq!(failures(&backend, 500, 20).await, 500);
        let tried = isize::MAX - breaks.load(Ordering::SeqCst);
        assert!((850..950).contains(&tried), "the quota bounds the retries: {tried} calls");
        tokio::time::sleep(Duration::from_secs(2)).await;
        breaks.store(1, Ordering::SeqCst);
        assert_eq!(failures(&backend, 1, 1).await, 0, "retried again soon after");
    }

    #[tokio::test]
    async fn receives_that_fail_leave_the_other_calls_their_retries() {
        let (backend, breaks) = breaking().await;
        breaks.store(isize::MAX, Ordering::SeqCst);
        let receives = futures::stream::iter(0..500).map(|_| {
            backend.sqs.receive_messages(ReceiveRequest {
                queue_url: "http://q/1/q".into(),
                max_messages: 10,
                wait_time: Duration::ZERO,
                visibility_timeout: None,
                attempt_id: None,
                repeats: true,
                unanswered: None,
            })
        });
        assert!(receives.buffer_unordered(20).all(|result| std::future::ready(result.is_err())).await);
        breaks.store(40, Ordering::SeqCst);
        assert_eq!(failures(&backend, 40, 40).await, 0);
    }

    #[tokio::test]
    async fn a_payload_download_that_breaks_off_can_be_retried() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // S3 starts the response, then the connection breaks (a reset, a stalled transfer cut off).
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut connection, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 4096];
            let _ = connection.read(&mut request).await.unwrap();
            let head = "HTTP/1.1 200 OK\r\nETag: \"e\"\r\nContent-Length: 1000\r\nContent-Type: application/octet-stream\r\n\r\n";
            connection.write_all(head.as_bytes()).await.unwrap();
            connection.write_all(&[b'x'; 10]).await.unwrap();
        });
        let config = AwsConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some(format!("http://{address}")),
            credentials: Some(StaticCredentials {
                access_key_id: "test".into(),
                secret_access_key: "test".into(),
                session_token: None,
            }),
            retry: RetrySettings { max_attempts: 1, ..RetrySettings::default() },
            ..AwsConfig::default()
        };
        let backend = connect_for_test(&config).await.unwrap();
        let error = backend.objects.get_object("payloads", "key", 1 << 20, None, true).await.unwrap_err();
        assert!(error.is_retryable(), "{error:?}");
        server.await.unwrap();
    }

    /// A client of a server that answers each request with `length` bytes, one every half a second.
    async fn trickling(head: &'static str, length: usize) -> Backend {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (mut connection, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let _ = connection.read(&mut [0u8; 4096]).await;
                    let head = format!("HTTP/1.1 200 OK\r\n{head}Content-Length: {length}\r\n\r\n");
                    let _ = connection.write_all(head.as_bytes()).await;
                    for _ in 0..length {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        if connection.write_all(b" ").await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        let config = AwsConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some(format!("http://{address}")),
            credentials: Some(StaticCredentials {
                access_key_id: "test".into(),
                secret_access_key: "test".into(),
                session_token: None,
            }),
            retry: RetrySettings { max_attempts: 1, ..RetrySettings::default() },
            ..AwsConfig::default()
        };
        connect_for_test(&config).await.unwrap()
    }

    /// An STS that takes 300 ms for each answer and fails the first; counts the requests.
    async fn slow_sts(delay: Duration) -> (Backend, Arc<AtomicIsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(AtomicIsize::new(0));
        let counted = requests.clone();
        tokio::spawn(async move {
            loop {
                let (mut connection, _) = listener.accept().await.unwrap();
                let counted = counted.clone();
                tokio::spawn(async move {
                    let _ = connection.read(&mut [0u8; 4096]).await;
                    let first = counted.fetch_add(1, Ordering::SeqCst) == 0;
                    tokio::time::sleep(delay).await;
                    let (status, body) = if first {
                        (
                            "500 Internal Server Error",
                            "<ErrorResponse><Error><Code>InternalFailure</Code></Error><RequestId>r</RequestId></ErrorResponse>",
                        )
                    } else {
                        (
                            "200 OK",
                            "<GetCallerIdentityResponse><GetCallerIdentityResult><Account>123456789012</Account></GetCallerIdentityResult></GetCallerIdentityResponse>",
                        )
                    };
                    let length = body.len();
                    let answer = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: text/xml\r\nConnection: close\r\nContent-Length: {length}\r\n\r\n{body}"
                    );
                    let _ = connection.write_all(answer.as_bytes()).await;
                });
            }
        });
        let config = AwsConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some(format!("http://{address}")),
            credentials: Some(StaticCredentials {
                access_key_id: "test".into(),
                secret_access_key: "test".into(),
                session_token: None,
            }),
            retry: RetrySettings { max_attempts: 1, ..RetrySettings::default() },
            ..AwsConfig::default()
        };
        (connect_for_test(&config).await.unwrap(), requests)
    }

    #[tokio::test]
    async fn whoever_needs_the_account_at_once_shares_one_lookup_and_its_failure() {
        let (backend, requests) = slow_sts(Duration::from_millis(300)).await;
        let ask = |callers: usize| futures::future::join_all((0..callers).map(|_| backend.identity.account_id()));
        assert!(ask(10).await.iter().all(Result::is_err));
        assert_eq!(requests.load(Ordering::SeqCst), 1, "one after the other, each would wait for STS");
        // The next ones ask again, and a caller that goes away takes the lookup from nobody.
        let gone = tokio::time::timeout(Duration::from_millis(100), backend.identity.account_id());
        let (gone, others) = tokio::join!(gone, ask(5));
        assert!(gone.is_err());
        assert!(others.iter().all(|account| account.as_deref().ok() == Some("123456789012")), "{others:?}");
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        assert_eq!(ask(1).await[0].as_deref().ok(), Some("123456789012"));
        assert_eq!(requests.load(Ordering::SeqCst), 2, "kept from then on");
    }

    /// One that comes at the end of a lookup would fail at once, as if STS had answered.
    #[tokio::test]
    async fn a_failure_of_the_account_lookup_began_after_whoever_gets_it_asked() {
        let (backend, requests) = slow_sts(Duration::from_millis(1500)).await;
        let first = backend.identity.account_id();
        let later = async {
            tokio::time::sleep(TOGETHER + Duration::from_millis(100)).await;
            futures::future::join_all((0..5).map(|_| backend.identity.account_id())).await
        };
        let (first, later) = tokio::join!(first, later);
        assert!(first.is_err());
        assert!(later.iter().all(|account| account.as_deref().ok() == Some("123456789012")), "{later:?}");
        assert_eq!(requests.load(Ordering::SeqCst), 2, "one more for all of them");
    }

    #[tokio::test]
    async fn answers_that_trickle_in_do_not_take_forever() {
        let backend = trickling("ETag: \"e\"\r\n", 1 << 14).await;
        tokio::time::pause();
        let began = tokio::time::Instant::now();
        let error = backend.objects.get_object("payloads", "key", 1 << 20, None, true).await.unwrap_err();
        assert_eq!(error.aws().unwrap().kind, AwsErrorKind::Timeout, "{error:?}");
        assert!((300..310).contains(&began.elapsed().as_secs()), "{:?}", began.elapsed());

        let backend = trickling("x-amzn-RequestId: 1\r\nContent-Type: application/x-amz-json-1.0\r\n", 1 << 14).await;
        let began = tokio::time::Instant::now();
        let request = SendRequest { body: "m".into(), ..SendRequest::default() };
        let error = backend.sqs.send_message("http://sqs/1/q", request).await.unwrap_err();
        assert_eq!(error.aws().unwrap().kind, AwsErrorKind::Timeout, "{error:?}");
        assert!((60..65).contains(&began.elapsed().as_secs()), "{:?}", began.elapsed());

        // Slow, but not too slow.
        let backend = trickling("ETag: \"e\"\r\n", 500).await;
        assert_eq!(backend.objects.get_object("payloads", "key", 1 << 20, None, true).await.unwrap().len(), 500);
    }

    #[tokio::test]
    async fn the_checksum_of_a_payload_is_checked_unless_the_caller_does() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // S3 answers with the checksum of another payload: only a download that hashes it can notice.
        for verify_checksum in [true, false] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut connection, _) = listener.accept().await.unwrap();
                let mut request = [0u8; 4096];
                let length = connection.read(&mut request).await.unwrap();
                let checksum = "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="; // of nothing
                let head = format!(
                    "HTTP/1.1 200 OK\r\nETag: \"e\"\r\nContent-Length: 4\r\nx-amz-checksum-sha256: {checksum}\r\n\r\n"
                );
                connection.write_all(format!("{head}data").as_bytes()).await.unwrap();
                String::from_utf8_lossy(&request[..length]).to_ascii_lowercase()
            });
            let config = AwsConfig {
                region: Some("us-east-1".into()),
                endpoint_url: Some(format!("http://{address}")),
                credentials: Some(StaticCredentials {
                    access_key_id: "test".into(),
                    secret_access_key: "test".into(),
                    session_token: None,
                }),
                retry: RetrySettings { max_attempts: 1, ..RetrySettings::default() },
                ..AwsConfig::default()
            };
            let backend = connect_for_test(&config).await.unwrap();
            let fetched = backend.objects.get_object("payloads", "key", 1 << 20, None, verify_checksum).await;
            assert_eq!(fetched.is_err(), verify_checksum, "{fetched:?}");
            assert_eq!(server.await.unwrap().contains("x-amz-checksum-mode: enabled"), verify_checksum);
        }
    }

    #[tokio::test]
    async fn a_bucket_hidden_behind_403_is_found_only_with_known_credentials() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // HeadBucket answers 403 without a body both for a bucket of another account and for
        // credentials S3 does not know: provisioning reported the bucket as found with the latter
        // (docs/parity P1). The answer to GetBucketLocation tells them apart.
        async fn s3(location_status: &str, location_code: &str, owner: Option<&str>) -> Result<bool> {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let answer = if location_code.is_empty() {
                format!("HTTP/1.1 {location_status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            } else {
                let body = format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{location_code}</Code><Message>m</Message><RequestId>r</RequestId></Error>"
                );
                format!(
                    "HTTP/1.1 {location_status}\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
            };
            let expected_header = owner.map(|owner| format!("x-amz-expected-bucket-owner: {owner}\r\n"));
            let server = tokio::spawn(async move {
                for _ in 0..2 {
                    let (mut connection, _) = listener.accept().await.unwrap();
                    let mut request = [0u8; 4096];
                    let read = connection.read(&mut request).await.unwrap();
                    let text = String::from_utf8_lossy(&request[..read]).to_ascii_lowercase();
                    if let Some(header) = &expected_header
                        && !text.contains(header.as_str())
                    {
                        // Without the owner condition, S3 would not have checked the owner.
                        let response = "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                        connection.write_all(response.as_bytes()).await.unwrap();
                        continue;
                    }
                    let response = if request[..read].starts_with(b"HEAD ") {
                        "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
                    } else {
                        answer.clone()
                    };
                    connection.write_all(response.as_bytes()).await.unwrap();
                }
            });
            let config = AwsConfig {
                region: Some("us-east-1".into()),
                endpoint_url: Some(format!("http://{address}")),
                credentials: Some(StaticCredentials {
                    access_key_id: "test".into(),
                    secret_access_key: "test".into(),
                    session_token: None,
                }),
                retry: RetrySettings { max_attempts: 1, ..RetrySettings::default() },
                ..AwsConfig::default()
            };
            let backend = connect_for_test(&config).await.unwrap();
            let exists = backend.objects.bucket_exists("payloads", owner).await;
            server.abort();
            exists
        }
        let error = s3("403 Forbidden", "InvalidAccessKeyId", None).await.unwrap_err();
        assert_eq!(error.aws().map(|aws| aws.kind), Some(AwsErrorKind::AccessDenied), "{error:?}");
        assert_eq!(error.aws().and_then(|aws| aws.code.as_deref()), Some("InvalidAccessKeyId"));
        assert!(s3("403 Forbidden", "SignatureDoesNotMatch", None).await.is_err());
        // Another account's bucket, or no permission to ask: it exists.
        assert!(s3("403 Forbidden", "AccessDenied", None).await.unwrap());
        assert!(s3("200 OK", "", None).await.unwrap());
        // With an expected owner (sent on both requests), access denied fails: the bucket may
        // belong to another account.
        let owner = Some("123456789012");
        let error = s3("403 Forbidden", "AccessDenied", owner).await.unwrap_err();
        assert_eq!(error.aws().and_then(|aws| aws.code.as_deref()), Some("AccessDenied"), "{error:?}");
        assert!(!s3("404 Not Found", "NoSuchBucket", owner).await.unwrap());
    }
}
