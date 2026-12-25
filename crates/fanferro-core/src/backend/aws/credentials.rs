//! The client's credentials: which ones a request is signed with, and when they are loaded again.
//!
//! [`Cache`] stands in for the SDK's identity cache, for credentials of the chain only (static ones
//! stay with the SDK's), and is shared by the clients of SQS, SNS, S3 and STS. The SDK's loads new
//! credentials in the calls themselves, so that a source that hangs holds one of them up, and rests
//! for 60 to 90 seconds after a failure even when the credentials have expired. Here (ADR 0026):
//!
//! * Credentials are loaded again well before they expire ([`refresh_at`]), by a task that no call
//!   waits for. There is no timer: a call that finds the time has come starts the load, so an idle
//!   client asks nobody.
//! * When that fails, calls go on with what they have, and one of them tries again later
//!   ([`State::rest`]). They wait for a load, and fail with it, only without valid credentials.
//! * All calls share one load. It belongs to none of them: one that is cancelled or times out leaves
//!   it running for the others.
//! * Credentials that AWS refuses are loaded again ([`Refusals`]), at once the first time; when it
//!   refuses what came too, after a rest that grows from [`REFUSED_REST`] to [`MAX_REST`].
//! * One event tells that loading fails, one more that the credentials in hand have expired
//!   meanwhile, and one that it works again.
//!
//! The policy is the same as in dynamoxy, which this code comes from (its ADR 0063).

use std::error::Error as StdError;
use std::fmt;
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use aws_credential_types::Credentials;
use aws_credential_types::credential_feature::AwsCredentialFeature;
use aws_smithy_runtime::client::orchestrator::InvalidateResolvedIdentity;
use aws_smithy_runtime::client::retries::TokenBucket;
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::identity::{
    Identity, IdentityFuture, ResolveCachedIdentity, SharedIdentityResolver,
};
use aws_smithy_runtime_api::client::interceptors::Intercept;
use aws_smithy_runtime_api::client::interceptors::context::{
    AfterDeserializationInterceptorContextRef, BeforeTransmitInterceptorContextRef, FinalizerInterceptorContextMut,
    InterceptorContext,
};
use aws_smithy_runtime_api::client::retries::classifiers::{ClassifyRetry, RetryAction, RetryClassifierPriority};
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use aws_smithy_types::config_bag::{ConfigBag, Storable, StoreReplace};
use aws_smithy_types::error::metadata::{ErrorMetadata, ProvideErrorMetadata};
use parking_lot::{Mutex, MutexGuard};
use rand::RngExt as _;
use tokio::sync::watch;
use tokio::task::AbortHandle;
use tokio::time::Instant;

use super::credential_source::Exchange;
use crate::error::{AwsError, AwsErrorKind, CREDENTIAL_REFUSALS, Error};
use crate::events::{Event, EventBus, EventKind};

/// The longest that credentials are loaded ahead of their expiry.
const LEAD: Duration = Duration::from_secs(15 * 60);
/// When one load ends that got no answer. The SDK's sources make up to three attempts within it;
/// for a `credential_process` it is the only limit.
const LOAD_TIMEOUT: Duration = Duration::from_secs(30);
/// The longest rest between failed loads while the credentials in hand are valid.
const MAX_REST: Duration = Duration::from_secs(60);
/// The longest rest between failed loads that calls are waiting for.
const MAX_REST_WITHOUT: Duration = Duration::from_secs(2);
/// A call that waited this long for credentials in vain is not tried again.
const MAX_WAITED: Duration = Duration::from_secs(15);
/// How long credentials that a source hands out after their expiry are used before it is asked again.
const EXPIRED_REST: Duration = Duration::from_secs(10);
/// The rest between the first and the second load for a refusal by AWS: it doubles with each up to
/// [`MAX_REST`]. Also when the source hands out others each time, as STS does: AWS may refuse them
/// all (those of a region that the account has not enabled).
const REFUSED_REST: Duration = Duration::from_secs(10);
/// Without a load for a refusal for this long, the next one is the first again.
const REFUSED_CALM: Duration = Duration::from_secs(2 * 60);

/// Why credentials could not be loaded. The message is fanferro's own: what a source answered or
/// printed may hold secrets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadFailure {
    /// What happened, and what to do about it.
    pub message: String,
    /// [`AwsErrorKind::Network`] or [`AwsErrorKind::Timeout`] when a later load may succeed with
    /// nothing changed, [`AwsErrorKind::AccessDenied`] when it takes a person.
    pub kind: AwsErrorKind,
}

impl LoadFailure {
    /// The source is away for now.
    pub fn passing(message: impl Into<String>) -> Self {
        Self { message: message.into(), kind: AwsErrorKind::Network }
    }

    /// The source gave no answer in time.
    pub fn timed_out(message: impl Into<String>) -> Self {
        Self { message: message.into(), kind: AwsErrorKind::Timeout }
    }

    /// There are no credentials until somebody changes something.
    pub fn lasting(message: impl Into<String>) -> Self {
        Self { message: message.into(), kind: AwsErrorKind::AccessDenied }
    }
}

impl fmt::Display for LoadFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cannot load AWS credentials: {}", self.message)
    }
}

impl StdError for LoadFailure {}

/// Where credentials come from.
#[async_trait]
pub trait Source: fmt::Debug + Send + Sync {
    /// Loads them, telling `exchange` of each request. `worked`: they were loaded before, so the
    /// configuration is right.
    async fn load(&self, exchange: &Exchange, worked: bool) -> Result<Credentials, LoadFailure>;
}

/// When credentials that are valid for `left` are to be loaded again, from now: [`LEAD`] before they
/// expire or halfway, whichever is later. Up to a fifth of the lead less, so that processes that
/// started together do not ask together.
fn refresh_at(left: Duration, jitter: f64) -> Duration {
    left.saturating_sub(LEAD.min(left / 2).mul_f64(1.0 - 0.2 * jitter)).max(Duration::from_millis(500))
}

/// The rest after the `failures`th failed load in a row: `first`, doubling.
fn backoff(first: Duration, failures: u32) -> Duration {
    first.saturating_mul(1 << failures.saturating_sub(1).min(16))
}

fn key_of(credentials: &Credentials) -> (&str, Option<&str>) {
    (credentials.access_key_id(), credentials.session_token())
}

/// Credentials in hand.
#[derive(Debug)]
struct Held {
    identity: Identity,
    credentials: Credentials,
    /// Until when they are used without waiting for others (`None`: they do not expire).
    until: Option<SystemTime>,
    /// From when on others are loaded.
    refresh: Option<SystemTime>,
    /// They had expired when they were loaded, and are used all the same.
    stale: bool,
    /// They stay in use after their expiry while the source does not answer: the instance metadata
    /// service extends credentials that it cannot renew ("static stability" of the AWS SDKs).
    outlast: bool,
    /// AWS refused them, and the load for that runs: calls that were refused wait for it. Others go
    /// on, since AWS may accept theirs (it may have refused those of one region only).
    refused: bool,
}

impl Held {
    fn expired(&self, now: SystemTime) -> bool {
        self.until.is_some_and(|until| now >= until)
    }

    /// How long they are still valid (`None`: they expired, or never do).
    fn left(&self, now: SystemTime) -> Option<Duration> {
        self.until?.duration_since(now).ok().filter(|left| !left.is_zero())
    }
}

/// One load, which any number of calls wait for.
#[derive(Debug)]
struct Load {
    outcome: watch::Sender<Option<Result<(), LoadFailure>>>,
    started: SystemTime,
    exchange: Exchange,
    task: OnceLock<AbortHandle>,
}

impl Load {
    /// Waits for its end.
    async fn ended(&self) -> Result<(), LoadFailure> {
        let mut outcome = self.outcome.subscribe();
        // The load has the sender, and always sends.
        outcome.wait_for(Option::is_some).await.map_or(Ok(()), |outcome| outcome.clone().unwrap_or(Ok(())))
    }
}

/// What the next attempt of a call waits for that AWS refused.
#[derive(Clone, Debug)]
struct Renewal {
    rejected: Credentials,
    /// The load that the refusal started, or found. It may have ended before the attempt begins. `None`
    /// once it failed: the attempt after that has another one.
    load: Option<Arc<Load>>,
}

/// What was told of the loads that fail.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Told {
    #[default]
    Nothing,
    /// That they fail.
    Failing,
    /// Also that calls have no valid credentials.
    Without,
}

#[derive(Debug, Default)]
struct State {
    held: Option<Held>,
    load: Option<Arc<Load>>,
    /// Failed loads since the last one that succeeded, and when the last load ended.
    failures: u32,
    ended: Option<Instant>,
    /// Loads in a row because AWS refused the credentials, and when the last one was asked for.
    reloads: u32,
    reloaded: Option<Instant>,
    told: Told,
    /// Whether any load succeeded.
    worked: bool,
}

/// What a call needs before it can sign its request.
enum Need {
    Nothing,
    /// Others are due, but nobody has to wait for them.
    Refresh,
    /// There are none that can be used.
    Credentials,
}

impl State {
    fn need(&self, now: SystemTime) -> Need {
        let Some(held) = &self.held else { return Need::Credentials };
        if held.expired(now) && !(held.outlast && self.failures > 0) {
            Need::Credentials
        } else if held.refresh.is_some_and(|refresh| now >= refresh) && self.rest(now, false).is_zero() {
            Need::Refresh
        } else {
            Need::Nothing
        }
    }

    /// How long no load may start yet. After failures, a source gets time to recover, but is asked
    /// several times before the credentials in hand expire, and soon when calls wait (`waited`).
    fn rest(&self, now: SystemTime, waited: bool) -> Duration {
        let (Some(ended), 1..) = (self.ended, self.failures) else { return Duration::ZERO };
        let rest = if waited {
            backoff(Duration::from_millis(100), self.failures).min(MAX_REST_WITHOUT)
        } else {
            let left = self.held.as_ref().and_then(|held| held.left(now));
            backoff(Duration::from_secs(1), self.failures).min(left.map_or(MAX_REST, |left| MAX_REST.min(left / 4)))
        };
        rest.saturating_sub(ended.elapsed())
    }

    /// Takes the credentials of a load that succeeded. Not expired ones while those in hand are
    /// valid: the source has nothing better yet.
    fn hold(&mut self, credentials: Credentials, now: SystemTime) -> Result<(), LoadFailure> {
        let left = credentials.expiry().map(|expiry| expiry.duration_since(now).unwrap_or_default());
        if left.is_some_and(|left| left.is_zero())
            && self.held.as_ref().is_some_and(|held| !held.refused && !held.stale && !held.expired(now))
        {
            return Err(LoadFailure::passing("the source handed out credentials that have expired already"));
        }
        let (until, refresh) = match left {
            None => (None, None),
            // Expired by this host's clock, which may be ahead: AWS decides.
            Some(Duration::ZERO) => (None, Some(now + EXPIRED_REST)),
            Some(left) => (credentials.expiry(), Some(now + refresh_at(left, rand::rng().random_range(0.0..1.0)))),
        };
        let features = credentials.get_property::<Vec<AwsCredentialFeature>>();
        let outlast = features.is_some_and(|features| features.contains(&AwsCredentialFeature::CredentialsImds));
        self.held = Some(Held {
            identity: credentials.clone().into(),
            credentials,
            until,
            refresh,
            stale: left.is_some_and(|left| left.is_zero()),
            outlast,
            refused: false,
        });
        self.worked = true;
        Ok(())
    }

    /// The event that tells of a load that ended, if any does.
    fn report(&mut self, now: SystemTime, failure: Option<&LoadFailure>) -> Option<Event> {
        let Some(failure) = failure else {
            if std::mem::take(&mut self.told) == Told::Nothing {
                return None;
            }
            let left = self.held.as_ref().and_then(|held| held.left(now));
            return Some(
                Event::new(EventKind::CredentialsRecovered, "AWS credentials are loaded again")
                    .field_opt("expires_in", left.map(|left| left.as_secs_f64())),
            );
        };
        // Credentials that never expire, or outlast their expiry, are valid here.
        let valid = self.held.as_ref().filter(|held| !held.expired(now) || held.outlast);
        let told = if valid.is_some() { Told::Failing } else { Told::Without };
        if self.told == told || self.told == Told::Without {
            return None;
        }
        self.told = told;
        let left = valid.and_then(|held| held.left(now));
        let what = match (valid, left) {
            (Some(_), Some(left)) => {
                format!("calls go on with the ones in hand, which expire in {}", rounded(left))
            }
            (Some(_), None) => "calls go on with the ones in hand".to_owned(),
            (None, _) => "calls to AWS fail until it works".to_owned(),
        };
        let error = AwsError::new("credentials", "Load", failure.kind, &failure.message);
        Some(
            Event::new(EventKind::CredentialsLoadFailed, format!("cannot load new AWS credentials; {what}"))
                .field("valid", valid.is_some())
                .field_opt("expires_in", left.map(|left| left.as_secs_f64()))
                .error(&Error::from(error)),
        )
    }
}

fn rounded(time: Duration) -> String {
    match time.as_secs() {
        seconds @ 0..120 => format!("{seconds} s"),
        seconds => format!("{} min", seconds / 60),
    }
}

#[derive(Debug)]
struct Shared {
    source: Arc<dyn Source>,
    events: Arc<EventBus>,
    /// The host's clock, or a test's.
    now: fn() -> SystemTime,
    state: Mutex<State>,
    /// The process that the client belongs to.
    pid: u32,
}

impl Drop for Shared {
    // The client is gone: nobody needs what is still loading. Not in a child of fork(), where the
    // runtime of the task has no threads, and may be locked by one of them for good.
    fn drop(&mut self) {
        if self.pid != std::process::id() {
            return;
        }
        if let Some(task) = self.state.get_mut().load.as_ref().and_then(|load| load.task.get()) {
            task.abort();
        }
    }
}

/// Ends its load however its task ends: with an outcome, by a panic of a provider, or dropped with
/// the runtime.
struct Running {
    shared: Weak<Shared>,
    load: Arc<Load>,
    outcome: Option<Result<Credentials, LoadFailure>>,
}

impl Running {
    fn end(mut self, outcome: Result<Credentials, LoadFailure>) {
        self.outcome = Some(outcome);
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let panicked = std::thread::panicking();
        let loaded = self.outcome.take();
        // Not of a load that is dropped with the runtime.
        let told = loaded.is_some() || panicked;
        let failure = if panicked { self.load.exchange.panicked() } else { "loading them was interrupted".to_owned() };
        let interrupted = LoadFailure::passing(failure);
        let mut outcome = Err(interrupted.clone());
        if let Some(shared) = self.shared.upgrade() {
            let now = (shared.now)();
            let mut state = shared.state.lock();
            // Not a load that was given up for another.
            if state.load.as_ref().is_some_and(|load| Arc::ptr_eq(load, &self.load)) {
                state.load = None;
                state.ended = Some(Instant::now());
                outcome = loaded.unwrap_or(Err(interrupted)).and_then(|credentials| state.hold(credentials, now));
                if outcome.is_ok() {
                    state.failures = 0;
                } else {
                    state.failures = state.failures.saturating_add(1);
                    // AWS decides again: they are all there is. The source had no say about a
                    // refusal, so the next one is worth a load.
                    if state.held.as_mut().is_some_and(|held| std::mem::take(&mut held.refused)) {
                        state.reloaded = None;
                    }
                }
                let stale = state.held.as_ref().filter(|held| held.stale).map(|_| {
                    LoadFailure::passing(
                        "the source handed out credentials that have expired already (or this host's clock is ahead)",
                    )
                });
                let failure = outcome.as_ref().err().or(stale.as_ref());
                let event = if told { state.report(now, failure) } else { None };
                drop(state);
                if let Some(event) = event {
                    shared.events.emit(event.kind, || event);
                }
            }
        }
        self.load.outcome.send_replace(Some(outcome));
    }
}

/// The credentials of a client's requests. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Cache(Arc<Shared>);

impl Cache {
    /// Credentials of `source`; `events` hears when they cannot be loaded, and when they can again.
    pub fn new(source: impl Source + 'static, events: Arc<EventBus>) -> Self {
        Self::with_clock(source, events, SystemTime::now)
    }

    fn with_clock(source: impl Source + 'static, events: Arc<EventBus>, now: fn() -> SystemTime) -> Self {
        Self(Arc::new(Shared {
            source: Arc::new(source),
            events,
            now,
            state: Mutex::default(),
            pid: std::process::id(),
        }))
    }

    /// AWS refused `credentials`, perhaps because they `expired`: they are loaded again, which the next
    /// attempt of the call waits for. Not when others are in hand by now, nor while that rests, since the last load for
    /// a refusal did not help.
    fn refused(&self, credentials: &Credentials, expired: bool) -> (Verdict, Option<Renewal>) {
        let renewal = |load| Some(Renewal { rejected: credentials.clone(), load: Some(load) });
        let mut state = self.0.state.lock();
        let away = state.failures > 0;
        let State { held, load, reloads, reloaded, .. } = &mut *state;
        let Some(held) = held else { return (Verdict::Renews, None) };
        if key_of(&held.credentials) != key_of(credentials) {
            return (Verdict::Renews, None);
        }
        if held.refused {
            return (Verdict::Renews, load.clone().and_then(renewal));
        }
        let since = reloaded.map_or(REFUSED_CALM, |reloaded| reloaded.elapsed());
        if since >= REFUSED_CALM {
            *reloads = 0;
        } else if since < backoff(REFUSED_REST, *reloads).min(MAX_REST) {
            // Temporary ones that expired are replaced sooner or later.
            let passes = away || (expired && held.credentials.expiry().is_some());
            return (if passes { Verdict::Passes } else { Verdict::Lasts }, None);
        }
        held.refused = true;
        *reloads += 1;
        *reloaded = Some(Instant::now());
        // With the lock, or another refusal would find that the credentials are loaded, and no load.
        (Verdict::Renews, renewal(self.join_with(state, true).0))
    }

    /// Starts a load (`load`, which the state has already) after `rest`.
    fn start(&self, load: &Arc<Load>, rest: Duration, worked: bool) {
        let running = Running { shared: Arc::downgrade(&self.0), load: Arc::clone(load), outcome: None };
        let source = Arc::clone(&self.0.source);
        let task = tokio::spawn(async move {
            if !rest.is_zero() {
                tokio::time::sleep(rest).await;
            }
            let exchange = running.load.exchange.clone();
            let outcome = tokio::time::timeout(LOAD_TIMEOUT, source.load(&exchange, worked)).await;
            running.end(outcome.unwrap_or_else(|_| {
                let seconds = LOAD_TIMEOUT.as_secs();
                Err(LoadFailure::timed_out(format!("not loaded within {seconds} seconds: {}", exchange.awaited())))
            }));
        });
        let _ = load.task.set(task.abort_handle());
    }

    /// The load to wait for: the one that runs, or a new one. The second value says that it ran
    /// already.
    fn join(&self, waited: bool) -> (Arc<Load>, bool) {
        self.join_with(self.0.state.lock(), waited)
    }

    fn join_with(&self, mut state: MutexGuard<'_, State>, waited: bool) -> (Arc<Load>, bool) {
        let now = (self.0.now)();
        // A load ends within `LOAD_TIMEOUT` unless the process was frozen with it (AWS Lambda between
        // two invocations): its connection is dead, so it is given up.
        let lost =
            |load: &Load| now.duration_since(load.started).is_ok_and(|age| age > LOAD_TIMEOUT + 2 * MAX_REST_WITHOUT);
        let given_up = state.load.take_if(|load| lost(load));
        if let Some(load) = &state.load {
            return (Arc::clone(load), true);
        }
        (self.begin(state, now, waited, given_up), false)
    }

    /// Starts a load, of which there is none, but perhaps one that was `given_up`.
    fn begin(
        &self,
        mut state: MutexGuard<'_, State>,
        now: SystemTime,
        waited: bool,
        given_up: Option<Arc<Load>>,
    ) -> Arc<Load> {
        let load = Arc::new(Load {
            outcome: watch::Sender::new(None),
            started: now,
            exchange: Exchange::default(),
            task: OnceLock::new(),
        });
        let rest = state.rest(now, waited);
        let worked = state.worked;
        state.load = Some(Arc::clone(&load));
        // Without the lock: a runtime that is shutting down drops the task, and ends the load, here.
        drop(state);
        if let Some(task) = given_up.as_ref().and_then(|load| load.task.get()) {
            task.abort();
        }
        self.start(&load, rest, worked);
        load
    }

    /// The credentials in hand, when a call can go on with them at once.
    fn at_hand(&self) -> Option<Identity> {
        let now = (self.0.now)();
        let state = self.0.state.lock();
        let need = state.need(now);
        if matches!(need, Need::Credentials) {
            return None;
        }
        let identity = state.held.as_ref()?.identity.clone();
        if matches!(need, Need::Refresh) && state.load.is_none() {
            self.begin(state, now, false, None);
        }
        Some(identity)
    }

    /// Credentials for the next attempt of a call that AWS refused: others than those, if there are any.
    /// It fails when they could not be loaded, as AWS would refuse it again.
    async fn renewed(&self, renewal: &Mutex<Option<Renewal>>) -> Result<Identity, LoadFailure> {
        // It stays until a load succeeded: the attempt may time out while it waits.
        let current = renewal.lock().clone();
        if let Some(Renewal { rejected, load }) = current {
            let still =
                || self.0.state.lock().held.as_ref().is_some_and(|it| key_of(&it.credentials) == key_of(&rejected));
            let load = load.or_else(|| still().then(|| self.join(true).0));
            if let Some(load) = load
                && let Err(failure) = load.ended().await
                && still()
            {
                *renewal.lock() = Some(Renewal { rejected, load: None });
                return Err(failure);
            }
            *renewal.lock() = None;
        }
        self.awaited().await
    }

    /// Credentials for a call that has to wait for them.
    async fn awaited(&self) -> Result<Identity, LoadFailure> {
        let end = Instant::now() + LOAD_TIMEOUT;
        let mut earlier = None;
        loop {
            if let Some(identity) = self.at_hand() {
                return Ok(identity);
            }
            let (load, joined) = self.join(true);
            let outcome = load.ended();
            let outcome = match earlier.take() {
                None => outcome.await,
                // The second one gets what is left of the time of one: a source that hangs takes no more.
                Some(failure) => match tokio::time::timeout_at(end, outcome).await {
                    Ok(Err(failure)) => return self.at_hand().ok_or(failure),
                    Ok(Ok(())) => Ok(()),
                    Err(_) => return Err(failure),
                },
            };
            let Err(failure) = outcome else { continue };
            if let Some(identity) = self.at_hand() {
                return Ok(identity);
            }
            // A load that ran before this call came may have failed for what is over by now (the
            // process was frozen meanwhile): the call waits for another one.
            if !joined {
                return Err(failure);
            }
            earlier = Some(failure);
        }
    }
}

impl ResolveCachedIdentity for Cache {
    // The resolver is not asked: it is the placeholder that `connect` configures, since the SDK
    // signs nothing without one.
    fn resolve_cached_identity<'a>(
        &'a self,
        _: SharedIdentityResolver,
        _: &'a RuntimeComponents,
        cfg: &'a ConfigBag,
    ) -> IdentityFuture<'a> {
        let renewal = cfg.load::<Refusal>().map(|refusal| &refusal.renewal).filter(|renewal| renewal.lock().is_some());
        if renewal.is_none()
            && let Some(identity) = self.at_hand()
        {
            return IdentityFuture::ready(Ok(identity));
        }
        IdentityFuture::new(async move {
            let started = Instant::now();
            let awaited = match renewal {
                Some(renewal) => self.renewed(renewal).await,
                None => self.awaited().await,
            };
            Ok(awaited.map_err(|failure| Unloaded { failure, waited: started.elapsed() })?)
        })
    }

    // The SDK calls it after an attempt that AWS refused as expired, and as `Refusals` asks it to.
    fn invalidate(&self, rejected: &Identity, _: &RuntimeComponents, cfg: &ConfigBag) {
        if let (Some(credentials), Some(refusal)) = (rejected.data::<Credentials>(), cfg.load::<Refusal>()) {
            let (verdict, renewal) = self.refused(credentials, refusal.expired);
            let _ = refusal.verdict.set(verdict);
            *refusal.renewal.lock() = renewal;
        }
    }
}

/// What a refusal by AWS means for the call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    /// The next attempt gets others, or waits for the load of them.
    Renews,
    /// Not yet, but later ones may succeed with nothing changed.
    Passes,
    /// It takes a person.
    Lasts,
}

/// A refusal of the attempt that runs, for [`Cache::refused`], and what that said. The SDK hands the
/// credentials it signed with to [`ResolveCachedIdentity::invalidate`] only.
#[derive(Clone, Debug)]
struct Refusal {
    expired: bool,
    verdict: Arc<OnceLock<Verdict>>,
    renewal: Arc<Mutex<Option<Renewal>>>,
}

impl Storable for Refusal {
    type Storer = StoreReplace<Self>;
}

/// How an attempt fails that got no credentials.
#[derive(Debug)]
struct Unloaded {
    failure: LoadFailure,
    /// How long the attempt waited for them.
    waited: Duration,
}

impl fmt::Display for Unloaded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.failure.fmt(f)
    }
}

impl StdError for Unloaded {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&self.failure)
    }
}

/// How long the attempts of a call waited for credentials in vain.
#[derive(Clone, Copy, Debug)]
struct Waited(Duration);

impl Storable for Waited {
    type Storer = StoreReplace<Self>;
}

/// The retry quota that the client's calls share, while a retry of this one is free.
#[derive(Clone, Debug)]
struct Quota(TokenBucket);

impl Storable for Quota {
    type Storer = StoreReplace<Self>;
}

/// Attached to a response that refused the request's credentials: whether another attempt may get
/// others.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refused {
    /// Whether the call may succeed when tried again.
    pub passes: bool,
}

/// What a client does with calls that failed for their credentials: those that AWS refused are
/// loaded again and the call is sent once more, and it is tried again when they could not be loaded
/// for now. Static credentials (`None`) stay what they are.
///
/// Neither retry takes from the SDK's retry quota. It is there to spare a service that fails, and
/// holds a limited number of retries: calls that waited for credentials sent AWS nothing, and those in flight when
/// it starts to refuse some need one retry each, all at once. An empty quota would fail them just as the
/// source is back, and leave none for SQS's own failures.
#[derive(Clone, Debug)]
pub struct Refusals(pub Option<Cache>);

/// The code of an error that AWS answered with, if it is one of [`CREDENTIAL_REFUSALS`]. No operation models
/// them, so they arrive as the SDK's metadata behind its `Unhandled`.
fn refusal<'a>(error: &'a (dyn StdError + 'static)) -> Option<&'a str> {
    error_chain(error)
        .find_map(|error| error.downcast_ref::<ErrorMetadata>())
        .and_then(ProvideErrorMetadata::code)
        .filter(|code| CREDENTIAL_REFUSALS.contains(code))
}

impl Intercept for Refusals {
    fn name(&self) -> &'static str {
        "fanferro::Refusals"
    }

    fn read_after_deserialization(
        &self,
        context: &AfterDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let code = match context.output_or_error() {
            Err(error) => error.as_operation_error().and_then(|error| refusal(error)),
            Ok(_) => None,
        };
        if let Some(code) = code {
            let refusal =
                Refusal { expired: code.starts_with("Expired"), verdict: Arc::default(), renewal: Arc::default() };
            cfg.interceptor_state().store_put(refusal);
            cfg.interceptor_state().store_put(InvalidateResolvedIdentity);
        }
        Ok(())
    }

    fn modify_before_attempt_completion(
        &self,
        context: &mut FinalizerInterceptorContextMut<'_>,
        _: &RuntimeComponents,
        cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let Some(Err(error)) = context.output_or_error() else { return Ok(()) };
        let unloaded = error_chain(error).find_map(|error| error.downcast_ref::<Unloaded>());
        let waited = unloaded.map_or(Duration::ZERO, |unloaded| {
            unloaded.waited + cfg.load::<Waited>().map_or(Duration::ZERO, |waited| waited.0)
        });
        let mut free = unloaded.is_some();
        if error.as_operation_error().is_some_and(|error| refusal(error).is_some()) {
            let verdict = cfg.load::<Refusal>().filter(|_| self.0.is_some());
            let verdict = verdict.and_then(|refusal| refusal.verdict.get().copied()).unwrap_or(Verdict::Lasts);
            free = verdict == Verdict::Renews;
            if let Some(response) = context.response_mut() {
                response.add_extension(Refused { passes: verdict != Verdict::Lasts });
            }
        }
        if free && let Some(quota) = cfg.load::<TokenBucket>().cloned() {
            cfg.interceptor_state().store_put(Quota(quota));
            cfg.interceptor_state().store_put(Waited(waited));
            // A quota of nothing ends the call.
            let quota = if waited < MAX_WAITED { TokenBucket::unlimited() } else { TokenBucket::new(0) };
            cfg.interceptor_state().store_put(quota);
        }
        Ok(())
    }

    fn read_before_attempt(
        &self,
        _: &BeforeTransmitInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        if let Some(Quota(quota)) = cfg.load::<Quota>().cloned() {
            cfg.interceptor_state().store_put(quota);
        }
        Ok(())
    }
}

impl ClassifyRetry for Refusals {
    fn name(&self) -> &'static str {
        "fanferro::Refusals"
    }

    fn priority(&self) -> RetryClassifierPriority {
        // After the SDK's, which retry whatever is `ExpiredToken`.
        RetryClassifierPriority::run_after(RetryClassifierPriority::transient_error_classifier())
    }

    fn classify_retry(&self, context: &InterceptorContext) -> RetryAction {
        if let Some(Refused { passes }) = context.response().and_then(|response| response.extension()) {
            return if *passes { RetryAction::client_error() } else { RetryAction::RetryForbidden };
        }
        // Not one that timed out: that took long enough.
        let failure = match context.output_or_error() {
            Some(Err(error)) => load_failure(error),
            _ => None,
        };
        match failure {
            Some(failure) if failure.kind == AwsErrorKind::Network => RetryAction::client_error(),
            _ => RetryAction::NoActionIndicated,
        }
    }
}

/// The failure to load credentials that `error` came from, if it did.
pub fn load_failure<'a>(error: &'a (dyn StdError + 'static)) -> Option<&'a LoadFailure> {
    error_chain(error).find_map(|error| error.downcast_ref())
}

/// `error` and what caused it, from the outside in.
pub fn error_chain<'a>(error: &'a (dyn StdError + 'static)) -> impl Iterator<Item = &'a (dyn StdError + 'static)> {
    let source = |error: &&'a (dyn StdError + 'static)| StdError::source(*error);
    std::iter::successors(Some(error), source)
}

#[cfg(test)]
#[path = "credentials_tests.rs"]
mod tests;
