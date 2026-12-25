//! The consumer engine: receiving, leasing, heartbeats, settlement and shutdown.
//!
//! ```text
//!   pollers (N) ──ReceiveMessage──▶ lease table ──decode──▶ delivery channel ──▶ next_batch()
//!       ▲  in-flight permits + rate limiter        │                                │
//!       │                                          ▼                                ▼
//!   in-flight permit returned       heartbeat (ChangeMessageVisibilityBatch)   Lease::ack/nack/...
//!   when settlement starts                                                         │ settling permit
//!                                                     settle loop (Delete/ChangeVisibility batches)
//! ```
//!
//! * At most `max_in_flight` unsettled messages are leased at any time (buffered + processing):
//!   pollers acquire one in-flight permit per requested message before calling `ReceiveMessage`.
//! * `pollers` receive loops always run; while receives come back full and a batch of in-flight
//!   permits is free, extra loops start (up to `max_pollers`), each ending at its first receive
//!   that is not full, so the receives in flight follow the backlog and the free handler slots.
//!   Each extra loop may add `extra_poller_slots` in-flight permits while it runs (the slots its
//!   round trips hold), which are taken back once they are free after it ended.
//! * A settlement first takes a settling permit (at most `max_settling` settlements run at once),
//!   then hands the message's in-flight permit back: the next receive does not wait for the
//!   delete round trip. A consumer therefore holds at most `max_in_flight + max_settling`
//!   messages.
//! * Every leased message is protected by heartbeats until its settlement starts (also while it
//!   waits for a settling permit); it stays in the lease table until the settlement completed.
//! * Shutdown is two-phase: [`ConsumerEngine::stop_receiving`] stops the pollers (the
//!   caller drains in-flight work), then [`ConsumerEngine::close`] releases or abandons
//!   what is left, flushes pending settlements and stops the heartbeat.

mod config;
mod heartbeat;
mod lease;
mod poller;
pub mod records;
mod reports;
pub(crate) mod settle;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use futures::FutureExt;
use parking_lot::Mutex;
use time::OffsetDateTime;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

pub use config::{ConsumerConfig, HeartbeatConfig, MAX_VISIBILITY, RateLimitConfig, SettleConfig};
pub use lease::{Lease, LeaseStatus};

use crate::backend::ReceivedMessage;
use crate::client::Client;
use crate::envelope::EnvelopeSet;
use crate::error::{AwsError, Error, Result};
use crate::events::{Event, EventKind};
use crate::metrics::ConsumerMetrics;
use crate::retry::RateLimiter;
use crate::transport::DecodedBody;
use crate::transport::claim_check::{may_pass, url_host};
use crate::transport::sns_notification::{self, SnsInfo, SnsMessageKind};
use crate::transport::sns_signature::is_served_in;
use crate::types::attributes::{md5_of_attributes, md5_of_body};
use crate::types::{Payload, reserved};
use config::Settings;
use lease::{HandBack, LeaseEntry};
use reports::Reports;
use settle::{Reply, SettleCommand, SettleKind, SettleQueue};

/// How often a consumer whose receives return nothing looks at the queue's counts at most (see
/// [`EngineInner::explain_empty_receive`]).
const COUNTS_INTERVAL: Duration = Duration::from_secs(300);
/// How long it waits for them: the receive loop that asks does not receive meanwhile.
const COUNTS_TIMEOUT: Duration = Duration::from_secs(2);

/// A received message handed to the application.
#[derive(Debug)]
pub struct Delivery {
    /// The lease (settle the message through it).
    pub lease: Lease,
    /// SNS metadata when the message arrived as an SNS notification.
    pub sns: Option<SnsInfo>,
    /// The transport-decoded message, or why decoding failed.
    pub decoded: std::result::Result<DecodedBody, Error>,
    /// What the engine's envelopes made of the decoded message (see
    /// [`ConsumerEngine::with_envelopes`]).
    pub unwrapped: Unwrapped,
    /// When the message was received.
    pub received_at: OffsetDateTime,
}

impl Delivery {
    /// Whether something that the message needs could not be fetched for a reason that may pass: its payload, or the
    /// certificate of its SNS signature. It is to be tried again rather than failed as undecodable.
    pub fn unfetched(&self) -> bool {
        self.decoded.as_ref().is_err_and(may_pass)
    }

    /// Whether nobody was asked for it even, since the source is silent (`transport/silence.rs`): that was no attempt.
    pub fn unasked(&self) -> bool {
        matches!(self.decoded, Err(Error::NotAsked(_)))
    }
}

/// A message that someone else received, leased and not decoded yet (see [`ConsumerEngine::accept_records`]).
#[derive(Debug)]
pub struct AcceptedRecord(Lease);

impl AcceptedRecord {
    /// The message as received from SQS.
    pub fn message(&self) -> &ReceivedMessage {
        self.0.message()
    }

    /// Decodes it like a received message. `None` for an SNS subscription confirmation, which is handled here. A
    /// payload or certificate that is not there by `until` counts as one that cannot be fetched for now
    /// ([`Delivery::unfetched`]).
    pub async fn decode(self, until: Option<Instant>) -> Option<Delivery> {
        let inner = self.0.inner.clone();
        inner.decode(self.0, until).await
    }
}

/// The outcome of unwrapping a delivery with the engine's envelopes.
#[derive(Debug)]
pub enum Unwrapped {
    /// The engine has no envelopes, or transport decoding failed.
    NotAttempted,
    /// The envelope at position `envelope` recognised the message.
    Payload {
        /// The payload.
        payload: Payload,
        /// Position of the envelope in the engine's set.
        envelope: usize,
    },
    /// No envelope recognised the message.
    Unrecognised {
        /// The names of the envelopes that were tried, comma-separated.
        tried: String,
    },
    /// The envelope that recognised the message could not parse it.
    Failed(Error),
}

impl Delivery {
    /// The raw message as received from SQS.
    pub fn message(&self) -> &ReceivedMessage {
        self.lease.message()
    }

    /// Acks the message without waiting for the delete. The settlement runs on the engine's
    /// runtime and is tracked ([`ConsumerEngine::close`] waits for it); its outcome is reported
    /// through metrics (`messages_acked`, `ack_failures`) and events (`message.acked`,
    /// `message.ack_failed`).
    ///
    /// # Errors
    ///
    /// [`Error::Lease`] if the message was settled (or its settlement started) already.
    pub fn ack_in_background(self: &Arc<Self>) -> Result<()> {
        self.lease.claim()?;
        // Failures are reported by the lease (metrics and events).
        self.continue_ack(|_| {});
        Ok(())
    }

    /// Acks the message and hands the outcome to `done`. The delete is queued before this
    /// returns (when a settling slot is free), so acks requested one after another reach the
    /// settle loop in that order; `done` runs once the delete completed.
    pub fn spawn_ack<Done>(self: &Arc<Self>, done: Done)
    where
        Done: FnOnce(Result<()>) + Send + 'static,
    {
        match self.lease.claim() {
            Ok(()) => self.continue_ack(done),
            Err(error) => done(Err(error)),
        }
    }

    /// An ack after its lease was claimed. Usually the delete is queued right away and finished by
    /// the settle loop (no task per ack); without a free settling slot, a tracked task waits for
    /// one.
    fn continue_ack<Done>(self: &Arc<Self>, done: Done)
    where
        Done: FnOnce(Result<()>) + Send + 'static,
    {
        let delivery = self.clone();
        let finish = Reply::Callback(Box::new(move |result: Result<()>| {
            delivery.lease.finish_ack(&result);
            done(result);
        }));
        if let Err(finish) = self.lease.try_queue_ack(finish) {
            let delivery = self.clone();
            self.lease.spawn_settlement(async move {
                delivery.lease.start_settling(true).await;
                delivery.lease.queue(SettleKind::Delete, finish);
            });
        }
    }

    /// Runs `settle` (an ack, retry, release... of this delivery) on the engine's runtime and
    /// hands its outcome to `done`. Like background acks, the settlement is tracked:
    /// [`ConsumerEngine::close`] waits for it, and it completes even if nobody waits for `done`.
    pub fn spawn_settlement<Settle, Fut, Done>(self: &Arc<Self>, settle: Settle, done: Done)
    where
        Settle: FnOnce(Arc<Self>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
        Done: FnOnce(Result<()>) + Send + 'static,
    {
        let delivery = self.clone();
        self.lease.spawn_settlement(async move { done(settle(delivery).await) });
    }
}

/// Lifecycle state of the engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EngineState {
    /// Created, not started.
    Created,
    /// Receiving.
    Running,
    /// Receiving stopped; deliveries can still be settled.
    Stopping,
    /// Closed.
    Stopped,
}

impl EngineState {
    /// Lowercase name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Running => "running",
            Self::Stopping => "stopping",
            Self::Stopped => "stopped",
        }
    }
}

pub(crate) struct EngineInner {
    pub(crate) client: Client,
    pub(crate) settings: Settings,
    pub(crate) permits: Arc<Semaphore>,
    pub(crate) settling: Arc<Semaphore>,
    /// Taken by copies that wait for a dead-letter queue that is out: at most half of the settling slots, so that
    /// acks go on. On a FIFO queue up to nine messages wait behind each, which keep their in-flight slots: at most half
    /// of those too, for other groups to go on.
    pub(crate) waiting_copies: Semaphore,
    pub(crate) leases: Mutex<HashMap<u64, LeaseEntry>>,
    pub(crate) metrics: Arc<ConsumerMetrics>,
    next_lease_id: AtomicU64,
    /// Decoded deliveries, one entry per received batch (dispatched together).
    deliveries_tx: mpsc::Sender<Vec<Delivery>>,
    deliveries_rx: tokio::sync::Mutex<DeliveryBuffer>,
    /// Pending settlements (set when the engine starts).
    settle: OnceLock<Arc<SettleQueue>>,
    receive_token: CancellationToken,
    abort_token: CancellationToken,
    shutdown_token: CancellationToken,
    /// Runs since the settlements have only a last time ([`ConsumerEngine::begin_grace`]).
    grace: Mutex<Option<tokio::task::AbortHandle>>,
    /// Settlements were waited for long enough (see [`SETTLE_GRACE`]).
    give_up: CancellationToken,
    paused: watch::Sender<bool>,
    state: Mutex<EngineState>,
    pollers: Mutex<Pollers>,
    /// The tasks of the receive loops, which [`ConsumerEngine::stop_receiving`] waits for. A loop is
    /// spawned under this lock and never under the lock of `pollers`: once the runtime has shut
    /// down, spawning drops the loop on the spot, and its [`PollerSlot`] takes that lock.
    /// (`poller_tasks` before `pollers` where both are held.)
    poller_tasks: Mutex<Vec<JoinHandle<()>>>,
    /// Attempt ids of the receives of a FIFO queue that failed, and since when they are used, for the receives that
    /// repeat them (at most one per loop).
    failed_attempts: Mutex<Vec<(String, Instant)>>,
    /// Until when receives ask for one message (see [`EngineInner::receive_size`]).
    one_by_one_until: Mutex<Option<Instant>>,
    /// Receive calls in flight (see [`EngineInner::begin_receive`]).
    receives: Mutex<ReceivesInFlight>,
    /// Leases dropped without a settlement are left to time out instead of released (see
    /// [`ConsumerEngine::leave_unsettled`]).
    pub(crate) leave_dropped: AtomicBool,
    background: Mutex<Vec<JoinHandle<()>>>,
    decoders: TaskTracker,
    /// Settlements running in the background (see [`Delivery::ack_in_background`]).
    settlements: TaskTracker,
    /// Those of the records that were accepted last (see [`ConsumerEngine::wait_settlements`]).
    accepted: Mutex<TaskTracker>,
    rate_limiter: Option<RateLimiter>,
    runtime: tokio::runtime::Handle,
    /// Until when an aborted long poll may still be served by the queue (see
    /// [`EngineInner::visibility_floor`]).
    orphaned_receives_until: Mutex<Option<Instant>>,
    /// Envelopes applied while decoding (see [`ConsumerEngine::with_envelopes`]).
    envelopes: Option<EnvelopeSet>,
    /// Receipt handles of messages settled with a delete, which an engine with
    /// `external` messages records instead of sending (see [`ConsumerEngine::take_deleted`]).
    pub(crate) deleted: Mutex<Vec<String>>,
    /// How it goes with the leases whose messages the close hands back while their handlers go on, from when it takes
    /// them (`None` until SQS answered). The close tells of each; a release by the handler waits for this outcome.
    pub(crate) released_by_close: Mutex<HashMap<u64, watch::Receiver<Option<Result<()>>>>>,
    /// Read-locked while a copy of a message is sent and its original deleted (a requeue, a dead letter): the close waits
    /// for them before it ends the settle queue, and none begins in between.
    pub(crate) copying: tokio::sync::RwLock<()>,
    /// How receiving goes (see [`ConsumerEngine::receive_health`]).
    health: Mutex<HealthState>,
    /// When an empty receive may look at the queue's counts again (`None`: never; see
    /// [`EngineInner::explain_empty_receive`]).
    next_look_at_counts: Mutex<Option<Instant>>,
}

/// How the receive loops are doing (see [`ConsumerEngine::receive_health`]).
#[derive(Clone, Debug)]
pub struct ReceiveHealth {
    /// When a receive last succeeded (an empty one included).
    pub last_receive_at: Option<OffsetDateTime>,
    /// How long the engine has been receiving without a success: the time since the last
    /// successful receive (or the start), leaving out the time its receive loops waited for free
    /// in-flight slots, the rate limiter or a resume, when it did not want messages. Zero for an
    /// engine that does not receive itself (`external`).
    pub receive_gap: Duration,
    /// Receives that failed since the last one that succeeded.
    pub consecutive_failures: u32,
    /// The latest failed receive (also after later receives succeeded).
    pub last_error: Option<ReceiveFailure>,
    /// Fetches of offloaded payloads that failed for a reason that may pass (see [`Delivery::unfetched`]).
    pub payloads: FetchHealth,
    /// Likewise the certificates of SNS signatures that the SNS endpoint of the queue's region serves.
    pub sns_certificates: FetchHealth,
    /// Likewise those of other regions. Whoever may send to the queue chooses the region a message names, so a
    /// failure says nothing sure about the consumer.
    pub foreign_certificates: FetchHealth,
}

/// How fetching what messages need goes: a payload from S3, the certificate of an SNS signature.
#[derive(Clone, Debug, Default)]
pub struct FetchHealth {
    /// Fetches that failed since one succeeded. The run also ends when none failed for 6 minutes.
    pub failures: u32,
    /// When the current run of [`Self::failures`] started.
    pub failing_since: Option<OffsetDateTime>,
    /// The latest failed fetch (also after later ones succeeded).
    pub last_error: Option<ReceiveFailure>,
    /// When a fetch last failed, and when the run was last reported with an event.
    failed_at: Option<Instant>,
    reported_at: Option<Instant>,
}

impl FetchHealth {
    /// Ends a run of failures, since a fetch succeeded or none failed for long.
    fn end(&mut self) {
        (self.failures, self.failing_since) = (0, None);
    }

    /// Records a failure. Returns how many there are, if that is to be reported.
    fn failed(&mut self, error: &Error) -> Option<u32> {
        self.expire();
        let at = OffsetDateTime::now_utc();
        self.failures = self.failures.saturating_add(1);
        self.failing_since.get_or_insert(at);
        self.last_error = Some(ReceiveFailure { error: error.clone(), at });
        self.failed_at = Some(Instant::now());
        if self.reported_at.is_some_and(|at| at.elapsed() < FETCH_REPORT_INTERVAL) {
            return None;
        }
        self.reported_at = Some(Instant::now());
        Some(self.failures)
    }

    fn expire(&mut self) {
        if self.failed_at.is_some_and(|at| at.elapsed() > FETCH_RUN_TIMEOUT) {
            self.end();
        }
    }
}

/// A failed receive (see [`ReceiveHealth::last_error`]).
#[derive(Clone, Debug)]
pub struct ReceiveFailure {
    /// Why the receive failed.
    pub error: Error,
    /// When it failed.
    pub at: OffsetDateTime,
}

/// What [`ReceiveHealth`] is made of.
#[derive(Debug)]
struct HealthState {
    last_success: Option<OffsetDateTime>,
    /// Where the receive gap starts (moved forward by the time spent waiting, see
    /// [`EngineInner::not_receiving`]).
    gap_since: Instant,
    /// Receive loops waiting for capacity, and since when at least one did.
    waiting: usize,
    waiting_since: Instant,
    consecutive_failures: u32,
    last_error: Option<ReceiveFailure>,
    /// Failed receives reported with an event.
    reports: Reports,
    payloads: FetchHealth,
    sns_certificates: FetchHealth,
    foreign_certificates: FetchHealth,
}

/// How long a closing engine waits for SQS to answer the settlements it still sends. They take milliseconds, or a
/// few seconds with retries; without an answer, a delete and all its retries would hold up the shutdown for minutes,
/// longer than orchestrators wait before they kill a process. After it each call left gets two seconds more
/// (`settle::LAST_CALL`), and what is not settled then is received again: about 10 s
/// in all, and 14 s at most (a copy, the delete of its original and the release of other messages, one after another).
const SETTLE_GRACE: Duration = Duration::from_secs(8);
/// How often fetches that fail are reported with an event.
const FETCH_REPORT_INTERVAL: Duration = Duration::from_secs(60);
/// How long after the last failed fetch a run of them ends without one that succeeds: the message may have been
/// dead-lettered or deleted, and a consumer is not ready while the certificates of its region fail.
const FETCH_RUN_TIMEOUT: Duration = Duration::from_secs(360);

impl HealthState {
    fn new() -> Self {
        let now = Instant::now();
        Self {
            last_success: None,
            gap_since: now,
            waiting: 0,
            waiting_since: now,
            consecutive_failures: 0,
            last_error: None,
            reports: Reports::default(),
            payloads: FetchHealth::default(),
            sns_certificates: FetchHealth::default(),
            foreign_certificates: FetchHealth::default(),
        }
    }

    /// The health of the SNS endpoint of the queue's region, or that of the others.
    fn certificates(&mut self, own_region: bool) -> &mut FetchHealth {
        if own_region { &mut self.sns_certificates } else { &mut self.foreign_certificates }
    }

    fn gap(&self, now: Instant) -> Duration {
        let until = if self.waiting > 0 { self.waiting_since } else { now };
        until.saturating_duration_since(self.gap_since)
    }
}

/// A receive loop waiting for capacity (see [`EngineInner::not_receiving`]); ends the wait when
/// dropped.
pub(crate) struct NotReceiving<'a>(&'a EngineInner);

impl Drop for NotReceiving<'_> {
    fn drop(&mut self) {
        let mut health = self.0.health.lock();
        health.waiting -= 1;
        if health.waiting == 0 {
            // The time every waiting loop spent does not count: the engine did not want messages.
            let now = Instant::now();
            let from = health.waiting_since.max(health.gap_since);
            health.gap_since += now.saturating_duration_since(from);
        }
    }
}

/// The receive loops: `pollers` that always run, and extra ones while the queue keeps receives
/// full (see [`EngineInner::add_poller`]).
#[derive(Debug, Default)]
struct Pollers {
    /// Loops running.
    active: usize,
    /// In-flight permits that ended extra loops added and that are still to be taken back
    /// (they were in use when the loop ended).
    surplus: usize,
}

/// A running receive loop; unregisters it when dropped.
pub(crate) struct PollerSlot {
    pub(crate) inner: Arc<EngineInner>,
    /// In-flight permits the loop added (see `extra_poller_slots`).
    added: usize,
}

impl Drop for PollerSlot {
    fn drop(&mut self) {
        let mut pollers = self.inner.pollers.lock();
        pollers.active -= 1;
        pollers.surplus += self.added;
        self.inner.take_back_surplus(&mut pollers);
        self.inner.metrics.pollers.add(-1);
    }
}

/// The `ReceiveMessage` calls in flight.
#[derive(Debug, Default)]
struct ReceivesInFlight {
    count: usize,
    /// When the latest call was sent.
    latest_start: Option<Instant>,
}

/// A registered receive call (see [`EngineInner::begin_receive`]); unregisters it when dropped.
pub(crate) struct ReceiveInFlight<'a>(&'a EngineInner);

impl Drop for ReceiveInFlight<'_> {
    fn drop(&mut self) {
        self.0.receives.lock().count -= 1;
    }
}

/// The receiving end of the delivery channel plus deliveries a smaller `next_batch` left over.
struct DeliveryBuffer {
    receiver: mpsc::Receiver<Vec<Delivery>>,
    leftover: VecDeque<Delivery>,
}

impl DeliveryBuffer {
    /// Moves up to `max` deliveries (leftovers first) into `deliveries`.
    fn take(&mut self, max: usize, deliveries: &mut Vec<Delivery>) {
        while self.leftover.len() < max
            && let Ok(batch) = self.receiver.try_recv()
        {
            self.leftover.extend(batch);
        }
        let count = max.min(self.leftover.len());
        deliveries.extend(self.leftover.drain(..count));
    }
}

/// The body of a received message, as the owner of a `Bytes` (see `Bytes::from_owner`).
struct ReceivedBody(Arc<ReceivedMessage>);

impl AsRef<[u8]> for ReceivedBody {
    fn as_ref(&self) -> &[u8] {
        self.0.body.as_bytes()
    }
}

impl EngineInner {
    /// The settle queue, once the engine started.
    pub(crate) fn settle_queue(&self) -> Option<&SettleQueue> {
        self.settle.get().map(Arc::as_ref)
    }

    fn queue(&self) -> &str {
        &self.settings.queue_url
    }

    /// How long a visibility settlement waits for a heartbeat extension in flight: the extension
    /// call gives up after [`heartbeat::call_timeout`].
    pub(crate) fn extension_wait(&self) -> Duration {
        heartbeat::call_timeout(self.settings.heartbeat_interval) + Duration::from_secs(1)
    }

    /// Waits until a heartbeat extension of lease `id` that is in flight ended, so that a
    /// visibility settlement (a retry, a release) reaches SQS after it: sent before, it would be
    /// overridden by the extension, and the message would stay hidden for another `extend_by`.
    pub(crate) async fn after_extension(&self, id: u64) {
        let extension = self.leases.lock().get(&id).and_then(|entry| entry.extending.clone());
        if let Some(extension) = extension {
            let ended = tokio::time::timeout(self.extension_wait(), extension.cancelled());
            let _ = self.give_up.run_until_cancelled(ended).await;
        }
    }

    /// Raises a visibility timeout so the message cannot become visible while a long poll that
    /// was aborted during shutdown may still be served by the queue.
    ///
    /// Dropping a `ReceiveMessage` future closes the connection, but SQS (and emulators) keep the
    /// long poll open on the server until its wait time ends and may hand it messages that then
    /// stay invisible for a whole visibility timeout. Messages released during shutdown therefore
    /// become visible only after such orphaned polls are over.
    pub(crate) fn visibility_floor(&self, timeout: Duration) -> Duration {
        match *self.orphaned_receives_until.lock() {
            Some(until) => {
                let remaining = until.saturating_duration_since(Instant::now());
                if remaining.is_zero() { timeout } else { timeout.max(Duration::from_secs(remaining.as_secs() + 1)) }
            }
            None => timeout,
        }
    }

    /// Registers a `ReceiveMessage` call about to be sent, for as long as the returned guard lives;
    /// `None` once receiving stopped (the call must not be sent then: a stop that aborts the
    /// calls in flight guards against those it saw, see [`EngineInner::visibility_floor`]).
    pub(crate) fn begin_receive(&self) -> Option<ReceiveInFlight<'_>> {
        let mut receives = self.receives.lock();
        if self.receive_token.is_cancelled() {
            return None;
        }
        receives.count += 1;
        receives.latest_start = Some(Instant::now());
        Some(ReceiveInFlight(self))
    }

    /// How many messages a receive asks for: `batch_size`, or one while a message of a FIFO queue keeps coming back.
    ///
    /// SQS hands out up to ten messages of a group together, and counts a receive for each. Those behind a message
    /// that is retried go back with it untried, so each of its retries uses up one of their receives: of
    /// `maxReceiveCount`, and of the attempts as any other process counts them.
    fn receive_size(&self) -> usize {
        let one_by_one = self.one_by_one_until.lock().is_some_and(|until| Instant::now() < until);
        if one_by_one { 1 } else { usize::from(self.settings.batch_size) }
    }

    /// Receives one message at a time for `window`, or for as long as it was to do so already.
    fn receive_one_by_one(&self, window: Duration) {
        let mut until = self.one_by_one_until.lock();
        *until = (*until).max(Some(Instant::now() + window));
    }

    /// Starts another receive loop after a full receive, if the in-flight slots of another one are
    /// free and fewer than `max_pollers` loops run. It stops at its first receive that does not
    /// come back full.
    pub(crate) fn add_poller(self: &Arc<Self>) {
        let mut tasks = self.poller_tasks.lock();
        let slot = {
            let mut pollers = self.pollers.lock();
            // Under the lock of the tasks: `stop_receiving` cancels before it takes those to wait for.
            if self.receive_token.is_cancelled() || pollers.active >= self.settings.max_pollers || self.is_paused() {
                return;
            }
            self.take_back_surplus(&mut pollers);
            let size = self.receive_size();
            if self.permits.available_permits() < size {
                return;
            }
            self.poller_slot(&mut pollers, self.settings.extra_poller_slots.min(size))
        };
        tasks.retain(|task| !task.is_finished());
        tasks.push(self.runtime.spawn(poller::poll_loop(slot, true)));
    }

    /// Registers a receive loop that adds `added` in-flight permits while it runs. Spawn the loop
    /// after giving back the lock of `pollers` (see `poller_tasks`).
    fn poller_slot(self: &Arc<Self>, pollers: &mut Pollers, added: usize) -> PollerSlot {
        pollers.active += 1;
        self.metrics.pollers.add(1);
        // Permits an ended loop left behind are reused before new ones are added.
        let reused = added.min(pollers.surplus);
        pollers.surplus -= reused;
        self.permits.add_permits(added - reused);
        PollerSlot { inner: self.clone(), added }
    }

    /// Takes back the free permits ended extra loops added (see [`Pollers::surplus`]).
    fn take_back_surplus(&self, pollers: &mut Pollers) {
        if pollers.surplus > 0 {
            pollers.surplus -= self.permits.forget_permits(pollers.surplus);
        }
    }

    /// Takes back the free permits ended extra loops added, before a receive loop takes permits.
    pub(crate) fn trim_permits(&self) {
        let mut pollers = self.pollers.lock();
        self.take_back_surplus(&mut pollers);
    }

    /// Registers leases for received messages and decodes them in order.
    pub(crate) fn accept(self: &Arc<Self>, messages: Vec<ReceivedMessage>, permits: Vec<OwnedSemaphorePermit>) {
        let now = Instant::now();
        let mut leased = Vec::with_capacity(messages.len());
        {
            let mut leases = self.leases.lock();
            for (message, permit) in messages.into_iter().zip(permits) {
                let id = self.next_lease_id.fetch_add(1, Ordering::Relaxed);
                let message = Arc::new(message);
                leases.insert(id, self.lease_entry(&message, now));
                leased.push(Lease::new(id, self.clone(), message, Some(permit), None));
            }
        }
        self.received(&leased);
        let inner = self.clone();
        self.decoders.spawn(async move {
            // Decoded concurrently (claim-check downloads overlap), handed over in order and
            // together, so the dispatcher sees the whole receive batch at once.
            let decode = futures::future::join_all(leased.into_iter().map(|lease| inner.decode(lease, None)));
            // A stop that aborts receiving does not wait for downloads (which may take minutes,
            // past a container's grace period, #188): dropping the decodes drops their leases,
            // which releases the messages (or leaves them, after `leave_unsettled`).
            let abort = inner.abort_token.clone();
            let decoded = tokio::select! {
                biased;
                decoded = decode => decoded,
                () = abort.cancelled() => return,
            };
            let deliveries: Vec<Delivery> = decoded.into_iter().flatten().collect();
            if deliveries.is_empty() {
                return;
            }
            let count = i64::try_from(deliveries.len()).unwrap_or(i64::MAX);
            inner.metrics.buffered.add(count);
            if let Err(error) = inner.deliveries_tx.send(deliveries).await {
                // The engine is gone; dropping the deliveries releases the messages.
                inner.metrics.buffered.add(-count);
                drop(error);
            }
        });
    }

    fn lease_entry(&self, message: &Arc<ReceivedMessage>, now: Instant) -> LeaseEntry {
        LeaseEntry {
            message: message.clone(),
            received_at: now,
            visible_until: now + self.settings.visibility_timeout,
            next_heartbeat: now + self.settings.heartbeat_interval,
            max_until: now + self.settings.max_lease,
            status: LeaseStatus::Buffered,
            deleting: false,
            extending: None,
            extension_failures: 0,
            // Someone else received the messages, at a time and with a visibility timeout the
            // engine does not know: their lapses cannot be told.
            lapsed: self.settings.external,
            shared: false,
            unsure: false,
        }
    }

    /// What the clock tells of a held message that is to go back: nothing if someone else received it (`external`).
    /// Whether another consumer may have it is seen when it goes back, which may be much later. A FIFO queue tells
    /// itself: it refuses the receipt handle of a message that was visible.
    pub(crate) fn hand_back(&self, entry: &LeaseEntry) -> HandBack {
        if self.settings.external {
            return HandBack::default();
        }
        HandBack {
            visible_until: Some(entry.visible_until),
            shared: !self.settings.fifo && entry.shared,
            unsure: !self.settings.fifo && entry.unsure,
            in_flight: !self.settings.fifo && entry.extending.is_some(),
        }
    }

    /// When a retry or release is given up ([`SettleCommand::visible_until`]): not that of a message which
    /// may be another's, as it takes nothing from anyone ([`Self::hidden_for`]), or which an extension in flight likely
    /// hides, nor on a FIFO queue, which refuses the receipt handle itself.
    pub(crate) fn given_up_at(&self, message: HandBack) -> Option<Instant> {
        message.visible_until.filter(|_| !message.is_shared() && !message.in_flight && !self.settings.fifo)
    }

    /// How long a message that goes back stays hidden, if `delay` is asked for. One that may be shared with another
    /// consumer stays so for a whole visibility timeout: long enough for a lease of the other that its heartbeats
    /// extend, or that nothing extended.
    pub(crate) fn hidden_for(&self, delay: Duration, message: HandBack) -> Duration {
        let delay = self.visibility_floor(delay);
        if message.is_shared() { delay.max(self.settings.visibility_timeout) } else { delay }
    }

    /// Counts a lease whose visibility ran out `overdue` ago while it was held, and reports it
    /// (`lease.lapsed`).
    pub(crate) fn report_lapse(&self, message: &ReceivedMessage, overdue: Duration) {
        self.metrics.leases_lapsed.inc();
        self.client.events().emit(EventKind::LeaseLapsed, || {
            let visibility = self.settings.visibility_timeout.as_secs_f64();
            let mut text = "the visibility of a message ran out before it was settled; a consumer may have received it \
                            again meanwhile (this one too), so it may be processed twice"
                .to_owned();
            if !self.settings.heartbeat_enabled {
                text.push_str(&format!(
                    ". Heartbeats are off (heartbeat=False), so it had {visibility:.0} s from its receive, the wait for a \
                     free handler included: turn them on, or raise the visibility timeout above what the slowest \
                     handler takes"
                ));
            }
            Event::new(EventKind::LeaseLapsed, text)
            .field("queue", self.settings.queue_name())
            .field("sqs_message_id", &message.message_id)
            .field("visibility_seconds", visibility)
            .field("overdue_seconds", overdue.as_secs_f64())
            .field("receive_count", message.system.approximate_receive_count)
        });
    }

    /// Counts a release and reports what became of it (`message.released` or `message.release_failed`): each of them,
    /// also of a message whose handler ignored a stop, or that no handler saw.
    pub(crate) fn report_release(&self, message_id: &str, result: &Result<()>) {
        self.metrics.count_release(result.is_ok());
        let kind = if result.is_ok() { EventKind::MessageReleased } else { EventKind::MessageReleaseFailed };
        self.client.events().emit(kind, || {
            let event = match result {
                Ok(()) => Event::new(kind, "message released"),
                Err(error) => {
                    let text = "failed to hand a message back; it comes back when its visibility timeout runs out";
                    Event::new(kind, text).error(error)
                }
            };
            event.field("queue", self.settings.queue_name()).field("sqs_message_id", message_id)
        });
    }

    /// Counts newly leased messages and reports them (`message.received`).
    fn received(&self, leased: &[Lease]) {
        self.metrics.messages_received.add(leased.len() as u64);
        self.metrics.in_flight.add(i64::try_from(leased.len()).unwrap_or(i64::MAX));
        for lease in leased {
            let message = lease.message();
            self.client.events().emit(EventKind::MessageReceived, || {
                Event::new(EventKind::MessageReceived, "message received")
                    .field("queue", self.settings.queue_name())
                    .field("sqs_message_id", &message.message_id)
                    .field("receive_count", message.system.approximate_receive_count)
                    .field_opt("group_id", message.system.message_group_id.clone())
            });
        }
    }

    /// Decodes a message (`None`: it was settled, or released to come back later). What it needs of S3 or SNS and
    /// did not get by `until` cannot be fetched for now ([`Delivery::unfetched`]).
    ///
    /// A panic costs this message only, which then counts as one that cannot be decoded: the others that were received
    /// with it are decoded by the same task.
    async fn decode(self: &Arc<Self>, lease: Lease, until: Option<Instant>) -> Option<Delivery> {
        let received_at = OffsetDateTime::now_utc();
        let message = lease.message.clone();
        let mut held = Some(lease);
        let decode = self.decode_held(message, received_at, until, &mut held);
        if let Ok(decoded) = AssertUnwindSafe(decode).catch_unwind().await {
            return decoded;
        }
        self.metrics.decode_failures.inc();
        // What it panicked with is not quoted: it may hold a part of the message.
        let error = "decoding the message panicked, which is a fault of fanferro's or of an envelope (standard error \
                     says where)";
        Some(Delivery {
            lease: held?,
            sns: None,
            decoded: Err(Error::Envelope(error.into())),
            unwrapped: Unwrapped::NotAttempted,
            received_at,
        })
    }

    /// [`Self::decode`], which keeps hold of the lease until its message is decoded or settled.
    async fn decode_held(
        self: &Arc<Self>,
        message: Arc<ReceivedMessage>,
        received_at: OffsetDateTime,
        until: Option<Instant>,
        held: &mut Option<Lease>,
    ) -> Option<Delivery> {
        if self.settings.verify_md5 {
            let body_ok =
                message.md5_of_body.as_ref().is_none_or(|md5| md5.eq_ignore_ascii_case(&md5_of_body(&message.body)));
            let attributes_ok = message.attributes.is_empty()
                || message
                    .md5_of_message_attributes
                    .as_ref()
                    .is_none_or(|md5| md5.eq_ignore_ascii_case(&md5_of_attributes(&message.attributes)));
            if !body_ok || !attributes_ok {
                self.metrics.decode_failures.inc();
                return Some(Delivery {
                    lease: held.take()?,
                    sns: None,
                    decoded: Err(Error::Checksum("MD5 of the received message does not match".into())),
                    unwrapped: Unwrapped::NotAttempted,
                    received_at,
                });
            }
        }
        let mut unwrapped = if sns_notification::may_be_wrapped(&message.attributes) {
            sns_notification::unwrap(&message.body, self.settings.sns_unwrap)
        } else {
            Ok(None)
        };
        // Whoever can send to the queue can write a notification of any topic: only one SNS
        // signed is unwrapped (or confirmed); any other fails to decode. Those of FIFO topics, which
        // SNS does not sign, are unwrapped as not verified. A signature that cannot be
        // checked for now (the certificate cannot be fetched) is no reason to fail the message.
        if let Ok(Some(document)) = &mut unwrapped {
            let url = document.signed.signing_cert_url.as_deref().unwrap_or_default();
            let own_region = is_served_in(url, self.client.region());
            match self.client.verify_sns_signature(&document.signed, until).await {
                Ok(verified) => {
                    document.info.verified = verified;
                    if verified {
                        self.health.lock().certificates(own_region).end();
                    }
                }
                Err(error) if error.is_retryable() => {
                    self.certificate_unavailable(&message, &url_host(url).unwrap_or_default(), own_region, &error);
                    return Some(Delivery {
                        lease: held.take()?,
                        sns: None,
                        decoded: Err(error),
                        unwrapped: Unwrapped::NotAttempted,
                        received_at,
                    });
                }
                Err(error) => unwrapped = Err(error),
            }
        }
        let (body, mut attributes, sns) = match unwrapped {
            Ok(Some(unwrapped)) => {
                if unwrapped.info.kind != SnsMessageKind::Notification {
                    self.handle_sns_control(held.take()?, unwrapped.info).await;
                    return None;
                }
                (Bytes::from(unwrapped.message), unwrapped.attributes, Some(unwrapped.info))
            }
            // The body stays in the lease's message (for raw_body, dead-letter forwards and
            // requeues): the wire message shares it instead of copying it.
            Ok(None) => (Bytes::from_owner(ReceivedBody(message.clone())), message.attributes.clone(), None),
            Err(error) => {
                self.metrics.decode_failures.inc();
                return Some(Delivery {
                    lease: held.take()?,
                    sns: None,
                    decoded: Err(error),
                    unwrapped: Unwrapped::NotAttempted,
                    received_at,
                });
            }
        };
        if sns.is_some() {
            // Attributes added at the SQS level by fanferro (retries, dead-lettering) survive
            // re-enqueueing of SNS-wrapped messages. Those in the notification are its publisher's:
            // an attempt there would count for every copy, and the message be retried forever.
            for name in [reserved::ATTEMPT, reserved::SQS_ID, reserved::DEAD_LETTER] {
                match message.attributes.get(name) {
                    Some(value) => attributes.insert(name.to_string(), value.clone()),
                    None => attributes.remove(name),
                };
            }
        }
        let decoded = self.client.transport().decode_until(body, attributes, until).await;
        match &decoded {
            Ok(DecodedBody { pointer: Some(pointer), wire }) => {
                self.health.lock().payloads.end();
                self.metrics.payloads_fetched.inc();
                self.client.events().emit(EventKind::PayloadFetched, || {
                    Event::new(EventKind::PayloadFetched, "offloaded payload fetched")
                        .field("queue", self.settings.queue_name())
                        .field("sqs_message_id", &message.message_id)
                        .field("size", wire.body.len())
                        .field_opt("bucket", pointer.bucket.clone())
                        .field_opt("key", pointer.key.clone())
                });
            }
            Ok(_) => {}
            Err(error) if may_pass(error) => self.payload_unavailable(&message, error),
            Err(_) => self.metrics.decode_failures.inc(),
        }
        let unwrapped = match (&self.envelopes, &decoded) {
            (Some(envelopes), Ok(decoded)) => match envelopes.unwrap_indexed(&decoded.wire) {
                Ok(Some((payload, envelope))) => {
                    if let Some(lease) = held {
                        let _ = lease.identified.set(payload.id.as_ref().is_some_and(|id| !id.is_empty()));
                    }
                    Unwrapped::Payload { payload, envelope }
                }
                Ok(None) => Unwrapped::Unrecognised {
                    tried: envelopes.envelopes().iter().map(|e| e.name()).collect::<Vec<_>>().join(", "),
                },
                Err(error) => Unwrapped::Failed(error),
            },
            _ => Unwrapped::NotAttempted,
        };
        Some(Delivery { lease: held.take()?, sns, decoded, unwrapped, received_at })
    }

    /// Records that the certificate of an SNS signature cannot be fetched for now, and reports it once a minute. A
    /// consumer without a route to the SNS endpoint (a private subnet without a NAT gateway or an SNS endpoint) cannot
    /// check signatures, which is no fault of the message. The endpoints of other regions count and are reported on
    /// their own, so that messages that name one that does not exist hide no fault of the queue's own.
    fn certificate_unavailable(&self, message: &ReceivedMessage, host: &str, own_region: bool, error: &Error) {
        let Some(failures) = self.health.lock().certificates(own_region).failed(error) else { return };
        let hint = if own_region {
            ""
        } else {
            ". It is not the SNS endpoint of the queue's region, to which alone an interface VPC endpoint leads; if \
             none of your topics is in that region, somebody else wrote the message"
        };
        self.client.events().emit(EventKind::SnsCertificateUnavailable, || {
            Event::new(
                EventKind::SnsCertificateUnavailable,
                format!(
                    "cannot fetch the certificate SNS signs messages with from {host}, so the messages go back to the \
                     queue for a while: the consumer verifies the signatures of SNS notifications and needs outbound \
                     HTTPS to the SNS endpoint (give a private subnet a NAT gateway or an SNS interface VPC \
                     endpoint), or set verify_sns_signatures=False when only your topics may send to the queue (its \
                     queue policy){hint}"
                ),
            )
            .field("queue", self.settings.queue_name())
            .field("sqs_message_id", &message.message_id)
            .field("host", host)
            .field("messages", failures)
            .error(error)
        });
    }

    /// Likewise a payload in S3.
    fn payload_unavailable(&self, message: &ReceivedMessage, error: &Error) {
        let Some(failures) = self.health.lock().payloads.failed(error) else { return };
        self.client.events().emit(EventKind::PayloadUnavailable, || {
            Event::new(
                EventKind::PayloadUnavailable,
                "cannot fetch the payload of a message, which goes back to the queue for a while: check that S3 \
                 answers, and that the consumer may read the object (s3:GetObject, kms:Decrypt for its key, and \
                 s3:ListBucket on the bucket, without which S3 denies access to an object that does not exist)",
            )
            .field("queue", self.settings.queue_name())
            .field("sqs_message_id", &message.message_id)
            .field("messages", failures)
            .error(error)
        });
    }

    async fn handle_sns_control(&self, lease: Lease, info: SnsInfo) {
        let requested =
            self.settings.auto_confirm_subscriptions && info.kind == SnsMessageKind::SubscriptionConfirmation;
        // Only subscriptions the application made: the owner of another topic can subscribe the
        // queue to it (SNS delivers the request if the queue policy lets the topic send).
        let subscribed = self.settings.subscribed_topics.contains(&info.topic_arn);
        let confirm = requested && subscribed;
        if confirm && let Some(token) = &info.token {
            match self.client.backend().sns.confirm_subscription(&info.topic_arn, token).await {
                Ok(subscription_arn) => self.client.events().emit(EventKind::SubscriptionConfirmed, || {
                    Event::new(EventKind::SubscriptionConfirmed, "SNS subscription confirmed")
                        .field("queue", self.settings.queue_name())
                        .field("topic_arn", &info.topic_arn)
                        .field("subscription_arn", subscription_arn)
                }),
                Err(error) => {
                    self.client.events().emit(EventKind::ConfigWarning, || {
                        Event::new(EventKind::ConfigWarning, "failed to confirm SNS subscription; it will be retried")
                            .field("queue", self.settings.queue_name())
                            .field("topic_arn", &info.topic_arn)
                            .error(&error)
                    });
                    let _ = lease.nack(Duration::from_secs(30)).await;
                    return;
                }
            }
        } else {
            let message = match info.kind {
                SnsMessageKind::UnsubscribeConfirmation => {
                    "dropped an SNS unsubscribe confirmation: the queue's subscription to the topic was removed"
                }
                _ if confirm => "dropped an SNS subscription confirmation without a token; confirm it manually",
                _ if requested => {
                    "dropped an SNS subscription confirmation of a topic the application does not subscribe the queue \
                     to: auto_confirm_subscriptions confirms only the topics of its subscriptions (declare one, or \
                     confirm it manually)"
                }
                _ => {
                    "dropped an SNS subscription confirmation; enable auto_confirm_subscriptions or confirm it manually"
                }
            };
            self.client.events().emit(EventKind::ConfigWarning, || {
                Event::new(EventKind::ConfigWarning, message)
                    .field("queue", self.settings.queue_name())
                    .field("topic_arn", &info.topic_arn)
                    .field("sns_type", format!("{:?}", info.kind))
            });
        }
        let _ = lease.ack().await;
    }

    pub(crate) fn is_paused(&self) -> bool {
        *self.paused.borrow()
    }

    /// The attempt id for a receive of a FIFO queue: that of one that failed, while the messages it may have taken, at
    /// the end of its long poll even, are still in flight and SQS remembers it (5 minutes), or a new one.
    fn receive_attempt(&self) -> (String, Instant) {
        let kept = (self.settings.wait_time + self.settings.visibility_timeout).min(Duration::from_secs(300));
        let mut failed = self.failed_attempts.lock();
        failed.retain(|(_, since)| since.elapsed() < kept);
        failed.pop().unwrap_or_else(|| (uuid::Uuid::new_v4().to_string(), Instant::now()))
    }

    /// Marks a receive loop as waiting for capacity (free in-flight slots, the rate limiter, a
    /// resume) until the returned guard is dropped: that time does not count in the receive gap.
    pub(crate) fn not_receiving(&self) -> NotReceiving<'_> {
        let mut health = self.health.lock();
        if health.waiting == 0 {
            health.waiting_since = Instant::now();
        }
        health.waiting += 1;
        NotReceiving(self)
    }

    /// Records a receive that succeeded (also an empty one).
    pub(crate) fn receive_succeeded(&self) {
        let mut health = self.health.lock();
        health.last_success = Some(OffsetDateTime::now_utc());
        health.gap_since = Instant::now();
        health.consecutive_failures = 0;
    }

    /// Records a receive that failed. Returns how many did since one succeeded, if that is to be reported.
    pub(crate) fn receive_failed(&self, error: &Error) -> Option<u32> {
        let mut health = self.health.lock();
        health.consecutive_failures = health.consecutive_failures.saturating_add(1);
        health.last_error = Some(ReceiveFailure { error: error.clone(), at: OffsetDateTime::now_utc() });
        health.reports.due(error).then_some(health.consecutive_failures)
    }

    /// After a receive that returned nothing: tells whether the queue is empty or has as many messages
    /// in flight as SQS allows, which looks the same to a long poll (and to any poll of a FIFO queue).
    ///
    /// It takes a `GetQueueAttributes` call, so one is made at most every [`COUNTS_INTERVAL`] for all
    /// receive loops, and none any more once the consumer is told that it may not.
    pub(crate) async fn explain_empty_receive(&self) {
        {
            let mut next = self.next_look_at_counts.lock();
            let now = Instant::now();
            if next.is_none_or(|at| now < at) {
                return;
            }
            *next = Some(now + COUNTS_INTERVAL);
        }
        let counts = tokio::select! {
            () = self.receive_token.cancelled() => return,
            counts = tokio::time::timeout(COUNTS_TIMEOUT, self.client.queue_counts(self.queue())) => counts,
        };
        match counts {
            Ok(Ok(Some(counts))) if counts.at_limit() => {
                self.client.events().emit(EventKind::ReceiveInFlightLimit, || {
                    Event::new(EventKind::ReceiveInFlightLimit, counts.describe())
                        .field("queue", self.settings.queue_name())
                        .field("visible", counts.visible)
                        .field("in_flight", counts.in_flight)
                });
            }
            Ok(Err(error)) if error.aws().is_some_and(AwsError::lacks_permission) => {
                *self.next_look_at_counts.lock() = None;
            }
            _ => {}
        }
    }

    pub(crate) async fn wait_unpaused(&self) -> bool {
        let mut receiver = self.paused.subscribe();
        loop {
            if !*receiver.borrow_and_update() {
                return true;
            }
            tokio::select! {
                () = self.receive_token.cancelled() => return false,
                changed = receiver.changed() => if changed.is_err() { return false },
            }
        }
    }
}

/// Statistics of a running engine.
#[derive(Clone, Debug)]
pub struct EngineStats {
    /// Lifecycle state.
    pub state: EngineState,
    /// Whether receiving is paused.
    pub paused: bool,
    /// Leases currently tracked.
    pub leases: usize,
    /// Free in-flight slots.
    pub available_permits: usize,
    /// Counter and gauge snapshot.
    pub metrics: BTreeMap<&'static str, i64>,
}

/// Receives messages from one queue and hands them out as [`Delivery`] values.
#[derive(Clone)]
pub struct ConsumerEngine {
    inner: Arc<EngineInner>,
}

impl std::fmt::Debug for ConsumerEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConsumerEngine")
            .field("queue", &self.inner.settings.queue_url)
            .field("state", &self.state())
            .finish()
    }
}

impl ConsumerEngine {
    /// Creates an engine; must be called within a Tokio runtime.
    pub fn new(client: &Client, config: ConsumerConfig) -> Result<Self> {
        Self::with_envelopes(client, config, None)
    }

    /// Creates an engine that also unwraps the envelopes of received messages while decoding them
    /// (see [`Delivery::unwrapped`]), off the thread that handles the deliveries.
    pub fn with_envelopes(client: &Client, config: ConsumerConfig, envelopes: Option<EnvelopeSet>) -> Result<Self> {
        let settings = config.validate()?;
        if config.min_receive_batch.is_some() && config.requested_min_receive_batch() > settings.max_in_flight {
            client.events().emit(EventKind::ConfigWarning, || {
                Event::new(
                    EventKind::ConfigWarning,
                    format!(
                        "min_receive_batch ({}) exceeds the in-flight limit ({}); receives ask for at most {} messages",
                        config.requested_min_receive_batch(),
                        settings.max_in_flight,
                        settings.min_receive_batch
                    ),
                )
                .field("queue", settings.queue_name())
                .field("min_receive_batch", settings.min_receive_batch)
                .field("max_in_flight", settings.max_in_flight)
            });
        }
        // A lease's first extension is due an interval after the receive, and its visibility runs
        // out after the shorter of the two: with less than an interval left, one failed (or slow)
        // extension leaves the retry too little time.
        let extended_for = settings.visibility_timeout.min(settings.extend_by);
        if settings.heartbeat_enabled && settings.heartbeat_interval > extended_for / 2 {
            client.events().emit(EventKind::ConfigWarning, || {
                Event::new(
                    EventKind::ConfigWarning,
                    format!(
                        "heartbeat interval ({:.1} s) exceeds half the visibility it extends ({:.1} s): one failed \
                         extension can let a message become visible again while it is processed; use an interval of \
                         at most {:.1} s",
                        settings.heartbeat_interval.as_secs_f64(),
                        extended_for.as_secs_f64(),
                        (extended_for / 2).as_secs_f64(),
                    ),
                )
                .field("queue", settings.queue_name())
                .field("heartbeat_interval", settings.heartbeat_interval.as_secs_f64())
                .field("visibility_seconds", extended_for.as_secs_f64())
            });
        }
        let runtime = tokio::runtime::Handle::try_current()
            .map_err(|_| Error::config("ConsumerEngine::new must be called within a Tokio runtime"))?;
        // Every delivery holds an in-flight permit, one of an extra loop's maybe, so the channel never holds more
        // batches: a stop, which waits for those that decode, does not wait for room in it.
        let extra = settings.extra_poller_slots * (settings.max_pollers - settings.pollers);
        let (deliveries_tx, deliveries_rx) = mpsc::channel(settings.max_in_flight + extra);
        let rate_limiter = settings.rate_limit.map(|(per_second, burst)| RateLimiter::new(per_second, burst));
        Ok(Self {
            inner: Arc::new(EngineInner {
                client: client.clone(),
                permits: Arc::new(Semaphore::new(settings.max_in_flight)),
                settling: Arc::new(Semaphore::new(settings.max_settling)),
                waiting_copies: Semaphore::new(if settings.fifo {
                    // Up to nine messages of its group may wait behind each, in slots of others.
                    (settings.max_in_flight / 20).max(1).min(settings.max_settling / 2)
                } else {
                    settings.max_settling / 2
                }),
                leases: Mutex::new(HashMap::new()),
                metrics: Arc::new(ConsumerMetrics::default()),
                next_lease_id: AtomicU64::new(1),
                deliveries_tx,
                deliveries_rx: tokio::sync::Mutex::new(DeliveryBuffer {
                    receiver: deliveries_rx,
                    leftover: VecDeque::new(),
                }),
                settle: OnceLock::new(),
                receive_token: CancellationToken::new(),
                abort_token: CancellationToken::new(),
                shutdown_token: CancellationToken::new(),
                give_up: CancellationToken::new(),
                grace: Mutex::default(),
                paused: watch::Sender::new(false),
                state: Mutex::new(EngineState::Created),
                pollers: Mutex::new(Pollers::default()),
                poller_tasks: Mutex::new(Vec::new()),
                failed_attempts: Mutex::default(),
                one_by_one_until: Mutex::default(),
                receives: Mutex::new(ReceivesInFlight::default()),
                // Messages received by someone else are left to them (see `ConsumerConfig::external`).
                leave_dropped: AtomicBool::new(settings.external),
                background: Mutex::new(Vec::new()),
                decoders: TaskTracker::new(),
                settlements: TaskTracker::new(),
                accepted: Mutex::new(TaskTracker::new()),
                rate_limiter,
                runtime,
                orphaned_receives_until: Mutex::new(None),
                envelopes,
                deleted: Mutex::new(Vec::new()),
                released_by_close: Mutex::default(),
                copying: tokio::sync::RwLock::default(),
                health: Mutex::new(HealthState::new()),
                next_look_at_counts: Mutex::new(Some(Instant::now())),
                settings,
            }),
        })
    }

    /// The queue URL.
    pub fn queue_url(&self) -> &str {
        &self.inner.settings.queue_url
    }

    /// Current lifecycle state.
    pub fn state(&self) -> EngineState {
        *self.inner.state.lock()
    }

    /// Starts receiving.
    pub fn start(&self) -> Result<()> {
        {
            let mut state = self.inner.state.lock();
            if *state != EngineState::Created {
                return Err(Error::config(format!("cannot start a consumer engine in state {}", state.as_str())));
            }
            *state = EngineState::Running;
        }
        let inner = &self.inner;
        let queue = inner.settle.get_or_init(Arc::default).clone();
        let settle_task = inner.runtime.spawn(settle::settle_loop(
            settle::SettleContext {
                client: inner.client.clone(),
                queue_url: inner.settings.queue_url.clone(),
                metrics: inner.metrics.clone(),
                linger: inner.settings.settle_linger,
                retry: inner.settings.settle_retry.clone(),
                backoff: inner.settings.settle_backoff,
                give_up: inner.give_up.clone(),
            },
            queue,
        ));
        // The receive gap starts now.
        inner.health.lock().gap_since = Instant::now();
        let mut background = vec![settle_task];
        if inner.settings.heartbeat_enabled {
            background.push(inner.runtime.spawn(heartbeat::heartbeat_loop(inner.clone())));
        }
        *inner.background.lock() = background;
        if !inner.settings.external {
            let mut tasks = inner.poller_tasks.lock();
            for _ in 0..inner.settings.pollers {
                let slot = inner.poller_slot(&mut inner.pollers.lock(), 0);
                tasks.push(inner.runtime.spawn(poller::poll_loop(slot, false)));
            }
        }
        inner.client.events().emit(EventKind::ConsumerStarted, || {
            Event::new(EventKind::ConsumerStarted, "consumer started")
                .field("queue", inner.settings.queue_name())
                .field("max_in_flight", inner.settings.max_in_flight)
                .field("min_receive_batch", inner.settings.min_receive_batch)
                .field("pollers", inner.settings.pollers)
                .field("max_pollers", inner.settings.max_pollers)
        });
        Ok(())
    }

    /// Leases messages that someone else received (an AWS Lambda event source mapping), to be decoded one by one, in
    /// their order. Settling them records deletes instead of sending them ([`Self::take_deleted`]); visibility
    /// changes, dead-letter and requeue copies are sent. Their in-flight slots are not limited: whoever received the
    /// messages bounds how many arrive at once.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] unless the engine was configured with `external` messages and is
    /// running.
    pub fn accept_records(&self, messages: Vec<ReceivedMessage>) -> Result<Vec<AcceptedRecord>> {
        let inner = &self.inner;
        if !inner.settings.external {
            return Err(Error::config("accept_records needs a consumer engine configured with external = true"));
        }
        let state = self.state();
        if state != EngineState::Running {
            return Err(Error::config(format!("cannot accept records in consumer engine state {}", state.as_str())));
        }
        let now = Instant::now();
        let accepted = TaskTracker::new();
        let leased: Vec<Lease> = {
            let mut leases = inner.leases.lock();
            messages
                .into_iter()
                .map(|message| {
                    let id = inner.next_lease_id.fetch_add(1, Ordering::Relaxed);
                    let message = Arc::new(message);
                    leases.insert(id, inner.lease_entry(&message, now));
                    Lease::new(id, inner.clone(), message, None, Some(accepted.clone()))
                })
                .collect()
        };
        *inner.accepted.lock() = accepted;
        inner.received(&leased);
        Ok(leased.into_iter().map(AcceptedRecord).collect())
    }

    /// Takes the receipt handles of the messages settled with a delete (acked, dead-lettered,
    /// requeued) since the last call, in an engine with `external` messages: whoever received
    /// them deletes them (see [`Self::accept_records`]).
    pub fn take_deleted(&self) -> Vec<String> {
        std::mem::take(&mut *self.inner.deleted.lock())
    }

    /// Waits until the settlements of the records that were accepted last completed (acks that were not awaited...),
    /// in an engine with `external` messages. Those of earlier records, which their invocation gave up as SQS was
    /// silent, or whose handler outlived it, go on beside them.
    pub async fn wait_settlements(&self) {
        let settlements = self.inner.accepted.lock().clone();
        settlements.close(); // tasks can still be spawned on a closed tracker
        settlements.wait().await;
    }

    /// Waits up to `timeout` for deliveries and returns at most `max` of them. Returns an
    /// empty list on timeout or once receiving has stopped and the buffer is empty.
    ///
    /// Buffered deliveries are always returned first, also after receiving stopped; messages
    /// that are still being decoded when receiving stops are left for [`Self::drain_buffered`]
    /// (after [`Self::stop_receiving`] returned).
    pub async fn next_batch(&self, max: usize, timeout: Duration) -> Vec<Delivery> {
        let mut buffer = self.inner.deliveries_rx.lock().await;
        let mut deliveries = Vec::new();
        if max == 0 {
            return deliveries;
        }
        if buffer.leftover.is_empty() {
            let mut batches = Vec::new();
            tokio::select! {
                biased;
                _ = buffer.receiver.recv_many(&mut batches, max) => {}
                () = self.inner.receive_token.cancelled() => {}
                () = self.inner.shutdown_token.cancelled() => {}
                () = tokio::time::sleep(timeout) => {}
            }
            buffer.leftover.extend(batches.into_iter().flatten());
        }
        buffer.take(max, &mut deliveries);
        self.inner.metrics.buffered.add(-i64::try_from(deliveries.len()).unwrap_or(0));
        deliveries
    }

    /// Returns buffered deliveries without waiting.
    pub fn drain_buffered(&self) -> Vec<Delivery> {
        let Ok(mut buffer) = self.inner.deliveries_rx.try_lock() else { return Vec::new() };
        let mut deliveries = Vec::new();
        buffer.take(usize::MAX, &mut deliveries);
        self.inner.metrics.buffered.add(-i64::try_from(deliveries.len()).unwrap_or(0));
        deliveries
    }

    /// Pauses receiving (in-flight messages keep their leases).
    pub fn pause(&self) {
        if !self.inner.paused.send_replace(true) {
            self.inner.client.events().emit(EventKind::ConsumerPaused, || {
                Event::new(EventKind::ConsumerPaused, "consumer paused")
                    .field("queue", self.inner.settings.queue_name())
            });
        }
    }

    /// Resumes receiving.
    pub fn resume(&self) {
        if self.inner.paused.send_replace(false) {
            self.inner.client.events().emit(EventKind::ConsumerResumed, || {
                Event::new(EventKind::ConsumerResumed, "consumer resumed")
                    .field("queue", self.inner.settings.queue_name())
            });
        }
    }

    /// Whether receiving is paused.
    pub fn is_paused(&self) -> bool {
        self.inner.is_paused()
    }

    /// Stops receiving and waits until every received message has been decoded into the
    /// delivery buffer (with `abort`, messages still being decoded, such as payloads being
    /// downloaded, are released instead).
    ///
    /// By default a long poll that is in flight is allowed to finish (at most `wait_time`) and
    /// whatever it returns is released immediately. Aborting it instead (`abort = true`) stops
    /// faster, but the queue keeps serving the abandoned poll on its side and may hand it
    /// messages that then stay invisible until their visibility timeout expires; messages this
    /// engine releases afterwards are therefore kept invisible until such polls are over. A call
    /// with `abort` also cuts short a call without it that is still waiting for its poll.
    pub async fn stop_receiving(&self, abort: bool) {
        {
            let mut state = self.inner.state.lock();
            if *state == EngineState::Running || *state == EngineState::Created {
                *state = EngineState::Stopping;
            }
        }
        // Cancelled before the calls in flight are looked at: pollers register a call only while
        // receiving goes on (see `begin_receive`), so none is sent unseen.
        self.inner.receive_token.cancel();
        if abort && !self.inner.abort_token.is_cancelled() && self.inner.client.backend().orphaned_polls {
            let receives = self.inner.receives.lock();
            if receives.count > 0
                && let Some(started) = receives.latest_start
            {
                // The latest call is served the longest: up to its wait time after it was sent.
                *self.inner.orphaned_receives_until.lock() = Some(started + self.inner.settings.wait_time);
            }
        }
        if abort {
            self.inner.abort_token.cancel();
        }
        let pollers = std::mem::take(&mut *self.inner.poller_tasks.lock());
        for poller in pollers {
            let _ = poller.await;
        }
        self.inner.decoders.close();
        self.inner.decoders.wait().await;
    }

    /// From now on, deliveries dropped without a settlement are left to time out instead of
    /// released (a stop that does not release unfinished messages: handlers that are cancelled,
    /// messages still waiting for one).
    pub fn leave_unsettled(&self) {
        self.inner.leave_dropped.store(true, Ordering::SeqCst);
    }

    /// Starts the time that settlements still get ([`SETTLE_GRACE`]), if it did not start before. [`ConsumerEngine::close`]
    /// does so; call it earlier when no handler runs any more and none will, but settlements are waited for first.
    pub fn begin_grace(&self) {
        let mut grace = self.inner.grace.lock();
        if grace.is_none() {
            let give_up = self.inner.give_up.clone();
            let timer = self.inner.runtime.spawn(async move {
                tokio::time::sleep(SETTLE_GRACE).await;
                give_up.cancel();
            });
            *grace = Some(timer.abort_handle());
        }
    }

    /// Closes the engine: releases (or abandons) unsettled messages, flushes pending
    /// settlements (for about 10 s at most: what SQS does not answer is given up) and stops the heartbeat. Call after [`ConsumerEngine::stop_receiving`]
    /// and after in-flight handlers finished or were cancelled.
    pub async fn close(&self, release_unsettled: bool) {
        if !release_unsettled {
            self.leave_unsettled();
        }
        self.stop_receiving(false).await;
        self.begin_grace();
        self.settle_rest(release_unsettled).await;
        if let Some(timer) = &*self.inner.grace.lock() {
            timer.abort();
        }
        let was = std::mem::replace(&mut *self.inner.state.lock(), EngineState::Stopped);
        if was != EngineState::Stopped {
            self.inner.client.events().emit(EventKind::ConsumerStopped, || {
                Event::new(EventKind::ConsumerStopped, "consumer stopped")
                    .field("queue", self.inner.settings.queue_name())
            });
        }
    }

    /// Settles what the engine still holds and ends its tasks.
    async fn settle_rest(&self, release_unsettled: bool) {
        // Background acks complete first: they need the settle loop, which stops below.
        self.inner.settlements.close();
        self.inner.settlements.wait().await;
        let buffered = self.drain_buffered();
        if release_unsettled {
            // Together: one batch call per ten messages instead of one round trip each.
            futures::future::join_all(buffered.iter().map(|delivery| delivery.lease.release())).await;
        }
        drop(buffered);
        let queue = self.inner.settle_queue().filter(|_| release_unsettled);
        let (mut remaining, mut extending) = (Vec::new(), Vec::new());
        {
            // At once: a lease that is gone from the table is known to be released here.
            let (mut leases, mut released) = (self.inner.leases.lock(), self.inner.released_by_close.lock());
            self.inner.metrics.in_flight.add(-i64::try_from(leases.len()).unwrap_or(0));
            for (id, entry) in leases.drain() {
                extending.extend(entry.extending.clone());
                if queue.is_some() && matches!(entry.status, LeaseStatus::Buffered | LeaseStatus::Active) {
                    let (outcome, receiver) = watch::channel(None);
                    released.insert(id, receiver);
                    remaining.push((entry, outcome));
                }
            }
        }
        if let Some(queue) = queue {
            // After the extensions in flight, which would hide the messages again (also those that handlers settle).
            let wait = self.inner.extension_wait();
            futures::future::join_all(extending.into_iter().map(|extension| async move {
                let ended = tokio::time::timeout(wait, extension.cancelled_owned());
                let _ = self.inner.give_up.run_until_cancelled(ended).await;
            }))
            .await;
            let mut replies = Vec::new();
            for (entry, outcome) in remaining {
                let (reply, receiver) = tokio::sync::oneshot::channel();
                let hand_back = self.inner.hand_back(&entry);
                let mut command = SettleCommand::new(
                    entry.message.receipt_handle.clone(),
                    SettleKind::Visibility(self.inner.hidden_for(Duration::ZERO, hand_back)),
                    Some(Reply::Channel(reply)),
                );
                command.urgent = true;
                command.visible_until = self.inner.given_up_at(hand_back);
                // Refused by a queue that has closed, it drops the reply, which is reported as a failure below.
                let _ = queue.push(command);
                replies.push((entry.message, receiver, outcome));
            }
            for (message, receiver, outcome) in replies {
                let result = receiver.await.unwrap_or_else(|_| Err(settle::closed()));
                self.inner.report_release(&message.message_id, &result);
                outcome.send_replace(Some(result));
            }
        }
        {
            // After the copies that are being sent meanwhile: their originals are to be deleted.
            let _none = self.inner.copying.write().await;
            if let Some(queue) = self.inner.settle_queue() {
                queue.close();
            }
        }
        self.inner.shutdown_token.cancel();
        let background: Vec<_> = self.inner.background.lock().drain(..).collect();
        for task in background {
            let _ = task.await;
        }
    }

    /// A snapshot of the engine's statistics.
    pub fn stats(&self) -> EngineStats {
        EngineStats {
            state: self.state(),
            paused: self.is_paused(),
            leases: self.inner.leases.lock().len(),
            available_permits: self.inner.permits.available_permits(),
            metrics: self.inner.metrics.snapshot(),
        }
    }

    /// How receiving goes: when a receive last succeeded, for how long none has, the failures
    /// since and the latest one. Readiness and liveness probes build on it.
    pub fn receive_health(&self) -> ReceiveHealth {
        let mut health = self.inner.health.lock();
        health.payloads.expire();
        health.sns_certificates.expire();
        health.foreign_certificates.expire();
        let receive_gap = if self.inner.settings.external { Duration::ZERO } else { health.gap(Instant::now()) };
        ReceiveHealth {
            last_receive_at: health.last_success,
            receive_gap,
            consecutive_failures: health.consecutive_failures,
            last_error: health.last_error.clone(),
            payloads: health.payloads.clone(),
            sns_certificates: health.sns_certificates.clone(),
            foreign_certificates: health.foreign_certificates.clone(),
        }
    }

    /// The engine's metrics.
    pub fn metrics(&self) -> &Arc<ConsumerMetrics> {
        &self.inner.metrics
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod soak;
