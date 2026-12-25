//! Leases: exclusive, heartbeat-protected ownership of a received message.
//!
//! A lease exists from the moment a message is received until it is settled (acked,
//! retried, released, requeued or dead-lettered). The heartbeat keeps the message invisible to
//! other consumers until its settlement starts, or, when the settlement deletes the message (an
//! ack, and the send-then-delete of a dead-letter forward or a requeue), until the settlement
//! completed. Until its settlement starts, the lease holds one in-flight permit,
//! which is what bounds how many unsettled messages a consumer holds at once. A settlement
//! exchanges that permit for a settling permit (bounding the settlement backlog), so the
//! poller can refill the slot during the settlement's round trip. Dropping an unsettled lease
//! releases the message (makes it visible again immediately) as a safety net, unless the lease
//! was left ([`Lease::leave`]) or the engine stops without releasing unsettled messages
//! ([`ConsumerEngine::leave_unsettled`](super::ConsumerEngine::leave_unsettled)).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use parking_lot::Mutex;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tokio::sync::{OwnedSemaphorePermit, oneshot};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::EngineInner;
use super::config::MAX_VISIBILITY;
use super::settle::{
    Reply, SettleCommand, SettleKind, SettleQueue, closed, gave_up, may_have_applied, too_late, unless_given_up,
};
use crate::backend::{ReceivedMessage, SendRequest};
use crate::error::{AwsError, AwsErrorKind, Error, Result};
use crate::events::{Event, EventKind};
use crate::retry::Backoff;
use crate::transport::{SQS_MAX_MESSAGE_SIZE, sns_notification};
use crate::types::attributes::{MAX_ATTRIBUTES, attributes_encoded_len, make_numbers_sendable};
use crate::types::text::is_sqs_safe_text;
use crate::types::{AttributeValue, MessageAttributes, reserved};

/// Lifecycle state of a lease.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseStatus {
    /// Received and waiting for a handler.
    Buffered,
    /// Being processed.
    Active,
    /// A settlement is in progress (heartbeats continue while it deletes the message, see
    /// `LeaseEntry::deleting`).
    Settling,
    /// The receipt handle is no longer valid (the message may be redelivered).
    Lost,
    /// The maximum lease duration was reached; heartbeats stopped.
    Expired,
    /// Settled (no longer tracked).
    Settled,
}

impl LeaseStatus {
    /// Lowercase name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Buffered => "buffered",
            Self::Active => "active",
            Self::Settling => "settling",
            Self::Lost => "lost",
            Self::Expired => "expired",
            Self::Settled => "settled",
        }
    }
}

/// Bookkeeping for one lease (owned by the engine's lease table).
#[derive(Debug)]
pub(crate) struct LeaseEntry {
    /// The message (shared with its [`Lease`]: its receipt handle and id are not copied).
    pub message: Arc<ReceivedMessage>,
    pub received_at: Instant,
    pub visible_until: Instant,
    pub next_heartbeat: Instant,
    pub max_until: Instant,
    pub status: LeaseStatus,
    /// The settlement in progress deletes the message (an ack, a dead-letter forward or a
    /// requeue): heartbeats keep extending the lease while it is [`LeaseStatus::Settling`], so
    /// the message cannot become visible again while its delete (or the send before it) is slow
    /// or retried. Retries and releases change the visibility themselves and are not extended.
    pub deleting: bool,
    /// Set while a heartbeat extension of the lease is in flight; cancelled when its call ended.
    pub extending: Option<CancellationToken>,
    /// Heartbeat extensions that failed in a row (their retries back off, see
    /// `heartbeat::retry_delay`).
    pub extension_failures: u32,
    /// The visibility ran out while the lease was held, and was reported (once per lease, see
    /// [`LeaseEntry::lapse`]); set from the start where the engine cannot tell (`external`).
    pub lapsed: bool,
    /// The message was visible for a while before it was extended again: another consumer may have received it.
    pub shared: bool,
    /// An extension since the last that succeeded may have been applied, although it failed.
    pub unsure: bool,
}

/// What the clock tells of a message that is to go back ([`EngineInner::hand_back`]).
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct HandBack {
    /// When it becomes visible by itself, or did, as far as SQS answered (`None`: whoever received it knows).
    pub visible_until: Option<Instant>,
    /// It was visible for a while before it was extended again.
    pub shared: bool,
    /// An extension that failed without an answer may hide it for longer.
    pub unsure: bool,
    /// An extension was in flight as its lease was given up, which likely hides it for longer.
    pub in_flight: bool,
}

impl HandBack {
    /// Whether its visibility has run out by now, unless an extension that is not known of was made.
    fn ran_out(self) -> bool {
        self.visible_until.is_some_and(|until| until <= Instant::now())
    }

    /// Whether another consumer may have received it although it may be hidden now.
    pub(crate) fn is_shared(self) -> bool {
        self.shared || ((self.unsure || self.in_flight) && self.ran_out())
    }

    /// Whether another consumer may have the message by now.
    fn may_be_taken(self) -> bool {
        self.shared || self.ran_out()
    }

    /// Notes an extension by `timeout` that was sent at `started` and answered now.
    fn extended(&mut self, started: Instant, timeout: Duration, fifo: bool) {
        // It may have been sent more than once, and applied as late as now.
        self.shared |= !fifo && self.may_be_taken();
        (self.unsure, self.in_flight) = (false, false);
        self.visible_until = self.visible_until.map(|_| started + timeout);
    }
}

impl LeaseEntry {
    /// Notes an extension by `timeout` that was sent at `started` and reached SQS until `applied`.
    pub(crate) fn extended(&mut self, started: Instant, timeout: Duration, applied: Instant) {
        self.shared |= self.visible_until <= applied;
        self.unsure = false;
        self.visible_until = started + timeout;
    }

    /// When the message's visibility ran out by `now` while the lease was held and this was not
    /// reported yet: marks it reported and returns how long ago it ran out.
    ///
    /// On standard queues SQS keeps accepting a receipt handle after the message was received
    /// again, so an extension or a delete that succeeds afterwards does not mean that no one
    /// else received the message: the time is all the engine can go by. A lost lease was
    /// reported as lost already.
    pub(crate) fn lapse(&mut self, now: Instant) -> Option<Duration> {
        if self.lapsed || self.visible_until > now || self.status == LeaseStatus::Lost {
            return None;
        }
        self.lapsed = true;
        Some(now.saturating_duration_since(self.visible_until))
    }
}

/// How a message was settled (used for events and metrics).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Acked,
    Retried,
    Released,
    Requeued,
    DeadLettered,
}

/// A handle to a leased message.
pub struct Lease {
    pub(crate) id: u64,
    pub(crate) inner: Arc<EngineInner>,
    pub(crate) message: Arc<ReceivedMessage>,
    /// In-flight slot: held from receipt until the settlement starts.
    permit: Mutex<Option<OwnedSemaphorePermit>>,
    /// Settling slot: held while the settlement is in progress.
    settling: Mutex<Option<OwnedSemaphorePermit>>,
    /// When the message becomes visible by itself, once the lease was left (see [`Lease::leave`]).
    left: Mutex<HandBack>,
    settled: AtomicBool,
    /// See [`Lease::copy_refused`].
    copy_refused: AtomicBool,
    /// The next settlement is awaited by a handler (see [`Lease::mark_awaited`]).
    awaited: AtomicBool,
    /// How many settlements are awaited, when everything that could settle waits (0: unknown;
    /// see [`Lease::mark_awaited`]).
    waiting_handlers: AtomicUsize,
    /// Tracks the settlements of the records accepted with it (`external` messages, see
    /// [`ConsumerEngine::wait_settlements`](super::ConsumerEngine::wait_settlements)).
    accepted: Option<TaskTracker>,
    /// Whether its publisher gave the message an id, once it is decoded.
    pub(crate) identified: OnceLock<bool>,
}

impl std::fmt::Debug for Lease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Lease").field("id", &self.id).field("message_id", &self.message.message_id).finish()
    }
}

const MAX_DETAIL_LEN: usize = 1024;

/// How long a copy for the dead-letter queue is tried again while nothing answers, or SQS says that it is out: the
/// message comes back otherwise, without what its handler said of it.
const COPY_PATIENCE: Duration = Duration::from_secs(120);
/// The pauses between those tries, each of which has the retries of the AWS SDK. There are six at most: one whose answer
/// is lost may have left a copy.
const COPY_PAUSES: Backoff =
    Backoff { initial: Duration::from_secs(5), max: Duration::from_secs(40), multiplier: 2.0, jitter: false };

fn truncate(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_string();
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &text[..end])
}

/// JSON with the characters escaped that JSON allows and SQS refuses (they occur only inside of strings).
fn sqs_safe_json(json: String) -> String {
    if is_sqs_safe_text(&json) {
        return json;
    }
    json.replace('\u{fffe}', "\\ufffe").replace('\u{ffff}', "\\uffff")
}

/// SQS's code for a message that is too large (and others).
const TOO_LARGE: &str = "InvalidParameterValue";

/// The code of a refusal of the request itself, without the namespace that SQS's query protocol puts before it.
fn refusal(result: &Result<()>) -> Option<&str> {
    let error = result.as_ref().err()?.aws().filter(|error| error.kind == AwsErrorKind::InvalidRequest)?;
    let code = error.code.as_deref().unwrap_or_default();
    Some(code.rsplit('.').next().unwrap_or(code))
}

impl Lease {
    pub(crate) fn new(
        id: u64,
        inner: Arc<EngineInner>,
        message: Arc<ReceivedMessage>,
        permit: Option<OwnedSemaphorePermit>,
        accepted: Option<TaskTracker>,
    ) -> Self {
        Self {
            id,
            inner,
            message,
            permit: Mutex::new(permit),
            settling: Mutex::new(None),
            left: Mutex::default(),
            settled: AtomicBool::new(false),
            copy_refused: AtomicBool::new(false),
            awaited: AtomicBool::new(false),
            waiting_handlers: AtomicUsize::new(0),
            accepted,
            identified: OnceLock::new(),
        }
    }

    /// Runs what the settlement still needs in the background.
    /// [`ConsumerEngine::close`](super::ConsumerEngine::close) waits for it.
    pub(crate) fn spawn_settlement(&self, settlement: impl Future<Output = ()> + Send + 'static) {
        let EngineInner { settlements, runtime, .. } = &*self.inner;
        match &self.accepted {
            Some(accepted) => settlements.spawn_on(accepted.track_future(settlement), runtime),
            None => settlements.spawn_on(settlement, runtime),
        };
    }

    /// The raw received message.
    pub fn message(&self) -> &ReceivedMessage {
        &self.message
    }

    /// Whether the lease has been settled (or settlement has started).
    pub fn is_settled(&self) -> bool {
        self.settled.load(Ordering::SeqCst)
    }

    /// Whether [`Lease::requeue`] made the message itself visible again, as SQS takes no copy of it.
    pub fn copy_refused(&self) -> bool {
        self.copy_refused.load(Ordering::SeqCst)
    }

    /// Current status.
    pub fn status(&self) -> LeaseStatus {
        self.inner.leases.lock().get(&self.id).map_or(LeaseStatus::Settled, |entry| entry.status)
    }

    /// Seconds until the message becomes visible again (0 when settled or unknown).
    pub fn remaining_visibility(&self) -> Duration {
        self.inner
            .leases
            .lock()
            .get(&self.id)
            .map_or(Duration::ZERO, |entry| entry.visible_until.saturating_duration_since(Instant::now()))
    }

    /// See [`EngineInner::hand_back`].
    pub(crate) fn hand_back(&self) -> HandBack {
        let left = *self.left.lock();
        self.inner.leases.lock().get(&self.id).map_or(left, |entry| self.inner.hand_back(entry))
    }

    /// Stops protecting the message without settling it: heartbeats stop, its in-flight slot is
    /// freed, and it becomes visible again when its visibility timeout runs out (instead of right
    /// away, as when an unsettled lease is dropped). Until then it can still be settled. Does
    /// nothing once a settlement started.
    pub fn leave(&self) {
        if self.is_settled() {
            return;
        }
        {
            let mut leases = self.inner.leases.lock();
            if let Some(entry) = leases.remove(&self.id) {
                *self.left.lock() = self.inner.hand_back(&entry);
                self.inner.metrics.in_flight.add(-1);
            }
        }
        self.permit.lock().take();
    }

    /// Marks the message as being processed (stops counting it as buffered).
    pub fn mark_active(&self) {
        if let Some(entry) = self.inner.leases.lock().get_mut(&self.id)
            && entry.status == LeaseStatus::Buffered
        {
            entry.status = LeaseStatus::Active;
        }
    }

    /// Starts a settlement: waits for a settling slot (heartbeats keep protecting the message
    /// meanwhile), then hands the in-flight slot back so that receiving continues while the
    /// settlement completes. The lease stays tracked until [`Lease::finish`]; heartbeats keep
    /// extending it meanwhile if the settlement `deletes` the message.
    async fn begin(&self, deletes: bool) -> Result<()> {
        self.claim()?;
        self.start_settling(deletes).await;
        Ok(())
    }

    /// Marks the lease as being settled; fails if a settlement was requested already.
    pub(crate) fn claim(&self) -> Result<()> {
        if self.settled.swap(true, Ordering::SeqCst) {
            return Err(Error::Lease(format!("message {} was already settled", self.message.message_id)));
        }
        Ok(())
    }

    /// Waits for a settling slot and enters it (see [`Lease::begin`]).
    pub(crate) async fn start_settling(&self, deletes: bool) {
        // The semaphore is never closed, so this only fails if the engine is gone. A closing engine that has waited
        // long enough lets the rest go at once: slots that calls without an answer hold would come free too late.
        let slot = self.inner.settling.clone().acquire_owned();
        let permit = self.inner.give_up.run_until_cancelled(slot).await.and_then(Result::ok);
        self.enter_settling(permit, deletes);
    }

    /// Takes the settling slot, then hands the in-flight slot back.
    fn enter_settling(&self, permit: Option<OwnedSemaphorePermit>, deletes: bool) {
        if let Some(permit) = permit {
            *self.settling.lock() = Some(permit);
            self.inner.metrics.settling.add(1);
        }
        let lapsed = self.inner.leases.lock().get_mut(&self.id).and_then(|entry| {
            let lapsed = entry.lapse(Instant::now());
            entry.status = LeaseStatus::Settling;
            entry.deleting = deletes;
            lapsed
        });
        self.permit.lock().take();
        if let Some(overdue) = lapsed {
            self.inner.report_lapse(&self.message, overdue);
        }
    }

    /// Returns the settling slot (if one is held).
    fn end_settling(&self) {
        if self.settling.lock().take().is_some() {
            self.inner.metrics.settling.add(-1);
        }
    }

    /// Forgets the lease, whose settlement has ended.
    fn end(&self) {
        if self.inner.leases.lock().remove(&self.id).is_some() {
            self.inner.metrics.in_flight.add(-1);
        }
        self.permit.lock().take();
        self.end_settling();
    }

    fn finish(&self, outcome: Outcome, result: &Result<()>) {
        self.end();
        let metrics = &self.inner.metrics;
        let queue = self.inner.settings.queue_name();
        let message_id = self.message.message_id.as_str();
        match (outcome, result) {
            (Outcome::Acked, Ok(())) => {
                metrics.messages_acked.inc();
                self.inner.client.events().emit(EventKind::MessageAcked, || {
                    Event::new(EventKind::MessageAcked, "message acked")
                        .field("queue", queue)
                        .field("sqs_message_id", message_id)
                });
            }
            (Outcome::Acked, Err(error)) => {
                metrics.ack_failures.inc();
                self.inner.client.events().emit(EventKind::MessageAckFailed, || {
                    Event::new(EventKind::MessageAckFailed, "failed to delete message; it may be redelivered")
                        .field("queue", queue)
                        .field("sqs_message_id", message_id)
                        .error(error)
                });
            }
            (Outcome::Retried, Ok(())) => metrics.messages_retried.inc(),
            (Outcome::Retried, Err(_)) => metrics.retry_failures.inc(),
            (Outcome::Released, result) => self.inner.report_release(message_id, result),
            (Outcome::Requeued, Ok(())) => metrics.messages_requeued.inc(),
            (Outcome::Requeued, Err(_)) => metrics.requeue_failures.inc(),
            (Outcome::DeadLettered, Ok(())) => metrics.messages_dead_lettered.inc(),
            (Outcome::DeadLettered, Err(_)) => metrics.dead_letter_failures.inc(),
        }
    }

    async fn settle(&self, kind: SettleKind) -> Result<()> {
        let (reply, receiver) = oneshot::channel();
        self.queue(kind, Reply::Channel(reply));
        receiver.await.map_err(|_| Error::Shutdown("the consumer closed before settling".into()))?
    }

    /// Hands a settlement command to the settle loop, which sends the outcome to `reply` (right
    /// away if the consumer is closed).
    pub(crate) fn queue(&self, kind: SettleKind, reply: Reply) {
        if kind == SettleKind::Delete && self.inner.settings.external {
            // Whoever received the message deletes it (see `ConsumerConfig::external`).
            self.inner.deleted.lock().push(self.message.receipt_handle.clone());
            reply.send(Ok(()));
            return;
        }
        let Some(queue) = self.inner.settle_queue() else {
            reply.send(Err(closed()));
            return;
        };
        let mut command = SettleCommand::new(self.message.receipt_handle.clone(), kind, Some(reply));
        if matches!(kind, SettleKind::Visibility(_)) {
            command.visible_until = self.inner.given_up_at(self.hand_back());
        }
        command.awaited = self.awaited.swap(false, Ordering::SeqCst);
        command.waiting_handlers = Some(self.waiting_handlers.swap(0, Ordering::SeqCst)).filter(|&n| n > 0);
        if let Err(Some(reply)) = queue.push(command) {
            reply.send(Err(closed()));
        }
    }

    /// Notes that a handler (or a FIFO message group) waits for this lease's next settlement or
    /// explicit extension, so that the batch it joins is not held back for settlements that
    /// cannot come.
    ///
    /// `waiting_handlers`: when every handler that could request another settlement waits for
    /// one, how many settlements are awaited. The settle loop sends the batch as soon as it holds
    /// that many awaited settlements; while fewer are pending, some of them were sent already,
    /// and their completion will soon make room for handlers that settle more.
    pub fn mark_awaited(&self, waiting_handlers: Option<usize>) {
        self.awaited.store(true, Ordering::SeqCst);
        self.waiting_handlers.store(waiting_handlers.unwrap_or(0), Ordering::SeqCst);
    }

    fn cap_visibility(&self, timeout: Duration) -> Duration {
        let received_at = self.inner.leases.lock().get(&self.id).map(|entry| entry.received_at);
        let elapsed = received_at.map_or(Duration::ZERO, |at| at.elapsed());
        timeout.min(MAX_VISIBILITY.saturating_sub(elapsed + Duration::from_secs(5)))
    }

    /// Deletes the message (successful processing).
    pub async fn ack(&self) -> Result<()> {
        self.claim()?;
        self.ack_claimed().await
    }

    /// [`Lease::ack`] after [`Lease::claim`] succeeded.
    pub(crate) async fn ack_claimed(&self) -> Result<()> {
        self.start_settling(true).await;
        let result = self.settle(SettleKind::Delete).await;
        self.finish(Outcome::Acked, &result);
        result
    }

    /// The fast path of an ack after [`Lease::claim`]: when a settling slot is free (the usual
    /// case), takes it and queues the delete with `reply` right away, so acks requested one after
    /// another reach the settle loop in that order. Hands `reply` back when no slot is free.
    pub(crate) fn try_queue_ack(&self, reply: Reply) -> std::result::Result<(), Reply> {
        let Ok(permit) = self.inner.settling.clone().try_acquire_owned() else {
            return Err(reply);
        };
        self.enter_settling(Some(permit), true);
        self.queue(SettleKind::Delete, reply);
        Ok(())
    }

    /// Records the outcome of an ack whose delete was queued with [`Lease::queue`].
    pub(crate) fn finish_ack(&self, result: &Result<()>) {
        self.finish(Outcome::Acked, result);
    }

    /// Makes the message visible again after `delay` (retry with backoff).
    pub async fn nack(&self, delay: Duration) -> Result<()> {
        self.begin(false).await?;
        self.go_back(delay).await
    }

    /// [`Lease::nack`] once its settlement began.
    async fn go_back(&self, delay: Duration) -> Result<()> {
        self.inner.after_extension(self.id).await;
        let delay = self.cap_visibility(self.inner.hidden_for(delay, self.hand_back()));
        let result = if self.is_closed() { Err(closed()) } else { self.settle(SettleKind::Visibility(delay)).await };
        self.finish(Outcome::Retried, &result);
        if result.is_ok() {
            self.inner.client.events().emit(EventKind::MessageRetryScheduled, || {
                let delay = crate::util::whole_seconds(delay); // as SQS is asked for it
                Event::new(EventKind::MessageRetryScheduled, format!("message will be retried in {}s", delay.as_secs()))
                    .field("queue", self.inner.settings.queue_name())
                    .field("sqs_message_id", &self.message.message_id)
                    .field("delay_seconds", delay.as_secs_f64())
                    .field("receive_count", self.message.system.approximate_receive_count)
            });
        }
        result
    }

    /// Makes the message visible again immediately (no processing happened).
    pub async fn release(&self) -> Result<()> {
        self.begin(false).await?;
        if let Some(result) = self.released_by_close().await {
            self.end(); // which the close has told of
            return result;
        }
        self.inner.after_extension(self.id).await;
        let hidden = self.inner.hidden_for(Duration::ZERO, self.hand_back());
        let result = self.settle(SettleKind::Visibility(hidden)).await;
        self.finish(Outcome::Released, &result);
        result
    }

    /// The outcome of the close's release of the message, if it took the message: one call for both, and one report.
    async fn released_by_close(&self) -> Option<Result<()>> {
        let mut outcome = self.inner.released_by_close.lock().get(&self.id)?.clone();
        if outcome.borrow().is_some() {
            return Some(Err(closed())); // the message may be another's by now
        }
        // `None` if the close was cancelled before SQS answered, and has told nothing.
        outcome.wait_for(Option::is_some).await.ok()?.clone()
    }

    /// Whether the engine has closed as far as this message goes: the close hands it back, or no settlement is taken any
    /// more. It may be another consumer's by now.
    fn is_closed(&self) -> bool {
        // (A close that was cancelled before SQS answered dropped the sender: see `released_by_close`.)
        let released = self.inner.released_by_close.lock().get(&self.id).is_some_and(|outcome| {
            let closing = outcome.has_changed().is_ok(); // first: the sender goes once it has told
            closing || outcome.borrow().is_some()
        });
        // With `external`, a delete is only noted, for whoever received the message.
        released || !self.inner.settings.external && self.inner.settle_queue().is_some_and(SettleQueue::is_closed)
    }

    /// Sets the visibility timeout to `timeout` from now without settling.
    pub async fn extend(&self, timeout: Duration) -> Result<()> {
        if self.is_settled() {
            return Err(Error::Lease(format!("message {} was already settled", self.message.message_id)));
        }
        let timeout = self.cap_visibility(timeout);
        let started = Instant::now();
        let result = self.settle(SettleKind::Extend(timeout)).await;
        if result.as_ref().is_err_and(may_have_applied) {
            if let Some(entry) = self.inner.leases.lock().get_mut(&self.id) {
                entry.unsure = true;
            }
            self.left.lock().unsure = !self.inner.settings.fifo;
        }
        result?;
        if let Some(entry) = self.inner.leases.lock().get_mut(&self.id) {
            let settings = &self.inner.settings;
            entry.extended(started, timeout, Instant::now()); // it may have been sent more than once
            // A heartbeat sets the visibility to `extend_by`: it must not shorten a longer extension,
            // so it takes over when as little is left as after its own extensions.
            let takeover =
                (started + timeout).checked_sub(settings.extend_by).map(|at| at + settings.heartbeat_interval);
            entry.next_heartbeat =
                (started + settings.heartbeat_interval.min(timeout / 2)).max(takeover.unwrap_or(started));
        } else {
            self.left.lock().extended(started, timeout, self.inner.settings.fifo);
        }
        Ok(())
    }

    /// Forwards the message to the dead-letter queue, then deletes it.
    ///
    /// The original body and attributes are preserved (so the message can be redriven),
    /// and a `fanferro.dead-letter` attribute records why it was dead-lettered. While the dead-letter queue is out,
    /// this takes up to about two minutes.
    pub async fn dead_letter(&self, reason: &str, details: &BTreeMap<String, String>) -> Result<()> {
        self.dead_letter_within(reason, details, COPY_PATIENCE).await
    }

    /// The same, but fails after one call: for a handler that waits for it, and has a slot others could use.
    pub async fn dead_letter_at_once(&self, reason: &str, details: &BTreeMap<String, String>) -> Result<()> {
        self.dead_letter_within(reason, details, Duration::ZERO).await
    }

    async fn dead_letter_within(
        &self,
        reason: &str,
        details: &BTreeMap<String, String>,
        patience: Duration,
    ) -> Result<()> {
        let Some(dlq_url) = self.inner.settings.dead_letter_queue_url.clone() else {
            return Err(Error::config(format!(
                "cannot dead-letter message {}: no dead-letter queue is configured for {}",
                self.message.message_id, self.inner.settings.queue_url
            )));
        };
        self.begin(true).await?;
        let copying = self.inner.copying.read().await;
        let forwarded = self.forward_to_dead_letter_queue(&dlq_url, reason, details, patience).await;
        let sent = forwarded.is_ok();
        let result = match forwarded {
            Ok(()) => self.settle(SettleKind::Delete).await,
            Err(error) => Err(error),
        };
        drop(copying);
        self.finish(Outcome::DeadLettered, &result);
        let message_id = self.message.message_id.as_str();
        let queue = self.inner.settings.queue_name();
        let dead_letter_queue = self.inner.settings.dead_letter_queue_name.as_deref().unwrap_or(&dlq_url);
        match &result {
            Ok(()) => self.inner.client.events().emit(EventKind::MessageDeadLettered, || {
                Event::new(EventKind::MessageDeadLettered, format!("message dead-lettered: {reason}"))
                    .field("queue", queue)
                    .field("dead_letter_queue", dead_letter_queue)
                    .field("sqs_message_id", message_id)
                    .field("reason", reason)
            }),
            Err(error) => self.inner.client.events().emit(EventKind::MessageDeadLetterFailed, || {
                let denied = error.aws().is_some_and(AwsError::lacks_permission);
                let text = match (sent, denied) {
                    (true, true) => {
                        "the dead-letter queue has a copy of the message, but the message itself could not be deleted: \
                         access denied; grant the consumer sqs:DeleteMessage on its queue, or each receive adds a copy"
                    }
                    (true, false) => {
                        "the dead-letter queue has a copy of the message, but the message itself could not be deleted: \
                         it comes back and may be sent there again"
                    }
                    (false, true) => {
                        "failed to forward message to the dead-letter queue: access denied; grant the consumer \
                         sqs:SendMessage on it, or its messages come back to their own queue until they expire"
                    }
                    (false, false) if error.aws().is_some_and(AwsError::lacks_key) => {
                        "failed to forward message to the dead-letter queue: its KMS key denied access; grant the \
                         consumer kms:GenerateDataKey and kms:Decrypt on that key, or its messages come back to their \
                         own queue until they expire"
                    }
                    (false, false) => "failed to forward message to the dead-letter queue",
                };
                Event::new(EventKind::MessageDeadLetterFailed, text)
                    .field("queue", queue)
                    .field("dead_letter_queue", dead_letter_queue)
                    .field("sqs_message_id", message_id)
                    .field("reason", reason)
                    .error(error)
            }),
        }
        result
    }

    /// Sends the copy of a message that is deleted afterwards. None is begun once the closing engine gave up: with
    /// too little time left for both, the message would stay beside its copy. Nor of a message that the close handed back, or that cannot be deleted
    /// any more (in Lambda, whose service deletes, that is not known here).
    /// The caller holds [`EngineInner::copying`] until the delete is made.
    async fn send_copy(&self, queue_url: &str, request: SendRequest) -> Result<()> {
        if self.inner.give_up.is_cancelled() {
            return Err(gave_up());
        }
        if self.is_closed() {
            return Err(closed());
        }
        let sending = self.inner.client.backend().sqs.send_message(queue_url, request);
        unless_given_up(&self.inner.give_up, sending).await.map(drop)
    }

    async fn forward_to_dead_letter_queue(
        &self,
        dlq_url: &str,
        reason: &str,
        details: &BTreeMap<String, String>,
        patience: Duration,
    ) -> Result<()> {
        let message = &self.message;
        let mut info = serde_json::Map::new();
        info.insert("reason".into(), truncate(reason, MAX_DETAIL_LEN).into());
        info.insert(
            "source".into(),
            self.inner.settings.queue_arn.clone().unwrap_or_else(|| self.inner.settings.queue_url.clone()).into(),
        );
        info.insert("sqs_message_id".into(), message.message_id.clone().into());
        info.insert("receive_count".into(), message.system.approximate_receive_count.into());
        info.insert("time".into(), OffsetDateTime::now_utc().format(&Rfc3339).unwrap_or_default().into());
        for (key, value) in details {
            info.insert(key.clone(), truncate(value, MAX_DETAIL_LEN).into());
        }
        let mut attributes = message.attributes.clone();
        make_numbers_sendable(&mut attributes);
        // Without the metadata when there is no room for it: SQS would refuse the copy each time, and
        // the message would never leave the queue.
        // Nor with that of an earlier time: it would name another queue and reason.
        let mut plain = attributes.clone();
        plain.remove(reserved::DEAD_LETTER);
        // The hundredth place goes to the reason rather than to the attempt of a copy that names its first SQS id: a
        // redrive resets the attempts, but it keeps the id (ADR 0028).
        if plain.len() >= MAX_ATTRIBUTES && plain.contains_key(reserved::SQS_ID) {
            attributes.remove(reserved::ATTEMPT);
        }
        if attributes.len() < MAX_ATTRIBUTES || attributes.contains_key(reserved::DEAD_LETTER) {
            let info = AttributeValue::string(sqs_safe_json(serde_json::Value::Object(info).to_string()));
            attributes.insert(reserved::DEAD_LETTER.into(), info);
            let too_large =
                |attributes: &_| message.body.len() + attributes_encoded_len(attributes) > SQS_MAX_MESSAGE_SIZE;
            // The reason, and where to redrive the message to, matter more than the SQS id that it had first.
            if too_large(&attributes) && attributes.remove(reserved::SQS_ID).is_some() {
                // Its place is the attempt's again.
                attributes
                    .extend(plain.get_key_value(reserved::ATTEMPT).map(|(name, value)| (name.clone(), value.clone())));
                if too_large(&attributes) && plain.len() >= MAX_ATTRIBUTES {
                    attributes.remove(reserved::ATTEMPT); // the reason alone may fit
                }
            }
            if too_large(&attributes) {
                attributes.clone_from(&plain);
            }
        }
        let fifo = self.inner.settings.dead_letter_fifo;
        let request = SendRequest {
            body: message.body.clone(),
            attributes,
            delay: None,
            group_id: if fifo {
                Some(message.system.message_group_id.clone().unwrap_or_else(|| "fanferro-dead-letter".into()))
            } else {
                None
            },
            deduplication_id: fifo.then(|| message.message_id.clone()),
            trace_header: message.system.aws_trace_header.clone(),
        };
        // The dead-letter queue's own MaximumMessageSize, which is not known here, may be lower.
        let without_metadata =
            (request.attributes != plain).then(|| SendRequest { attributes: plain, ..request.clone() });
        let mut result = self.send_dead_letter(dlq_url, &request, patience).await;
        if refusal(&result).is_some_and(|code| code != TOO_LARGE) {
            // It may have been in passing. Without the metadata nobody would know why the message is there, nor
            // where to redrive it: if this fails too, the message stays in its queue instead.
            result = self.send_dead_letter(dlq_url, &request, patience).await;
        }
        match without_metadata {
            Some(smaller) if refusal(&result) == Some(TOO_LARGE) => {
                self.send_dead_letter(dlq_url, &smaller, patience).await
            }
            _ => result,
        }
    }

    /// Sends a copy to the dead-letter queue, for a while if need be: the message has failed for good, and what its
    /// handler said of it is known only here.
    async fn send_dead_letter(&self, dlq_url: &str, request: &SendRequest, patience: Duration) -> Result<()> {
        let settings = &self.inner.settings;
        let kept = settings.heartbeat_enabled && !settings.external;
        let until = Instant::now() + patience;
        let mut attempt = 0;
        let mut place = None;
        loop {
            let result = self.send_copy(dlq_url, request.clone()).await;
            let pause = COPY_PAUSES.delay(attempt);
            attempt += 1;
            let again = result.as_ref().is_err_and(Error::is_retryable) && kept && Instant::now() + pause < until;
            if place.is_none() && again {
                place = self.inner.waiting_copies.try_acquire().ok();
            }
            // A stop has no time for this, and nor has a message that someone else receives by now.
            if !again
                || place.is_none()
                || self.inner.receive_token.run_until_cancelled(tokio::time::sleep(pause)).await.is_none()
                || self.remaining_visibility().is_zero()
            {
                return result;
            }
        }
    }

    /// Whether a copy, which gets an SQS id of its own, is to name this message's: only that tells an idempotency store
    /// that it knows a message without a publisher's id already (ADR 0028).
    ///
    /// Of a message that could not be read, for its payload or certificate, the attributes tell, also those in a
    /// notification of SNS.
    fn names_sqs_id(&self, attributes: &MessageAttributes) -> bool {
        let named = |attributes: &MessageAttributes| {
            attributes.get(reserved::MESSAGE_ID).and_then(AttributeValue::as_text).is_some_and(|id| !id.is_empty())
        };
        let has_id = || {
            let wrapped = || match sns_notification::unwrap(&self.message.body, sns_notification::SnsUnwrap::Auto) {
                Ok(Some(document)) => named(&document.attributes),
                _ => false,
            };
            named(attributes) || sns_notification::may_be_wrapped(&self.message.attributes) && wrapped()
        };
        !attributes.contains_key(reserved::SQS_ID) && !self.identified.get().copied().unwrap_or_else(has_id)
    }

    /// Sends a copy of the message back to the queue with an incremented attempt counter
    /// (and optional delay on standard queues), then deletes the original.
    ///
    /// SQS refuses a copy that is larger than the queue's `MaximumMessageSize`, which limits what is sent, not what SNS
    /// delivers (nor what was sent before it was lowered), and one that has more than [`MAX_ATTRIBUTES`] with its attempt
    /// and first SQS id. Then the message goes back itself, after `otherwise` or the same delay
    /// ([`Lease::copy_refused`]).
    pub async fn requeue(&self, delay: Option<Duration>, attempt: u32, otherwise: Option<Duration>) -> Result<()> {
        self.begin(true).await?;
        let overdue = self.inner.leases.lock().get(&self.id).is_some_and(|entry| entry.visible_until <= Instant::now());
        if overdue {
            self.inner.after_extension(self.id).await; // it tells whether the message was visible
        }
        if self.hand_back().may_be_taken() {
            // A copy would be handled beside the message itself.
            let result = Err(too_late());
            self.finish(Outcome::Requeued, &result);
            return result;
        }
        let message = &self.message;
        let fifo = self.inner.settings.fifo;
        // SQS delays no single message of a FIFO queue, none for longer than 15 minutes, and all by whole seconds.
        let sent_with =
            if fifo { None } else { delay.map(|d| crate::util::whole_seconds(d.min(crate::publish::MAX_DELAY))) };
        let mut attributes = message.attributes.clone();
        make_numbers_sendable(&mut attributes);
        attributes.insert(reserved::ATTEMPT.into(), AttributeValue::number(attempt.to_string()));
        if self.names_sqs_id(&attributes) {
            attributes.insert(reserved::SQS_ID.into(), AttributeValue::string(message.message_id.clone()));
        }
        let fits = attributes.len() <= MAX_ATTRIBUTES;
        let copying = self.inner.copying.read().await;
        let result = if fits {
            let request = SendRequest {
                body: message.body.clone(),
                attributes,
                delay: sent_with,
                group_id: message.system.message_group_id.clone(),
                deduplication_id: fifo.then(|| format!("{}-r{attempt}", message.message_id)),
                trace_header: message.system.aws_trace_header.clone(),
            };
            match self.send_copy(&self.inner.settings.queue_url, request).await {
                Ok(()) => self.settle(SettleKind::Delete).await,
                Err(error) => Err(error),
            }
        } else {
            Ok(()) // nothing sent
        };
        drop(copying);
        if !fits || refusal(&result) == Some(TOO_LARGE) {
            self.copy_refused.store(true, Ordering::SeqCst);
            if let Some(entry) = self.inner.leases.lock().get_mut(&self.id) {
                entry.deleting = false; // as a retry's: no extension after it
            }
            return self.go_back(otherwise.or(delay).unwrap_or_default()).await;
        }
        self.finish(Outcome::Requeued, &result);
        if result.is_ok() {
            self.inner.client.events().emit(EventKind::MessageRequeued, || {
                Event::new(EventKind::MessageRequeued, "message requeued")
                    .field("queue", self.inner.settings.queue_name())
                    .field("sqs_message_id", &message.message_id)
                    .field("attempt", attempt)
                    .field("delay_seconds", sent_with.unwrap_or_default().as_secs_f64())
            });
        }
        result
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.end_settling();
        let was_settled = self.settled.swap(true, Ordering::SeqCst);
        // `finish` and `close` remove settled entries; anything still tracked is ours to clean up.
        let Some(entry) = self.inner.leases.lock().remove(&self.id) else {
            return;
        };
        self.inner.metrics.in_flight.add(-1);
        if was_settled {
            // A settlement was interrupted (its future was dropped); nothing left to do.
            return;
        }
        if self.inner.leave_dropped.load(Ordering::SeqCst) {
            // Stopping without releasing unfinished messages: left to time out.
            return;
        }
        // Dropped without settlement: stop heartbeating and make the message visible again, once
        // an extension in flight ended (it would hide the message again).
        let inner = self.inner.clone();
        let hand_back = inner.hand_back(&entry);
        let message = self.message.clone();
        let release = move || {
            if let Some(queue) = inner.settle_queue() {
                // Counted once SQS answered (a closed queue leaves the message to time out).
                let (engine, handle) = (inner.clone(), message.receipt_handle.clone());
                let counted = Reply::Callback(Box::new(move |result| {
                    engine.report_release(&message.message_id, &result);
                }));
                let timeout = SettleKind::Visibility(inner.hidden_for(Duration::ZERO, hand_back));
                let mut command = SettleCommand::new(handle, timeout, Some(counted));
                command.visible_until = inner.given_up_at(hand_back);
                let _ = queue.push(command);
            }
        };
        match entry.extending.filter(|extension| !extension.is_cancelled()) {
            None => release(),
            Some(extension) => {
                let wait = self.inner.extension_wait();
                self.spawn_settlement(async move {
                    let _ = tokio::time::timeout(wait, extension.cancelled()).await;
                    release();
                });
            }
        }
    }
}

/// Whether an error means the receipt handle can no longer be used.
pub(crate) fn is_lost(error: &Error) -> bool {
    error.aws().is_some_and(|aws| aws.kind == AwsErrorKind::ReceiptHandleInvalid)
}

#[cfg(test)]
mod tests {
    use super::truncate;

    #[test]
    fn details_are_truncated_at_a_character_boundary() {
        assert_eq!(truncate("short", 1024), "short");
        assert_eq!(truncate(&"a".repeat(2000), 1024), format!("{}…", "a".repeat(1024)));
        // 341 three-byte characters fit in 1024 bytes; the 342nd would be cut in half.
        assert_eq!(truncate(&"€".repeat(400), 1024), format!("{}…", "€".repeat(341)));
    }
}
