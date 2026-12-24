//! Messages that wait for what they need from outside the queue.
//!
//! The payload of a message may lie in S3, and the certificate of an SNS signature at SNS. When one of them cannot
//! be had for now, nothing is wrong with the message, and its handler has not seen it. Giving it back to SQS would
//! use up its receives: after `maxReceiveCount` of them, minutes into an outage, SQS moves it to the dead-letter
//! queue. So the consumer holds it. Heartbeats go on, and what it lacks is asked for again, with growing pauses.
//!
//! * A [`Source`] is where something is fetched from: a bucket, or the host of a URL. Once several fetches in a row got
//!   no answer (or an error of the server) it is taken to be out: one message at a time asks, the others wait for its
//!   answer, and those received meanwhile don't ask at all.
//! * A refusal (denied access, a KMS key) may be about all objects or about some. Each message asks for itself, so
//!   that those which nobody may read do not hold up the others.
//! * A held message gives its in-flight permit back, so that messages which need nothing of the source go on. While
//!   [`MAX_HELD`] or more wait, nothing is received. Permits are taken one at a time, before a fetch or a handover,
//!   and never kept while waiting: whoever has what it needs gets one.
//! * Whoever sends to the queue writes pointers and URLs, so a message may bring about its failure itself: it names an
//!   object that is not there, which S3 may only call denied, or a host that never was. Such messages are held for
//!   [`DOUBTED_FOR`] at most, all of a FIFO group together, and the oldest give way once there are [`MAX_DOUBTED`] of
//!   them: they never keep others from being received ([`EngineInner::is_doubtful`]).
//! * It may be the message after all: when it fails again and again while the source gives others what they ask for, or
//!   gets too old to wait, it is handed over with its error, as one that cannot be decoded.
//! * Messages of a FIFO group that were received together are handed over one after another: each once those before
//!   it are gone from the queue. When one of them goes back to it, so do those behind it.
//! * Without heartbeats (AWS Lambda, `heartbeat=False`) a message cannot be held: it goes back to SQS, for longer
//!   each time.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use parking_lot::Mutex;
use time::OffsetDateTime;
use tokio::sync::{Semaphore, SemaphorePermit, oneshot};
use tokio::time::Instant;

use super::lease::Lease;
use super::{Delivery, EngineInner, ReceiveFailure, Unwrapped, url_host};
use crate::error::{AwsErrorKind, Error};
use crate::events::{Event, EventKind};
use crate::retry::Backoff;
use crate::transport::DecodedBody;
use crate::transport::claim_check::{FetchPreference, FetchSettings, PayloadPointer, first_way};
use crate::transport::sns_notification::SnsInfo;

/// How many messages wait before nothing more is received.
pub(super) const MAX_HELD: usize = 1000;
/// How many messages wait at most that are refused what they lack, beside the others. What a sender can bring about must
/// not stop the receive loops.
const MAX_REFUSED: usize = 1000;
/// How long those beyond them stay at SQS, by their receives: the five of a queue's default `maxReceiveCount` last for
/// five hours.
const REFUSED_RETURNS: Backoff =
    Backoff { initial: Duration::from_secs(1200), max: Duration::from_secs(9600), multiplier: 2.0, jitter: false };
/// How long a message is held, and holds up its FIFO group, whose failure may be of its sender's making: time to mend a
/// policy.
const DOUBTED_FOR: Duration = Duration::from_secs(3600);
/// Receives after which such a message is handed over with its error where it cannot be held.
const MAX_DOUBTED_RETURNS: u32 = 5;
/// How many buckets and hosts are remembered that answered, and FIFO groups whose messages were in doubt.
const MAX_REMEMBERED: usize = 10_000;
/// Fetches in a row without an answer after which a source is taken to be out.
const OUT_AFTER: u32 = 5;
/// The pauses of a message between its own tries, and of a source that is out between those of any message.
const PAUSES: Backoff =
    Backoff { initial: Duration::from_secs(1), max: Duration::from_secs(30), multiplier: 2.0, jitter: false };
/// The pauses of a message that is refused, for which each asks on its own.
const REFUSED_PAUSES: Backoff =
    Backoff { initial: Duration::from_secs(1), max: Duration::from_secs(60), multiplier: 2.0, jitter: true };
/// How often a source that is out is reported with an event.
const REPORT_INTERVAL: Duration = Duration::from_secs(60);
/// How long after the last failure a run of them ends without a success: nobody asks any more, as the messages that did
/// are gone. Held messages ask at least every minute.
const RUN_TIMEOUT: Duration = Duration::from_secs(360);
/// The same for messages that went back to SQS, which come again after half an hour at most.
const RUN_TIMEOUT_RETURNED: Duration = Duration::from_secs(2100);
/// The pauses of a message that cannot be held, by its receives: the five of a queue's default `maxReceiveCount` last
/// for 40 minutes.
const RETURNS: Backoff =
    Backoff { initial: Duration::from_secs(30), max: Duration::from_secs(1800), multiplier: 4.0, jitter: false };
/// Receives after which a message that cannot be held is handed over with its error, on a queue whose own redrive
/// policy does not take it before.
const MAX_RETURNS: u32 = 10;
/// The part of its longest lease (12 hours at most) for which a message is held. The rest is its handler's.
const HELD_LEASE: f64 = 0.75;

/// What is fetched for a message.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) enum Need {
    /// Its payload, from a bucket.
    Bucket(String),
    /// Its payload, by a URL on this host.
    Url(String),
    /// The certificate of its SNS signature, by its URL: SNS may use a new one while the old one is at hand.
    Certificate(String),
}

impl Need {
    pub(super) fn payload(pointer: &PayloadPointer, way: FetchPreference) -> Self {
        match way {
            FetchPreference::S3 => Self::Bucket(pointer.bucket.clone().unwrap_or_default()),
            FetchPreference::Url => Self::Url(pointer.url.as_deref().and_then(url_host).unwrap_or_default()),
        }
    }

    fn is_payload(&self) -> bool {
        !matches!(self, Self::Certificate(_))
    }

    /// Whether what failed is the doing of nobody who sends to the queue: S3 or SNS did not answer, or a key is at
    /// fault that only the owner of a bucket can choose.
    fn is_out(&self, error: &Error) -> bool {
        error.is_retryable()
            || matches!(self, Self::Bucket(_)) && error.aws().is_some_and(|aws| aws.kind == AwsErrorKind::Kms)
    }

    /// Where it is, whatever it is called there.
    fn host(&self) -> Option<String> {
        match self {
            Self::Bucket(name) => Some(name.clone()),
            Self::Url(host) => Some(host.clone()),
            Self::Certificate(url) => url_host(url),
        }
    }
}

/// Where payloads or certificates come from, and how fetching them goes.
#[derive(Debug)]
pub(super) struct Source {
    need: Need,
    state: Mutex<State>,
    run_timeout: Duration,
    /// Held by the message that asks a source that is out. First come, first served: a message that fails goes to the
    /// back, so that one which nobody can fetch does not keep the others from finding out that the source is back.
    turn: Semaphore,
}

#[derive(Debug, Default)]
struct State {
    /// Fetches that got what they asked for.
    served: u64,
    /// Fetches that failed since.
    failures: u32,
    /// Fetches in a row that got no answer.
    silent: u32,
    /// Those of messages that had the turn.
    turns: u32,
    failed_at: Option<Instant>,
    last_error: Option<ReceiveFailure>,
    reported_at: Option<Instant>,
    /// The failures among them that no sender can bring about.
    outage: Option<Outage>,
}

#[derive(Debug)]
struct Outage {
    failures: u32,
    since: OffsetDateTime,
    failed_at: Instant,
    last_error: ReceiveFailure,
}

impl State {
    /// It answers.
    fn answered(&mut self) {
        (self.silent, self.turns) = (0, 0);
        self.outage.take_if(|outage| outage.last_error.error.is_retryable());
    }

    /// Starts anew after a run of failures.
    fn reset(&mut self) {
        (self.failures, self.silent, self.turns, self.outage) = (0, 0, 0, None);
    }
}

impl Source {
    /// Records that the source said that it does not have what it was asked for. That says nothing of a policy or a key.
    pub(super) fn missed(&self) {
        self.state.lock().answered();
    }

    /// Records that the source gave what it was asked for.
    pub(super) fn served(&self) {
        let mut state = self.state.lock();
        state.served += 1;
        state.reset();
    }

    /// Records a failure; returns how many there are in a row, if that is to be reported.
    fn failed(&self, error: &Error, had_turn: bool) -> Option<u32> {
        let mut state = self.state.lock();
        if !self.failing(&state) {
            state.reset();
        }
        let at = OffsetDateTime::now_utc();
        state.failures = state.failures.saturating_add(1);
        if error.is_retryable() {
            state.silent = state.silent.saturating_add(1);
            state.turns = state.turns.saturating_add(u32::from(had_turn));
        } else {
            state.answered();
        }
        let (now, failure) = (Instant::now(), ReceiveFailure { error: error.clone(), at });
        state.failed_at = Some(now);
        if self.need.is_out(error) {
            state.outage.take_if(|outage| outage.failed_at.elapsed() > self.run_timeout);
            let (failures, since) = state.outage.as_ref().map_or((0, at), |outage| (outage.failures, outage.since));
            let failures = failures.saturating_add(1);
            state.outage = Some(Outage { failures, since, failed_at: now, last_error: failure.clone() });
        }
        state.last_error = Some(failure);
        let due = state.reported_at.is_none_or(|at| at.elapsed() >= REPORT_INTERVAL);
        if due {
            state.reported_at = Some(Instant::now());
        }
        due.then_some(state.failures)
    }

    fn failing(&self, state: &State) -> bool {
        state.failures > 0 && state.failed_at.is_some_and(|at| at.elapsed() <= self.run_timeout)
    }

    fn last_error(&self) -> Option<Error> {
        self.state.lock().last_error.as_ref().map(|failure| failure.error.clone())
    }

    pub(super) fn is_out(&self) -> bool {
        let state = self.state.lock();
        state.silent >= OUT_AFTER && self.failing(&state)
    }

    /// Waits while the source is out. Returns the turn to ask it, or `None` once it answered someone else.
    async fn turn(&self) -> Option<SemaphorePermit<'_>> {
        if !self.is_out() {
            return None;
        }
        let turn = self.turn.acquire().await.ok()?; // never closed
        if !self.is_out() {
            return None;
        }
        let next = {
            let state = self.state.lock();
            state.failed_at.map(|at| at + PAUSES.ceiling(state.turns))
        };
        if let Some(next) = next {
            tokio::time::sleep_until(next).await;
        }
        // A fetch that began before may have succeeded meanwhile.
        self.is_out().then_some(turn)
    }
}

/// How fetching one kind of things goes, over all sources (see [`super::ReceiveHealth`]). Of what may be a sender's
/// doing, only the error: a place that never was, an object that S3 calls denied, or a URL that is refused would keep the
/// consumer from being ready otherwise.
#[derive(Debug, Default)]
pub(super) struct SourceHealth {
    pub failures: u32,
    pub failing_since: Option<OffsetDateTime>,
    pub last_error: Option<ReceiveFailure>,
}

/// The sources of a consumer.
#[derive(Debug)]
pub(super) struct Sources {
    known: Mutex<Known>,
    run_timeout: Duration,
    /// Buckets and hosts that messages name and that answered, so they exist, by when the latest answer came.
    answered: Mutex<HashMap<String, Instant>>,
    /// Those that the application names, which need no such proof.
    configured: Configured,
}

#[derive(Debug, Default)]
struct Known {
    sources: HashMap<Need, Arc<Source>>,
    /// How many there were after those were dropped that nobody needs any more.
    kept: usize,
}

/// The places that the application's settings name rather than a message.
#[derive(Debug)]
pub(super) struct Configured {
    pub fetch: FetchSettings,
    /// The host of the SNS endpoint of the client's region.
    pub sns: String,
}

impl Configured {
    fn names(&self, need: &Need) -> bool {
        match need {
            Need::Bucket(bucket) => {
                self.fetch.own_buckets.contains(bucket) || self.fetch.allowed_buckets.contains(bucket)
            }
            Need::Url(_) => false,
            Need::Certificate(url) => url_host(url).is_some_and(|host| host == self.sns),
        }
    }
}

impl Sources {
    /// `holding`: whether messages that lack something are held, rather than returned to SQS.
    pub(super) fn new(holding: bool, configured: Configured) -> Self {
        let run_timeout = if holding { RUN_TIMEOUT } else { RUN_TIMEOUT_RETURNED };
        Self { known: Mutex::default(), run_timeout, answered: Mutex::default(), configured }
    }

    /// Notes that a place answered, whatever it said.
    pub(super) fn answered(&self, need: &Need) {
        if self.configured.names(need) {
            return;
        }
        let Some(host) = need.host() else { return };
        let mut answered = self.answered.lock();
        if answered.len() >= MAX_REMEMBERED && !answered.contains_key(&host) {
            // Those of which nothing was heard for the longest time, many at once as it takes a while to find them.
            let mut times: Vec<_> = answered.values().copied().collect();
            let (_, middle, _) = times.select_nth_unstable(MAX_REMEMBERED / 2);
            let middle = *middle;
            answered.retain(|_, at| *at > middle);
        }
        answered.insert(host, Instant::now());
    }

    /// Whether a place exists for all that is known: its silence is an outage, and not the invention of a sender.
    fn exists(&self, need: &Need) -> bool {
        self.configured.names(need) || need.host().is_some_and(|host| self.answered.lock().contains_key(&host))
    }

    /// Notes that something from `need` was at hand without asking, if asking for it had failed before.
    pub(super) fn at_hand(&self, need: &Need) {
        let source = self.known.lock().sources.get(need).cloned();
        if let Some(source) = source {
            source.served();
        }
    }

    pub(super) fn of(&self, need: &Need) -> Arc<Source> {
        let mut known = self.known.lock();
        if let Some(source) = known.sources.get(need) {
            return source.clone();
        }
        if known.sources.len() >= 100.max(2 * known.kept) {
            // Messages name what they like.
            known.sources.retain(|_, source| Arc::strong_count(source) > 1 || source.failing(&source.state.lock()));
            known.kept = known.sources.len();
        }
        let source = Source {
            need: need.clone(),
            state: Mutex::default(),
            run_timeout: self.run_timeout,
            turn: Semaphore::new(1),
        };
        known.sources.entry(need.clone()).or_insert_with(|| Arc::new(source)).clone()
    }

    pub(super) fn health(&self, payloads: bool) -> SourceHealth {
        let mut health = SourceHealth::default();
        let mut refused: Option<ReceiveFailure> = None;
        let later = |last: &Option<ReceiveFailure>, error: &ReceiveFailure| {
            last.as_ref().is_none_or(|last| last.at <= error.at)
        };
        for (need, source) in &self.known.lock().sources {
            if payloads != need.is_payload() {
                continue;
            }
            let state = source.state.lock();
            if let Some(outage) = &state.outage
                && outage.failed_at.elapsed() <= self.run_timeout
                && self.exists(need)
            {
                health.failures = health.failures.saturating_add(outage.failures);
                health.failing_since = health.failing_since.into_iter().chain([outage.since]).min();
                if later(&health.last_error, &outage.last_error) {
                    health.last_error = Some(outage.last_error.clone());
                }
            }
            if let Some(error) = &state.last_error
                && later(&refused, error)
            {
                refused = Some(error.clone());
            }
        }
        health.last_error = health.last_error.or(refused);
        health
    }
}

/// What became of decoding a message.
#[allow(clippy::large_enum_variant, reason = "nearly all are ready: a box would cost each of them")]
pub(super) enum Decoded {
    /// To be handed over.
    Ready(Delivery),
    /// It was settled.
    Settled,
    /// It waits for something.
    Waits(Waiting),
}

impl Decoded {
    fn lease(&self) -> Option<&Lease> {
        match self {
            Self::Ready(delivery) => Some(&delivery.lease),
            Self::Waits(waiting) => Some(&waiting.lease),
            Self::Settled => None,
        }
    }

    fn group(&self) -> Option<&String> {
        self.lease()?.message().system.message_group_id.as_ref()
    }
}

/// A message that lacks something.
pub(super) struct Waiting {
    pub lease: Lease,
    pub source: Arc<Source>,
    /// Why it could not be fetched; `None` when it was not asked for, since the source is out.
    pub error: Option<Error>,
    pub sns: Option<SnsInfo>,
    pub received_at: OffsetDateTime,
}

impl Waiting {
    /// Hands the message over as one that cannot be decoded.
    fn give_up(self, error: Error) -> Delivery {
        self.lease.inner.metrics.decode_failures.inc();
        Delivery {
            lease: self.lease,
            sns: self.sns,
            decoded: Err(error),
            unwrapped: Unwrapped::NotAttempted,
            received_at: self.received_at,
        }
    }
}

/// The places of the messages of a chain among those that wait, for as long as it lives.
struct Places<'a> {
    inner: &'a EngineInner,
    count: usize,
    /// Whether the first message is refused what it lacks: they don't count as held then.
    refused: bool,
    /// Since when it is in doubt, or its FIFO group.
    doubted: Option<(Option<String>, Instant)>,
}

impl<'a> Places<'a> {
    fn new(inner: &'a EngineInner, count: usize) -> Self {
        inner.held.send_modify(|held| *held += count);
        Self { inner, count, refused: false, doubted: None }
    }

    /// One message waits no more.
    fn leave(&mut self) {
        self.obtained();
        self.count -= 1;
        self.inner.held.send_modify(|held| *held -= 1);
    }

    /// Notes whether the first message is refused what it lacks. `false`: too many are.
    fn refuse(&mut self, refused: bool) -> bool {
        if refused != self.refused {
            let mut count = self.inner.refused.lock();
            if !refused {
                *count -= self.count;
            } else if *count == 0 || *count + self.count <= MAX_REFUSED {
                *count += self.count;
            } else {
                return false;
            }
            drop(count);
            self.refused = refused;
            self.inner.held.send_modify(|held| if refused { *held -= self.count } else { *held += self.count });
        }
        true
    }

    /// Notes that the first message, of this group, is in doubt. Returns since when.
    fn doubt(&mut self, group: Option<String>) -> Instant {
        if let Some((_, since)) = self.doubted {
            return since;
        }
        let since = self.inner.doubted.lock().note(group.as_deref(), DOUBTED_FOR);
        self.doubted = Some((group, since));
        since
    }

    /// The first message is in doubt no more, if it was.
    fn trust(&mut self) {
        if let Some((group, since)) = self.doubted.take() {
            self.inner.doubted.lock().until_now(group.as_deref(), since);
        }
    }

    /// The first message has what it needs, or is given up.
    fn obtained(&mut self) {
        self.trust();
        self.refuse(false);
    }
}

impl Drop for Places<'_> {
    fn drop(&mut self) {
        self.obtained();
        self.inner.held.send_modify(|held| *held -= self.count);
    }
}

/// The FIFO groups that messages in doubt hold up (see [`EngineInner::is_doubtful`]), one after another: since when, and
/// from when on none does.
#[derive(Debug, Default)]
pub(super) struct Doubted(HashMap<String, (Instant, Instant)>);

impl Doubted {
    /// Since when a message is in doubt whose group, together, has no more time than one. A group that is not held up
    /// gets back as much of it as passes.
    fn since(&self, group: Option<&str>) -> Instant {
        let now = Instant::now();
        group.and_then(|group| self.0.get(group)).map_or(now, |times| Self::left(times, now))
    }

    fn left((since, until): &(Instant, Instant), now: Instant) -> Instant {
        // The time that it was held up, less what passed after it.
        now.min(*since + 2 * now.saturating_duration_since(*until))
    }

    /// Notes that a group is held up for `time` from now on. Returns since when it is.
    fn note(&mut self, group: Option<&str>, time: Duration) -> Instant {
        let since = self.since(group);
        self.insert(group, since, Instant::now() + time);
        since
    }

    /// Notes that a group is not held up any more.
    fn until_now(&mut self, group: Option<&str>, since: Instant) {
        self.insert(group, since, Instant::now());
    }

    fn insert(&mut self, group: Option<&str>, since: Instant, until: Instant) {
        let Some(group) = group else { return };
        if self.0.len() >= MAX_REMEMBERED && !self.0.contains_key(group) {
            // Those that have the most time left, many at once as it takes a while to find them.
            let now = Instant::now();
            let mut times: Vec<_> = self.0.values().map(|times| Self::left(times, now)).collect();
            let (_, middle, _) = times.select_nth_unstable(MAX_REMEMBERED / 2);
            let middle = *middle;
            self.0.retain(|_, times| Self::left(times, now) < middle);
        }
        self.0.insert(group.to_string(), (since, until));
    }
}

/// Messages that wait together: one, or those of a FIFO group that were received together.
struct Chain {
    before: Before,
    rest: VecDeque<Decoded>,
}

/// The messages of a group that were handed over before others: each resolves when it was deleted, and fails when it
/// went back to the queue.
#[derive(Default)]
struct Before(FuturesUnordered<oneshot::Receiver<()>>);

impl Before {
    /// Waits until all of them were deleted; `false` once one went back.
    async fn deleted(&mut self) -> bool {
        while let Some(deleted) = self.0.next().await {
            if deleted.is_err() {
                return false;
            }
        }
        true
    }

    /// Waits until one of them went back.
    async fn gone_back(&mut self) {
        if self.deleted().await {
            std::future::pending::<()>().await;
        }
    }
}

/// How often the engine handed messages back that no handler saw, by their ids: receives that were no attempts.
#[derive(Debug, Default)]
pub(super) struct HandBacks(Mutex<HashMap<String, u32>>);

impl HandBacks {
    fn note(&self, message_id: &str) {
        let mut counts = self.0.lock();
        if counts.len() >= 10_000 {
            counts.clear(); // most of them are long gone
        }
        *counts.entry(message_id.to_string()).or_default() += 1;
    }

    pub(super) fn of(&self, message_id: &str) -> u32 {
        self.0.lock().get(message_id).copied().unwrap_or_default()
    }

    pub(super) fn forget(&self, message_id: &str) {
        self.0.lock().remove(message_id);
    }
}

impl EngineInner {
    /// Records that fetching from `source` failed, and reports it once a minute.
    pub(super) fn source_failed(&self, source: &Source, lease: &Lease, error: &Error, had_turn: bool) {
        let Some(failures) = source.failed(error, had_turn) else { return };
        let (kind, text, name, from) = match &source.need {
            Need::Bucket(from) | Need::Url(from) => (
                EventKind::PayloadUnavailable,
                format!(
                    "cannot fetch the payloads of messages from {from}, so the messages wait and are tried again until \
                     they can be (for an hour at most while access is denied): check that S3 answers, and that the consumer may read the objects (s3:GetObject, \
                     kms:Decrypt for their key, and s3:ListBucket on the bucket, without which S3 denies access to an \
                     object that does not exist)"
                ),
                "source",
                from.clone(),
            ),
            Need::Certificate(url) => {
                let from = url_host(url).unwrap_or_default();
                (
                    EventKind::SnsCertificateUnavailable,
                    format!(
                        "cannot fetch the certificate SNS signs messages with from {from}, so the messages wait and are \
                     tried again until it can be: the consumer verifies the signatures of SNS notifications and needs \
                     outbound HTTPS to the SNS endpoint (give a private subnet a NAT gateway or an SNS interface VPC \
                     endpoint), or set verify_sns_signatures=False when only your topics may send to the queue (its \
                     queue policy)"
                    ),
                    "host",
                    from,
                )
            }
        };
        self.client.events().emit(kind, || {
            Event::new(kind, text)
                .field("queue", self.settings.queue_name())
                .field("sqs_message_id", &lease.message().message_id)
                .field(name, from)
                .field("failures", failures)
                .field("waiting", *self.held.borrow() + *self.refused.lock())
                .error(error)
        });
    }

    /// Waits until fewer than [`MAX_HELD`] messages wait. `false`: receiving stopped.
    pub(super) async fn has_room(&self) -> bool {
        let mut held = self.held.subscribe();
        let room = held.wait_for(|held| *held < MAX_HELD);
        self.receive_token.run_until_cancelled(room).await.is_some_and(|room| room.is_ok())
    }

    /// Hands over what was received together: at once what is ready, and what waits when it has what it needs.
    pub(super) async fn hand_over(self: &Arc<Self>, decoded: Vec<Decoded>) {
        let mut ready: Vec<Delivery> = Vec::with_capacity(decoded.len());
        let mut chains: Vec<(Option<String>, Chain)> = Vec::new();
        for decoded in decoded {
            let group = decoded.group().cloned().filter(|_| self.settings.fifo);
            if group.is_some()
                && let Some((_, chain)) = chains.iter_mut().find(|(chained, _)| *chained == group)
            {
                chain.rest.push_back(self.without_payload(decoded));
                continue;
            }
            match decoded {
                Decoded::Ready(delivery) => ready.push(delivery),
                Decoded::Settled => {}
                waits => {
                    let same_group = |delivery: &&Delivery| {
                        group.is_some() && delivery.lease.message().system.message_group_id == group
                    };
                    let before = ready.iter().filter(same_group).map(|delivery| delivery.lease.deleted()).collect();
                    chains.push((group, Chain { before: Before(before), rest: [waits].into() }));
                }
            }
        }
        // First, as a chain without heartbeats may end with a message that is handed over.
        self.deliver(ready).await;
        for (_, chain) in chains {
            let inner = self.clone();
            self.decoders.spawn(async move { inner.hold(chain).await });
        }
    }

    /// A message that has its payload, but waits for others: it is fetched again when it is its turn, so that what
    /// waits does not keep payloads.
    fn without_payload(&self, decoded: Decoded) -> Decoded {
        match decoded {
            Decoded::Ready(Delivery {
                lease,
                sns,
                decoded: Ok(DecodedBody { pointer: Some(pointer), .. }),
                received_at,
                ..
            }) => {
                let way = first_way(self.client.transport().fetch_settings(), &pointer);
                let source = self.sources.of(&Need::payload(&pointer, way));
                Decoded::Waits(Waiting { lease, source, error: None, sns, received_at })
            }
            decoded => decoded,
        }
    }

    /// Hands the messages of a chain over, one after another. Those that are left when it ends early are dropped,
    /// and thereby released.
    async fn hold(self: Arc<Self>, mut chain: Chain) {
        if self.can_hold() {
            self.hand_over_chain(&mut chain).await;
        } else if let Some(Decoded::Waits(waiting)) = chain.rest.pop_front() {
            // The first goes back, and so do those behind it.
            self.return_all([waiting].into()).await;
        }
        for lease in chain.rest.iter().filter_map(Decoded::lease) {
            self.hand_backs.note(&lease.message().message_id);
        }
    }

    async fn hand_over_chain(self: &Arc<Self>, chain: &mut Chain) {
        let mut places = Places::new(self, chain.rest.len());
        for lease in chain.rest.iter().filter_map(Decoded::lease) {
            lease.set_permit(None);
        }
        while let Some(decoded) = chain.rest.pop_front() {
            let delivery = match decoded {
                Decoded::Ready(delivery) => delivery,
                Decoded::Settled => {
                    places.leave();
                    continue;
                }
                Decoded::Waits(waiting) => {
                    let message_id = waiting.lease.message().message_id.clone();
                    let obtained = tokio::select! {
                        biased;
                        // The one before could not be received again while this one is held.
                        () = chain.before.gone_back() => None,
                        obtained = self.obtain(waiting, &mut places) => obtained,
                    };
                    let Some(delivery) = obtained else {
                        self.hand_backs.note(&message_id);
                        return;
                    };
                    places.obtained();
                    delivery
                }
            };
            let lease = &delivery.lease;
            let turn = async {
                if !chain.before.deleted().await || !self.wait_unpaused().await {
                    return None;
                }
                if let Some(limiter) = &self.rate_limiter {
                    // All that waited could be handed over at once otherwise.
                    limiter.acquire_up_to(1, &self.receive_token).await?;
                }
                if !lease.has_permit() {
                    lease.set_permit(Some(self.permits.clone().acquire_owned().await.ok()?));
                }
                Some(())
            };
            if self.while_held(lease, turn).await.flatten().is_none() {
                self.hand_backs.note(&lease.message().message_id);
                return;
            }
            if !chain.rest.is_empty() {
                chain.before.0.push(lease.deleted());
            }
            places.leave();
            self.deliver(vec![delivery]).await;
        }
    }

    /// What is ready of messages that cannot be held, as someone else received them. The others go back, with those
    /// behind them in their FIFO group.
    pub(super) async fn take_ready(self: &Arc<Self>, decoded: Vec<Decoded>) -> Vec<Delivery> {
        let mut ready = Vec::with_capacity(decoded.len());
        let mut blocked = Vec::new();
        let mut returned = Vec::new();
        for decoded in decoded {
            let group = decoded.group().cloned().filter(|_| self.settings.fifo);
            if group.as_ref().is_some_and(|group| blocked.contains(group)) {
                if let Some(lease) = decoded.lease() {
                    self.hand_backs.note(&lease.message().message_id);
                }
                continue;
            }
            match decoded {
                Decoded::Ready(delivery) => ready.push(delivery),
                Decoded::Settled => {}
                Decoded::Waits(waiting) if self.returned_enough(&waiting) => {
                    if let Some(error) = waiting.error.clone() {
                        ready.push(waiting.give_up(error));
                    }
                }
                Decoded::Waits(waiting) => {
                    blocked.extend(group);
                    returned.push(waiting);
                }
            }
        }
        self.return_all(returned).await;
        ready
    }

    /// Whether a message that cannot be held was returned as often as is useful, on a queue whose redrive policy did
    /// not take it before.
    fn returned_enough(&self, waiting: &Waiting) -> bool {
        let doubtful = self.is_doubtful(waiting);
        let most = if doubtful { MAX_DOUBTED_RETURNS } else { MAX_RETURNS };
        waiting.lease.message().system.approximate_receive_count >= most
            || self.age_left(waiting).is_zero()
            || doubtful && self.doubted.lock().since(self.group(waiting).as_deref()).elapsed() >= DOUBTED_FOR
    }

    /// Whether what a message lacks may be of its sender's making: S3 refuses it, or a place that no setting names and
    /// that never answered does not answer. An outage of S3, or of its keys, is not.
    fn is_doubtful(&self, waiting: &Waiting) -> bool {
        let need = &waiting.source.need;
        match &waiting.error {
            Some(error) if !error.is_retryable() => !need.is_out(error),
            Some(_) => !self.sources.exists(need),
            None => waiting.source.is_out() && !self.sources.exists(need),
        }
    }

    /// The FIFO group that a message holds up.
    fn group(&self, waiting: &Waiting) -> Option<String> {
        waiting.lease.message().system.message_group_id.clone().filter(|_| self.settings.fifo)
    }

    /// Hands messages that cannot be held back to SQS, or over with their error.
    async fn return_all(&self, waiting: Vec<Waiting>) {
        let returns = waiting.into_iter().map(|waiting| async move {
            if self.returned_enough(&waiting)
                && let Some(error) = waiting.error.clone()
            {
                self.deliver(vec![waiting.give_up(error)]).await;
                return;
            }
            let message = waiting.lease.message();
            self.hand_backs.note(&message.message_id);
            let receives = message.system.approximate_receive_count.max(1);
            let delay = RETURNS.ceiling(receives - 1);
            let delay = if self.is_doubtful(&waiting) { self.until_doubted(&waiting, delay) } else { delay };
            self.give_back(&waiting.lease, delay).await;
        });
        futures::future::join_all(returns).await;
    }

    /// How long a message in doubt that goes back stays away, `delay` at most: its FIFO group waits for it.
    fn until_doubted(&self, waiting: &Waiting, delay: Duration) -> Duration {
        let group = self.group(waiting);
        let mut doubted = self.doubted.lock();
        let delay = delay.min(DOUBTED_FOR.saturating_sub(doubted.since(group.as_deref()).elapsed()));
        doubted.note(group.as_deref(), delay);
        delay
    }

    /// Waits until a message has what it needs. `None`: it went back to SQS.
    async fn obtain(self: &Arc<Self>, mut waiting: Waiting, places: &mut Places<'_>) -> Option<Delivery> {
        let too_old = Instant::now() + self.age_left(&waiting);
        let (mut failures, mut served, mut doubted_since) = (0_u32, None, None);
        loop {
            let source = waiting.source.clone();
            let (mut refused, mut doubtful) = (false, self.is_doubtful(&waiting));
            let mut pause = Duration::ZERO;
            if let Some(error) = &waiting.error {
                refused = !error.is_retryable();
                let now = source.state.lock().served;
                // Others get theirs from the same bucket: it is not its key, or not for all.
                doubtful |= refused && now > *served.get_or_insert(now);
                pause = if refused { REFUSED_PAUSES.delay(failures) } else { PAUSES.ceiling(failures) };
                failures = failures.saturating_add(1);
            }
            if !places.refuse(refused || doubtful) {
                if self.returned_enough(&waiting) {
                    let error = waiting.error.take().or_else(|| source.last_error())?;
                    return Some(waiting.give_up(explained(error, &source.need)));
                }
                let receives = waiting.lease.message().system.approximate_receive_count.max(1);
                let delay = REFUSED_RETURNS.ceiling(receives - 1);
                let delay = if doubtful { self.until_doubted(&waiting, delay) } else { delay };
                self.give_back(&waiting.lease, delay).await;
                return None;
            }
            let mut doubted_until = None;
            if doubtful {
                let since = places.doubt(self.group(&waiting));
                doubted_until = Some(*doubted_since.get_or_insert(since) + DOUBTED_FOR);
            } else {
                places.trust();
            }
            // The one that asks on behalf of all needs no permit: those who have them may wait for its answer.
            let next = async {
                tokio::time::sleep(pause).await;
                let turn = source.turn().await;
                let permit = if turn.is_none() { self.permits.clone().acquire_owned().await.ok() } else { None };
                Some((turn, permit))
            };
            let too_old = async {
                tokio::time::sleep_until(too_old).await;
                if waiting.error.is_none() && !source.is_out() {
                    // It was never refused: it only waits for its turn.
                    std::future::pending::<()>().await;
                }
            };
            let in_doubt = async {
                let Some(until) = doubted_until else { return std::future::pending().await };
                tokio::time::sleep_until(until).await;
                // It was refused, but by now nobody gets an answer: it waits for that like the others.
                while source.is_out() && self.sources.exists(&source.need) {
                    tokio::time::sleep(PAUSES.max).await;
                }
            };
            let next = async {
                tokio::select! {
                    biased;
                    () = in_doubt => None,
                    next = next => next,
                    () = too_old => None,
                }
            };
            let Some((turn, permit)) = self.while_held(&waiting.lease, next).await? else {
                let error = waiting.error.take().or_else(|| source.last_error())?;
                return Some(waiting.give_up(if doubtful { explained(error, &source.need) } else { error }));
            };
            waiting.lease.set_permit(permit);
            let decoded = tokio::select! {
                biased;
                decoded = self.decode(waiting.lease, waiting.received_at, turn.is_some()) => decoded,
                // Nothing is handed over any more.
                () = self.receive_token.cancelled() => return None,
            };
            drop(turn);
            match decoded {
                Decoded::Ready(delivery) => return Some(delivery),
                Decoded::Settled => return None,
                Decoded::Waits(again) => {
                    again.lease.set_permit(None);
                    waiting = again;
                }
            }
        }
    }

    /// The result of `future`, unless the message cannot be held for so long: `None` when receiving stopped, its lease
    /// is about to end (then it was given back) or was lost.
    async fn while_held<T>(&self, lease: &Lease, future: impl Future<Output = T>) -> Option<T> {
        let mut future = std::pin::pin!(future);
        loop {
            let (until, visible_until) = {
                let leases = self.leases.lock();
                let entry = leases.get(&lease.id)?;
                let longest = entry.max_until.saturating_duration_since(entry.received_at);
                (entry.received_at + longest.mul_f64(HELD_LEASE), entry.visible_until)
            };
            tokio::select! {
                biased;
                () = self.receive_token.cancelled() => return None,
                result = &mut future => return Some(result),
                () = tokio::time::sleep_until(until) => {
                    self.give_back(lease, Duration::ZERO).await;
                    return None;
                }
                () = tokio::time::sleep_until(visible_until) => {}
            }
            // Unless a heartbeat extended the lease meanwhile, someone else has the message by now.
            let lapsed = {
                let leases = self.leases.lock();
                leases.get(&lease.id).is_none_or(|entry| entry.visible_until <= Instant::now())
            };
            if lapsed {
                lease.leave();
                return None;
            }
        }
    }

    /// How much longer a message may wait, before SQS deletes it.
    fn age_left(&self, waiting: &Waiting) -> Duration {
        let sent = waiting.lease.message().system.sent_timestamp.unwrap_or(waiting.received_at);
        let received_at = self.leases.lock().get(&waiting.lease.id).map(|entry| entry.received_at);
        let held = received_at.map(|at| at.elapsed()).unwrap_or_default();
        let age = Duration::try_from(waiting.received_at - sent).unwrap_or_default() + held;
        self.settings.longest_wait.saturating_sub(age)
    }

    /// Whether heartbeats keep the messages that the engine holds.
    pub(super) fn can_hold(&self) -> bool {
        self.settings.heartbeat_enabled && !self.settings.external
    }

    /// Hands a message back to SQS that cannot be held (any longer). A stop does not wait for the answer.
    async fn give_back(&self, lease: &Lease, delay: Duration) {
        let _ = self.receive_token.run_until_cancelled(lease.nack(delay)).await;
    }
}

/// The error of a message that waited in vain for a permission, with what may be behind it.
fn explained(error: Error, need: &Need) -> Error {
    match (error, need) {
        (Error::Aws(mut aws), Need::Bucket(bucket)) if aws.kind == AwsErrorKind::AccessDenied => {
            let said = aws.message.take().unwrap_or_default();
            aws.message = Some(format!(
                "{said} (the message waited for it: either the object is gone, or a policy denies the consumer \
                 s3:GetObject on it, or kms:Decrypt on its key; with s3:ListBucket on the bucket {bucket} S3 tells the \
                 two apart)"
            ));
            Error::Aws(aws)
        }
        (error, _) => error,
    }
}

#[cfg(test)]
mod tests;
