//! Inspecting and redriving dead-letter queues.
//!
//! [`Client::peek`] receives messages of a queue, holds them hidden until it has collected the
//! requested number and then makes them visible again, so it returns distinct messages without
//! taking them away from the queue for longer than the call.
//!
//! [`Client::redrive`] moves messages of a dead-letter queue back to the queue they came from
//! (the `DeadLetterQueueSourceArn` SQS sets when its redrive policy moved the message, or the
//! `source` of fanferro's `fanferro.dead-letter` attribute) or to another queue. Whoever sends a
//! message can set its attributes, `fanferro.dead-letter` too, so a recorded `source` is used only
//! when that queue's `RedrivePolicy` names the dead-letter queue: a crafted message cannot have a
//! redrive send it, with the operator's credentials, to any queue they may send to. Each message is sent with its body and attributes unchanged except for
//! `fanferro.dead-letter`, and by default `fanferro.attempt`, which `RetryPolicy(strategy="requeue")`
//! counts attempts with: a redriven message starts with a fresh retry budget. It is deleted from
//! the dead-letter queue only once the send succeeded. Messages that cannot be moved (no known
//! source, a source that does not exist, a failed send) stay in the dead-letter queue and are
//! listed in the report.
//!
//! A message that fails again while the redrive runs comes back to the dead-letter queue as a new
//! message. The redrive knows those it moved ([`Moved`]) and leaves them there: moving them over and
//! over would never end.
//!
//! A redrive can be limited to some messages with a [`MessageFilter`], and
//! [`Client::delete_messages`] deletes those a filter takes. Both hold every message they receive
//! hidden until they end ([`hold`]) and then release what is left, so each message is looked at
//! once. They run as a task of their own: when the caller goes away (a cancelled Python awaitable),
//! the task finishes the batch it is sending and deleting, releases the rest and ends.
//!
//! Limits of a filter, which SQS sets:
//!
//! * On a FIFO queue SQS returns no further messages of a group while one is hidden. A message that
//!   stays keeps those of its group that were not received with it out of reach, and releasing it
//!   does not help, as it comes back first: [`RedriveReport::unreached`] says about how many. A
//!   message behind one that stays is not moved to a FIFO queue, which would change the group's
//!   order; deleting it does not.
//! * SQS allows about 120,000 messages in flight and then returns none, as if the queue were empty.
//!   A run stops with an error once it holds [`MAX_HELD`], and when a receive returned nothing while
//!   the queue's counts say that it is at that limit, because consumers hold messages too.
//! * Every receive counts. On a queue that has a redrive policy of its own, looking at messages
//!   could move them on, so filters are refused there.
//!
//! All of them work with the operations every backend has (receive, send, change visibility, delete).

mod delete;
mod filter;
mod hold;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use time::OffsetDateTime;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub use self::delete::{DeleteOptions, DeleteReport};
pub use self::filter::MessageFilter;
use self::hold::Hold;
use crate::backend::{ReceiveRequest, ReceivedMessage, SendRequest};
use crate::client::Client;
use crate::consumer::settle::may_have_applied;
use crate::error::{AwsErrorKind, Error, Result};
use crate::in_flight::{QueueCounts, is_over_limit};
use crate::publish::entry_error;
use crate::retry::{Backoff, sleep_or_cancel};
use crate::transport::SQS_MAX_BATCH_SIZE;
use crate::types::arn::Arn;
use crate::types::attributes::{attributes_encoded_len, make_numbers_sendable};
use crate::types::reserved;

/// The most messages one receive, send or delete batch carries.
const BATCH: usize = 10;

/// The most messages a run holds hidden: below the 120,000 SQS allows in flight on standard and
/// FIFO queues, which consumers of the queue share.
pub const MAX_HELD: usize = 100_000;

/// The longest pause `max_per_second` makes between messages: a year.
const MAX_PAUSE_SECONDS: f64 = 365.0 * 86_400.0;

/// How long a run waits at its end for the queue's counts to show the messages it holds.
const COUNTS_PATIENCE: Duration = Duration::from_secs(10);

/// How long the counts may lag (docs/parity M17): what a run that holds nothing gives them while they still change.
const COUNTS_LAG: Duration = Duration::from_secs(60);

/// How often it reads them meanwhile.
const COUNTS_INTERVAL: Duration = Duration::from_secs(1);

/// Times a delete, or a lookup of a source, that failed with an error that may pass is tried.
const ATTEMPTS: u32 = 5;

/// How long a source whose lookup failed all these times is not looked up again, at the least.
const LOOKUP_PAUSE: Duration = Duration::from_secs(30);

/// Options of [`Client::peek`].
#[derive(Clone, Debug)]
pub struct PeekOptions {
    /// How many messages to return at most.
    pub limit: usize,
    /// How long the messages stay hidden while the peek collects them (they are made visible
    /// again when it returns; if it is interrupted, when this runs out).
    pub visibility_timeout: Duration,
    /// Long polling wait time of each receive (SQS samples a subset of its servers without it).
    pub wait_time: Duration,
}

impl Default for PeekOptions {
    fn default() -> Self {
        Self { limit: BATCH, visibility_timeout: Duration::from_secs(30), wait_time: Duration::from_secs(1) }
    }
}

/// Options of [`Client::redrive`].
#[derive(Clone, Debug)]
pub struct RedriveOptions {
    /// The queue URL to move every message to; `None` moves each message to its source queue.
    pub to: Option<String>,
    /// Move only the messages this filter takes (`None`: every message).
    pub filter: Option<MessageFilter>,
    /// How many messages to move at most (`None`: until the queue is empty).
    pub limit: Option<usize>,
    /// The most messages to move per second (`None`: as fast as the calls go).
    pub max_per_second: Option<f64>,
    /// Remove `fanferro.attempt`, so that the moved message starts with a fresh retry budget.
    pub reset_attempts: bool,
    /// How long received messages stay hidden unless the redrive extends it, which it does while it
    /// runs: how long they stay hidden when the process dies. The messages that are not moved are
    /// made visible again at the end.
    pub visibility_timeout: Duration,
    /// Long polling wait time of each receive.
    pub wait_time: Duration,
}

impl Default for RedriveOptions {
    fn default() -> Self {
        Self {
            to: None,
            filter: None,
            limit: None,
            max_per_second: None,
            reset_attempts: true,
            visibility_timeout: Duration::from_secs(60),
            wait_time: Duration::from_secs(1),
        }
    }
}

impl RedriveOptions {
    fn validate(&self) -> Result<()> {
        if let Some(filter) = &self.filter {
            filter.validate()?;
        }
        validate_limit(self.limit)?;
        if let Some(rate) = self.max_per_second
            && !(rate.is_finite() && rate > 0.0)
        {
            return Err(Error::validation(format!("max_per_second must be a positive number, not {rate}")));
        }
        validate_receive(self.visibility_timeout, self.wait_time)
    }
}

fn validate_limit(limit: Option<usize>) -> Result<()> {
    if limit == Some(0) {
        return Err(Error::validation("limit must be at least 1 (or None for every message)"));
    }
    Ok(())
}

fn validate_receive(visibility_timeout: Duration, wait_time: Duration) -> Result<()> {
    if visibility_timeout.is_zero() || visibility_timeout > Duration::from_secs(12 * 3600) {
        return Err(Error::validation("visibility_timeout must be between 1 second and 12 hours"));
    }
    if wait_time > Duration::from_secs(20) {
        return Err(Error::validation("wait_time must be at most 20 seconds"));
    }
    Ok(())
}

/// A message [`Client::redrive`] or [`Client::delete_messages`] left in the queue, and why.
#[derive(Clone, Debug)]
pub struct NotMoved {
    /// SQS message id in the dead-letter queue.
    pub sqs_message_id: String,
    /// Where it was to be moved, when that was known.
    pub destination: Option<String>,
    /// Why it was not moved.
    pub error: Error,
}

/// What [`Client::redrive`] did.
#[derive(Clone, Debug, Default)]
pub struct RedriveReport {
    /// How many messages were moved.
    pub moved: usize,
    /// How many messages were moved to each queue URL.
    pub destinations: BTreeMap<String, usize>,
    /// The messages that stay in the dead-letter queue, those that came back after this run had moved
    /// them included, and those another run may have moved meanwhile, as they could not be kept hidden.
    pub not_moved: Vec<NotMoved>,
    /// Messages that were sent to their destination but could not be deleted from the
    /// dead-letter queue: they are in both queues now (and counted in `moved`).
    pub not_deleted: Vec<NotMoved>,
    /// How many messages the filter did not take: they stay in the queue as they were.
    pub skipped: usize,
    /// About how many messages could not be received because an earlier message of their FIFO group
    /// stayed or is in flight elsewhere (a consumer has it), or because the queue had as many messages in flight as SQS allows (`None` when SQS
    /// did not say). Whether the filter takes them is not known. An estimate from the queue's
    /// approximate counts, which can lag: messages the run has just moved, deleted or received may be in
    /// it. `None` too when the counts are out of date and would say that there are none, and when a run that got to the
    /// end of the queue would say so although the answer to a receive was lost shortly before: SQS may still hide what
    /// it took for that.
    pub unreached: Option<usize>,
    /// How many of the messages that stay may still be hidden, because making them visible failed: they
    /// come back when their visibility timeout runs out.
    pub unreleased: usize,
    /// The error that stopped the redrive before the queue was empty (a receive that failed, sends or
    /// deletes that SQS refuses for every message, too many messages held or in flight), if one did.
    pub error: Option<Error>,
}

/// The queue a dead-lettered message came from: the queue SQS's redrive policy moved it from, or
/// the `source` fanferro recorded.
pub fn dead_letter_source(message: &ReceivedMessage) -> Option<String> {
    dead_letter_origin(message).map(|origin| origin.queue)
}

/// Where a dead-lettered message came from, and who says so.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct DeadLetterOrigin {
    /// The source queue (an ARN, or a URL that fanferro recorded without knowing the ARN).
    pub queue: String,
    /// Whether SQS recorded it (`DeadLetterQueueSourceArn`), rather than the `fanferro.dead-letter`
    /// attribute, which the sender of the message may have set.
    pub by_sqs: bool,
}

/// Where a dead-lettered message came from: SQS's `DeadLetterQueueSourceArn` first (only SQS sets
/// it), then the `source` of `fanferro.dead-letter`.
pub fn dead_letter_origin(message: &ReceivedMessage) -> Option<DeadLetterOrigin> {
    if let Some(queue) = message.system.dead_letter_queue_source_arn.clone().filter(|queue| !queue.is_empty()) {
        return Some(DeadLetterOrigin { queue, by_sqs: true });
    }
    message
        .attributes
        .get(reserved::DEAD_LETTER)
        .and_then(|value| value.as_text())
        .and_then(|text| serde_json::from_str::<serde_json::Value>(text).ok())
        .and_then(|info| info.get("source").and_then(|source| source.as_str()).map(str::to_owned))
        .filter(|source| !source.is_empty())
        .map(|queue| DeadLetterOrigin { queue, by_sqs: false })
}

impl Client {
    /// Returns up to `options.limit` messages of a queue without settling them.
    ///
    /// The messages are received (which counts as a receive in their `ApproximateReceiveCount`,
    /// and so towards the `maxReceiveCount` of a redrive policy the queue may have), held hidden
    /// until enough are collected or a receive returns none that is new, then made visible again (but those whose
    /// visibility timeout ran out meanwhile, which another consumer may hold by then). When the queue
    /// has as many messages in flight as SQS allows, those received until then are returned; that
    /// none was is an `Err`.
    pub async fn peek(&self, queue_url: &str, options: &PeekOptions) -> Result<Vec<ReceivedMessage>> {
        validate_receive(options.visibility_timeout, options.wait_time)?;
        let sqs = &self.backend().sqs;
        let hold = Hold::new(self, queue_url, options.visibility_timeout);
        let mut last_received = Instant::now();
        let mut messages: Vec<ReceivedMessage> = Vec::new();
        let mut received = Ok(());
        while messages.len() < options.limit {
            let request = ReceiveRequest {
                queue_url: queue_url.to_owned(),
                max_messages: (options.limit - messages.len()).min(BATCH) as u8,
                wait_time: options.wait_time,
                visibility_timeout: Some(options.visibility_timeout),
                attempt_id: None,
                repeats: false,
                unanswered: None,
            };
            match sqs.receive_messages(request).await {
                Ok(batch) => {
                    let before = messages.len();
                    last_received = Instant::now();
                    messages.extend(batch.into_iter().filter(|message| hold.take(message)));
                    if messages.len() == before {
                        break;
                    }
                }
                Err(error) => {
                    received = Err(error);
                    break;
                }
            }
        }
        // By then the last of them come back by themselves, also when SQS does not answer.
        let _ = tokio::time::timeout_at(last_received + options.visibility_timeout, hold.release()).await;
        if !messages.is_empty() && received.as_ref().err().is_some_and(is_over_limit) {
            return Ok(messages);
        }
        if messages.is_empty() && options.limit > 0 && received.as_ref().err().is_none_or(is_over_limit) {
            match self.queue_counts(queue_url).await {
                Ok(Some(counts)) if counts.at_limit() => return Err(counts.error()),
                Ok(Some(counts)) if counts.visible == 0 => return Ok(messages),
                _ => {}
            }
        }
        received.map(|()| messages)
    }

    /// Moves the messages of a dead-letter queue to their source queue or to `options.to`.
    ///
    /// Runs until the queue has no visible messages left, `options.limit` messages were moved,
    /// a receive fails, or SQS refuses every delete, or every send (a missing permission): the report then
    /// holds that error in [`RedriveReport::error`], next to what the redrive did until then (messages
    /// moved stay moved). Invalid options are an `Err`.
    ///
    /// Dropping the future stops the redrive after the batch it is moving. So does
    /// [`Client::stop_background`], from the moment this is called, before the future is polled.
    pub fn redrive(
        &self,
        queue_url: &str,
        options: &RedriveOptions,
    ) -> impl Future<Output = Result<RedriveReport>> + Send + use<> {
        let cancelled = self.inner.background_stop.lock().child_token();
        let (client, url, options) = (self.clone(), queue_url.to_owned(), options.clone());
        async move { client.start_redrive(&url, &options, cancelled).await }
    }

    async fn start_redrive(
        &self,
        queue_url: &str,
        options: &RedriveOptions,
        cancelled: CancellationToken,
    ) -> Result<RedriveReport> {
        options.validate()?;
        if options.to.as_deref() == Some(queue_url) {
            return Err(Error::validation("cannot redrive a queue to itself"));
        }
        if options.filter.is_some() {
            self.check_no_redrive_policy(queue_url).await?;
        }
        let (client, url, options) = (self.clone(), queue_url.to_owned(), options.clone());
        self.detached(queue_url, options.visibility_timeout, cancelled, move |hold, cancelled| async move {
            let scan = Scan::new(&client, &url, &hold, cancelled, options.visibility_timeout, options.wait_time);
            let mut run = Redrive::new(&client, &url, &options, scan);
            let result = run.run().await;
            let mut report = run.report;
            report.unreached = run.scan.unreached;
            report.error = result.err();
            report
        })
        .await
        .map(|(report, unreleased)| RedriveReport { unreleased, ..report })
    }

    /// Runs `work` as a task of its own, with a [`Hold`] that is kept while it runs and released when
    /// it ends. `cancelled`, which `work` gets, is cancelled when the returned future is dropped, too.
    /// Returns what `work` does, and how many messages could not be released.
    async fn detached<T, F>(
        &self,
        queue_url: &str,
        visibility_timeout: Duration,
        cancelled: CancellationToken,
        work: impl FnOnce(std::sync::Arc<Hold>, CancellationToken) -> F,
    ) -> Result<(T, usize)>
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        let hold = std::sync::Arc::new(Hold::new(self, queue_url, visibility_timeout));
        let _cancel_when_dropped = cancelled.clone().drop_guard();
        let work = work(hold.clone(), cancelled);
        let task = self.inner.background.spawn(async move {
            let done = CancellationToken::new();
            let work = async {
                let outcome = work.await;
                done.cancel();
                outcome
            };
            let (outcome, ()) = tokio::join!(work, hold.keep(&done));
            let unreleased = hold.release().await;
            (outcome, unreleased)
        });
        task.await.map_err(|error| {
            if error.is_panic() {
                std::panic::resume_unwind(error.into_panic());
            }
            Error::Shutdown("the runtime stopped".into())
        })
    }

    /// Refuses a filter on a queue that has a redrive policy: looking at the messages that stay
    /// counts as receiving them, which could push them out of the queue.
    async fn check_no_redrive_policy(&self, queue_url: &str) -> Result<()> {
        let attributes = self.backend().sqs.get_queue_attributes(queue_url).await?;
        match attributes.get("RedrivePolicy").filter(|policy| !policy.trim().is_empty()) {
            None => Ok(()),
            Some(policy) => Err(Error::validation(format!(
                "the queue has a redrive policy of its own ({policy}): filtering receives the messages that stay \
                 too, which counts towards its maxReceiveCount and could move them out of the queue; remove the \
                 policy first, and set it again afterwards"
            ))),
        }
    }
}

/// Receives the messages of a queue, each one once, and holds them.
struct Scan<'a> {
    client: &'a Client,
    queue_url: &'a str,
    hold: &'a Hold,
    cancelled: CancellationToken,
    visibility_timeout: Duration,
    wait_time: Duration,
    max_held: usize,
    /// Receives in a row that returned only messages held already.
    repeats: usize,
    /// About how many messages were out of reach when a receive returned nothing (see
    /// [`RedriveReport::unreached`]).
    unreached: Option<usize>,
    /// Until when messages may be hidden that SQS gave to a receive whose answer was lost: nobody has them.
    hidden_until: Option<Instant>,
    /// The run's deletes, those of moved messages included, once it made one.
    removals: Mutex<Option<Removals>>,
}

/// When a run deletes messages.
struct Removals {
    last: Instant,
    /// The longest time between two of them.
    longest_pause: Duration,
}

impl<'a> Scan<'a> {
    fn new(
        client: &'a Client,
        queue_url: &'a str,
        hold: &'a Hold,
        cancelled: CancellationToken,
        visibility_timeout: Duration,
        wait_time: Duration,
    ) -> Self {
        Self {
            client,
            queue_url,
            hold,
            cancelled,
            visibility_timeout,
            wait_time,
            max_held: MAX_HELD,
            repeats: 0,
            unreached: Some(0),
            hidden_until: None,
            removals: Mutex::new(None),
        }
    }

    fn fifo(&self) -> bool {
        self.queue_url.ends_with(".fifo")
    }

    /// Up to `max` messages not seen before, in the order received; none at the end of the queue. An
    /// error when SQS returns none though the queue has some (its limit of messages in flight), and
    /// once the run was cancelled, also for messages that a receive in progress still brought: they
    /// are held, so they are released.
    async fn next(&mut self, max: usize) -> Result<Vec<ReceivedMessage>> {
        loop {
            self.check_cancelled()?;
            let held = self.hold.len();
            if held >= self.max_held {
                return Err(Error::validation(format!(
                    "stopped with {held} messages held: SQS allows about 120,000 messages in flight and then returns \
                     no others, so the rest of the queue was not looked at; move or delete some of the messages that \
                     stay first"
                )));
            }
            let unanswered = Arc::new(AtomicBool::new(false));
            let hidden = self.hidden_until.is_some_and(|until| until > Instant::now());
            let request = ReceiveRequest {
                queue_url: self.queue_url.to_owned(),
                max_messages: max.clamp(1, BATCH) as u8,
                wait_time: self.wait_time,
                visibility_timeout: Some(self.visibility_timeout),
                attempt_id: None,
                repeats: false,
                unanswered: Some(unanswered.clone()),
            };
            let result = self.client.backend().sqs.receive_messages(request).await;
            let unanswered = unanswered.load(Ordering::SeqCst);
            if unanswered {
                // SQS may go on with a long poll after its connection broke.
                self.hidden_until = Some(Instant::now() + self.wait_time + self.visibility_timeout);
            }
            let mut batch = match result {
                Ok(batch) if !batch.is_empty() => batch,
                Ok(nothing) => {
                    self.end(None).await?;
                    if (hidden || unanswered) && self.unreached == Some(0) {
                        self.unreached = None; // they come back, but this run ends
                    }
                    return Ok(nothing);
                }
                Err(error) if is_over_limit(&error) => return self.end(Some(error)).await.map(|()| Vec::new()),
                Err(error) => return Err(error),
            };
            batch.retain(|message| self.hold.take(message));
            self.check_cancelled()?;
            if !batch.is_empty() {
                self.repeats = 0;
                return Ok(batch);
            }
            // Held messages came back (their extensions fail): what is behind them is still to be
            // seen, but a queue that only ever returns them must not keep the run going.
            self.repeats += 1;
            if self.repeats > held / BATCH + 3 {
                return Err(Error::validation(
                    "stopped because the messages that stay become visible again before the others were looked at: \
                     their visibility could not be extended; use a longer visibility_timeout",
                ));
            }
        }
    }

    fn check_cancelled(&self) -> Result<()> {
        if self.cancelled.is_cancelled() {
            return Err(Error::Shutdown("stopped before the end of the queue: the client was closed".into()));
        }
        Ok(())
    }

    /// Takes stock once a receive returned nothing (or failed with `over_limit`, as a short poll does
    /// whether or not there is a message left): whether that is the end of the queue. What SQS still
    /// counts as visible is, on a FIFO queue, behind the held messages, or those that consumers hold.
    async fn end(&mut self, over_limit: Option<Error>) -> Result<()> {
        let counts = self.client.queue_counts(self.queue_url).await.ok().flatten();
        if let Some(counts) = counts.filter(QueueCounts::at_limit) {
            self.unreached = Some(counts.visible);
            return Err(counts.error());
        }
        if let Some(error) = over_limit
            && counts.is_none_or(|counts| counts.visible > 0)
        {
            return Err(error);
        }
        if !self.fifo() {
            return Ok(());
        }
        let held = self.hold.len();
        if held > 0 {
            self.unreached = None;
            if let Some(counts) = counts {
                let counts = self.settled(counts, held).await;
                if counts.at_limit() {
                    self.unreached = Some(counts.visible);
                    return Err(counts.error());
                }
                self.unreached = out_of_reach(&counts, held);
            }
        } else if let Some(counts) = counts {
            // Behind messages that consumers hold, or another run that ended without releasing them.
            let (counts, unreached) = self.behind_others(counts).await;
            self.unreached = unreached;
            if counts.at_limit() {
                self.unreached = Some(counts.visible);
                return Err(counts.error());
            }
        }
        Ok(())
    }

    /// About how many messages a run that holds none could not receive, and the last counts read: the visible ones, as
    /// long as others are in flight.
    ///
    /// The counts lag, and those from the middle of the run look the same. So they get time to show that nothing is
    /// left, or to hold still for [`COUNTS_PATIENCE`] (and for longer than the run ever paused, up to
    /// [`COUNTS_LAG`]); `None` if they still change after that lag. Visible messages with none in flight arrived since the last receive, or were
    /// counted before it: 0 for a run that removed some, and `None` for one that got nothing at all.
    async fn behind_others(&self, mut counts: QueueCounts) -> (QueueCounts, Option<usize>) {
        let pause = self.removals.lock().as_ref().map(|removals| removals.longest_pause);
        let (removed, pause) = (pause.is_some(), pause.unwrap_or_default());
        let still = COUNTS_PATIENCE.max(pause + COUNTS_INTERVAL).min(COUNTS_LAG);
        let caught_up = async {
            let mut steady_since = Instant::now();
            while counts.visible > 0 && !counts.near_limit() && steady_since.elapsed() < still {
                tokio::time::sleep(COUNTS_INTERVAL).await;
                if let Ok(Some(newer)) = self.client.queue_counts(self.queue_url).await {
                    if newer != counts {
                        steady_since = Instant::now();
                    }
                    counts = newer;
                }
            }
        };
        let settled = tokio::select! {
            () = self.cancelled.cancelled() => false,
            settled = tokio::time::timeout(COUNTS_LAG + still, caught_up) => settled.is_ok(),
        };
        let unreached = if counts.visible == 0 || counts.in_flight == 0 && removed {
            Some(0)
        } else {
            (settled && counts.in_flight > 0).then_some(counts.visible)
        };
        (counts, unreached)
    }

    /// The queue's counts once they show the `held` messages in flight, or the last ones read after
    /// [`COUNTS_PATIENCE`], or when the run is cancelled.
    ///
    /// SQS's counts lag (docs/parity M17). With fewer in flight than the run holds they are from before
    /// it received those; with more, they may be from before it moved others, unless consumers hold
    /// messages too, for which the wait is in vain. As moved messages leave the count one after another,
    /// it passes the right number too: a run that removed some takes it only once the counts have held
    /// still for longer than it ever paused between them.
    async fn settled(&self, mut counts: QueueCounts, held: usize) -> QueueCounts {
        let pause = self.removals.lock().as_ref().map(|removals| removals.longest_pause);
        let settle = async {
            let mut steady_since = Instant::now();
            while counts.in_flight != held || pause.is_some_and(|pause| steady_since.elapsed() <= pause) {
                tokio::time::sleep(COUNTS_INTERVAL).await;
                if let Ok(Some(newer)) = self.client.queue_counts(self.queue_url).await {
                    if newer != counts {
                        steady_since = Instant::now();
                    }
                    counts = newer;
                }
            }
        };
        tokio::select! {
            () = self.cancelled.cancelled() => {}
            _ = tokio::time::timeout(COUNTS_PATIENCE, settle) => {}
        }
        counts
    }

    /// Deletes messages; the results are in their order. Those not deleted stay held.
    ///
    /// Failures that may pass are tried again, [`ATTEMPTS`] times in all: a message that was
    /// moved is in both queues until it is deleted, and the next run would move it a second time.
    /// Deleting twice changes nothing.
    async fn delete(&self, messages: &[ReceivedMessage]) -> Vec<Result<()>> {
        let backoff = Backoff::new(Duration::from_millis(200), Duration::from_secs(5));
        let mut results: Vec<Result<()>> = vec![Ok(()); messages.len()];
        let mut waiting: Vec<usize> = (0..messages.len()).collect();
        let mut attempt = 0;
        loop {
            attempt += 1;
            let handles = waiting.iter().map(|&index| self.hold.receipt_handle(&messages[index])).collect();
            match self.client.backend().sqs.delete_message_batch(self.queue_url, handles).await {
                Ok(outcomes) => {
                    for (&index, outcome) in waiting.iter().zip(outcomes) {
                        results[index] = outcome.map_err(|e| entry_error("sqs", "DeleteMessageBatch", &e));
                    }
                }
                Err(error) => waiting.iter().for_each(|&index| results[index] = Err(error.clone())),
            }
            waiting.retain(|&index| results[index].as_ref().is_err_and(Error::is_retryable));
            if waiting.is_empty() || attempt >= ATTEMPTS {
                break;
            }
            tokio::time::sleep(backoff.delay(attempt)).await;
        }
        if results.iter().any(Result::is_ok) {
            let now = Instant::now();
            let mut removals = self.removals.lock();
            let removals = removals.get_or_insert(Removals { last: now, longest_pause: Duration::ZERO });
            removals.longest_pause = removals.longest_pause.max(now - removals.last);
            removals.last = now;
        }
        for (message, result) in messages.iter().zip(&results) {
            if result.is_ok() {
                self.hold.forget(&message.message_id);
            }
        }
        results
    }
}

/// About how many messages of a FIFO queue are behind the `held` ones, by its `counts`. Held messages the
/// counts do not show in flight are among the visible ones. `None` when that leaves nothing: such
/// counts are out of date, and no proof that the run saw the whole queue. Messages the run moved or
/// deleted may still be counted, which is the safe side.
fn out_of_reach(counts: &QueueCounts, held: usize) -> Option<usize> {
    let uncounted = held.saturating_sub(counts.in_flight);
    let behind = counts.visible.saturating_sub(uncounted);
    (uncounted == 0 || behind > 0).then_some(behind)
}

/// Why SQS refuses a call whatever the messages are, if that is why each of them failed: a permission, a
/// key or the queue is missing.
fn refused<T>(results: &[Result<T>]) -> Option<Error> {
    let refusal = |result: &Result<T>| {
        let error = result.as_ref().err()?;
        let kind = error.aws()?.kind;
        matches!(kind, AwsErrorKind::AccessDenied | AwsErrorKind::NotFound | AwsErrorKind::Kms).then(|| error.clone())
    };
    results.iter().map(refusal).reduce(|first, next| next.and(first)).flatten()
}

/// The client's time, which goes on evenly from the start of a run when the system's clock is set.
struct Clock {
    started: OffsetDateTime,
    since: std::time::Instant,
}

impl Default for Clock {
    fn default() -> Self {
        Self { started: OffsetDateTime::now_utc(), since: std::time::Instant::now() }
    }
}

impl Clock {
    fn now(&self) -> OffsetDateTime {
        self.started + self.since.elapsed()
    }
}

/// The messages a redrive moved, to know those that come back. Hashes, as a run may move millions.
#[derive(Default)]
struct Moved {
    clock: Clock,
    /// The ids SQS gave the messages sent.
    sent: HashSet<u64>,
    /// What the messages say (see [`content`]): a consumer that retries with requeued copies dead-letters
    /// one with an SQS id of its own, and a message need not have an id besides that.
    contents: HashMap<u64, Sent>,
    /// How far SQS's clock is ahead of the client's at least, by the times of the messages received.
    ahead: Option<time::Duration>,
    /// One of them was received for the first time, just then: that is how far it is ahead.
    measured: bool,
    /// How many receives returned messages.
    receives: usize,
}

/// When messages of one content were sent first.
struct Sent {
    /// The client's time before the first was sent: a copy is not older.
    at: OffsetDateTime,
    /// [`Moved::receives`] then: what was received until then is no copy.
    receives: usize,
    /// SQS did not say whether it stored one of them, so its id is not known.
    unanswered: bool,
}

impl Moved {
    /// Takes note of the messages of a receive.
    fn received(&mut self, messages: &[ReceivedMessage]) {
        self.receives += 1;
        let now = self.clock.now();
        for system in messages.iter().map(|message| &message.system) {
            let latest = system.sent_timestamp.max(system.approximate_first_receive_timestamp);
            self.ahead = self.ahead.max(latest.map(|time| time - now));
            self.measured |=
                system.approximate_receive_count == 1 && system.approximate_first_receive_timestamp.is_some();
        }
    }

    /// The time by SQS's clock when the client's says `time`. Until a message was received for the first
    /// time, the client's is taken to be right, unless messages have later times.
    fn sqs_time(&self, time: OffsetDateTime) -> OffsetDateTime {
        let ahead = self.ahead.unwrap_or_default();
        time.saturating_add(if self.measured { ahead } else { ahead.max(time::Duration::ZERO) })
    }

    /// Takes note of a message sent since `at`, which says `content`, as `id`, or without an answer of
    /// SQS (`None`).
    fn add(&mut self, content: u64, at: OffsetDateTime, id: Option<&str>) {
        self.sent.extend(id.map(hash));
        let first = Sent { at, receives: self.receives, unanswered: false };
        self.contents.entry(content).or_insert(first).unanswered |= id.is_none();
    }

    /// Whether `message` is one that was sent, by its id: SQS's redrive policy keeps it, and fanferro
    /// records it.
    fn has_id(&self, message: &ReceivedMessage) -> bool {
        self.sent.contains(&hash(message.message_id.as_str()))
            || recorded(message, "sqs_message_id").is_some_and(|id| self.sent.contains(&hash(id.as_str())))
    }

    /// Whether `message`, which says `content`, is a copy of one that was sent. One that only says the
    /// same as another can be told from a copy if it was there before the other was sent, or if no
    /// consumer requeued it.
    fn has_copy(&self, content: u64, message: &ReceivedMessage) -> bool {
        self.contents.get(&content).is_some_and(|sent| {
            let known_by_id = !sent.unanswered && !may_be_requeued(message);
            let since = message.system.sent_timestamp.is_none_or(|time| time >= self.sqs_time(sent.at));
            !known_by_id && self.receives > sent.receives && since
        })
    }
}

/// Whether a consumer may have dead-lettered `message` as a requeued copy, which has an SQS id of its
/// own: those have an attempt or the SQS id that it had first, unless there was no room to say why it was
/// dead-lettered. What SQS's redrive policy moved kept its id.
fn may_be_requeued(message: &ReceivedMessage) -> bool {
    let has = |name| message.attributes.contains_key(name);
    has(reserved::ATTEMPT)
        || has(reserved::SQS_ID)
        || !has(reserved::DEAD_LETTER) && message.system.dead_letter_queue_source_arn.is_none()
}

fn hash(value: impl std::hash::Hash) -> u64 {
    use std::hash::BuildHasher as _;
    static STATE: std::sync::LazyLock<std::hash::RandomState> = std::sync::LazyLock::new(std::hash::RandomState::new);
    STATE.hash_one(value)
}

/// What every copy of a message sent to `url` has: its body and attributes, but for those that count its
/// attempts, keep the SQS id it had first and say why it was dead-lettered, and between FIFO queues its message group.
fn content(url: &str, message: &ReceivedMessage, fifo: bool) -> u64 {
    let mut attributes = message.attributes.clone();
    attributes.retain(|name, _| ![reserved::ATTEMPT, reserved::SQS_ID, reserved::DEAD_LETTER].contains(&name.as_str()));
    make_numbers_sendable(&mut attributes);
    let group = message.system.message_group_id.as_ref().filter(|_| fifo && url.ends_with(".fifo"));
    hash((url, &message.body, attributes, group))
}

/// A text of the `fanferro.dead-letter` attribute.
fn recorded(message: &ReceivedMessage, name: &str) -> Option<String> {
    let text = message.attributes.get(reserved::DEAD_LETTER)?.as_text()?;
    let info: serde_json::Value = serde_json::from_str(text).ok()?;
    Some(info.get(name)?.as_str()?.to_owned())
}

/// The outcome of a source's lookup, which is not repeated for each message.
struct Lookup {
    result: Result<String>,
    /// When to ask again after an error that may pass.
    again: Option<Instant>,
}

impl Lookup {
    fn known(&self) -> Option<Result<String>> {
        self.again.is_none_or(|again| Instant::now() < again).then(|| self.result.clone())
    }
}

struct Redrive<'a> {
    client: &'a Client,
    queue_url: &'a str,
    options: &'a RedriveOptions,
    scan: Scan<'a>,
    report: RedriveReport,
    /// Queue URLs of sources, by source (or why the source cannot be used).
    urls: HashMap<DeadLetterOrigin, Lookup>,
    /// The ARN of the dead-letter queue, once read (recorded sources are checked against it).
    arn: Option<Lookup>,
    /// When what the latest failed lookup was for is looked up again.
    lookup_again: Instant,
    /// How long lookups that failed took in all. Pauses are no shorter, or many sources that fail, or slow answers,
    /// would take up the run: the first source would be due again before the last had failed.
    lookups_failed: Duration,
    /// FIFO message groups (by destination, `None` for every destination) with a message that stays:
    /// later messages of the group are not moved either, to keep the group's order.
    blocked_groups: HashSet<(Option<String>, String)>,
    /// Queues that refuse every message, by URL, and why: they are not asked again.
    refusing: BTreeMap<String, Error>,
    /// When the next message may be sent (`max_per_second`).
    next_send: Instant,
    moved: Moved,
}

impl<'a> Redrive<'a> {
    fn new(client: &'a Client, queue_url: &'a str, options: &'a RedriveOptions, scan: Scan<'a>) -> Self {
        Self {
            client,
            queue_url,
            options,
            scan,
            report: RedriveReport::default(),
            urls: HashMap::new(),
            arn: None,
            lookup_again: Instant::now(),
            lookups_failed: Duration::ZERO,
            blocked_groups: HashSet::new(),
            refusing: BTreeMap::new(),
            next_send: Instant::now(),
            moved: Moved::default(),
        }
    }

    async fn run(&mut self) -> Result<()> {
        let mut received = VecDeque::new();
        loop {
            let mut wanted = BATCH;
            if let Some(limit) = self.options.limit {
                if self.report.moved >= limit {
                    return Ok(());
                }
                wanted = wanted.min(limit - self.report.moved);
            }
            if let Some(rate) = self.options.max_per_second {
                wanted = wanted.min(rate.ceil() as usize).max(1);
            }
            if received.is_empty() {
                // At a low rate, not long before their turn: they would have to be kept hidden until then.
                let early = self.options.visibility_timeout / 2;
                self.wait_until(self.next_send.checked_sub(early).unwrap_or(self.next_send)).await;
                self.scan.check_cancelled()?;
                // With a filter, most messages of a batch may stay (and on a FIFO queue, a batch is
                // all that can be seen of a group with one that stays).
                let max = if self.options.filter.is_some() { BATCH } else { wanted };
                let messages = self.scan.next(max).await?;
                self.moved.received(&messages);
                received.extend(messages);
                if received.is_empty() {
                    return self.all_refused().map_or(Ok(()), Err);
                }
            }
            self.scan.check_cancelled()?;
            self.move_batch(&mut received, wanted).await?;
        }
    }

    /// Takes messages from the front of `received` until `wanted` of them can be moved, and moves
    /// those. The messages that stay are held already. An error when SQS refuses to delete any message, or
    /// when the only queue they go to (`options.to`) refuses all. One of several sources that does stops
    /// nothing: its messages may be in front of those of the others each time.
    async fn move_batch(&mut self, received: &mut VecDeque<ReceivedMessage>, wanted: usize) -> Result<()> {
        // Per destination, the messages to send, in the order they were received.
        let mut sends: BTreeMap<String, Vec<ReceivedMessage>> = BTreeMap::new();
        let mut count = 0;
        while count < wanted
            && let Some(message) = received.pop_front()
        {
            // Before the filter: it may have failed for another reason this time.
            if self.came_back(&message).await {
                let destination = self.destination(&message).await.ok();
                if self.scan.fifo() {
                    self.block_group(destination.clone(), &message);
                }
                let error = Error::validation(
                    "this redrive moved the message before, or one that says the same, and it failed again: fix its \
                     cause, then redrive it",
                );
                self.not_moved(message, destination, error);
                continue;
            }
            if self.options.filter.as_ref().is_some_and(|filter| filter.matches(&message).is_none()) {
                self.report.skipped += 1;
                if self.scan.fifo() {
                    let destination = self.destination(&message).await.ok();
                    self.block_group(destination, &message);
                }
                continue;
            }
            match self.destination(&message).await {
                Ok(url) if url == self.queue_url => {
                    self.not_moved(message, Some(url), Error::validation("the message's source is this queue"));
                }
                Ok(url) if self.refusing.contains_key(&url) => {
                    let error = self.refusing[&url].clone();
                    self.not_moved(message, Some(url), error);
                }
                Ok(url) if self.is_blocked(&url, &message) => {
                    self.behind(message, url);
                }
                Ok(url) => {
                    sends.entry(url).or_default().push(message);
                    count += 1;
                }
                Err(error) => {
                    if self.scan.fifo() {
                        self.block_group(None, &message);
                    }
                    self.not_moved(message, None, error);
                }
            }
        }
        if count == 0 {
            return Ok(());
        }
        self.throttle(count).await;
        if self.scan.cancelled.is_cancelled() {
            return Ok(());
        }
        for (url, messages) in sends {
            if let Some(error) = self.send(url.clone(), messages).await? {
                if self.options.to.is_some() {
                    return Err(error);
                }
                self.refusing.insert(url, error);
            }
        }
        Ok(())
    }

    /// Why a queue refuses every message, if all queues that messages were to be moved to do. Not when
    /// some failed for a while only: another run may move those.
    fn all_refused(&self) -> Option<Error> {
        let accepting = self.report.destinations.keys().any(|url| !self.refusing.contains_key(url));
        let others_failed = self.report.not_moved.iter().any(|failure| {
            failure.error.is_retryable()
                || failure.destination.as_ref().is_some_and(|url| !self.refusing.contains_key(url))
        });
        self.refusing.values().next().filter(|_| !accepting && !others_failed).cloned()
    }

    /// Whether this run moved the message before.
    async fn came_back(&mut self, message: &ReceivedMessage) -> bool {
        if self.moved.contents.is_empty() {
            return false;
        }
        if self.moved.has_id(message) {
            return true;
        }
        match self.destination(message).await {
            Ok(url) => self.moved.has_copy(content(&url, message, self.scan.fifo()), message),
            Err(_) => false,
        }
    }

    fn block_group(&mut self, destination: Option<String>, message: &ReceivedMessage) {
        self.blocked_groups.insert((destination, message.system.message_group_id.clone().unwrap_or_default()));
    }

    fn is_blocked(&self, url: &str, message: &ReceivedMessage) -> bool {
        if !url.ends_with(".fifo") || self.blocked_groups.is_empty() {
            return false;
        }
        let group = message.system.message_group_id.clone().unwrap_or_default();
        self.blocked_groups.contains(&(None, group.clone()))
            || self.blocked_groups.contains(&(Some(url.to_owned()), group))
    }

    async fn destination(&mut self, message: &ReceivedMessage) -> std::result::Result<String, Error> {
        if let Some(to) = &self.options.to {
            return Ok(to.clone());
        }
        let Some(origin) = dead_letter_origin(message) else {
            return Err(Error::validation(
                "the message records no source queue (no fanferro.dead-letter attribute or DeadLetterQueueSourceArn); redrive it to a queue of your choice",
            ));
        };
        if let Some(url) = self.urls.get(&origin).and_then(Lookup::known) {
            return url;
        }
        let mut url = self.source_url(&origin.queue).await;
        if let Ok(source_url) = &url
            && !origin.by_sqs
        {
            url = self.check_recorded_source(&origin.queue, source_url).await.map(|()| source_url.clone());
        }
        self.urls.insert(origin, self.lookup(url.clone()));
        url
    }

    fn lookup(&self, result: Result<String>) -> Lookup {
        let passes = result.as_ref().is_err_and(Error::is_retryable);
        Lookup { result, again: passes.then_some(self.lookup_again) }
    }

    /// The answer to `ask`, which is asked again a few times after errors that may pass: on it depends whether any
    /// message of a source is moved. Only once in the pause of another source, as the healthy ones wait.
    async fn look_up<T, F: Future<Output = Result<T>>>(&mut self, ask: impl Fn() -> F) -> Result<T> {
        let started = Instant::now();
        let failing = self.urls.values().any(|url| url.again.is_some_and(|again| started < again));
        let attempts = if failing { 1 } else { ATTEMPTS };
        let backoff = Backoff::new(Duration::from_millis(200), Duration::from_secs(5));
        let mut attempt = 0;
        loop {
            attempt += 1;
            let result = ask().await;
            if !result.as_ref().is_err_and(Error::is_retryable) {
                return result;
            }
            if attempt >= attempts || !sleep_or_cancel(backoff.delay(attempt), &self.scan.cancelled).await {
                self.lookups_failed += started.elapsed();
                self.lookup_again = Instant::now() + LOOKUP_PAUSE.max(self.lookups_failed);
                return result;
            }
        }
    }

    async fn source_url(&mut self, source: &str) -> std::result::Result<String, Error> {
        if source.contains("://") {
            return Ok(source.to_owned());
        }
        let arn = Arn::parse(source)?;
        if arn.service != "sqs" {
            return Err(Error::validation(format!("the source {source:?} is not an SQS queue")));
        }
        let client = self.client;
        let sqs = &client.backend().sqs;
        self.look_up(|| sqs.get_queue_url(arn.resource_name(), Some(&arn.account))).await
    }

    /// Accepts a source recorded in `fanferro.dead-letter` only when its `RedrivePolicy` names
    /// this dead-letter queue: the attribute is the sender's to set, so it could otherwise name any
    /// queue the operator may send to.
    async fn check_recorded_source(&mut self, source: &str, source_url: &str) -> Result<()> {
        let (client, queue_url) = (self.client, self.queue_url);
        let sqs = &client.backend().sqs;
        let dead_letter_arn = match self.arn.as_ref().and_then(Lookup::known) {
            Some(arn) => arn?,
            None => {
                let attributes = self.look_up(|| sqs.get_queue_attributes(queue_url)).await;
                let arn = attributes.and_then(|attributes| {
                    attributes.get("QueueArn").cloned().ok_or_else(|| Error::validation("the queue has no QueueArn"))
                });
                self.arn = Some(self.lookup(arn.clone()));
                arn?
            }
        };
        let attributes = self.look_up(|| sqs.get_queue_attributes(source_url)).await?;
        let target = attributes
            .get("RedrivePolicy")
            .and_then(|policy| serde_json::from_str::<serde_json::Value>(policy).ok())
            .and_then(|policy| policy.get("deadLetterTargetArn").and_then(|arn| arn.as_str()).map(str::to_owned));
        if target.as_deref() == Some(dead_letter_arn.as_str()) {
            return Ok(());
        }
        Err(Error::validation(format!(
            "the source {source:?} recorded in fanferro.dead-letter does not dead-letter to this queue (its \
             RedrivePolicy names {}): the sender of a message can set that attribute, so it is not trusted; \
             redrive the message to a queue of your choice",
            target.map_or_else(|| "none".to_owned(), |arn| format!("{arn:?}"))
        )))
    }

    /// Reports a message that is not moved because an earlier one of its FIFO message group stays.
    fn behind(&mut self, message: ReceivedMessage, url: String) {
        let error = Error::validation(
            "an earlier message of its FIFO message group stays in the queue: moving this one would change the \
             group's order",
        );
        self.not_moved(message, Some(url), error);
    }

    fn not_moved(&mut self, message: ReceivedMessage, destination: Option<String>, error: Error) {
        self.report.not_moved.push(NotMoved { sqs_message_id: message.message_id, destination, error });
    }

    fn request(&self, message: &ReceivedMessage, fifo: bool) -> SendRequest {
        let mut attributes = message.attributes.clone();
        attributes.remove(reserved::DEAD_LETTER);
        if self.options.reset_attempts {
            attributes.remove(reserved::ATTEMPT);
        }
        make_numbers_sendable(&mut attributes);
        SendRequest {
            body: message.body.clone(),
            attributes,
            delay: None,
            group_id: fifo
                .then(|| message.system.message_group_id.clone().unwrap_or_else(|| "fanferro-redrive".into())),
            // The dead-letter copy's own id: a redrive that is run again after a failed delete
            // within SQS's 5-minute deduplication interval does not send it twice.
            deduplication_id: fifo.then(|| message.message_id.clone()),
            trace_header: message.system.aws_trace_header.clone(),
        }
    }

    /// Sends up to ten messages to `url`, then deletes those that were sent.
    ///
    /// In as many calls as it takes: a call carries at most [`SQS_MAX_BATCH_SIZE`], and one message of each
    /// group of a FIFO queue, since SQS may fail an entry and store a later one of the same call.
    ///
    /// Returns why the queue refuses every message, if the last call says it does. An error when the
    /// dead-letter queue refuses every delete: going on would copy it whole.
    async fn send(&mut self, url: String, messages: Vec<ReceivedMessage>) -> Result<Option<Error>> {
        let fifo = url.ends_with(".fifo");
        let mut sent = Vec::with_capacity(messages.len());
        let mut waiting = messages;
        // Groups with a message that was not sent. Not `blocked_groups`: those hold back the messages
        // behind the one that stays, and what is here may be in front of it.
        let mut failed = HashSet::new();
        let mut refusal = None;
        while !waiting.is_empty() {
            let (mut batch, mut later) = (Vec::new(), Vec::new());
            let mut groups = HashSet::new();
            let mut size = 0;
            for message in waiting {
                if failed.contains(&message.system.message_group_id) {
                    self.behind(message, url.clone());
                    continue;
                }
                let length = message.body.len() + attributes_encoded_len(&message.attributes);
                let first_of_group = !fifo || groups.insert(message.system.message_group_id.clone());
                if first_of_group && (batch.is_empty() || size + length <= SQS_MAX_BATCH_SIZE) {
                    size += length;
                    batch.push(message);
                } else {
                    later.push(message);
                }
            }
            waiting = later;
            if !batch.is_empty() {
                refusal = self.send_batch(&url, batch, &mut sent, &mut failed).await;
            }
        }
        if sent.is_empty() {
            return Ok(refusal);
        }
        self.report.moved += sent.len();
        *self.report.destinations.entry(url.clone()).or_default() += sent.len();
        let results = self.scan.delete(&sent).await;
        let deletes_refused = refused(&results);
        for (message, result) in sent.into_iter().zip(results) {
            if let Err(error) = result {
                self.report.not_deleted.push(NotMoved {
                    sqs_message_id: message.message_id,
                    destination: Some(url.clone()),
                    error,
                });
            }
        }
        deletes_refused.map_or(Ok(refusal), Err)
    }

    /// Sends the messages of one call and adds those that were sent to `sent`, and the FIFO groups of
    /// the others to `failed`. Returns why the queue refuses every message, if it does.
    async fn send_batch(
        &mut self,
        url: &str,
        messages: Vec<ReceivedMessage>,
        sent: &mut Vec<ReceivedMessage>,
        failed: &mut HashSet<Option<String>>,
    ) -> Option<Error> {
        let fifo = url.ends_with(".fifo");
        let (messages, lapsed): (Vec<_>, Vec<_>) =
            messages.into_iter().partition(|message| self.scan.hold.is_ours(message));
        for message in lapsed {
            if fifo {
                self.block_group(Some(url.to_owned()), &message);
                failed.insert(message.system.message_group_id.clone());
            }
            let error = Error::validation(
                "the message may have become visible again before its turn came, as extending its visibility failed, so \
                 another run may have moved it: redrive it again",
            );
            self.not_moved(message, Some(url.to_owned()), error);
        }
        if messages.is_empty() {
            return None;
        }
        let entries = messages.iter().map(|message| self.request(message, fifo)).collect();
        let at = self.moved.clock.now();
        let results: Vec<Result<String>> = match self.client.backend().sqs.send_message_batch(url, entries).await {
            Ok(results) => results
                .into_iter()
                .map(|result| {
                    result.map(|output| output.message_id).map_err(|e| entry_error("sqs", "SendMessageBatch", &e))
                })
                .collect(),
            Err(error) => vec![Err(error); messages.len()],
        };
        let refusal = refused(&results);
        for (message, result) in messages.into_iter().zip(results) {
            match result {
                Ok(id) => {
                    self.moved.add(content(url, &message, self.scan.fifo()), at, Some(&id));
                    sent.push(message);
                }
                Err(error) => {
                    if error.is_retryable() && may_have_applied(&error) {
                        self.moved.add(content(url, &message, self.scan.fifo()), at, None);
                    }
                    if fifo {
                        self.block_group(Some(url.to_owned()), &message);
                        failed.insert(message.system.message_group_id.clone());
                    }
                    self.not_moved(message, Some(url.to_owned()), error);
                }
            }
        }
        refusal
    }

    /// Waits until sending `count` more messages keeps to `max_per_second`: time spent looking for
    /// messages is not made up for with a burst.
    async fn throttle(&mut self, count: usize) {
        if let Some(rate) = self.options.max_per_second {
            self.wait_until(self.next_send).await;
            if self.scan.cancelled.is_cancelled() {
                return;
            }
            // Capped: a rate next to zero would not fit a `Duration`.
            self.next_send = Instant::now() + Duration::from_secs_f64((count as f64 / rate).min(MAX_PAUSE_SECONDS));
        }
    }

    /// Waits until `time`, or until the run is cancelled.
    async fn wait_until(&self, time: Instant) {
        tokio::select! {
            () = tokio::time::sleep_until(time) => {}
            () = self.scan.cancelled.cancelled() => {}
        }
    }
}

#[cfg(test)]
mod soak;
#[cfg(test)]
mod tests;
