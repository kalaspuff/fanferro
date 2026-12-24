//! The messages a redrive or a delete received and has not deleted.
//!
//! They stay hidden until the run ends: a message made visible at once would be received again at
//! once, and the run would spend its receives on it. The visibility timeout is short and extended
//! while the run goes on, so that messages of a process that dies come back soon; when the run ends,
//! however it ends, [`Hold::release`] makes what is left visible again.

use std::collections::HashMap;
use std::time::Duration;

use futures::StreamExt as _;
use parking_lot::Mutex;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::BATCH;
use crate::backend::{ReceivedMessage, VisibilityChange};
use crate::client::Client;
use crate::consumer::settle::may_have_applied;
use crate::error::AwsErrorKind;
use crate::publish::entry_error;
use crate::retry::{Backoff, sleep_or_cancel};

/// Visibility calls in flight at once.
const CONCURRENT_CALLS: usize = 10;
/// How many held messages the visibility timeout grows with by a second. Extending every message in
/// half of it then takes no more than 50 calls a second, which leaves room for slow calls and stays
/// below the 300 a second of a FIFO queue.
pub(super) const HELD_PER_SECOND: usize = 250;
/// Times a throttled release is tried.
const RELEASE_ATTEMPTS: u32 = 8;

struct Held {
    receipt_handle: String,
    /// The visibility timeout it was last given.
    timeout: Duration,
    /// When the message becomes visible again unless it is extended.
    visible_at: Instant,
    /// When it becomes visible again at the latest: after `visible_at` when an extension may have been
    /// applied though its answer was lost.
    hidden_until: Instant,
}

/// Messages held hidden, by SQS message id.
pub(super) struct Hold {
    client: Client,
    queue_url: String,
    visibility_timeout: Duration,
    messages: Mutex<HashMap<String, Held>>,
}

impl Hold {
    pub(super) fn new(client: &Client, queue_url: &str, visibility_timeout: Duration) -> Self {
        Self {
            client: client.clone(),
            queue_url: queue_url.to_owned(),
            visibility_timeout,
            messages: Mutex::new(HashMap::new()),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.messages.lock().len()
    }

    /// Holds a message just received; `false` when the run holds it already (it came back because an
    /// extension failed, or as a duplicate delivery).
    pub(super) fn take(&self, message: &ReceivedMessage) -> bool {
        let visible_at = Instant::now() + self.visibility_timeout;
        let held = Held {
            receipt_handle: message.receipt_handle.clone(),
            timeout: self.visibility_timeout,
            visible_at,
            hidden_until: visible_at,
        };
        self.messages.lock().insert(message.message_id.clone(), held).is_none()
    }

    /// The receipt handle of a held message's latest receive.
    pub(super) fn receipt_handle(&self, message: &ReceivedMessage) -> String {
        let messages = self.messages.lock();
        messages.get(&message.message_id).map_or(&message.receipt_handle, |held| &held.receipt_handle).clone()
    }

    /// Whether a message is hidden from others for sure: another run may have it, and have moved it, once its
    /// visibility timeout ran out because extensions failed.
    pub(super) fn is_ours(&self, message: &ReceivedMessage) -> bool {
        self.messages.lock().get(&message.message_id).is_some_and(|held| held.visible_at > Instant::now())
    }

    /// Forgets a message that was deleted, or released.
    pub(super) fn forget(&self, message_id: &str) {
        self.messages.lock().remove(message_id);
    }

    /// Extends the visibility of the held messages until `stop`; calls in flight are finished first,
    /// so that none reaches SQS after the release and hides a message again.
    pub(super) async fn keep(&self, stop: &CancellationToken) {
        let tick = (self.visibility_timeout / 8).clamp(Duration::from_millis(100), Duration::from_secs(5));
        while sleep_or_cancel(tick, stop).await {
            let now = Instant::now();
            let due = self.handles(|held| held.visible_at > now && held.visible_at - now <= held.timeout / 2);
            let timeout = self.timeout();
            // A stuck call must not keep the next round from the other messages.
            let patience = (self.visibility_timeout / 4).max(Duration::from_secs(1));
            self.each_batch(due, |batch| async move {
                if stop.is_cancelled() {
                    return;
                }
                let started = Instant::now();
                let change = self.change_visibility(&batch, timeout);
                // `None`: SQS did not say whether it applied the change.
                let extended: Vec<Option<bool>> = match tokio::time::timeout(patience, change).await {
                    Ok(Ok(results)) => results.into_iter().map(|result| Some(result.is_ok())).collect(),
                    // Refused, or throttled: nothing was applied.
                    Ok(Err(error)) if !error.is_retryable() || !may_have_applied(&error) => return,
                    Ok(Err(_)) | Err(_) => vec![None; batch.len()],
                };
                let now = Instant::now();
                let mut messages = self.messages.lock();
                for ((id, handle), extended) in batch.into_iter().zip(extended) {
                    let Some(held) = messages.get_mut(&id).filter(|held| held.receipt_handle == handle) else {
                        continue;
                    };
                    match extended {
                        Some(true) => {
                            held.hidden_until = held.hidden_until.max(started + timeout);
                            // An answer after that may have come too late: it hides a message from another run
                            // that has received it meanwhile, too.
                            if now < held.visible_at {
                                held.timeout = timeout;
                                held.visible_at = started + timeout;
                            }
                        }
                        Some(false) => {}
                        None => held.hidden_until = held.hidden_until.max(now + timeout),
                    }
                }
            })
            .await;
        }
    }

    /// Makes the held messages visible again and returns how many may still be hidden: those whose call
    /// failed, which come back when their visibility timeout runs out. A throttled call is tried
    /// again; one that may have been applied is not, as the message could be another consumer's by
    /// then, and a standard queue takes earlier receipt handles. For the same reason a message whose
    /// timeout ran out is left alone: it is visible, unless an extension whose answer was lost was
    /// applied, for which it is counted.
    pub(super) async fn release(&self) -> usize {
        let backoff = Backoff::new(Duration::from_millis(200), Duration::from_secs(5));
        let mut attempt = 0;
        let mut waiting = self.handles(|_| true);
        loop {
            attempt += 1;
            let throttled = Mutex::new(Vec::new());
            self.each_batch(waiting, |batch| self.release_batch(batch, &throttled)).await;
            waiting = throttled.into_inner();
            if waiting.is_empty() || attempt >= RELEASE_ATTEMPTS {
                break;
            }
            tokio::time::sleep(backoff.delay(attempt)).await;
        }
        let now = Instant::now();
        self.messages.lock().values().filter(|held| held.hidden_until > now).count()
    }

    /// Releases the messages of a batch that are still held; those that were throttled go to `throttled`.
    async fn release_batch(&self, mut batch: Vec<(String, String)>, throttled: &Mutex<Vec<(String, String)>>) {
        {
            let (now, messages) = (Instant::now(), self.messages.lock());
            batch.retain(|(id, _)| messages.get(id).is_some_and(|held| held.visible_at > now));
        }
        if batch.is_empty() {
            return;
        }
        let results = match self.change_visibility(&batch, Duration::ZERO).await {
            Ok(results) => results
                .into_iter()
                .map(|result| result.map_err(|e| entry_error("sqs", "ChangeMessageVisibilityBatch", &e)))
                .collect(),
            Err(error) => vec![Err(error); batch.len()],
        };
        for (message, result) in batch.into_iter().zip(results) {
            match result {
                Ok(()) => self.forget(&message.0),
                // It is visible, or gone.
                Err(error) if error.aws().is_some_and(|e| e.kind == AwsErrorKind::ReceiptHandleInvalid) => {
                    self.forget(&message.0);
                }
                Err(error) if error.is_retryable() && !may_have_applied(&error) => throttled.lock().push(message),
                Err(_) => {}
            }
        }
    }

    /// The visibility timeout extensions give, by the number of messages held.
    pub(super) fn timeout(&self) -> Duration {
        self.visibility_timeout.max(Duration::from_secs((self.len() / HELD_PER_SECOND) as u64))
    }

    fn handles(&self, wanted: impl Fn(&Held) -> bool) -> Vec<(String, String)> {
        let messages = self.messages.lock();
        messages
            .iter()
            .filter(|(_, held)| wanted(held))
            .map(|(id, held)| (id.clone(), held.receipt_handle.clone()))
            .collect()
    }

    async fn each_batch<F: Future<Output = ()>>(
        &self,
        handles: Vec<(String, String)>,
        call: impl Fn(Vec<(String, String)>) -> F,
    ) {
        let batches: Vec<_> = handles.chunks(BATCH).map(<[_]>::to_vec).collect();
        futures::stream::iter(batches.into_iter().map(call)).buffer_unordered(CONCURRENT_CALLS).collect::<()>().await;
    }

    async fn change_visibility(
        &self,
        batch: &[(String, String)],
        timeout: Duration,
    ) -> crate::error::Result<crate::backend::BatchResult<()>> {
        let entries = batch.iter().map(|(_, handle)| VisibilityChange { receipt_handle: handle.clone(), timeout });
        self.client.backend().sqs.change_visibility_batch(&self.queue_url, entries.collect()).await
    }
}
