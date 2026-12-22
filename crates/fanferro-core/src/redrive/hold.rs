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
use crate::retry::sleep_or_cancel;

/// Visibility calls in flight at once.
const CONCURRENT_CALLS: usize = 10;

struct Held {
    receipt_handle: String,
    /// When the message becomes visible again unless it is extended.
    visible_at: Instant,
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
        let held = Held {
            receipt_handle: message.receipt_handle.clone(),
            visible_at: Instant::now() + self.visibility_timeout,
        };
        self.messages.lock().insert(message.message_id.clone(), held).is_none()
    }

    /// The receipt handle of a held message's latest receive.
    pub(super) fn receipt_handle(&self, message: &ReceivedMessage) -> String {
        let messages = self.messages.lock();
        messages.get(&message.message_id).map_or(&message.receipt_handle, |held| &held.receipt_handle).clone()
    }

    /// Forgets a message that was deleted.
    pub(super) fn deleted(&self, message_id: &str) {
        self.messages.lock().remove(message_id);
    }

    /// Extends the visibility of the held messages until `stop`; calls in flight are finished first,
    /// so that none reaches SQS after the release and hides a message again.
    pub(super) async fn keep(&self, stop: &CancellationToken) {
        let tick = (self.visibility_timeout / 8).clamp(Duration::from_millis(100), Duration::from_secs(5));
        while sleep_or_cancel(tick, stop).await {
            let now = Instant::now();
            let due =
                self.handles(|held| held.visible_at > now && held.visible_at - now <= self.visibility_timeout / 2);
            // A stuck call must not keep the next round from the other messages.
            let patience = (self.visibility_timeout / 4).max(Duration::from_secs(1));
            self.each_batch(due, |batch| async move {
                if stop.is_cancelled() {
                    return;
                }
                let started = Instant::now();
                let change = self.change_visibility(&batch, self.visibility_timeout);
                let Ok(Ok(results)) = tokio::time::timeout(patience, change).await else { return };
                let mut messages = self.messages.lock();
                for ((id, handle), result) in batch.into_iter().zip(results) {
                    if result.is_ok()
                        && let Some(held) = messages.get_mut(&id)
                        && held.receipt_handle == handle
                    {
                        held.visible_at = started + self.visibility_timeout;
                    }
                }
            })
            .await;
        }
    }

    /// Makes the held messages visible again. Best effort: one whose call fails comes back when its
    /// visibility timeout runs out. A message whose timeout ran out already is left alone: it is
    /// visible, and a standard queue would apply the old receipt handle to a consumer's receive.
    pub(super) async fn release(&self) {
        let now = Instant::now();
        let held = self.handles(|held| held.visible_at > now);
        self.each_batch(held, |batch| async move {
            let _ = self.change_visibility(&batch, Duration::ZERO).await;
        })
        .await;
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
