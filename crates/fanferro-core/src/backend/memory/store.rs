//! Indexed storage for the in-memory broker: a queue's messages and deduplication windows.
//!
//! Every per-message operation the broker performs (send, receive, delete, visibility change)
//! takes logarithmic time or less, however many messages a queue holds, so large test queues
//! stay fast.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::time::Duration;

use time::OffsetDateTime;
use tokio::time::Instant;

use crate::types::MessageAttributes;

/// How long a FIFO deduplication id is remembered.
pub(super) const DEDUP_WINDOW: Duration = Duration::from_secs(300);

/// A message stored in a queue.
#[derive(Debug)]
pub(super) struct StoredMessage {
    pub message_id: String,
    pub body: String,
    pub attributes: MessageAttributes,
    pub md5_of_body: String,
    pub md5_of_attributes: Option<String>,
    pub sent: OffsetDateTime,
    /// When the message becomes visible (delayed or in flight until then).
    pub available_at: Instant,
    pub receive_count: u32,
    pub first_receive: Option<OffsetDateTime>,
    pub receipt_handle: Option<String>,
    /// Receipt handles of earlier receives, which SQS still knows while the message is in the
    /// queue; they go with the message (#212).
    pub earlier_receipts: HashSet<String>,
    /// When the message was received last (the 12 hour visibility limit counts from there).
    pub received_at: Option<Instant>,
    /// Received and not released since (until `available_at`).
    pub in_flight: bool,
    pub group_id: Option<String>,
    pub deduplication_id: Option<String>,
    pub sequence_number: Option<String>,
    pub trace_header: Option<String>,
    pub dead_letter_source: Option<String>,
}

/// The messages of a queue.
///
/// Each message is either visible (in `visible`, by send order: the order receives hand messages
/// out in) or hidden until its `available_at` (in `hidden`: delayed, or in flight). Hidden messages
/// whose time has come are made visible by [`Messages::promote`], which every operation calls
/// first, so that state never depends on how long ago the last operation ran.
#[derive(Debug, Default)]
pub(super) struct Messages {
    by_sequence: BTreeMap<u64, StoredMessage>,
    next_sequence: u64,
    visible: BTreeSet<u64>,
    /// Visible messages that were received before (the only ones a redrive policy can move).
    redelivered: BTreeSet<u64>,
    hidden: BTreeSet<(Instant, u64)>,
    receipts: HashMap<String, u64>,
    ids: HashMap<String, u64>,
    /// In-flight messages per message group.
    groups_in_flight: HashMap<String, usize>,
    in_flight: usize,
    /// How far [`Self::reported_counts`] lags behind.
    count_lag: Duration,
    /// With a lag: when each recent change was made, with the counts from before it, oldest first.
    count_history: VecDeque<(Instant, Counts)>,
}

/// `(visible, in flight, delayed)` message counts.
type Counts = (usize, usize, usize);

impl Messages {
    /// An empty queue whose reported counts lag by `count_lag`.
    pub fn new(count_lag: Duration) -> Self {
        Self { count_lag, ..Self::default() }
    }

    /// Makes [`Self::reported_counts`] say what the counts were `lag` ago (changes made before this
    /// call are not delayed).
    pub fn set_count_lag(&mut self, lag: Duration, now: Instant) {
        // What became visible until now did so before the lag.
        self.promote(now);
        self.count_history.clear();
        self.count_lag = lag;
    }

    /// Keeps the counts from before a change made `now`, if reads of them lag. What became visible until
    /// then is a change of its own.
    fn remember_counts(&mut self, now: Instant) {
        if !self.count_lag.is_zero() {
            self.promote(now);
            self.record_counts(now);
        }
    }

    /// Records that the counts change `at` that time, which is no earlier than the last one recorded.
    fn record_counts(&mut self, at: Instant) {
        if self.count_lag.is_zero() {
            return;
        }
        while self.count_history.front().is_some_and(|(earlier, _)| !self.lags(*earlier, at)) {
            self.count_history.pop_front();
        }
        self.count_history.push_back((at, self.counts()));
    }

    /// Whether the counts reported `now` do not show a change made `at` yet.
    fn lags(&self, at: Instant, now: Instant) -> bool {
        now.duration_since(at) < self.count_lag
    }

    /// The counts `GetQueueAttributes` reports: those from before the oldest change made less than
    /// the lag ago.
    pub fn reported_counts(&self, now: Instant) -> Counts {
        self.count_history
            .iter()
            .find(|(at, _)| self.lags(*at, now))
            .map_or_else(|| self.counts(), |(_, before)| *before)
    }

    /// Makes hidden messages whose time has come visible (in-flight ones are released).
    pub fn promote(&mut self, now: Instant) {
        while let Some(&(at, sequence)) = self.hidden.first() {
            if at > now {
                break;
            }
            self.record_counts(at);
            self.hidden.pop_first();
            if let Some(message) = self.by_sequence.get_mut(&sequence) {
                if message.in_flight {
                    message.in_flight = false;
                    release_group(&mut self.groups_in_flight, &mut self.in_flight, message.group_id.as_deref());
                }
                self.visible.insert(sequence);
                if message.receive_count > 0 {
                    self.redelivered.insert(sequence);
                }
            }
        }
    }

    /// Adds a message (hidden until its `available_at` if that is later than `now`).
    pub fn push(&mut self, message: StoredMessage, now: Instant) {
        self.remember_counts(now);
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        self.ids.insert(message.message_id.clone(), sequence);
        if message.available_at > now {
            self.hidden.insert((message.available_at, sequence));
        } else {
            self.visible.insert(sequence);
            // Moved by a redrive policy with its receive count.
            if message.receive_count > 0 {
                self.redelivered.insert(sequence);
            }
        }
        self.by_sequence.insert(sequence, message);
    }

    /// Removes a message.
    pub fn remove(&mut self, sequence: u64) -> Option<StoredMessage> {
        self.remember_counts(Instant::now());
        let message = self.by_sequence.remove(&sequence)?;
        self.visible.remove(&sequence);
        self.redelivered.remove(&sequence);
        self.hidden.remove(&(message.available_at, sequence));
        if let Some(handle) = &message.receipt_handle {
            self.receipts.remove(handle);
        }
        if self.ids.get(&message.message_id) == Some(&sequence) {
            self.ids.remove(&message.message_id);
        }
        if message.in_flight {
            release_group(&mut self.groups_in_flight, &mut self.in_flight, message.group_id.as_deref());
        }
        Some(message)
    }

    /// Removes every message.
    pub fn clear(&mut self) {
        self.remember_counts(Instant::now());
        *self = Self {
            next_sequence: self.next_sequence,
            count_lag: self.count_lag,
            count_history: std::mem::take(&mut self.count_history),
            ..Self::default()
        };
    }

    /// Every message, in send order.
    pub fn iter(&self) -> impl Iterator<Item = &StoredMessage> {
        self.by_sequence.values()
    }

    /// Visible messages, in send order.
    pub fn visible(&self) -> impl Iterator<Item = (u64, &StoredMessage)> {
        self.visible.iter().filter_map(|sequence| self.by_sequence.get(sequence).map(|message| (*sequence, message)))
    }

    /// Visible messages that were received before, in send order.
    pub fn redelivered(&self) -> impl Iterator<Item = (u64, &StoredMessage)> {
        self.redelivered
            .iter()
            .filter_map(|sequence| self.by_sequence.get(sequence).map(|message| (*sequence, message)))
    }

    /// Whether a message of `group` is in flight.
    pub fn group_in_flight(&self, group: &str) -> bool {
        self.groups_in_flight.contains_key(group)
    }

    /// Receives a visible message at `now`: counts the receive and hides it, in flight until
    /// `until`, with a new receipt handle; the handle it replaces joins `earlier_receipts`.
    pub fn receive(&mut self, sequence: u64, now: Instant, until: Instant) -> Option<&StoredMessage> {
        self.remember_counts(now);
        let message = self.by_sequence.get_mut(&sequence)?;
        self.visible.remove(&sequence);
        self.redelivered.remove(&sequence);
        message.receive_count += 1;
        message.first_receive.get_or_insert_with(OffsetDateTime::now_utc);
        let handle = format!("{}#{}", message.message_id, uuid::Uuid::new_v4());
        message.received_at = Some(now);
        let previous = message.receipt_handle.replace(handle.clone());
        if let Some(previous) = previous {
            self.receipts.remove(&previous);
            message.earlier_receipts.insert(previous);
        }
        self.receipts.insert(handle, sequence);
        if !message.in_flight {
            message.in_flight = true;
            self.in_flight += 1;
            if let Some(group) = &message.group_id {
                *self.groups_in_flight.entry(group.clone()).or_default() += 1;
            }
        }
        message.available_at = until;
        self.hidden.insert((until, sequence));
        Some(message)
    }

    /// The message with the current receipt handle `handle`.
    pub fn by_receipt(&self, handle: &str) -> Option<u64> {
        self.receipts.get(handle).copied()
    }

    /// A message by sequence.
    pub fn get(&self, sequence: u64) -> Option<&StoredMessage> {
        self.by_sequence.get(&sequence)
    }

    /// The message with this message id.
    pub fn by_id(&self, message_id: &str) -> Option<u64> {
        self.ids.get(message_id).copied()
    }

    /// Changes the visibility of a received message: visible again at `now + timeout` (released
    /// right away when `timeout` is zero). A visible message is hidden (in flight) again.
    pub fn change_visibility(&mut self, sequence: u64, now: Instant, timeout: Duration) {
        self.remember_counts(now);
        let Some(message) = self.by_sequence.get_mut(&sequence) else { return };
        self.hidden.remove(&(message.available_at, sequence));
        self.visible.remove(&sequence);
        self.redelivered.remove(&sequence);
        message.available_at = now + timeout;
        if timeout.is_zero() {
            if message.in_flight {
                message.in_flight = false;
                release_group(&mut self.groups_in_flight, &mut self.in_flight, message.group_id.as_deref());
            }
            self.visible.insert(sequence);
            if message.receive_count > 0 {
                self.redelivered.insert(sequence);
            }
        } else {
            if !message.in_flight {
                message.in_flight = true;
                self.in_flight += 1;
                if let Some(group) = &message.group_id {
                    *self.groups_in_flight.entry(group.clone()).or_default() += 1;
                }
            }
            self.hidden.insert((message.available_at, sequence));
        }
    }

    /// When the next hidden message becomes visible.
    pub fn next_change(&self) -> Option<Instant> {
        self.hidden.first().map(|(at, _)| *at)
    }

    /// The message counts as they are.
    pub fn counts(&self) -> Counts {
        (self.visible.len(), self.in_flight, self.hidden.len() - self.in_flight)
    }
}

fn release_group(groups: &mut HashMap<String, usize>, in_flight: &mut usize, group: Option<&str>) {
    *in_flight -= 1;
    if let Some(group) = group
        && let Some(count) = groups.get_mut(group)
    {
        *count -= 1;
        if *count == 0 {
            groups.remove(group);
        }
    }
}

/// Deduplication ids remembered for [`DEDUP_WINDOW`], forgotten in the order they were added.
#[derive(Debug)]
pub(super) struct Dedup<T> {
    entries: HashMap<String, (Instant, T)>,
    order: VecDeque<(Instant, String)>,
}

impl<T> Default for Dedup<T> {
    fn default() -> Self {
        Self { entries: HashMap::new(), order: VecDeque::new() }
    }
}

impl<T> Dedup<T> {
    /// What was remembered for `id` within the window before `now`.
    pub fn get(&mut self, id: &str, now: Instant) -> Option<&T> {
        self.forget_expired(now);
        self.entries.get(id).map(|(_, value)| value)
    }

    /// Remembers `id` from `now` on.
    pub fn insert(&mut self, id: String, now: Instant, value: T) {
        self.forget_expired(now);
        self.order.push_back((now, id.clone()));
        self.entries.insert(id, (now, value));
    }

    fn forget_expired(&mut self, now: Instant) {
        while let Some((at, _)) = self.order.front() {
            if now.duration_since(*at) < DEDUP_WINDOW {
                break;
            }
            if let Some((at, id)) = self.order.pop_front()
                && self.entries.get(&id).is_some_and(|(added, _)| *added == at)
            {
                self.entries.remove(&id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(id: &str, available_at: Instant, group: Option<&str>) -> StoredMessage {
        StoredMessage {
            message_id: id.into(),
            body: id.into(),
            attributes: MessageAttributes::new(),
            md5_of_body: String::new(),
            md5_of_attributes: None,
            sent: OffsetDateTime::UNIX_EPOCH,
            available_at,
            receive_count: 0,
            first_receive: None,
            receipt_handle: None,
            earlier_receipts: HashSet::new(),
            received_at: None,
            in_flight: false,
            group_id: group.map(str::to_string),
            deduplication_id: None,
            sequence_number: None,
            trace_header: None,
            dead_letter_source: None,
        }
    }

    fn visible_ids(messages: &Messages) -> Vec<String> {
        messages.visible().map(|(_, message)| message.message_id.clone()).collect()
    }

    #[tokio::test(start_paused = true)]
    async fn messages_move_between_visible_and_hidden() {
        let now = Instant::now();
        let mut messages = Messages::default();
        messages.push(message("a", now, Some("g")), now);
        messages.push(message("b", now + Duration::from_secs(5), None), now);
        messages.push(message("c", now, None), now);
        assert_eq!(visible_ids(&messages), ["a", "c"]);
        assert_eq!(messages.counts(), (2, 0, 1));

        let a = messages.visible().next().unwrap().0;
        let received = messages.receive(a, now, now + Duration::from_secs(10)).unwrap();
        assert_eq!(received.receive_count, 1);
        assert!(received.earlier_receipts.is_empty());
        let first = received.receipt_handle.clone().unwrap();
        assert!(first.starts_with("a#"));
        assert!(messages.group_in_flight("g"));
        assert_eq!(messages.by_receipt(&first), Some(a));
        assert_eq!(messages.counts(), (1, 1, 1));
        assert_eq!(messages.next_change(), Some(now + Duration::from_secs(5)));

        // The delayed message becomes visible in send order; the in-flight one comes back later.
        messages.promote(now + Duration::from_secs(6));
        assert_eq!(visible_ids(&messages), ["b", "c"]);
        messages.promote(now + Duration::from_secs(10));
        assert_eq!(visible_ids(&messages), ["a", "b", "c"]);
        assert!(!messages.group_in_flight("g"));
        assert_eq!(messages.redelivered().map(|(sequence, _)| sequence).collect::<Vec<_>>(), [a]);

        // A new receive replaces the handle; releasing makes the message visible at once.
        let later = now + Duration::from_secs(10);
        let received = messages.receive(a, later, later + Duration::from_secs(30)).unwrap();
        assert_eq!(received.receive_count, 2);
        assert_eq!(received.earlier_receipts, HashSet::from([first.clone()]));
        let second = received.receipt_handle.clone().unwrap();
        assert_eq!(messages.by_receipt(&first), None);
        messages.change_visibility(a, later, Duration::ZERO);
        assert_eq!(visible_ids(&messages), ["a", "b", "c"]);
        assert_eq!(messages.counts(), (3, 0, 0));

        let removed = messages.remove(a).unwrap();
        assert_eq!(removed.message_id, "a");
        assert_eq!(messages.by_id("a"), None);
        assert_eq!(messages.by_receipt(&second), None);
        assert_eq!(messages.iter().map(|m| m.message_id.as_str()).collect::<Vec<_>>(), ["b", "c"]);
        messages.clear();
        assert_eq!(messages.counts(), (0, 0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn reported_counts_are_those_of_a_lag_ago() {
        let second = Duration::from_secs(1);
        let mut messages = Messages::new(second * 10);
        let start = Instant::now();
        messages.push(message("delayed", start + second * 5, None), start);
        messages.push(message("visible", start, None), start);
        assert_eq!(messages.reported_counts(start), (0, 0, 0));
        // Nothing looks at the queue for a minute: the delay ended at 5 s all the same, not now.
        for (at, counts) in [(9, (0, 0, 0)), (10, (1, 0, 1)), (14, (1, 0, 1)), (15, (2, 0, 0)), (60, (2, 0, 0))] {
            let mut messages = Messages::new(second * 10);
            messages.push(message("delayed", start + second * 5, None), start);
            messages.push(message("visible", start, None), start);
            messages.promote(start + second * at);
            assert_eq!(messages.reported_counts(start + second * at), counts, "after {at} s");
        }
        // A purge shows later too, and changes are in order whichever operation notices them.
        tokio::time::advance(second * 60).await;
        messages.clear();
        let now = Instant::now();
        assert_eq!((messages.counts(), messages.reported_counts(now)), ((0, 0, 0), (2, 0, 0)));
        assert_eq!(messages.reported_counts(now + second * 10), (0, 0, 0));
        messages.push(message("new", now, None), now);
        messages.set_count_lag(Duration::ZERO, now);
        assert_eq!(messages.reported_counts(now), (1, 0, 0));
        assert!(messages.count_history.is_empty());
        // Turning the lag on delays no earlier change, nor one that nothing had noticed yet.
        messages.push(message("due", now + second, None), now);
        messages.set_count_lag(second * 60, now + second * 5);
        assert_eq!(messages.reported_counts(now + second * 5), (2, 0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn dedup_forgets_ids_after_the_window() {
        let start = Instant::now();
        let mut dedup = Dedup::default();
        dedup.insert("a".into(), start, 1);
        dedup.insert("b".into(), start + Duration::from_secs(100), 2);
        assert_eq!(dedup.get("a", start + Duration::from_secs(299)), Some(&1));
        assert_eq!(dedup.get("a", start + DEDUP_WINDOW), None);
        assert_eq!(dedup.get("b", start + DEDUP_WINDOW), Some(&2));
        dedup.insert("a".into(), start + DEDUP_WINDOW, 3);
        assert_eq!(dedup.get("a", start + DEDUP_WINDOW + Duration::from_secs(1)), Some(&3));
        assert_eq!(dedup.get("b", start + Duration::from_secs(400)), None);
    }
}
