//! The memory broker's SQS queues against a model of SQS: random sends (delayed, FIFO groups,
//! repeated deduplication ids), receives, deletes, visibility changes and clock advances on a
//! standard and a FIFO queue with a redrive policy, and long polls whose clients go away (which
//! take messages until their wait time ends, as SQS's do). What each call answers, which messages
//! a receive hands out (in order, with their receive counts), when it answers, where every
//! message is and the approximate counts after every step must match the model.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use proptest::prelude::*;
use proptest::sample::Index;

use crate::backend::memory::{MemoryBroker, MemoryOptions};
use crate::backend::{Backend, ReceiveRequest, ReceivedMessage, SendRequest, StringMap, VisibilityChange};

/// Receives after which a message moves to the dead-letter queue.
const MAX_RECEIVE_COUNT: u32 = 3;
/// The model's clock counts milliseconds.
const SECOND: u64 = 1000;
/// How long SQS remembers a FIFO deduplication id.
const DEDUP_WINDOW: u64 = 300 * SECOND;

#[derive(Debug, Clone)]
enum Op {
    /// Send a message (`delay` on standard queues, `group` on FIFO ones); with `again`, repeat
    /// the deduplication id (and group) of an earlier message.
    Send {
        delay: u64,
        group: u8,
        again: Option<Index>,
    },
    /// Send up to ten messages in one batch.
    SendBatch {
        count: usize,
        group: u8,
    },
    /// Receive, or wait up to `wait` seconds for messages (a long poll).
    Receive {
        max: u8,
        visibility: u64,
        wait: u64,
    },
    Delete {
        handles: Vec<Index>,
    },
    ChangeVisibility {
        handles: Vec<Index>,
        timeout: u64,
    },
    Advance {
        seconds: u64,
    },
    /// Start a long poll of `wait` seconds and go away after `after` seconds (a poll that can
    /// answer at that moment does: the client's timeout looks at the poll first).
    Abort {
        max: u8,
        visibility: u64,
        wait: u64,
        after: u64,
    },
}

fn any_op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (0..3u64, 0..3u8, proptest::option::weighted(0.2, any::<Index>()))
            .prop_map(|(delay, group, again)| Op::Send { delay, group, again }),
        1 => (1..=10usize, 0..3u8).prop_map(|(count, group)| Op::SendBatch { count, group }),
        4 => (1..=10u8, 0..5u64, prop_oneof![3 => Just(0u64), 1 => 1..7u64])
            .prop_map(|(max, visibility, wait)| Op::Receive { max, visibility, wait }),
        2 => proptest::collection::vec(any::<Index>(), 1..4).prop_map(|handles| Op::Delete { handles }),
        2 => (proptest::collection::vec(any::<Index>(), 1..4), 0..5u64)
            .prop_map(|(handles, timeout)| Op::ChangeVisibility { handles, timeout }),
        3 => prop_oneof![5 => 0..5u64, 1 => Just(120u64)].prop_map(|seconds| Op::Advance { seconds }),
        1 => (1..=10u8, 0..5u64, 1..7u64)
            .prop_flat_map(|(max, visibility, wait)| (Just(max), Just(visibility), Just(wait), 0..wait))
            .prop_map(|(max, visibility, wait, after)| Op::Abort { max, visibility, wait, after }),
    ]
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Where {
    Queue,
    Deleted,
    DeadLetters,
}

#[derive(Debug)]
struct Message {
    id: String,
    group: Option<String>,
    deduplication_id: Option<String>,
    /// When it becomes (or became) visible, in milliseconds since the start.
    visible_at: u64,
    receives: u32,
    /// Receipt handles of its receives, the latest last.
    handles: Vec<String>,
    place: Where,
    /// Its place in the dead-letter queue, which takes messages in the order they move.
    dead_letter_order: usize,
}

impl Message {
    fn in_flight(&self, now: u64) -> bool {
        self.place == Where::Queue && self.receives > 0 && self.visible_at > now
    }
}

/// What SQS does, as simply as it can be said.
#[derive(Debug, Default)]
struct Model {
    fifo: bool,
    now: u64,
    messages: Vec<Message>,
    /// Every receipt handle handed out: (message, handle).
    handles: Vec<(usize, String)>,
    /// FIFO deduplication ids: when they were first sent, and the message they stand for.
    dedup: HashMap<String, (u64, usize)>,
    /// Long polls whose clients went away, oldest first.
    orphans: Vec<Orphan>,
}

#[derive(Debug)]
struct Orphan {
    until: u64,
    max: usize,
    visibility: u64,
}

impl Model {
    /// Moves visible messages that were received `MAX_RECEIVE_COUNT` times to the dead letters.
    fn redrive(&mut self) {
        let now = self.now;
        let mut moved = self.messages.iter().filter(|m| m.place == Where::DeadLetters).count();
        for message in &mut self.messages {
            if message.place == Where::Queue && message.visible_at <= now && message.receives >= MAX_RECEIVE_COUNT {
                message.place = Where::DeadLetters;
                message.dead_letter_order = moved;
                moved += 1;
            }
        }
    }

    /// The messages a receive of at most `max` hands out, in order.
    fn receivable(&self, max: usize) -> Vec<usize> {
        let busy: HashSet<&str> = if self.fifo {
            self.messages.iter().filter(|m| m.in_flight(self.now)).filter_map(|m| m.group.as_deref()).collect()
        } else {
            HashSet::new()
        };
        (0..self.messages.len())
            .filter(|&i| {
                let message = &self.messages[i];
                message.place == Where::Queue
                    && message.visible_at <= self.now
                    && !message.group.as_deref().is_some_and(|group| busy.contains(group))
            })
            .take(max)
            .collect()
    }

    /// Receives at most `max` messages now (moving exhausted ones to the dead letters first).
    fn take(&mut self, max: usize, visibility: u64) -> Vec<usize> {
        self.redrive();
        let taken = self.receivable(max);
        for &index in &taken {
            let message = &mut self.messages[index];
            message.receives += 1;
            message.visible_at = self.now + visibility;
        }
        taken
    }

    /// Long polls whose clients went away take what they can now, oldest first, or end.
    fn serve(&mut self) {
        while let Some(orphan) = self.orphans.first() {
            if self.now >= orphan.until {
                self.orphans.remove(0);
                continue;
            }
            let (max, visibility) = (orphan.max, orphan.visibility);
            let taken = self.take(max, visibility);
            if taken.is_empty() {
                return;
            }
            for index in taken {
                self.messages[index].handles.push(String::new()); // received by nobody
            }
            self.orphans.remove(0);
        }
    }

    /// The next moment after now, until `target` (inclusive, or not with `before`), when a message
    /// becomes visible or an orphaned poll ends.
    fn next_moment(&self, target: u64, before: bool) -> Option<u64> {
        self.messages
            .iter()
            .filter(|m| m.place == Where::Queue)
            .map(|m| m.visible_at)
            .chain(self.orphans.iter().map(|orphan| orphan.until))
            .filter(|at| *at > self.now && if before { *at < target } else { *at <= target })
            .min()
    }

    /// Moves the clock to `target`, serving the orphaned polls whenever a message becomes visible
    /// or one of them ends on the way.
    fn advance_to(&mut self, target: u64) {
        while let Some(moment) = self.next_moment(target, true) {
            self.now = moment;
            self.serve();
        }
        self.now = target;
        self.serve();
    }

    /// A receive that waits until `deadline` at the latest: the messages it receives, at the
    /// first moment it can receive anything, or none.
    fn poll(&mut self, max: usize, visibility: u64, deadline: u64) -> Vec<usize> {
        loop {
            self.serve();
            let taken = self.take(max, visibility);
            if !taken.is_empty() {
                return taken;
            }
            match self.next_moment(deadline, false) {
                Some(moment) => self.now = moment,
                None => return Vec::new(),
            }
        }
    }

    /// The answer to a delete with the handle `handle` of message `index`, and its effect.
    fn delete(&mut self, index: usize, handle: &str) -> bool {
        let fifo = self.fifo;
        let message = &mut self.messages[index];
        if message.place != Where::Queue {
            return true; // gone already: deleting again succeeds
        }
        let current = message.handles.last().map(String::as_str) == Some(handle);
        if current || !fifo {
            message.place = Where::Deleted;
            true
        } else {
            false // a FIFO queue expires the handles of earlier receives
        }
    }

    fn change_visibility(&mut self, index: usize, handle: &str, timeout: u64) -> bool {
        let (fifo, now) = (self.fifo, self.now);
        let message = &mut self.messages[index];
        if message.place != Where::Queue {
            return false;
        }
        let current = message.handles.last().map(String::as_str) == Some(handle);
        if fifo && (!current || !message.in_flight(now)) {
            return false;
        }
        message.visible_at = now + timeout * SECOND;
        true
    }

    /// (visible, in flight, delayed) messages of the queue, and messages of the dead letters.
    fn counts(&self) -> (usize, usize, usize, usize) {
        let in_queue = || self.messages.iter().filter(|m| m.place == Where::Queue);
        let visible = in_queue().filter(|m| m.visible_at <= self.now).count();
        let in_flight = in_queue().filter(|m| m.in_flight(self.now)).count();
        let delayed = in_queue().filter(|m| m.receives == 0 && m.visible_at > self.now).count();
        let dead = self.messages.iter().filter(|m| m.place == Where::DeadLetters).count();
        (visible, in_flight, delayed, dead)
    }
}

struct Queues {
    started: tokio::time::Instant,
    broker: MemoryBroker,
    backend: Backend,
    url: String,
    dead_letters: String,
}

async fn queues(fifo: bool) -> Queues {
    let broker = MemoryBroker::with_options(
        "us-east-1",
        "000000000000",
        MemoryOptions { orphaned_polls: true, ..MemoryOptions::default() },
    );
    let backend = broker.backend();
    let suffix = if fifo { ".fifo" } else { "" };
    let mut attributes = StringMap::new();
    if fifo {
        attributes.insert("FifoQueue".into(), "true".into());
    }
    let none = StringMap::new();
    let dead_letters = backend.sqs.create_queue(&format!("dlq{suffix}"), &attributes, &none).await.unwrap();
    let arn = backend.sqs.get_queue_attributes(&dead_letters).await.unwrap()["QueueArn"].clone();
    attributes.insert(
        "RedrivePolicy".into(),
        serde_json::json!({ "deadLetterTargetArn": arn, "maxReceiveCount": MAX_RECEIVE_COUNT }).to_string(),
    );
    let url = backend.sqs.create_queue(&format!("q{suffix}"), &attributes, &none).await.unwrap();
    Queues { started: tokio::time::Instant::now(), broker, backend, url, dead_letters }
}

fn count(attributes: &StringMap, name: &str) -> usize {
    attributes[name].parse().unwrap()
}

impl Queues {
    async fn counts(&self) -> (usize, usize, usize, usize) {
        let queue = self.backend.sqs.get_queue_attributes(&self.url).await.unwrap();
        let dead = self.backend.sqs.get_queue_attributes(&self.dead_letters).await.unwrap();
        (
            count(&queue, "ApproximateNumberOfMessages"),
            count(&queue, "ApproximateNumberOfMessagesNotVisible"),
            count(&queue, "ApproximateNumberOfMessagesDelayed"),
            count(&dead, "ApproximateNumberOfMessages")
                + count(&dead, "ApproximateNumberOfMessagesNotVisible")
                + count(&dead, "ApproximateNumberOfMessagesDelayed"),
        )
    }
}

/// Sends one message (a new one, or a repeated deduplication id) and checks the answer.
async fn send(
    queues: &Queues,
    model: &mut Model,
    request: SendRequest,
) -> std::result::Result<(), proptest::test_runner::TestCaseError> {
    let output = queues.backend.sqs.send_message(&queues.url, request.clone()).await;
    check_sent(model, request, output.map(|output| output.message_id).map_err(|err| err.to_string()))
}

fn check_sent(
    model: &mut Model,
    request: SendRequest,
    answer: std::result::Result<String, String>,
) -> std::result::Result<(), proptest::test_runner::TestCaseError> {
    let id = answer.map_err(|err| TestCaseError::fail(format!("send refused: {err}")))?;
    let now = model.now;
    if let Some(deduplication_id) = &request.deduplication_id
        && let Some(&(sent, index)) = model.dedup.get(deduplication_id)
        && now - sent < DEDUP_WINDOW
    {
        prop_assert_eq!(&id, &model.messages[index].id, "a repeated deduplication id answers the first message's id");
        return Ok(());
    }
    if let Some(deduplication_id) = &request.deduplication_id {
        model.dedup.insert(deduplication_id.clone(), (now, model.messages.len()));
    }
    prop_assert!(model.messages.iter().all(|message| message.id != id), "a new message gets a new id");
    model.messages.push(Message {
        id,
        group: request.group_id,
        deduplication_id: request.deduplication_id,
        visible_at: now + request.delay.map_or(0, |delay| delay.as_secs() * SECOND),
        receives: 0,
        handles: Vec::new(),
        place: Where::Queue,
        dead_letter_order: 0,
    });
    Ok(())
}

fn request(model: &Model, delay: u64, group: u8, again: Option<&Index>) -> SendRequest {
    let n = model.messages.len();
    let mut request = SendRequest { body: format!("message {n}"), ..SendRequest::default() };
    if !model.fifo {
        request.delay = Some(Duration::from_secs(delay));
        return request;
    }
    // Repeat the deduplication id (and group) of an earlier message, or a new id.
    let earlier = again.filter(|_| n > 0).map(|index| &model.messages[index.index(n)]);
    match earlier {
        Some(message) => {
            request.group_id.clone_from(&message.group);
            request.deduplication_id.clone_from(&message.deduplication_id);
        }
        None => {
            request.group_id = Some(format!("g{group}"));
            request.deduplication_id = Some(format!("d{n}-{}", model.dedup.len()));
        }
    }
    request
}

async fn step(
    queues: &Queues,
    model: &mut Model,
    op: &Op,
) -> std::result::Result<(), proptest::test_runner::TestCaseError> {
    let sqs = &queues.backend.sqs;
    match op {
        Op::Send { delay, group, again } => {
            let request = request(model, *delay, *group, again.as_ref());
            send(queues, model, request).await?;
        }
        Op::SendBatch { count, group } => {
            let mut requests = Vec::new();
            for _ in 0..*count {
                // Distinct deduplication ids: count the messages of the batch so far.
                let mut request = request(model, 0, *group, None);
                request.body = format!("{} of a batch {}", request.body, requests.len());
                if let Some(id) = &mut request.deduplication_id {
                    id.push_str(&format!("-{}", requests.len()));
                }
                requests.push(request);
            }
            let outputs = sqs.send_message_batch(&queues.url, requests.clone()).await.unwrap();
            prop_assert_eq!(outputs.len(), requests.len());
            for (request, output) in requests.into_iter().zip(outputs) {
                let answer = output.map(|output| output.message_id).map_err(|err| format!("{err:?}"));
                check_sent(model, request, answer)?;
                model.serve(); // after each message, which the orphaned polls may take
            }
        }
        Op::Receive { max, visibility, wait } => {
            let deadline = model.now + wait * SECOND;
            let expected = model.poll(usize::from(*max), visibility * SECOND, deadline);
            if expected.is_empty() {
                model.advance_to(deadline);
            }
            let received = sqs.receive_messages(receive(&queues.url, *max, *visibility, *wait)).await.unwrap();
            check_received(queues, model, &expected, received)?;
        }
        Op::Abort { max, visibility, wait, after } => {
            let (gone, until) = (model.now + after * SECOND, model.now + wait * SECOND);
            let expected = model.poll(usize::from(*max), visibility * SECOND, gone);
            let poll = sqs.receive_messages(receive(&queues.url, *max, *visibility, *wait));
            let answer = tokio::time::timeout(Duration::from_secs(*after), poll).await;
            if let Ok(received) = answer {
                check_received(queues, model, &expected, received.unwrap())?;
            } else {
                prop_assert!(expected.is_empty(), "the poll should have answered before its client went away");
                model.advance_to(gone);
                model.orphans.push(Orphan { until, max: usize::from(*max), visibility: visibility * SECOND });
                model.serve();
                prop_assert_eq!(queues.started.elapsed(), Duration::from_millis(model.now));
            }
        }
        Op::Delete { handles } => {
            if model.handles.is_empty() {
                return Ok(());
            }
            let chosen: Vec<(usize, String)> =
                handles.iter().map(|index| model.handles[index.index(model.handles.len())].clone()).collect();
            let results = sqs
                .delete_message_batch(&queues.url, chosen.iter().map(|(_, handle)| handle.clone()).collect())
                .await
                .unwrap();
            for ((index, handle), result) in chosen.iter().zip(results) {
                let expected = model.delete(*index, handle);
                prop_assert_eq!(result.is_ok(), expected, "delete of message {} answered {:?}", index, result);
            }
        }
        Op::ChangeVisibility { handles, timeout } => {
            if model.handles.is_empty() {
                return Ok(());
            }
            // SQS refuses a batch with the same receipt handle twice.
            let mut chosen: Vec<(usize, String)> = Vec::new();
            for index in handles {
                let entry = model.handles[index.index(model.handles.len())].clone();
                if !chosen.contains(&entry) {
                    chosen.push(entry);
                }
            }
            let entries = chosen
                .iter()
                .map(|(_, handle)| VisibilityChange {
                    receipt_handle: handle.clone(),
                    timeout: Duration::from_secs(*timeout),
                })
                .collect();
            let results = sqs.change_visibility_batch(&queues.url, entries).await.unwrap();
            for ((index, handle), result) in chosen.iter().zip(results) {
                let expected = model.change_visibility(*index, handle, *timeout);
                prop_assert_eq!(
                    result.is_ok(),
                    expected,
                    "visibility change of message {} answered {:?}",
                    index,
                    result
                );
            }
        }
        Op::Advance { seconds } => {
            tokio::time::advance(Duration::from_secs(*seconds)).await;
            model.advance_to(model.now + seconds * SECOND);
        }
    }
    // Every call catches the orphaned polls up (the counts below too).
    model.serve();
    Ok(())
}

fn receive(url: &str, max: u8, visibility: u64, wait: u64) -> ReceiveRequest {
    ReceiveRequest {
        queue_url: url.to_string(),
        max_messages: max,
        wait_time: Duration::from_secs(wait),
        visibility_timeout: Some(Duration::from_secs(visibility)),
        attempt_id: None,
        repeats: false,
        unanswered: None,
    }
}

/// Checks that a receive answered when the model says, with the messages it says.
fn check_received(
    queues: &Queues,
    model: &mut Model,
    expected: &[usize],
    received: Vec<ReceivedMessage>,
) -> std::result::Result<(), proptest::test_runner::TestCaseError> {
    prop_assert_eq!(
        queues.started.elapsed(),
        Duration::from_millis(model.now),
        "the receive answered then, with {:?}; the model expected {:?} of {:?}",
        received.iter().map(|m| (&m.body, m.system.approximate_receive_count)).collect::<Vec<_>>(),
        expected,
        model
            .messages
            .iter()
            .enumerate()
            .filter(|(_, m)| m.place == Where::Queue)
            .map(|(i, m)| (i, m.group.clone(), m.visible_at, m.receives))
            .collect::<Vec<_>>()
    );
    let ids: Vec<&str> = received.iter().map(|message| message.message_id.as_str()).collect();
    let expected_ids: Vec<&str> = expected.iter().map(|&i| model.messages[i].id.as_str()).collect();
    prop_assert_eq!(ids, expected_ids, "a receive hands out these messages, in this order");
    for (&index, message) in expected.iter().zip(received) {
        let stored = &mut model.messages[index];
        stored.handles.push(message.receipt_handle.clone());
        prop_assert_eq!(
            message.system.approximate_receive_count,
            stored.receives,
            "message {} at {}: {:?}",
            index,
            model.now,
            stored
        );
        prop_assert_eq!(message.system.message_group_id.as_ref(), stored.group.as_ref());
        model.handles.push((index, message.receipt_handle));
    }
    Ok(())
}

/// Runs `ops`, checking the counts and messages after those steps marked so (calls that catch
/// orphaned polls up: unchecked steps leave them to the next call, which must come to the same).
fn run(fifo: bool, ops: &[(Op, bool)]) -> std::result::Result<(), proptest::test_runner::TestCaseError> {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
    runtime.block_on(async {
        let queues = queues(fifo).await;
        let mut model = Model { fifo, ..Model::default() };
        for (n, (op, check)) in ops.iter().enumerate() {
            step(&queues, &mut model, op).await?;
            if !check && n + 1 < ops.len() {
                continue;
            }
            let counts = queues.counts().await;
            prop_assert_eq!(counts, model.counts(), "(visible, in flight, delayed, dead letters) after step {}", n);
            // Every message is where the model says, with its receive count, in send order.
            for (url, place) in [(&queues.url, Where::Queue), (&queues.dead_letters, Where::DeadLetters)] {
                let stored: Vec<(String, u32)> = queues
                    .broker
                    .queue_messages(url)
                    .unwrap()
                    .into_iter()
                    .map(|message| (message.message_id, message.receive_count))
                    .collect();
                let mut in_place: Vec<&Message> = model.messages.iter().filter(|m| m.place == place).collect();
                in_place.sort_by_key(|message| message.dead_letter_order); // stable: send order in the queue
                let expected: Vec<(String, u32)> =
                    in_place.into_iter().map(|message| (message.id.clone(), message.receives)).collect();
                prop_assert_eq!(stored, expected, "messages in {:?} after step {}", place, n);
            }
        }
        Ok(())
    })
}

proptest! {
    #[test]
    fn a_standard_queue_behaves_like_the_model(ops in proptest::collection::vec((any_op(), any::<bool>()), 1..80)) {
        run(false, &ops)?;
    }

    #[test]
    fn a_fifo_queue_behaves_like_the_model(ops in proptest::collection::vec((any_op(), any::<bool>()), 1..80)) {
        run(true, &ops)?;
    }
}
