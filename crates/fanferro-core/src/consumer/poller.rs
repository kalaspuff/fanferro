//! Receive loops.

use time::OffsetDateTime;
use tokio::sync::OwnedSemaphorePermit;
use tokio::time::Instant;

use crate::backend::{ReceiveRequest, ReceivedMessage, VisibilityChange};
use crate::events::{Event, EventKind};
use crate::retry::sleep_or_cancel;

use super::settle::{entry_error, unless_given_up};
use super::{EngineInner, PollerSlot};

/// The least time between two receives of a loop that return nothing. A short poll (`wait_time` 0) of an empty
/// queue returns at once, and so may a long poll that something on the way to SQS cuts short.
const EMPTY_RECEIVE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// The longest an extra receive loop waits for messages: when the backlog is gone, its in-flight
/// slots are back after this instead of after a whole `wait_time`.
const EXTRA_WAIT_TIME: std::time::Duration = std::time::Duration::from_secs(1);

/// How long a receive after a failed one waits for messages. Without an answer it is given up 15 s after that: a full
/// long poll that is sent while the network is gone would find out 35 s later that it has long been back.
const PROBE_WAIT_TIME: std::time::Duration = std::time::Duration::from_secs(1);

/// How long at least a consumer of a FIFO queue receives one message at a time after one that holds up others came
/// back. It outlasts a retry's delay by default (5 minutes at most), so that a message that keeps coming back keeps it
/// so.
pub(super) const ONE_BY_ONE: std::time::Duration = std::time::Duration::from_secs(900);

/// How long at most. In between it is as long as the message has been coming back: of many processes, each gets it
/// only now and then, and may see it again long after. Retries further apart cost those behind it a receive each: a few,
/// for which the consumer is not slowed for longer at a time.
pub(super) const ONE_BY_ONE_AT_MOST: std::time::Duration = std::time::Duration::from_secs(3600);

/// One receive loop. Runs until the engine's receive token is cancelled; an `extra` loop (see
/// [`EngineInner::add_poller`]) ends earlier, at its first receive that does not come back full
/// or when no full batch of in-flight slots becomes free within `receive_batch_wait`.
pub(crate) async fn poll_loop(slot: PollerSlot, extra: bool) {
    let inner = slot.inner.clone();
    let wait_time = if extra { inner.settings.wait_time.min(EXTRA_WAIT_TIME) } else { inner.settings.wait_time };
    let mut consecutive_failures: u32 = 0;
    loop {
        inner.trim_permits();
        let batch_size = inner.receive_size();
        // Waiting for a resume, free slots or the rate limiter: the engine does not want messages
        // then, which the receive gap leaves out (extra loops wait briefly, if at all).
        let waiting = (!extra).then(|| inner.not_receiving());
        let permits = if extra {
            if inner.receive_token.is_cancelled() || inner.is_paused() {
                break;
            }
            take_free_batch(&inner, batch_size).await
        } else {
            if inner.receive_token.is_cancelled() || !inner.wait_unpaused().await {
                break;
            }
            acquire_permits(&inner, batch_size).await
        };
        let Some(mut permits) = permits else {
            break;
        };
        if let Some(limiter) = &inner.rate_limiter {
            let wanted = u32::try_from(permits.len()).unwrap_or(10);
            match limiter.acquire_up_to(wanted, &inner.receive_token).await {
                Some(granted) => permits.truncate(granted as usize),
                None => break,
            }
        }
        drop(waiting);
        let requested = permits.len();
        if inner.is_paused() {
            // Paused while waiting for free slots (or for the rate limiter): wait for the resume.
            if let Some(limiter) = &inner.rate_limiter {
                limiter.refund(u32::try_from(requested).unwrap_or(0));
            }
            if extra {
                break;
            }
            continue;
        }
        // A FIFO queue hands out what a receive took whose answer was lost again only to the same attempt.
        let attempt = inner.settings.fifo.then(|| inner.receive_attempt());
        let request = ReceiveRequest {
            queue_url: inner.settings.queue_url.clone(),
            max_messages: u8::try_from(requested).unwrap_or(10),
            wait_time: if consecutive_failures == 0 { wait_time } else { wait_time.min(PROBE_WAIT_TIME) },
            visibility_timeout: Some(inner.settings.visibility_timeout),
            attempt_id: attempt.as_ref().map(|(id, _)| id.clone()),
            repeats: true,
            unanswered: None,
        };
        let Some(receiving) = inner.begin_receive() else {
            if let Some(limiter) = &inner.rate_limiter {
                limiter.refund(u32::try_from(requested).unwrap_or(0));
            }
            break;
        };
        inner.metrics.receive_requests.inc();
        let began = Instant::now();
        let result = tokio::select! {
            () = inner.abort_token.cancelled() => {
                if let Some(limiter) = &inner.rate_limiter {
                    limiter.refund(u32::try_from(requested).unwrap_or(0));
                }
                break;
            }
            result = inner.client.backend().sqs.receive_messages(request) => result,
        };
        drop(receiving);
        if inner.receive_token.is_cancelled() {
            // Receiving stopped while this poll was in flight: hand its messages straight back.
            if let Ok(messages) = result
                && !messages.is_empty()
            {
                release_now(&inner, messages).await;
            }
            break;
        }
        match result {
            Ok(mut messages) => {
                consecutive_failures = 0;
                inner.receive_succeeded();
                if let Some(limiter) = &inner.rate_limiter {
                    limiter.refund(u32::try_from(requested.saturating_sub(messages.len())).unwrap_or(0));
                }
                if messages.is_empty() {
                    inner.metrics.empty_receives.inc();
                    inner.client.events().emit(EventKind::ReceiveEmpty, || {
                        Event::new(EventKind::ReceiveEmpty, "no messages received")
                            .field("queue", inner.settings.queue_name())
                    });
                    if extra {
                        break;
                    }
                    drop(permits);
                    inner.explain_empty_receive().await;
                    let pause = EMPTY_RECEIVE_INTERVAL.saturating_sub(began.elapsed());
                    if !pause.is_zero() && !sleep_or_cancel(pause, &inner.receive_token).await {
                        break;
                    }
                    continue;
                }
                if messages.len() > requested {
                    // Never hold more than we have permits for: hand extras straight back.
                    release_now(&inner, messages.split_off(requested)).await;
                }
                inner.client.events().emit(EventKind::ReceiveSucceeded, || {
                    Event::new(EventKind::ReceiveSucceeded, "messages received")
                        .field("queue", inner.settings.queue_name())
                        .field("count", messages.len())
                });
                if inner.settings.fifo
                    && let Some(window) = one_by_one_for(&messages, batch_size == 1, OffsetDateTime::now_utc())
                {
                    inner.receive_one_by_one(window);
                }
                let full = messages.len() == batch_size;
                permits.truncate(messages.len());
                inner.accept(messages, permits);
                if full {
                    // The queue has more: receive it in parallel while slots are free.
                    inner.add_poller();
                } else if extra {
                    break;
                }
            }
            Err(error) => {
                drop(permits);
                if error.is_retryable() {
                    // For the next receive of any loop: an extra one ends here.
                    inner.failed_attempts.lock().extend(attempt);
                }
                if let Some(limiter) = &inner.rate_limiter {
                    limiter.refund(u32::try_from(requested).unwrap_or(0));
                }
                inner.metrics.receive_errors.inc();
                let delay = inner.settings.receive_backoff.delay(consecutive_failures);
                consecutive_failures = consecutive_failures.saturating_add(1);
                if let Some(failures) = inner.receive_failed(&error) {
                    inner.client.events().emit(EventKind::ReceiveFailed, || {
                        Event::new(EventKind::ReceiveFailed, "receive failed; backing off")
                            .field("queue", inner.settings.queue_name())
                            .field("consecutive_failures", failures)
                            .field("retry_in_seconds", delay.as_secs_f64())
                            .error(&error)
                    });
                }
                // Extra loops leave the backing off to the loops that always run.
                if extra || !sleep_or_cancel(delay, &inner.receive_token).await {
                    break;
                }
            }
        }
    }
    drop(slot);
}

/// In-flight permits for the next receive, one per requested message: waits for a free slot,
/// then up to `receive_batch_wait` until `min_receive_batch` slots are free (so receives stay
/// full instead of asking for whatever single slot just became free), then takes every other
/// free slot up to `batch_size`. Returns `None` once receiving stops.
async fn acquire_permits(inner: &EngineInner, batch_size: usize) -> Option<Vec<OwnedSemaphorePermit>> {
    let settings = &inner.settings;
    let least = settings.min_receive_batch.min(batch_size);
    let first = tokio::select! {
        () = inner.receive_token.cancelled() => return None,
        permit = inner.permits.clone().acquire_owned() => permit.ok()?,
    };
    let mut permits = Vec::with_capacity(batch_size);
    permits.push(first);
    if least > 1 {
        let rest = u32::try_from(least - 1).unwrap_or(u32::MAX);
        tokio::select! {
            () = inner.receive_token.cancelled() => return None,
            more = inner.permits.clone().acquire_many_owned(rest) => {
                if let Ok(mut more) = more {
                    while let Some(permit) = more.split(1) {
                        permits.push(permit);
                    }
                }
            }
            // Slow handlers must not hold back the slots that are free (head-of-line blocking).
            () = tokio::time::sleep(settings.receive_batch_wait) => {}
        }
    }
    while permits.len() < batch_size {
        match inner.permits.clone().try_acquire_owned() {
            Ok(permit) => permits.push(permit),
            Err(_) => break,
        }
    }
    Some(permits)
}

/// A full batch of in-flight permits for an extra receive loop, if one is free within
/// `receive_batch_wait` (the handlers are not keeping up otherwise).
async fn take_free_batch(inner: &EngineInner, batch_size: usize) -> Option<Vec<OwnedSemaphorePermit>> {
    let wanted = u32::try_from(batch_size).unwrap_or(1);
    let mut batch = tokio::select! {
        biased; // free permits are taken also with a `receive_batch_wait` of 0
        () = inner.receive_token.cancelled() => return None,
        batch = inner.permits.clone().acquire_many_owned(wanted) => batch.ok()?,
        () = tokio::time::sleep(inner.settings.receive_batch_wait) => return None,
    };
    let mut permits = Vec::with_capacity(batch_size);
    while let Some(permit) = batch.split(1) {
        permits.push(permit);
    }
    Some(permits)
}

/// Makes messages visible again right away (in batches of ten), or once an aborted long poll of
/// another poller is over.
async fn release_now(inner: &EngineInner, messages: Vec<ReceivedMessage>) {
    let timeout = inner.visibility_floor(std::time::Duration::ZERO);
    for messages in messages.chunks(crate::publish::MAX_BATCH_ENTRIES) {
        let entries = messages
            .iter()
            .map(|message| VisibilityChange { receipt_handle: message.receipt_handle.clone(), timeout })
            .collect();
        let releasing = inner.client.backend().sqs.change_visibility_batch(&inner.settings.queue_url, entries);
        // A stop that aborts the receives waits for them.
        let results = unless_given_up(&inner.abort_token, releasing).await;
        for (index, message) in messages.iter().enumerate() {
            let result = match &results {
                Ok(results) => match results.get(index) {
                    Some(Ok(_)) => Ok(()),
                    Some(Err(entry)) => Err(entry_error("ChangeMessageVisibilityBatch", entry)),
                    None => Err(crate::error::Error::Http("the answer of SQS does not tell of the message".into())),
                },
                Err(error) => Err(error.clone()),
            };
            inner.report_release(&message.message_id, &result);
        }
    }
}

/// How long to receive one message at a time, if one that keeps coming back brought others of its group along, which go
/// back with it (or would have, if the receive had asked for more than one).
pub(super) fn one_by_one_for(
    messages: &[ReceivedMessage],
    one: bool,
    now: OffsetDateTime,
) -> Option<std::time::Duration> {
    let holds_up_others = messages.iter().enumerate().filter(|(index, message)| {
        let group = &message.system.message_group_id;
        message.system.approximate_receive_count > 2
            && (one || messages[index + 1..].iter().any(|later| later.system.message_group_id == *group))
    });
    let windows = holds_up_others.map(|(_, message)| {
        let first = message.system.approximate_first_receive_timestamp;
        let coming_back = first.and_then(|first| (now - first).try_into().ok()).unwrap_or_default();
        ONE_BY_ONE_AT_MOST.min(ONE_BY_ONE.max(coming_back))
    });
    windows.max()
}
