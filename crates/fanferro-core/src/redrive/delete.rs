//! Deleting the messages of a queue that a filter takes ([`Client::delete_messages`]).

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::{BATCH, MessageFilter, NotMoved, Scan, refused, validate_limit, validate_receive};
use crate::backend::ReceivedMessage;
use crate::client::Client;
use crate::error::Result;

/// Options of [`Client::delete_messages`].
#[derive(Clone, Debug)]
pub struct DeleteOptions {
    /// Which messages to delete. A filter without a condition is refused: use
    /// [`Client::purge_queue`] to delete every message.
    pub filter: MessageFilter,
    /// How many messages to delete at most (`None`: every message the filter takes).
    pub limit: Option<usize>,
    /// Only count what would be deleted.
    pub dry_run: bool,
    /// How long received messages stay hidden unless the delete extends it, which it does while it
    /// runs. The messages that are not deleted are made visible again at the end.
    pub visibility_timeout: Duration,
    /// Long polling wait time of each receive.
    pub wait_time: Duration,
}

impl DeleteOptions {
    /// The defaults, for the messages `filter` takes.
    pub fn new(filter: MessageFilter) -> Self {
        Self {
            filter,
            limit: None,
            dry_run: false,
            visibility_timeout: Duration::from_secs(60),
            wait_time: Duration::from_secs(1),
        }
    }
}

/// What [`Client::delete_messages`] did.
#[derive(Clone, Debug, Default)]
pub struct DeleteReport {
    /// How many messages the filter took, by message type (empty for messages without one): those
    /// deleted and those that could not be, or, in a dry run, those that would be deleted. A dry run of
    /// a FIFO queue sees the front of each group only ([`Self::unreached`]): a real run deletes what is
    /// in front, and may then find more.
    pub matched: BTreeMap<String, usize>,
    /// How many messages were deleted.
    pub deleted: usize,
    /// How many messages the filter did not take: they stay in the queue as they were.
    pub skipped: usize,
    /// Messages that could not be deleted: they stay in the queue.
    pub not_deleted: Vec<NotMoved>,
    /// About how many messages could not be received because an earlier message of their FIFO group
    /// was held, or because the queue had as many messages in flight as SQS allows (`None` when that
    /// is not known). Whether the filter takes them is not known. An estimate, as
    /// [`RedriveReport::unreached`](super::RedriveReport::unreached) says.
    pub unreached: Option<usize>,
    /// How many of the messages that stay may still be hidden, because making them visible failed: they
    /// come back when their visibility timeout runs out.
    pub unreleased: usize,
    /// The error that stopped the run before the end of the queue, if one did.
    pub error: Option<crate::error::Error>,
}

impl Client {
    /// Deletes the messages of a queue that `options.filter` takes and leaves the others.
    ///
    /// Runs until the queue has no visible messages left or `options.limit` messages matched. What
    /// ends it early is in [`DeleteReport::error`], as for [`Client::redrive`]; dropping the future
    /// stops it the same way too. The payloads of offloaded messages stay in S3, as when a consumer
    /// acks a message: other queues may hold copies that point to them.
    pub fn delete_messages(
        &self,
        queue_url: &str,
        options: &DeleteOptions,
    ) -> impl Future<Output = Result<DeleteReport>> + Send + use<> {
        let cancelled = self.inner.background_stop.lock().child_token();
        let (client, url, options) = (self.clone(), queue_url.to_owned(), options.clone());
        async move { client.start_delete(&url, &options, cancelled).await }
    }

    async fn start_delete(
        &self,
        queue_url: &str,
        options: &DeleteOptions,
        cancelled: CancellationToken,
    ) -> Result<DeleteReport> {
        options.filter.validate()?;
        validate_limit(options.limit)?;
        validate_receive(options.visibility_timeout, options.wait_time)?;
        self.check_no_redrive_policy(queue_url).await?;
        let (client, url, options) = (self.clone(), queue_url.to_owned(), options.clone());
        self.detached(queue_url, options.visibility_timeout, cancelled, move |hold, cancelled| async move {
            let mut scan = Scan::new(&client, &url, &hold, cancelled, options.visibility_timeout, options.wait_time);
            let mut report = DeleteReport::default();
            report.error = run(&mut scan, &options, &mut report).await.err();
            report.unreached = scan.unreached;
            report
        })
        .await
        .map(|(report, unreleased)| DeleteReport { unreleased, ..report })
    }
}

async fn run(scan: &mut Scan<'_>, options: &DeleteOptions, report: &mut DeleteReport) -> Result<()> {
    let mut left = options.limit.unwrap_or(usize::MAX);
    loop {
        let mut received = VecDeque::from(scan.next(BATCH).await?);
        if received.is_empty() {
            return Ok(());
        }
        let mut matched: Vec<ReceivedMessage> = Vec::with_capacity(received.len());
        while matched.len() < left
            && let Some(message) = received.pop_front()
        {
            match options.filter.matches(&message) {
                Some(message_type) => {
                    *report.matched.entry(message_type).or_default() += 1;
                    matched.push(message);
                }
                None => report.skipped += 1,
            }
        }
        left -= matched.len();
        if !options.dry_run && !matched.is_empty() {
            let results = scan.delete(&matched).await;
            let refusal = refused(&results);
            for (message, result) in matched.into_iter().zip(results) {
                match result {
                    Ok(()) => report.deleted += 1,
                    Err(error) => report.not_deleted.push(NotMoved {
                        sqs_message_id: message.message_id,
                        destination: None,
                        error,
                    }),
                }
            }
            if let Some(error) = refusal {
                return Err(error);
            }
        }
        if left == 0 {
            return Ok(());
        }
    }
}
