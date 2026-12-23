//! Why a queue that has messages hands out none: SQS's limit of messages in flight.
//!
//! SQS allows about 120,000 messages of a queue in flight. Beyond that a short poll of a standard
//! queue fails with `OverLimit`, but a long poll, and any poll of a FIFO queue, returns no messages,
//! exactly as for an empty queue. The queue's counts tell the two apart.

use crate::backend::StringMap;
use crate::client::Client;
use crate::error::{AwsError, AwsErrorKind, Error, Result};

/// What SQS counts in a queue (`ApproximateNumberOfMessages` and `...NotVisible`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct QueueCounts {
    pub(crate) visible: usize,
    pub(crate) in_flight: usize,
    /// How many messages the queue may have in flight.
    limit: usize,
    /// Whether it is a FIFO queue.
    fifo: bool,
}

impl QueueCounts {
    /// The counts in a queue's `attributes`, if it has them.
    fn read(attributes: &StringMap, limit: usize, fifo: bool) -> Option<Self> {
        let count = |name: &str| attributes.get(name)?.parse().ok();
        Some(Self {
            visible: count("ApproximateNumberOfMessages")?,
            in_flight: count("ApproximateNumberOfMessagesNotVisible")?,
            limit,
            fifo,
        })
    }

    /// Whether a receive that returned nothing did so because of the limit: there are messages to
    /// hand out, and as many in flight as SQS allows.
    ///
    /// On a standard queue the limit is approximate, so a tenth less will do. A FIFO queue's is
    /// not, and visible messages may be out of reach below it too, behind others of their group. A
    /// queue well above the limit has a higher one (AWS raises it on request), which nothing tells.
    pub(crate) fn at_limit(&self) -> bool {
        self.near_limit() && (!self.fifo || self.in_flight >= self.limit)
    }

    /// Whether the limit may be why a receive returned nothing: within a tenth of it. Below it, a
    /// FIFO queue leaves open whether it was (the counts are read after the receive, and are
    /// approximate) or the visible messages are behind others of their group.
    pub(crate) fn near_limit(&self) -> bool {
        let tenth = self.limit / 10;
        self.visible > 0 && (self.limit - tenth..=self.limit + tenth.max(10)).contains(&self.in_flight)
    }

    /// The error of a run that ends for it: throttling, like the `OverLimit` a short poll gets, as
    /// trying again once messages were deleted, or are visible again, works.
    pub(crate) fn error(&self) -> Error {
        let message = format!(
            "{}; about {} visible messages were not looked at: try again once consumers have deleted or released some \
             of those in flight",
            self.describe(),
            self.visible
        );
        AwsError::new("sqs", "ReceiveMessage", AwsErrorKind::Throttling, message).into()
    }

    /// What is the matter, in words.
    pub(crate) fn describe(&self) -> String {
        format!(
            "the queue returns no messages because it has about {} messages in flight (received and not deleted yet) \
             and SQS allows about {}",
            self.in_flight, self.limit
        )
    }
}

/// Whether a receive failed because of the limit, as a short poll of a standard queue does.
pub(crate) fn is_over_limit(error: &Error) -> bool {
    error.aws().and_then(|aws| aws.code.as_deref()).is_some_and(|code| code.rsplit('.').next() == Some("OverLimit"))
}

impl Client {
    /// Reads how many messages a queue has (`None` when SQS does not say).
    pub(crate) async fn queue_counts(&self, queue_url: &str) -> Result<Option<QueueCounts>> {
        let attributes = self.backend().sqs.get_queue_attributes(queue_url).await?;
        Ok(QueueCounts::read(&attributes, self.backend().in_flight_limit, queue_url.ends_with(".fifo")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at_limit(visible: usize, in_flight: usize, limit: usize) -> bool {
        QueueCounts { visible, in_flight, limit, fifo: false }.at_limit()
    }

    #[test]
    fn a_queue_near_the_limit_with_messages_left_is_at_the_limit() {
        assert!(at_limit(1, 120_000, 120_000) && at_limit(1, 108_000, 120_000));
        assert!(!at_limit(1, 107_999, 120_000), "far enough from the approximate limit");
        assert!(!at_limit(0, 120_000, 120_000), "nothing is left to receive");
        assert!(at_limit(1, 132_000, 120_000) && !at_limit(1, 132_001, 120_000), "a queue with a higher limit");
        let fifo = |in_flight| QueueCounts { visible: 1, in_flight, limit: 120_000, fifo: true };
        assert!(fifo(120_000).at_limit());
        assert!(!fifo(119_999).at_limit(), "messages behind others of their group are visible too");
        assert!(fifo(108_000).near_limit() && !fifo(107_999).near_limit());
        // The low limits of tests are exact.
        assert!(at_limit(1, 5, 5) && !at_limit(1, 4, 5));
    }

    #[test]
    fn counts_need_both_attributes() {
        let attributes = |names: &[&str]| names.iter().map(|name| ((*name).to_string(), "3".to_string())).collect();
        let both = attributes(&["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"]);
        assert_eq!(
            QueueCounts::read(&both, 9, true),
            Some(QueueCounts { visible: 3, in_flight: 3, limit: 9, fifo: true })
        );
        assert_eq!(QueueCounts::read(&attributes(&["ApproximateNumberOfMessages"]), 9, false), None);
    }
}
