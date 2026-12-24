//! Failures that go on are reported once a minute, not each time.

use std::time::Duration;

use tokio::time::Instant;

use crate::error::Error;

/// How often the same failure of a consumer is reported with an event.
pub(super) const REPORT_INTERVAL: Duration = Duration::from_secs(60);

/// The most kinds of failures reported within one [`REPORT_INTERVAL`].
const MAX_KINDS: usize = 8;

/// The failures reported lately. During an outage each receive loop and each heartbeat fails again and again,
/// all with the same error: one event says it, and one a minute that it goes on.
#[derive(Debug, Default)]
pub(super) struct Reports(Vec<(&'static str, Option<String>, Instant)>);

impl Reports {
    /// Whether to report `error` now: none of its kind (and AWS error code) was within the last minute.
    pub fn due(&mut self, error: &Error) -> bool {
        self.0.retain(|(_, _, at)| at.elapsed() < REPORT_INTERVAL);
        let kind = error.category();
        let code = error.aws().and_then(|aws| aws.code.as_deref());
        if self.0.len() >= MAX_KINDS || self.0.iter().any(|(k, c, _)| *k == kind && c.as_deref() == code) {
            return false;
        }
        self.0.push((kind, code.map(str::to_string), Instant::now()));
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{AwsError, AwsErrorKind};

    fn failed(kind: AwsErrorKind, code: &str) -> Error {
        AwsError::new("sqs", "ReceiveMessage", kind, "failed").with_code(code.to_string()).into()
    }

    #[tokio::test(start_paused = true)]
    async fn the_same_failure_is_due_once_a_minute_and_another_one_at_once() {
        let mut reports = Reports::default();
        let gone = Error::Timeout("no answer".into());
        assert!(reports.due(&gone));
        assert!(!reports.due(&Error::Timeout("still none".into())));
        assert!(reports.due(&failed(AwsErrorKind::Transient, "InternalError")));
        assert!(reports.due(&failed(AwsErrorKind::Transient, "ServiceUnavailable")));
        // Two that take turns are due once each.
        assert!(!reports.due(&gone));
        assert!(!reports.due(&failed(AwsErrorKind::Transient, "InternalError")));
        tokio::time::advance(REPORT_INTERVAL).await;
        assert!(reports.due(&gone));
        assert!(!reports.due(&gone));
    }

    #[tokio::test(start_paused = true)]
    async fn failures_with_a_code_each_do_not_get_a_report_each() {
        let mut reports = Reports::default();
        let due = (0..100).filter(|n| reports.due(&failed(AwsErrorKind::Service, &n.to_string()))).count();
        assert_eq!(due, MAX_KINDS);
    }
}
