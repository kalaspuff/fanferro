//! Sources that do not answer: S3, or the endpoint of the certificates of SNS signatures.
//!
//! A fetch takes up to a minute until it gives up, and its message a place in flight. When a source is silent, the
//! messages that need it would soon take all places, and those that need nothing of it none.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::sync::futures::OwnedNotified;
use tokio::time::Instant;

use crate::error::{Error, Result};

/// How long a fetch that fails must have taken to count as one without an answer.
const SILENCE: Duration = Duration::from_secs(5);

/// How many of them in a row it takes until a source is not asked for a while.
const IN_A_ROW: u32 = 3;

/// How long it is not asked then: one fetch in this time finds out whether it answers again.
const PAUSE: Duration = Duration::from_secs(15);

/// How long the others wait for the answer to that one, which takes milliseconds from a source that is well again.
const HOPE: Duration = Duration::from_secs(2);

/// How long after its last silence a source is forgotten.
const FORGOTTEN: Duration = Duration::from_secs(600);

/// The sources that were silent, by name.
#[derive(Clone, Debug, Default)]
pub struct Silences(Arc<Mutex<HashMap<String, Silent>>>);

#[derive(Debug)]
struct Silent {
    in_a_row: u32,
    last: Instant,
    next: Instant,
    /// Until when others wait for the one that asks, and what tells them that it has the outcome.
    hope: Option<Instant>,
    told: Arc<Notify>,
}

impl Silences {
    /// The outcome of `fetching` from `source`, which is not begun while the source is not asked, and given up `until`
    /// then: that is no answer either.
    pub(crate) async fn ask<T>(
        &self,
        source: &str,
        until: Option<Instant>,
        fetching: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        while let Some((told, hoped)) = self.admit(source)? {
            // Told since it was admitted to wait, or no answer in that time.
            let _ = tokio::time::timeout_at(until.map_or(hoped, |until| hoped.min(until)), told).await;
            if until.is_some_and(|until| until <= Instant::now()) {
                return Err(out_of_time(source));
            }
        }
        let begun = Instant::now();
        let result = match until {
            Some(until) => match tokio::time::timeout_at(until, fetching).await {
                Ok(result) => result,
                // Too soon to tell.
                Err(_) if begun.elapsed() < SILENCE => return Err(out_of_time(source)),
                Err(_) => Err(out_of_time(source)),
            },
            None => fetching.await,
        };
        let mut silences = self.0.lock();
        let now = Instant::now();
        if result.as_ref().is_err_and(Error::is_retryable) && now - begun >= SILENCE {
            // Who sends a message may name many.
            silences.retain(|_, silent| now - silent.last < FORGOTTEN);
            let silent = silences.entry(source.to_string()).or_insert_with(|| Silent {
                in_a_row: 0,
                last: now,
                next: now,
                hope: None,
                told: Arc::default(),
            });
            silent.in_a_row = silent.in_a_row.saturating_add(1);
            silent.last = now;
            silent.next = silent.next.max(now + PAUSE);
        } else if let Some(silent) = silences.remove(source) {
            silent.told.notify_waiters();
        }
        result
    }

    /// Whether to ask `source` now (`None`), or what to wait for first, and until when. Fails while it is not asked.
    fn admit(&self, source: &str) -> Result<Option<(OwnedNotified, Instant)>> {
        let mut silences = self.0.lock();
        let Some(silent) = silences.get_mut(source).filter(|silent| silent.in_a_row >= IN_A_ROW) else {
            return Ok(None);
        };
        let now = Instant::now();
        if now >= silent.next {
            silent.next = now + PAUSE;
            silent.hope = Some(now + HOPE);
            return Ok(None);
        }
        if let Some(until) = silent.hope.filter(|until| now < *until) {
            return Ok(Some((silent.told.clone().notified_owned(), until)));
        }
        Err(Error::NotAsked(format!(
            "{source} did not answer {} times in a row, and is not asked for the next {:.0} s",
            silent.in_a_row,
            (silent.next - now).as_secs_f64().ceil()
        )))
    }
}

fn out_of_time(source: &str) -> Error {
    Error::Timeout(format!("{source} did not answer before the invocation's time ran out"))
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn silent() -> Result<()> {
        tokio::time::sleep(Duration::from_secs(50)).await;
        Err(Error::Http("operation timed out".into()))
    }

    async fn answers() -> Result<()> {
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_source_is_asked_by_one_at_a_time() {
        let silences = Silences::default();
        for _ in 0..IN_A_ROW {
            silences.ask("bucket", None, silent()).await.unwrap_err();
        }
        let begun = Instant::now();
        for _ in 0..10 {
            let error = silences.ask("bucket", None, silent()).await.unwrap_err();
            assert!(error.is_retryable() && error.to_string().contains("3 times in a row"), "{error}");
        }
        assert_eq!(begun.elapsed(), Duration::ZERO);
        silences.ask("another", None, answers()).await.unwrap();
        // One finds out that it still is, and the others do not wait for it.
        tokio::time::sleep(PAUSE).await;
        let begun = Instant::now();
        let other = async {
            let error = silences.ask("bucket", None, answers()).await.unwrap_err();
            assert!(error.to_string().contains("next 13 s"), "{error}");
            assert_eq!(begun.elapsed(), HOPE);
            silences.ask("bucket", None, answers()).await.unwrap_err();
            assert_eq!(begun.elapsed(), HOPE);
        };
        let (_, ()) = tokio::join!(silences.ask("bucket", None, silent()), other);
        silences.ask("bucket", None, answers()).await.unwrap_err();
        // Its first answer ends it, also for those that came meanwhile.
        tokio::time::sleep(FORGOTTEN).await;
        let slowly = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            answers().await
        };
        let begun = Instant::now();
        let all = tokio::join!(
            silences.ask("bucket", None, slowly),
            silences.ask("bucket", None, answers()),
            silences.ask("bucket", None, answers())
        );
        assert!(all.0.is_ok() && all.1.is_ok() && all.2.is_ok(), "{all:?}");
        assert_eq!(begun.elapsed(), Duration::from_millis(100));
        silences.ask("bucket", None, answers()).await.unwrap();
        assert!(silences.0.lock().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_is_no_silence_however_bad() {
        let silences = Silences::default();
        for _ in 0..10 {
            let refused = async { Err::<(), _>(Error::Http("GET returned HTTP 503".into())) };
            silences.ask("bucket", None, refused).await.unwrap_err();
            let gone = async {
                tokio::time::sleep(Duration::from_secs(50)).await;
                Err::<(), _>(Error::Payload("gone".into()))
            };
            silences.ask("bucket", None, gone).await.unwrap_err();
        }
        silences.ask("bucket", None, silent()).await.unwrap_err();
        silences.ask("bucket", None, silent()).await.unwrap_err();
        silences.ask("bucket", None, answers()).await.unwrap();
        silences.ask("bucket", None, silent()).await.unwrap_err();
        silences.ask("bucket", None, answers()).await.unwrap();
        // One that nobody asks any more is forgotten.
        silences.ask("bucket", None, silent()).await.unwrap_err();
        tokio::time::sleep(FORGOTTEN).await;
        silences.ask("another", None, silent()).await.unwrap_err();
        assert_eq!(silences.0.lock().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_fetch_that_is_given_up_got_no_answer() {
        let silences = Silences::default();
        let begun = Instant::now();
        let after = |seconds| Some(Instant::now() + Duration::from_secs(seconds));
        // Too soon to tell.
        for _ in 0..IN_A_ROW {
            assert!(matches!(silences.ask("bucket", after(4), silent()).await, Err(Error::Timeout(_))));
        }
        for _ in 0..IN_A_ROW {
            assert!(matches!(silences.ask("bucket", after(9), silent()).await, Err(Error::Timeout(_))));
        }
        assert_eq!(begun.elapsed(), Duration::from_secs(39));
        assert!(matches!(silences.ask("bucket", after(9), silent()).await, Err(Error::NotAsked(_))));
        // One that asks with little time left does not make it forgotten.
        tokio::time::sleep(PAUSE).await;
        assert!(matches!(silences.ask("bucket", after(1), silent()).await, Err(Error::Timeout(_))));
        tokio::time::sleep(HOPE).await;
        assert!(matches!(silences.ask("bucket", after(9), silent()).await, Err(Error::NotAsked(_))));
        // Nor does one wait for the answer to another for longer.
        tokio::time::sleep(PAUSE).await;
        let begun = Instant::now();
        let other = async {
            let error = silences.ask("bucket", after(1), answers()).await.unwrap_err();
            assert!(matches!(error, Error::Timeout(_)), "{error}");
            assert_eq!(begun.elapsed(), Duration::from_secs(1));
        };
        let (_, ()) = tokio::join!(silences.ask("bucket", None, silent()), other);
    }
}
