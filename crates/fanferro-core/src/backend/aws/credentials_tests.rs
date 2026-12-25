use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::time::{advance, sleep};

use super::*;
use crate::events::Level;

const SECOND: Duration = Duration::from_secs(1);
const MINUTE: Duration = Duration::from_secs(60);

thread_local! {
    /// The host's clock runs with Tokio's paused one, plus what a test adds (a clock set anew, or a
    /// process that was frozen).
    static STARTED: Cell<Option<Instant>> = const { Cell::new(None) };
    static AHEAD: Cell<Duration> = const { Cell::new(Duration::ZERO) };
}

fn clock() -> SystemTime {
    let started = STARTED.get().unwrap_or_else(|| {
        STARTED.set(Some(Instant::now()));
        Instant::now()
    });
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000) + started.elapsed() + AHEAD.get()
}

/// What the source does with its next loads.
#[derive(Clone, Copy, Debug)]
enum Does {
    /// New credentials, valid for so long, after so long.
    Gives(Duration, Duration),
    /// The credentials it gave last.
    Repeats(Duration),
    Outlasting(Duration),
    /// Credentials that expired a minute ago.
    Expired,
    Unlimited,
    UnlimitedAgain,
    Fails,
    Refuses,
    Hangs,
    Panics,
}

#[derive(Debug)]
struct Script {
    does: Mutex<Does>,
    loads: AtomicUsize,
    given: AtomicUsize,
    running: AtomicUsize,
}

#[derive(Clone, Debug)]
struct Fake(Arc<Script>);

impl Fake {
    fn does(&self, does: Does) {
        *self.0.does.lock() = does;
    }

    /// Loads since the last call.
    fn loads(&self) -> usize {
        self.0.loads.swap(0, Ordering::SeqCst)
    }
}

struct Count<'a>(&'a AtomicUsize);

impl Drop for Count<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl Source for Fake {
    async fn load(&self, _: &Exchange, _: bool) -> Result<Credentials, LoadFailure> {
        let script = &self.0;
        script.loads.fetch_add(1, Ordering::SeqCst);
        assert_eq!(script.running.fetch_add(1, Ordering::SeqCst), 0, "one load at a time");
        let _running = Count(&script.running);
        let give = |new: bool, expiry| {
            let number = script.given.fetch_add(usize::from(new), Ordering::SeqCst) + usize::from(new);
            Credentials::new(format!("key-{number}"), "secret", Some(format!("token-{number}")), expiry, "fake")
        };
        let does = *script.does.lock();
        match does {
            Does::Gives(valid, after) => {
                sleep(after).await;
                Ok(give(true, Some(clock() + valid)))
            }
            Does::Repeats(valid) => Ok(give(false, Some(clock() + valid))),
            Does::Outlasting(valid) => {
                let mut credentials = give(true, Some(clock() + valid));
                credentials.set_property(vec![AwsCredentialFeature::CredentialsImds]);
                Ok(credentials)
            }
            Does::Expired => Ok(give(true, Some(clock() - MINUTE))),
            Does::Unlimited => Ok(give(true, None)),
            Does::UnlimitedAgain => Ok(give(false, None)),
            Does::Fails => Err(LoadFailure::passing("down")),
            Does::Refuses => Err(LoadFailure::lasting("refused")),
            Does::Hangs => std::future::pending().await,
            Does::Panics => panic!("a provider's bug"),
        }
    }
}

fn cache(does: Does) -> (Cache, Fake) {
    let _ = clock();
    let fake = Fake(Arc::new(Script {
        does: Mutex::new(does),
        loads: AtomicUsize::new(0),
        given: AtomicUsize::new(0),
        running: AtomicUsize::new(0),
    }));
    let events = Arc::new(EventBus::new(100));
    events.set_enabled(EventKind::ALL);
    (Cache::with_clock(fake.clone(), events, clock), fake)
}

/// The access key a call signs with, and how long it waited for it.
async fn call(cache: &Cache) -> (Result<String, LoadFailure>, Duration) {
    ended(async {
        match cache.at_hand() {
            Some(identity) => Ok(identity),
            None => cache.awaited().await,
        }
    })
    .await
}

/// AWS refused a call, which is not sent again.
fn refuse(cache: &Cache, credentials: &Credentials, expired: bool) -> Verdict {
    cache.refused(credentials, expired).0
}

/// AWS refused a call for the credentials in hand, `after` which it is sent again.
async fn refused_call(cache: &Cache, after: Duration) -> (Result<String, LoadFailure>, Duration) {
    let (verdict, renewal) = cache.refused(&in_hand(cache), false);
    assert_eq!(verdict, Verdict::Renews);
    sleep(after).await;
    ended(cache.renewed(&Mutex::new(renewal))).await
}

async fn ended(
    identity: impl Future<Output = Result<Identity, LoadFailure>>,
) -> (Result<String, LoadFailure>, Duration) {
    let started = Instant::now();
    let key = identity.await.map(|identity| identity.data::<Credentials>().unwrap().access_key_id().to_owned());
    // What the call does next: a background load gets to run.
    sleep(Duration::from_millis(1)).await;
    (key, started.elapsed() - Duration::from_millis(1))
}

fn in_hand(cache: &Cache) -> Credentials {
    cache.0.state.lock().held.as_ref().unwrap().credentials.clone()
}

/// The events since the last call: their kind, and whether they say that calls have valid credentials.
fn told(cache: &Cache) -> Vec<(EventKind, Option<bool>)> {
    let valid = |event: &Event| event.fields.get("valid").map(|valid| *valid == true.into());
    cache.0.events.drain(100).iter().map(|event| (event.kind, valid(event))).collect()
}

const FAILS: (EventKind, Option<bool>) = (EventKind::CredentialsLoadFailed, Some(true));
const FAILS_WITHOUT: (EventKind, Option<bool>) = (EventKind::CredentialsLoadFailed, Some(false));
const RECOVERS: (EventKind, Option<bool>) = (EventKind::CredentialsRecovered, None);

/// Calls once a second for `time`: the keys used, in order, and the longest wait.
async fn use_for(cache: &Cache, time: Duration) -> (Vec<Result<String, LoadFailure>>, Duration) {
    let end = Instant::now() + time;
    let (mut keys, mut longest) = (Vec::new(), Duration::ZERO);
    while Instant::now() < end {
        let (key, waited) = call(cache).await;
        keys.push(key);
        longest = longest.max(waited);
        sleep(SECOND).await;
    }
    keys.dedup();
    (keys, longest)
}

fn ok(number: usize) -> Result<String, LoadFailure> {
    Ok(format!("key-{number}"))
}

fn down() -> Result<String, LoadFailure> {
    Err(LoadFailure::passing("down"))
}

#[test]
fn the_lead_depends_on_the_lifetime() {
    let hour = 60 * MINUTE;
    for (left, earliest, latest) in [
        (6 * hour, 6 * hour - 15 * MINUTE, 6 * hour - 12 * MINUTE),
        (hour, 45 * MINUTE, 48 * MINUTE),
        (15 * MINUTE, 15 * MINUTE / 2, 9 * MINUTE),
        (30 * SECOND, 15 * SECOND, 18 * SECOND),
        (SECOND / 2, SECOND / 2, SECOND / 2),
    ] {
        assert_eq!(refresh_at(left, 0.0), earliest);
        assert!(refresh_at(left, 1.0).abs_diff(latest) < Duration::from_millis(1), "{left:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn credentials_are_renewed_without_holding_up_a_call() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, 3 * SECOND));
    let (key, waited) = call(&cache).await;
    assert_eq!((key, waited), (ok(1), 3 * SECOND), "the first call has nothing to go on with");
    let (keys, longest) = use_for(&cache, 180 * MINUTE).await;
    assert_eq!(longest, Duration::ZERO);
    assert_eq!(keys, [ok(1), ok(2), ok(3), ok(4)]);
    assert_eq!(source.loads(), 4);
    assert_eq!(told(&cache), []);
}

#[tokio::test(start_paused = true)]
async fn an_idle_client_asks_nobody() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    sleep(600 * MINUTE).await;
    assert_eq!(source.loads(), 1);
    // The first call after it has to wait, since what it has expired long ago.
    assert_eq!(call(&cache).await.0, ok(2));
}

#[tokio::test(start_paused = true)]
async fn a_failing_source_fails_calls_only_after_the_expiry() {
    for (does, failure, kind) in [
        (Does::Fails, "down", AwsErrorKind::Network),
        (Does::Hangs, "not loaded within 30 seconds", AwsErrorKind::Timeout),
    ] {
        let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
        assert_eq!(call(&cache).await.0, ok(1));
        source.does(does);
        source.loads();
        let (keys, longest) = use_for(&cache, 59 * MINUTE).await;
        assert_eq!((keys, longest), (vec![ok(1)], Duration::ZERO));
        let loads = source.loads();
        assert!((10..30).contains(&loads), "a sensible pace over the last 15 minutes: {loads}");
        assert_eq!(told(&cache), [FAILS], "one event, whatever the number of loads and calls");
        sleep(MINUTE).await;
        let (key, _) = call(&cache).await;
        let error = key.unwrap_err();
        assert!(error.message.contains(failure) && error.kind == kind, "{error:?}");
        assert!(call(&cache).await.0.is_err());
        assert_eq!(told(&cache), [FAILS_WITHOUT], "one more once calls fail");
        // It recovers with the source, within the short rest.
        source.does(Does::Gives(60 * MINUTE, Duration::ZERO));
        let (key, waited) = call(&cache).await;
        assert!(key.is_ok() && waited <= 32 * SECOND, "{key:?} after {waited:?}");
        assert_eq!(told(&cache), [RECOVERS]);
    }
}

#[tokio::test(start_paused = true)]
async fn short_lived_credentials_are_tried_several_times_before_they_expire() {
    let (cache, source) = cache(Does::Gives(30 * SECOND, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Fails);
    source.loads();
    let (keys, longest) = use_for(&cache, 27 * SECOND).await;
    assert_eq!((keys, longest), (vec![ok(1)], Duration::ZERO));
    let loads = source.loads();
    assert!((3..12).contains(&loads), "{loads}");
}

#[tokio::test(start_paused = true)]
async fn a_source_that_is_down_is_asked_more_often_shortly_before_the_expiry() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Fails);
    use_for(&cache, 59 * MINUTE).await;
    source.loads();
    use_for(&cache, 50 * SECOND).await;
    let loads = source.loads();
    assert!((4..12).contains(&loads), "{loads}");
}

#[tokio::test(start_paused = true)]
async fn calls_that_wait_share_a_load_that_none_of_them_owns() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, 3 * SECOND));
    let calls: Vec<_> = (0..50)
        .map(|_| {
            let cache = cache.clone();
            tokio::spawn(async move { call(&cache).await.0 })
        })
        .collect();
    sleep(SECOND).await;
    // The one that started the load, too.
    for call in &calls[..10] {
        call.abort();
    }
    for call in calls.into_iter().skip(10) {
        assert_eq!(call.await.unwrap(), ok(1));
    }
    assert_eq!(source.loads(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_source_that_is_down_is_not_asked_by_every_call() {
    let (cache, source) = cache(Does::Fails);
    let (keys, longest) = use_for(&cache, MINUTE).await;
    assert_eq!(keys, [down()]);
    assert!(longest <= MAX_REST_WITHOUT, "{longest:?}");
    let (cache, source_at_once) = (cache, source);
    source_at_once.loads();
    let started = Instant::now();
    for _ in 0..10 {
        let calls: Vec<_> = (0..20)
            .map(|_| {
                tokio::spawn({
                    let cache = cache.clone();
                    async move { call(&cache).await.0 }
                })
            })
            .collect();
        for call in calls {
            assert_eq!(call.await.unwrap(), down());
        }
    }
    assert!(source_at_once.loads() <= 20 && started.elapsed() >= 18 * SECOND);
}

#[tokio::test(start_paused = true)]
async fn ten_minutes_without_a_source_go_unnoticed() {
    // From any moment of the credentials' life.
    for minute in (0..60).step_by(3) {
        let (cache, source) = cache(Does::Gives(60 * MINUTE, SECOND));
        assert_eq!(call(&cache).await.0, ok(1));
        let (_, before) = use_for(&cache, minute * MINUTE).await;
        source.does(if minute % 2 == 0 { Does::Fails } else { Does::Hangs });
        let (_, during) = use_for(&cache, 10 * MINUTE).await;
        source.does(Does::Gives(60 * MINUTE, SECOND));
        let (keys, after) = use_for(&cache, 20 * MINUTE).await;
        assert_eq!((before, during, after), Default::default(), "from minute {minute}");
        assert!(keys.iter().all(Result::is_ok), "from minute {minute}: {keys:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn refused_credentials_are_loaded_again_once() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, SECOND));
    assert_eq!(call(&cache).await.0, ok(1));
    let first = in_hand(&cache);
    source.loads();
    // Every call in flight hears of it; all wait for one load.
    let (one, other, new) =
        tokio::join!(refused_call(&cache, Duration::ZERO), refused_call(&cache, Duration::ZERO), call(&cache));
    assert_eq!((one, other), ((ok(2), SECOND), (ok(2), SECOND)));
    assert_eq!(new, (ok(1), Duration::ZERO), "AWS may accept those of others");
    assert_eq!(source.loads(), 1);
    // A late refusal of the old ones: others are there already.
    assert_eq!(refuse(&cache, &first, false), Verdict::Renews);
    assert_eq!(call(&cache).await, (ok(2), Duration::ZERO));
    // The next refusal is not worth a load yet.
    source.does(Does::Repeats(60 * MINUTE));
    let second = in_hand(&cache);
    assert_eq!(refuse(&cache, &second, false), Verdict::Lasts);
    assert_eq!(refuse(&cache, &second, true), Verdict::Passes, "expired ones are replaced sooner or later");
    assert_eq!((call(&cache).await.0, source.loads()), (ok(2), 0));
    sleep(REFUSED_REST).await;
    assert_eq!((refused_call(&cache, Duration::ZERO).await.0, source.loads()), (ok(2), 1));
}

/// Calls once a second for `time`, whose credentials AWS refuses: the loads that this takes.
async fn refused_for(cache: &Cache, source: &Fake, time: Duration) -> usize {
    source.loads();
    let end = Instant::now() + time;
    while Instant::now() < end {
        assert!(call(cache).await.0.is_ok());
        let (verdict, renewal) = cache.refused(&in_hand(cache), false);
        if verdict == Verdict::Renews {
            assert!(cache.renewed(&Mutex::new(renewal)).await.is_ok());
        }
        sleep(SECOND).await;
    }
    source.loads()
}

#[tokio::test(start_paused = true)]
async fn a_refusal_of_all_credentials_does_not_hammer_the_source() {
    // STS hands out new keys each time, and AWS may refuse them all (a region not enabled).
    for does in [Does::Gives(60 * MINUTE, Duration::ZERO), Does::Repeats(60 * MINUTE)] {
        let (cache, source) = cache(does);
        assert!(call(&cache).await.0.is_ok());
        let first = refused_for(&cache, &source, MINUTE).await;
        assert!((2..=4).contains(&first), "{does:?}: {first}");
        let later = refused_for(&cache, &source, 10 * MINUTE).await;
        assert!((8..=11).contains(&later), "{does:?}: {later}");
        // Once they were accepted for a while, a refusal is news again.
        use_for(&cache, 5 * MINUTE).await;
        source.loads();
        assert!(refused_call(&cache, Duration::ZERO).await.0.is_ok());
        assert_eq!(source.loads(), 1);
        sleep(REFUSED_REST).await;
        assert_eq!(refuse(&cache, &in_hand(&cache), false), Verdict::Renews, "and the rest is short again");
    }
}

#[tokio::test(start_paused = true)]
async fn refused_keys_without_an_expiry_are_not_worth_a_retry_until_the_source_has_others() {
    let (cache, source) = cache(Does::Unlimited);
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::UnlimitedAgain);
    assert_eq!(refused_call(&cache, Duration::ZERO).await.0, ok(1));
    assert_eq!([true, false].map(|expired| refuse(&cache, &in_hand(&cache), expired)), [Verdict::Lasts; 2]);
    source.does(Does::Unlimited);
    sleep(REFUSED_REST).await;
    assert_eq!(refused_call(&cache, Duration::ZERO).await.0, ok(2));
}

#[tokio::test(start_paused = true)]
async fn refused_credentials_stay_in_use_while_the_source_is_down() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Fails);
    for _ in 0..5 {
        // The source is away, so nobody knows that it has no others.
        let (key, waited) = refused_call(&cache, Duration::ZERO).await;
        assert!(key.is_err() && waited <= MAX_REST_WITHOUT, "{key:?} {waited:?}");
        // AWS decides again: the refusal may have been a mistake of the moment.
        assert_eq!(call(&cache).await, (ok(1), Duration::ZERO));
    }
    source.does(Does::Gives(60 * MINUTE, Duration::ZERO));
    let (key, waited) = refused_call(&cache, Duration::ZERO).await;
    assert!(key == ok(2) && waited <= MAX_REST_WITHOUT, "{key:?} {waited:?}");
}

#[tokio::test(start_paused = true)]
async fn a_refusal_right_after_a_load_for_one_passes_if_the_source_is_down_meanwhile() {
    let (cache, source) = cache(Does::Gives(30 * SECOND, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    for number in [2, 3] {
        assert_eq!(refused_call(&cache, Duration::ZERO).await.0, ok(number));
        assert_eq!(refuse(&cache, &in_hand(&cache), false), Verdict::Lasts, "the load did not help");
        sleep(REFUSED_REST).await;
    }
    source.does(Does::Fails);
    use_for(&cache, 9 * SECOND).await;
    assert!(told(&cache).contains(&FAILS));
    assert_eq!(refuse(&cache, &in_hand(&cache), false), Verdict::Passes, "it may have others once it is back");
}

#[tokio::test(start_paused = true)]
async fn a_refused_call_hears_of_a_load_that_failed_before_it_is_sent_again() {
    // The SDK rests before the next attempt, and the load takes less than that.
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Fails);
    source.loads();
    let renewal = Mutex::new(cache.refused(&in_hand(&cache), false).1);
    for loads in 1..=3 {
        sleep(Duration::from_millis(200)).await;
        assert_eq!(ended(cache.renewed(&renewal)).await.0, down(), "not the ones that AWS refused");
        assert_eq!(source.loads(), 1, "{loads}");
    }
    source.does(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(ended(cache.renewed(&renewal)).await.0, ok(2));
    assert_eq!(call(&cache).await, (ok(2), Duration::ZERO));
}

#[tokio::test(start_paused = true)]
async fn an_attempt_that_times_out_leaves_the_load_to_the_next_one() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, 3 * SECOND));
    assert_eq!(call(&cache).await.0, ok(1));
    source.loads();
    let renewal = Mutex::new(cache.refused(&in_hand(&cache), false).1);
    for _ in 0..2 {
        assert!(tokio::time::timeout(SECOND, cache.renewed(&renewal)).await.is_err());
    }
    assert_eq!((ended(cache.renewed(&renewal)).await, source.loads()), ((ok(2), SECOND), 1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_refused_together_all_find_the_load() {
    for _ in 0..200 {
        let (cache, source) = cache(Does::Unlimited);
        assert_eq!(call(&cache).await.0, ok(1));
        let credentials = in_hand(&cache);
        source.does(Does::Hangs);
        let start = Arc::new(std::sync::Barrier::new(4));
        let calls: Vec<_> = (0..4)
            .map(|_| {
                let (cache, credentials, start) = (cache.clone(), credentials.clone(), Arc::clone(&start));
                tokio::spawn(async move {
                    start.wait();
                    cache.refused(&credentials, false).1.is_some()
                })
            })
            .collect();
        for found in calls {
            assert!(found.await.unwrap());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn refusals_of_some_calls_do_not_hold_up_the_others() {
    // A queue in a region that the account has not enabled, while the source hangs.
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Hangs);
    let refused = tokio::spawn({
        let cache = cache.clone();
        async move {
            for _ in 0..4 {
                let (key, waited) = refused_call(&cache, Duration::ZERO).await;
                assert!(key.is_err() && waited <= LOAD_TIMEOUT + MAX_REST_WITHOUT, "{key:?} {waited:?}");
            }
        }
    });
    while !refused.is_finished() {
        assert_eq!(call(&cache).await, (ok(1), Duration::ZERO));
        sleep(SECOND).await;
    }
    refused.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn no_call_waits_for_two_loads_of_a_source_that_hangs() {
    let (cache, _) = cache(Does::Hangs);
    let late = |after| {
        let cache = &cache;
        async move {
            sleep(after).await;
            call(cache).await
        }
    };
    let calls = tokio::join!(late(Duration::ZERO), late(SECOND), late(15 * SECOND), late(29 * SECOND));
    for (outcome, waited) in [calls.0, calls.1, calls.2, calls.3] {
        assert!(outcome.is_err() && waited <= LOAD_TIMEOUT, "{outcome:?} {waited:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn debug_output_holds_no_secret() {
    let (cache, _) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    let shown = format!("{cache:?}");
    let credentials = in_hand(&cache);
    let token = credentials.session_token().expect("temporary ones have a token");
    assert!(shown.contains("Held"), "{shown}");
    assert!(!shown.contains(token) && !shown.contains("\"secret\""), "{shown}");
}

#[tokio::test(start_paused = true)]
async fn expired_credentials_do_not_replace_valid_ones() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Expired);
    let (keys, longest) = use_for(&cache, 59 * MINUTE).await;
    assert_eq!((keys, longest), (vec![ok(1)], Duration::ZERO));
    assert_eq!(told(&cache), [FAILS]);
    source.does(Does::Gives(60 * MINUTE, Duration::ZERO));
    let (keys, longest) = use_for(&cache, 5 * MINUTE).await;
    assert!(keys.iter().all(Result::is_ok) && longest <= MAX_REST_WITHOUT, "{keys:?} {longest:?}");
    assert_eq!(told(&cache), [RECOVERS]);
}

#[tokio::test(start_paused = true)]
async fn credentials_that_expired_before_they_came_are_used_for_a_while() {
    // A clock that is ahead, or a source that hands out stale ones: a load for each call helps nobody.
    let (cache, source) = cache(Does::Expired);
    let (keys, longest) = use_for(&cache, MINUTE).await;
    assert!(keys.iter().all(Result::is_ok) && longest.is_zero(), "{keys:?} {longest:?}");
    assert!((5..=7).contains(&source.loads()));
    assert_eq!(told(&cache), [FAILS], "worth a word, as AWS may refuse them");
    // By a clock that is ahead, all of them have expired: the latest are used, not the first.
    assert!(keys.len() >= 5 && keys.first() != keys.last(), "{keys:?}");
}

#[tokio::test(start_paused = true)]
async fn credentials_of_an_instance_outlast_an_outage_of_its_metadata_service() {
    let (cache, source) = cache(Does::Outlasting(60 * MINUTE));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Fails);
    let (keys, longest) = use_for(&cache, 120 * MINUTE).await;
    assert_eq!((keys, longest), (vec![ok(1)], Duration::ZERO));
    source.does(Does::Outlasting(60 * MINUTE));
    let (keys, _) = use_for(&cache, 2 * MINUTE).await;
    assert_eq!(keys, [ok(1), ok(2)]);
}

#[tokio::test(start_paused = true)]
async fn credentials_without_an_expiry_are_kept() {
    let (cache, source) = cache(Does::Unlimited);
    let (keys, _) = use_for(&cache, 300 * MINUTE).await;
    assert_eq!((keys, source.loads()), (vec![ok(1)], 1));
}

#[tokio::test(start_paused = true)]
async fn a_process_frozen_past_the_expiry_works_at_its_first_call() {
    // Frozen while a load ran, whose connection is dead afterwards.
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Hangs);
    advance(50 * MINUTE).await;
    assert_eq!(call(&cache).await.0, ok(1));
    assert_eq!(source.loads(), 2);
    AHEAD.set(600 * MINUTE);
    source.does(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await, (ok(2), Duration::ZERO));
    // The same when the frozen load fails before the call sees that it is old.
    source.does(Does::Hangs);
    advance(50 * MINUTE).await;
    assert_eq!(call(&cache).await.0, ok(2));
    AHEAD.set(610 * MINUTE);
    advance(LOAD_TIMEOUT).await;
    source.does(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(3));
}

#[tokio::test(start_paused = true)]
async fn a_call_that_joins_a_failing_load_gets_one_of_its_own() {
    let (cache, source) = cache(Does::Hangs);
    let first = tokio::spawn({
        let cache = cache.clone();
        async move { call(&cache).await.0 }
    });
    sleep(20 * SECOND).await;
    let second = tokio::spawn({
        let cache = cache.clone();
        async move { call(&cache).await.0 }
    });
    sleep(SECOND).await;
    source.does(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert!(first.await.unwrap().is_err());
    assert_eq!(second.await.unwrap(), ok(1));
}

#[tokio::test(start_paused = true)]
async fn the_load_of_a_client_that_is_gone_ends() {
    let (cache, source) = cache(Does::Hangs);
    let waiting = tokio::spawn({
        let cache = cache.clone();
        async move { call(&cache).await.0 }
    });
    sleep(SECOND).await;
    assert_eq!(source.0.running.load(Ordering::SeqCst), 1);
    waiting.abort();
    let _ = waiting.await;
    sleep(SECOND).await;
    assert_eq!(source.0.running.load(Ordering::SeqCst), 1, "the client may make other calls");
    drop(cache);
    sleep(SECOND).await;
    assert_eq!(source.0.running.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn a_provider_that_panics_fails_its_load_only() {
    let (cache, source) = cache(Does::Panics);
    let error = call(&cache).await.0.unwrap_err();
    assert!(error.kind.is_retryable() && error.message.contains("panicked"), "{error:?}");
    source.does(Does::Refuses);
    assert_eq!(call(&cache).await.0.unwrap_err().message, "refused");
    source.does(Does::Unlimited);
    assert_eq!(call(&cache).await.0, ok(1));
}

#[tokio::test(start_paused = true)]
async fn a_provider_that_panics_is_told_of_like_one_that_fails() {
    // It was taken for a load that ended with the runtime: nobody heard of it (#615).
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Panics);
    use_for(&cache, 59 * MINUTE).await;
    let events = cache.0.events.drain(10);
    assert_eq!(events.iter().map(|event| event.kind).collect::<Vec<_>>(), [EventKind::CredentialsLoadFailed]);
    let error = events[0].error.as_ref().unwrap();
    assert!(error.retryable && error.message.contains("panicked"), "{error:?}");
    assert!(!error.message.contains("a provider's bug"), "what it says may hold a part of an answer: {error:?}");
}

#[test]
fn a_load_that_ends_with_its_runtime_is_not_told_of() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let (cache, _source) = cache(Does::Hangs);
    runtime.block_on(async {
        let _ = tokio::time::timeout(Duration::from_millis(20), cache.awaited()).await;
    });
    drop(runtime);
    assert!(cache.0.state.lock().load.is_none(), "it has ended");
    assert!(cache.0.events.drain(10).is_empty());
}

#[tokio::test(start_paused = true)]
async fn the_event_of_a_failure_says_what_it_means() {
    let (cache, source) = cache(Does::Gives(60 * MINUTE, Duration::ZERO));
    assert_eq!(call(&cache).await.0, ok(1));
    source.does(Does::Refuses);
    use_for(&cache, 59 * MINUTE).await;
    let events = cache.0.events.drain(10);
    let event = &events[0];
    assert_eq!((events.len(), event.level), (1, Level::Warning));
    let error = event.error.as_ref().unwrap();
    assert!(!error.retryable && error.message.contains("refused"), "{error:?}");
    let start = "cannot load new AWS credentials; calls go on with the ones in hand, which expire in 1";
    assert!(event.message.starts_with(start), "{}", event.message);
    assert!(event.fields.contains_key("expires_in"));
}
