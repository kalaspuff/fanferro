# 0026: Credentials are renewed well ahead, and no call waits for it

Status: Accepted

## Context

With aws-config 1.13 the AWS SDK loaded new credentials in the calls themselves, about 10 seconds before the old ones
expired. When the source of the credentials hung or answered 500 at that moment, receives, deletes and lease extensions stalled for
up to 22 seconds and failed, although the credentials in hand were valid (#518).

Since `BehaviorVersion::v2026_12_14` (aws-config 1.15, aws-runtime 1.12) the SDK has a `StaticStabilityCache`. It refreshes 5 to 60 minutes
ahead, goes on with what it has when that fails, and loads credentials again that AWS refused as expired. We measured both with
credentials that expire after 25 seconds, a source that fails from second 2 to 40, and three tasks that send five messages a second:

| | aws-config 1.13 | the SDK's new cache | this decision |
| --- | --- | --- | --- |
| Longest call with valid credentials, source hangs | 22 s | 15 s | no wait |
| Error once they have expired | `network`, retryable | `ExpiredToken`, not retryable | names the source, retryable |
| First success after the source is back | 0.5 s | none in the 22 s measured | 0.1 s (5 s when it hung) |

What the new cache leaves:

* The refresh still runs inside a call: one waits for the source, for as long as the SDK gives it, and is a lease extension
  or a delete as likely as any other. When that call is cancelled, so is the refresh.
* After a failure it rests for 60 to 90 seconds at least, also when the credentials have expired and the source is back. The rest cannot be
  configured. Every lease of a consumer lapses in that time.
* A `credential_process` is refreshed 10 seconds ahead, by a call that waits. Credentials without an expiry are loaded again
  every 15 minutes, and a call fails when that does.
* It tells nobody but the `tracing` log, which Python does not see.

A task of its own around the SDK's cache would mend the first of these only.

## Decision

fanferro has a cache of its own (`backend/aws/credentials.rs`) in the place that the SDK provides for one, for
credentials of the chain. The clients of SQS, SNS, S3 and STS share it, as they shared the SDK's. Static `Credentials` stay with the SDK. The code and
the policy come from dynamoxy (its ADR 0063), so that both libraries behave alike.

* **Ahead.** Credentials are loaded again 15 minutes before they expire, or halfway through what is left when they
  last less than 30 minutes, and up to a fifth of that later at random, so that processes that started together do not ask together.
* **By no call, and by no timer.** The first call that finds the time has come starts one load in a task of its own, and goes
  on with the credentials in hand. There is nothing to stop in `close()`, a fork or the interpreter's exit. After an idle time past the expiry the
  next call waits for a load, as the first call of a client does.
* **Failures are not the calls'** while the credentials are valid. The next load starts after a rest of 1 second that doubles up to
  60, and is never more than a quarter of the time left. Without valid credentials, calls wait for the load and fail with it; the rest is then 0.1 to 2 seconds.
* **A failure says whether it passes.** A source that timed out, refused the connection, or answered 5xx or a throttle is
  retryable, and the call tries again within `AwsRetry.max_attempts`, until it waited for 15 seconds. No source, an unusable profile, an ended SSO session
  and a refusal by STS are not. What cannot be told (a `credential_process` that failed, a token file that cannot be read) is
  retryable once the client has loaded credentials before.
* **Messages are fanferro's own.** They name the service, its host and the status, never what a source printed or answered.
* **Refused credentials are loaded again.** The call is sent once more with what came; when that load fails, the call fails with its error, which names the source. Only calls that were refused wait for the load: AWS may refuse
  those of one region or queue only, and a source that hangs must not hold up the others. When AWS refuses what came too, the next load for a refusal rests 10 seconds, doubling up to 60,
  until 2 minutes passed without one, whatever keys come back: STS hands out new ones each time, and AWS may refuse them all (in a region that the account has not
  enabled), which must not turn every call into a request to STS. Meanwhile the error is not retryable, unless they are temporary ones that expired: those are replaced sooner or later. While the source is away nobody knows, so the error
  is retryable. So consumers with `max_receive_failures`, relays and redrives go on through an outage. `RequestExpired` says that the clock was wrong or the process frozen: the next request is signed anew, so it is retryable.
* **Neither retry costs retry quota.** The SDK's quota was shared by the clients of a process, enough for about 35 retries, and a success gave a fourteenth of one back (fanferro's clients have had a larger one each since 0.13). Calls that got no
  credentials sent AWS nothing, and after a refusal every call in flight needs one retry at once. An empty quota would fail them just
  as the source is back, and leave SQS's own failures without retries. `AwsRetry.max_attempts` still ends them.
* **Credentials of EC2 instance metadata outlast their expiry** while the service does not answer. Credentials that had expired when a source handed them out
  never replace valid ones; without any, they are used, and asked for again after 10 seconds: AWS decides.
* **A client keeps its identity.** The profile is the one that `AWS_PROFILE` named as the client connected, and renewed credentials come from the same link of the chain (environment, profile, web
  identity, container, instance) as the first. Otherwise the load fails, and calls go on with what they have: the chain would sign with
  the credentials of whatever comes next when a tool rewrites the profile's file and leaves it empty for a moment, or the application sets variables for another client.
* **A chain for each load**, which reads the files anew: the SDK's keeps what it read at first, and with a profile
  that does not exist it goes on to the next source only once. Requests to link-local addresses, the IPv6 addresses of the metadata services and this host pass by
  `HTTP_PROXY` and `HTTPS_PROXY`.
* **Two events**, not a line per call: `credentials.load_failed` as loading starts to fail, once more when calls are without valid
  credentials, and `credentials.recovered`.

## Alternatives

* The SDK's cache, alone or with its refresh in a task of its own: see above.
* A background timer: renews for an idle client too, and has to be stopped in every way a process can end.
* A longer lead for long lifetimes, as the SDK has (an hour): the sources hand out the same credentials until shortly before they expire, so most of
  the additional requests bring nothing.

## Consequences

* A source can be down for ten minutes at any time in the life of credentials that last 30 minutes or longer. For shorter ones it is about two fifths
  of the lifetime: 6 minutes for the shortest session of a role, 15 minutes.
* A call with a time limit of its own (`Timeouts.operation`, the extension of a lease) that ends while it waits for credentials is a retryable timeout, as before. It does not name
  the source; `credentials.load_failed` does.
* A `credential_process` that hangs blocks no thread, but the SDK does not kill it when its load is given up.
* Two hidden parts of the SDK are used (`InvalidateResolvedIdentity`, and the cache's place in the configuration): an update that
  changes them fails to compile, or fails `tests/integration/test_credentials.py`.
