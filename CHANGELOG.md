# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/) (0.x: minor versions may contain breaking changes).
Entries are generated from conventional commits with [git-cliff](https://git-cliff.org)
(`cliff.toml`) by the release workflow; edit the generated text if it needs polishing.

## [Unreleased]

## [0.12.0] - 2026-12-23

This release fixes faults of 0.11.0 that lose, repeat or hold back messages. Most breaking changes are small, but read "Before you upgrade": what 0.11.0 has set aside does not come back by itself.

**What may have hurt you on 0.11.0**

- **FIFO topics:** consumers refused every SNS notification of a FIFO topic that arrived without raw message delivery, and dead-lettered it. SNS does not sign those notifications, which AWS does not document, and 0.11.0 began to require a signature. Subscriptions with raw delivery, fanferro's default, were not affected (#482).
- **Outbox, records given up:** a missing permission, expired credentials, or a topic or queue that did not exist made `OutboxRelay` give up every waiting record after ten attempts, about ten seconds. Such records now wait until the cause is fixed (#447).
- **Outbox, one bad row:** a stored row that could not be read, such as one written by a newer fanferro, stopped the whole outbox. The other records now go out (#483).
- **Outbox, repeated sending:** records that were published but could not be marked as published were sent again at once, over and over: three became hundreds of messages within seconds. The relay now pauses and marks them again, and sends them again only when their lease ends (#483).
- **Redrive and delete by type:** with a custom envelope in `accept_envelopes`, `delete_messages(types=...)` could delete, and `redrive(types=...)` move, messages of another type than the one asked for (#449).
- **Redrive without end:** `redrive()` did not end while a consumer still rejected a message, and moved it again each time. It now moves each message once. 0.10.1 has this too (#456).
- **Redrive that copies:** with a role that may send but not delete, `redrive()` copied the whole dead-letter queue to its source and returned normally. It now stops with an error after at most ten messages. Earlier versions have this too (#477).
- **Retries without end:** with `RetryPolicy(strategy="requeue")`, whoever publishes to a topic could set the attempt count inside an SNS notification, so that a message that fails was retried forever. 0.10.1 has this too (#482).
- **Messages close to the size limit:** a failing message that had no room left for the dead-letter metadata never reached the dead-letter queue by way of fanferro. It is now forwarded without the metadata. 0.10.1 has this too (#454).
- **Lambda:** an invocation could return before all its events were delivered, so logs and hooks ran with the next invocation, or never (#478).
- **Fork and exit:** a forked child could hang if another thread was using fanferro for the first time, and a process could hang at exit while other threads used it (#443, #453, #484). One rare hang of a forked child remains, in the random generator of the cryptography library (#475): fork before other threads use fanferro.

### Before you upgrade

1. **Redrive what consumers refused:** if queues are subscribed to a FIFO topic without raw delivery, upgrade their consumers, then run `await queue.dead_letter_queue.redrive()` to get the notifications 0.11.0 dead-lettered (#482).
2. **Look for outbox records that were given up**, and let the relay publish them again. Records of the same FIFO group that went out meanwhile are not sent again, so these arrive after them (#447):

   ```sql
   UPDATE outbox SET abandoned = 0, attempts = 0 WHERE abandoned = 1;                       -- SqliteOutbox
   UPDATE outbox SET abandoned_at = NULL, attempts = 0 WHERE abandoned_at IS NOT NULL;      -- the guide's PostgreSQL store
   ```

3. **Replace `claim_batch` in a copied PostgreSQL outbox store** with [the guide's new one](https://github.com/kalaspuff/fanferro/blob/v0.12.0/docs/guides/patterns.md#postgresql): upgrading fanferro does not fix a copy. It logs rows it cannot read, so the module needs a `logger`. The table stays as it is (#483).
4. **Decide what a FIFO topic's name may prove:** whoever can send to a queue, or publish to a topic it subscribes to with raw delivery, can write a notification that names any FIFO topic. `message.topic_verified` is `False` for those. Restrict who may send to the queue, set `sns_unwrap=False` on consumers of queues that only get raw deliveries, and grant nothing by an unverified topic (#482).

### Breaking changes

- **outbox:** Records of a topic or queue that does not exist, or that you may not send to, wait instead of being given up. Alert on the age of the oldest pending record, and mark records abandoned yourself when their destination is gone for good. `OutboxRelay(max_attempts=...)` counts only refusals of the record itself, such as invalid attributes or too large a body. A disabled KMS key of the payload bucket still counts as one (#447, #479).
- **outbox:** `fanferro.testing.check_outbox_store()` checks one more rule, that an unreadable record stops no other, and that a relay does not get its own claims again. A store of your own that fails needs a `claim_batch` that logs such a row, leaves it claimed and goes on, and claims that end by themselves. `PreparedMessage.from_json()` and `from_dict()` raise `ValueError` for anything that is not a prepared message, where some damaged ones raised `KeyError` or another error: catch `ValueError` (#483).
- **events:** `queue` and `dead_letter_queue` hold the queue's name in every event of a consumer and its messages. In most of them, such as `message.acked` and `message.dead_lettered`, they held its URL. Change hooks, log searches and alerts that match a URL to match the name (#466).
- **redrive:** `redrive()` and `delete_messages()` raise `RedriveError` or `DeleteMessagesError` when SQS refuses their calls for a missing permission, KMS key or queue, where they returned normally. Catch it: `error.result` says what was done, and `error.__cause__` why it stopped (#477).
- **redrive:** Messages that fail again during a redrive stay in the dead-letter queue and are listed in `result.not_moved`, so `result.ok` is `False`. Fix their cause, then run the redrive again (#456).
- **redrive:** With a custom envelope in `accept_envelopes`, runs limited to `types=` skip messages whose type only that envelope could tell: those that no built-in envelope before it reads and for which fanferro recorded no type. `result.skipped` counts them. Handle them without a filter, or by `reason` where one was recorded (#449).
- **redrive:** When consumers hold as many messages as SQS allows in flight (about 120,000), a redrive or delete raises its error, and a peek `ThrottledError`, instead of taking the queue for empty. Both are retryable: run them again once some messages are settled (#440).
- **client:** `async with client` goes on for up to 5 minutes while AWS throttles provisioning, where it raised after about 8 seconds. Set `Client(startup_patience=0)` for scripts and web applications that should fail at once. Other errors still raise at once (#455).
- **lambda:** A handler cut off by the invocation's deadline has failed with `HandlerTimeoutError`: it is retried with the policy's backoff, and dead-lettered after its last attempt, where its message came back at once. It is reported as `message.failed`, no longer as `consumer.error`: change alerts on that (#460).
- **errors:** `AwsError.kind` is `kms` for a disabled or unusable KMS key of a queue, and `access_denied` for `RequestExpired` (a wrong clock). Both were `invalid_request`. The attribute is typed as a `Literal`, so type checkers report a misspelt value (#477, #447, #469).
- **testing:** The memory broker enforces queue and topic policies, as AWS does. This may fail tests of setups that would lose messages in production (#438):
  - A subscription with `manage_queue_policy=False` receives nothing until something allows the topic: write the queue's policy with `QueueAttributes(policy=...)`, or let fanferro manage it.
  - A client acts as the account of its `account_id`. Give clients that share queues the same one.
  - Malformed policies, and those over AWS's quotas (20 statements in a queue's policy), are refused.
  - `ConfirmSubscription` needs the token SNS sent.
- **testing:** The memory broker does not sign the notifications of FIFO topics either, and hands out at most 120,000 messages of a queue at a time (`MemoryBroker(in_flight_limit=...)`) (#482, #440).

### Features

- **client:** `Client(startup_patience=...)` sets how long a client waits at startup while AWS throttles it. Health probes answer live but not ready meanwhile (#455)
- **consumer:** `message.topic_verified` says whether SNS's signature proves `message.topic_arn` (#482)
- **consumer:** The warning `receive.in_flight_limit` tells a queue that hands out nothing, because too many of its messages are in flight, from an empty one (#440)
- **provisioning:** Subscribing to another account's topic needs only `sns:Subscribe` on it when the topic is declared with `Provisioning.assume()`. A subscription that waits for its confirmation is reported as drift (`PendingConfirmation`), and errors say what the other account has to allow. The provisioning guide says what each side sets up (#438)
- **testing:** Two accounts can meet on one memory broker: `memory_client(broker=broker, account_id=...)` for each side, or `create_topic()` and `create_queue()` with `owner=` (#438)
- **cli:** `fanferro guide <topic>` prints the full guides, which the wheel now contains. `fanferro guide -h` lists them (#452)
- **types:** `fanferro.Duration` is the type of options in seconds: a number or a `timedelta` (#469)

### Bug fixes

- **codecs:** Dataclasses with pydantic models in them can be consumed. They could be published, but every such message was dead-lettered (#468)
- **routing:** Handlers annotated with a type alias (`type AnyFunds = Deposited | Withdrawn`) get their messages, which failed to decode before. The error for a type imported only under `if TYPE_CHECKING:` names that cause (#446)
- **codecs:** A union of pydantic models is read in its own order: `B | A` could be read in the order of an `A | B` used before. A generic alias over a union (`Maybe[A | B]`) can still be, on Python 3.12 and 3.13 (#481)
- **codecs:** A deeply nested document raises `DecodeError` with a custom JSON parser too. The documentation no longer suggests orjson, which has unpatched vulnerabilities, but msgspec's JSON functions (#481)
- **redrive:** A delete that fails for a moment is tried up to five times, so that the message does not stay in both queues (#450)
- **redrive:** `result.unreleased` counts messages that may still be hidden because SQS's answers were lost, and a tiny `max_per_second` no longer panics (#451)
- **consumer:** An SNS signature no longer verifies for a `TopicArn` with line breaks in it: a signed one has to be the ARN of one SNS topic (#482)
- **health:** `fanferro.health.serve()` answers a probe that arrives just before a burst of connections, instead of closing it unread (#459)
- **stores:** `InMemoryIdempotencyStore` and `InMemoryOutbox` keep their promises when event loops in several threads share them. The deployment guide says what threads may share (#444)
- What a signal handler raises while fanferro's native code runs, such as `KeyboardInterrupt`, reaches the caller; it could be lost and the process hang (#470)
- **telemetry:** OpenTelemetry counters no longer dip when another thread frees a client during a collection (#470)
- In a forked child, settling a message that the parent received raises `ShutdownError`, where it never returned (#453)
- **provisioning:** Queue policies with `ArnEquals` and `ArnLike` are read as IAM reads them, so a policy that only seemed to allow a topic gets the statement it lacks (#438)
- **errors:** AWS errors name their causes instead of ending in dumps of the SDK's structs (#465)

### Tests

- Thread tests leave the workers time between garbage collections, and the test of an engine started after shutdown waits for the runtime to close (#480, #485)
- **outbox:** The test of a store that locks lets its relays meet every time (#487)

## [0.11.0] - 2026-12-23

This release closes several ways a crafted message could make a consumer do what its sender wanted, and fixes losses and duplicates that nothing reported. It also has many breaking changes, most of them small: read "Before you upgrade" below first.

**Why upgrade from 0.10.1**

- **TLS:** the bundled `rustls-webpki` has a security advisory that affects every HTTPS connection to AWS (RUSTSEC-2026-0382, certificates of distrusted intermediates could be accepted) (#308).
- **Claim-check buckets:** whoever could send to a queue chose the S3 bucket and key that its consumer read, and with `delete_offloaded_payloads=True` deleted. Consumers now keep to the buckets of their own client (#309), and S3 checks who owns them (#328).
- **SNS notifications:** a message sent straight to a queue could pass for a notification of any topic. Consumers now verify SNS's signature (#332).
- **Decoding:** a crafted message could cost a consumer gigabytes of memory, or raise errors that fanferro did not expect while decoding (#315, #319).
- **Lost topic permissions:** subscribing several topics to one queue within about a minute could remove an earlier topic's permission from the queue's policy, because SQS may answer with attributes up to 60 seconds old. SNS then dropped that topic's messages without an error (#425).
- **The PostgreSQL outbox store of the patterns guide:** it let two relays publish the same rows, and a FIFO group's rows out of order. **If you copied it, change yours**: upgrading fanferro does not fix it (#436).

### Before you upgrade

1. **Upgrade consumers before producers** if your messages are dataclasses with `timedelta` values: they are now written as ISO 8601 durations, which the dataclass codec of 0.10.1 and earlier refuses. Code that reads them as plain JSON data gets a string where it got a number, whatever its version of fanferro: make it accept both before you upgrade producers (#369).
2. **Give consumers a route to SNS** if SNS wraps the messages they get (subscriptions without raw message delivery, which is not fanferro's default): they fetch SNS's signing certificate over HTTPS from `sns.<region>.amazonaws.com`. A private subnet needs a NAT gateway or an SNS interface VPC endpoint (#332).
3. **Set `verify_sns_signatures=False` on clients of MiniStack and LocalStack**, whose notifications have no signature that verifies. fanferro does not infer it from the endpoint (#332).
4. **List the payload buckets of other services and accounts** on consumers, `PayloadFetch(allowed_buckets=[...], bucket_owners={...})`, and set `LargePayloads(bucket_owner=...)` on publishers to a bucket of another account. Without this, consumers dead-letter those messages, and publishing fails with `AccessDenied`. Set `account_id=` on clients with payloads that cannot reach STS (#309, #328).
5. **Replace a copied PostgreSQL outbox store**, table included, with [the guide's new one](https://github.com/kalaspuff/fanferro/blob/v0.11.0/docs/guides/patterns.md#postgresql), and run a single relay until you have. Once the pending rows are published, this brings the old table up to date:

   ```sql
   ALTER TABLE outbox DROP CONSTRAINT outbox_pkey;
   ALTER TABLE outbox ALTER COLUMN id SET NOT NULL, ADD UNIQUE (id),
       ADD COLUMN seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
       ADD COLUMN claimed_until timestamptz;
   DROP INDEX outbox_pending;
   CREATE INDEX outbox_pending ON outbox (seq) WHERE published_at IS NULL AND abandoned_at IS NULL;
   CREATE INDEX outbox_claimed ON outbox (fifo_group) WHERE claimed_until IS NOT NULL;
   ```

6. **Provision each shared queue again** if several topics were subscribed to it in quick succession: with `Provisioning.ensure()`, that adds back permissions that were lost. A verify-only run (`Provisioning.existing()`) reports them as drift of `QueuePolicy(<queue ARN>)` (#425).
7. **Check what your probes and alerts read**: `healthy()` and `ready()` mean something else now (#435), and so do some metrics (#324).
8. **Run your type checker**: handlers are now checked against the type of their route (#306).

### Breaking changes

#### Messages on the wire

- **codecs:** `timedelta` values are written as ISO 8601 durations, exact to the microsecond (`P1DT3600.5S`), instead of float seconds. The dataclass codec reads both forms from 0.11.0 on, so upgrade its consumers first. pydantic consumers already read both, msgspec consumers read only durations, and plain JSON data holds a string where it held a number (#369).
- `Number` attributes of 10^126 or more, or with more than 128 decimal places, raise `ValidationError`, because AWS refuses them; send them as `str`. A number AWS would refuse only for how it is written is sent in an equal form (`10**40` as `1E+40`) (#429, #370).

#### SNS notifications

- **consumer:** Consumers unwrap SNS notifications, and handle subscription confirmations, only when SNS signed them. Others fail to decode and are dead-lettered. While the certificate cannot be fetched, messages are released and retried, with an `sns.certificate_unavailable` event. `Client(verify_sns_signatures=False)` turns the check off, for emulators and for queues that only your topics may send to (#332).
- **consumer:** `auto_confirm_subscriptions` confirms only the topics that the client subscribes the queue to (#332).
- **consumer:** A body shaped like an SNS notification is unwrapped only when the message has no SQS attributes of its own (#317).

#### Payloads in S3

- **payloads:** Consumers read and delete payloads only in the buckets that their client offloads to. Name others in `PayloadFetch(allowed_buckets=[...])`; `["*"]` allows any, as before (#309).
- **payloads:** Every S3 call for a payload requires the bucket to belong to the client's own account. Name other accounts with `LargePayloads(bucket_owner=...)` and `PayloadFetch(bucket_owners={...})` (#328).
- **payloads:** Clients that publish, consume or provision payloads look up their account with STS `GetCallerIdentity`, once. Where STS cannot be reached, such as in a private subnet without a route to it, set `Client(account_id=...)` (#328).
- **payloads:** With `LargePayloads(create_bucket=True)`, provisioning fails when S3 denies both `HeadBucket` and `GetBucketLocation`, where it took the bucket to exist before: grant `s3:ListBucket` on it (#328).
- **payloads:** Payloads over 64 MiB, which consumers refuse by default, raise `MessageTooLargeError` before the upload. For larger ones, raise `LargePayloads(max_bytes=...)` and `PayloadFetch(max_bytes=...)` together (#331).
- **envelopes:** Compressed data of tomodachi and `MetadataProtobuf` messages may expand to 16 MiB, not 64 MiB; a message beyond that is dead-lettered (#315).

#### Routing and handlers

- **matchers:** Two texts compare as text, in ordering too: `"10" < "9"`. For numeric order compare with a number, `m.header("version") >= 2` rather than `>= "2"` (#414). A number on either side compares by value, equality included (`"1.0" == 1`), a boolean no longer equals 1 or 0, and a comparison that makes no sense does not match instead of raising (#344).
- **routing:** A body is decoded into the type of its route when the handler takes a supertype: `route(A)` on a handler of `Message[A | B]` gives an `A`, where pydantic could pick `B` before, and on `Message[Any]` an `A` rather than JSON data (#393).
- **codecs:** A handler of plain `int` or `float` refuses a JSON `true` or `false`, and one of `bool` a number (#343).

#### Queues, consumers and redrives

- **provisioning:** `DeadLetterQueue.max_receive_count` defaults to 20 on FIFO queues (still 5 on standard ones), so that messages behind a failing one are not dead-lettered without being handled. A FIFO queue declared without a value shows drift until it is updated (#323).
- **consumer:** `visibility_timeout=0` is refused; it was ignored (#311).
- Options of the wrong type raise `TypeError`, and unknown choices or values out of bounds `ConfigurationError`, where they are given. Before, some failed only later or did something else: `DeadLetterPolicy(on_exhausted="dead-letter")` left exhausted messages to SQS (#345).
- **redrive:** `Queue.redrive()` moves a message that fanferro dead-lettered back only to a queue whose redrive policy names this dead-letter queue, since a sender could forge the recorded source; for other setups pass `to=`. It also needs `sqs:GetQueueAttributes` on the dead-letter queue and on the source queues (#313).
- **redrive:** A redrive that a failed receive stops raises `RedriveError`, whose `result` says what was moved and whose `__cause__` is the AWS error that was raised before (#363).

#### Health and metrics

- **health:** `healthy()` and `problems()` are about liveness: they report only what a restart may fix, such as a blocked event loop, receives that hang or fail for good, or a consumer that stopped by itself. Consumers that are throttled, not started or stopped on request are healthy but not ready: `ready()` and the new `not_ready()` tell. A client without consumers is ready only once it is connected and provisioned (#435).
- **consumer:** `messages_released` counts the releases that SQS confirmed; failed retries, releases and requeues have counters of their own. The unit of `fanferro.consumer.receive_errors` is `{request}`, and the `fanferro.client.*` instruments have units now (#324).
- **telemetry:** The clients of one meter provider report their sums through one set of instruments. Before, an OpenTelemetry SDK reported only the first client (#403).

#### Outbox and test helpers

- **outbox:** Claims of `InMemoryOutbox` end after a lease of 60 seconds (`lease=`); they never ended before. A store of your own needs claims that end by themselves too, to pass the new check (#436).
- **testing:** `drain()` hands over every message whatever its receive count, never dead-letters, and leaves no consumer behind on the client (#311).

#### Types only

Nothing changes at runtime, except the renamed aliases.

- **routing:** Type checkers reject a handler whose parameter does not fit its route's type. A handler decorated with `route(OrderPlaced)` takes one positional argument to them, so tests call `on_order(order)`, not `on_order(order=order)` (#306).
- **routing:** `fanferro.routing.Handler` and `BatchHandler`, the untyped aliases, are now `AnyHandler` and `AnyBatchHandler` (#417).
- **lambda:** The Lambda handler's response is an `SqsBatchResponse`, not a `dict[str, Any]`: annotate it as that or as `Mapping[str, Any]` (#385).
- **typing:** `TopicPublishOptions` and `QueuePublishOptions` are no longer subtypes of `PublishOptions` (#305).

### Features

- **health:** `fanferro.health.serve()` answers liveness and readiness probes over HTTP, and `fanferro.health.touch_file()` keeps a file fresh for the command health checks of ECS (#435)
- **outbox:** `fanferro.outbox.SqliteOutbox`, a complete store for SQLite, and `fanferro.testing.check_outbox_store()`, which runs a store of your own through the whole contract on its real database and names the rule it breaks; give it a lease of about 5 seconds (#436, #437, #441)
- **redrive:** Redrive or delete dead letters by message type or reason: `Queue.redrive(types=, reason=)`, `Queue.delete_messages()`, `fanferro dlq redrive --type` and `fanferro dlq delete`. `client.close()` now stops a running redrive, and one to a FIFO queue sends one message of each group per call (#424)
- Messages carry up to 100 attributes, as SQS and SNS now allow, instead of 10 (#430)
- **testing:** `MemoryBroker.fail()` makes calls of the memory broker fail with AWS's error codes (#405), and `create_bucket()`, `put_object()`, `get_object()` and `object_keys()` reach its S3 (#377)
- **routing:** `fanferro.Handler[T]` and `fanferro.BatchHandler[T]` annotate handlers that factories and registries pass around (#417)
- **aws:** `EcsTaskStateChange` has `cluster_name`, `failed_containers` and `container()` (#415)
- **consumer:** `ConsumerStats` counts `retried` and `discarded` messages; `testing.peek()` shows each message's `id` and its body as bytes in `data` (#406)
- **consumer:** A message whose visibility ran out while it was handled, and may be handled twice, is reported with a `lease.lapsed` event and counted in `leases_lapsed` (#322)
- **telemetry:** Every statistic of a consumer is exported through OpenTelemetry; the new [metrics reference](https://github.com/kalaspuff/fanferro/blob/v0.11.0/docs/reference/metrics.md) lists them (#324, #329)
- **typing:** The public API has precise types under pyright, mypy, ty and pyrefly, misspelt keyword options are reported by all four, and a `ThrottledError` or `TransportError` your tests create is `retryable` (#305)

### Bug fixes

Security and privacy:

- **deps:** Update Rust dependencies with security advisories: rustls-webpki, webpki-root-certs, url and ctutils (#308)
- **logging:** Decode errors, logs and reprs no longer show values of message bodies, and escape sequences in what messages hold cannot forge log lines or reach an operator's terminal (#318)
- **codecs:** Whatever a crafted body holds fails with `DecodeError`, a negative `fanferro.attempt` no longer grants endless retries, and the default idempotency key of a message id over 200 characters is its hash (#319)

Publishing:

- **publish:** A FIFO batch no longer stores a message after later ones of its group: once one fails, the group's later messages are not sent and are reported as failed with it (#350)
- **publish:** One slow batch call or upload no longer holds back the others (#326)
- Empty bodies, header integers beyond 64 bits and text that UTF-8 cannot encode raise `ValidationError` before the network, or `EncodeError` in a body (#360, #362, #343)
- A message too large even with its payload offloaded says to send fewer or smaller attributes (#364)
- **envelopes:** `AwsNotifications` sends EventBridge event classes wrapped in their event, as EventBridge delivers them (#327), and without trace context, as AWS does (#381)

Consuming:

- **consumer:** A release or retry whose answer was lost is not sent again, which could hand a message to a second consumer while the first handled it (#334)
- **consumer:** A handler's own `CancelledError`, or another `BaseException`, counts as a failure, with backoff and `max_attempts`, instead of bringing the message back at once (#375, #390)
- **consumer:** Settling a message in a thread without an event loop raises `RuntimeError`; it did nothing, and the message stayed held (#376)
- **codecs:** Dict keys of `NewType`, `Annotated`, alias and `Literal` types decode again, and whole numbers decode into `float` (#343)
- **idempotency:** `InMemoryIdempotencyStore` forgets expired keys before live ones when it is full (#354)
- Error messages and events say what kept `run_until_idle()` busy (#382), how many message tasks outlast `cancel_timeout` (#391) and what `dead_letter()` did without a dead-letter queue (#401)

Starting and stopping:

- **client:** Leaving a nested `async with client` no longer closes the client for the outer block (#378)
- **consumer:** SIGINT and SIGTERM stop every run on the event loop, not only the one started last (#389)
- **consumer:** A consumer whose event loop ends stops receiving and extending leases (#394)
- **consumer:** A handler can stop its own consumer or close the client without waiting for itself (#386)
- **client:** `close()` stops the consumers even when it is cancelled at once (#400)
- **fork:** Brokers and consumer state inherited across `fork()` are refused instead of deadlocking or answering with the parent's state (#380)
- **telemetry:** Closed clients are freed, with their connections, when OpenTelemetry is installed (#388)
- Importing fanferro on a free-threaded build of CPython says that these are not supported (#387)

Provisioning, redrive and stats:

- **provisioning:** A client keeps every topic's permission on a queue when SQS answers with an outdated policy. Two processes that change one queue's policy within a minute of each other can still race: see the [provisioning guide](https://github.com/kalaspuff/fanferro/blob/v0.11.0/docs/guides/provisioning.md) (#425)
- **provisioning:** `subscription.delete()` also removes the topic's permission from the queue's policy, and `queue.prune_topic_permissions()` cleans up what earlier deletions left (#330)
- **stats:** `as_dict()` converts any `Mapping` (#348)

The in-memory broker:

- **memory:** It enforces a dead-letter queue's `RedriveAllowPolicy` (#426) and serves aborted long polls as SQS does with `orphaned_polls=True` (#365)
- **testing:** `drain()` does not leave a long poll behind that takes the next message (#351), and `memory_client()` creates the claim-check buckets it declares (#323)

### Performance

- Queue batches are filled up to 1 MiB whatever the queue's maximum message size (#431)

### Documentation

- The usage guide, the skill and the guides were corrected wherever they misled agents that built applications from them (#310, #323, #374, #379)
- SQS's own dead-letter redrive leaves the messages that fanferro dead-lettered where they are (#432)
- **parity:** The run on AWS of 2026-12-22 is recorded, with what it settled, and the probes cover what the next run should answer (#433, #434)

### Tests, build and CI

- The Rust core and the Python layer have property-based tests and soaks under injected faults, which found many of the bugs above (#333, #342, #348, #353, #357, #365, #366), and mutation testing filled gaps in the tests (#367, #368, #371, #402, #404, #407, #408, #410, #412, #413)
- Every pull request type-checks and runs the Python code of the docs, and checks `tests/typing` and the examples with four type checkers (#307, #312)
- Release pull requests build and smoke-test every artifact, and only a commit whose CI passed is published (#341); the locked dependencies are audited for known vulnerabilities (#339)
- The AWS SDK for Rust and the other dependencies are updated (#301, #304, #418, #420)

## [0.10.1] - 2026-11-03

### Features

- **consumer:** Batch routes that hand several messages to one handler call (#288)
- **testing:** Ship drain, consume_until, wait_for, record_published and peek (#287)

### Bug fixes

- **consumer:** Keep heartbeats on leases while their delete is in flight (#286)

## [0.10.0] - 2026-11-01

### Features

- Envelopes of tomodachi services (fanferro.envelopes.compat) (#269)
- S3 event and SES email notifications as typed messages (fanferro.aws) (#270)
- **aws:** EventBridge events, their detail decoded into the handler's class (#271)
- **aws:** Typed scheduled, ECS, Step Functions, EC2, Auto Scaling and Health events (#272)
- **aws:** CloudWatch alarms, Lambda destination records and dead letters (#273)
- **envelopes:** MetadataProtobuf, a protobuf data + metadata envelope for tomodachi services (#274)

### Documentation

- How fanferro compares with tomodachi exchanging the same messages (#275)
- **readme:** Events of AWS services and tomodachi services (#277)
- **readme:** Keep lines within 93 characters (#278)
- **readme:** Explain message type names in their own section (#279)

## [0.9.0] - 2026-11-01

### Features

- [**breaking**] Statistics, metrics, queue counts and dead-letter info are typed objects (#250)
- **lambda:** Consume SQS event source records in Lambda with fanferro's decoding and routing (#251)
- **dead-letter:** Inspect and redrive dead-letter queues with queue.peek(), queue.redrive() and fanferro dlq (#252)
- **consumer:** Consumer.health() and client.health() for liveness and readiness probes (#260)
- **testing:** Transport metadata on built messages and dispatch() through a consumer's processing (#265)
- Type the keyword options of publishing, consumers, subscriptions, provisioning and memory_client (#266)
- Python-style reprs for native types, and reprs for Router, MemoryBroker, CodecRegistry and MessageTypes (#264)

### Bug fixes

- **consumer:** Heartbeats back off failed extensions and a slow call no longer delays other leases (#259)
- **publish:** Publish_batch no longer retries batch calls that failed as a whole on top of the AWS SDK (#254)
- **release:** Prepare release gives git-cliff a GitHub token and shows why git-cliff failed (#262)
- **typing:** @consumer.route, @consumer.default and @client.on keep the types of the functions they decorate (#263)
- [**breaking**] Invalid options, unknown codec names and double settlements raise fanferro errors (#267)

### Performance

- **publish:** FIFO batches send their message groups' calls in parallel lanes (#255)
- **outbox:** Relay rounds publish FIFO groups and destinations at once (#256)
- **publish:** Less Python per publish, and OpenTelemetry without an SDK costs well under a microsecond (#257)
- **idempotency:** InMemoryIdempotencyStore sweeps only expired keys and keeps at most max_entries (#253)
- **consumer:** Decode received bodies without a copy, presize downloads and hash large payloads off the workers (#258)
- **publish:** Share bodies from Python to the SDK, hash offloaded payloads once and check text faster (#261)

### Tests

- Run the Python tests in parallel with pytest-xdist (#249)

## [0.8.0] - 2026-11-01

### Bug fixes

- Errors cross process boundaries: `ProvisioningError` and `BatchPublishError` could not be
  unpickled, and an error holding a value that does not pickle (a failed message's body of a class
  defined in a function, an `AttributeValue` attribute, a `PreparedMessage`) could not be pickled,
  so raised in a `ProcessPoolExecutor` worker, multiprocessing or a task queue they never reached
  the caller. Errors now unpickle with their attributes, leaving out (`None`) only the values that
  do not pickle; copies keep every attribute, and `AttributeValue` and `WireMessage` pickle (#167)
- **errors:** Native errors name fanferro.errors as their module (#165)
- **typing:** Pyright and Pylance know fanferro.errors and the other public submodules after import fanferro (#166)
- **routing:** A route without a type for a Message[Any] handler matches every message (#221)
- **idempotency:** Messages claimed elsewhere wait without using up attempts; a failed complete() no longer fails the message (#223)
- **matchers:** And, or and not on matchers raise TypeError instead of dropping a condition (#224)
- **provisioning:** Subscriptions declared after entering the client are resolved before the topic's next publish (#229)
- **outbox:** Failed or cancelled relay rounds mark what they published, several relays keep FIFO groups in order, prepared batches report events (#228)
- **consumer:** A message whose task fails unexpectedly is retried with the backoff instead of staying leased (#230)
- **payloads:** Consumers fetch payload URLs from S3 endpoints only, and only for pointers with a SHA-256 (#222)
- **consumer:** A settlement called without await still settles the message (#231)
- **events:** Hanging or piling async hooks no longer block client.close(), and logging errors never break an operation (#234)
- Options in seconds take a timedelta everywhere, and handler_timeout=timedelta no longer dead-letters every message (#227)
- **telemetry:** Record publish exceptions once on producer spans (#232)
- **memory:** The in-memory broker forgets earlier receipt handles with their message (#238)
- **telemetry:** Trace context never pushes a message over the attribute limit, and prepare() validates attributes (#236)
- **consumer:** Stopping no longer waits without a bound for claim-check downloads (#242)
- **provisioning:** Retry resources whose calls fail transiently or that are not visible yet right after creation (#246)
- **provisioning:** Subscriptions of the same queue rewrite its policy one at a time however they are resolved (#247)

### Performance

- **consumer:** Receives in flight follow the backlog instead of one per poller (#225)
- **provisioning:** Client.provision() resolves topics, queues and buckets concurrently, then subscriptions (#226)
- **aws:** Requests with large bodies share a few connection pools instead of one per 64 KiB of size (#239)

### Documentation

- **parity:** Record the 2026-11-01 probe runs; the filter probe records why a subscription failed (#245)

### Tests

- Fix the flaky outbox relays FIFO-order test (#237)
- Examples no longer leave a global tracer provider and logging config behind for later tests (#240)
- Run the runtime and integration tests on uvloop (#241)

### Build and CI

- Building from source requires Rust 1.99 or newer, up from 1.94 (#163)
- The packaging job keeps its cross-built crates cached and builds an optimized wheel (#243)

## [0.7.0] - 2026-10-31

### Features

- **memory:** `MemoryBroker(orphaned_polls=True)` serves long polls that a stopping consumer
  aborted until their wait time ends, as SQS does: a message sent meanwhile stays invisible for its
  visibility timeout. Off by default; consumers keep the messages they release while stopping out
  of such polls on any backend that serves them (#155)

### Bug fixes

- **memory:** The in-memory broker refuses queue attributes and names that SQS refuses, with SQS's
  error codes and texts: out-of-range values, unknown attribute names, FIFO attributes of standard
  queues, `FifoQueue` on an existing queue, a per-message-group throughput limit without the
  message group deduplication scope; queues encrypted with a KMS key report
  `SqsManagedSseEnabled=false` (#146)
- **memory:** Receipt handles of the in-memory broker behave like SQS's: on standard queues the
  handle of an earlier receive still deletes the message or changes its visibility, and a message
  that is visible again can be hidden with its latest handle; FIFO queues refuse earlier handles
  with "The receipt handle has expired"; visibility changes past 12 hours after the receive and for
  deleted messages fail with SQS's codes and texts (#147)
- SQS's `QueueDeletedRecently` (creating a queue within 60 seconds of deleting one of the same
  name) and `PurgeQueueInProgress` (purging a queue twice within 60 seconds) are retryable
  `ThrottledError`s instead of invalid requests; the in-memory broker refuses both for 60 seconds,
  like SQS (#148)
- **memory:** `Number` attributes come back from the in-memory broker without leading and trailing
  zeros (`1.50` as `1.5`), with the attributes' MD5 of the values as returned, as from SQS (#149)
- **memory:** Errors of the in-memory broker carry what AWS sends: status 400 for a missing queue,
  the service's own text in failed batch entries (`EmptyValue` for an empty body), and AWS's texts
  for too large messages, invalid characters and a missing payload behind a presigned URL (#150)
- FIFO group ids, deduplication ids and message ids used as deduplication ids must be 1-128 ASCII
  letters, digits and punctuation, as SQS and SNS require: others raise `ValidationError` before
  sending instead of failing at AWS (and passing on the in-memory broker) (#151)
- **memory:** SNS topics and subscriptions of the in-memory broker are validated and reported like
  SNS's: the code `InvalidParameter` with SNS's texts (also for the filter policies SNS refuses), FIFO
  attributes and invalid `SignatureVersion` values of standard topics refused, topic ARNs of other
  regions refused, and the default `Policy`, `EffectiveDeliveryPolicy`, `SubscriptionPrincipal` and
  `FilterPolicyScope` reported (#152)
- Provisioning a subscription to a queue encrypted with the AWS managed key `alias/aws/sqs` emits a
  `config.warning`: SNS cannot use that key and drops the messages silently. The in-memory broker
  drops such deliveries too, and gives deliveries of topics with active X-Ray tracing a parent of
  SNS's own, as SNS does (#153)
- **payloads:** Provisioning a payload bucket with credentials S3 does not know fails with
  `AccessDeniedError` instead of reporting the bucket as found (S3 answers `HeadBucket` with 403 for
  both) (#154)
- **memory:** A FIFO queue of the in-memory broker expires the receipt handle of a message that is
  visible again ("The receipt handle has expired"), as SQS does, instead of answering
  `MessageNotInflight` (#158)
- **memory:** SNS of the in-memory broker refuses topic ARNs of other regions in every operation,
  refuses invalid FIFO ids with SNS's text (a whole `PublishBatch` call for one such entry), and
  writes the default topic policy as SNS does (#159)
- `Number` attributes with more than 38 significant digits raise `ValidationError` before sending,
  as SQS refuses them; the in-memory broker refuses them with SQS's text (#160)
- **release:** Generated changelog entries list their pull request once (#144)

### Documentation

- How real AWS, MiniStack, LocalStack and the in-memory broker differ, as measured by
  `scripts/probe_backends.py` and `scripts/probe_aws_cli.sh` on all four, with every finding and
  what fanferro did about it: [Parity with AWS](docs/parity/README.md), summarised in the README
  (#145, #157, #161)

### Build and CI

- GitHub releases of 0.x versions are full releases, no longer pre-releases; an older tag released
  again does not become the latest release (#161)

## [0.6.0] - 2026-10-31

### Behaviour changes

- With `auto_ack=False`, a message the handler leaves unsettled stops being extended by heartbeats
  when the handler returns, as documented, and comes back after its visibility timeout. It was
  released at once when its delivery was garbage-collected (and redelivered in a loop), or extended
  for up to 12 hours while the application kept a reference to it. Settle such a message before
  its visibility timeout runs out, or extend it with `message.extend()`.
- Dicts keyed by members of `(str, Enum)` or `(int, Enum)` classes are encoded with the members'
  values as keys (`{"dark": 3}`) instead of their names (`{"Shade.DARK": 3}`), as for other enums;
  the dataclass codec reads both.
- `OutboxRelay` gives up a record after `max_attempts` (10) attempts that failed with an error
  retrying cannot fix, through the new `OutboxStore.mark_abandoned()`, instead of retrying it
  forever ahead of every record behind it. Implement `mark_abandoned` in your store (keep the
  record, never claim it again); without it the relay warns and keeps retrying, as before.
- Offloaded payloads are stored under `{prefix}{message_id}/{sha256 of the body}` instead of
  `{prefix}{message_id}`, so that publishing a message again with another body cannot replace the
  payload an earlier copy points to. Consumers read the key from the pointer, so messages published
  before the change stay readable; S3 lifecycle rules on the prefix keep working.

### Bug fixes

- **payloads:** Payload URL downloads no longer follow redirects, which could lead a crafted pointer
  past `allowed_url_hosts` (#58)
- Forked processes no longer hang in `fork()` while awaitables complete (#59)
- **consumer:** Unsettled messages are left to time out with `auto_ack=False` or
  `release_unfinished=False` instead of being released at once (#60)
- **payloads:** An S3 download that breaks off is retried instead of dead-lettered (#61)
- **codecs:** Pydantic models with field aliases decode their own messages (#62)
- **consumer:** Stopping hides released messages only while an aborted long poll can take them (a
  busy consumer on SQS hid them for about 20 s) (#63)
- **consumer:** Idle consumers with a `wait_time` under a second no longer poll SQS
  continuously (#64)
- **provisioning:** `Provisioning.assume()` makes no API calls for subscriptions either (#65)
- Missing AWS credentials raise `AccessDeniedError` instead of a retryable network error (#66)
- **provisioning:** Queue policies that only allow other accounts or topics get the subscription's
  permission (#67)
- **payloads:** Messages over a destination's size limit are offloaded, also below the
  threshold (#68)
- **codecs:** The dataclass codec decodes type aliases, generic dataclasses and non-string dict
  keys (#69)
- **envelopes:** Raw messages whose JSON body is a CloudEvent are no longer unwrapped as one (#70)
- A publish cancelled while its destination is looked up no longer makes the next ones fail (#71)
- **routing:** `==` and `is_in()` match fractional `Number` attributes against float literals (#72)
- **consumer:** `pause()` also stops a poller that waits for a free slot (#106)
- **consumer:** Heartbeats no longer cut short an explicit `message.extend()` (#107)
- **consumer:** Messages can be dead-lettered to a queue of the other type (FIFO or standard) (#108)
- **provisioning:** Subscriptions can move a nested filter policy to the message body scope (#109)
- **provisioning:** A topic declared by the ARN of another account or region is never created in the
  client's (#110)
- **consumer:** FIFO messages handed back unprocessed keep their retry budget (#112)
- **outbox:** The relay gives up records that can never be published instead of stalling behind
  them (#113)
- **codecs:** Containers of dataclasses and msgspec structs decode into their item types (#114)
- **payloads:** Publishing a message again with another body no longer breaks its offloaded
  payload (#115)
- **payloads:** A large message's attributes are validated before its payload is uploaded (#116)
- ARNs, assumed queue URLs and presigned URL hosts follow every AWS partition (#117)
- **routing:** `m.topic() !=` and `.is_in()` accept topic names like `==` (#118)
- **outbox:** Prepared messages for a queue named like a topic use the queue's large payload
  settings (#121)
- **outbox:** Prepared message bodies with control characters such as NUL are stored as base64, so
  that a `jsonb` outbox column takes them (#122)
- **events:** Awaitables returned by sync event hooks (a lambda calling an async function) are
  awaited (#123)
- **routing:** `functools.partial` handlers are accepted (#124)
- **consumer:** A negative or NaN retry delay raises `ValueError` before the message is marked
  settled, so that it can still be settled (#125)
- Declaring a topic or queue again with an equal envelope or codec (`CloudEvents()`, `JsonCodec()`)
  returns it instead of raising `ConfigurationError` (#126)
- **provisioning:** `create_bucket` of a topic's or queue's own `LargePayloads` creates its bucket (#127)
- **envelopes:** CloudEvents JSON keeps a JSON `null` payload instead of turning it into an empty
  body (#128)
- **payloads:** Legacy AWS extended client pointers (`SQSLargePayloadSize`, `MessageS3Pointer`) are read,
  and `SQSLargePayloadSize` is reserved when publishing (#129)
- The in-memory broker deduplicates FIFO messages per message group when the queue's
  `DeduplicationScope` is `messageGroup`, as SQS does (#130)
- The in-memory broker wakes a waiting long poll when a visibility change makes a message visible
  sooner, so a retry after 2 s arrives after 2 s instead of when the poll ends, as on SQS (#133)
- The in-memory broker refuses a `RedrivePolicy` SQS refuses (a missing target or one of the other
  queue type, a `maxReceiveCount` outside 1-1000), keeps a message in its queue when the dead-letter
  queue cannot take it, moves FIFO messages without deduplicating them, and keeps their receive
  count, so a consumer of the dead-letter queue sees the same attempt as on SQS (#134)
- Subscribing a FIFO queue to a standard topic raises `ConfigurationError` when it is declared, and
  the in-memory broker refuses it like SNS, instead of failing only when provisioning on AWS (#135)
- **consumer:** `DeadLetterPolicy(on_exhausted="retry")` runs the handler again for messages
  received past `max_attempts` instead of retrying them forever without processing them (#136)
- **consumer:** A FIFO message group no longer stays stuck after a consumer is stopped and started
  again; with `ShutdownPolicy(release_prefetched=False)`, messages still buffered once the drain
  deadline has passed are released (or left with `release_unfinished=False`) instead of being
  scheduled and cancelled (#137)
- **codecs:** The dataclass codec decodes the `NamedTuple`, `TypedDict`, enum `Literal` and bare
  `tuple`/`set` fields it writes, instead of dead-lettering such messages (#138)
- Batch publishes to SNS topics send the X-Ray trace header (`X-Amzn-Trace-Id`) when their entries
  share it, instead of leaving it out; `Client(split_batches_by_trace_header=True)` sends entries
  with different headers in separate calls. The in-memory broker keeps a batch's trace header only
  when its entries share it, like SNS (#139)
- **consumer:** A retry or a release waits for a heartbeat extension of the message that is in
  flight, which could otherwise reach SQS after it and hide the message for another visibility
  timeout (#140)
- **consumer:** `delete_offloaded_payloads` acks a copy whose payload was already deleted (#142)

### Features

- **payloads:** `Client(bucket_prefix=...)` prefixes the buckets of large payloads per environment (#132)

### Documentation

- Agents that can push open their own pull requests (#56)
- Changelog entries for the bug fixes since 0.5.0 (#119)

### Tests

- The immediate-stop tests no longer fail on slow CI runners (#105)

## [0.5.0] - 2026-10-17

### Behaviour changes

- Visibility timeouts and delays are rounded up to whole seconds, as SQS counts them: a visibility
  timeout of 0.5 s is 1 s instead of 0, and a retry after 0.7 s waits 1 s instead of none. The
  in-memory broker rounds them the same way, so sub-second timeouts behave in tests as in
  production.
- `consumer.stop()` called while a stop is in progress waits for it instead of returning at once,
  and `client.close()` stops its consumers concurrently instead of one after another.
- Declaring a queue or topic again with the same settings returns it instead of raising, and
  declaring a subscription again with different settings raises `ConfigurationError` instead of
  silently keeping the first declaration.
- On FIFO queues, the next message of a message group starts once the automatic ack of the
  previous one is confirmed, which adds a delete round trip per message of a group. A message
  whose delete failed is redelivered before the group's later messages instead of after them.
  `client.consumer(queue, strict_ordering=False)` acks in the background as before.
- Presigned URLs of offloaded payloads (`LargePayloads(reference="url" | "both")`) are valid for
  24 hours instead of 1 hour by default, so messages that wait in a queue for a while can still be
  fetched; `presign_ttl=timedelta(hours=1)` keeps the old lifetime.
- AWS calls fail (and are retried) when their response does not start within 10 seconds
  (`Timeouts(read=10)`), instead of waiting for as long as a dead connection stays open: a stuck
  delete no longer stalls a consumer, a stuck publish no longer hangs its caller. Long polls get
  at least their wait time plus 15 seconds, requests with large bodies one more second per 64 KiB
  uploaded; `Timeouts(read=None)` turns it off.
- The in-memory broker evaluates filter policies like SNS: it refuses a policy SNS would refuse
  when the subscription is created (`ProvisioningError`), and values match by type, so a numeric
  condition no longer matches a `String` attribute that holds a number, nor a string condition a
  `Number` attribute.

### Features

- **memory:** The in-memory broker filters messages like SNS (#46) (#46)

### Bug fixes

- **idempotency:** Explicit retries are no longer skipped as duplicates (#25) (#25)
- **idempotency:** The in-memory store forgets expired keys (#26) (#26)
- **publish:** FIFO batches keep their order when failed entries are retried (#27) (#27)
- **consumer:** A FIFO group's redelivery is no longer released again (#42) (#42)
- **consumer:** FIFO message groups keep their order when a delete fails (#43) (#43)
- **payloads:** Presigned URLs are valid for 24 hours by default (#44) (#44)
- AWS calls time out when no response starts within 10 seconds (#45) (#45)

### Documentation

- Highlights, design and performance sections in the README (#41) (#41)
- A shorter, easier README (#48) (#48)
- The fanferro logo in the README (#49) (#49)

## [0.4.0] - 2026-10-16

### Faster publishing and consuming

Awaitables, publishing and consuming cost much less per message (`scripts/benchmark.py` measures
it). Behaviour is unchanged, except:

- Each event loop that awaits fanferro operations holds a socket pair (two file descriptors) until
  the loop is closed; delivering results no longer starts threads.
- A panic in the Rust core raises `FanferroError` instead of `pyo3_async_runtimes.RustPanic`.
- `publish_batch()` and `send_batch()` send up to eight batch calls at once to standard queues and
  topics; FIFO destinations still get one call after another.

### Performance

- **consumer:** Pipelined settlement batches and fewer wake-ups (#15) (#15)
- **memory:** Indexed queues in the memory broker (#16) (#16)
- A leaner bridge between the Rust runtime and asyncio (#17) (#17)
- **codecs:** Faster JSON and dataclass codecs (#18) (#18)
- **consumer:** Less work per message on the event loop (#19) (#19)
- **publish:** A lighter publish path and concurrent batch calls (#20) (#20)
- **telemetry:** No span work without an OpenTelemetry SDK (#21) (#21)
- Build the HTTP client for presigned URLs on first use (#22) (#22)

### Tests

- A benchmark of publishing and consuming throughput (#14) (#14)

## [0.3.0] - 2026-10-15

### Queue and topic names are checked when they are declared

Names must follow the rules of SQS and SNS: letters, digits, `-` and `_`, a `.fifo` suffix for
FIFO resources, and at most 80 characters for a queue or 256 for a topic, including the new
`queue_prefix`/`topic_prefix` (see
[Deployment](docs/guides/deployment.md#several-environments-in-one-aws-account)). Other names
raise `ConfigurationError` before any network call. AWS and the in-memory broker never accepted
them, but MiniStack does: a name such as `orders.v1` that worked against MiniStack is now
rejected.

### Features

- Queue_prefix and topic_prefix for per-environment resource names (#12) (#12)

### Documentation

- Document AWS credential and region resolution (#10) (#10)
- A skill for pull requests, stacks and publish kits (#11) (#11)

## [0.2.0] - 2026-10-14

### Lean, fast defaults (breaking)

Without any tuning, clients and consumers now perform like a hand-tuned 0.1 configuration
([ADR 0008](docs/adr/0008-lean-defaults.md)):

- Messages are published with the **raw envelope**: the body is the encoded payload (e.g. the
  JSON document); `fanferro.id` and `fanferro.type` (typed messages) travel as message attributes,
  `content-type` only for payloads that are not JSON. CloudEvents is opt-in:
  `Client(envelope=fanferro.envelopes.CloudEvents())`. Consumers still read CloudEvents (JSON and
  protobuf), so messages from 0.1 producers keep working.
- **MD5 verification** of sent and received messages is opt-in: `Client(verify_md5=True)`.
- **`consumer.stop()` returns at once**: `ShutdownPolicy.abort_receives` defaults to `True` (running
  handlers still drain). SQS may still hand the aborted long poll up to `batch_size` messages per
  poller; they are redelivered after their visibility timeout.
- **Full receives**: a poller waits until `min_receive_batch` handler slots are free (default:
  `batch_size`; FIFO queues: 1), for at most `receive_batch_wait` (0.1 s) after the first one, and
  `prefetch` defaults to one receive batch per poller (`min(batch_size, concurrency) × pollers`).
- **Slots are freed when settlement starts**: a handler that returns hands its slot to the next
  message while the delete is in flight; settlements in progress are bounded separately.
- **Batched acks**: deletes and visibility changes wait up to `settle_linger` (5 ms) to fill a
  batch of ten, and are sent at once when every running handler awaits an explicit settlement
  in that batch.
- **Automatic acks are not awaited per message**: the engine deletes the message in the
  background (`consumer.stop()` waits for it). `consumer.stats()["processed"]` and the
  `message.processed` event count handlers that succeeded; `stats()["engine"]["messages_acked"]`
  counts confirmed deletes, and a failed delete is reported as a `message.ack_failed` event. Explicit
  settlements (`await message.ack()`...) still resolve once SQS confirmed them.
- `consumer.stop()` and `client.close()` no longer wait up to half a second for the dispatcher or
  the event pump, and events emitted just before `close()` are no longer lost.
- Per-message work in the consumer and publisher is lighter: settlement awaitables are resolved
  in batches, event checks, type names and encoders are cached, and messages are no longer copied
  while being decoded.

Migrating from 0.1:

- Upgrade consumers before producers. 0.1 consumers read 0.2 messages (typed routes, message ids
  and filter policies on `fanferro.type` work), but they do not imply JSON for raw messages:
  untyped routes see JSON scalars as `bytes`, and CloudEvents metadata (`message.source`,
  `subject`, headers) is absent.
- Services that parse fanferro messages as CloudEvents themselves keep producing them with
  `Client(envelope=fanferro.envelopes.CloudEvents())`.
- The 0.1 behaviour is one configuration away:

  ```python
  client = fanferro.Client(envelope=fanferro.envelopes.CloudEvents(), verify_md5=True)
  consumer = client.consumer(
      queue,
      min_receive_batch=1,
      prefetch=0,
      settle_linger=0,
      shutdown=fanferro.ShutdownPolicy(abort_receives=False),
  )
  ```

### Features

- **consumer:** Full receive batches (min_receive_batch, receive_batch_wait, default prefetch) (#5) (#5)
- [**breaking**] Lean defaults - raw envelope, opt-in CloudEvents and MD5 checks, immediate stop (#6) (#6)

### Bug fixes

- **consumer:** Wake the dispatcher and the event pump immediately when stopping (#2) (#2)

### Performance

- **consumer:** Free handler slots when settlement starts and bound the settling backlog (#3) (#3)
- **consumer:** Batch acks and retries (full batches at once, 5 ms linger) (#4) (#4)
- Cheaper per-message consume and publish paths (#7) (#7)

## [0.1.0] - 2026-10-12

First release.

### Features

- Rust core (`fanferro-core`) with Python bindings (`fanferro._core`, abi3 for CPython 3.12+).
- Publishing to SNS topics and SQS queues: single and batch, FIFO group ids and deduplication,
  delays, attributes, envelope headers, partial-failure retries, MD5 verification.
- Envelopes: CloudEvents 1.0 JSON (default), CloudEvents protobuf, raw, and custom Python envelopes.
- Codecs: pydantic, dataclasses, msgspec, protobuf, JSON, text, bytes, and custom codecs.
- Large payloads (claim checks) in S3 with bucket/key and/or presigned URL pointers, SHA-256
  verification, SSRF-safe URL allow-list, and AWS Extended Client format compatibility.
- Consumers: long polling with in-flight limits, prefetch, rate limiting, multiple pollers, visibility
  heartbeats, batched settlement, routing (types, headers, attributes, JSON body, topic), FIFO
  per-group ordering, handler timeouts, middleware, pause/resume.
- Failure handling: retry policies (visibility or requeue strategies, backoff), handler actions
  (`Retry`, `Requeue`, `Reject`, `Discard`), dead-letter forwarding with metadata, max-attempt limits,
  decode/unroutable policies.
- Graceful shutdown with drain/cancel timeouts, progress events, release of unfinished messages and
  protection against orphaned long polls; SIGINT/SIGTERM handling.
- Declarative provisioning of topics, queues (with dead-letter queues), subscriptions (with queue
  policies) and payload buckets: lookup, verify, create, update; drift detection; failure modes
  raise/log/ignore/fallback; KMS settings.
- Events with per-kind logging configuration and sync/async hooks; OpenTelemetry tracing, metrics
  and configurable context propagation (message attributes, CloudEvents envelope, AWS X-Ray header);
  on-demand metrics.
- Transactional outbox relay, idempotency middleware, in-memory broker for tests, `fanferro` CLI
  (`guide`, `events`, `attributes`, `version`).
- abi3 wheels for CPython 3.12+ on Linux x86_64/aarch64 (manylinux2014 and musllinux_1_2), macOS
  (arm64, x86_64) and Windows (x64; arm64 best effort), plus the sdist.
- Usage guide for AI agents shipped in the wheel (`fanferro guide`) and a copyable agent skill.
