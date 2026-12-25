# Deployment

## Processes, threads and fork

The Rust core runs a Tokio runtime with 2-4 worker threads per process (`FANFERRO_WORKER_THREADS`).
Results reach the event loop through a socket pair the loop watches: two file descriptors per
event loop that awaits fanferro operations, released after the loop is closed.
Create clients **after** forking (gunicorn/uvicorn workers, multiprocessing): a client created
before `fork()` raises `ShutdownError` in the child instead of sharing connections with the parent.
Fork before other threads create their first client, or import what they need first
(`opentelemetry`, `pydantic`...): a module that another thread is importing at that moment can never be
imported in the child, which is CPython's doing. So is a child that hangs in its first `asyncio.run()`
because another thread was making its own first one: run one before you start the threads.
Fork before other threads open connections to AWS, too: a child forked at the instant when one of them
draws random bytes for a TLS handshake finds a lock of the cryptography library (aws-lc) taken, and
hangs at its own first handshake, or as it exits (with `os._exit()` it does not). That takes bad luck,
and the `spawn` and `forkserver` start methods of multiprocessing avoid it.
fanferro's errors pickle, so one raised in a process pool worker or a multiprocessing child reaches
the parent as itself, with its attributes (see the [error reference](../reference/errors.md)).

### Threads

A client belongs to one event loop: use it, its queues, topics, consumers and messages on the thread
that runs that loop. A process may run any number of loops in threads, each with a client of its own:

```python
def worker() -> None:
    async def main() -> None:
        async with fanferro.Client(region="eu-west-1") as client:
            client.consumer(client.queue("orders"), router)
            await client.run()

    asyncio.run(main())

threads = [threading.Thread(target=worker) for _ in range(4)]
```

| From any thread | On the client's event loop only |
| --- | --- |
| `client.health()`, `client.metrics()`, `consumer.health()`, `consumer.stats()` | everything else of a client, its resources and its consumers |
| what clients of several threads share: a `MemoryBroker`, an `InMemoryIdempotencyStore`, an `InMemoryOutbox`, a `SqliteOutbox`, an OpenTelemetry provider | settling a message (`message.ack()`...) |
| | an `OutboxRelay` |

Finish setting up what the threads' clients share (a codec registry, a router) before you start them.
From another thread, hand the work to the loop:

```python
future = asyncio.run_coroutine_threadsafe(queue.send(order), loop)
result = future.result()   # blocks this thread, not the loop
```

`run()` handles signals only on the main thread: stop the consumers of other threads yourself
(`loop.call_soon_threadsafe(client.stop)`) and join the threads before the process exits. Daemon
threads end wherever they are: the messages they hold come back once their visibility timeout runs
out, and CPython itself may then hang or abort as it exits, since a thread it stops keeps the locks
it holds (rare, less so on free-threaded builds).

## Graceful shutdown

Orchestrators send SIGTERM and kill after a grace period (ECS: 30 s by default, Kubernetes:
`terminationGracePeriodSeconds`, 30 s by default). `consumer.run()` / `client.run()` handle
SIGTERM (and SIGINT): stop receiving (the long poll in flight is aborted; with
`ShutdownPolicy(abort_receives=False)` it may finish instead, ≤ `wait_time`), drain handlers,
release the rest; a second signal skips the drain. Then `client.run()` ends its outbox relays, each after the round in progress and
one more for what the last handlers added. The grace period has to cover the worst case, which at the defaults is the sum of:

* 30 seconds (`ShutdownPolicy.drain_timeout`) + 10 (`cancel_timeout`), and `wait_time` with `abort_receives=False`;
* 14 seconds for the last acks and releases while SQS does not answer (milliseconds otherwise);
* with an outbox relay, 2 x 30 seconds (`round_timeout`) while AWS does not answer (milliseconds otherwise): 114 in all;
* with a `SqliteOutbox` whose database is locked by another writer, [2 x 3 x 30 seconds (`timeout`)](patterns.md#sqlite). Another database
  that hangs can take more than a minute: set a shorter timeout in its driver. What the relay could not mark, it publishes again
  after the next start;
* what your web server takes, and threads: Python does not exit before a function in `asyncio.to_thread` has returned.

Shorten those timeouts, rather than the grace period, to get below a limit:

```python
client.consumer(queue, wait_time=10, shutdown=fanferro.ShutdownPolicy(drain_timeout=15, cancel_timeout=5))
```

Kubernetes: set the grace period above that, and avoid sending traffic during termination
(preStop hooks are not needed for queue consumers).

`run()` handles signals only while it runs. Before that, while `async with client` provisions,
SIGTERM ends an ordinary process at once, but a container's first process (PID 1) ignores it: the
worker would finish starting and work until it is killed. Let it exit, before `asyncio.run`:

```python
def exit_on_sigterm(signum: int, frame: types.FrameType | None) -> None:
    raise SystemExit(128 + signum)

signal.signal(signal.SIGTERM, exit_on_sigterm)   # client.run() replaces it
asyncio.run(main())
```

## Health checks

`fanferro.health` answers the probes of Kubernetes, ECS and load balancers, with an HTTP server or
a file. Both run on the event loop, without a dependency or a thread. Put them **around** the
client: they then answer while it provisions, and until its consumers have stopped.

```python
async with fanferro.health.serve(client, port=8080), client:
    await client.run()
```

| Request | 200 | 503 |
| --- | --- | --- |
| `GET /livez` (or `/healthz`) | no restart is needed: `client.health().healthy()` | something is stuck: restart the process |
| `GET /readyz` | the client does its work: `client.health().ready()` | it is starting, paused, backing off or stopping |

**Live** means that a restart would not help. A process that is still provisioning is live, so no
startup probe is needed; so is one that drains, and one that backs off because SQS throttles it or
the network fails: restarting every worker then makes things worse. For the same reason `async with
client` goes on provisioning for up to `Client(startup_patience=...)` (5 minutes) while AWS
throttles it; it raises, and so ends the process, for other errors, such as a missing queue.
(`Provisioning.assume()` makes no calls that could be throttled, see [provisioning](provisioning.md).)
`/livez` fails when

* the event loop is blocked: the server cannot answer, so the probe times out;
* a consumer's dispatcher, which hands messages to handlers, has not run for `max_dispatch_gap`
  (30 s by default; it runs at least twice a second);
* a consumer has received nothing for `max_receive_gap` (60 s by default; an empty long poll
  counts as a receive), and receives fail with an error that retrying cannot fix (a
  deleted queue, revoked credentials, a missing `sqs:ReceiveMessage` permission) or do not even time out. The time a
  consumer waits for free in-flight slots, the rate limiter or a resume does not count. Keep the
  gap well above the consumers' `wait_time` (20 s by default): a long poll on an empty queue
  counts only when it ends;
* a consumer stopped by itself: its start raised an error (a missing queue), or its receives kept
  failing (`max_receive_failures`, below);
* an [outbox relay](patterns.md#transactional-outbox) has waited for one answer of its store or AWS for
  `max_relay_gap` (60 s by default, and at least twice the relay's `round_timeout`, 10 minutes if that is `None`, and four times the `timeout`
  of a `SqliteOutbox`, 120 s).

**Ready** means that every consumer of the client is running, not paused, and receives, and that every
outbox relay is running and publishes. A client without consumers and relays is ready once it is
connected and provisioned. A consumer that stopped counts until it is started again, or until another
is created with its queue and name once it has stopped or is stopping: that one takes its place. One
that is not to run again leaves with `client.remove(consumer)`: a stop alone does not tell the client
whether a start follows. A relay that stopped counts until it runs again or another of its store and name does,
or until `client.remove(relay)`.
`/readyz` turns to 503

* before the consumers and relays run, and as soon as SIGTERM (or `client.stop()`) begins the shutdown, while
  the server goes on answering until handlers have drained;
* when the first receives fail, so that a rollout with a wrong queue or permission stops there (one that gets no
  answer fails only after `wait_time` + 15 seconds, and the consumer counts as ready until then);
* when nothing was received for `max_receive_gap`, whatever the reason, or the certificate SNS signs
  notifications with could not be fetched for that long from the SNS endpoint of the queue's own region (see
  [Network access](#network-access));
* while a call of an outbox relay's store fails, while a destination refuses every message of the
  relay (a missing permission or topic), and when one has accepted nothing for `max_relay_gap`. Single
  records that go nowhere do not count: watch `oldest_pending_at` for them.

A web application that takes orders into an outbox can go on doing so while SNS refuses them. If it
runs the relay or consumers itself, don't let its probes stop that: answer them [from other
figures](patterns.md#running-the-relay), or run those in a process of their own.

The server listens on every interface (IPv4 and IPv6), since probes come from outside the
container; `host="127.0.0.1"` keeps it inside. Answers say only `{"status": "not ready"}`:
the reasons, which name queues and consumers, go to the log (`fanferro.health`: a warning when the
process stops being live, information when it gets ready or stops being so), and into the answers
too with `details=True`. The server closes each connection after one answer or 5 seconds, reads at
most 8 KiB of a request and keeps at most 64 connections. A port that is taken raises
`ConfigurationError` before the client provisions. In tests, `port=0` takes a free port, which
`server.port` tells (`async with fanferro.health.serve(client, port=0) as server, client:`).

Several clients, or single consumers and relays, go into one server: `fanferro.health.serve(orders, billing)`.
A client counts with all its consumers and relays, those created later included: when the process runs only
some of them (`client.run(consumer)`), pass these instead of the client. A web application
can answer from `client.health()` in a route of its own.

### Kubernetes

```yaml
terminationGracePeriodSeconds: 60     # with an outbox relay 120 or more, see above
containers:
  - name: worker
    ports: [{name: health, containerPort: 8080}]
    livenessProbe:
      httpGet: {path: /livez, port: health}
      periodSeconds: 10
      timeoutSeconds: 5               # how long a handler may block the event loop
      failureThreshold: 3
    readinessProbe:
      httpGet: {path: /readyz, port: health}
      periodSeconds: 5
      timeoutSeconds: 5
```

A consumer whose queue is gone is restarted about 90 seconds later: `max_receive_gap`, then three
failed probes.

### ECS

ECS runs a command inside the container, and replaces the task once it has failed `retries` times.
`touch_file` touches a file every 5 seconds while the process is live (as for `/livez`), and the
command checks that the file is less than 30 seconds old. A blocked event loop, a stuck consumer and
a file left by an earlier process all show as an old file; the file is removed at the end.

```python
async with fanferro.health.touch_file(client, path="/tmp/fanferro-live"), client:
    await client.run()
```

```json
"stopTimeout": 60,
"healthCheck": {
  "command": ["CMD-SHELL", "test $(( $(date +%s) - $(stat -c %Y /tmp/fanferro-live || echo 0) )) -lt 30"],
  "interval": 10,
  "timeout": 5,
  "retries": 3,
  "startPeriod": 30
}
```

`stopTimeout` is the time to drain after SIGTERM (30 seconds unless set). Set 120, the most that Fargate allows, with an outbox relay ([why](#graceful-shutdown)). In an image without a shell (distroless), let Python check it, without importing fanferro:

```json
"command": ["CMD", "python", "-c", "import os, sys, time; sys.exit(time.time() - os.stat('/tmp/fanferro-live').st_mtime >= 30)"]
```

With `readonlyRootFilesystem`, `/tmp` cannot be written, and `touch_file` raises
`ConfigurationError` before the client provisions. The simplest way out is to use no file: serve
HTTP (`fanferro.health.serve(client, port=8080, host="127.0.0.1")`) and ask it from the command
(images such as `python:slim` have no `curl`):

```json
"command": ["CMD", "python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/livez', timeout=4)"]
```

Or mount an empty volume that the container's user can write (`"volumes": [{"name": "run"}]`,
`"mountPoints": [{"sourceVolume": "run", "containerPath": "/run/worker"}]`) and use a path in it.

### In code

`consumer.health()`, `relay.health()` and `client.health()` (the client with all of them) tell the same to
dashboards and your own endpoints, without an AWS call and from any thread:

```python
health = client.health()                # fanferro.ClientHealth; consumer.health() is a ConsumerHealth
health.healthy()                        # live: no restart needed
health.problems()                       # why not, e.g. ("consumer orders has received nothing from queue orders for 75 s: 9 receives failed (last: ResourceNotFoundError AWS.SimpleQueueService.NonExistentQueue)",)
health.ready()                          # every consumer is running, not paused, and receives; every relay publishes
health.not_ready()                      # why not, e.g. ("consumer orders is paused",)
health.consumers["orders"].last_error   # fanferro.ReceiveFailure: error_type, category, code, message, retryable, at
health.relays["outbox"].refusing        # destinations that refuse every message, with a fanferro.RelayFailure each
json.dumps(health.as_dict())            # times as ISO 8601 strings
```

`max_receive_gap`, `max_dispatch_gap` and, for relays, `max_relay_gap` are arguments of all four, and of
`serve` and `touch_file`.
What messages need from elsewhere has its own figures: `payload_failures`, since
`payload_failing_since`, and `last_payload_error` for payloads in S3, `sns_certificate_failures`,
`sns_certificate_failing_since` and `last_sns_certificate_error` for the certificate of SNS signatures in the queue's own
region, and `foreign_certificate_failures`, `foreign_certificate_failing_since` and `last_foreign_certificate_error` for those
of other regions. A run of failures ends when a fetch succeeds, or when none failed for 6 minutes.
`dead_letter_failures`, `dead_letter_failing_since` and `last_dead_letter_error` tell of a dead-letter queue that does not take
the consumer's messages, mostly for want of `sqs:SendMessage`. That run ends only when the queue takes a message, as no other
sign tells that it would, or when the consumer starts anew. It leaves the consumer `healthy()` and `ready()`, as it goes on
handling the other messages: alert on it.

Payloads, and the certificates of other regions, that cannot be fetched do not make a consumer unready, as anybody who may
send to its queue can name an object that S3 denies or a region that does not exist: alarm on the
`payload.unavailable` and `sns.certificate_unavailable` events, above all for a queue that subscribes to topics of
another region.

### Consumers that give up

By default a consumer whose receives fail keeps retrying (with backoff up to 10 s), since a queue
may be recreated or a permission granted, and a probe decides when to restart. To have the process
end instead, set `max_receive_failures`: after that many failed receives in a row, the last of which
is not retryable (the queue does not exist, access is denied; throttling and network errors are
retryable), the consumer emits `consumer.error`, stops gracefully, and `consumer.run()` and
`client.run()` (which stops its other consumers) raise that error, so the orchestrator restarts the
task:

```python
consumer = client.consumer(queue, router, max_receive_failures=5)
await consumer.run()   # raises fanferro.ResourceNotFoundError once the queue is gone for 5 receives
```

An outbox relay has `OutboxRelay(max_store_failures=N)` for its database: once calls of the store failed in
that many rounds in a row, `client.run()` stops the consumers and other relays and raises the error of the
store. By default a relay goes on trying, since databases come back. What AWS refuses never ends a relay:
its health and the log tell.

## Visibility timeout and heartbeats

Choose a visibility timeout that covers retry delays you want SQS to apply (30-60 s is typical);
heartbeats handle long processing. A short timeout recovers crashed workers' messages sooner; a long
one tolerates longer stalls (GC, network partitions) before redelivery. With `heartbeat=False` it must cover
the slowest handler and the [wait for a free one](consuming.md#visibility-and-heartbeats). The consumer's IAM policy
needs `sqs:ChangeMessageVisibility` for heartbeats (a `config.warning` names it when it is missing).

## Throughput tuning

* I/O-bound handlers: raise `concurrency` (100+ is fine on asyncio). Receives follow: while they
  come back full, extra receive loops run (up to `max_pollers`), so `pollers` rarely needs
  raising; it sets the long polls that always run, also on an idle queue.
* Keep `prefetch` low for slow handlers (prefetched messages wait while invisible).
* Use `publish_batch`/`send_batch` for bulk publishing (10 messages per API call).
* CPU-bound handlers block the event loop: offload with `asyncio.to_thread` or a process pool
  (heartbeats keep working regardless).

## Credentials and regions

Without `credentials=`, fanferro uses the default credential provider chain of the AWS SDK for
Rust. It reads the same environment variables and files as boto3 and the AWS CLI, so most setups that
work for them work for fanferro (not sessions of `aws login`, nor roles that need MFA). The first source that provides credentials wins:

1. **Environment variables**: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and optionally
   `AWS_SESSION_TOKEN`.
2. **Shared config and credentials files** (`~/.aws/config`, `~/.aws/credentials`): the profile
   passed as `profile=`, else `AWS_PROFILE`, else `default`. SSO profiles, `credential_process`
   and role profiles (`role_arn` + `source_profile`) are supported.
3. **Web identity token**: `AWS_WEB_IDENTITY_TOKEN_FILE` + `AWS_ROLE_ARN` (EKS IRSA).
4. **Container credentials**: the ECS task role, EKS Pod Identity (`AWS_CONTAINER_CREDENTIALS_*`).
5. **EC2 instance metadata (IMDS)**: the instance profile role.

Long-running consumers need no special handling: temporary credentials are loaded again well before they expire,
in the background, once for all calls of the client ([ADR 0026](../adr/0026-credentials-are-renewed-ahead-by-no-call.md)).

* **When:** 12 to 15 minutes before the expiry, or about halfway through credentials that last less than half an hour.
  Until then nobody is asked, and an idle client asks nobody at all.
* **While the source is down**, slow, or answers nonsense, calls go on with the credentials in hand, and the source is asked
  again every minute, more often towards the end. An outage of ten minutes goes unnoticed for credentials that last half an hour or longer.
* **Once they have expired**, calls wait for the source and fail with a retryable error that names
  it: consumers back off, relays keep their records, and all of them go on within seconds of its recovery, without a restart. A source that hangs holds a
  call up for about 30 seconds, and one that fails slowly for 45 at most (less with `Timeouts.operation`). A start tries longer, since provisioning retries. Credentials of
  EC2 instance roles stay in use past their expiry while the metadata service is down, as in the AWS SDKs.
* **Refused credentials** (`ExpiredToken`, `InvalidClientTokenId`) are loaded again, and the call is sent once more. When AWS refuses the new ones too, the source rests for 10
  seconds, then longer, up to a minute. So
  keys that a tool renews in the credentials file are picked up; those without an expiry are not read again before that.
* **A client keeps its identity**: the profile that `AWS_PROFILE` named as it connected, and the kind of source that its first credentials came from. Those of
  another one, which the chain would go on to, are not used: loading fails, and says so. Restart the application to change it.
* **At the start**, a source that fails or refuses the connection is asked again for half a minute or so while the client provisions, since
  the agent of EKS Pod Identity may come up after the container. An instance metadata service that refuses the connection looks like a host without
  credentials, and ends the start at once.

Alert on `credentials.load_failed`, a warning of the logger `fanferro.credentials`. It comes once as loading starts to fail,
with `expires_in` seconds left to act, and once more, with `valid=False`, when calls have no valid credentials. `credentials.recovered` ends it.
Its error says which source failed and how, and is `retryable` unless it takes a person: an SSO session that ended (`aws sso login`),
a role that may not be assumed, a profile that cannot be used. What a source printed or answered is left out, as it may hold keys.

Requests to the container endpoint, the instance metadata service and this host never go through `HTTP_PROXY` or
`HTTPS_PROXY`; those to STS and SSO do. A `credential_process` gets 30 seconds; one that hangs is not killed, so give it a timeout of its own.

Watch out: environment variables come before the files, so `AWS_ACCESS_KEY_ID` in the environment
wins over `profile=`. Pass `credentials=fanferro.Credentials(...)` to bypass the chain entirely
(emulators and tests; prefer the chain in production).

Without `region=`, the region comes from `AWS_REGION` (or `AWS_DEFAULT_REGION`), then the
profile, then instance metadata. If none provides one, connecting fails with
`no AWS region configured; pass region=... or set AWS_REGION`. The client connects lazily, on
`async with client:`, `await client.connect()` or the first operation, so this error appears
there, not when `Client(...)` is constructed. Set `region=` explicitly in multi-region code.

Without `endpoint_url=`, the SDK takes the endpoint from `AWS_ENDPOINT_URL` when it is set, as
boto3 and the AWS CLI do, else AWS's. fanferro does not infer anything else from it: a client for an
emulator still needs `verify_sns_signatures=False` (emulators do not sign SNS notifications), and `endpoint_url=` itself for
[large payloads](large-payloads.md) (S3 buckets in the path).

Without `account_id=`, fanferro looks the account id up once with STS `GetCallerIdentity` when it
needs it (topic ARNs, assumed queue URLs). Pass `account_id=` to skip that call. For
cross-account queues pass `owner_account_id=` to `client.queue`.

## Network access

fanferro calls the SQS, SNS, S3 (large payloads) and STS endpoints of the region. Consumers also
fetch, over HTTPS, the certificate SNS signs notifications and subscription confirmations with, to
verify their signatures (`verify_sns_signatures`, on by default; SNS does not sign the notifications of
FIFO topics, see [consuming](consuming.md#sns-subscriptions)): from
`https://sns.<region>.amazonaws.com/SimpleNotificationService-<id>.pem`, once per certificate,
which they then cache. In a private subnet without internet access, give the subnet a NAT gateway or
an SNS interface VPC endpoint (`com.amazonaws.<region>.sns`, with private DNS), as for SNS API calls.

When the certificate cannot be fetched (a timeout, a refused connection, an error of the endpoint),
the message [goes back to its queue](failure-handling.md#when-s3-or-sns-cannot-be-reached), for about an hour in all before
it reaches the dead-letter queue; the consumer emits `sns.certificate_unavailable` (a warning, at most
once a minute for the queue's region and once for all others) and `consumer.health()` reports the failures. While the endpoint of the queue's own region fails, the consumer
is not [ready](#health-checks) either, so that a rollout into a subnet without a way out to SNS stops there. An interface VPC
endpoint leads to its own region only: topics of other regions need a NAT gateway.

A queue that gets only direct sends and raw deliveries needs no certificate. Set `sns_unwrap=False` on its consumers where SNS
cannot be reached: else whoever may send to the queue can make them unready with one message shaped like a
notification.
Where SNS cannot be reached and only your topics may send to the queue (its queue policy, see
[consuming](consuming.md#sns-subscriptions)), `Client(verify_sns_signatures=False)` turns the check
off.

## Least privilege

Use `Provisioning.assume()` (or `existing()` with read permissions) in production services and
manage infrastructure with IaC; reserve `ensure()` for development, tests and services that own
their queues. See [Provisioning → IAM permissions](provisioning.md#iam-permissions).

## Upgrading fanferro

During a rolling deployment two versions of fanferro work side by side, and after a rollback the old
one finds what the new one wrote. A version reads every format that earlier ones wrote: messages,
dead letters, idempotency keys and outbox rows. Before each release every version since 0.10.1 is
run against the new one, both ways. First do what "Before you upgrade" or "Breaking changes" of each version in between
says in the [changelog](https://github.com/kalaspuff/fanferro/blob/main/CHANGELOG.md): from 0.10,
consumers need a route to SNS and the names of other services' payload buckets, and a PostgreSQL
outbox store copied from the guide needs its table changed.

An old version may not read what a newer one writes. So upgrade in this order, and roll back in the
reverse one:

1. **consumers** and Lambda functions, with whoever redrives or peeks at dead-letter queues;
2. **outbox relays**, which send what applications stored;
3. **publishers**, and applications that `prepare()` messages.

What a consumer cannot read goes to its dead-letter queue with `message.decode_failed` (unless
`on_decode_error` says otherwise), and `redrive()` brings it back once the consumer is upgraded. A
row that a relay cannot read stays in the table, with an error in the log; a relay of 0.11 sends
none of the others either until it is upgraded.

The rows add up: from 0.11, read those of 0.12 to 0.15 too, like the notes for each version below.

| From | What needs the order |
| --- | --- |
| 0.15 | Nothing, unless messages have 98 attributes and no publisher's id: consumers of both versions read each other's copies, also after a rollback. With such messages, upgrade whoever calls `redrive()` first and roll them back last, once no consumer of this version runs: a redrive of 0.15 can move such a message again and again while its handler fails (where it goes back as a copy, as with `strategy="requeue"`), as it does not recognise the dead letters of this version. And 0.15 gives no reason to one that it dead-letters after this version sent it back: pass `redrive()` the queue. |
| 0.14 and before | Consumers of queues with messages that have no publisher's id (from boto3, S3, EventBridge and other AWS services, not from fanferro, but for CloudEvents and Tomodachi's envelopes while their payload or certificate cannot be fetched): **stop the old ones before the new ones start. If you cannot, upgrade them all to 0.15.0 first, beginning with whoever calls `redrive()`, and then to this version.** While 0.14 and 0.15.0 run side by side, neither finds the other's claim on a copy that 0.15.0 sent back: if the worker that has it crashes, outlives its visibility or cannot delete it, the other version may run it beside that worker, or once more. So a handler that must never run twice needs the stop. Copies that this version sends back to the queue name the first SQS id of such a message (`fanferro.sqs-id`), so that `message.id` stays. Consumers before 0.15 give each copy another `message.id`, so they find no idempotency claim and may run a message beside the worker that holds it, or once more. That concerns `idempotent()` with its default key or a `key=` that reads `message.id`, and tables of your own keyed on `message.id`. And where SNS delivers without raw delivery, they do not unwrap such a copy: a handler that takes any type gets SNS's document as its body, and others leave it to `on_unroutable`. Whoever calls `redrive()` belongs to them: a redrive before 0.15 may move such a message a second time if it is dead-lettered again. |
| 0.13 | No message or row needs it, but upgrade consumers first all the same, all of a queue's at once if you can: one of 0.13 still gives up messages past `max_attempts` that no handler has seen. Relays before publishers: a row close to the size limit may name trace attributes that the relay is to leave out if they do not fit (`trace_attributes`); one of 0.13 does not know that and may refuse the message as too large. |
| 0.12, 0.11 | Nothing but one kind of outbox row: relays before 0.13 give up a message with a `Number` attribute of more than 128 decimal places, such as `1.5E-128`. |
| 0.10 | Dataclass fields of type `timedelta` are ISO 8601 durations since 0.11.0, which 0.10 refuses ([message formats](message-formats.md#codecs)). Relays of 0.10 take ten attributes in a message, nine beside an offloaded payload: they give up a row with more, which stays in the table. Consumers of 0.10 dead-letter a message of ten attributes or more without the reason, and `redrive()` does not know where it came from: pass it the queue. |

While both versions run:

* An outage of S3, the SNS endpoint, an idempotency store or a schema registry uses up a message's
  attempts sooner. Later versions [try again for about an
  hour](failure-handling.md#when-s3-or-sns-cannot-be-reached). Consumers before 0.13 give up at once
  or within seconds, and after some minutes where the certificate of an SNS notification is
  missing; each receive of either version counts. `redrive()` brings back what they dead-lettered,
  but with `on_exhausted="discard"` or `on_decode_error="discard"` they delete such messages: use
  `"dead_letter"` until all are upgraded.
* A version before 0.13 that deletes a subscription leaves the topic's permission in a queue policy
  that a later one wrote. It allows more than it needs to, never less; `prune_topic_permissions()`
  of the later version removes it.
* 0.10 keeps an idempotency key for a message id of over 200 characters under another name than
  later versions, so a message with such an id may be processed once by each.

### Rolling back to 0.14

Consumers of 0.14 do not recognise the copies of messages without a publisher's id that later ones sent back, neither those left in the
queue nor those in the dead-letter queue: one that was handled and could not be deleted runs again. Those of 0.16 and later they do not even
read where SNS delivers without raw delivery: roll back to 0.15.0 there, which reads all of them. If it has to be 0.14, or a handler must never run twice:

1. stop the publishers, and let the consumers empty the queue: nothing visible, in flight or delayed;
2. redrive the dead-letter queue with the later version and let the consumers finish. Check each message that is in it after that, or that you leave there, before you redrive it with 0.14: was it handled already? Leave those that SNS wrapped and that have the attribute `fanferro.sqs-id` to a later version, as 0.14 cannot read them;
3. stop the consumers, then start those of 0.14.

Where publishers cannot be stopped, as with S3 or EventBridge, give `idempotent()` on 0.14 a key that knows the first id. For all other messages
it is the default key, but for ids of over 200 characters:

```python
def first_id(message: fanferro.Message[object]) -> str:
    first = message.raw_attributes.get("fanferro.sqs-id")
    if first is not None and isinstance(first.value, str):
        return f"{message.queue}:{first.value}"
    return f"{message.queue}:{message.id}"
```

### What each version changed

Since 0.16, all copies that a consumer sends back to its queue keep the `message.id`, also where SNS wrapped the message and where it has 98 attributes:

* **Messages without a publisher's id go back as copies** where 0.15 sent them back themselves: while another worker holds their claim, and with
  `strategy="requeue"` while the store is out. So neither uses up `maxReceiveCount`. But a copy waits for 15 minutes at most, so with `strategy="requeue"` they are given up after about 27 minutes without the store at the defaults, not after an hour, as [others are](failure-handling.md#when-a-store-or-a-registry-is-out). And `message.requeued` tells of it
  instead of `message.retry_scheduled`. As for all messages, this is on standard queues, with `sqs:SendMessage` on the queue, not in a Lambda function with
  `report_batch_item_failures=False`, and not with a `key=` that reads `message.sqs_message_id`: there they still go back themselves.
* That changes how such messages behave with `idempotent()`. **Give their consumers, Lambda functions included, `sqs:SendMessage` on the queue** (and `kms:GenerateDataKey` and `kms:Decrypt` where it has a KMS key of your own), or a `config.warning` tells that
  they go back themselves. With `strategy="requeue"`, which needs it for every retry, there is no such way out: without it they come back after each visibility timeout while the store is out,
  and are given up within minutes at the defaults. Each copy has a new `sqs_message_id` and starts at one receive. While another worker holds the claim they are tried
  every `retry_delay`, which 0.15 doubled each time: raise it if you set it to a second or so. And one that kills its worker does so
  [more often](failure-handling.md#a-message-that-crashes-its-workers) before it is given up. With `on_exhausted="retry"` or `max_attempts=None` not even SQS gives it up any more while copies are sent: it runs again
  after each claim, until you remove it.
* **A message whose copy would have more than 100 attributes goes back itself**, with its delay. That is one with 100 attributes, or 99
  and no publisher's id (or one that only an envelope of your own, written in Python, finds in the body). `strategy="requeue"` failed for 100, and gave the copy of 99 another `message.id`. A `config.warning` says so
  once, as the receives count towards `maxReceiveCount`.
* A dead letter with 98 attributes of its own and a `fanferro.sqs-id` has no `fanferro.attempt`: `dead_letter_info.attempt` tells it.

Also since 0.16, a message whose visibility ran out while a handler had it is no longer handed on to a third consumer beside the second:

* **`await message.retry()`, `requeue()` and `release()` raise `LeaseError` after that on standard queues**, where they returned before
  ([visibility and heartbeats](consuming.md#visibility-and-heartbeats)), and no copy is sent. On FIFO queues all three raised an `AwsError` already, as SQS refused them. `requeue()` raises `LeaseError` there now, without
  a copy that would run beside the message; the other two still raise `AwsError`. A handler has nothing to do about it: the message comes back by itself, without
  the delay it asked for. What follows the call does not run, though, and a handler that lets the error out counts as failed (`message.failed`), so catch
  `fanferro.LeaseError` where that matters (on FIFO queues `fanferro.AwsError` too). Two things stay as they were: at the last attempt `retry()` and `requeue()` send the message to the dead-letter queue where `on_exhausted` says so
  (on a FIFO queue they raise an `AwsError` then, as SQS refuses the delete, and the message is in both queues), and nothing changes in Lambda, where the consumer does not know when the visibility runs out. A handler that raises instead has `message.ack_failed` beside its `message.failed` on standard queues.
* **Look for such handlers before you upgrade:** `lease.lapsed` names the messages whose visibility ran out, but for those that their handler extended again with `message.extend()`, and not in Lambda (`leases_lapsed` in
  `consumer.stats().engine` counts them; since 0.11). They need heartbeats, a longer visibility timeout or a longer `Heartbeat(max_duration=...)`: a second consumer runs their messages
  in any version.
* **A stop that comes that late has `message.release_failed` instead of `message.released`** on standard queues.
  `release_failures` in `consumer.stats().engine` rises with it, and `retry_failures` and `requeue_failures` with the late calls of handlers.
* On a standard queue, a message that was extended once more after its visibility ran out, or whose last extension SQS did not answer (as when it cannot be reached), can still be retried or released (not requeued), but stays hidden for a whole visibility timeout at least.
* `idempotent()` no longer drops its claim when a handler fails after `lock_ttl`, as another worker may have claimed the message by then.

And since 0.16, some numbers and runs differ:

* **`failed` in `consumer.stats()` rises** where handlers call `message.retry()` or `message.requeue()` at the last attempt: these count now, as their `message.failed` always told.
* `retried` and `discarded` leave out settlements that a stop cut off and SQS then refused, and `retried` those that came after the visibility ran out. `messaging.client.consumed.messages` includes messages whose payload
  was still being fetched at a stop, and subscription confirmations of SNS. `message.dropped` comes only once SQS deleted the message.
* **`redrive()` and `delete_messages()` can return `unreached=None` with `ok` false** where 0.15 said that nothing was left: when the network lost the answer to a receive
  shortly before the end of the queue, SQS may hide messages that the run did not see. A refused connection counts as such, so there may be none. `fanferro dlq redrive` and `fanferro dlq delete` say so and exit with an error. Run it again after the
  visibility timeout ([redrives](failure-handling.md#poison-messages-and-redrive)).
* A FIFO consumer whose failing message comes back together with others of its group receives one message at a time for up to an hour, not
  15 minutes ([FIFO queues](consuming.md#fifo-queues)): expect less throughput there for longer after such a failure.
* A handler that outlives the stop of its consumer sends no copy any more: `message.requeue()` and `message.dead_letter()` raise `ShutdownError` as before, but the message comes back once, not twice.

Since 0.15, options and headers are checked, and what fanferro tells of its messages has changed:

* **Options of a wrong type are refused** when they are set, with `TypeError` (`ConfigurationError` where an option has a set of choices): also text
  from the environment where a number or a boolean belongs, `1` for a boolean, `5.0` or a numpy integer for an integer, `None` where the
  option does not take it, a single class, a union or a list for `retry_on` and `dead_letter_on` (write `(ValueError,)`), lists for the options of
  `Propagation`, numbers as values of an `attributes` mapping, a generator for a sequence, an `async def` for `classify`, `naming` or the `key` of
  `idempotent()`, and a `Mock()` without a `spec=` for a policy. Create your clients, consumers and policies once in a test
  before you deploy. A `classify` that returns something else than a decision or `None` is reported as `consumer.error`, and the default rules decide.
* **A header whose name starts with `fanferro.`** raises `ValidationError` with the envelopes that send headers as message attributes, `Raw` among them. Pass `type=` instead of a header `fanferro.type`.
* **Error rates rise** while a stop cuts handlers off, as such a handler is an error in its span and in `messaging.process.duration`, and where
  batches fail in part, as the span of such a batch is one. They fall where duplicates are skipped, which are no errors.
* **Counts rise:** `retried`, `discarded`, `messaging.client.consumed.messages` and the events `message.released` include messages that were left out.
  A failed delete has one `message.ack_failed` instead of two in some cases, without `consumer` and `message_id`. A message that could not be handed back
  has `message.release_failed` (new) alone: alert on it beside `message.ack_failed` and `consumer.error`.
* More entries of a batch to a FIFO destination can fail: a group stops at a message that cannot be encoded. A redrive or a delete on a FIFO
  queue may take a minute or two longer, and is not `ok` while messages wait behind those that others hold.
* An outbox store of your own that has `release()` may get it for failed records instead of `mark_failed()`, once its failing calls have taken half a second in a
  round: their rows get no attempt and no error then.
* In Lambda, an invocation with `idempotent()` whose handler is cut off may take up to 0.25 seconds longer: leave `timeout_margin` at its default of 1 second, or above.
* Roles that were written by the guides of 0.14 or before may lack [permissions](provisioning.md#iam-permissions): for KMS keys of your own, for publishers that offload
  with `reference="url"` or `"both"`, for Lambda functions and for `delete_messages()`.

Since 0.14, a message is given up only once a handler has had it, unless it is far past `max_attempts`. That changes what a
handler has to stand:

* **A message runs again past `max_attempts`** when it comes back and the consumer did not see its last attempt end: after a
  crash, a kill, or a stop whose drain ended before the handler did, or when another process had it. `max_attempts=1` never
  meant "at most once", and now each deployment may show it: a handler that must not run twice needs [a record of its
  own](failure-handling.md#at-most-once). Consumers of the version before left no such record, and what the last of them
  held comes back after it is gone. So for as long as the queue keeps messages after that (4 days by default), also reject
  `message.attempt > 1` where the record is new, once it is written ([as in the recipe](failure-handling.md#at-most-once)). Don't redrive
  dead letters from their time unchecked: those arrive as attempt 1, without a record.
* **A message that crashes its workers** does so [more often](failure-handling.md#a-message-that-crashes-its-workers) than
  `max_attempts`: `max_attempts` + 5 times on a standard queue and 20 times on a FIFO queue (twice `max_attempts` if that is
  more), unless SQS moves it before. With a `DeadLetterQueue` of the defaults on a standard queue that is 5 times, also with
  `max_attempts=1`, where it was once. Where that is too often, lower `max_receive_count` if the queue has a
  redrive policy (on a FIFO queue not below twice `max_attempts`, for the messages behind one that fails; those received together with one that
  crashes can be dead-lettered unseen at any value: check for them and redrive them), and `max_attempts` on
  a standard queue without one or with an idempotency store. With an
  idempotency store it is `max_attempts` + 5 times on a standard queue whatever `max_receive_count` says, as those that wait
  for a claim go back as copies, if the consumer may send to its queue. With a `key=` that reads `message.sqs_message_id` they go back themselves: 5 times
  at the defaults, 2 with a `DeadLetterQueue` of the defaults. On a FIFO queue it is about 9.
* **SQS moves messages that the consumer used to give up**: one past `max_attempts` goes on until the queue's `maxReceiveCount`,
  and then arrives in the dead-letter queue without a reason and without a `message.dead_lettered` event. Alarm on that
  queue's length, not on the event alone.
* `await message.requeue()` on the last attempt applies `on_exhausted` at once, as `raise Requeue` does. It sent one more
  copy, which was given up when it arrived.
* A message that `retry()`, `requeue()` or `dead_letter()` was to hand back, and that a policy dropped instead, is not marked as
  processed by `idempotent()`: sent again, it runs.
* With `auto_ack=False` and `idempotent()`, a message that its handler leaves unsettled [runs again](patterns.md#idempotent-consumer-inbox).
  It was taken for processed, and its next delivery deleted.
* Consumers of 0.13 with `on_exhausted="discard"` delete what they give up unseen while both versions run: deploy them with
  `"dead_letter"` before you upgrade, and it can be redriven (not unchecked, if a handler must not run twice).

Other changes of 0.14 that an application may notice:

* On FIFO queues, a consumer that receives a message for the third time together with others of its group takes [one message at a
  time](consuming.md#fifo-queues) for 15 minutes or longer. That limits quick handlers to some 200 messages a second at the
  defaults; raise `max_pollers` or `concurrency` if that is too few.
* A handler that runs an outbox relay gets a `RuntimeError`, and `run_until_idle()` raises what made its consumer fail.
  `pause()` before a start, or in between two, holds until `resume()`. A stop reaches a `run()` whose task has not begun.
* A relay that is to stop gives a store that does not answer [30 seconds](../reference/life-cycle.md#outbox-relay), then cancels
  the call and publishes again what it could not mark. If the round's `round_timeout` ran out in the call, it is made twice, and the stop can take over a minute. A store whose own calls take longer needs a longer `timeout`.
* In Lambda, one event may reach a batch route in several batches. A payload that S3 is slow to deliver goes back for 10 seconds
  to 45 minutes, which counts as an attempt, instead of holding the invocation. A handler that does not end
  when it is cancelled no longer holds it either.
* `handler_timeout` no longer covers the time in which an idempotency store marks a message as processed.
* `redrive()` lists messages whose visibility ran out before they were moved in `not_moved`: run it again for them. A filter with
  so low a `max_per_second` that ten messages take longer than `visibility_timeout`, in a role without
  `sqs:ChangeMessageVisibility`, meets this in every run.
* `fanferro.testing.dispatch()` runs the handler for a message up to five attempts past `max_attempts` (on FIFO queues up to
  attempt 20, or twice `max_attempts`), where it was given up at once.
* A message that the dead-letter queue refused, and that comes back without attempts left, is forwarded again by the same
  process with the reason and error of its last attempt. It got `maximum attempts exceeded` as its reason, and `on_exhausted="discard"` deleted it.
* With `delete_offloaded_payloads=True`, a message whose payload object no longer exists comes with a warning, `payload.missing`,
  which names the object: it is acked as a duplicate, [but may be lost](large-payloads.md#cleanup).
* A message that is too large for its trace context goes out without that instead of raising `MessageTooLargeError`.

Since 0.13, `client.run()` runs the outbox relays of its client. An application that still runs one in a task of its own gets a
`RuntimeError` from whichever starts second. In a web application that is a task nobody awaits before the shutdown: orders
are taken, and no consumer runs. Alarms that count `receive.failed` events no longer fire, as there is one a minute at most for the same error:
count `consumer.stats().engine.receive_errors`.

Since 0.13, `prepare()` refuses what its own client could not send. An application that prepares
messages over the size limit has to give `large_payloads=` to that client too, not to the relay's
alone.

## Several environments in one AWS account

When environments share an account (a dev environment per developer, several dev stacks,
staging), give the client the environment's prefixes. fanferro prepends them to the name of every
queue and topic the application declares, dead-letter queues included, and to every name passed
as a string (`client.subscription`, `client.consumer`, `topic.subscribe`, `queue.subscribe_to`,
`dead_letter_queue=`, `DeadLetterPolicy(queue=...)`):

```python
env = os.environ["APP_ENV"]
client = fanferro.Client(
    queue_prefix=f"{env}-",
    topic_prefix=f"{env}-",
    bucket_prefix=f"{env}-",
    large_payloads=fanferro.LargePayloads("my-app-payloads"),  # AWS: staging-my-app-payloads
)

orders = client.topic("orders")  # AWS: staging-orders
worker = client.queue(
    "orders-worker",  # AWS: staging-orders-worker
    dead_letter=fanferro.DeadLetterQueue("orders-worker-dlq"),  # AWS: staging-orders-worker-dlq
)
client.subscription("orders", "orders-worker")  # the same handles as above
consumer = client.consumer("orders-worker", handle)  # the same queue
events = client.queue("events.fifo")  # AWS: staging-events.fifo
audit = client.topic("shared-audit", prefixed=False)  # shared by all environments
```

* The prefix is prepended as is (no separator is added) and may only contain letters, digits,
  `-` and `_`. Write names without it everywhere: fanferro never checks whether a name already
  starts with the prefix, so `client.queue("staging-orders")` becomes `staging-staging-orders`.
* `prefixed=False` on `client.queue`, `client.topic` or `DeadLetterQueue` opts a resource out:
  one that all environments share, or one named by someone else (another account's queue, for
  example). A name passed as a string always gets the prefix, so pass such resources as
  handles: `client.subscription(audit, worker)`. `DeadLetterPolicy(queue=...)` takes a name, so
  a shared dead-letter queue is declared on its queue instead.
* Every environment that declares a shared resource provisions it with its own spec. Declare
  it the same way everywhere, or let one environment own it. A shared queue's dead-letter queue
  is usually shared too, so opt both out; otherwise each environment points the queue's
  redrive policy at its own dead-letter queue:
  ```python
  archive = client.queue(
      "shared-archive",
      prefixed=False,
      dead_letter=fanferro.DeadLetterQueue("shared-archive-dlq", prefixed=False),
  )
  ```
* A queue given by `url=` or a topic given by `arn=` is never prefixed: the URL or ARN already
  names the resource.
* Everything after the declaration uses the AWS name, prefix included: `queue.name`,
  `client.queues` and `client.topics`, events and logs, provisioning reports, OpenTelemetry spans
  and metrics (`messaging.destination.name`, so dashboards show one series per environment), the
  default consumer name, dead-letter metadata, and the `destination_name` of prepared (outbox)
  messages. Matchers compare AWS names as well: `m.topic() == orders.name`.
* An outbox record holds the ARN or URL of its destination, so a relay publishes to the
  environment the message was prepared in. It finds the destination's settings (such as
  `large_payloads`) by the prefixed name, though, so give the relay's client the same prefixes as
  the publisher's, `bucket_prefix` included: the relay uploads large payloads.
* The prefix counts toward the AWS limits: at most 80 characters for a queue name and 256 for a
  topic name, a `.fifo` suffix included. fanferro checks every name when it is declared, before
  any network call, and the error says what to shorten:
  `queue name '...' (prefix 'staging-' + '...') is 83 characters; SQS allows 80 - shorten the prefix or the name`.
* `bucket_prefix` is prepended to the bucket of every `LargePayloads` setting, the client's and
  those of topics and queues; `LargePayloads(..., prefixed=False)` opts a shared bucket out (then
  give each environment its own key prefix: `prefix=f"{env}/fanferro/"`). S3 bucket names are
  global and stricter than queue names: the prefix may only contain lowercase letters, digits,
  `-` and `.` and must start with a letter or a digit, and the bucket name, prefix included, is
  checked against the 63 characters S3 allows when it is declared. Consumers read payloads only
  from the buckets their own client offloads to (prefix included) unless
  `PayloadFetch(allowed_buckets=[...])` lists others, so a consumer of another environment's, or
  another service's, payloads lists their buckets there; otherwise those messages fail to decode
  (`message.decode_failed`).

The prefix also scopes IAM permissions to one environment. A role for staging (account
`123456789012`) that publishes, consumes and looks resources up:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "sqs:GetQueueUrl", "sqs:GetQueueAttributes", "sqs:ListQueueTags", "sqs:SendMessage",
        "sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:ChangeMessageVisibility"
      ],
      "Resource": "arn:aws:sqs:*:123456789012:staging-*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "sns:Publish", "sns:GetTopicAttributes", "sns:ListTagsForResource",
        "sns:ListSubscriptionsByTopic", "sns:GetSubscriptionAttributes"
      ],
      "Resource": "arn:aws:sns:*:123456789012:staging-*"
    }
  ]
}
```

Offloaded payloads and encryption with keys of your own take permissions on the bucket and the keys, which this role does
not have. Where an environment provisions its own resources, add the create and update actions from
[Provisioning → IAM permissions](provisioning.md#iam-permissions). Without
`account_id=` the client also calls STS, which needs a route to it but no permission.
Choose prefixes that do not start with another environment's prefix: `dev-*` also matches the
resources of `dev-eu-`.

## Lambda

A Lambda function with an SQS event source mapping consumes a queue with
`fanferro.aws_lambda.sqs_handler`: Lambda receives the messages, and fanferro processes each record
of the event as a consumer processes a message it received (SNS notifications are unwrapped,
offloaded payloads downloaded, base64 undone, envelopes unwrapped; then the attempts check,
routing, codecs, middleware, the handler, and the retry and dead-letter policies), concurrently up
to `concurrency` (FIFO queues: in order per message group).

```python run
import fanferro

client = fanferro.Client(source="urn:service:billing")    # at module level: reused while warm
payments = client.queue("payments", dead_letter=fanferro.DeadLetterQueue("payments-dlq"))
router = fanferro.Router()


@router.route(PaymentCaptured)
async def book(payment: PaymentCaptured) -> None: ...


handler = fanferro.aws_lambda.sqs_handler(client, router, queue=payments)  # handler(event, context)
```

The function returns `{"batchItemFailures": [...]}`, so the event source mapping must report batch
item failures (`FunctionResponseTypes: ["ReportBatchItemFailures"]`; without it Lambda ignores the
response and deletes every record of an invocation that returned, retried ones too). For a mapping
without it, pass `report_batch_item_failures=False`: an invocation with failed records then raises
`BatchItemFailuresError`, and the whole batch comes back. Don't use `Requeue` or
`RetryPolicy(strategy="requeue")` there: the original comes back beside its copy when another record of its batch fails.

| Outcome of a record | Response | Effect |
| --- | --- | --- |
| acked (handler returned), discarded, duplicate | not listed | Lambda deletes it |
| dead-lettered (`Reject`, exhausted retries, decode errors) | not listed | fanferro forwarded a copy to the dead-letter queue first (with `fanferro.dead-letter`); without one, `on_missing_queue` applies |
| requeued | not listed | fanferro sent a copy with the next attempt number first |
| retried (an exception, `Retry`) | listed | its visibility timeout is set to the retry policy's backoff (`ChangeMessageVisibility`; if that fails, it comes back after the queue's visibility timeout) |
| released | listed | it comes back at once |
| not settled (`auto_ack=False`), settlement failed | listed | it comes back after the queue's visibility timeout |
| handler still running `timeout_margin` (1 s) before the invocation times out | listed | the handler is cancelled and has failed (`HandlerTimeoutError`): retried with the policy's backoff, or dead-lettered after its last attempt |
| payload or certificate not fetched, or idempotency store silent, by then | listed | it goes back [as in any consumer](failure-handling.md#when-s3-or-sns-cannot-be-reached): for 10 seconds, 80 seconds, 11 minutes and 45 minutes, then `on_exhausted` |
| handler not started by then for another reason | listed | released: it comes back at once |
| FIFO: a later record of a group with a listed or requeued record | listed, unprocessed | the group comes back in order |

* The handler keeps one event loop between invocations, and with it the client's connections; Rust
  events and running event hooks are flushed before each invocation returns. In code that runs an
  event loop already (tests, async adapters), `await handler.handle(event, context)`.
* A cancelled handler has a quarter of a second to end. One that is still at it then (a slow clean-up, a caught
  `CancelledError`, a blocking call in a thread) no longer holds the response: Lambda freezes it with the environment, and it
  goes on during the next invocation, while its record may be delivered again. Keep clean-ups short.
* An invocation whose handlers are cut off ends up to 0.9 seconds later (0.7 with `auto_ack=True`) while clean-ups are slow or SQS or an idempotency store does not
  answer. A `timeout_margin` below its default of 1 second may leave too little for that: the function then times out, and all its records come back.
* Each record is handled as soon as its own payload is there. A batch route waits for the event's other records while one
  is still to come, but no longer than `Batch.max_wait`, and not in the second half of the invocation's time; what comes
  later forms another batch.
* The queue is resolved the first time records of it arrive (a cold start), like a consumer's,
  with its dead-letter queue (`DeadLetterPolicy(queue=...)`, the declaration's, or the redrive
  policy's target). Without `queue=`, the handler takes the queue each record names
  (`eventSourceARN`): a declared queue of that name, or the queue as it exists.
* On a FIFO queue, use a `BatchSize` of 1 in the event source mapping. In a larger batch the messages behind a failing one are
  received with it each time. SQS counts that, and another execution environment cannot know that no handler had them: when their
  turn comes, their first failure is their last. (A consumer receives [one message at a time](consuming.md#fifo-queues)
  in that case; a function cannot.) `maxReceiveCount` should be at least twice `max_attempts` there.
* An invocation that Lambda throttles, or that dies before the handler, is a receive too and so counts as an attempt, unseen:
  reserve enough concurrency, and allow a few attempts more than the handler needs.
* Keep `RetryPolicy.max_attempts` at most the redrive policy's `maxReceiveCount`, as for consumers,
  and the queue's visibility timeout at least six times the function timeout (AWS's advice:
  Lambda may retry an invocation of a batch that is still invisible).
* Besides what the event source mapping needs (`sqs:ReceiveMessage`, `sqs:DeleteMessage`,
  `sqs:GetQueueAttributes`), the function's role needs `sqs:GetQueueUrl` (queue resolution, unless
  the queue is declared with `Provisioning.assume()`), `sqs:ChangeMessageVisibility` (retry
  backoff), `sqs:SendMessage`, `sqs:GetQueueUrl` and `sqs:GetQueueAttributes` on the dead-letter queue (`sqs:SendMessage` also on the queue for `Requeue` and for messages that go back
  [untried](failure-handling.md#when-s3-or-sns-cannot-be-reached)),
  `s3:GetObject` and `s3:ListBucket` on payload buckets (claim checks; `s3:DeleteObject` with `delete_offloaded_payloads`),
  `sns:ConfirmSubscription` with `auto_confirm_subscriptions`, and `kms:Decrypt` for encrypted queues (also
  `kms:GenerateDataKey` for those it sends to).
* Test functions with `fanferro.testing.invoke_sqs_handler(handler, queue)`, which receives a
  batch, invokes the handler and deletes what it did not report, like the event source mapping
  (see [testing](testing.md#lambda-functions) and `examples/lambda_function.py`).

Publishing from Lambda needs nothing special: publish in a handler (it runs on the handler's
loop), or create the client outside the function's handler and `asyncio.run(...)` the publish per
invocation.
