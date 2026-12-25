# fanferro usage guide (for developers and AI agents)

fanferro is an asyncio library for Amazon SNS + SQS with a Rust core. This guide is the canonical,
compact reference for writing applications with it. Print it with `fanferro guide` (or
`python -m fanferro guide`), and with `fanferro guide <topic>` the full guide on one topic, installed
with fanferro too: read the one your task is about, such as `patterns` (the PostgreSQL outbox store,
inbox, fan-out), `deployment` (IAM policies, probes, shutdown, Lambda), `provisioning`,
`failure-handling`, `consuming`, `testing`, `large-payloads`, `observability` or
`aws-notifications` (`fanferro guide -h` lists them).

## Rules of thumb

1. **One `fanferro.Client` per process** (per event loop, if threads run several: rule 8), created
   after any `fork()`, used as `async with client:`.
2. **Declare resources once** (`client.topic`, `client.queue`, `client.subscription`) next to the
   client, with an explicit `Provisioning` policy. Use `Provisioning.ensure()` only where the
   application owns the infrastructure (dev, tests, self-contained services); otherwise
   `Provisioning.existing()` (default) or `Provisioning.assume()` with infrastructure as code.
   A declared resource that is missing raises `fanferro.ProvisioningError` when the client
   provisions it (`error.report.status == "missing"`), not `ResourceNotFoundError`.
3. **Name message types explicitly and version them**: `@fanferro.message_type("billing.invoice_paid.v1")`.
4. **Handlers must be idempotent.** Delivery is at least once. Use the queue with `message.id` (stable across
   producer retries) as the idempotency key; prefer the inbox pattern (dedup row in the same DB
   transaction) or `fanferro.idempotency.IdempotencyMiddleware`.
5. **Publish from DB transactions with the outbox** (`topic.prepare()` + `OutboxRelay`), never
   "commit then publish" for business-critical events.
6. **Always give queues a dead-letter queue** (`dead_letter=fanferro.DeadLetterQueue(...)`) and keep
   its `max_receive_count` at least `RetryPolicy.max_attempts` (5 and 5 by default), and at least
   twice it on FIFO queues (their default is 20; see Ordering). fanferro sends rejected messages there itself: the consumer's
   role needs `sqs:SendMessage` on the dead-letter queue. Without it they come back until SQS moves them after
   `max_receive_count` receives, without a reason, while the consumer stays healthy and ready: alert on `message.dead_letter_failed` too, or on
   `dead_letter_failing_since` of `consumer.health()`.
7. **Return to ack, raise to retry.** Raise `fanferro.Reject` for permanent errors (dead-letter now),
   `fanferro.Discard` for messages that should not have arrived (logged as a warning; return for
   routine skips), `fanferro.Retry(delay=...)` for "not yet". Messages that do not decode or that
   no route matches are dead-lettered too (`DeadLetterPolicy`).
8. **Do not block the event loop** in handlers: use async clients or `await asyncio.to_thread(...)`.
   A client, its queues and its messages belong to one event loop: with several loops in threads,
   give each its own client, and reach one from another thread with
   `asyncio.run_coroutine_threadsafe(...)`.
9. **Attributes are for routing and filtering, not for data**: at most 100 per message, of which
   fanferro uses 1-2 by default for JSON bodies and up to 4 for binary ones such as protobuf (`fanferro.id`, plus `fanferro.type` for typed messages,
   `content-type` for non-JSON payloads and `fanferro.encoding` for binary bodies sent
   base64-encoded; +1-2 for trace context). Messages are raw by default (the body is the JSON
   document); use `Client(envelope=fanferro.envelopes.CloudEvents())` when consumers need
   CloudEvents metadata (`source`, `subject`, headers inside the body). Services on tomodachi, or with a protobuf
   envelope of their own: `fanferro guide message-formats`. Notifications and events of AWS (S3, SES, EventBridge,
   CloudWatch alarms, ECS, Auto Scaling, Lambda dead letters) are recognised, unwrapped and typed by default: annotate the
   handler with a class of `fanferro.aws` (`S3Event`, `SesBounceNotification`, `EcsTaskStateChange`...), or with your model of
   an EventBridge event's `detail`, and read `fanferro guide aws-notifications` for the classes, their types and the queue
   policy that S3 or a rule needs.
10. **Test with `fanferro.testing.memory_client()`**, end to end with MiniStack.

## Minimal service

```python run
import asyncio

from pydantic import BaseModel

import fanferro


@fanferro.message_type("billing.invoice_paid.v1")
class InvoicePaid(BaseModel):
    invoice_id: str
    amount_cents: int


client = fanferro.Client(
    source="urn:service:billing",  # region and credentials come from the environment
    provisioning=fanferro.Provisioning.ensure(),  # this service owns its resources; else existing()
)
events = client.topic("billing-events")
ledger = client.queue(
    "ledger-updates",
    dead_letter=fanferro.DeadLetterQueue("ledger-updates-dlq", max_receive_count=10),
)
client.subscription(events, ledger, filter_policy={"fanferro.type": ["billing.invoice_paid.v1"]})

consumer = client.consumer(
    ledger,
    concurrency=20,
    retry=fanferro.RetryPolicy(max_attempts=5, backoff=fanferro.Backoff.exponential(initial=2, maximum=300)),
)


@consumer.route(InvoicePaid)
async def record_payment(event: InvoicePaid) -> None: ...  # idempotent side effects


async def main() -> None:
    async with client:  # connects and provisions declared resources
        await client.run()  # runs all consumers; SIGTERM → graceful drain


if __name__ == "__main__":
    asyncio.run(main())
```

Publishing from a web handler (client created at startup, shared):

```python
result = await events.publish(InvoicePaid(invoice_id="inv-1", amount_cents=1299), attributes={"tenant": "acme"})
```

## API map

| Task | API |
| --- | --- |
| Connect | `fanferro.Client(region=..., endpoint_url=..., credentials=fanferro.Credentials(...))`; without `endpoint_url=` the SDK reads `AWS_ENDPOINT_URL` like boto3; an emulator (MiniStack, LocalStack) also needs `verify_sns_signatures=False`: it does not sign SNS notifications |
| Network | consumers fetch the certificate of SNS signatures over HTTPS from `sns.<region>.amazonaws.com`: a private subnet needs a NAT gateway or an SNS interface VPC endpoint, else SNS-wrapped messages are retried for about an hour, then dead-lettered (`sns.certificate_unavailable` event, `consumer.health()`; not ready while the endpoint of the queue's own region fails, but those of other regions, which a sender can make up, do not count); `verify_sns_signatures=False` only when nothing but your topics may send to the queue |
| Declare | `client.topic(name, attributes=TopicAttributes(...))`, `client.queue(name, attributes=QueueAttributes(...), dead_letter=DeadLetterQueue(...))`, `client.subscription(topic, queue, filter_policy=...)` (raw message delivery by default: the queue gets the message as published, attributes included) |
| Provision now | `async with client:` (waits while AWS throttles, up to `startup_patience`, 5 minutes: no retry loop of your own) or `await client.provision()` |
| Publish | `await topic.publish(obj, **options)`, `await queue.send(obj, **options)` (typed: `TopicPublishOptions`/`QueuePublishOptions`; not with an `OutgoingMessage`) |
| Batch | `await topic.publish_batch([...])`, `await queue.send_batch([...])` |
| Prepare (outbox) | `prepared = await topic.prepare(obj)`, `prepared.to_json()`, `await client.publish_prepared(prepared)` |
| Consume | `consumer = client.consumer(queue, ...)`, `@consumer.route(Type)`, `await consumer.run()` |
| Route | `fanferro.Router()`, `router.route(Type, when=matchers..., priority=...)`, `router.default` |
| Batch handler | `@consumer.route(Type, batch=fanferro.Batch(max_size=100, max_wait=0.5))` on `async def h(messages: list[fanferro.Message[Type]]) -> fanferro.BatchResult \| None` (return `None` = ack all, raise = fail all, `BatchResult(failed=...)` = fail some) |
| Type names | `client.types.name_of(InvoicePaid)` (`"billing.invoice_paid.v1"`, for filter policies) |
| Idempotent consumer | `client.consumer(queue, middleware=[fanferro.idempotency.idempotent(store)])` (see Idempotency) |
| Settle manually | `await message.ack() / retry(delay=) / requeue() / dead_letter(reason) / release() / discard(reason)` (settles when called; await the returned `Settlement` for SQS's confirmation). After the message's visibility ran out (a handler that outlives it without heartbeats), `retry`, `requeue` and `release` raise `LeaseError`: nothing to do, the message comes back by itself |
| Dead-letter queue | `await queue.dead_letter_queue.peek(limit=20)` (`message.dead_letter_info`, `message.source`; the messages are invisible while the peek runs, and each peek counts as a receive), `await dlq.redrive(max_per_second=50)` back to each message's source (the one SQS recorded, or a recorded `source` whose redrive policy names the DLQ) with a fresh retry budget, each once: a message that fails again while it runs stays in the dead-letter queue and is listed in `.not_moved`, so `.ok` is false (`to=`, `limit=`, `reset_attempts=False`; a failed receive, or SQS refusing the deletes or every send (a missing permission or KMS key), raises `RedriveError`, whose `.result` says what was moved; grant `sqs:DeleteMessage` on the DLQ before another run, since each run without it copies up to ten more messages); only some messages: `await dlq.redrive(types=[OrderPlaced, "billing.invoice_paid.v1"], reason="retries exhausted")`, `await dlq.delete_messages(types=[...], dry_run=True)`, then without `dry_run` (the others are counted in `.skipped`, hidden while it runs; on a FIFO queue check `.unreached`); shell: `fanferro dlq stats\|peek\|redrive\|delete --queue-url URL` (`--type T`, repeatable; `delete` only shows what it would delete without `--yes`). Prefer these to SQS's own "Start DLQ redrive" (`StartMessageMoveTask`): without a destination it fails for messages fanferro dead-lettered (`CouldNotDetermineMessageSource`), and with one it moves them but keeps `fanferro.attempt`, so a requeued message does not get its full `max_attempts` again |
| Observe | `client.on("message.*", hook)`, `LoggingConfig(...)`, `Telemetry(...)`, `client.metrics().consumers[name].engine.messages_acked`, `consumer.stats().processed` (`.failed` counts handler calls that raised, `Retry` included, and `message.retry()` or `.requeue()` at the last attempt; `.retried`, `.discarded`), `(await queue.approximate_count()).visible` (typed objects; `.as_dict()` for a dict) |
| Health checks | `async with fanferro.health.serve(client, port=8080), client: await client.run()` answers `/livez` (or `/healthz`: no restart needed) and `/readyz` (consumers and outbox relays running and working) with 200 or 503, from before provisioning until the consumers stopped; ECS command checks: `fanferro.health.touch_file(client, path="/tmp/fanferro-live")` and a command that checks the file's age (`fanferro guide deployment`). Put them around the client; don't write a server of your own. In code: `client.health().healthy()` / `.problems()` and `.ready()` / `.not_ready()` (why not), `consumer.health().last_error`, `.receive_gap`. A stopped consumer keeps the client not ready, as it may start again: after stopping one for good, `client.remove(consumer)` (the same goes for an outbox relay). A throttled consumer stays live but is not ready; so does an outbox relay whose store fails or whose topic refuses everything (`relay.health()`, `client.health().relays`), while a relay stuck in a round is not live; `max_receive_failures=N` makes `run()` raise a receive error that is not retryable instead of retrying forever |
| Test | `fanferro.testing.memory_client()`, `fanferro.testing.build_message(obj)`, `consumer.run_until_idle(pending=True)` (also waits for retries and delays), `testing.drain(queue)`, `testing.consume_until(consumer, cond)`, `testing.wait_for(cond)`, `testing.record_published(client)`, `testing.peek(queue)` |
| Consume in AWS Lambda | `handler = fanferro.aws_lambda.sqs_handler(client, router, queue=queue)` (SQS event source mapping with `ReportBatchItemFailures`); test with `fanferro.testing.invoke_sqs_handler(handler, queue)` |

Publish options (keywords or `fanferro.OutgoingMessage`): `type`, `attributes`, `headers`, `id`,
`time`, `subject`, `source`, `data_schema`, `content_type`, `group_id` (FIFO), `deduplication_id`,
`delay` (queues), `sns_subject` (topics), `codec`, `envelope`, `trace_header`. Pass them either as
keywords or on an `OutgoingMessage`, never both (`TypeError`). Every set of keyword options is a
TypedDict in `fanferro.options` (`TopicPublishOptions`, `QueuePublishOptions`, `ConsumerOptions`,
`SubscriptionOptions`, `ProvisioningOverrides`, `ClientOptions`): type checkers report misspelt
options, and options shared by several calls can be typed with them
(`worker: fanferro.ConsumerOptions = {"concurrency": 20}`, then `client.consumer(q, h, **worker)`).

Type checkers: fanferro is tested with pyright (strict), mypy (`--strict`), ty and pyrefly.
`@consumer.route(OrderPlaced)` takes handlers of `OrderPlaced` or `Message[OrderPlaced]` (or a
supertype, `Message[Any]` or a union: the body is still decoded into `OrderPlaced`, so one handler
of `Message[A | B]` can serve `route(A)` and `route(B)`) and type checkers reject others; the decorated handler is a positional
callable to them (`await on_order(order)` in tests). Install stubs of message classes' packages
(`types-protobuf`). Details: `fanferro guide type-checkers`.

Consumer options: `concurrency`, `prefetch`, `batch_size`, `min_receive_batch`,
`receive_batch_wait`, `wait_time`, `pollers`, `max_pollers`, `rate_limit`, `visibility_timeout`,
`heartbeat`, `retry`, `dead_letter`, `shutdown`, `handler_timeout`, `ordering`, `strict_ordering`,
`envelopes`, `middleware`, `auto_ack`, `settle_linger`, `sns_unwrap`, `auto_confirm_subscriptions`,
`delete_offloaded_payloads`, `max_receive_failures`, `name`: `help(fanferro.Consumer)` describes each, and
every class and function of fanferro documents its options in its docstring. For throughput, raise
`concurrency`: receives follow (extra receive loops run while receives come back full), so `pollers`
rarely needs changing. `client.run()` stops on SIGTERM/SIGINT: receiving stops, running handlers get
`ShutdownPolicy.drain_timeout` (30 s) to finish, then they are cancelled and their messages released;
give the container 60 s to stop (120 s with an outbox relay). At worst it takes `drain_timeout` + `cancel_timeout` (10 s) + 14 s, and
twice the relay's `round_timeout` (30 s), plus what your web server and a database that hangs take: lower these to fit
a shorter limit. A handler learns of the stop as it begins from `client.on("consumer.stopping", hook)`, to start nothing
that it could not finish. Options and policy fields in seconds (and `delay=` in
publishes, `Retry`, `Requeue` and settlements) also take a `timedelta`.

## Credentials and region

Leave `credentials=` unset in production: fanferro then uses the AWS SDK default provider chain,
which reads the same environment variables and files as boto3 and the AWS CLI. First match wins:

1. `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_SESSION_TOKEN` environment variables
2. `~/.aws/config` and `~/.aws/credentials`: profile from `profile=`, else `AWS_PROFILE`, else
   `default` (SSO, `credential_process` and role profiles work)
3. Web identity: `AWS_WEB_IDENTITY_TOKEN_FILE` + `AWS_ROLE_ARN` (EKS IRSA)
4. Container credentials: ECS task role, EKS Pod Identity
5. EC2 instance metadata (instance profile)

Temporary credentials are renewed in the background well before they expire, and calls go on with the ones in hand
while their source is down: write no refresh or restart logic. Alert on the event `credentials.load_failed` (a warning
of the logger `fanferro.credentials`; `valid=False` once calls fail). Environment credentials win over
`profile=`. Region: `region=`, else `AWS_REGION` / `AWS_DEFAULT_REGION`, else the profile, else
instance metadata; a missing region fails when the client connects (`async with client:` or the
first operation), not in `Client(...)`. Endpoint: `endpoint_url=`, else `AWS_ENDPOINT_URL` (as
for boto3), else AWS. A client for an emulator (MiniStack, LocalStack) also needs
`verify_sns_signatures=False`, which fanferro does not infer from the environment:
`fanferro.Client(endpoint_url=url, verify_sns_signatures=False)` when `url` is set. `account_id` is looked up with STS when unset. Use
`credentials=fanferro.Credentials("test", "test")` only for emulators and tests.

## Several environments in one AWS account

```python
env = os.environ["APP_ENV"]  # e.g. "staging"
client = fanferro.Client(queue_prefix=f"{env}-", topic_prefix=f"{env}-")
orders = client.topic("orders")  # AWS name: staging-orders
worker = client.queue("orders-worker", dead_letter=fanferro.DeadLetterQueue("orders-worker-dlq"))
client.subscription("orders", "orders-worker")  # names given as strings get the prefix too
audit = client.topic("shared-audit", prefixed=False)  # shared by all environments
```

Write every name without the prefix: fanferro adds it to every queue and topic name, dead-letter
queues and names passed as strings included, and never checks whether a name already has it.
Queues given by `url=` and topics given by `arn=` are never prefixed. Pass `prefixed=False`
resources as handles, and give a shared queue's `DeadLetterQueue` `prefixed=False` too (otherwise
every environment rewires the queue's redrive policy). `queue.name`, `client.queues`, events,
metrics and outbox records carry the prefixed name: compare with `topic.name` in matchers
(`m.topic() == orders.name`) and give an outbox relay the same prefixes. Names are checked when
declared: letters, digits, `-`, `_`, a `.fifo` suffix, at most 80 characters for queues and 256
for topics, prefix included. `bucket_prefix=f"{env}-"` does the same for the buckets of
`LargePayloads` (`prefixed=False` for a shared bucket; lowercase, at most 63 characters).

## Handler signatures

```python
@consumer.route(OrderPlaced)
async def a(order: OrderPlaced) -> None: ...  # body only


@consumer.route(OrderPlaced)
async def b(message: fanferro.Message[OrderPlaced]) -> None:  # message + metadata
    message.body, message.id, message.type, message.attempt, message.attribute("tenant"), message.headers


@consumer.default
async def c(message: fanferro.Message[bytes]) -> None: ...  # anything whose envelope and payload can be read
```

Handlers that need dependencies (a database pool, an API client) are closures registered without the
decorator syntax:

```python
from typing import Protocol


class Stock(Protocol):
    async def reserve(self, order_id: str) -> None: ...


def reserve_stock(stock: Stock) -> fanferro.Handler[OrderPlaced]:
    async def handle(order: OrderPlaced) -> None:
        await stock.reserve(order.order_id)

    return handle


def wire(consumer: fanferro.Consumer, stock: Stock) -> None:
    consumer.route(OrderPlaced)(reserve_stock(stock))  # tests pass a fake Stock
```

`fanferro.Handler[T]` is `Callable[[T], Awaitable[None]]`: `Handler[OrderPlaced]` takes the body,
`Handler[fanferro.Message[OrderPlaced]]` the whole message, and `route(OrderPlaced)` accepts both
(and rejects a handler of another type). `fanferro.BatchHandler[T]` is the same for batch routes
(`Callable[[list[T]], Awaitable[BatchResult | None]]`). Annotate factories, registries and helpers
that take handlers with them.

Annotations are read at run time: import the types a handler takes outside `if TYPE_CHECKING:`.

Supported body types: pydantic models (and `list[Model]`, discriminated unions), dataclasses,
`msgspec.Struct`, protobuf messages, `dict`/`list` (JSON), `str`, `bytes`; anything else via a
custom `Codec`.

Bulk work (database inserts, bulk indexing, batch APIs) gets several messages per call with a
batch route; each message still goes through decoding and middleware on its own:

```python
@consumer.route(OrderPlaced, batch=fanferro.Batch(max_size=100, max_wait=0.5))
async def store(messages: list[fanferro.Message[OrderPlaced]]) -> fanferro.BatchResult | None:
    failed = await db.insert_orders([message.body for message in messages])  # positions that failed
    return fanferro.BatchResult(failed)  # None acks all; raising fails all
```

`BatchResult({message_or_position: error})` gives each failed message its error (`Reject` →
dead-letter, `Retry(delay=...)`, any exception → retry policy); `result = fanferro.BatchResult()`
then `result.fail(message, error)` builds one. A batch handler that raises fails the whole batch with
that error (`Reject` dead-letters all of it, `Discard` drops it, others follow the retry policy), ignoring a `BatchResult` it was
building: catch the error and fail the messages it concerns instead. `concurrency` counts batch calls;
`prefetch` grows to fit `max_size` unless set explicitly. On FIFO queues a batch holds at most one
message per group. A batch holds the messages of one route: for several types that go to one bulk
API, register a batch route per type (each handler typed `list[fanferro.Message[ThatType]]`) around
a helper generic in the type (`async def index[T](messages: Sequence[fanferro.Message[T]])`). Test with `await fanferro.testing.dispatch_batch(router, [msg1, msg2])`.

## Routing recipes

```python
from fanferro import matchers as m

router = fanferro.Router()
router.route(OrderV2, when=m.header("schemaversion") >= 2, priority=10)(handle_v2)
router.route(OrderV1)(handle_v1)
router.route(when=(m.attribute("tenant") == "acme") & m.body("order.express").exists())(express)
router.route(when=m.topic() == "returns")(from_returns_topic)  # not with raw delivery, see below
router.default(log_unknown)
consumer = client.consumer(queue, router)
```

Matchers compare two texts as text, ordering included (`"10" < "9"`, `"007" != "7"`), and by value
when either side is a number (text that reads as a number included): compare a version with a
number, `m.header("schemaversion") >= 2`, not with `"2"`.

SNS names the topic (`m.topic()`, `message.topic_arn`) only in deliveries of subscriptions without raw
delivery (`raw_message_delivery=False`). It signs the notifications of standard topics, which consumers
verify, but not those of FIFO topics: there `message.topic_verified` is `False`, and whoever may send to
the queue, or publish to a topic it subscribes to with raw delivery, can have written the name. Don't
grant anything by it; pass `sns_unwrap=False` to consumers of queues that only get raw deliveries (they
then confirm no subscriptions either). A verified topic can still be one of the same name in another
account: compare the whole ARN where that matters.

Typed routes match by message type name (and aliases). Messages without a type (from boto3 or
other producers) only match the default route and `when=` routes without a type, as a type and `when=` must both match:
`@router.route(when=m.message_type().missing())`, where the handler's annotation says what to decode.

## Failure handling recipes

| Situation | Do |
| --- | --- |
| Downstream temporarily down | let the exception propagate (retried with backoff) or `raise fanferro.Retry(delay=30)`; each retry (`Retry`, `Requeue` and a raised exception alike) counts toward `max_attempts`, so size `max_attempts` and `Backoff` for the longest outage to ride out, or `consumer.pause()` while the downstream throttles everything |
| Invalid message forever | `raise fanferro.Reject("reason")` → dead-letter queue with metadata (the reason is logged and stored with the message: no personal data in it) |
| Message that should not have arrived | `raise fanferro.Discard("reason")` (logged as a warning); for routine skips (a type or prefix the handler ignores) just return |
| Body does not decode into the route's type | nothing: dead-lettered with the decode error (`DeadLetterPolicy(on_decode_error=...)`) |
| No route matches (an unknown type, or a message without a type that no `when=` or default route takes) | nothing: dead-lettered (`DeadLetterPolicy(on_unroutable="discard")` drops them instead) |
| Retries used up | dead-lettered (`DeadLetterPolicy(on_exhausted=...)`); `RetryPolicy(max_attempts=None)` retries until SQS's redrive policy moves the message |
| Many transient errors | `consumer.pause()`; `consumer.resume()` later |
| Retry long sequences without SQS redrive interfering | `RetryPolicy(strategy="requeue")`, on standard queues only (it breaks FIFO order); delays up to 15 minutes; needs `sqs:SendMessage` on the queue itself |
| Certain exception types are permanent | `RetryPolicy(dead_letter_on=(ValidationError,))` |
| Slow handlers | nothing: heartbeats keep the message invisible (up to 12 h); set `handler_timeout` to bound it. Don't pass `heartbeat=False`: a handler slower than the visibility timeout then runs twice at once |
| A handler waits minutes for something outside (a confirmation, an outage to end) | wait in the handler: it costs no attempt and no receive, unlike every way to hand the message back. Raise `concurrency` to the messages that may wait (hundreds are fine), limit the scarce call with a semaphore of your own, and store progress so that another process can go on: a stop that outlasts `drain_timeout` cuts the wait off, which counts as an attempt |
| A call that must not be made twice (a card without idempotency keys) | record the attempt before the call and reject a message that has one: `fanferro guide failure-handling`, "At most once". `max_attempts=1` and `idempotent()` do not promise it |

## Ordering

Use FIFO resources (`"name.fifo"`) and a group id per entity:
`client.topic("ledger.fifo", group_id=lambda m: m.body.account_id)`. Same-group messages are
processed sequentially, each after the previous one's delete is confirmed (`strict_ordering=False`
acks in the background: faster, but a failed delete reorders the group); publishing the same `id`
twice within 5 minutes is deduplicated. Group ids, deduplication ids and the message `id` (the
deduplication id by default) must be 1-128 ASCII letters, digits and punctuation (no spaces);
others raise `ValidationError` before sending.

A failing message holds its group back while it is retried: the group's later messages, received
with it, are handed back unprocessed, and SQS counts those receives toward the queue's
`maxReceiveCount` (from its third receive on, the consumer therefore receives one message at a time for 15 minutes to an hour). A FIFO queue's `DeadLetterQueue` therefore defaults to `max_receive_count=20`
(consumers warn below twice `RetryPolicy.max_attempts`); raise it where many consumer processes come and go while
messages of a group fail, or SQS may move the messages behind them to the dead-letter queue unprocessed. Not with
`on_exhausted="leave"`, where a higher count moves more of them unprocessed once many processes share the queue: use
`batch_size=1` or `on_exhausted="dead_letter"` there. A
message whose retries run out is dead-lettered and its group goes on without it: where later
messages depend on it (balances, state machines), retry it for longer (`max_attempts`, `Backoff`)
and alert on `message.dead_lettered`.

## Large messages

`fanferro.Client(large_payloads=fanferro.LargePayloads(bucket="...", reference="both"))` offloads
messages above 256 KiB (body plus attributes, or above a queue's lower maximum message size) to S3
and sends a pointer (bucket/key and/or presigned URL). Consumers fetch transparently. The bucket
must exist: create it with infrastructure as code (or `LargePayloads(create_bucket=True)` creates it
while provisioning; `memory_client()` creates it in tests), with an S3 lifecycle rule on the prefix
(expiring well after the queue's retention period). Payloads over 64 MiB (`LargePayloads.max_bytes`,
what consumers download by default: `PayloadFetch.max_bytes`) raise `MessageTooLargeError` before
anything is uploaded; raise both together for larger ones (`None`: up to S3's 5 GiB).
`delete_offloaded_payloads=True` (point-to-point queues only) deletes the object on ack and
acks a copy whose object is gone as a duplicate (`message.duplicate`): it would also drop a message
whose object expired or was deleted for another reason, so alarm on `payload.missing`, which names the object. Settings per destination: `client.topic(name, large_payloads=LargePayloads(...))` (and
`client.queue`) override the client's, which suits a publisher module that another service
imports. Consumers fetch presigned URLs from S3
endpoints only (`PayloadFetch(allowed_url_hosts=[...])` for other hosts) and read (or delete)
payloads only in the buckets their client offloads to itself (its `large_payloads` and those of
its topics and queues): a consumer of payloads that other services offload sets
`fanferro.Client(payload_fetch=fanferro.PayloadFetch(allowed_buckets=["their-bucket"]))` (`["*"]` for any bucket), or their messages fail
to decode. S3 calls for payloads require the bucket to belong to the client's own account
(`ExpectedBucketOwner`): a bucket of another account of yours needs
`LargePayloads(bucket_owner="111122223333")` on publishers and
`PayloadFetch(bucket_owners={"their-bucket": "111122223333"})` on consumers, or they get
`AccessDenied`. Grant consumers `s3:GetObject` and `s3:ListBucket` on the payload buckets only (without
the latter S3 calls a missing object denied). A payload that is
gone, or in a bucket the consumer does not allow, is a decode failure: the message is dead-lettered at once. When S3 cannot be reached, fails
or denies access (KMS too), the message goes back to its queue for longer each time and is dead-lettered after its
`max_attempts`, about an hour by default: alarm on the `payload.unavailable` event, and
`await dlq.redrive()` what an outage of hours left there.

## Transactional outbox

```python
prepared = await events.prepare(InvoicePaid(...))  # inside the request
async with db.transaction():
    await db.execute("INSERT INTO invoices ...")
    await db.execute(
        "INSERT INTO outbox (id, message, fifo_group) VALUES ($1, $2, $3)",
        prepared.message_id,
        prepared.to_json(),
        prepared.fifo_group,  # None for standard topics and queues
    )

fanferro.outbox.OutboxRelay(client, MyPostgresOutbox(pool))  # any OutboxStore; belongs to the client from now on
async with fanferro.health.serve(client, port=8080), client:
    await client.run()  # runs the relay beside the consumers, or alone; SIGTERM ends both in order
```

`prepare()` refuses what `publish()` of that client would refuse before calling AWS: a message over the size limit
without `large_payloads=` raises `fanferro.MessageTooLargeError` (a `ValidationError`) before the transaction, so
answer the user's request with an error then. The payload is uploaded by the relay: give its client the same
`large_payloads=`.

Don't run the relay in a task of your own or restart it: `client.run()` does, retries through outages of AWS
and the database, and marks the last round before the client closes. A web application that runs the
relay itself puts `asyncio.create_task(client.run(install_signal_handlers=False))` inside `async with client:`
and calls `client.stop()` before it awaits that task (`stop()` reaches a run whose task has not begun too).
Pass `client.run()` no targets: `client.run(consumer)` leaves the relay out, and nothing is published.
Its readiness is `client.health().connected`, so that it takes orders while AWS is away, and its liveness
`client.health().healthy(max_receive_gap=math.inf)`, as a restart does not bring back a queue. Neither tells that messages wait or that
the run has failed: export `client.health().not_ready()` as a metric and alert on it.
A process that only relays creates its client like the application's (`large_payloads=`, prefixes), with
`auto_provision=False`, so that it starts while AWS is away.

Don't design the store yourself: `fanferro.outbox.SqliteOutbox("shop.db")` is one for SQLite
(`await outbox.create_table()`, then `outbox.add(connection, prepared)` in your transaction),
`fanferro guide patterns` has the table and class for PostgreSQL, and `InMemoryOutbox` is for tests. For
another database, implement `OutboxStore` (`help(fanferro.outbox.OutboxStore)` has its rules:
`claim_batch(limit)`, `mark_published(ids)`, `mark_failed(record, error)`,
`mark_abandoned(record, error)` and the optional `release(records)`). Test any store you copy or
write against its real database; a failure names the rule it breaks (the group rule and leases
are what hand-written stores get wrong):

```python
async def test_outbox_store(pool: asyncpg.Pool) -> None:  # an empty outbox in a test database
    async def add(message: fanferro.PreparedMessage) -> None:
        await pool.execute(
            "INSERT INTO outbox (id, message, fifo_group) VALUES ($1, $2, $3)",
            message.message_id,
            message.to_json(),
            message.fifo_group,
        )

    await fanferro.testing.check_outbox_store(lambda: MyPostgresOutbox(pool, lease=5), add, lease=5)
```

Transactions that add events to the same FIFO group must run one at a time (lock the row the events
are about first): the one that commits first is sent first, whatever its row number.

In tests, run a
round with `await relay.run_once()` (it returns how many records it published); a failing publish:
`with broker.fail("sns:Publish", code="Throttling", times=2):` around the rounds (see Testing).

`prepare()` encodes the message and needs no network call once the client has provisioned the
topic (inside `async with client:`); the first prepare of a topic not yet resolved (a client never
entered, `auto_provision=False`) resolves it first, so prepare before opening the database
transaction, not inside it. `prepared.fifo_group` is a key of the destination and the group
(`"topic:ledger.fifo:acct-1"`), for the claim column, not the group id itself. A relay publishes up
to eight FIFO groups of a destination at once: records keep their order within a group, not across groups. `record_published(client)` records messages when they are prepared, so in outbox tests
look at the queues (`peek`, `drain`) to see what the relay published.

A relay that dies between publishing and marking publishes those records again (at least once, with
the same `message.id`), and the records it had claimed wait until its lease ends. A round ends after
`OutboxRelay(round_timeout=30)` seconds, also when AWS or the database hangs: keep it below the
store's lease. Marking has no such limit until the relay is to stop or is cancelled: it then cancels a call of the store after
30 seconds, or 5 more than twice the store's `timeout` attribute if that is longer (set it on a slow store of your
own), so set a timeout in the database driver. A destination that accepts nothing is tried less and less often (up to
10 seconds apart, or twice the time a try takes while others work), and the others go on. A record that is
refused for what it is (invalid, too large) `OutboxRelay(max_attempts=10)` times is given up and
kept. Everything else waits until it can be published, a missing permission or topic included.
A record given up, a destination that refuses every message and a store that fails are events
(`client.on("outbox.*")`) and logged; OpenTelemetry gets `fanferro.outbox.oldest_pending_age`,
`refusing`, `store_failures` and `abandoned`. `relay.health()` tells: `not_ready()` why it does not
publish, `oldest_pending_at` since when a record waits; `client.health()` and the probes include it.

## Idempotency

```python
from datetime import timedelta

dedup = fanferro.idempotency.idempotent(ttl=timedelta(hours=1))  # in-memory store: one process only
worker = client.consumer(queue, middleware=[dedup])
```

The middleware claims a key (`"<queue>:<message.id>"`; `key=` to change it) before the handler
runs (`ttl`: 7 days by default, for shared stores; the in-memory store holds the keys of the
last `ttl`, 100,000 at most (`max_entries`), so give it an hour: duplicates usually arrive within minutes), marks it completed when the handler succeeds, and acks later copies without running the
handler (`message.duplicate`, `consumer.stats().duplicates`). A copy that arrives while another
consumer holds the claim is postponed by `retry_delay` (30 s; `idempotent(retry_delay=1)` in
tests). A claim lasts `lock_ttl` (15 minutes): make that longer than the handler can run, or a copy runs beside it; the
message of a crashed worker waits as long. While the store is out, messages go back for longer each time, for about an hour until they are dead-lettered
(a call of the store may take 10 s). With `auto_ack=False`, a message left unsettled keeps its claim until it is settled or comes back. Several processes need a shared store: implement `fanferro.idempotency.IdempotencyStore`
(`claim`, `complete`, `release`) on Redis, DynamoDB or SQL. For exactly-once *effects*, use the
inbox pattern instead: insert `f"{message.queue}:{message.id}"` into a processed-messages table in the same database
transaction as the handler's writes, and return without doing anything when it is already there.
`message.id` is the publisher's id (stable across its retries); messages without one (AWS
notifications, other producers) get the SQS message id (that of the first, in copies sent back to the queue), which differs between AWS's own duplicate
notifications: key those on the body (the key function gets the decoded message, of every route
of the consumer). A key must differ from message to message: one made of an attribute that is missing
(`message.attribute(...)` is `None`) is the same for all, and every message after the first is deleted as a duplicate:

```python
def upload_key(message: fanferro.Message[Any]) -> str:
    event = message.body
    if isinstance(event, fanferro.aws.S3Event) and event.records:  # S3 sends one record per notification
        record = event.records[0]
        return f"s3:{record.bucket.name}/{record.object.key}/{record.object.sequencer}"
    return message.id


uploads = client.consumer(queue, middleware=[fanferro.idempotency.idempotent(key=upload_key)])
```

## Observability

```python
client = fanferro.Client(
    logging=fanferro.LoggingConfig(levels={"message.processed": logging.INFO}, disabled=["receive.*"]),
    telemetry=fanferro.Telemetry(),  # with opentelemetry-sdk configured: spans + metrics + propagation
)


@client.on("message.dead_lettered")
async def alert(event: fanferro.Event) -> None: ...
```

Alert on: `message.dead_lettered` and `message.dead_letter_failed`, the length of dead-letter queues (SQS moves messages there
without an event), `lease.lapsed` (handled twice), `payload.unavailable`, `client.health().not_ready()` for minutes,
more `message.duplicate` than you expect, and `config.warning`: a warning, mostly logged only once per process, it often names the
cause of messages that go missing without an error.

Async hooks are bounded: at most `client.events.max_pending_hooks` (1,000) run at once (later
events skip them and are reported as `events.dropped`), and `client.close()` cancels hooks still
running after `client.events.flush_timeout` (5 s); still give network calls in hooks a timeout.

Telemetry needs `opentelemetry-api` (`fanferro[otel]`) and an OpenTelemetry SDK the application
configures. Spans: `publish <topic>` or `send <queue>` (producer) and `process <queue>` (consumer,
a child of the producer's span, so a message's processing is in its publisher's trace;
`Telemetry(consumer_span_parent="link")` starts a linked trace instead). Tests give the client
their own providers rather than set OpenTelemetry's global ones, which can be set only once:
`Telemetry(tracer_provider=provider, meter_provider=meter_provider)` with an SDK `TracerProvider`
around an `InMemorySpanExporter` and a `MeterProvider` with an `InMemoryMetricReader`. Counters on
demand: `client.metrics().client` (publishes, offloaded payloads...) and `.consumers[name]`.

Event kinds: `fanferro events`. Trace context carriers: message attributes and the AWS X-Ray trace
header (written and read by default), CloudEvents envelope (read by default)
(`fanferro.Propagation(inject=..., extract=...)`).

## Testing

```python
from fanferro.testing import build_message, dispatch, drain, memory_client, record_published


async def test_handler() -> None:
    await record_payment(InvoicePaid(invoice_id="i", amount_cents=1))  # plain function call
    message = build_message(InvoicePaid(invoice_id="i", amount_cents=0))
    with pytest.raises(fanferro.Reject):
        await validating_handler(message)
    # transport metadata: attempt=, receive_count=, group_id=, topic= (name or ARN), sent_at=...
    late = build_message(InvoicePaid(invoice_id="i", amount_cents=1), attempt=4, topic="billing")


async def test_router() -> None:
    # the consumer's routing, decoding, middleware and failure handling for one message, no broker
    result = await dispatch(router, InvoicePaid(invoice_id="i", amount_cents=0), dead_letter_queue=True)
    assert result.outcome == "dead_lettered"  # result.calls: the settlement calls
    # batch routes: dispatch_batch(router, [m1, m2]) hands them over in one batch, one result each


async def test_flow() -> None:
    client = memory_client()  # in-memory SQS/SNS/S3; creates resources (unless given provisioning=)
    # declare resources and consumers like production code
    async with client:
        with record_published(client) as published:  # what the flow publishes
            await topic.publish(event)
            await consumer.run_until_idle(pending=True)  # retries and delays included
        assert published.bodies(receipts) == [ReceiptSent(invoice_id="i")]  # .to(receipts): messages
        assert queue.dead_letter_queue is not None
        assert await drain(queue.dead_letter_queue) == []  # receives and acks; message.json()
        # consume_until(consumer, lambda: len(seen) == 2), wait_for(cond), peek(queue): no receive
```

* pytest runs these `async def` tests with pytest-asyncio and `asyncio_mode = "auto"` (and
  `asyncio_default_fixture_loop_scope = "function"`) in `[tool.pytest.ini_options]`.
* Retries in tests: `RetryPolicy(backoff=fanferro.Backoff.immediate())`. Delays are whole seconds
  (SQS's visibility timeouts are), so `Backoff.constant(0.1)` still waits a second per retry.
* Messages as others send them: `queue.send()` adds fanferro's attributes (`fanferro.id`,
  `fanferro.type`), and AWS notifications are recognised only without them, so put S3, SES or
  EventBridge bodies (a `dict` or JSON text, or a `fanferro.aws` class: an EventBridge event's
  class is sent wrapped in its event) on a queue with
  `await queue.send(body, envelope=fanferro.envelopes.AwsNotifications())` (no attributes at all,
  trace context included, as AWS sends them: the consumer's span starts a trace of its own). A body that does not
  decode: `await queue.send(b"{oops", type="billing.invoice_paid.v1", content_type="application/json")`
  (bytes are sent as `application/octet-stream` otherwise). A text or JSON body with no attributes
  at all, as a producer outside fanferro sends it: `envelope=fanferro.envelopes.Raw(content_type_attribute=None,
  type_attribute=None, id_attribute=None)`.
* `drain()` returns messages as a consumer sees them, envelopes undone (an EventBridge event's
  `message.json()` is its `detail`); `peek(queue)` shows the bodies as stored (`.data` as bytes,
  a body sent as bytes included; `.id` is the fanferro message id), to check that a
  dead-letter queue kept a whole message.
* A test that waits with `run_until_idle(pending=True)` while the idempotency middleware postpones a copy
  needs `idempotent(retry_delay=1)` (else it waits 30 s and times out); a Lambda test invokes
  until the queue is empty: `while (await fanferro.testing.peek(queue)): await invoke_sqs_handler(handler, queue)`
  (with `Backoff.immediate()`, retried records come back at once).
* Several services or pipelines: clients created with `memory_client(broker=broker)` around one
  `fanferro.testing.MemoryBroker()` share queues, topics and buckets; run a pipeline's consumers in
  order (`await first.run_until_idle(pending=True)`, then the next).
* Other accounts, their policies and buckets, objects in the broker's S3 (`create_topic`, `create_queue`, `create_bucket` with
  `owner=`, `put_object`, `get_object`, `object_keys`) and a queue at SQS's limit of messages in flight
  (`MemoryBroker(in_flight_limit=5)`): `fanferro guide testing`.
* AWS failing partway: `broker.fail(action, code=..., times=..., after=..., resource=...)` makes the
  memory broker's calls of an IAM action fail with an AWS error code, and clears the fault at the end
  of a `with` block (`fault.clear()`, `broker.clear_faults()`): `broker.fail("sns:Publish",
  code="Throttling", times=2)` (a throttled publish, `ThrottledError`, retryable),
  `broker.fail("sqs:ReceiveMessage", code="AccessDenied", resource="orders-dlq", after=1)` (a redrive
  that stops partway with `RedriveError`), `"sqs:SendMessage"` (batches too), `"s3:PutObject"` /
  `"s3:GetObject"` (claim-check upload or download), `"sqs:*"`. Code under test gets the exception
  classes, codes and `retryable` it would get on AWS. Don't patch fanferro's methods or construct
  `AwsError`/`RedriveError` yourself: their constructors are not part of the API.
* Shutdown: `task = asyncio.create_task(client.run(install_signal_handlers=False))`, then
  `client.stop()` and `await task`. A worker that dies (its messages come back only after the visibility timeout):
  within `with broker.fail("sqs:*", code="ServiceUnavailable"):` call `client.stop()` twice (no drain), `await task` and
  `await client.close()`; then a second client of the same broker takes over.
* `dispatch()`'s `result.calls` are the delivery calls: `("ack", {})`, `("nack", {"delay": ...})`
  for a retry, `("dead_letter", {"reason": ..., "details": ...})`, `("requeue", ...)`, `("release", {})`.

## AWS Lambda

A Lambda function with an SQS event source mapping uses the consumer's routing and policies through
`fanferro.aws_lambda.sqs_handler`; create the client, the router and the handler at module level
(warm invocations reuse them), with a function that builds them around a client, so tests can pass a
memory client:

```python run
def build(client: fanferro.Client) -> fanferro.aws_lambda.SqsEventHandler:
    payments = client.queue("payments", dead_letter=fanferro.DeadLetterQueue("payments-dlq"))
    router = fanferro.Router()

    @router.route(PaymentCaptured)
    async def book(payment: PaymentCaptured) -> None: ...

    return fanferro.aws_lambda.sqs_handler(client, router, queue=payments, retry=fanferro.RetryPolicy(max_attempts=3))


# The function's handler; infrastructure as code creates the queues and the event source mapping.
handler = build(fanferro.Client(source="urn:service:billing", provisioning=fanferro.Provisioning.existing()))
```

Tests call `build(fanferro.testing.memory_client())`, send messages to the queue, and
`await fanferro.testing.invoke_sqs_handler(handler, queue)`: it receives up to 10 messages as the
event source mapping would, awaits `handler.handle(event)` and deletes the records the response does
not list. `await handler.handle({"Records": [...]})` takes an event built by hand. A batch route
gets the records of an invocation that it matches in one batch (it waits for `Batch.max_wait` at most, and only
while others are still being fetched or handled).

The function returns `batchItemFailures` (typed `fanferro.aws_lambda.SqsBatchResponse`): acked, discarded, dead-lettered and requeued records are
left out (Lambda deletes them), retried, released and unsettled ones listed (a retry also sets the
backoff as the record's visibility timeout). The event source mapping must have
`FunctionResponseTypes: ["ReportBatchItemFailures"]`, or pass `report_batch_item_failures=False`
(failures then raise `BatchItemFailuresError`). Options: `queue`, `report_batch_item_failures`,
`timeout_margin` (1 s before Lambda's deadline by default: handlers still running then are
cancelled and retried with backoff like other failures, and one that does not end within 0.25 s
goes on during the next invocation: keep clean-ups short; a lower `handler_timeout` leaves the
batch's other records their time), and the consumer's `concurrency`, `retry`, `dead_letter`,
`handler_timeout`, `ordering`, `strict_ordering`, `envelopes`, `middleware`, `auto_ack`, `sns_unwrap`,
`auto_confirm_subscriptions`, `delete_offloaded_payloads`, `name`. The function's role needs,
besides the event source mapping's `sqs:ReceiveMessage`, `sqs:DeleteMessage` and
`sqs:GetQueueAttributes`: `sqs:GetQueueUrl` (unless the queue is declared with
`Provisioning.assume()`), `sqs:ChangeMessageVisibility` (retry backoff), `sqs:SendMessage`,
`sqs:GetQueueUrl` and `sqs:GetQueueAttributes` on the dead-letter queue (`sqs:SendMessage` also on the queue, for `Requeue` and messages handed back untried), `s3:GetObject` and `s3:ListBucket` on payload buckets
(`s3:DeleteObject` with `delete_offloaded_payloads`), `sns:ConfirmSubscription` with `auto_confirm_subscriptions`, and
`kms:Decrypt` for encrypted queues (`kms:GenerateDataKey` too for those it sends to, such as the dead-letter queue). On a FIFO queue give the mapping `BatchSize: 1`, or the messages behind a failing one lose
their attempts. Permissions and details:
`fanferro guide deployment`.

## Common mistakes

* A partner's topic delivering to your queue: subscribe from your own account, which needs no confirmation but their topic
  policy. Whoever subscribes, `fanferro guide provisioning` has what each side declares and both policies.
* Publishing before subscriptions exist: declare subscriptions on the client and enter it (`async with
  client:`) before publishing, or messages published to a topic with no subscribers are lost.
  Subscriptions declared inside `async with client:` are resolved before their topic's next publish;
  with `auto_provision=False`, `await subscription.resolve()` before publishing.
* Sync handlers: handlers must be `async def`.
* Reading SQS records by hand in Lambda: use `fanferro.aws_lambda.sqs_handler`, which undoes SNS
  wrapping, claim checks and envelopes.
* An event source mapping without `ReportBatchItemFailures`: Lambda deletes the failed records too. Set it, or
  pass `report_batch_item_failures=False`.
* Creating a client per request: create it once and share it.
* `max_receive_count` (SQS redrive) lower than `RetryPolicy.max_attempts`: SQS moves messages before
  fanferro's retries finish (fanferro logs a `config.warning`); on FIFO queues keep it at least twice that (unset, it is 20).
* Using more than 100 attributes, empty attribute values, or names starting with `fanferro.`.
* Ordering numbers with a text operand: `m.header("schemaversion") >= "2"` compares text, so `"10"`
  is below it. Compare with a number: `>= 2`.
* Combining matchers without parentheses: `(m.topic() == "a") | (m.topic() == "b")`, or with
  `and`, `or` and `not` (they raise `TypeError`): use `&`, `|` and `~`.
* Building environment names by hand (`f"{env}-orders"`) instead of `Client(queue_prefix=...,
  topic_prefix=...)`: one forgotten prefix silently declares (and may create) an unprefixed
  resource. With the client prefixes set, a hand-built name gets the prefix twice.
* Expecting exactly-once delivery: design for at-least-once.
* Long `wait_time` in tests: stopping aborts the long poll in flight, but SQS keeps serving it for
  up to `wait_time` and may hide a message sent meanwhile for a visibility timeout; use
  `wait_time=1` (or `ShutdownPolicy(abort_receives=False)`) where a test reuses the queue.
