# Consuming

```python
consumer = client.consumer(queue, concurrency=20)

@consumer.route(OrderPlaced)
async def handle(order: OrderPlaced) -> None:
    ...

await consumer.run()          # until SIGINT/SIGTERM or consumer.request_stop()
```

## Handlers

A handler is an `async def` whose first parameter's annotation decides what it receives:

| Annotation | Receives | Body decoded as |
| --- | --- | --- |
| `order: OrderPlaced` | the body only | `OrderPlaced` |
| `message: fanferro.Message[OrderPlaced]` | the message | `OrderPlaced` (`message.body`) |
| `message: fanferro.Message` / none | the message | by content type: JSON → Python data, text → `str`, else `bytes`; without one, `{…}` and `[…]` as JSON, the rest `bytes` |
| `message: fanferro.Message[bytes]` | the message | raw bytes (only its envelope or payload can fail to decode) |

Async methods, callable objects with an `async def __call__` and `functools.partial` of any of them
work too (`functools.partial(handle, db=db)`): the first parameter the partial leaves open receives
the message.

Type checkers check a handler against its route: `route(OrderPlaced)` takes a handler of
`OrderPlaced` or `fanferro.Message[OrderPlaced]` (or of a supertype, such as `Message[Any]` or a
union of message classes: the body is decoded into the route's type all the same), and
`route(OrderPlaced, batch=...)` one of a list of either; pyright, mypy, ty and pyrefly report a
handler of another type, or one that is not `async`. They see the decorated handler as a callable
of that one argument: call it positionally (`await on_order(order)`). See
[Type checkers](type-checkers.md).

`Message` exposes the decoded `body`, envelope metadata (`id`, `type`, `time`, `source`,
`subject`, `headers`, `content_type`), user `attributes` (`message.attribute("tenant")` returns
`str`/`int`/`float`/`Decimal`/`bytes`, or `None` or the given default when it is missing), transport metadata (`receive_count`, `attempt`, `group_id`,
`sent_at`, `topic_arn`, `topic_verified`, `trace_header`, `pointer`) and settlement methods.

Return normally to **ack** (delete) the message. Raise to apply the [retry policy](failure-handling.md).
Automatic acks are not awaited: the delete is batched with others and completes in the background
(`consumer.stop()` waits for it; a failed delete is reported as a `message.ack_failed` event and
the message is redelivered). On FIFO queues, the next message of the group waits for the delete
instead (see [FIFO queues](#fifo-queues)). `consumer.stats().processed` counts messages whose
handler succeeded, `stats().engine.messages_acked` the confirmed deletes.

## Routing

Each consumer has a `Router`; `consumer.route(...)` is `consumer.router.route(...)`. Routers can
be built separately and shared: `client.consumer(queue, router)`, `router.include(other)`.

```python
from fanferro import matchers as m

router = fanferro.Router()

@router.route(OrderPlaced)                                   # by message type (incl. aliases)
async def placed(order: OrderPlaced) -> None: ...

@router.route(OrderPlacedV2, when=m.header("schemaversion") >= 2, priority=10)
async def placed_v2(order: OrderPlacedV2) -> None: ...

@router.route("orders.cancelled")                            # by type name
async def cancelled(message: fanferro.Message[dict[str, Any]]) -> None: ...

@router.route(when=(m.attribute("tenant") == "acme") & m.body("order.express").exists())
async def express(message: fanferro.Message[dict[str, Any]]) -> None: ...

@router.default                                               # anything else
async def other(message: fanferro.Message[bytes]) -> None: ...
```

Rules: routes are evaluated by `priority` (higher first), then registration order; the first match
wins; `default` routes run last. A typed route without `when` matches messages whose type is the
class's type name (or an alias from `@message_type("name", "alias")`); with `when`, both must match. A route without a type or
`when` for a handler that takes the whole message (`Message`, `Message[Any]`, no annotation) or an
untyped body (`Any`, `object`, `dict`...) matches every message. Messages without a type (foreign
producers) only match such routes, `when=` routes without a type and the default route. `client.consumer(queue, handler)`
with a single handler uses it as the default route, so it receives everything.

For a body that a producer outside fanferro sends without a type, leave the type out of the route. The handler's annotation
says what to decode, and `route(OrderPlaced, when=m.message_type().missing())` could never match:

```python
@router.route(when=m.message_type().missing())
async def placed_elsewhere(order: OrderPlaced) -> None: ...
```

Matchers (all in `fanferro.matchers`): `attribute(name)`, `header(name)` (falls back to attributes),
`body("dotted.path.0.field")` (JSON bodies), `message_type()`, `content_type()`, `source()`,
`subject()`, `envelope()`, `topic()` (ARN, or the AWS name with `==`, `!=` and `.is_in()`: `== orders.name`
when the client has a `topic_prefix`; only wrapped SNS deliveries carry the topic, and that of a FIFO
topic is not proven, see [SNS subscriptions](#sns-subscriptions)), `group_id()`; comparisons `==`, `!=`, `<`, `<=`, `>`,
`>=`, `.is_in()`, `.exists()`, `.missing()`, `.startswith()`, `.endswith()`, `.contains()`,
`.matches(regex)`, `.test(fn)`; combine with `&`, `|`, `~` (parenthesize comparisons:
`(m.topic() == "orders") | ...`). Python's `and`, `or` and `not` raise `TypeError` on matchers
(they would silently drop a condition). Any `(Message) -> bool` callable works too.

Comparisons follow the types compared. Two texts compare as text, ordering included: an attribute
`"007"` does not equal `"7"`, and `"10" < "9"`. A number on either side compares by value, text that
reads as a number included: `m.header("schemaversion") >= 2` matches a header `"10"`, and
`m.attribute("version") == 1` an attribute `"1.0"`. Compare with a number for numeric order (version
headers are text). A boolean equals only a boolean or its text (`"true"`), never the number 1.

No route → the dead-letter policy's `on_unroutable` action (default: dead-letter).

## Settling explicitly

```python
@consumer.route(Job)
async def handle(message: fanferro.Message[Job]) -> None:
    if not ready():
        await message.retry(delay=60)          # or raise fanferro.Retry(delay=60)
        return
    await message.extend(600)                  # rarely needed: heartbeats do this
    await process(message.body)
    await message.ack()                        # optional: returning acks
```

Also `requeue(delay=...)`, `dead_letter(reason)`, `release()`, `discard(reason)`. With
`auto_ack=False`, unsettled messages are left to time out: heartbeats stop and the handler slot is
free when the handler ends, and the message can still be settled (by a task the handler started)
until its visibility timeout runs out, while the consumer runs (in Lambda until the invocation returns: an ack after that has no effect): once it stopped, settlements raise
`ShutdownError` and the message comes back when its visibility timeout ends. With the
[idempotency middleware](patterns.md#idempotent-consumer-inbox), the message's id stays claimed until then, and the
settlement also waits until the store knows of it.

An explicit `await message.ack()` (or any other settlement) inside a handler resolves once SQS
confirmed it, and the handler keeps its concurrency slot until then. Returning instead hands the
slot to the next message right away; the automatic ack completes in the background.

The settlement methods settle the message when they are called and return a `fanferro.Settlement`
to await: awaiting it waits for SQS's confirmation and raises the settlement's error. A settlement
the handler forgot to await is not lost: the consumer completes it after the handler returns (a
FIFO group's next message waits for it as usual), reports a failure as `message.ack_failed`
(of `message.release()` as `message.release_failed`), and emits a `config.warning` naming the call. Await it anyway, to keep the handler's slot until the
settlement is confirmed and to see its errors.

Settle on the consumer's event loop: in a thread without one (`asyncio.to_thread`, an executor)
the settlement methods raise `RuntimeError` and leave the message unsettled. Return the decision
from the thread and settle once `await asyncio.to_thread(...)` returned.

## Batch handlers

Work that is cheaper in bulk (inserting rows, indexing documents, calling an API that takes
batches) can get several messages per handler call. A route with `batch=fanferro.Batch(...)`
collects the messages it matches and calls its handler with a list of them:

```python
@consumer.route(OrderPlaced, batch=fanferro.Batch(max_size=100, max_wait=0.5))
async def store(messages: list[fanferro.Message[OrderPlaced]]) -> fanferro.BatchResult | None:
    rejected = await db.insert_orders([message.body for message in messages])
    return fanferro.BatchResult({messages[i]: fanferro.Reject(reason) for i, reason in rejected})
```

- A batch is handed to the handler once it holds `max_size` messages (1-10,000; default 10), or
  `max_wait` seconds (0-900; default 1) after its first message joined it. The handler's first
  parameter is `list[Message[T]]` (or `Sequence[...]`) for messages, or `list[T]` for bodies.
- Returning `None` acks every message of the batch. Raising applies the retry policy to each
  message, as if each one's handler had raised (a `fanferro.Reject` dead-letters them all).
- A `fanferro.BatchResult` fails only the messages it lists, each with its own error (the retry
  and dead-letter policies, and handler actions such as `Reject` or `Retry(delay=...)`, apply),
  and acks the others; a message listed without an error fails with `BatchItemFailedError`, which
  is retried. It names messages by themselves or by their position in the batch (`result.fail(3)`),
  the only way for a handler that receives bodies. Messages the handler settled itself
  (`await message.dead_letter(...)`) are left as they are.
- Each message goes through routing, decoding and consume middleware on its own and joins its
  batch at the end of its middleware chain: idempotency middleware skips duplicates before they
  join, and records each message once its batch succeeded. Messages of other routes are not
  batched.
- Collected messages keep their in-flight permits and heartbeats until they are settled.
  `concurrency` counts handler calls: a batch call takes one slot, and messages waiting in a
  batch take none. Without an explicit `prefetch`, a consumer prefetches at least the largest
  `max_size` of its batch routes, so that a full batch fits in flight; an explicit `prefetch` must
  leave room for it (`concurrency + prefetch >= max_size`), or `start()` raises
  `ConfigurationError`.
- `handler_timeout` applies to the batch call (each message then fails with
  `HandlerTimeoutError`).
- FIFO queues: a group's next message starts once the previous one is settled, so a batch holds at
  most one message of each group, the next one of every group that has one ready. A queue with
  few groups gets small batches, each after `max_wait`; keep `max_wait` short there.
- Stopping hands the batch being collected back to the queue unprocessed, like prefetched
  messages (`ShutdownPolicy(release_prefetched=False)` hands it to the handler at once instead).
  Messages handed over by AWS Lambda (`fanferro.aws_lambda`) and `fanferro.testing.dispatch_batch`
  form their batches as soon as all of them joined. `max_wait` is only the longest that a batch waits while others of them
  are still being fetched or handled (in Lambda no longer than for the first half of the invocation's time).
- The handler runs in the context the consumer started in, not in a message's: its
  OpenTelemetry spans have no message's `process` span as parent. Each message's `process` span
  covers its wait in the batch, and so does the `duration` of its `message.processed` event.

## Throughput and flow control

| Option | Default | Meaning |
| --- | --- | --- |
| `concurrency` | 10 | handlers running at the same time |
| `prefetch` | `min(batch_size, concurrency) × pollers` | extra messages leased ahead (kept invisible by heartbeats); by default each extra receive loop adds a batch while it runs |
| `batch_size` | 10 | messages per `ReceiveMessage` (1-10) |
| `min_receive_batch` | `batch_size` (FIFO: 1) | free slots a poller waits for before receiving |
| `receive_batch_wait` | 0.1 | seconds to wait for `min_receive_batch` free slots before receiving fewer |
| `wait_time` | 20 | long polling wait (0-20 s; fractions round up to whole seconds, as SQS counts them; `0` short-polls and pauses a second while the queue is empty) |
| `pollers` | 1 | receive loops that always run, each with one long poll in flight |
| `max_pollers` | `None` | most receive loops at once while a backlog drains (`None`: one per batch of `concurrency + prefetch`, rounded up, at most 64; `pollers` turns extra loops off) |
| `rate_limit` | `None` | `RateLimit(per_second, burst)` or a number: max messages received per second |
| `handler_timeout` | `None` | cancel handlers after N seconds (`HandlerTimeoutError`, retried) |
| `settle_linger` | 0.005 | seconds a batch of acks or retries waits for more before it is sent |

A receive returns at most ten messages, so one receive at a time caps a consumer at ten messages
per round trip. While receives come back full and a full batch of handler slots is free, the
consumer starts more receive loops (up to `max_pollers`), each ending at its first receive that
is not full; an idle queue costs `pollers` long polls per `wait_time`, as before. With 15 ms per
call to SQS, `concurrency=100` and handlers that wait 50 ms, this reaches about 1,810 of a
possible 2,000 messages per second, where a single receive loop reaches 420
([Performance](../performance.md)). With the default
`prefetch`, each extra loop leases one more batch ahead while it runs; an explicit `prefetch` is a
strict bound, and the extra loops only use its free slots
([ADR 0012](../adr/0012-receives-follow-the-backlog.md)).

Options in seconds also take a `timedelta` (`handler_timeout=timedelta(minutes=5)`); values out of
range raise `ConfigurationError` (also a `ValueError`) when the consumer is created, a `Heartbeat` interval too long for the visibility timeout when it starts.

Acks and retries are sent in batch calls (`DeleteMessageBatch`, `ChangeMessageVisibilityBatch`)
of up to ten messages: a batch goes out as soon as it is full, also while earlier calls are still in
flight, or `settle_linger` after its first settlement. When every running handler awaits an
explicit settlement (`await message.ack()`) and the batch holds all of them, nothing else can join
it, so it is sent right away.
`consumer.stats().engine` counts the calls (`delete_requests`, `visibility_requests`).

Receives are full by default: a poller waits until `min_receive_batch` handler slots are free
(after the first one, for at most `receive_batch_wait`), so a busy consumer asks SQS for ten
messages per call instead of whatever single slot just became free. FIFO queues receive as soon as
one slot is free (waiting would hold back message groups). The default `prefetch` leases one more
batch per poller (at most `concurrency` messages), so the next receive overlaps with the handlers.

The engine never leases more than `concurrency + prefetch` unsettled messages (with the default
`prefetch`, plus one batch for each extra receive loop while it runs). Messages that a handler left unsettled
(`auto_ack=False`) no longer count: bound those yourself. A message gives
its slot back as soon as its settlement starts (the handler returned or raised), so receiving and
the next handlers do not wait for delete round trips; settlements in progress are bounded
separately. A long poll in flight at `pause()` goes on, and may still deliver a batch. `consumer.pause()` / `resume()` stop and restart receiving (also before the consumer starts) without affecting
in-flight messages (back-pressure, circuit breaking).

## Visibility and heartbeats

The visibility timeout defaults to the queue's attribute (override with `visibility_timeout=`).
While a message is buffered or processed, the engine extends its visibility before it expires
(`Heartbeat(interval=..., extend_by=..., max_duration=...)`; default interval: a third of the
timeout), batching ten messages per call. It keeps doing so while the message is acked,
dead-lettered or requeued, until its delete completed, so a slow or retried delete cannot let the
message be received again (retries and releases set the visibility themselves). Heartbeats run on Rust threads, so a handler blocking the
event loop does not lose its lease. If a receipt handle becomes invalid, a `lease.lost` event is
emitted (the message may be processed twice; make handlers idempotent). A standard queue keeps
accepting a receipt handle after the message was received again, so the engine also watches the
clock: when a message's visibility ran out while it was held (extensions failed for longer than the
visibility left, or a handler settled it too late without heartbeats or after `max_duration`), a
`lease.lapsed` warning is emitted and `leases_lapsed` counted, once per message, and heartbeats go
on extending it. Another consumer of a standard queue may hold such a message by then, so it is not handed on to a third: a retry,
requeue or release fails while the visibility has run out (`message.ack_failed` or `message.release_failed`, and a `LeaseError` where
the handler called `message.retry()`), and the message comes back by itself, without the backoff. If it was extended again since, or SQS did not answer the last extension, a retry
or release hides it for a visibility timeout at least, and a requeue fails, so that it comes back when the extension ends. Messages received by an AWS Lambda event source mapping are not watched: their
visibility is the mapping's. An extension that fails
otherwise is retried: after a second for a transient error, and backing off from a second up to the
heartbeat interval for throttling and errors a retry cannot fix, with a `lease.extension_failed`
event at most once a minute for the same error (its `messages` field counts the leases). When the queue denies the
consumer `sqs:ChangeMessageVisibility`, a `config.warning` says so once. A heartbeat interval above
half the visibility it extends is warned about too: one failed extension could then let a message
become visible again while it is processed. `heartbeat=False` disables heartbeats: the visibility timeout must then
be longer than the slowest handler takes together with the wait for a free one, or messages are handled twice, and after
`maxReceiveCount` receives SQS moves them to the dead-letter queue although their handlers succeed. SQS counts visibility timeouts and delays in whole seconds: fanferro rounds
fractions up (0.5 s becomes 1 s, never 0), and so does the in-memory broker.

## FIFO queues

Messages of the same group are processed one at a time in order; groups run concurrently. A
group's next message starts once the automatic ack of the previous one is confirmed. When a message
is retried or released, or its delete fails, the group's later messages in the same batch are
released, so SQS redelivers the group in order, starting with that message. Force or disable the
sequencing with `ordering="fifo"|"none"`.

Waiting for the delete adds its round trip to each message of a group (the delete does not wait for
`settle_linger` when nothing else could join its batch). `strict_ordering=False` acks in the
background instead: faster per group, but a message whose delete fails is redelivered after the
group's later messages.

A message that was released unprocessed because an earlier message of its group was retried is
received again, which SQS counts, but it was not a processing attempt: the consumer remembers its
hand-backs, so `message.attempt` and `RetryPolicy.max_attempts` leave them out. SQS's
`maxReceiveCount` counts them, and so does another consumer process that receives the group next.
So a consumer that receives a message for the third time or more together with others of its group asks for one message
at a time from then on. SQS then hands out nothing behind the failing message, whose retries no longer add receives to the others.
Each such message keeps it so for as long as it has been coming back, but at least 15 minutes and at most an hour. After
that a consumer that has not seen the message again, because its retries are further apart or other consumers got them,
receives the others along with it once more. With some 20 processes or more on one queue and
`on_exhausted="leave"`, SQS may so move messages to the dead-letter queue that no handler has seen. `batch_size=1` avoids that, and so does
`on_exhausted="dead_letter"`; a higher `max_receive_count` makes it worse, as the failing message then comes back for longer. Meanwhile this consumer makes a receive call for each
message, of any group. That limits a consumer whose handlers are quick to one message per receive loop and round trip: at
10 ms a receive to about 200 messages a second instead of 2,000 at the defaults (two loops), and to 1,100 instead of 10,000
with `concurrency=100` (eleven). A higher `max_pollers` raises it, up to
the 300 receive calls a second that SQS allows a FIFO queue without high throughput, from all its consumers.

The receives before that still count, in each process. Where several processes read the queue, a message behind a failing one may
so have fewer attempts than `max_attempts`, but it gets
[at least one](failure-handling.md#decision-order), unless it was received 20 times (twice `max_attempts` if that is more, or the queue's `maxReceiveCount`) before its turn came.
That happens behind a message that [crashes its workers](failure-handling.md#a-message-that-crashes-its-workers): each new
process receives the group together, and after 20 crashes all of it that came along is dead-lettered. Keep `max_receive_count` at least twice `max_attempts` on FIFO queues (unset, it is 20,
a consumer warns below twice),
or use `batch_size=1`, which never receives a group's later messages before its earlier ones are
settled (one receive call per message, always).

## SNS subscriptions

Messages from SNS arrive raw (default for subscriptions declared with fanferro) or wrapped in
SNS notification JSON; fanferro unwraps both, so handlers see the original body and attributes.
`message.topic_arn` is set for wrapped deliveries, and `message.topic_verified` says whether SNS's
signature proves it (not for FIFO topics, see below). A subscription made by
another account than the queue's sends a confirmation message to the queue: with `auto_confirm_subscriptions=True` a consumer confirms it
when the client declares the subscription of the queue to that topic (`client.subscription(topic,
queue)`, a topic declared by ARN for one of another account; with `Provisioning.assume()` when the
other account subscribes). What each account has to set up is in
[Provisioning](provisioning.md#topics-and-queues-of-two-accounts). A confirmation of any other topic is dropped with a
`config.warning` event: the owner of a topic can subscribe any queue to it, and SNS delivers the
request when the queue policy lets the topic send.

Whoever can send to the queue directly, or publish to a topic it subscribes to with raw delivery,
can write a document shaped like a notification of any topic. So consumers check two things before
they unwrap one:

* SNS wraps a notification without SQS message attributes, so a body shaped like one that arrives
  with attributes of its own (other than `fanferro.attempt`, `fanferro.sqs-id` and `fanferro.dead-letter`, which
  fanferro adds to the copies it sends on) is not unwrapped: it was sent as it is, and unwrapping
  it would replace the attributes SNS filter policies matched.
* Its signature (`Client(verify_sns_signatures=True)`, the default): SNS signs every notification of a
  standard topic, and every confirmation, with the key of a certificate it serves at `SigningCertURL`. fanferro fetches the
  certificate only over HTTPS from the SNS endpoint of the topic's region
  (`sns.<region>.amazonaws.com`, `.amazonaws.com.cn` in China), caches it, and checks the signature
  (`SignatureVersion` 1, SHA1withRSA, and 2, SHA256withRSA) over the fields SNS signs. A document
  whose signature does not verify, or that has none, fails to decode (`message.decode_failed`) and
  is dead-lettered like any message that cannot be decoded. Consumers need outbound HTTPS to the
  SNS endpoint, once per signing certificate: when the certificate cannot be fetched (a private
  subnet without a NAT gateway or an SNS interface VPC endpoint, a timeout, an error of the
  endpoint), the message goes back to its queue for a while, with an `sns.certificate_unavailable` event and in `consumer.health()` (see
  [deployment → network access](deployment.md#network-access)).

So `message.topic_arn` and `m.topic()` of an unwrapped notification of a standard topic name the topic
that published it, and `message.topic_verified` is `True`.

**FIFO topics are different: SNS does not sign their notifications.** fanferro unwraps a notification
without a signature when its `TopicArn` is that of a FIFO topic (its name ends in `.fifo`), and
`message.topic_verified` is `False` then. (One that has any part of a signature must verify, and an
unsigned confirmation is refused, for FIFO topics too.) So whoever can send to the queue directly, or
publish to a topic it subscribes to with raw delivery, can write a message that names any FIFO topic,
also on a standard queue: `message.topic_arn` and `m.topic() == "orders.fifo"` are then only what the
sender says, like a message's type. A forged notification also has a body and attributes of its own
inside, while a filter policy on the body of a subscription with raw delivery saw the document around
them. (A policy on attributes lets no such document through, unless it asks for attributes to be absent:
one that arrives with attributes is not unwrapped.) Where that matters:

* let nobody but your topics send to the queue (its queue policy, and the IAM policies of the account);
* set `sns_unwrap=False` on consumers of queues that only get raw deliveries, the default of fanferro's
  subscriptions: they unwrap nothing. Nor do they confirm subscriptions then
  (`auto_confirm_subscriptions`): a confirmation request of another account's topic reaches the handler
  like any message, so confirm such a subscription before, or by other means;
* do not decide what a sender may do by the topic of a message with `topic_verified` `False`.

**What a verified topic proves:** that the topic with this ARN published this body, once. Anyone can
create a topic of the same name in an account of their own and send its signed notifications to a queue
they can send to, and `m.topic() == "orders"` compares only the name: compare the whole ARN
(`m.topic() == "arn:aws:sns:eu-west-1:123456789012:orders"`) where it matters. SNS does not sign the
message attributes, so fanferro's headers, and the type and id of envelopes that keep them in
attributes, are not proven either.

The rest of a message is always what its sender wrote (types, ids, an `aws.s3.event` type or a
CloudEvents `source`), with the queue policy (which senders and topics may send to the queue) as the
trust boundary. Emulators do not sign the way SNS does (MiniStack writes `"FAKE"`, LocalStack serves
its certificate from its own endpoint): turn verification off for clients of an emulator, which
then unwraps any notification document, with `topic_verified` `False`. The in-memory broker signs as
SNS does (nothing of a FIFO topic but confirmations), and
`fanferro.MemoryBroker.sign_sns_document(json)` signs a document a test crafts.

## Lifecycle

```python
await consumer.run()                  # start, wait for a stop request or signal, stop gracefully
async with consumer: ...              # start on enter, stop on exit
await consumer.start(); ...; await consumer.stop(drain_timeout=10)
await consumer.run_until_idle()       # tests and batch jobs: stop once the queue is empty (TimeoutError after timeout=30 seconds)
await consumer.run_until_idle(pending=True)  # ...and nothing waits for a retry or a delay either
await client.run()                    # all consumers and outbox relays of the client, with signal handling
```

Shutdown follows `ShutdownPolicy`:

1. receiving stops at once: the long poll in flight is aborted, and messages released during
   shutdown stay invisible until SQS ended the abandoned poll, so it cannot capture them (SQS may
   still hand that poll up to `batch_size` new messages; they are redelivered after their
   visibility timeout). With `abort_receives=False` the poll may finish instead (≤ `wait_time`) and
   its messages are released right away - slower to stop, nothing delayed if `drain_timeout` is at least `wait_time` (ADR 0007, ADR 0008).
   Messages whose payloads are still being downloaded from S3 are released when the poll is
   aborted; otherwise the stop waits for their downloads until `drain_timeout` has passed, then
   aborts receiving and releases them, so that a large payload cannot outlast a container's grace
   period;
2. prefetched messages are released at once (`release_prefetched`), also those that wait for a
   handler slot and those collected in a batch that was not handed to its handler yet (with `release_prefetched=False` they are processed during the drain, and those
   not dispatched yet when `drain_timeout` has passed count as unfinished); in-flight handlers get `drain_timeout` seconds (`None` = forever) with
   `consumer.draining` progress events every `progress_interval`;
3. remaining handlers are cancelled and get `cancel_timeout` seconds to unwind (a `consumer.error`
   event reports those still running then: a handler that catches `CancelledError` or blocks the
   event loop);
4. unfinished messages are released (`release_unfinished`) or left to time out;
5. pending acks are flushed: automatic acks run in the background and complete, and so does a
   settlement that started (`await message.ack()`...) even if its handler was cancelled. They take
   milliseconds; while SQS does not answer, the stop waits about 10 s more for them (14 s at most; after `drain_timeout` where a handler awaits its settlement), and messages whose settlement
   got no answer (`message.ack_failed` for an ack, `message.release_failed` for one that is handed back) may be received again. With `auto_ack=False` and
   [`idempotent()`](patterns.md#idempotent-consumer-inbox), the store is told within the same time what became of the messages that were left.

A handler that should not start something new then, or that waits for something and can hand its message back at once
(`await message.release()`), learns of the stop as it begins, before the drain, from the event `consumer.stopping`:

```python
stopping = asyncio.Event()
client.on("consumer.stopping", lambda event: stopping.set())
```

A second SIGINT/SIGTERM (or a second `request_stop()`/`client.stop()`) skips the drain: handlers
are cancelled at once and the long poll in flight is aborted. `stop()` called while a stop is in
progress waits for it (and `stop(drain_timeout=0)` cuts it short); called while the consumer is
starting, it stops the consumer once it started. A stop also reaches a `run()` whose task has not begun yet, which then
starts nothing. `client.close()` stops all consumers together, each with its drain.
A handler may stop its own consumer (`await consumer.stop()` or `await client.close()`): the stop
begins and the call returns at once, since the stop waits for that handler too. A handler cannot run an outbox relay
(`RuntimeError`), which would wait for the consumers to stop.
[What each call does in each state](../reference/life-cycle.md) is in the reference.
`async with client` blocks may nest or overlap (a component entering the application's client):
only the exit of the last one open closes the client.

A stopped consumer can be started again, so it stays with the client, which is not
[ready](deployment.md#health-checks) meanwhile and runs it with the next `client.run()`. When the others go on
without it, remove it once it has stopped (or failed):

```python
await consumer.stop()
client.remove(consumer)               # out of client.consumers, health, metrics and client.run()
```

A `client.run()` with consumers goes on until `client.stop()`, also when nothing is left for it to run; one that runs relays
alone ends with the last of them.

`client.run()` may be called several times side by side, each with targets of its own, such as
`client.run(consumer)` in one task and `client.run(relay)` in another. `client.stop()` and `client.close()` end
all of them, and a signal all but those with `install_signal_handlers=False`, relays after the
consumers that stop in other runs too. A run called before `stop()` whose task has not begun yet starts nothing. A run that ends by itself, with an error or cancelled, leaves the
others running: give everything to one `client.run()` when it should end together.

A consumer still running when its event loop ends (`asyncio.run()` returned or failed without
stopping it) closes when the loop cancels its tasks: the long poll is aborted, and its unfinished
messages are released (`release_unfinished`) instead of staying leased while the process lives. The same goes for an
application that cancels all its tasks to shut down.

## Consume middleware

```python
async def timing(message: fanferro.Message[Any], call_next: fanferro.HandlerNext) -> None:
    started = time.perf_counter()
    try:
        await call_next(message)
    finally:
        histogram.record(time.perf_counter() - started, {"type": message.type})

client = fanferro.Client(consume_middleware=[timing])          # every consumer
consumer = client.consumer(queue, middleware=[idempotent(store)])  # one consumer
```

Middleware runs after routing and decoding (the body is available) and may raise handler actions.
