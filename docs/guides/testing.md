# Testing

## Handlers in isolation

```python
from fanferro.testing import build_message

async def test_rejects_empty_invoices() -> None:
    message = build_message(InvoiceDue("inv-1", amount=0), attributes={"tenant": "acme"})
    with pytest.raises(fanferro.Reject):
        await remind(message)
```

`build_message(body, type=, attributes=, headers=, id=, content_type=, queue=)` encodes the body
with the default codecs (or `codecs=`) and returns a decoded `Message`. Explicit settlements are
recorded: `message.outcome` and `settler.calls` (pass `settler=RecordingSettler()`).

The message looks received, with the transport metadata a handler may depend on: `attempt=`,
`receive_count=`, `group_id=`, `deduplication_id=`, `sequence_number=`, `topic=` (a name or an
ARN, so that `m.topic() == "orders"` matches; `message.topic_verified` is `False` for a FIFO topic, as on
AWS) and `sent_at=`. `attempt=4` alone means the fourth
receive (`receive_count == 4`, as visibility retries give); with `receive_count=` the earlier
attempts were requeued copies.

```python
async def test_gives_up_on_late_reminders() -> None:
    message = build_message(InvoiceDue("inv-1", amount=100), attempt=4)
    await remind(message)
    assert message.outcome == "discarded"
```

The routing decorators (`@consumer.route`, `@consumer.default`, `@router.route`, `@client.on` and
the Lambda handler's) return the function they decorate unchanged, so tests call it directly.
`route(MessageType)` also checks that the handler takes that type, and type checkers then see the
handler as a callable of that one parameter: call it positionally (see
[type checkers](type-checkers.md#differences-to-know-about)). The others keep the handler's own type.

## Routing and outcomes without a broker

`dispatch(target, message_or_body)` runs what a consumer does with one received message, with the
consumer's own code: `RetryPolicy.max_attempts`, route selection, decoding into the route's type,
middleware, the handler (with `handler_timeout`), and the settlement the retry and dead-letter
policies choose for its result (`Retry`, `Reject`, `Requeue`, `Discard`, other errors, unroutable
messages, decode errors). Nothing is sent: it returns the outcome and the delivery calls the
consumer made.

```python
from fanferro.testing import build_message, dispatch

async def test_router() -> None:
    result = await dispatch(router, build_message(OrderCreated(id=1), topic="orders"))
    assert result.outcome == "acked"
    assert result.message.body == OrderCreated(id=1)

    rejected = await dispatch(router, OrderCreated(id=-1), dead_letter_queue=True)
    assert rejected.outcome == "dead_lettered"
    assert rejected.calls[0][0] == "dead_letter"   # ("dead_letter", {"reason": ..., "details": {...}})
```

* `target` is a `Router`, a handler, or a `Consumer` (not started; its client, queue, policies and
  middleware apply). For a router or handler, consumer options go in as keywords
  (`retry=RetryPolicy(max_attempts=3)`, `middleware=[...]`, `auto_ack=False`...) and the client is
  `memory_client()` unless `client=` is given.
* `calls` lists the delivery calls: `("ack", {})` (an ack or a discard), `("nack", {"delay": s})`
  (a retry), `("requeue", {"attempt": n, "delay": s})`, `("dead_letter", {"reason": ..., "details":
  {...}})`, `("release", {})`, `("extend", {"timeout": s})` and `("leave", {})` (left to time
  out, outcome `None`).
* Dead-lettering forwards a message only when the queue has a dead-letter queue; otherwise
  `DeadLetterPolicy.on_missing_queue` applies (by default the message is retried after the
  backoff's maximum), as on a broker. `dispatch` assumes a dead-letter queue when the queue or the
  dead-letter policy declares one; `dead_letter_queue=True` or `False` says so explicitly.

`dispatch_batch(target, messages)` does the same for several messages at once, and a
[batch route](consuming.md#batch-handlers) hands those it matches to its handler in one batch (at
most `max_size` per batch, without waiting for `max_wait`). It returns a result per message, in
order:

```python
from fanferro.testing import build_message, dispatch_batch

async def test_batch_route() -> None:
    results = await dispatch_batch(router, [OrderCreated(id=1), OrderCreated(id=-1)], dead_letter_queue=True)
    assert [result.outcome for result in results] == ["acked", "dead_lettered"]
```

`dispatch` with a batch route hands the message over at once, in a batch of one.

## Flows with the in-memory broker

```python run
from fanferro.testing import memory_client

async def test_signup_flow() -> None:
    client = memory_client()                     # resources are created on demand
    events = client.topic("events")
    emails = client.queue("emails", dead_letter=fanferro.DeadLetterQueue("emails-dlq"))
    client.subscription(events, emails)
    sent: list[str] = []

    async def send_email(event: SignedUp) -> None:
        sent.append(event.email)

    consumer = client.consumer(emails, send_email, wait_time=1)

    async with client:
        await events.publish(SignedUp(email="a@example.com"))
        await consumer.run_until_idle()          # process until the queue is empty, then stop
    assert sent == ["a@example.com"]
```

The broker models SQS/SNS/S3 behaviour that matters for processing, as real AWS behaves (see
[parity with AWS](../parity/README.md)): visibility timeouts, receive counts, receipt handles of
earlier receives, redrive to DLQs (the receive count carries over, a `RedrivePolicy` SQS would
refuse fails when it is set, and nothing moves to a DLQ whose `RedriveAllowPolicy` no longer allows the queue), FIFO groups and deduplication, delays, queue attributes SQS would
refuse, the 60 seconds before a deleted queue's name can be used again and between two purges,
SNS fan-out with filter policies (none to queues encrypted with `alias/aws/sqs`, which SNS cannot
use, and none a queue's policy does not allow), dead-letter queues of subscriptions (also for
messages a queue's policy refuses), raw and
wrapped delivery, X-Ray headers of active topics, presigned URLs. Filter policies support what SNS
supports (exact values, `prefix`, `suffix`, `equals-ignore-case`, `wildcard`, `cidr`, `anything-but`, `numeric`, `exists`,
`$or`, nested keys of `MessageBody` policies), with its limits, and a policy SNS would refuse fails
when it is set. Share one `MemoryBroker` between clients with `memory_client(broker=broker)`.
`memory_client()` creates what its resources need while it provisions, the buckets of
`LargePayloads` included (as if they set `create_bucket`), unless its `provisioning` creates
nothing.

Its S3 holds buckets and objects as tests need them: `broker.create_bucket(name, owner=...)`
creates a bucket (of another account with `owner=`, as a claim check offloaded by another
account's service needs: its publisher and your consumer then name that owner in `LargePayloads`
and `PayloadFetch`), `broker.put_object(bucket, key, data)` stores an object (the uploaded file an
S3 notification announces, for a fake S3 client of your own to read), and
`broker.get_object(bucket, key)` (`None` when missing) and `broker.object_keys(bucket, prefix=...)`
show what is there (claim checks deleted on ack, for example):

```python
broker = fanferro.MemoryBroker()
broker.create_bucket("billing-payloads", owner="111122223333")  # another account's bucket
client = fanferro.testing.memory_client(
    broker=broker,
    payload_fetch=fanferro.PayloadFetch(
        allowed_buckets=["billing-payloads"], bucket_owners={"billing-payloads": "111122223333"}
    ),
)
broker.create_bucket("uploads")
broker.put_object("uploads", "incoming/photo.jpg", b"...")
assert broker.object_keys("uploads", prefix="incoming/") == ["incoming/photo.jpg"]
```

### Topics and queues of other accounts

SNS delivers to a queue only when the queue's policy lets the topic send, also within one account.
Subscriptions declared with fanferro see to that, so most tests need nothing; one declared
with `manage_queue_policy=False` receives nothing on the broker until something else allows the topic,
as on AWS. Who does (Terraform, another team) is worth a test with the policy they write.

A client acts as the account of its `account_id` (default: the broker's), so two clients of one
broker are two accounts, each with its own topics and queues, and use each other's as the policies
allow: `AccessDeniedError` when a topic's or queue's policy does not, a confirmation request
when someone else than the queue's owner subscribes it. `broker.create_topic(name, owner=...,
attributes=...)` and `broker.create_queue(name, owner=..., attributes=...)` create what another
account has without a client of theirs, and return its ARN and URL:

```python run
import json

import fanferro
from fanferro.testing import drain, memory_client

ARN = "arn:aws:sns:us-east-1:222222222222:orders"

async def test_a_partners_orders_reach_our_queue() -> None:
    broker = fanferro.MemoryBroker(account_id="111111111111")
    allowed = {"Effect": "Allow", "Principal": {"AWS": "111111111111"}, "Action": "sns:Subscribe", "Resource": ARN}
    policy = json.dumps({"Version": "2012-10-17", "Statement": allowed})
    broker.create_topic("orders", owner="222222222222", attributes={"Policy": policy})

    client = memory_client(broker=broker)
    orders = client.topic(arn=ARN, provisioning=fanferro.Provisioning.assume())
    worker = client.queue("orders-worker")
    client.subscription(orders, worker)
    partner = memory_client(broker=broker, account_id="222222222222")
    async with client, partner:
        await partner.topic("orders").publish({"order_id": 1})
        assert [message.json() for message in await drain(worker)] == [{"order_id": 1}]
```

What each team has to set up is in
[Provisioning → Topics and queues of two accounts](provisioning.md#topics-and-queues-of-two-accounts).
The broker evaluates policies as IAM documents it (`Allow` and `Deny`, principals, wildcards, the
string, ARN, date, number, `Bool` and `Null` conditions) and refuses those over SQS's and SNS's quotas
(a queue's policy has at most 20 statements and 8,192 bytes), as well as a topic's policy that names an
action SNS does not take there, such as `sns:*`. It has these limits: it knows accounts, not
their users and roles, so an account may do anything with its own queues and topics, and a client is
the role that a statement about its account means (whom it allows, in `Principal` or
`aws:PrincipalArn`, or whom a `Deny` leaves out; an account's root ARN is the whole account in
`Principal`, but only its root user in `aws:PrincipalArn`, which no client is); IAM policies and the policies of KMS keys are not
modelled; policy variables (`${aws:PrincipalAccount}`) are compared as written; and a condition on
something it does not know (`aws:PrincipalOrgID`, `aws:SourceIp`, `aws:PrincipalType`) is evaluated as
on a request without it.

### When AWS fails partway

`broker.fail(action, code=...)` makes the broker's calls of an IAM action fail with an AWS error
code, so that a test can check how code behaves when AWS fails (a throttled publish, a receive whose
queue is gone, a claim check whose upload is denied) without patching fanferro:

```python
broker = fanferro.MemoryBroker()
client = fanferro.testing.memory_client(broker=broker)
relay = fanferro.outbox.OutboxRelay(client, fanferro.outbox.InMemoryOutbox())

with broker.fail("sns:Publish", code="Throttling", times=2) as fault:  # retryable, as on AWS
    assert await relay.run_once() == 0  # throttled: the record stays for the next round
    assert await relay.run_once() == 0
    assert await relay.run_once() == 1  # published
assert fault.failures == 2

# A redrive that stops partway: the second receive from the dead-letter queue is denied.
with broker.fail("sqs:ReceiveMessage", code="AccessDenied", resource="orders-dlq", after=1):
    try:
        await client.queue("orders-dlq").redrive()
    except fanferro.RedriveError as error:
        print(f"moved {error.result.moved} before {error.__cause__}")
```

* `action` is an IAM action: `"sqs:SendMessage"` (which covers `SendMessageBatch`, as IAM does),
  `"sqs:ReceiveMessage"`, `"sqs:DeleteMessage"`, `"sqs:ChangeMessageVisibility"`, `"sns:Publish"`,
  `"s3:PutObject"`, `"s3:GetObject"` (also the download of a presigned claim-check URL),
  `"s3:DeleteObject"`, the provisioning calls (`"sqs:CreateQueue"`, `"sns:Subscribe"`,
  `"sqs:GetQueueAttributes"`...), or every action of a service (`"sqs:*"`). An unknown name is a
  `ValidationError` that lists them.
* `code` is the AWS error code, classified as fanferro classifies AWS's answers: `ThrottlingException`,
  `Throttling` (SNS) and `SlowDown` (S3) raise `ThrottledError`, `InternalError` and
  `ServiceUnavailable` an `AwsError`, all with `retryable=True`; `AWS.SimpleQueueService.NonExistentQueue`,
  `NotFound` and `NoSuchBucket` raise `ResourceNotFoundError`, `AccessDenied` `AccessDeniedError`,
  and these are not retryable. The HTTP `status` is AWS's for the code (400 for most SQS errors, 503
  for `SlowDown`), or `status=`; `message=` replaces the default message.
* `times=n` fails n calls and then lets calls through (default: every call until it is cleared),
  `after=n` lets n calls through first, and `resource=` fails only the calls to one queue, topic or
  bucket (by its full name, with the client's prefix; calls about a subscription are calls to its
  topic). Several faults may match a call: the first
  added fails it.
* The returned `InjectedFault` clears the fault when its `with` block ends, or with `fault.clear()`;
  `broker.clear_faults()` and `broker.reset()` clear them all. `fault.calls` counts the calls it
  matched while active, `fault.failures` those it failed, and `fault.active` tells whether it may
  still fail calls.
* Each injected fault fails one call as its caller sees it. On AWS, the SDK retries throttling and
  server errors a few times first (`AwsRetry`), so `times=1` stands for a call that failed even
  after those retries. fanferro itself repeats deletes and provisioning calls that failed so, and retries and releases
  only after throttling (four attempts): leave `times` out to make those fail.
* A fault fails whole calls, not single entries of a batch.

SQS can also answer `GetQueueAttributes` with attributes from before a recent `SetQueueAttributes`
(for up to a minute): `broker.lag_queue_attributes(seconds)` makes the broker answer with the
attributes a queue had that long ago, message counts excepted, for tests of code that reads,
changes and writes back an attribute such as a queue's `Policy`; `broker.lag_queue_attributes(0)`
(or `broker.reset()`) turns it off, and reads then show every write at once. SQS's message counts
(`queue.approximate_count()`) lag as well: `broker.lag_message_counts(seconds)` makes the broker report
those a queue had that long ago, for tests of code that waits for a count or decides by one.

Errors come from the broker as they would from AWS. Don't construct `AwsError`, `RedriveError` or
other fanferro exceptions in tests to stand in for them: their constructors are not part of the API
(an `AwsError` made in Python has no code, status or retry classification), and a fault gives the
real exception with every attribute set.

### Outbox stores

`fanferro.testing.check_outbox_store` runs an [outbox store](patterns.md#checking-a-store) of your
own through the contract of `fanferro.outbox.OutboxStore` on its real database, and names the rule
it breaks.

### Health probes

How [health probes](deployment.md#health-checks) answer can be tested with faults too. Shorten
both the long poll and the gap, and keep the gap above the poll:

```python
broker = fanferro.MemoryBroker()
client = fanferro.testing.memory_client(broker=broker)
consumer = client.consumer("orders", router, wait_time=1)

async with fanferro.health.serve(client, port=0, max_receive_gap=3) as probes, client:
    await consumer.start()
    with broker.fail("sqs:ReceiveMessage", code="Throttling"):  # or AWS.SimpleQueueService.NonExistentQueue
        await fanferro.testing.wait_for(lambda: consumer.health().receive_gap > 3)
        print(f"curl http://127.0.0.1:{probes.port}/livez")  # 200 while throttled, 503 for a deleted queue
        assert not client.health().ready()
```

A blocked event loop needs the application in a process of its own: a test's loop would block too.

### Messages as other producers send them

`queue.send()` and `topic.publish()` add fanferro's attributes (`fanferro.id`, `fanferro.type` for
typed bodies). AWS notifications (S3, SES, EventBridge) are recognised only on messages without
those two, so put them on a queue as AWS sends them with the `AwsNotifications` envelope (the body
as a `dict`, or its JSON text). Like AWS, it sends them without attributes, trace context
included, so the consumer's span starts a trace of its own, also from a client with telemetry. A
body that does not decode
needs its content type, or bytes go as `application/octet-stream`:

```python
await queue.send(s3_notification, envelope=fanferro.envelopes.AwsNotifications())  # aws.s3.event
await queue.send(b"{oops", type="billing.invoice_paid.v1", content_type="application/json")  # decode error
```

A text or JSON body with no attributes at all, as a producer outside fanferro sends it, goes with a
`Raw` envelope that writes none (`fanferro.id` included):

```python
bare = fanferro.envelopes.Raw(content_type_attribute=None, type_attribute=None, id_attribute=None)
await queue.send("plain text", envelope=bare)
```

`drain()` returns messages as a consumer sees them, with envelopes undone (an EventBridge event's
`message.json()` is its `detail`); `peek(queue)` shows each body as stored, to check that a
dead-letter queue kept the whole message.

A long poll that a stopping consumer aborts ends with the connection on the broker. SQS goes on
serving it until its wait time ends, and a message sent meanwhile goes to it and stays invisible for
its visibility timeout. `MemoryBroker(orphaned_polls=True)` models that, to test shutdowns and
deployments as they behave on SQS; it is off by default, so that a test that stops a consumer and
goes on at once does not wait for visibility timeouts. fanferro's consumers keep the messages they
release while stopping out of such polls, on SQS and on such a broker.

SQS allows about 120,000 messages of a queue in flight (received, not deleted yet and not visible
again), and the broker allows exactly that many. `MemoryBroker(in_flight_limit=100)` lowers the limit, to
test what an application does when its consumers reach it: the queue hands out no more until some are
deleted or released, so a long poll returns nothing, as for an empty queue, and a short poll
(`wait_time=0`) of a standard queue fails with `OverLimit`. See
[failure handling](failure-handling.md#too-many-messages-in-flight) for what fanferro reports then.

### Waiting for retries and delays

`run_until_idle()` stops once the queue has no visible messages. A message that failed and waits
for its retry is in flight, not visible, so a handler that fails once returns from it with the
message still waiting. `run_until_idle(pending=True)` waits until nothing is in flight or delayed
either (bounded by `timeout`), so that retry and dead-letter flows run to their end without a
`Backoff.immediate()` in the test (which still makes them faster: retry delays are whole seconds,
as SQS's visibility timeouts are, so `Backoff.constant(0.1)` waits a second per retry):

```python
async def test_retries_until_the_service_is_back() -> None:
    ...
    async with client:
        await orders.publish(OrderPlaced(order_id=1))
        await consumer.run_until_idle(pending=True, timeout=30)
    assert attempts == [1, 2, 3]
```

On a FIFO queue the messages of a group wait behind one that is to be retried (by the default `strategy="visibility"`), and
stay visible: the queue is not idle, so `run_until_idle()` waits for the retry and handles them too, also without
`pending=True`, which only a group's last message still needs. When the retries of a group take longer than `timeout` (30 s)
together, it raises `TimeoutError`, and the messages stay in the queue.

It reads the queue's approximate counts: exact on the in-memory broker, delayed by up to a minute on
SQS. Messages another consumer holds count as in flight too.

### Helpers

`fanferro.testing` has the helpers fanferro's own test suite uses. They work on any backend unless
noted.

* `await wait_for(condition, timeout=15)` waits until `condition()` is true (a function, or an
  `async def`), checking every 50 ms; `TimeoutError` after `timeout`.
* `await consume_until(consumer, condition, timeout=20)` starts the consumer, waits for the
  condition and stops it, also when the wait times out: for flows that end with something
  happening rather than with an empty queue.
* `await drain(queue)` receives everything a queue holds, acks it and returns the messages, with
  their bodies encoded (`message.json()`, `message.data`), `message.type`, `message.attributes` and
  `message.dead_letter_info`. `pending=True` waits for in-flight and delayed messages too. Messages whose envelope or offloaded
  payload it cannot read, or that the client's middleware refuses, stay in the queue unmentioned: assert that a queue is empty with `peek(queue)`.
* `record_published(client)` records every message the client publishes, as a publish middleware
  (the innermost: it sees what other middleware changed). Each `PublishedMessage` has the
  `destination`, `kind`, `body` (not encoded), `type`, `id`, `attributes`, `headers`, `group_id`,
  `deduplication_id`, `delay` and the encoded `prepared` message. Messages are recorded when they
  are encoded for sending, by `publish`, `send`, `publish_batch`, `send_batch` and `prepare` (a
  prepared message when it is prepared); one whose send then fails stays recorded.
* `await peek(queue)` lists what a queue of the in-memory broker holds, in send order, without
  receiving anything: in-flight and delayed messages too, as `QueuedMessage`s with the SQS `body`,
  `attributes`, `type`, `receive_count`, `in_flight`, `delayed`, `group_id` and
  `dead_letter_info`. `Queue.peek()`, which works on SQS, receives the messages it shows.

```python run
from fanferro.testing import drain, memory_client, peek, record_published

async def test_invalid_payment_is_reported_and_dead_lettered() -> None:
    client = memory_client()
    payments = client.queue("payments", dead_letter=fanferro.DeadLetterQueue("payments-dlq"))
    alerts = client.topic("alerts")

    async def capture(payment: PaymentCaptured) -> None:
        if payment.amount < 0:
            await alerts.publish(PaymentFailed(payment.payment_id))
            raise ValueError("negative amount")

    consumer = client.consumer(payments, capture, retry=fanferro.RetryPolicy(max_attempts=2))
    async with client:
        with record_published(client) as published:
            await payments.send(PaymentCaptured("p-1", amount=-1))
            await consumer.run_until_idle(pending=True)
        assert published.bodies(alerts) == [PaymentFailed("p-1")] * 2   # once per attempt
        assert await peek(payments) == []
        assert payments.dead_letter_queue is not None
        [dead] = await drain(payments.dead_letter_queue)
    assert dead.json() == {"payment_id": "p-1", "amount": -1}
    assert dead.dead_letter_info is not None
    assert dead.dead_letter_info.reason == "retries exhausted"
```

### A worker that dies

A run that is cancelled or stopped drains and hands its messages back. A process that is killed does neither: its messages
come back once their visibility timeout ran out. Stop it twice, which skips the drain, while SQS takes no calls:

```python
with broker.fail("sqs:*", code="ServiceUnavailable"):
    client.stop()
    client.stop()        # no drain: handlers are cancelled
    await running        # the task of client.run()
    await client.close()
# a second client of the same broker receives the messages, after the queue's visibility timeout: 30 s, unless the queue
# declares less for tests, such as QueueAttributes(visibility_timeout=2)
```

Unlike in a real kill, the `except` and `finally` blocks of your handlers run. Check that the application does not depend on
them: a handler that notes in one that its call was cut off passes this test, and notes nothing when it is killed.

## Lambda functions

A function from `fanferro.aws_lambda.sqs_handler` (see [deployment](deployment.md#lambda)) is
tested against the queue it consumes: `invoke_sqs_handler` does what the event source mapping does
once (receives up to ten messages, or `max_messages=1` for a `BatchSize` of 1, invokes the handler with them as an SQS event, deletes the
records the response does not list), and `receive_sqs_event` only builds the event, with real
receipt handles, to inspect or invoke yourself.

```python run
from fanferro.testing import invoke_sqs_handler, memory_client

async def test_function() -> None:
    client = memory_client()
    payments = client.queue("payments", dead_letter=fanferro.DeadLetterQueue("payments-dlq"))
    handler = fanferro.aws_lambda.sqs_handler(client, book, queue=payments)
    await payments.send(PaymentCaptured("p-1", 100))
    assert await invoke_sqs_handler(handler, payments) == {"batchItemFailures": []}
```

Hand-written events work too (`await handler.handle({"Records": [...]})`): each record needs a
`receiptHandle` of its own. Any text will do, but the visibility change of a retry or release then fails (the record
is still reported as failed). For an invocation that runs out of time, pass `context=` (to `invoke_sqs_handler` or
`handle`) an object of yours with a method `get_remaining_time_in_millis()`.

## Against an emulator

[MiniStack](https://github.com/ministackorg/ministack) runs without Docker:

```bash
uv run ministack &           # http://localhost:4566
```

```python
client = fanferro.Client(endpoint_url="http://localhost:4566", region="us-east-1",
                         credentials=fanferro.Credentials("test", "test"), account_id="000000000000",
                         verify_sns_signatures=False)  # MiniStack does not sign SNS messages
```

fanferro's own test suite starts MiniStack automatically (see `tests/conftest.py`) and runs every
integration scenario against both the in-memory broker and MiniStack.

## Tips

* Use unique resource names per test when sharing an emulator.
* Lower `wait_time` (e.g. 1) in tests so consumers stop quickly.
* Assert on events: `client.on("message.dead_lettered", seen.append)`.
* `consumer.stats()`, `client.metrics()` and `queue.approximate_count()` expose counters for
  assertions (`consumer.stats().engine.messages_acked == 1`, `(await queue.approximate_count()).visible == 0`).
