---
name: fanferro
description: Build SNS/SQS messaging with the fanferro Python library (Rust core) - publishing, consumers, routing, retries and dead-letter queues, FIFO ordering, large payloads, transactional outbox, idempotent consumers, OpenTelemetry, testing with the in-memory broker or MiniStack. Use when code imports fanferro or the task involves SQS queues or SNS topics in a Python service that uses fanferro.
---

# Using fanferro

Before writing code, read the full usage guide that ships with the installed version:

```bash
uv run fanferro guide           # or: python -m fanferro guide
uv run fanferro guide patterns  # the guide on one topic: patterns, deployment, provisioning, testing...
```

It is authoritative for the installed version (this skill only summarizes it), and every option is
described in the installed docstrings (`help(fanferro.Consumer)`, `help(fanferro.RetryPolicy)`...). Also useful:
`fanferro events` (event kinds), `fanferro attributes` (reserved message attributes),
`fanferro dlq stats|peek|redrive|delete --queue-url URL` (inspect a dead-letter queue, move its messages back
or delete them, `--type T` for some types only; in code: `await dlq.peek()`, `await dlq.redrive(types=[...])`,
`await dlq.delete_messages(types=[...], dry_run=True)`). A message that fails again during a redrive stays in
the dead-letter queue, in `result.not_moved` (`result.ok` is false). Prefer these to SQS's own "Start DLQ redrive" in the
console (`StartMessageMoveTask`): without a destination it fails for messages fanferro dead-lettered, and with one
it moves them but leaves requeued ones the attempts they have used.

## Non-negotiables

1. One `fanferro.Client` per process, created after `fork()`, used as `async with client:` (it waits while AWS
   throttles provisioning: no retry loop around it). With event loops in several threads, one per loop; from
   another thread, `asyncio.run_coroutine_threadsafe(..., loop)`.
2. Declare topics/queues/subscriptions on the client with an explicit `Provisioning` policy.
3. Explicit, versioned message type names: `@fanferro.message_type("domain.event_name.v1")`.
4. Every queue gets `dead_letter=fanferro.DeadLetterQueue(...)`; `max_receive_count` ≥ `RetryPolicy.max_attempts`,
   and ≥ twice it on FIFO queues (the FIFO default is 20).
5. Handlers are `async def`, idempotent (at-least-once delivery; key on `message.id`: the inbox pattern in the
   handler's DB transaction, or `middleware=[fanferro.idempotency.idempotent(store)]` on the consumer; AWS
   notifications have no publisher id, so key those on the body with `idempotent(key=...)`), and
   non-blocking. Dependencies go in through closures: `consumer.route(T)(make_handler(db))`, with
   `make_handler` returning `fanferro.Handler[T]` (or `fanferro.Handler[fanferro.Message[T]]`).
6. Return to ack; raise to retry (every retry, `Retry` included, counts toward `max_attempts`); `fanferro.Reject` = dead-letter now; `fanferro.Discard` = drop (logged as a
   warning: return for routine skips). Bodies that do not decode and messages no route matches (untyped ones
   included) are dead-lettered too (`DeadLetterPolicy`).
   Bulk work (inserts, indexing, batch APIs): a batch route, `@consumer.route(T, batch=fanferro.Batch(max_size=100, max_wait=0.5))`
   on `async def h(messages: list[fanferro.Message[T]])`; return `fanferro.BatchResult(failed=...)` to fail
   only some messages, never buffer messages yourself with `auto_ack=False`.
7. Business events from DB writes go through the transactional outbox (`topic.prepare()` + `fanferro.outbox.OutboxRelay`).
   Give the clients of the application and the relay the same `large_payloads=`: without it `prepare()` raises
   `MessageTooLargeError` for a message over the size limit (before the transaction: nothing is stored).
   Use `fanferro.outbox.SqliteOutbox`, or the PostgreSQL store of `fanferro guide patterns`, rather than a store of
   your own, and test any other with `fanferro.testing.check_outbox_store(...)` on its real database.
   Set a timeout in the database driver (asyncpg: `command_timeout=30`): a relay that is to stop, or was cancelled, cancels a call
   of its store after 30 s, or 5 s more than twice the store's `timeout` attribute if that is longer.
8. ≤ 100 message attributes, for routing and filtering rather than data (fanferro uses 1-2 for JSON bodies, up to 4 for binary ones such as protobuf,
   +1-2 for tracing); `fanferro.*` names are reserved.
   Messages are raw JSON bodies by default; opt into CloudEvents with
   `Client(envelope=fanferro.envelopes.CloudEvents())`. tomodachi services: envelopes
   `fanferro.envelopes.compat.TomodachiJSON()`/`TomodachiProtobuf()`, or `MetadataProtobuf(name)`
   for a protobuf data + metadata envelope of their own (also in `accept_envelopes`, before `Raw`);
   the tomodachi topic is the message type. S3 events and SES bounces, complaints
   and deliveries are recognised by default: annotate handlers with `fanferro.aws.S3Event`,
   `SesBounceNotification`, `SesComplaintNotification`, `SesDeliveryNotification` (other SES
   events: `SesNotification`). EventBridge events: the body is the `detail`; type
   `aws.<service>.<event>`, or the `detail-type` for other sources. Typed: `S3ObjectEvent`,
   `ScheduledEvent` (empty: handle `Message[aws.ScheduledEvent]`, `message.time` is when the rule
   fired, `EventBridgeMetadata.of(message).resources` its ARN), `EcsTaskStateChange` (exit codes
   per container: `failed_containers`, `container(name)`; `cluster_name`, `stop_code`),
   `StepFunctionsExecutionStatusChange`, EC2
   Spot/rebalance/state events, `AutoScalingLifecycleAction`, `HealthEvent`, `CloudWatchAlarm`,
   `CloudWatchAlarmStateChange`, `LambdaInvocationRecord`; Lambda dead letters are
   `aws.lambda.dead_letter`.
9. Tests: `fanferro.testing.memory_client()` + `consumer.run_until_idle(pending=True)` (waits for
   retries and delays too), `testing.drain(queue)`, `testing.consume_until(consumer, condition)`,
   `testing.wait_for(condition)`, `testing.record_published(client)` (what was published) and
   `testing.peek(queue)` (in-memory queue contents, nothing received), and the broker's S3 with
   `MemoryBroker.create_bucket(name, owner=...)` (another account's bucket too; `create_topic` and `create_queue` take `owner=` as well, and `memory_client(broker=broker, account_id=...)` acts as another account, with topic and queue policies enforced as on AWS), `MemoryBroker(in_flight_limit=5)` a queue at SQS's limit of messages in flight (about 120,000), `put_object`, `get_object`, `object_keys`; AWS failing partway with `with broker.fail("sns:Publish", code="Throttling", times=2):` (an IAM action and an AWS error code, `after=`, `resource=`; the real exception classes and `retryable`, so never patch fanferro or construct `AwsError`/`RedriveError`); handler unit tests with
   `fanferro.testing.build_message(obj, attempt=..., topic=...)`, routers and outcomes with
   `await fanferro.testing.dispatch(router, obj)` (`dispatch_batch(router, [...])` for batch routes); end-to-end against MiniStack (`endpoint_url=http://localhost:4566`, or `AWS_ENDPOINT_URL`, which the SDK reads, with `verify_sns_signatures=False` either way: MiniStack does not sign SNS notifications, which consumers verify by default; the memory broker signs them, and `fanferro.MemoryBroker.sign_sns_document(json)` signs one a test crafts).
   Lambda functions: build the handler in a function of the client, and test it with `memory_client()` and
   `fanferro.testing.invoke_sqs_handler(handler, queue)`. Fast retries in tests:
   `RetryPolicy(backoff=fanferro.Backoff.immediate())` (delays are whole seconds). AWS notifications as AWS
   sends them: `queue.send(body, envelope=fanferro.envelopes.AwsNotifications())` (plain `send()` adds
   `fanferro.id`/`fanferro.type`, and they are no longer recognised); EventBridge event classes
   (`aws.EcsTaskStateChange`...) are sent wrapped in their event.
10. Environments sharing an AWS account: `fanferro.Client(queue_prefix=f"{env}-", topic_prefix=f"{env}-")`,
    never hand-built `f"{env}-..."` names. Write names without the prefix everywhere (strings passed to
    `subscription`/`consumer`/`DeadLetterQueue` get it too); `prefixed=False` for shared resources, passed
    as handles; `queue.name` and events carry the prefixed name. `bucket_prefix=f"{env}-"` prefixes
    `LargePayloads` buckets the same way.
11. Typed code: fanferro checks under pyright (strict), mypy (`--strict`), ty and pyrefly; type the
    handler's parameter as the route's type or `fanferro.Message[T]` (checkers reject a handler of
    another type), call decorated typed handlers positionally, and install stubs of message
    classes' packages (`types-protobuf`).
12. Long-running consumers get liveness/readiness probes with
    `async with fanferro.health.serve(client, port=8080), client:` (`/livez`, `/readyz`), or
    `fanferro.health.touch_file(client, path=...)` for ECS command health checks (`fanferro guide deployment`). `client.consumer(..., max_receive_failures=N)` makes `run()` raise once
    receives keep failing with an error that is not retryable (deleted queue, denied access).
    `client.run()` runs the client's outbox relays too, also without a consumer: no task of your own.
    A web application runs `asyncio.create_task(client.run(install_signal_handlers=False))` in its
    lifespan, and at shutdown calls `client.stop()` and awaits that task.
    The probes and `client.health()` include outbox relays (`relay.health().not_ready()` says why one does
    not publish); a relay or consumer that is created but not run is not ready.
    Nor is one that stopped: `client.remove(consumer)` or `client.remove(relay)` after stopping it for good.
    Consumers verify SNS signatures and fetch SNS's certificate over HTTPS (`sns.<region>.amazonaws.com`):
    private subnets need a NAT gateway or an SNS interface VPC endpoint, or SNS-wrapped messages are
    retried for about an hour, then dead-lettered (`sns.certificate_unavailable`, `consumer.health()`). SNS does not sign the
    notifications of FIFO topics: `message.topic_verified` is `False`, and any sender to the queue can
    have written `message.topic_arn`.

## Skeleton

```python
client = fanferro.Client(source="urn:service:<name>", provisioning=fanferro.Provisioning.existing())  # or ensure()
topic = client.topic("<domain>-events")
queue = client.queue("<service>-<purpose>", dead_letter=fanferro.DeadLetterQueue("<service>-<purpose>-dlq"))
client.subscription(topic, queue, filter_policy={"fanferro.type": ["<domain>.<event>.v1"]})
consumer = client.consumer(queue, concurrency=20, retry=fanferro.RetryPolicy(max_attempts=5))

@consumer.route(MyEvent)
async def handle(event: MyEvent) -> None: ...

async def main() -> None:
    async with client:
        await client.run()
```

In AWS Lambda (SQS event source mapping with `FunctionResponseTypes: ["ReportBatchItemFailures"]`),
the same routes run per record, and failed records are returned as `batchItemFailures`:

```python
router = fanferro.Router()

@router.route(MyEvent)
async def handle(event: MyEvent) -> None: ...

handler = fanferro.aws_lambda.sqs_handler(client, router, queue=queue)  # the function's handler
```
