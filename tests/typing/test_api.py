"""What applications see of fanferro's public API, checked by every type checker CI runs.

CI runs pyright (strict), mypy (--strict), ty and pyrefly over ``tests/typing``: each ``assert_type``
must hold under all four, and nothing may be ``Any`` or unknown where fanferro has a real type
(pyright's strict mode reports those). pytest runs the functions too, on the memory broker, so the
code is also correct at runtime. Write what applications write, the way the guides show it.
"""

from __future__ import annotations

import asyncio
import datetime
import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal, assert_type

from pydantic import BaseModel

import fanferro
from fanferro import aws
from fanferro import matchers as m
from fanferro.aws_lambda import SqsBatchResponse, SqsEventHandler, sqs_handler
from fanferro.codecs import CodecRegistry, EncodedBody, default_codecs
from fanferro.envelopes import CloudEvents, Raw
from fanferro.envelopes.compat import TomodachiJSON
from fanferro.idempotency import Claim, IdempotencyMiddleware, InMemoryIdempotencyStore, idempotent
from fanferro.outbox import InMemoryOutbox, OutboxRecord, OutboxRelay, OutboxStore, RelayState, SqliteOutbox
from fanferro.testing import (
    DispatchResult,
    InjectedFault,
    OutboxContractError,
    OutboxRule,
    PublishedMessage,
    QueuedMessage,
    build_message,
    check_outbox_store,
    consume_until,
    dispatch,
    dispatch_batch,
    drain,
    invoke_sqs_handler,
    memory_client,
    peek,
    record_published,
    wait_for,
)

from .helpers import returns

type Outcome = Literal["acked", "retried", "requeued", "dead_lettered", "released", "discarded"]


@fanferro.message_type("billing.invoice_paid.v1")
class InvoicePaid(BaseModel):
    invoice_id: str
    amount_cents: int


@fanferro.message_type("orders.placed.v1")
@dataclass
class OrderPlaced:
    order_id: str
    total: int = 0


def test_declarations_have_their_types() -> None:
    client = fanferro.Client(
        source="urn:service:billing",
        region="eu-west-1",
        queue_prefix="dev-",
        topic_prefix="dev-",
        credentials=fanferro.Credentials("test", "test"),
        logging=fanferro.LoggingConfig(levels={"message.processed": logging.INFO}, disabled=["receive.*"]),
        telemetry=fanferro.Telemetry(),
        large_payloads=fanferro.LargePayloads(bucket="payloads", reference="both", bucket_owner="111122223333"),
        payload_fetch=fanferro.PayloadFetch(allowed_buckets=["theirs"], bucket_owners={"theirs": "111122223333"}),
        envelope=CloudEvents(),
    )
    topic = client.topic("billing-events", provisioning=fanferro.Provisioning.ensure())
    fifo = client.topic("ledger.fifo", group_id=lambda message: str(message.body))
    queue = client.queue(
        "ledger-updates",
        dead_letter=fanferro.DeadLetterQueue("ledger-updates-dlq", max_receive_count=10),
        attributes=fanferro.QueueAttributes(visibility_timeout=30),
        envelope=TomodachiJSON(),
    )
    subscription = client.subscription(topic, queue, filter_policy={"fanferro.type": ["billing.invoice_paid.v1"]})
    consumer = client.consumer(
        queue,
        concurrency=20,
        retry=fanferro.RetryPolicy(max_attempts=5, backoff=fanferro.Backoff.exponential(initial=2, maximum=300)),
        dead_letter=fanferro.DeadLetterPolicy(),
        shutdown=fanferro.ShutdownPolicy(),
        rate_limit=fanferro.RateLimit(per_second=50),
        handler_timeout=datetime.timedelta(seconds=30),
        middleware=[idempotent(), IdempotencyMiddleware(InMemoryIdempotencyStore(), ttl=3600)],
    )
    worker: fanferro.ConsumerOptions = {"concurrency": 20, "wait_time": 1}
    second = client.consumer(client.queue("second"), **worker)

    assert_type(client, fanferro.Client)
    assert_type(topic, fanferro.Topic)
    assert_type(fifo, fanferro.Topic)
    assert_type(queue, fanferro.Queue)
    assert_type(subscription, fanferro.Subscription)
    assert_type(consumer, fanferro.Consumer)
    assert_type(second, fanferro.Consumer)
    assert_type(queue.dead_letter_queue, fanferro.Queue | None)
    assert_type(topic.name, str)
    assert_type(topic.fifo, bool)
    assert_type(topic.large_payloads, fanferro.LargePayloads | None)
    assert_type(queue.attributes, dict[str, str])
    assert_type(queue.tags, dict[str, str])
    assert_type(queue.last_report, fanferro.ProvisioningReport | None)
    assert_type(subscription.filter_policy, dict[str, Any] | None)
    assert_type(client.queues, dict[str, fanferro.Queue])
    assert_type(client.topics, dict[str, fanferro.Topic])
    assert_type(client.consumers, list[fanferro.Consumer])
    client.remove(second)
    client.remove(OutboxRelay(client, InMemoryOutbox()))
    assert_type(client.codecs, fanferro.CodecRegistry)
    assert_type(client.types, fanferro.MessageTypes)
    assert_type(client.provisioning, fanferro.Provisioning)
    assert_type(client.queue_prefix, str)
    assert_type(consumer.name, str)
    assert_type(consumer.prefetch, int)
    assert_type(consumer.router, fanferro.Router)
    assert_type(consumer.retry_policy, fanferro.RetryPolicy)
    assert_type(consumer.dead_letter_policy, fanferro.DeadLetterPolicy)
    assert_type(consumer.rate_limit, fanferro.RateLimit | None)
    assert_type(fanferro.Retry(delay=30).delay, float | None)
    assert_type(fanferro.Requeue(delay=datetime.timedelta(seconds=5)).delay, float | None)
    assert queue.dead_letter_queue is not None
    assert consumer.rate_limit == fanferro.RateLimit(per_second=50)


async def test_publishing_returns_typed_results() -> None:
    client = memory_client()
    topic = client.topic("typed-publish")
    queue = client.queue("typed-publish-worker")
    fifo = client.queue("typed-publish.fifo")
    client.subscription(topic, queue)
    async with client:
        result = await topic.publish(
            InvoicePaid(invoice_id="inv-1", amount_cents=1299),
            attributes={"tenant": "acme", "amount": Decimal("12.99"), "retries": 3},
            subject="inv-1",
        )
        assert_type(result, fanferro.PublishResult)
        assert_type(result.message_id, str)
        assert_type(result.sequence_number, str | None)
        sent = await queue.send(OrderPlaced("1"), delay=datetime.timedelta(seconds=0), headers={"schemaversion": 2})
        assert_type(sent, fanferro.PublishResult)
        await fifo.send(OrderPlaced("2"), group_id="2", deduplication_id="d")
        batch = await topic.publish_batch([InvoicePaid(invoice_id="a", amount_cents=1)])
        assert_type(batch, fanferro.BatchPublishResult)
        assert_type(batch.successful, list[fanferro.PublishResult])
        assert_type(batch.failed, list[fanferro.BatchFailure])
        assert_type(await queue.send_batch([OrderPlaced("3"), OrderPlaced("4")]), fanferro.BatchPublishResult)
        outgoing = fanferro.OutgoingMessage(InvoicePaid(invoice_id="b", amount_cents=2), type="billing.other")
        assert_type(await topic.publish(outgoing), fanferro.PublishResult)
        options: fanferro.TopicPublishOptions = {"attributes": {"tenant": "acme"}}
        await topic.publish({"a": 1}, **options)
        prepared = await topic.prepare(InvoicePaid(invoice_id="c", amount_cents=3))
        assert_type(prepared, fanferro.PreparedMessage)
        assert_type(prepared.to_json(), str)
        assert_type(prepared.fifo_group, str | None)
        again = fanferro.PreparedMessage.from_json(prepared.to_json())
        assert_type(await client.publish_prepared(again), fanferro.PublishResult)
        assert_type(await queue.prune_topic_permissions(), list[str])
        counts = await queue.approximate_count()
        assert_type(counts, fanferro.QueueCounts)
        assert_type(counts.visible, int)
        assert batch.ok


async def test_handlers_and_messages_are_typed() -> None:
    client = memory_client()
    queue = client.queue("typed-handlers", dead_letter=fanferro.DeadLetterQueue("typed-handlers-dlq"))
    consumer = client.consumer(queue, wait_time=1)
    seen: list[str] = []

    @consumer.route(InvoicePaid)
    async def on_paid(event: InvoicePaid) -> None:
        seen.append(event.invoice_id)

    async def on_either(message: fanferro.Message[InvoicePaid | OrderPlaced]) -> None:
        assert_type(message.body, InvoicePaid | OrderPlaced)

    consumer.route(InvoicePaid)(on_either)  # one handler of a union, a route per member
    consumer.route(OrderPlaced)(on_either)

    @consumer.route(OrderPlaced, when=m.header("schemaversion") >= 2, priority=10)
    async def on_order(message: fanferro.Message[OrderPlaced]) -> None:
        assert_type(message.body, OrderPlaced)
        assert_type(message.id, str)
        assert_type(message.type, str | None)
        assert_type(message.attempt, int)
        assert_type(message.topic_arn, str | None)
        assert_type(message.topic_verified, bool | None)
        assert_type(message.headers, dict[str, fanferro.messages.HeaderValue])
        assert_type(message.attribute("tenant"), fanferro.messages.AttributeScalar | None)
        assert_type(message.attribute("tenant", "none"), fanferro.messages.AttributeScalar)
        assert_type(message.json(), Any)
        assert_type(message.dead_letter_info, fanferro.DeadLetterInfo | None)
        assert_type(message.outcome, Outcome | None)
        if message.body.total < 0:
            raise fanferro.Reject("negative total")
        seen.append(message.body.order_id)

    @consumer.route(when=(m.attribute("tenant") == "acme") & m.body("order.express").exists())
    async def express(message: fanferro.Message[Any]) -> None:
        assert_type(message.ack(), fanferro.Settlement)

    @consumer.default
    async def unknown(message: fanferro.Message[bytes]) -> None:
        assert_type(message.body, bytes)

    assert_type(returns(on_paid)(InvoicePaid(invoice_id="i", amount_cents=1)), None)
    assert_type(returns(express)(build_message({"order": {"express": True}})), None)
    assert_type(returns(unknown)(build_message(b"raw")), None)
    assert_type(m.header("schemaversion"), m.Field)
    assert_type(m.topic() == "orders", m.Matcher)

    message = build_message(OrderPlaced("1"), attempt=4, topic="billing", headers={"schemaversion": 2})
    assert_type(message, fanferro.Message[OrderPlaced])
    await on_order(message)
    async with client:
        await queue.send(InvoicePaid(invoice_id="q", amount_cents=1))
        await consumer.run_until_idle(pending=True)
        stats = consumer.stats()
        assert_type(stats, fanferro.ConsumerStats)
        assert_type(stats.processed, int)
        assert_type(stats.engine.messages_acked, int)
        health = client.health()
        assert_type(health, fanferro.ClientHealth)
        assert_type(health.healthy(), bool)
        assert_type(health.problems(), tuple[str, ...])
        assert_type(health.not_ready(), tuple[str, ...])
        assert_type(health.connected, bool)
        assert_type(health.consumers, Mapping[str, fanferro.ConsumerHealth])
        assert_type(consumer.health().receive_gap, float)
        assert_type(client.metrics().consumers[consumer.name].engine.messages_acked, int)
        assert_type(client.metrics().client.messages_published, int)
    assert seen == ["1", "q"]


async def test_testing_helpers_are_typed() -> None:
    router = fanferro.Router()
    kept: list[OrderPlaced] = []

    @router.route(OrderPlaced)
    async def keep(order: OrderPlaced) -> None:
        kept.append(order)

    result = await dispatch(router, OrderPlaced("1"), dead_letter_queue=True)
    assert_type(result, DispatchResult)
    assert_type(result.outcome, Outcome | None)
    assert_type(result.calls, list[tuple[str, dict[str, Any]]])
    results = await dispatch_batch(router, [OrderPlaced("2"), OrderPlaced("3")])
    assert_type(results, list[DispatchResult])

    client = memory_client()
    topic = client.topic("typed-testing")
    queue = client.queue("typed-testing-worker", dead_letter=fanferro.DeadLetterQueue("typed-testing-dlq"))
    client.subscription(topic, queue)
    consumer = client.consumer(queue, router, wait_time=1)
    async with client:
        with record_published(client) as published:
            await topic.publish(OrderPlaced("4"))
        assert_type(published.messages, list[PublishedMessage])
        assert_type(published.to(topic), list[PublishedMessage])
        assert_type(published.bodies(topic), list[Any])
        queued = await peek(queue)
        assert_type(queued, list[QueuedMessage])
        assert_type(queued[0].visible, bool)
        await consume_until(consumer, lambda: len(kept) == 4)
        await wait_for(lambda: len(kept) == 4, timeout=5)
        dead_letter_queue = queue.dead_letter_queue
        assert dead_letter_queue is not None
        drained = await drain(dead_letter_queue)
        assert_type(drained, list[fanferro.Message[bytes]])
        redriven = await dead_letter_queue.redrive(types=[OrderPlaced, "billing.invoice_paid.v1"], reason="unroutable")
        assert_type(redriven, fanferro.RedriveResult)
        assert_type(redriven.skipped, int)
        assert_type(redriven.unreached, int | None)
        deleted = await dead_letter_queue.delete_messages(types=(OrderPlaced,), dry_run=True)
        assert_type(deleted, fanferro.DeleteMessagesResult)
        assert_type(deleted.matched, dict[str, int])
        assert_type(deleted.not_deleted, list[fanferro.RedriveFailure])
    assert [order.order_id for order in kept] == ["1", "2", "3", "4"]
    assert drained == []

    broker = fanferro.MemoryBroker(in_flight_limit=1_000)
    assert_type(broker.in_flight_limit, int)
    broker.create_bucket("typed-uploads", owner="111122223333")
    assert_type(broker.create_topic("typed-topic", owner="111122223333", attributes={"DisplayName": "x"}), str)
    assert_type(broker.create_queue("typed-queue", owner="111122223333"), str)
    broker.put_object("typed-uploads", "incoming/a", b"data")
    assert_type(broker.get_object("typed-uploads", "incoming/a"), bytes | None)
    assert_type(broker.object_keys("typed-uploads", prefix="incoming/"), list[str])
    with broker.fail("sns:Publish", code="ThrottlingException", times=2, resource="orders") as fault:
        assert_type(fault, InjectedFault)
    assert_type(fault.failures, int)
    assert_type(fault.calls, int)
    assert_type(fault.active, bool)
    assert_type(fault.times, int | None)
    assert_type(fault.resource, str | None)
    later = broker.fail("sqs:ReceiveMessage", code="AWS.SimpleQueueService.NonExistentQueue", after=3)
    assert_type(later, InjectedFault)
    later.clear()
    broker.clear_faults()


async def test_lambda_handler_is_typed() -> None:
    client = memory_client()
    queue = client.queue("typed-lambda-api")
    router = fanferro.Router()
    booked: list[str] = []

    @router.route(InvoicePaid)
    async def book(payment: InvoicePaid) -> None:
        booked.append(payment.invoice_id)

    handler = sqs_handler(client, router, queue=queue, retry=fanferro.RetryPolicy(max_attempts=3))
    assert_type(handler, SqsEventHandler)
    async with client:
        await queue.send(InvoicePaid(invoice_id="p-1", amount_cents=100))
        response = await invoke_sqs_handler(handler, queue)
        assert_type(response, SqsBatchResponse)
        assert_type(response["batchItemFailures"][0]["itemIdentifier"] if response["batchItemFailures"] else "", str)
        assert_type(await handler.handle({"Records": []}), SqsBatchResponse)
    assert response == {"batchItemFailures": []}
    assert booked == ["p-1"]


class SqlOutbox:
    """An application's outbox store (a protocol implemented structurally)."""

    def __init__(self) -> None:
        self.records: list[OutboxRecord] = []

    async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
        return self.records[:limit]

    async def mark_published(self, ids: Sequence[str]) -> None:
        self.records = [record for record in self.records if record.id not in ids]

    async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None: ...

    async def mark_abandoned(self, record: OutboxRecord, error: BaseException) -> None: ...


class RedisStore:
    """An application's idempotency store."""

    async def claim(self, key: str, *, lock_ttl: float) -> Claim:
        return Claim.ACQUIRED

    async def complete(self, key: str, *, ttl: float) -> None: ...

    async def release(self, key: str) -> None: ...


class CsvCodec:
    """An application's codec."""

    name = "csv"

    def can_encode(self, value: object) -> bool:
        return False

    def encode(self, value: Any) -> EncodedBody:
        return EncodedBody(str(value).encode(), "text/csv")

    def can_decode(self, target: Any, content_type: str | None) -> bool:
        return False

    def decode(self, data: bytes, target: Any, content_type: str | None) -> Any:
        return data.decode()

    def type_name(self, target: Any) -> str | None:
        return None


class LegacyEnvelope:
    """An application's envelope."""

    name = "legacy"

    def wrap(self, payload: fanferro.Payload) -> fanferro.WireMessage:
        return fanferro.WireMessage(payload.data, {"legacy": "1"})

    def unwrap(self, wire: fanferro.WireMessage) -> fanferro.Payload | None:
        return fanferro.Payload(wire.body).replace(message_type="legacy", headers={"v": 1})


async def tenant(context: fanferro.PublishContext, call_next: fanferro.PrepareNext) -> fanferro.PreparedMessage:
    return await call_next(context)


async def timing(message: fanferro.Message[Any], call_next: fanferro.HandlerNext) -> None:
    await call_next(message)


async def runs_consumers_and_relays(client: fanferro.Client, consumer: fanferro.Consumer, store: OutboxStore) -> None:
    relay = OutboxRelay(client, store, max_store_failures=5)
    assert_type(await client.run(consumer, relay), None)
    await client.run(relay, install_signal_handlers=False)
    await client.run()
    running = asyncio.create_task(client.run(install_signal_handlers=False))
    client.stop()
    assert_type(await running, None)
    assert_type(await asyncio.wait_for(client.run(consumer), 60), None)


class ReportingClient(fanferro.Client):
    async def run(self, *targets: fanferro.Consumer | OutboxRelay, install_signal_handlers: bool = True) -> None:
        await super().run(*targets, install_signal_handlers=install_signal_handlers)


async def test_application_protocols_and_middleware_are_accepted() -> None:
    client = memory_client(
        codecs=CodecRegistry([CsvCodec(), *default_codecs()]),
        envelope=LegacyEnvelope(),
        accept_envelopes=[LegacyEnvelope(), Raw()],
        publish_middleware=[tenant],
        consume_middleware=[timing],
    )
    client.types.register(OrderPlaced, "orders.placed.v1")
    consumer = client.consumer(client.queue("typed-protocols"), middleware=[IdempotencyMiddleware(RedisStore())])
    store = SqlOutbox()
    relay = OutboxRelay(client, store)
    outbox = InMemoryOutbox()
    topic = client.topic("typed-outbox")
    unsubscribe = client.on(["message.acked", fanferro.EventKind.MESSAGE_RECEIVED], lambda event: None)
    assert_type(unsubscribe, Callable[[], None])
    async with client:
        record_id = outbox.add(await topic.prepare(OrderPlaced("1")))
        assert_type(record_id, str)
        assert_type(await OutboxRelay(client, outbox).run_once(), int)
        assert_type(await relay.run_once(), int)
        assert_type(client.relays, list[OutboxRelay])
        assert_type(relay.state, RelayState)
        health = relay.health()
        assert_type(health, fanferro.RelayHealth)
        assert_type(health.healthy(max_relay_gap=90), bool)
        assert_type(health.not_ready(), tuple[str, ...])
        assert_type(health.refusing, Mapping[str, fanferro.RelayFailure])
        assert_type(health.oldest_pending_at, datetime.datetime | None)
        assert_type(health.failed, bool)
        assert_type(client.health().relays, Mapping[str, fanferro.RelayHealth])
    unsubscribe()
    assert consumer.name == "typed-protocols"
    assert outbox.pending == []


def test_an_application_types_its_own_options_and_error_kinds() -> None:
    def pause(delay: fanferro.Duration = 30) -> fanferro.Retry:
        return fanferro.Retry("later", delay=delay)

    pause(datetime.timedelta(minutes=1))

    def is_permission(error: fanferro.AwsError) -> bool:
        assert_type(
            error.kind,
            Literal[
                "throttling",
                "transient",
                "timeout",
                "network",
                "not_found",
                "access_denied",
                "invalid_request",
                "kms",
                "receipt_handle_invalid",
                "service",
            ],
        )
        return error.kind == "access_denied" or error.kind == "kms"

    assert not is_permission(fanferro.ThrottledError("slow down"))


def describe(error: fanferro.FanferroError) -> str:
    assert_type(error.retryable, bool)
    if isinstance(error, fanferro.AwsError):
        assert_type(error.code, str | None)
        assert_type(error.request_id, str | None)
        return f"{error.code}: {error.request_id}"
    return str(error)


def test_errors_and_aws_events_are_typed() -> None:
    assert describe(fanferro.ThrottledError("slow down")) == "None: None"
    assert describe(fanferro.ValidationError("too long")) == "too long"
    assert_type(fanferro.ProvisioningError.retryable, bool)
    assert_type(fanferro.AttributeValue.number(Decimal("1.5")), fanferro.AttributeValue)
    message = build_message(aws.S3Event())
    assert_type(message.body.records, tuple[aws.S3EventRecord, ...])
    assert_type(aws.EventBridgeMetadata.of(message), aws.EventBridgeMetadata | None)
    assert aws.EventBridgeMetadata.of(message) is None

    task = aws.EcsTaskStateChange(task_arn="arn:aws:ecs:eu-north-1:111122223333:task/c/t", last_status="STOPPED")
    assert_type(task.cluster_name, str | None)
    assert_type(task.failed_containers, tuple[aws.EcsContainer, ...])
    assert_type(task.container("web"), aws.EcsContainer | None)


def test_telemetry_providers_are_typed() -> None:
    from opentelemetry.metrics import MeterProvider, NoOpMeterProvider
    from opentelemetry.trace import NoOpTracerProvider, TracerProvider

    telemetry = fanferro.Telemetry(tracer_provider=NoOpTracerProvider(), meter_provider=NoOpMeterProvider())
    assert_type(telemetry.tracer_provider, TracerProvider | None)
    assert_type(telemetry.meter_provider, MeterProvider | None)


async def test_outbox_stores_are_typed(tmp_path: Path) -> None:
    sqlite = SqliteOutbox(tmp_path / "shop.db", lease=datetime.timedelta(minutes=1))
    store: OutboxStore = sqlite
    assert_type(sqlite.schema, str)
    await sqlite.create_table()
    assert_type(await store.claim_batch(1), Sequence[OutboxRecord])
    memory = InMemoryOutbox(lease=2)
    assert_type(await check_outbox_store(lambda: memory, memory.add, lease=2), None)
    error = OutboxContractError("claims end", "nothing came back")
    assert_type(error.rule, OutboxRule)


async def test_health_probes_are_typed(tmp_path: Path) -> None:
    client = memory_client()
    queue = client.queue("typed-probes")
    consumer = client.consumer(queue)
    relay = OutboxRelay(client, InMemoryOutbox(), name="orders", round_timeout=datetime.timedelta(seconds=20))
    probes = fanferro.health.serve(client, consumer, relay, port=0, max_receive_gap=datetime.timedelta(minutes=2))
    async with probes as server, client:
        assert_type(server, fanferro.health.HealthServer)
        assert_type(server.port, int)
    async with fanferro.health.touch_file(client, path=tmp_path / "live", interval=1) as file:
        assert_type(file, fanferro.health.HealthFile)
        assert_type(file.path, Path)
