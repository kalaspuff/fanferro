"""Misuse that every type checker must reject.

Each line below carries the error code each checker reports for it: ``# type: ignore[...]`` for
mypy, then pyright's, ty's and pyrefly's own comments. The checkers run with unused ignores as
errors (pyproject.toml, ``make typecheck``), so a line that stops being an error fails CI, and
each one reads only its own comments. The functions are never called: pytest only imports them.
"""

from __future__ import annotations

from dataclasses import dataclass

import fanferro
from fanferro.outbox import InMemoryOutbox, OutboxRecord, OutboxRelay
from fanferro.testing import check_outbox_store


@dataclass
class OrderPlaced:
    order_id: str


@dataclass
class OrderShipped:
    order_id: str


async def misspelt_or_misplaced_options(client: fanferro.Client, topic: fanferro.Topic, queue: fanferro.Queue) -> None:
    await topic.publish(OrderPlaced("1"), dely=3)  # type: ignore[call-arg]  # pyright: ignore[reportCallIssue]  # ty: ignore[unknown-argument]  # pyrefly: ignore[unexpected-keyword]
    await topic.publish(OrderPlaced("1"), delay=3)  # type: ignore[call-arg]  # pyright: ignore[reportCallIssue]  # ty: ignore[unknown-argument]  # pyrefly: ignore[unexpected-keyword]
    await queue.send(OrderPlaced("1"), sns_subject="x")  # type: ignore[call-arg]  # pyright: ignore[reportCallIssue]  # ty: ignore[unknown-argument]  # pyrefly: ignore[unexpected-keyword]
    client.consumer(queue, concurency=3)  # type: ignore[call-arg]  # pyright: ignore[reportCallIssue]  # ty: ignore[unknown-argument]  # pyrefly: ignore[unexpected-keyword]
    worker: fanferro.ConsumerOptions = {"concurency": 3}  # type: ignore[typeddict-unknown-key]  # pyright: ignore[reportAssignmentType]  # ty: ignore[unknown-typed-dict-constructor-key]  # pyrefly: ignore[bad-typed-dict-key]
    client.subscription(topic, queue, filter_polcy={})  # type: ignore[call-arg]  # pyright: ignore[reportCallIssue]  # ty: ignore[unknown-argument]  # pyrefly: ignore[unexpected-keyword]
    print(worker)


async def mistyped_values(client: fanferro.Client, queue: fanferro.Queue, consumer: fanferro.Consumer) -> None:
    await queue.send(OrderPlaced("1"), attributes={"x": object()})  # type: ignore[dict-item]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]  # pyrefly: ignore[bad-assignment]
    fanferro.RetryPolicy(max_attempts="3")  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]  # pyrefly: ignore[bad-argument-type]
    await consumer.stop(drain_timeout="5")  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]  # pyrefly: ignore[bad-argument-type]
    client.queue("q", large_payloads="bucket")  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]  # pyrefly: ignore[bad-argument-type]
    fanferro.Payload(b"{}").replace(mesage_type="x")  # type: ignore[call-arg]  # pyright: ignore[reportCallIssue]  # ty: ignore[unknown-argument]  # pyrefly: ignore[unexpected-keyword]


async def mistyped_dead_letter_filters(dlq: fanferro.Queue) -> None:
    await dlq.redrive(types=[1])  # type: ignore[list-item]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]  # pyrefly: ignore[bad-argument-type]
    await dlq.redrive(types=OrderPlaced)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]  # pyrefly: ignore[bad-argument-type]
    await dlq.delete_messages([OrderPlaced])  # type: ignore[call-arg]  # pyright: ignore[reportCallIssue]  # ty: ignore[too-many-positional-arguments]  # pyrefly: ignore[bad-argument-count]
    await dlq.delete_messages(type=OrderPlaced)  # type: ignore[call-arg]  # pyright: ignore[reportCallIssue]  # ty: ignore[unknown-argument]  # pyrefly: ignore[unexpected-keyword]


def handlers_of_another_type(consumer: fanferro.Consumer) -> None:
    @consumer.route(OrderPlaced)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType, reportCallIssue, reportUntypedFunctionDecorator]  # ty: ignore[no-matching-overload]  # pyrefly: ignore[no-matching-overload]
    async def shipped(order: OrderShipped) -> None: ...

    @consumer.route(OrderPlaced)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType, reportCallIssue, reportUntypedFunctionDecorator]  # ty: ignore[no-matching-overload]  # pyrefly: ignore[no-matching-overload]
    async def shipped_message(message: fanferro.Message[OrderShipped]) -> None: ...

    @consumer.route(OrderPlaced, batch=fanferro.Batch())  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType, reportCallIssue, reportUntypedFunctionDecorator]  # ty: ignore[no-matching-overload]  # pyrefly: ignore[no-matching-overload]
    async def shipped_batch(orders: list[OrderShipped]) -> None: ...


def handler_aliases_of_another_type(
    consumer: fanferro.Consumer,
    shipped: fanferro.Handler[OrderShipped],
    shipped_batch: fanferro.BatchHandler[OrderShipped],
) -> None:
    consumer.route(OrderPlaced)(shipped)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType, reportCallIssue]  # ty: ignore[no-matching-overload]  # pyrefly: ignore[no-matching-overload]
    consumer.route(OrderPlaced, batch=fanferro.Batch())(shipped_batch)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType, reportCallIssue]  # ty: ignore[no-matching-overload]  # pyrefly: ignore[no-matching-overload]


def handlers_that_are_not_async_or_return_values(client: fanferro.Client, consumer: fanferro.Consumer) -> None:
    @consumer.route(OrderPlaced)  # type: ignore[arg-type, type-var]  # pyright: ignore[reportArgumentType, reportCallIssue, reportUntypedFunctionDecorator]  # ty: ignore[no-matching-overload]  # pyrefly: ignore[no-matching-overload]
    def sync(order: OrderPlaced) -> None: ...

    @consumer.route  # type: ignore[type-var]  # pyright: ignore[reportArgumentType, reportCallIssue, reportUntypedFunctionDecorator]  # ty: ignore[no-matching-overload]  # pyrefly: ignore[no-matching-overload]
    def sync_typed(order: OrderPlaced) -> None: ...

    @consumer.route(OrderPlaced, batch=fanferro.Batch())  # type: ignore[arg-type, type-var]  # pyright: ignore[reportArgumentType, reportCallIssue, reportUntypedFunctionDecorator]  # ty: ignore[no-matching-overload]  # pyrefly: ignore[no-matching-overload]
    async def counting(orders: list[OrderPlaced]) -> int:
        return len(orders)

    @client.on("message.*")  # type: ignore[type-var]  # pyright: ignore[reportArgumentType, reportUntypedFunctionDecorator]  # ty: ignore[invalid-argument-type]  # pyrefly: ignore[bad-specialization]
    def hook(event: int) -> None: ...


def test_misuse_is_only_checked() -> None:
    assert callable(misspelt_or_misplaced_options)


async def misread_lambda_responses(handler: fanferro.aws_lambda.SqsEventHandler) -> None:
    response = await handler.handle({"Records": []})
    print(response["batchItemFailure"])  # type: ignore[typeddict-item]  # pyright: ignore[reportGeneralTypeIssues, reportUnknownArgumentType]  # ty: ignore[invalid-typed-dict-key]  # pyrefly: ignore[bad-typed-dict-key]
    identifier: int = response["batchItemFailures"][0]["itemIdentifier"]  # type: ignore[assignment]  # pyright: ignore[reportAssignmentType]  # ty: ignore[invalid-assignment]  # pyrefly: ignore[bad-assignment]
    print(identifier)


def telemetry_providers_of_the_wrong_kind() -> None:
    fanferro.Telemetry(meter_provider="global")  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]  # pyrefly: ignore[bad-argument-type]


def faults_need_a_code(broker: fanferro.MemoryBroker) -> None:
    broker.fail("sns:Publish")  # type: ignore[call-arg]  # pyright: ignore[reportCallIssue]  # ty: ignore[missing-argument]  # pyrefly: ignore[missing-argument]
    broker.fail("sns:Publish", code="Throttling", times="2")  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]  # pyrefly: ignore[bad-argument-type]


class HalfAnOutbox:
    async def claim_batch(self, limit: int) -> list[OutboxRecord]:
        return []


async def misused_outbox_checks(store: InMemoryOutbox) -> None:
    await check_outbox_store(store, store.add, lease=1)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]  # pyrefly: ignore[bad-argument-type]
    await check_outbox_store(lambda: store, store.add)  # type: ignore[call-arg]  # pyright: ignore[reportCallIssue]  # ty: ignore[missing-argument]  # pyrefly: ignore[missing-argument]
    await check_outbox_store(HalfAnOutbox, store.add, lease=1)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]  # pyrefly: ignore[bad-argument-type]


async def misused_runs(client: fanferro.Client, queue: fanferro.Queue) -> None:
    client.run()  # type: ignore[unused-coroutine]  # pyright: ignore[reportUnusedCoroutine]  # ty: ignore[unused-coroutine]  # pyrefly: ignore[unused-coroutine]
    await client.run(queue)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]  # pyrefly: ignore[bad-argument-type]
    client.remove("orders")  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]  # pyrefly: ignore[bad-argument-type]
    OutboxRelay(client, InMemoryOutbox(), max_store_failures="5")  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]  # pyrefly: ignore[bad-argument-type]


def misused_health_probes(client: fanferro.Client, queue: fanferro.Queue) -> None:
    fanferro.health.serve(client, 8080)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]  # pyrefly: ignore[bad-argument-type]
    fanferro.health.serve(queue)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]  # ty: ignore[invalid-argument-type]  # pyrefly: ignore[bad-argument-type]
    fanferro.health.serve(client, max_round_gap=5)  # type: ignore[call-arg]  # pyright: ignore[reportCallIssue]  # ty: ignore[unknown-argument]  # pyrefly: ignore[unexpected-keyword]
    fanferro.health.touch_file(client)  # type: ignore[call-arg]  # pyright: ignore[reportCallIssue]  # ty: ignore[missing-argument]  # pyrefly: ignore[missing-argument]
