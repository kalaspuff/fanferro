"""The decorators of fanferro return the functions they decorate with their own types.

pyright, mypy, ty and pyrefly check the ``assert_type`` calls here (see ``test_api.py``): a
decorator that erased a handler to ``Any`` or ``(...) -> Awaitable[None]`` would fail them. pytest
runs them too, and checks that the decorators registered what they decorated.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, assert_type

import fanferro
import fanferro.aws_lambda
from fanferro.testing import build_message, memory_client

from .helpers import returns


@dataclass
class OrderPlaced:
    order_id: str


async def test_router_decorators_keep_handler_types() -> None:
    message = build_message({"n": 1})
    router = fanferro.Router()

    @router.route(OrderPlaced)
    async def on_order(order: OrderPlaced) -> None: ...

    @router.route
    async def on_message(message: fanferro.Message[Any]) -> None: ...

    @router.default
    async def fallback(message: fanferro.Message[Any]) -> None: ...

    assert_type(returns(on_order)(OrderPlaced("1")), None)
    await on_order(OrderPlaced("1"))
    assert_type(returns(on_message)(message), None)
    await on_message(message)
    assert_type(returns(fallback)(message), None)
    await fallback(message)
    assert [route.handler for route in router.routes] == [on_order, on_message, fallback]


async def test_consumer_decorators_keep_handler_types() -> None:
    client = memory_client()
    try:
        message = build_message({"n": 1})
        consumer = client.consumer(client.queue("typed-routes"))

        @consumer.route(OrderPlaced, priority=1, name="orders")
        async def on_order(order: OrderPlaced) -> None: ...

        @consumer.route
        async def on_message(message: fanferro.Message[Any]) -> None: ...

        @consumer.default
        async def fallback(message: fanferro.Message[Any]) -> None: ...

        assert_type(returns(on_order)(OrderPlaced("1")), None)
        await on_order(OrderPlaced("1"))
        assert_type(returns(on_message)(message), None)
        await on_message(message)
        assert_type(returns(fallback)(message), None)
        await fallback(message)
        routes = consumer.router.routes
        assert [route.handler for route in routes] == [on_order, on_message, fallback]
        assert (routes[0].name, routes[0].priority) == ("orders", 1)
        assert routes[2].fallback
    finally:
        await client.close()


async def test_lambda_handler_decorators_keep_handler_types() -> None:
    client = memory_client()
    try:
        message = build_message({"n": 1})
        handler = fanferro.aws_lambda.sqs_handler(client, queue="typed-lambda")

        @handler.route(OrderPlaced)
        async def on_order(order: OrderPlaced) -> None: ...

        @handler.default
        async def fallback(message: fanferro.Message[Any]) -> None: ...

        assert_type(returns(on_order)(OrderPlaced("1")), None)
        await on_order(OrderPlaced("1"))
        assert_type(returns(fallback)(message), None)
        await fallback(message)
        assert [route.handler for route in handler.router.routes] == [on_order, fallback]
    finally:
        await client.close()


async def test_batch_route_decorators_keep_handler_types() -> None:
    client = memory_client()
    try:
        message = build_message({"n": 1})
        router = fanferro.Router()
        consumer = client.consumer(client.queue("typed-batches"))
        handler = fanferro.aws_lambda.sqs_handler(client, queue="typed-batch-lambda")
        batch = fanferro.Batch(max_size=5)

        @router.route(OrderPlaced, batch=batch)
        async def store(orders: list[OrderPlaced]) -> None: ...

        @consumer.route(OrderPlaced, batch=batch, name="orders")
        async def partial(messages: list[fanferro.Message[OrderPlaced]]) -> fanferro.BatchResult | None:
            return fanferro.BatchResult([0])

        @handler.route(batch=batch)
        async def results(messages: list[fanferro.Message[Any]]) -> fanferro.BatchResult:
            return fanferro.BatchResult()

        assert_type(returns(store)([OrderPlaced("1")]), None)
        await store([OrderPlaced("1")])
        assert_type(returns(partial)([]), fanferro.BatchResult | None)
        assert len(await partial([]) or fanferro.BatchResult()) == 1
        assert_type(returns(results)([message]), fanferro.BatchResult)
        await results([message])
        assert [route.batch for route in router.routes] == [batch]
        assert consumer.router.routes[0].handler == partial
        assert handler.router.routes[0].handler == results
    finally:
        await client.close()


async def test_client_on_keeps_hook_types() -> None:
    client = memory_client()
    try:
        seen: list[fanferro.Event] = []
        event = fanferro.Event(fanferro.EventKind.MESSAGE_ACKED, logging.INFO, "acked", datetime.now(UTC))

        @client.on("message.*")
        async def alert(event: fanferro.Event) -> None:
            seen.append(event)

        @client.on(fanferro.EventKind.MESSAGE_ACKED)
        def count(event: fanferro.Event) -> int:
            return len(seen)

        unsubscribe = client.on("publish.*", seen.append)

        assert_type(returns(alert)(event), None)
        await alert(event)
        assert_type(count(event), int)
        assert_type(unsubscribe, Callable[[], None])
        unsubscribe()
        assert seen == [event]
    finally:
        await client.close()


@dataclass
class ExpressOrderPlaced(OrderPlaced):
    express: bool = True


async def test_typed_routes_take_handlers_of_their_type() -> None:
    # route(MessageType) takes a handler of the type, of a supertype or of its messages (type
    # checkers reject others, see test_misuse.py); the decorated handler keeps its argument type.
    router = fanferro.Router()
    order = ExpressOrderPlaced("1")

    @router.route(ExpressOrderPlaced)
    async def exact(order: ExpressOrderPlaced) -> None: ...

    @router.route(ExpressOrderPlaced)
    async def supertype(order: OrderPlaced) -> None: ...

    @router.route(ExpressOrderPlaced)
    async def message(message: fanferro.Message[OrderPlaced]) -> None: ...

    @router.route(ExpressOrderPlaced, name="any")
    async def anything(message: fanferro.Message[Any]) -> None: ...

    @router.route(ExpressOrderPlaced, batch=fanferro.Batch())
    async def messages(messages: Sequence[fanferro.Message[OrderPlaced]]) -> fanferro.BatchResult | None: ...

    @router.route(ExpressOrderPlaced, batch=fanferro.Batch())
    async def bodies(orders: list[ExpressOrderPlaced]) -> None: ...

    assert_type(returns(exact)(order), None)
    assert_type(returns(supertype)(order), None)
    assert_type(returns(message)(build_message(order)), None)
    assert_type(returns(anything)(build_message(order)), None)
    assert_type(returns(messages)([build_message(order)]), fanferro.BatchResult | None)
    assert_type(returns(bodies)([order]), None)
    await exact(order)
    await supertype(order)
    assert [route.pass_message for route in router.routes] == [False, False, True, True, True, False]


def _reserve(order_ids: list[str]) -> fanferro.Handler[OrderPlaced]:
    async def handle(order: OrderPlaced) -> None:
        order_ids.append(order.order_id)

    return handle


def _audit(seen: list[str]) -> fanferro.Handler[fanferro.Message[OrderPlaced]]:
    async def handle(message: fanferro.Message[OrderPlaced]) -> None:
        seen.append(message.id)

    return handle


def _store(stored: list[OrderPlaced]) -> fanferro.BatchHandler[OrderPlaced]:
    async def handle(orders: list[OrderPlaced]) -> fanferro.BatchResult | None:
        stored.extend(orders)
        return None

    return handle


async def test_handler_aliases_register_on_routes_of_their_type() -> None:
    router = fanferro.Router()
    order_ids: list[str] = []
    seen: list[str] = []
    stored: list[OrderPlaced] = []

    on_order = router.route(OrderPlaced)(_reserve(order_ids))
    on_message = router.route(OrderPlaced)(_audit(seen))
    on_batch = router.route(OrderPlaced, batch=fanferro.Batch(max_size=10))(_store(stored))
    assert_type(on_order, Callable[[OrderPlaced], Awaitable[None]])
    assert_type(on_message, Callable[[fanferro.Message[OrderPlaced]], Awaitable[None]])
    assert_type(on_batch, Callable[[list[OrderPlaced]], Awaitable[fanferro.BatchResult | None]])

    await on_order(OrderPlaced("1"))
    await on_message(build_message(OrderPlaced("2")))
    await on_batch([OrderPlaced("3")])
    assert (order_ids, seen != [], stored) == (["1"], True, [OrderPlaced("3")])
    assert len(router.routes) == 3
