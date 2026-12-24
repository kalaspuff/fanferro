from __future__ import annotations

import asyncio
import time
from typing import Any, Literal

import pytest

import fanferro
from fanferro.middleware import HandlerNext
from fanferro.testing import consume_until, dispatch, wait_for
from tests.helpers import OrderCancelled, OrderCreated


async def test_a_failed_extension_does_not_hand_back_the_rest_of_the_group(
    memory_client: fanferro.Client, name: Any
) -> None:
    # A failed extension is not a failed settlement: the message is still acked as usual.
    queue = memory_client.queue(f"{name('extend-fails')}.fifo")
    seen: list[tuple[int, int]] = []
    errors: list[BaseException] = []
    consumer = memory_client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        seen.append((message.body.order_id, message.receive_count))
        if message.body.order_id == 0:
            try:
                await message.extend(1e30)
            except fanferro.FanferroError as error:
                errors.append(error)

    async with memory_client:
        await queue.send_batch(
            [fanferro.OutgoingMessage(body=OrderCreated(order_id=i), group_id="g") for i in range(3)]
        )
        await consume_until(consumer, lambda: len(seen) == 3)
    assert [type(error) for error in errors] == [fanferro.ValidationError]
    # The group's later messages were handled in the same receive, not handed back.
    assert seen == [(0, 1), (1, 1), (2, 1)]


async def test_a_message_cancelled_while_its_batch_is_collected_leaves_only_itself_out(
    memory_client: fanferro.Client, name: Any
) -> None:
    queue = memory_client.queue(name("batch-cancel"))
    batches: list[list[int]] = []

    async def impatient(message: fanferro.Message[Any], call_next: HandlerNext) -> None:
        # Order 1's first attempt gives up while its batch is still being collected.
        if message.json()["order_id"] == 1 and message.attempt == 1:
            async with asyncio.timeout(0.3):
                await call_next(message)
        else:
            await call_next(message)

    # Retried after its batch was handed over (a retry within max_wait would join the same batch).
    retry = fanferro.RetryPolicy(backoff=fanferro.Backoff.constant(2))
    consumer = memory_client.consumer(queue, wait_time=1, retry=retry, middleware=[impatient])

    @consumer.route(OrderCreated, batch=fanferro.Batch(max_size=10, max_wait=1))
    async def store(messages: list[fanferro.Message[OrderCreated]]) -> None:
        batches.append([message.body.order_id for message in messages])

    async with memory_client:
        await queue.send_batch([fanferro.OutgoingMessage(body=OrderCreated(order_id=i)) for i in (1, 2)])
        await consume_until(consumer, lambda: len(batches) == 2, timeout=10)
    assert batches == [[2], [1]]


async def test_a_consumer_used_with_dispatch_still_collects_its_batches_once_started(
    memory_client: fanferro.Client, name: Any
) -> None:
    # A dispatch hands its batch over at once, as no more messages can join it; a consumer that
    # receives must not keep doing so once the dispatch ended (it waits for max_wait).
    queue = memory_client.queue(name("dispatch-then-run"))
    consumer = memory_client.consumer(queue, wait_time=1)
    batches: list[list[int]] = []

    @consumer.route(OrderCreated, batch=fanferro.Batch(max_size=10, max_wait=2))
    async def store(messages: list[fanferro.Message[OrderCreated]]) -> None:
        batches.append([message.body.order_id for message in messages])

    result = await dispatch(consumer, OrderCreated(order_id=0))
    assert result.outcome == "acked"
    async with memory_client:
        await consumer.start()
        try:
            await queue.send(OrderCreated(order_id=1))
            await wait_for(lambda: consumer.stats().engine.messages_received == 1)
            await queue.send(OrderCreated(order_id=2))
            await wait_for(lambda: len(batches) == 2, timeout=10)
        finally:
            await consumer.stop()
    assert batches == [[0], [1, 2]]


def test_a_consumer_left_running_stops_without_waiting_for_its_long_poll(name: Any) -> None:
    # When its event loop ends, the consumer aborts the long poll in flight (wait_time=20 here)
    # instead of keeping asyncio.run() from returning until the poll ends.
    client = fanferro.testing.memory_client()
    queue = client.queue(name("orphaned-poll"))
    consumer = client.consumer(queue, wait_time=20)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None: ...

    async def leave_running() -> None:
        await consumer.start()
        await wait_for(lambda: consumer.stats().engine.receive_requests >= 1)

    started = time.monotonic()
    asyncio.run(leave_running())
    assert time.monotonic() - started < 10
    assert consumer.state == "stopped"
    asyncio.run(client.close())


def test_a_fifo_group_left_running_hands_back_its_later_messages_when_its_event_loop_ends(name: Any) -> None:
    # A handler that finishes its work when cancelled (asyncio.run() cancels every task left)
    # returns normally: the group's next messages must not be handled once the consumer stops.
    client = fanferro.testing.memory_client()
    queue = client.queue(f"{name('orphaned-group')}.fifo", attributes=fanferro.QueueAttributes(visibility_timeout=5))
    consumer = client.consumer(queue, wait_time=1)
    started = asyncio.Event()
    handled: list[int] = []

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        handled.append(message.body.order_id)
        if message.body.order_id == 0:
            started.set()
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                await asyncio.sleep(0)  # finishes its work, then returns

    async def leave_running() -> None:
        await queue.send_batch(
            [fanferro.OutgoingMessage(body=OrderCreated(order_id=i), group_id="g") for i in range(3)]
        )
        await consumer.start()
        await asyncio.wait_for(started.wait(), 10)

    asyncio.run(leave_running())
    assert consumer.state == "stopped"
    assert handled == [0]

    async def later() -> None:
        await asyncio.sleep(0.3)
        counts = await queue.approximate_count()
        # Message 0 was acked; the group's later messages were handed back unprocessed.
        assert (counts.visible, counts.in_flight) == (2, 0)
        await client.close()

    asyncio.run(later())


async def test_handler_timeouts_of_batch_routes_leave_out_the_wait_for_the_batch(
    memory_client: fanferro.Client, name: Any
) -> None:
    # The timeout bounds the batch handler's call, not each message's wait for its batch to fill.
    queue = memory_client.queue(name("batch-timeout"))
    consumer = memory_client.consumer(queue, wait_time=1, handler_timeout=0.5)
    batches: list[list[int]] = []
    failed: list[fanferro.Event] = []
    memory_client.on("message.failed", failed.append)

    @consumer.route(OrderCreated, batch=fanferro.Batch(max_size=10, max_wait=1))
    async def store(messages: list[fanferro.Message[OrderCreated]]) -> None:
        batches.append([message.body.order_id for message in messages])

    async with memory_client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: consumer.stats().processed == 1, timeout=10)
    assert batches == [[1]]
    assert failed == []


async def test_handler_time_is_measured_in_stats_and_processed_events(
    memory_client: fanferro.Client, name: Any
) -> None:
    queue = memory_client.queue(name("handler-time"))
    consumer = memory_client.consumer(queue, wait_time=1, concurrency=5)
    processed: list[fanferro.Event] = []
    memory_client.on("message.processed", processed.append)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        await asyncio.sleep(0.2)

    async with memory_client:
        await queue.send_batch([fanferro.OutgoingMessage(body=OrderCreated(order_id=i)) for i in range(5)])
        await consume_until(consumer, lambda: consumer.stats().processed == 5, timeout=10)
    assert 5 * 0.15 <= consumer.stats().handler_seconds < 5 * 5  # sleeps may end a little early on uvloop
    durations = [event.fields["duration"] for event in processed]
    assert len(durations) == 5
    assert all(0.15 <= duration < 5 for duration in durations), durations
    assert all(duration == round(duration, 6) for duration in durations), "rounded to microseconds"


async def test_a_batch_waiting_for_a_slot_is_handed_back_as_soon_as_the_consumer_stops(
    memory_client: fanferro.Client, name: Any
) -> None:
    # The cancellation's batch takes its slot after its message left it, when the order's handler
    # holds the only one: stopping hands the batch back at once, like any prefetched message,
    # instead of when the slot comes free.
    queue = memory_client.queue(name("batch-slot"), attributes=fanferro.QueueAttributes(visibility_timeout=30))
    consumer = memory_client.consumer(queue, wait_time=1, concurrency=1)
    started = asyncio.Event()
    finish = asyncio.Event()
    batches: list[list[int]] = []

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        started.set()
        await finish.wait()

    @consumer.route(OrderCancelled, batch=fanferro.Batch(max_size=1, max_wait=1))
    async def store(messages: list[fanferro.Message[OrderCancelled]]) -> None:
        batches.append([message.body.order_id for message in messages])

    async def handed_back() -> bool:
        return (await queue.approximate_count()).visible == 1

    async with memory_client:
        await queue.send_batch(
            [
                fanferro.OutgoingMessage(body=OrderCancelled(order_id=1)),
                fanferro.OutgoingMessage(body=OrderCreated(order_id=1)),
            ]
        )
        await consumer.start()
        await asyncio.wait_for(started.wait(), 10)
        stopping = asyncio.ensure_future(consumer.stop())
        try:
            await wait_for(handed_back, timeout=5)
        finally:
            finish.set()
            await stopping
    assert batches == []


async def test_a_batch_handler_call_counts_as_one_active_handler_and_its_time(
    memory_client: fanferro.Client, name: Any
) -> None:
    queue = memory_client.queue(name("batch-active"))
    consumer = memory_client.consumer(queue, wait_time=1)
    active: list[int] = []

    @consumer.route(OrderCreated, batch=fanferro.Batch(max_size=3, max_wait=1))
    async def store(messages: list[fanferro.Message[OrderCreated]]) -> None:
        active.append(consumer.stats().active)
        await asyncio.sleep(0.2)

    async with memory_client:
        await queue.send_batch([fanferro.OutgoingMessage(body=OrderCreated(order_id=i)) for i in range(3)])
        await consume_until(consumer, lambda: consumer.stats().processed == 3, timeout=10)
    assert active == [1]
    stats = consumer.stats()
    assert stats.active == 0
    assert 0.15 <= stats.handler_seconds < 5  # sleeps may end early on uvloop; the batch's call, once (not per message)


async def test_a_batch_handler_cancelled_from_elsewhere_fails_its_messages_with_that_cancellation(
    memory_client: fanferro.Client, name: Any
) -> None:
    queue = memory_client.queue(name("batch-stray-cancel"))
    failures: list[fanferro.Event] = []
    memory_client.on("message.failed", failures.append)
    consumer = memory_client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated, batch=fanferro.Batch(max_size=2, max_wait=1))
    async def store(messages: list[fanferro.Message[OrderCreated]]) -> None:
        future = asyncio.get_running_loop().create_future()
        future.cancel("upstream call cancelled")
        await future

    async with memory_client:
        await queue.send_batch([fanferro.OutgoingMessage(body=OrderCreated(order_id=i)) for i in range(2)])
        await consume_until(consumer, lambda: len(failures) == 2, timeout=10)
    assert [type(event.exception) for event in failures] == [fanferro.HandlerCancelledError] * 2
    for event in failures:
        cause = event.exception.__cause__  # type: ignore[union-attr]
        assert isinstance(cause, asyncio.CancelledError)
        assert cause.args == ("upstream call cancelled",)


@pytest.mark.parametrize(
    ("ordering", "fifo", "together"),
    [("auto", True, 1), ("auto", False, 3), ("fifo", False, 1), ("none", True, 3)],
)
async def test_ordering_says_whether_a_groups_messages_wait_for_each_other(
    ordering: Literal["auto", "fifo", "none"], fifo: bool, together: int, memory_client: fanferro.Client, name: Any
) -> None:
    queue = memory_client.queue(name("ordering") + (".fifo" if fifo else ""))
    running, most, handled = 0, 0, 0
    consumer = memory_client.consumer(queue, wait_time=1, ordering=ordering)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        nonlocal running, most, handled
        running += 1
        most = max(most, running)
        await asyncio.sleep(0.2)
        running -= 1
        handled += 1

    async with memory_client:
        await queue.send_batch(
            [fanferro.OutgoingMessage(body=OrderCreated(order_id=i), group_id="g") for i in range(3)]
        )
        await consume_until(consumer, lambda: handled == 3)
    assert most == together


@pytest.mark.parametrize("heartbeat", [True, False])
async def test_a_consumer_without_heartbeat_extends_no_message(
    heartbeat: bool, memory_client: fanferro.Client, name: Any
) -> None:
    queue, handled = memory_client.queue(name("no-heartbeat")), asyncio.Event()
    consumer = memory_client.consumer(queue, wait_time=1, visibility_timeout=3, heartbeat=heartbeat)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        await asyncio.sleep(2.3)
        handled.set()

    async with memory_client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, handled.is_set)
    assert bool(consumer.stats().engine.lease_extensions) is heartbeat
