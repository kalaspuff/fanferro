"""Cancelling the operations of the API at every step leaves the client working and nothing behind.

Each operation is cancelled after 0, 1, 2... iterations of the event loop, until it completes
without being cancelled; after each cancellation the client must publish and consume as before,
and no task of the operation may be left. Run with ``-W error`` (CI does) so that a "Task was
destroyed but it is pending" or an unretrieved exception fails them.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

import fanferro
from fanferro.testing import drain, wait_for
from tests.helpers import OrderCancelled, OrderCreated

MAX_STEPS = 400  # more than any of these operations takes on the memory broker of an idle machine


async def cancel_after(operation: Callable[[], Awaitable[Any]], steps: int) -> bool:
    """Runs ``operation`` and cancels it after ``steps`` loop iterations; whether it completed first."""
    task = asyncio.ensure_future(operation())
    for _ in range(steps):
        if task.done():
            break
        await asyncio.sleep(0)
    if task.done():
        task.result()
        return True
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    return False


async def nothing_left(client: fanferro.Client) -> None:
    """Waits until the client's consumers stopped and no task is left (a cancelled stop() completes)."""
    current = asyncio.current_task()

    def leftovers() -> list[asyncio.Task[Any]]:
        return [task for task in asyncio.all_tasks() if task is not current and task.get_name() != "fanferro-events"]

    def settled() -> bool:
        running = [consumer for consumer in client.consumers if consumer.state not in ("created", "stopped")]
        return not running and not leftovers()

    try:
        await wait_for(settled, timeout=10, interval=0.001)
    except TimeoutError:
        states = [consumer.state for consumer in client.consumers]
        raise AssertionError(f"left behind: {leftovers()}, consumers {states}") from None


async def still_works(client: fanferro.Client, queue: fanferro.Queue) -> None:
    await queue.send(OrderCreated(order_id=-1))
    received = await drain(queue, timeout=10)
    assert -1 in [message.json()["order_id"] for message in received]
    await nothing_left(client)


async def every_step(client: fanferro.Client, queue: fanferro.Queue, operation: Callable[[], Awaitable[Any]]) -> int:
    """Cancels ``operation`` after each of 0 to ``MAX_STEPS`` loop iterations, until it completes.

    Operations that wait on the native core count loop iterations while Tokio threads work: on a
    loaded machine they can take more than ``MAX_STEPS``, so one that has not completed by then
    runs once more without being cancelled, and must complete in time.
    """
    for steps in range(MAX_STEPS):
        completed = await cancel_after(operation, steps)
        await nothing_left(client)
        if completed:
            await still_works(client, queue)
            return steps
    await asyncio.wait_for(operation(), timeout=30)
    await nothing_left(client)
    await still_works(client, queue)
    return MAX_STEPS


async def test_cancelled_publishes(memory_client: fanferro.Client, name: Any) -> None:
    queue = memory_client.queue(name("publishes"))
    topic = memory_client.topic(name("publishes-topic"))
    memory_client.subscription(topic, queue)
    async with memory_client:
        await every_step(memory_client, queue, lambda: queue.send(OrderCreated(order_id=1)))
        await every_step(memory_client, queue, lambda: topic.publish(OrderCreated(order_id=1)))
        batch = [OrderCreated(order_id=index) for index in range(12)]
        await every_step(memory_client, queue, lambda: queue.publish_batch(batch))
        await every_step(memory_client, queue, lambda: topic.publish_batch(batch))
        await every_step(memory_client, queue, queue.approximate_count)


@pytest.mark.parametrize("delete", [False, True])
async def test_cancelled_redrives_and_deletes(memory_client: fanferro.Client, name: Any, delete: bool) -> None:
    """Wherever they are cancelled: no message is lost, copied or left hidden."""
    dlq = memory_client.queue(name("redrives-dlq"))
    target = memory_client.queue(name("redrives"))
    other = memory_client.queue(name("other"))
    created = 0

    async def redrive() -> Any:  # hides messages for 60 seconds
        if delete:
            return await dlq.delete_messages(types=[OrderCreated], wait_time=0)
        return await dlq.redrive(target, types=[OrderCreated], wait_time=0)

    async def settled() -> bool:
        # One look at both: the receive of a run cancelled before may still be answered between two of them, and the run
        # releases its messages then.
        nonlocal left, moved
        left, moved = await dlq.approximate_count(), await target.approximate_count()
        if left.in_flight or moved.in_flight:
            return False
        return 3 <= left.visible <= 3 + created if delete else left.visible + moved.visible == 3 + created

    async def nothing_left_to_move() -> bool:
        await redrive()
        return await settled() and left.visible == 3

    async def wait_until(condition: Callable[[], Awaitable[bool]]) -> None:
        try:
            await wait_for(condition, timeout=10, interval=0.001)  # far less than messages stay hidden
        except TimeoutError:
            raise AssertionError(f"of 3 and {created} messages: {left} are left, {moved} were moved") from None

    left = moved = fanferro.QueueCounts(visible=0, in_flight=0, delayed=0)
    async with memory_client:
        await target.resolve()
        await dlq.send_batch([OrderCancelled(order_id=index) for index in range(3)])
        # One complete run takes them all: checked first, while no cancelled run can hold any of them.
        await dlq.send_batch([OrderCreated(order_id=index) for index in range(25)])
        await redrive()
        created = 0 if delete else 25
        assert await settled(), (left, moved)
        assert left.visible == 3
        for steps in range(MAX_STEPS):
            await dlq.send_batch([OrderCreated(order_id=created + index) for index in range(2)])
            created += 2
            completed = await cancel_after(redrive, steps)
            await wait_until(settled)
            if completed:
                break
        await wait_until(nothing_left_to_move)
        await still_works(memory_client, other)


async def test_cancelled_consumer_starts_and_stops(memory_client: fanferro.Client, name: Any) -> None:
    queue = memory_client.queue(name("starts"))
    consumer = memory_client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        await asyncio.sleep(0.01)

    async def start_and_stop() -> None:
        await queue.send(OrderCreated(order_id=1))
        try:
            await consumer.start()
            await asyncio.sleep(0)
        finally:
            await consumer.stop()  # shielded: a cancelled stop() completes on its own

    async def stopped_start() -> None:
        try:
            await consumer.start()
        finally:
            # A cancelled start leaves the consumer stopped, or started: stop it either way.
            await asyncio.shield(consumer.stop())

    async with memory_client:
        await every_step(memory_client, queue, stopped_start)
        await every_step(memory_client, queue, start_and_stop)


async def test_cancelled_client_entries(name: Any) -> None:
    client = fanferro.testing.memory_client()
    queue = client.queue(name("entries"), dead_letter=fanferro.DeadLetterQueue(name("entries-dlq")))

    async def enter() -> None:
        await client.__aenter__()

    for steps in range(MAX_STEPS):
        completed = await cancel_after(enter, steps)
        async with client:
            await nothing_left(client)
            if completed:
                await still_works(client, queue)
        if completed:
            await client.close()
            break
