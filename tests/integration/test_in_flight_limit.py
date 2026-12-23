"""SQS's limit of messages in flight: what consumers, redrives and peeks do when a queue reaches it.

On the memory broker only: MiniStack does not model the limit (docs/parity M16).
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator
from typing import Any

import pytest

import fanferro
from fanferro.testing import memory_client, wait_for


@contextlib.asynccontextmanager
async def busy_consumer(client: fanferro.Client, queue: fanferro.Queue, count: int) -> AsyncGenerator[asyncio.Event]:
    """A consumer that holds ``count`` messages of the queue until the event it yields is set."""
    done = asyncio.Event()

    async def wait(message: fanferro.Message[Any]) -> None:
        await done.wait()

    async with client.consumer(queue, wait, name="busy", concurrency=count, prefetch=0, wait_time=1) as consumer:
        await wait_for(lambda: consumer.in_flight == count, timeout=10)
        consumer.pause()  # it takes no others once these are done
        yield done
        done.set()


def test_the_limit_must_allow_a_message() -> None:
    assert fanferro.MemoryBroker().in_flight_limit == 120_000
    assert fanferro.MemoryBroker(in_flight_limit=3).in_flight_limit == 3
    for limit in (0, -1):
        with pytest.raises(fanferro.ValidationError, match="in_flight_limit must be at least 1"):
            fanferro.MemoryBroker(in_flight_limit=limit)


async def test_a_consumer_says_that_the_limit_keeps_messages_from_it() -> None:
    client = memory_client(broker=fanferro.MemoryBroker(in_flight_limit=3))
    queue = client.queue("orders")
    warnings: list[fanferro.Event] = []
    client.on("receive.in_flight_limit", warnings.append)
    handled: list[int] = []

    async def handle(message: fanferro.Message[int]) -> None:
        handled.append(message.body)

    async with client:
        for number in range(5):
            await queue.send(number)
        async with busy_consumer(client, queue, 3) as done, client.consumer(queue, handle, wait_time=1):
            await wait_for(lambda: bool(warnings), timeout=10)
            assert (warnings[0].fields["visible"], warnings[0].fields["in_flight"]) == (2, 3)
            assert "about 3 messages in flight" in warnings[0].message
            assert handled == []
            done.set()
            await wait_for(lambda: len(handled) == 2, timeout=10)


async def test_a_short_polling_consumer_gets_over_limit() -> None:
    client = memory_client(broker=fanferro.MemoryBroker(in_flight_limit=3))
    queue = client.queue("orders")
    async with client:
        for number in range(5):
            await queue.send(number)

        async def handle(message: fanferro.Message[int]) -> None: ...

        async with (
            busy_consumer(client, queue, 3),
            client.consumer(queue, handle, wait_time=0) as consumer,
        ):
            await wait_for(lambda: consumer.health().last_error is not None, timeout=10)
            failure = consumer.health().last_error
            assert failure is not None
            assert (failure.code, failure.retryable) == ("OverLimit", True)
            assert consumer.health().healthy()  # a restart does not help


@pytest.mark.parametrize("wait_time", [0, 1])
async def test_redrives_deletes_and_peeks_do_not_take_the_limit_for_an_empty_queue(wait_time: int) -> None:
    client = memory_client(broker=fanferro.MemoryBroker(in_flight_limit=3))
    dlq, orders = client.queue("orders-dlq"), client.queue("orders")
    async with client:
        for number in range(5):
            await dlq.send(number)
        async with busy_consumer(client, dlq, 3):
            with pytest.raises(fanferro.RedriveError, match="3 messages in flight") as redrive:
                await dlq.redrive(to=orders, wait_time=wait_time)
            assert (redrive.value.result.moved, redrive.value.result.unreached) == (0, 2)
            assert redrive.value.retryable
            assert isinstance(redrive.value.__cause__, fanferro.ThrottledError)
            with pytest.raises(fanferro.DeleteMessagesError, match="3 messages in flight"):
                await dlq.delete_messages(types=["orders.placed"], wait_time=wait_time)
            with pytest.raises(fanferro.ThrottledError, match="3 messages in flight"):
                await dlq.peek(wait_time=wait_time)
