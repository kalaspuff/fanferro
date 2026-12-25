"""Messages that a consumer dead-letters while SQS refuses to take them into the dead-letter queue."""

from __future__ import annotations

import asyncio
import dataclasses
from typing import Literal

import pytest

import fanferro
from fanferro.testing import MemoryBroker, memory_client, peek, wait_for

type Way = Literal["reject", "settle", "decode", "unroutable"]
REASONS: dict[Way, str] = {
    "reject": "no such customer",
    "settle": "no such customer",
    "decode": "decode failed",
    "unroutable": "no route matched",
}


@fanferro.message_type("order")
@dataclasses.dataclass
class Order:
    number: int


@pytest.mark.parametrize("way", REASONS)
@pytest.mark.parametrize("on_exhausted", ["dead_letter", "discard", "leave"])
async def test_a_message_that_was_to_be_dead_lettered_waits_for_that(
    way: Way, on_exhausted: Literal["dead_letter", "discard", "leave"]
) -> None:
    broker = MemoryBroker()
    client = memory_client(broker=broker)
    dead_letters = client.queue("orders-dlq")
    queue = client.queue("orders", attributes=fanferro.QueueAttributes(visibility_timeout=1))
    consumer = client.consumer(
        queue,
        wait_time=1,
        retry=fanferro.RetryPolicy(max_attempts=1),
        dead_letter=fanferro.DeadLetterPolicy(queue="orders-dlq", on_exhausted=on_exhausted),
    )
    refused: list[fanferro.Event] = []
    dropped: list[fanferro.Event] = []
    client.on("message.dead_letter_failed", refused.append)
    client.on("message.dropped", dropped.append)

    @consumer.route(Order)
    async def handle(message: fanferro.Message[Order]) -> None:
        if way == "settle":
            await message.dead_letter("no such customer")
        raise fanferro.Reject("no such customer")

    async with client:
        with broker.fail("sqs:SendMessage", code="AccessDenied", resource="orders-dlq"):
            if way == "decode":
                await queue.send(b"{oops", type="order", content_type="application/json")
            else:
                await queue.send({"number": 1}, type="other" if way == "unroutable" else "order")
            running = asyncio.create_task(consumer.run())
            await wait_for(lambda: len(refused) >= 3, timeout=20)

        async def arrived() -> bool:
            return bool(await peek(dead_letters))

        await wait_for(arrived, timeout=20)
        consumer.request_stop()
        await running
        [message] = await peek(dead_letters)
    assert dropped == []
    assert message.dead_letter_info is not None
    assert message.dead_letter_info.reason == REASONS[way]
    if way in ("reject", "decode"):
        error_type = message.dead_letter_info.document["error_type"]
        assert error_type == ("fanferro.actions.Reject" if way == "reject" else "fanferro.errors.DecodeError")
