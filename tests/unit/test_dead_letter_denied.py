"""What the consumer says when it may not send to its dead-letter queue."""

from __future__ import annotations

from typing import Any

import pytest

import fanferro
from fanferro.testing import MemoryBroker, memory_client


@pytest.mark.parametrize(("code", "told"), [("AccessDenied", True), ("AWS.SimpleQueueService.NonExistentQueue", False)])
async def test_a_denied_forward_names_the_permission(code: str, told: bool) -> None:
    broker = MemoryBroker()
    client = memory_client(broker=broker)
    queue = client.queue("orders", dead_letter=fanferro.DeadLetterQueue("orders-dlq"))
    consumer = client.consumer(queue, wait_time=1)
    failed: list[fanferro.Event] = []
    client.on("message.dead_letter_failed", failed.append)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        raise fanferro.Reject("bad")

    async with client:
        with broker.fail("sqs:SendMessage", code=code, resource="orders-dlq"):
            await queue.send({})
            await fanferro.testing.consume_until(consumer, lambda: bool(failed))
    assert ("grant the consumer sqs:SendMessage" in failed[0].message) is told


@pytest.mark.parametrize("denied", [True, False])
async def test_a_failed_delete_after_the_copy_is_told_from_a_failed_forward(denied: bool) -> None:
    # It named sqs:SendMessage, which the consumer had.
    broker = MemoryBroker()
    client = memory_client(broker=broker)
    queue = client.queue("orders", dead_letter=fanferro.DeadLetterQueue("orders-dlq"))
    consumer = client.consumer(queue, wait_time=1)
    failed: list[fanferro.Event] = []
    client.on("message.dead_letter_failed", failed.append)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        raise fanferro.Reject("bad")

    async with client:
        with broker.fail("sqs:DeleteMessage", code="AccessDenied" if denied else "InvalidAddress"):
            await queue.send({})
            await fanferro.testing.consume_until(consumer, lambda: bool(failed))
    assert "has a copy" in failed[0].message
    assert "sqs:SendMessage" not in failed[0].message
    assert ("grant the consumer sqs:DeleteMessage" in failed[0].message) is denied
