"""Idempotency keys of the application's own that do not tell messages apart."""

from __future__ import annotations

from typing import Any

import pytest

import fanferro
from fanferro.idempotency import idempotent
from fanferro.testing import memory_client


@pytest.mark.parametrize(
    ("ids", "told"),
    [
        pytest.param([str(n) for n in range(12)], 1, id="many messages, told once"),
        pytest.param([str(n) for n in range(5)], 0, id="a few copies under ids of their own"),
        pytest.param(["a", "b"] * 6, 0, id="copies of two messages"),
    ],
)
async def test_a_key_that_is_the_same_for_all_messages_is_told(ids: list[str], told: int) -> None:
    client = memory_client()
    queue = client.queue("points", dead_letter=fanferro.DeadLetterQueue("points-dlq"))
    warnings: list[fanferro.Event] = []
    handled: list[str] = []
    client.on("config.warning", warnings.append)
    dedup = idempotent(key=lambda message: f"order:{message.attribute('order_id')}")
    consumer = client.consumer(queue, wait_time=1, concurrency=1, middleware=[dedup])

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        handled.append(message.id)

    async with client:
        for message_id in ids:
            await queue.send({"order_id": message_id}, id=message_id)
        await consumer.run_until_idle(pending=True)
    assert len(handled) == 1
    assert len(warnings) == told
    if told:
        assert "do not tell messages apart" in warnings[0].message


async def test_other_keys_are_not_counted_together(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("fanferro.idempotency._KEYS_WATCHED", 3)
    client = memory_client()
    queue = client.queue("points", dead_letter=fanferro.DeadLetterQueue("points-dlq"))
    warnings: list[fanferro.Event] = []
    client.on("config.warning", warnings.append)
    dedup = idempotent(key=lambda message: str(message.json()["order"]))
    consumer = client.consumer(queue, wait_time=1, concurrency=1, middleware=[dedup])

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None: ...

    async with client:
        for order in range(20):  # each published twice
            await queue.send({"order": order})
            await queue.send({"order": order})
        await consumer.run_until_idle(pending=True)
    assert consumer.stats().duplicates == 20
    assert warnings == []
    assert dedup._skipped is not None
    assert len(dedup._skipped) == 3
