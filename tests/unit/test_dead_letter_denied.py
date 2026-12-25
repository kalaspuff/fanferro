"""What the consumer says when it may not send to its dead-letter queue."""

from __future__ import annotations

from typing import Any

import pytest

import fanferro
from fanferro.idempotency import InMemoryIdempotencyStore, idempotent
from fanferro.testing import MemoryBroker, memory_client, wait_for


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


async def test_health_tells_since_when_the_dead_letter_queue_takes_no_messages() -> None:
    # Only an event and a counter told, while the messages came back again and again.
    broker = MemoryBroker()
    client = memory_client(broker=broker)
    queue = client.queue("orders", dead_letter=fanferro.DeadLetterQueue("orders-dlq"))
    retry = fanferro.RetryPolicy(max_attempts=1, backoff=fanferro.Backoff.constant(0))
    consumer = client.consumer(queue, wait_time=1, visibility_timeout=2, retry=retry)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        raise fanferro.Reject("bad")

    async with client, consumer:
        assert (consumer.health().dead_letter_failures, consumer.health().dead_letter_failing_since) == (0, None)
        with broker.fail("sqs:SendMessage", code="AccessDenied", resource="orders-dlq"):
            await queue.send({"n": 1})
            await queue.send({"n": 2})
            await wait_for(lambda: consumer.health().dead_letter_failures >= 2)
            health = client.health().consumers["orders"]
            since, error = health.dead_letter_failing_since, health.last_dead_letter_error
            assert since is not None
            assert error is not None
            assert since <= error.at
            assert (error.category, error.code) == ("access_denied", "AccessDenied")
            assert health.healthy(), "a restart does not help"
            assert health.ready(), "it handles other messages"
        await wait_for(lambda: consumer.stats().engine.messages_dead_lettered >= 1, timeout=20)
        await wait_for(lambda: consumer.health().dead_letter_failures == 0)
        assert consumer.health().dead_letter_failing_since is None
        assert consumer.health().last_dead_letter_error is not None


async def test_health_counts_no_message_that_only_its_own_queue_kept() -> None:
    # The dead-letter queue took the copy, then the delete failed: that says nothing against the dead-letter queue.
    broker = MemoryBroker()
    client = memory_client(broker=broker)
    queue = client.queue("orders", dead_letter=fanferro.DeadLetterQueue("orders-dlq"))
    consumer = client.consumer(queue, wait_time=1, visibility_timeout=2)
    refused: list[fanferro.FanferroError] = []

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        try:
            await message.dead_letter("bad")
        except fanferro.FanferroError as error:
            refused.append(error)

    async with client, consumer:
        with broker.fail("sqs:SendMessage", code="AccessDenied", resource="orders-dlq"):
            await queue.send({"n": 1})
            await wait_for(lambda: len(refused) == 1)
            assert consumer.health().dead_letter_failures == 1
            assert consumer.health().dead_letter_failing_since is not None
        with broker.fail("sqs:DeleteMessage", code="AccessDenied"):
            await queue.send({"n": 2})
            await wait_for(lambda: len(refused) >= 2)
            health = consumer.health()
        assert getattr(refused[1], "operation", "").startswith("DeleteMessage"), refused[1]
        assert (health.dead_letter_failures, health.dead_letter_failing_since) == (0, None)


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


async def test_a_failed_delete_after_a_handed_back_copy_does_not_blame_the_send() -> None:
    # The warning named sqs:SendMessage, and no copies were sent for ten minutes.
    broker = MemoryBroker()
    client = memory_client(broker=broker)
    queue = client.queue("orders")
    store = InMemoryIdempotencyStore()
    consumer = client.consumer(queue, wait_time=1, middleware=[idempotent(store)])
    warnings: list[str] = []
    errors: list[fanferro.Event] = []
    client.on("config.warning", lambda event: warnings.append(event.message))
    client.on("consumer.error", errors.append)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None: ...

    async with client:
        await store.claim("orders:order-1", lock_ttl=60)  # by another worker
        with broker.fail("sqs:DeleteMessage", code="AccessDenied"):
            await queue.send({}, id="order-1")
            await fanferro.testing.consume_until(consumer, lambda: bool(errors))
        assert (await queue.approximate_count()).total == 2, "the copy was sent"
    assert errors[0].error is not None
    assert "sqs:DeleteMessage" in errors[0].error.message
    assert not [text for text in warnings if "sqs:SendMessage" in text]
