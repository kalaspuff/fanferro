"""What the consumer says when it may not send to its dead-letter queue."""

from __future__ import annotations

from typing import Any

import pytest

import fanferro
from fanferro.idempotency import InMemoryIdempotencyStore, idempotent
from fanferro.testing import MemoryBroker, memory_client, wait_for


@pytest.mark.parametrize(
    ("code", "told"),
    [
        ("AccessDenied", "sqs:SendMessage on it"),
        ("KMS.AccessDeniedException", "kms:GenerateDataKey and kms:Decrypt on that key"),
        ("ExpiredToken", None),
        ("SignatureDoesNotMatch", None),
        ("AWS.SimpleQueueService.NonExistentQueue", None),
    ],
)
async def test_a_denied_forward_names_the_permission(code: str, told: str | None) -> None:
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
    said = " ".join(failed[0].message.split())
    assert f"grant the consumer {told}" in said if told else "grant" not in said


@pytest.mark.parametrize(("code", "told"), [("AccessDenied", True), ("ExpiredToken", False)])
async def test_a_denied_delete_after_the_forward_names_the_permission(code: str, told: bool) -> None:
    # Credentials that expired between the two calls were said to lack a permission, which they had.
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
        with broker.fail("sqs:DeleteMessage", code=code):
            await queue.send({})
            await fanferro.testing.consume_until(consumer, lambda: bool(failed))
    assert "the dead-letter queue has a copy" in failed[0].message
    assert ("grant the consumer sqs:DeleteMessage" in failed[0].message) is told


@pytest.mark.parametrize(("code", "told"), [("AccessDenied", True), ("ExpiredToken", False)])
async def test_heartbeats_name_a_permission_only_if_it_is_missing(code: str, told: bool) -> None:
    broker = MemoryBroker()
    client = memory_client(broker=broker)
    queue = client.queue("orders")
    beat = fanferro.Heartbeat(interval=0.05)
    seen: list[fanferro.Event] = []
    client.on(["config.warning", "lease.extension_failed"], seen.append)

    async def handle(message: fanferro.Message[Any]) -> None:
        await wait_for(lambda: any(event.kind == "lease.extension_failed" for event in seen))

    consumer = client.consumer(queue, handle, wait_time=1, visibility_timeout=5, heartbeat=beat)
    async with client:
        with broker.fail("sqs:ChangeMessageVisibility", code=code):
            await queue.send({})
            await fanferro.testing.consume_until(consumer, lambda: consumer.stats().processed == 1)
    warned = [event for event in seen if event.fields.get("permission") == "sqs:ChangeMessageVisibility"]
    assert bool(warned) is told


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


@pytest.mark.parametrize(
    ("operation", "code", "permission", "copies"),
    [
        ("sqs:DeleteMessage", "AccessDenied", "sqs:DeleteMessage", 1),
        ("sqs:SendMessage", "AccessDenied", "sqs:SendMessage", 0),
        ("sqs:SendMessage", "KMS.AccessDeniedException", "kms:GenerateDataKey and kms:Decrypt", 0),
    ],
)
async def test_a_denied_hand_back_names_its_permission_and_ends_the_copies(
    operation: str, code: str, permission: str, copies: int
) -> None:
    # Without the pause after a denied delete, each receive of the message and its copies adds a copy.
    broker = MemoryBroker()
    client = memory_client(broker=broker)
    queue = client.queue("orders")
    store = InMemoryIdempotencyStore()
    middleware = [idempotent(store, retry_delay=1)]
    consumer = client.consumer(queue, wait_time=1, visibility_timeout=2, middleware=middleware)
    warnings: list[str] = []
    back: list[fanferro.Event] = []
    client.on("config.warning", lambda event: warnings.append(event.message))
    client.on("message.retry_scheduled", back.append)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None: ...

    async with client:
        await store.claim("orders:order-1", lock_ttl=60)  # by another worker
        await queue.send({}, id="order-1")
        with broker.fail(operation, code=code):
            await fanferro.testing.consume_until(consumer, lambda: len(back) >= 3)
        assert (await queue.approximate_count()).total == 1 + copies
    [text] = [text for text in warnings if "may not" in text]
    assert [name for name in ("sqs:DeleteMessage", "sqs:SendMessage", "kms:") if name in text] == [
        permission.split("GenerateDataKey", maxsplit=1)[0]
    ]
    assert f"({permission})" in text
