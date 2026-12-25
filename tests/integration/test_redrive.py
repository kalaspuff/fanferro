"""Inspecting (peek) and redriving dead-letter queues, from Python and from the ``fanferro dlq`` command."""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
from typing import Any

import pytest

import fanferro
from fanferro import __main__ as cli
from fanferro.envelopes import CloudEvents, Raw
from fanferro.testing import consume_until, memory_client, wait_for
from tests.conftest import ClientFactory
from tests.helpers import OrderCancelled, OrderCreated

FAST_RETRY = fanferro.Backoff.constant(0)
# A stopped consumer's aborted long poll would take the redriven messages on MiniStack (SQS keeps
# serving it); finishing the poll on stop releases what it returns.
POLITE = fanferro.ShutdownPolicy(abort_receives=False)


def queue_with_dlq(client: fanferro.Client, base: str) -> fanferro.Queue:
    return client.queue(base, dead_letter=fanferro.DeadLetterQueue(f"{base}-dlq", max_receive_count=50))


@pytest.mark.parametrize("strategy", ["visibility", "requeue"])
async def test_redriven_messages_get_a_fresh_retry_budget(
    client_factory: ClientFactory, name: Any, strategy: str
) -> None:
    client = client_factory()
    queue = queue_with_dlq(client, name("orders"))
    dlq = queue.dead_letter_queue
    assert dlq is not None
    broken = True
    attempts: list[tuple[int, int]] = []
    retry = fanferro.RetryPolicy(max_attempts=3, backoff=FAST_RETRY, strategy=strategy)  # type: ignore[arg-type]
    dead: list[fanferro.Event] = []
    client.on("message.dead_lettered", dead.append)

    def consumer() -> fanferro.Consumer:
        consumer = client.consumer(queue, wait_time=1, retry=retry, shutdown=POLITE)

        @consumer.route(OrderCreated)
        async def handle(message: fanferro.Message[OrderCreated]) -> None:
            attempts.append((message.body.order_id, message.attempt))
            if broken:
                raise ValueError(f"cannot process {message.body.order_id}")

        return consumer

    async with client:
        await queue.send_batch([OrderCreated(order_id=1), OrderCreated(order_id=2)])
        await consume_until(consumer(), lambda: len(dead) == 2)

        peeked = await dlq.peek()
        assert sorted(message.json()["order_id"] for message in peeked) == [1, 2]
        for message in peeked:
            info = message.dead_letter_info
            assert info is not None
            assert info.reason == "retries exhausted"
            assert info.error_type is not None
            assert info.error_type.endswith("ValueError")
            assert message.source == info.source == queue.arn
            assert (message.requeued_attempts > 0) == (strategy == "requeue")
            assert "fanferro.dead-letter" in message.raw_attributes
            assert not any(name.startswith("fanferro.") for name in message.attributes)
        # Peeking leaves the messages in the queue.
        assert len(await dlq.peek(limit=5)) == 2

        broken = False
        attempts.clear()
        result = await dlq.redrive()
        assert result.ok, result
        assert result.moved == 2
        assert result.destinations == {queue.url: 2}
        assert await dlq.peek() == []

        await consume_until(consumer(), lambda: len(attempts) == 2)
    # Each redriven message is processed at its first attempt (it would have been dead-lettered
    # again after one attempt with requeue's attempt count kept).
    assert sorted(attempts) == [(1, 1), (2, 1)]


async def test_redrive_can_keep_the_attempt_count(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = queue_with_dlq(client, name("kept"))
    dlq = queue.dead_letter_queue
    assert dlq is not None
    attempts: list[int] = []
    retry = fanferro.RetryPolicy(max_attempts=3, backoff=FAST_RETRY, strategy="requeue")
    consumer = client.consumer(queue, wait_time=1, retry=retry, shutdown=POLITE)
    dead: list[fanferro.Event] = []
    client.on("message.dead_lettered", dead.append)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        attempts.append(message.attempt)
        raise ValueError("still broken")

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: len(dead) == 1)
        result = await dlq.redrive(reset_attempts=False)
        assert result.moved == 1
        await consume_until(consumer, lambda: len(dead) == 2)
    # The kept count makes the redriven message's first receive its last attempt.
    assert attempts == [1, 2, 3, 3]


async def test_messages_without_a_source_are_left_until_redriven_to_a_queue(
    client_factory: ClientFactory, name: Any
) -> None:
    client = client_factory()
    dlq = client.queue(name("manual-dlq"))
    target = client.queue(name("target"))
    async with client:
        await dlq.send_batch([OrderCreated(order_id=i) for i in range(3)])
        result = await dlq.redrive()
        assert result.moved == 0
        assert not result.ok
        assert len(result.not_moved) == 3
        assert all(isinstance(failure.error, fanferro.ValidationError) for failure in result.not_moved)
        assert all(message.source is None and message.dead_letter_info is None for message in await dlq.peek())

        result = await dlq.redrive(target, limit=2)
        assert (result.moved, result.destinations) == (2, {target.url: 2})
        assert len(await dlq.peek()) == 1
        assert len(await target.peek()) == 2

        with pytest.raises(fanferro.ValidationError):
            await dlq.redrive(dlq)
        with pytest.raises(fanferro.ValidationError):
            await dlq.redrive(limit=0)
        with pytest.raises(fanferro.ValidationError):
            await dlq.redrive(max_per_second=0)
        with pytest.raises(fanferro.ValidationError):
            await dlq.peek(0)


def order_id(message: fanferro.PeekedMessage) -> int:
    return int(message.json()["order_id"])


async def dead_lettered_orders(client: fanferro.Client, base: str) -> tuple[fanferro.Queue, fanferro.Queue]:
    """A queue and its dead-letter queue with orders 1 and 2 created, and orders 3 and 4 cancelled."""
    queue = queue_with_dlq(client, base)
    dlq = queue.dead_letter_queue
    assert dlq is not None
    dead: list[fanferro.Event] = []
    unsubscribe = client.on("message.dead_lettered", dead.append)
    consumer = client.consumer(queue, wait_time=1, retry=fanferro.RetryPolicy(max_attempts=1), shutdown=POLITE)

    @consumer.route(OrderCreated)
    async def created(order: OrderCreated) -> None:
        raise ValueError("broken")

    @consumer.route(OrderCancelled)
    async def cancelled(order: OrderCancelled) -> None:
        raise ValueError("broken")

    await queue.send_batch([OrderCreated(order_id=1), OrderCreated(order_id=2)])
    await queue.send_batch([OrderCancelled(order_id=3), OrderCancelled(order_id=4)])
    await consume_until(consumer, lambda: len(dead) == 4)
    unsubscribe()
    return queue, dlq


def contents(messages: list[fanferro.PeekedMessage]) -> dict[str, Any]:
    """What may not change about messages that stay in a queue."""
    return {
        message.sqs_message_id: (message.body, message.raw_attributes, message.sent_at, message.group_id)
        for message in messages
    }


async def test_redrive_of_some_types_leaves_the_others_as_they_were(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    async with client:
        queue, dlq = await dead_lettered_orders(client, name("typed"))
        before = contents([message for message in await dlq.peek(wait_time=0) if order_id(message) > 2])

        result = await dlq.redrive(types=[OrderCreated], wait_time=0)
        assert result.ok, result
        assert (result.moved, result.skipped, result.unreached) == (2, 2, 0)
        assert result.destinations == {queue.url: 2}
        # Visible at once, not when a visibility timeout runs out.
        assert contents(await dlq.peek(wait_time=0)) == before
        assert sorted(order_id(message) for message in await queue.peek(wait_time=0)) == [1, 2]

        assert (await dlq.redrive(types=["test.order_cancelled.v1"], reason="unroutable", wait_time=0)).moved == 0
        result = await dlq.redrive(types=["test.order_cancelled.v1"], reason="retries exhausted", limit=1, wait_time=0)
        assert (result.moved, result.skipped) == (1, 0)
        assert len(await dlq.peek(wait_time=0)) == 1


async def test_delete_messages_of_some_types(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    async with client:
        _, dlq = await dead_lettered_orders(client, name("deleted"))
        all_messages = contents(await dlq.peek(wait_time=0))
        kept = contents([message for message in await dlq.peek(wait_time=0) if order_id(message) > 2])

        preview = await dlq.delete_messages(types=[OrderCreated], dry_run=True, wait_time=0)
        assert preview == fanferro.DeleteMessagesResult(
            deleted=0, matched={"test.order_created.v1": 2}, skipped=2, dry_run=True
        )
        assert contents(await dlq.peek(wait_time=0)) == all_messages

        result = await dlq.delete_messages(types=[OrderCreated, "unknown"], wait_time=0)
        assert result == fanferro.DeleteMessagesResult(deleted=2, matched={"test.order_created.v1": 2}, skipped=2)
        assert result.ok
        assert contents(await dlq.peek(wait_time=0)) == kept

        assert (await dlq.delete_messages(reason="retries exhausted", limit=1, wait_time=0)).deleted == 1
        assert len(await dlq.peek(wait_time=0)) == 1


async def test_types_are_read_from_every_builtin_envelope(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    dlq = client.queue(name("envelopes-dlq"))
    async with client:
        await dlq.send(OrderCreated(order_id=1))
        await dlq.send(OrderCreated(order_id=2), envelope=CloudEvents())
        await dlq.send(OrderCreated(order_id=3), envelope=CloudEvents(type_attribute=None))
        await dlq.send({"order_id": 4}, envelope=Raw())  # no type
        await dlq.send_batch([OrderCancelled(order_id=5)])

        preview = await dlq.delete_messages(types=["test.order_created.v1"], dry_run=True, wait_time=0)
        assert (preview.matched, preview.skipped) == ({"test.order_created.v1": 3}, 2)
        assert (await dlq.delete_messages(types=[OrderCreated], wait_time=0)).deleted == 3
        assert len(await dlq.peek(wait_time=0)) == 2


@pytest.mark.parametrize("filtered", [False, True])
@pytest.mark.parametrize("strategy", ["visibility", "requeue", "requeue without ids", "sqs"])
async def test_a_redrive_ends_while_its_messages_fail_again(
    client_factory: ClientFactory, name: Any, strategy: str, filtered: bool
) -> None:
    # They came back to the dead-letter queue as new messages, and were moved over and over (#448).
    client = client_factory()
    receives = 1 if strategy == "sqs" else 50
    queue = client.queue(name("failing"), dead_letter=fanferro.DeadLetterQueue(name("dlq"), max_receive_count=receives))
    dlq = queue.dead_letter_queue
    assert dlq is not None
    retry = fanferro.RetryPolicy(
        max_attempts=99 if strategy == "sqs" else 2,
        backoff=FAST_RETRY,
        strategy="requeue" if strategy.startswith("requeue") else "visibility",
    )
    # Messages of another producer may have no id but SQS's, which a requeued copy does not keep.
    envelope = Raw(id_attribute=None) if strategy == "requeue without ids" else None
    consumer = client.consumer(queue, wait_time=1, retry=retry, shutdown=POLITE)
    handled: list[int] = []

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        handled.append(message.body.order_id)
        raise ValueError("still broken")

    async with client:
        await queue.send_batch([OrderCreated(order_id=n) for n in range(3)], envelope=envelope)
        await consumer.start()

        async def dead_lettered() -> bool:
            return (await dlq.approximate_count()).visible == 3

        await wait_for(dead_lettered, timeout=20)
        result = await asyncio.wait_for(dlq.redrive(types=[OrderCreated] if filtered else None, wait_time=2), 30)
        await wait_for(dead_lettered, timeout=20)
        await consumer.stop()
        assert result.moved == 3
        assert all("failed again" in str(failure.error) for failure in result.not_moved)
        assert len(handled) == (6 if strategy == "sqs" else 12)


class VersionedEnvelope:
    """An application's envelope: a raw message whose type carries the version in an attribute."""

    name = "versioned"

    def wrap(self, payload: fanferro.Payload) -> fanferro.WireMessage:
        return Raw().wrap(payload)

    def unwrap(self, wire: fanferro.WireMessage) -> fanferro.Payload | None:
        version = wire.attributes.get("schema-version")
        payload = Raw().unwrap(wire)
        if version is None or payload is None:
            return None
        return fanferro.Payload(payload.data, message_type=f"{payload.message_type}.v{version.value}", id=payload.id)


async def test_a_message_a_custom_envelope_may_claim_is_not_deleted_by_guess(
    client_factory: ClientFactory, name: Any
) -> None:
    # SQS's redrive policy moved these: no type was recorded. The consumer reads "order.v2" where the
    # built-in Raw after the custom envelope reads "order", and deleted the message.
    client = client_factory(accept_envelopes=[CloudEvents(), VersionedEnvelope(), Raw()])
    dlq = client.queue(name("custom-dlq"))
    async with client:
        await dlq.send({"n": 1}, type="order", attributes={"schema-version": "2"})
        await dlq.send({"n": 2}, type="order", envelope=CloudEvents())  # claimed before the custom one is asked
        result = await dlq.delete_messages(types=["order"], wait_time=0)
        assert (result.matched, result.skipped) == ({"order": 1}, 1)
        assert [message.json()["n"] for message in await dlq.peek(wait_time=0)] == [1]


async def test_a_type_alias_matches_its_class(name: Any) -> None:
    client = memory_client()
    client.types.register(OrderCreated, "test.order_created.v2", "test.order_created.v1")
    dlq = client.queue(name("aliases-dlq"))
    async with client:
        await dlq.send({"order_id": 2}, type="test.order_created.v1")
        await dlq.send(OrderCreated(order_id=1))
        result = await dlq.delete_messages(types=[OrderCreated])
        assert result.matched == {"test.order_created.v1": 1, "test.order_created.v2": 1}


async def test_filters_on_a_fifo_queue_keep_the_order_and_say_what_was_not_reached(
    client_factory: ClientFactory, name: Any
) -> None:
    client = client_factory()
    dlq = client.queue(f"{name('ledger-dlq')}.fifo")
    target = client.queue(f"{name('ledger')}.fifo")

    async def send(message: Any, group: str) -> None:
        await dlq.send(message, group_id=group, deduplication_id=f"{group}-{message.order_id}")

    async with client:
        await send(OrderCreated(order_id=1), "a")
        await send(OrderCancelled(order_id=2), "a")
        await send(OrderCreated(order_id=3), "a")
        await send(OrderCreated(order_id=4), "b")
        await send(OrderCreated(order_id=5), "b")

        result = await dlq.redrive(target, types=[OrderCreated])
        assert not result.ok
        assert (result.moved, result.skipped) == (3, 1)
        # Order 3 is behind order 2, which stays: received or not, it is not moved past it.
        assert result.unreached is not None
        assert len(result.not_moved) + result.unreached == 1, result
        moved = [(message.group_id, order_id(message)) for message in await target.peek()]
        assert [entry for entry in moved if entry[0] == "a"] == [("a", 1)]
        assert [entry for entry in moved if entry[0] == "b"] == [("b", 4), ("b", 5)]
        assert [order_id(message) for message in await dlq.peek()] == [2, 3]


async def test_messages_a_run_holds_are_not_out_of_reach_when_counts_lag(name: Any) -> None:
    # docs/parity M17: SQS still counts the messages of a run as visible when it ends. The in-memory
    # broker plays that lag.
    broker = fanferro.MemoryBroker()
    async with fanferro.Client(broker=broker, provisioning=fanferro.Provisioning.ensure()) as client:
        dlq = client.queue(f"{name('ledger-dlq')}.fifo")
        target = client.queue(f"{name('ledger')}.fifo")
        await target.resolve()
        for number in range(12):  # one receive returns ten of them, and none while those are held
            message = OrderCreated(order_id=number) if number == 0 else OrderCancelled(order_id=number)
            await dlq.send(message, group_id="a", deduplication_id=str(number))
        broker.lag_message_counts(3)  # longer than the last receive waits
        assert (await dlq.approximate_count()).visible == 12
        result = await dlq.redrive(target, types=[OrderCreated])
        assert (result.moved, result.skipped, result.unreached) == (1, 9, 2)
        broker.lag_message_counts(0)
        assert (await dlq.approximate_count()).visible == 11
    with pytest.raises(ValueError, match="0 or more"):
        broker.lag_message_counts(-1)


async def test_a_filter_is_needed_and_checked(name: Any) -> None:
    client = memory_client()
    queue = queue_with_dlq(client, name("checked"))
    dlq = queue.dead_letter_queue
    assert dlq is not None
    async with client:
        await dlq.send(OrderCreated(order_id=1))
        with pytest.raises(fanferro.ValidationError, match="needs types or reason"):
            await dlq.delete_messages()
        for types in ("test.order_created.v1", OrderCreated, [], [""], [None], 3):
            with pytest.raises(fanferro.ValidationError, match="types must"):
                await dlq.delete_messages(types=types)  # type: ignore[arg-type]
            with pytest.raises(fanferro.ValidationError, match="types must"):
                await dlq.redrive(types=types)  # type: ignore[arg-type]
        with pytest.raises(fanferro.ValidationError, match="reason must"):
            await dlq.delete_messages(reason="")
        for limit in (0, True, 1.5):
            with pytest.raises(fanferro.ValidationError, match="limit must"):
                await dlq.delete_messages(types=[OrderCreated], limit=limit)  # type: ignore[arg-type]
        # Receiving a message that stays counts towards the maximum of a queue's own redrive policy.
        await queue.send(OrderCreated(order_id=2))
        with pytest.raises(fanferro.ValidationError, match="redrive policy"):
            await queue.delete_messages(types=[OrderCreated])
        with pytest.raises(fanferro.ValidationError, match="redrive policy"):
            await queue.redrive(dlq, types=[OrderCreated])
        assert len(await dlq.peek()) == 1
        assert len(await queue.peek()) == 1


async def test_offloaded_payloads_are_neither_fetched_nor_deleted(name: Any) -> None:
    broker = fanferro.MemoryBroker()
    client = memory_client(broker=broker)
    offload = fanferro.LargePayloads("payloads", threshold=1, create_bucket=True)
    dlq = client.queue(name("offloaded-dlq"), large_payloads=offload)
    async with client:
        await client.provision()
        await dlq.send(OrderCreated(order_id=1))
        await dlq.send(OrderCancelled(order_id=2))
        with broker.fail("s3:GetObject", code="AccessDenied") as fault:
            result = await dlq.delete_messages(types=[OrderCreated])
        assert (result.deleted, result.skipped, fault.failures) == (1, 1, 0)
        assert len(broker.object_keys("payloads")) == 2


async def test_a_delete_that_a_failed_receive_stops_releases_what_it_held(name: Any) -> None:
    broker = fanferro.MemoryBroker()
    client = memory_client(broker=broker)
    dlq = client.queue(name("stopped-dlq"))
    async with client:
        await dlq.send_batch([OrderCreated(order_id=1), OrderCancelled(order_id=2)])
        with (
            broker.fail("sqs:ReceiveMessage", code="AccessDenied", after=1),
            pytest.raises(fanferro.DeleteMessagesError, match="stopped after deleting 1 message") as raised,
        ):
            await dlq.delete_messages(types=[OrderCreated])
        assert (raised.value.result.deleted, raised.value.result.skipped) == (1, 1)
        assert isinstance(raised.value.__cause__, fanferro.AwsError)
        assert not raised.value.retryable
        assert [order_id(message) for message in await dlq.peek()] == [2]


async def test_messages_that_cannot_be_deleted_are_reported(name: Any) -> None:
    broker = fanferro.MemoryBroker()
    client = memory_client(broker=broker)
    dlq = client.queue(name("undeleted-dlq"))
    async with client:
        await dlq.send(OrderCreated(order_id=1))
        with broker.fail("sqs:DeleteMessage", code="InvalidParameterValue"):
            result = await dlq.delete_messages(types=[OrderCreated])
        assert (result.deleted, result.matched, result.ok) == (0, {"test.order_created.v1": 1}, False)
        [failure] = result.not_deleted
        assert failure.destination is None
        assert isinstance(failure.error, fanferro.AwsError)
        assert len(await dlq.peek()) == 1


@pytest.mark.parametrize(
    "code",
    [
        "AccessDenied",
        "KmsAccessDenied",
        "KMS.DisabledException",
        "KMS.AccessDeniedException",
        "AWS.SimpleQueueService.NonExistentQueue",
    ],
)
async def test_a_run_stops_when_every_delete_or_send_is_refused(name: Any, code: str) -> None:
    # Without sqs:DeleteMessage, a redrive copied the whole dead-letter queue, and again each time (#457).
    broker = fanferro.MemoryBroker()
    client = memory_client(broker=broker)
    queue = queue_with_dlq(client, name("refused"))
    dlq = queue.dead_letter_queue
    assert dlq is not None
    async with client:
        await dlq.send_batch([OrderCreated(order_id=n) for n in range(35)])
        with broker.fail("sqs:SendMessage", code=code), pytest.raises(fanferro.RedriveError) as raised:
            await dlq.redrive(queue)
        assert isinstance(raised.value.__cause__, fanferro.AwsError)
        assert (raised.value.retryable, raised.value.result.moved) == (False, 0)
        assert len(raised.value.result.not_moved) == 10

        with broker.fail("sqs:DeleteMessage", code=code):
            with pytest.raises(fanferro.DeleteMessagesError, match="after deleting 0 message") as undeleted:
                await dlq.delete_messages(types=[OrderCreated])
            assert len(undeleted.value.result.not_deleted) == 10
            with pytest.raises(fanferro.RedriveError, match="after moving 10 message") as raised:
                await dlq.redrive(queue)
        assert (raised.value.result.moved, len(raised.value.result.not_deleted)) == (10, 10)
        # At most a batch is in both queues, and nothing stays hidden.
        assert (await queue.approximate_count()).visible == 10
        assert (await dlq.approximate_count()).visible == 35


async def _dead_lettered(client: fanferro.Client, name: Any, order: list[str]) -> dict[str, fanferro.Queue]:
    """Queues that share a dead-letter queue, which holds a message of each queue named in ``order``."""
    shared = fanferro.DeadLetterQueue(name("shared-dlq"), max_receive_count=50)
    queues = {kind: client.queue(name(kind), dead_letter=shared) for kind in sorted(set(order))}

    async def broken(message: fanferro.Message[Any]) -> None:
        raise ValueError("broken")

    retry = fanferro.RetryPolicy(max_attempts=1)
    for kind, group in itertools.groupby(order):
        await queues[kind].send_batch([OrderCreated(order_id=n) for n, _ in enumerate(group)])
        await client.consumer(queues[kind], broken, wait_time=1, retry=retry).run_until_idle(pending=True)
    return queues


@pytest.mark.parametrize("options", [{}, {"limit": 5}, {"max_per_second": 1000}, {"types": [OrderCreated]}])
@pytest.mark.parametrize("first", ["refusing", "accepting"])
async def test_a_queue_that_refuses_messages_does_not_keep_those_of_others(
    name: Any, first: str, options: dict[str, Any]
) -> None:
    # More than a batch in front: a run that stopped there would stop there each time.
    broker = fanferro.MemoryBroker()
    client = memory_client(broker=broker)
    other = "accepting" if first == "refusing" else "refusing"
    async with client:
        queues = await _dead_lettered(client, name, [first] * 12 + [other] * 5 + [first] * 3)
        dlq = queues[first].dead_letter_queue
        assert dlq is not None
        with broker.fail("sqs:SendMessage", code="AccessDenied", resource=queues["refusing"].name) as fault:
            result = await dlq.redrive(**options)
        accepted = options.get("limit", 5 if first == "refusing" else 15)
        assert result.destinations == {queues["accepting"].url: accepted}
        assert fault.failures <= 1, "not asked again"
        assert all(isinstance(failure.error, fanferro.AccessDeniedError) for failure in result.not_moved)
        if "limit" not in options:
            assert result.moved + len(result.not_moved) == 20
        assert (await dlq.approximate_count()).visible == 20 - accepted


@pytest.mark.parametrize("accepted", [0, 1])
async def test_a_redrive_whose_queues_all_refuse_messages_raises(name: Any, accepted: int) -> None:
    broker = fanferro.MemoryBroker()
    client = memory_client(broker=broker)
    async with client:
        queues = await _dead_lettered(client, name, ["a"] * 12 + ["b"] * 12 + ["a"] * 12 + ["b"] * 12)
        dlq = queues["a"].dead_letter_queue
        assert dlq is not None
        with contextlib.ExitStack() as faults:
            for queue in queues.values():
                fault = broker.fail("sqs:SendMessage", code="AccessDenied", resource=queue.name, after=accepted)
                faults.enter_context(fault)
            with pytest.raises(fanferro.RedriveError) as raised:
                await dlq.redrive()
        assert isinstance(raised.value.__cause__, fanferro.AccessDeniedError)
        result = raised.value.result
        assert (result.moved > 0, result.moved + len(result.not_moved)) == (accepted > 0, 48)
        assert (await dlq.approximate_count()).visible == 48 - result.moved


async def test_a_redrive_does_not_raise_when_another_queue_failed_for_a_moment(name: Any) -> None:
    broker = fanferro.MemoryBroker()
    client = memory_client(broker=broker)
    async with client:
        queues = await _dead_lettered(client, name, ["a"] * 2 + ["b"] * 3)
        dlq = queues["a"].dead_letter_queue
        assert dlq is not None
        with (
            broker.fail("sqs:SendMessage", code="AccessDenied", resource=queues["a"].name),
            broker.fail("sqs:SendMessage", code="Throttling", resource=queues["b"].name, times=1),
        ):
            result = await dlq.redrive()
            assert (result.moved, len(result.not_moved)) == (0, 5)
            result = await dlq.redrive()
        assert (result.moved, len(result.not_moved)) == (3, 2)


@pytest.mark.parametrize("operation", ["redrive", "delete"])
async def test_closing_the_client_after_a_cancelled_run_leaves_nothing_hidden(
    client_factory: ClientFactory, name: Any, operation: str
) -> None:
    # As with Ctrl-C in ``fanferro dlq``: the process exits after close().
    client = client_factory()
    other = client_factory()
    dlq = client.queue(name("cancelled-dlq"))
    target = client.queue(name("cancelled-target"))
    async with other, client:
        await dlq.send_batch([OrderCancelled(order_id=index) for index in range(5)])
        await target.resolve()

        async def run() -> None:
            if operation == "redrive":
                await dlq.redrive(target, types=[OrderCreated], wait_time=2)
            else:
                await dlq.delete_messages(types=[OrderCreated], wait_time=2)

        task = asyncio.create_task(run())
        watched = other.queue(url=dlq.url, provisioning=fanferro.Provisioning.existing())

        async def in_flight() -> bool:
            return (await watched.approximate_count()).in_flight == 5

        await wait_for(in_flight, timeout=20)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await client.close()
        counts = await watched.approximate_count()
        assert (counts.visible, counts.in_flight) == (5, 0)


async def test_closing_the_client_stops_a_run_and_says_so(name: Any) -> None:
    # Not cancelled yet when the client closes: ``gather`` does not cancel it when another call fails.
    client = memory_client()
    dlq = client.queue(name("closed-dlq"))
    target = client.queue(name("closed-target"))
    async with client:
        await dlq.send_batch([OrderCreated(order_id=index) for index in range(20)])
        await dlq.send_batch([OrderCancelled(order_id=index) for index in range(10)])
        run = asyncio.create_task(dlq.redrive(target, types=[OrderCreated], max_per_second=2))

        async def moving() -> bool:
            return (await target.approximate_count()).visible > 0

        await wait_for(moving, timeout=20)
    with pytest.raises(fanferro.RedriveError) as raised:
        await run
    assert isinstance(raised.value.__cause__, fanferro.ShutdownError)
    left, moved = await dlq.approximate_count(), await target.approximate_count()
    assert raised.value.result.moved == moved.visible
    assert (left.visible + moved.visible, left.in_flight) == (30, 0)


@pytest.mark.parametrize("resolved", [True, False])
async def test_closing_the_client_stops_a_run_that_is_starting(name: Any, resolved: bool) -> None:
    broker = fanferro.MemoryBroker()
    for steps in range(0, 60, 3):
        # Queues of its own: a round that is closed late moves a message.
        base = name("starting")
        async with memory_client(broker=broker) as setup:
            setup_dlq, setup_target = setup.queue(base), setup.queue(f"{base}-target")
            await setup_target.resolve()
            await setup_dlq.send_batch([OrderCreated(order_id=index) for index in range(10)])
            dlq_url, target_url = setup_dlq.url, setup_target.url
        client = memory_client(broker=broker)
        dlq, target = client.queue(base), client.queue(f"{base}-target")
        if resolved:
            await dlq.resolve()
            await target.resolve()
        run = asyncio.create_task(dlq.redrive(target, types=[OrderCreated], max_per_second=1))
        for _ in range(steps + 1):
            await asyncio.sleep(0)
        await client.close()
        moved = len(broker.queue_messages(target_url))
        with pytest.raises(fanferro.RedriveError) as raised:
            await run
        assert isinstance(raised.value.__cause__, fanferro.ShutdownError)
        # Nothing moved after close() returned, and nothing is hidden.
        assert len(broker.queue_messages(target_url)) == moved
        left = broker.queue_messages(dlq_url)
        assert len(left) + moved == 10
        assert not any(message["in_flight"] for message in left)


async def test_every_close_waits_for_the_release(name: Any) -> None:
    client = memory_client()
    dlq = client.queue(name("closed-twice-dlq"))
    await dlq.send_batch([OrderCancelled(order_id=index) for index in range(5)])
    run = asyncio.create_task(dlq.delete_messages(types=[OrderCreated], wait_time=2))

    async def in_flight() -> bool:
        return (await dlq.approximate_count()).in_flight == 5

    await wait_for(in_flight, timeout=20)
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(client.close(), 0.1)  # the receive in progress goes on
    await client.close()
    assert (await dlq.approximate_count()).visible == 5
    await asyncio.gather(run, return_exceptions=True)


async def test_messages_that_cannot_be_released_are_reported(name: Any) -> None:
    broker = fanferro.MemoryBroker()
    client = memory_client(broker=broker)
    dlq = client.queue(name("unreleased-dlq"))
    async with client:
        await dlq.send(OrderCreated(order_id=1))
        with broker.fail("sqs:ChangeMessageVisibility", code="AccessDenied"):
            result = await dlq.delete_messages(types=[OrderCreated], dry_run=True, wait_time=0)
        assert (result.unreleased, result.ok) == (1, False)


async def test_a_dry_run_on_a_fifo_queue_says_that_it_saw_the_front_only(name: Any) -> None:
    client = memory_client()
    dlq = client.queue(f"{name('preview-dlq')}.fifo")
    async with client:
        for index in range(25):
            await dlq.send(OrderCreated(order_id=index), group_id="a", deduplication_id=str(index))
        preview = await dlq.delete_messages(types=[OrderCreated], dry_run=True, wait_time=0)
        assert (sum(preview.matched.values()), preview.unreached, preview.ok) == (10, 15, False)
        assert (await dlq.delete_messages(types=[OrderCreated], wait_time=0)).deleted == 25


def test_dlq_delete_command(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], name: Any) -> None:
    broker = fanferro.MemoryBroker()

    async def setup() -> str:
        async with memory_client(broker=broker) as client:
            _, dlq = await dead_lettered_orders(client, name("cli-delete"))
            await dlq.send({"order_id": 5}, type="bad\x1b[2J", envelope=CloudEvents(type_attribute=None))
            return dlq.url

    dlq_url = asyncio.run(setup())
    monkeypatch.setattr(cli, "_client", lambda args: memory_client(broker=broker))
    delete = ["dlq", "delete", "--queue-url", dlq_url]
    both = ["--type", "test.order_created.v1", "--type", "bad\x1b[2J"]

    # Without a filter it refuses, with or without --yes.
    for flags in ([], ["--yes"], ["--type", "", "--yes"], ["--reason", "", "--yes"]):
        assert cli.main([*delete, *flags]) == 2
        assert "ValidationError" in capsys.readouterr().err
    assert len(broker.queue_messages(dlq_url)) == 5

    # Without --yes it shows what it would delete.
    assert cli.main([*delete, *both]) == 0
    out = capsys.readouterr().out
    assert "would delete 3 message(s)" in out
    assert "2 of type test.order_created.v1" in out
    assert "1 of type bad\\x1b[2J" in out
    assert "skipped 2 message(s)" in out
    assert "add --yes" in out
    assert len(broker.queue_messages(dlq_url)) == 5

    assert cli.main([*delete, *both, "--limit", "1", "--yes", "--json"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert (report["dry_run"], report["deleted"], report["not_deleted"], report["unreached"]) == (False, 1, [], 0)
    assert cli.main([*delete, *both, "--yes"]) == 0
    out = capsys.readouterr().out
    assert "deleted 2 message(s)" in out
    assert "add --yes" not in out
    assert len(broker.queue_messages(dlq_url)) == 2

    redrive = ["dlq", "redrive", "--queue-url", dlq_url]
    assert cli.main([*redrive, "--type", "test.order_created.v1"]) == 0
    out = capsys.readouterr().out
    assert "moved 0 message(s)" in out
    assert "skipped 2 message(s)" in out
    with broker.fail("sqs:ReceiveMessage", code="AccessDenied", after=1):
        assert cli.main([*delete, "--reason", "retries exhausted", "--yes"]) == 1
    captured = capsys.readouterr()
    assert "deleted 2 message(s)" in captured.out
    assert "delete stopped:" in captured.err


def test_dlq_delete_says_why_it_did_not_reach_messages(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], name: Any
) -> None:
    broker = fanferro.MemoryBroker()

    async def setup() -> str:
        async with memory_client(broker=broker) as client:
            dlq = client.queue(f"{name('cli-unreached')}.fifo")
            for index in range(25):
                await dlq.send(OrderCreated(order_id=index), group_id="a", deduplication_id=str(index))
            return dlq.url

    dlq_url = asyncio.run(setup())
    monkeypatch.setattr(cli, "_client", lambda args: memory_client(broker=broker))
    assert cli.main(["dlq", "delete", "--queue-url", dlq_url, "--type", "test.order_created.v1"]) == 1
    out = capsys.readouterr().out
    # SQS does not say which of the two it is.
    assert "did not reach about 15 message(s) (behind others of their FIFO message group, or too many" in out
    assert "deleting the messages in front of them" in out


class _ReceiveFailsAfterOne:
    """A client core whose redrive moves one message, then reports a receive that failed."""

    def __init__(self, core: Any) -> None:
        self._core = core

    def __getattr__(self, name: str) -> Any:
        return getattr(self._core, name)

    async def redrive(self, url: str, **options: Any) -> dict[str, Any]:
        report = await self._core.redrive(url, **{**options, "limit": 1})
        return {**report, "error": fanferro.ThrottledError("Rate exceeded")}


def _receive_fails_after_one(client: fanferro.Client, monkeypatch: pytest.MonkeyPatch) -> None:
    core = client._core

    async def failing() -> Any:
        return _ReceiveFailsAfterOne(await core())

    monkeypatch.setattr(client, "_core", failing)


async def test_a_redrive_that_a_failed_receive_stops_raises_with_what_it_did(
    monkeypatch: pytest.MonkeyPatch, name: Any
) -> None:
    # Only the receive error came back: what was moved, and which messages were left in both
    # queues, was lost (#352).
    client = memory_client()
    queue = client.queue(name("stopped"))
    dlq = client.queue(name("stopped-dlq"))
    async with client:
        await dlq.send_batch([OrderCreated(order_id=1), OrderCreated(order_id=2)])
        _receive_fails_after_one(client, monkeypatch)
        with pytest.raises(fanferro.RedriveError, match="stopped after moving 1 message") as raised:
            await dlq.redrive(queue)
        assert raised.value.result.moved == 1
        assert raised.value.result.destinations == {queue.url: 1}
        assert isinstance(raised.value.__cause__, fanferro.ThrottledError)
        assert raised.value.retryable


def test_dlq_command(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], name: Any) -> None:
    broker = fanferro.MemoryBroker()
    base = name("cli")

    async def setup() -> tuple[str, str]:
        client = memory_client(broker=broker)
        queue = queue_with_dlq(client, base)
        dlq = queue.dead_letter_queue
        assert dlq is not None
        consumer = client.consumer(queue, wait_time=1, retry=fanferro.RetryPolicy(max_attempts=1))
        dead: list[fanferro.Event] = []
        client.on("message.dead_lettered", dead.append)

        @consumer.route(OrderCreated)
        async def handle(order: OrderCreated) -> None:
            raise ValueError(f"cannot process {order.order_id}")

        async with client:
            await queue.send_batch([OrderCreated(order_id=1), OrderCreated(order_id=2)])
            await consume_until(consumer, lambda: len(dead) == 2)
            urls = (queue.url, dlq.url)
        await client.close()
        return urls

    queue_url, dlq_url = asyncio.run(setup())
    monkeypatch.setattr(cli, "_client", lambda args: memory_client(broker=broker))

    assert cli.main(["dlq", "stats", "--queue-url", dlq_url, "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == {"visible": 2, "in_flight": 0, "delayed": 0}

    assert cli.main(["dlq", "peek", "--queue-url", dlq_url]) == 0
    out = capsys.readouterr().out
    assert out.count("reason:        retries exhausted") == 2
    assert "ValueError: cannot process 1" in out
    assert cli.main(["dlq", "peek", "--queue-url", dlq_url, "--json", "--limit", "1"]) == 0
    [peeked] = json.loads(capsys.readouterr().out)
    assert peeked["dead_letter_info"]["reason"] == "retries exhausted"
    assert peeked["attributes"]["fanferro.dead-letter"]["type"] == "String"

    assert cli.main(["dlq", "redrive", "--queue-url", dlq_url, "--max-per-second", "100"]) == 0
    out = capsys.readouterr().out
    assert "moved 2 message(s)" in out
    assert f"2 to {queue_url}" in out
    assert cli.main(["dlq", "peek", "--queue-url", dlq_url]) == 0
    assert "no visible messages" in capsys.readouterr().out
    assert len(broker.queue_messages(queue_url)) == 2

    # Messages without a source are reported, and the command fails.
    async def manual() -> None:
        client = memory_client(broker=broker)
        await client.queue(url=dlq_url).send(OrderCreated(order_id=3))
        await client.close()

    asyncio.run(manual())
    assert cli.main(["dlq", "redrive", "--queue-url", dlq_url, "--json"]) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["moved"] == 0
    assert report["not_moved"][0]["error_type"] == "ValidationError"
    assert cli.main(["dlq", "redrive", "--queue-url", dlq_url, "--to-url", queue_url]) == 0
    assert "moved 1 message(s)" in capsys.readouterr().out

    # A redrive that a failed receive stops prints what it did, then the error.
    def failing_client(args: Any) -> fanferro.Client:
        client = memory_client(broker=broker)
        _receive_fails_after_one(client, monkeypatch)
        return client

    monkeypatch.setattr(cli, "_client", failing_client)
    asyncio.run(manual())
    asyncio.run(manual())
    assert cli.main(["dlq", "redrive", "--queue-url", dlq_url, "--to-url", queue_url]) == 1
    captured = capsys.readouterr()
    assert "moved 1 message(s)" in captured.out
    assert "redrive stopped: Rate exceeded" in captured.err
    monkeypatch.setattr(cli, "_client", lambda args: memory_client(broker=broker))

    assert cli.main(["dlq", "stats", "--queue-url", "memory://us-east-1/000000000000/missing"]) == 2
    assert "queue missing does not exist" in capsys.readouterr().err


def test_the_cli_says_why_it_does_not_know_what_it_did_not_reach(capsys: pytest.CaptureFixture[str]) -> None:
    cli._print_left(fanferro.RedriveResult(moved=10, unreached=None), stopped=False)
    out = capsys.readouterr().out
    assert "did not reach an unknown number of message(s) (the queue's counts were out of date, or the answer" in out
    cli._print_left(
        fanferro.DeleteMessagesResult(deleted=0, matched={"a": 1}, unreached=None, dry_run=True), stopped=False
    )
    assert "deleting the messages in front" not in capsys.readouterr().out
