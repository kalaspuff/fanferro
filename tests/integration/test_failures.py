from __future__ import annotations

import asyncio
import contextlib
import time
from datetime import timedelta
from typing import Any, Literal

import pytest

import fanferro
from fanferro import testing
from fanferro.idempotency import Claim, InMemoryIdempotencyStore, idempotent
from fanferro.testing import consume_until, drain, wait_for
from tests.conftest import ClientFactory
from tests.helpers import OrderCreated

FAST_RETRY = fanferro.Backoff.constant(0)


def queue_with_dlq(client: fanferro.Client, base: str) -> fanferro.Queue:
    return client.queue(base, dead_letter=fanferro.DeadLetterQueue(f"{base}-dlq", max_receive_count=50))


async def test_retry_then_succeed(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = queue_with_dlq(client, name("flaky"))
    attempts: list[int] = []
    consumer = client.consumer(queue, wait_time=1, retry=fanferro.RetryPolicy(max_attempts=5, backoff=FAST_RETRY))

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        attempts.append(message.attempt)
        if message.attempt < 3:
            raise ConnectionError("downstream unavailable")

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: consumer.stats().processed == 1)
    assert attempts == [1, 2, 3]
    assert consumer.stats().failed == 2


async def test_run_until_idle_with_pending_waits_for_the_retry(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = queue_with_dlq(client, name("pending"))
    attempts: list[int] = []

    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        attempts.append(message.attempt)
        if message.attempt == 1:
            raise ConnectionError("downstream unavailable")

    retry = fanferro.RetryPolicy(backoff=fanferro.Backoff.constant(1))
    consumer = client.consumer(queue, handle, wait_time=1, retry=retry)
    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.run_until_idle(pending=True, timeout=30)
        assert (await queue.approximate_count()).total == 0
    assert attempts == [1, 2]


async def test_on_exhausted_retry_runs_the_handler_again(client_factory: ClientFactory, name: Any) -> None:
    # A message received past max_attempts got on_exhausted before routing: with "retry" it came
    # back past max_attempts again and bounced forever without its handler running.
    client = client_factory()
    queue = queue_with_dlq(client, name("persistent"))
    attempts: list[int] = []
    consumer = client.consumer(
        queue,
        wait_time=1,
        retry=fanferro.RetryPolicy(max_attempts=2, backoff=FAST_RETRY),
        dead_letter=fanferro.DeadLetterPolicy(on_exhausted="retry"),
    )

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        attempts.append(message.attempt)
        if message.attempt < 4:
            raise ConnectionError("downstream unavailable")

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: consumer.stats().processed == 1)
    assert attempts == [1, 2, 3, 4]
    assert consumer.stats().failed == 3
    assert consumer.stats().engine.messages_dead_lettered == 0


async def test_exhausted_retries_dead_letter_with_metadata(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = queue_with_dlq(client, name("poison"))
    consumer = client.consumer(queue, wait_time=1, retry=fanferro.RetryPolicy(max_attempts=2, backoff=FAST_RETRY))
    dead: list[fanferro.Event] = []
    client.on("message.dead_lettered", dead.append)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        raise ValueError(f"cannot process {order.order_id}")

    async with client:
        await queue.send(OrderCreated(order_id=9))
        await consume_until(consumer, lambda: len(dead) == 1)
        assert queue.dead_letter_queue is not None
        dead_messages = await drain(queue.dead_letter_queue)
    assert len(dead_messages) == 1
    message = dead_messages[0]
    assert message.json() == {"order_id": 9, "total": 0.0}
    info = message.dead_letter_info
    assert info is not None
    assert info.reason == "retries exhausted"
    assert info.error_type is not None
    assert info.error_type.endswith("ValueError")
    assert info.error_message == "cannot process 9"
    assert info.attempt == 2
    assert info.message_type == "test.order_created.v1"


@pytest.mark.parametrize(("source", "target"), [("", ".fifo"), (".fifo", "")])
async def test_dead_letter_queues_of_the_other_type(
    client_factory: ClientFactory, name: Any, source: str, target: str
) -> None:
    # DeadLetterPolicy(queue=...) may name a FIFO queue for a standard one, or the reverse: the
    # forward was sent as to a queue of the source's type, failed, and the message came back.
    client = client_factory()
    queue = client.queue(name("source") + source)
    dlq = client.queue(name("dlq") + target)
    policy = fanferro.DeadLetterPolicy(queue=dlq.name)
    consumer = client.consumer(queue, wait_time=1, dead_letter=policy)
    dead: list[fanferro.Event] = []
    client.on("message.dead_lettered", dead.append)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        raise fanferro.Reject("invalid order")

    async with client:
        await dlq.resolve()
        await queue.send(OrderCreated(order_id=7), group_id="g" if source else None)
        await consume_until(consumer, lambda: len(dead) == 1)
        dead_messages = await drain(dlq)
    assert [message.json() for message in dead_messages] == [{"order_id": 7, "total": 0.0}]


async def test_handler_actions(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = queue_with_dlq(client, name("actions"))
    outcomes: dict[int, list[int]] = {}
    consumer = client.consumer(
        queue,
        wait_time=1,
        retry=fanferro.RetryPolicy(max_attempts=5, backoff=FAST_RETRY, strategy="visibility"),
    )

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        order_id = message.body.order_id
        outcomes.setdefault(order_id, []).append(message.attempt)
        if order_id == 1:
            raise fanferro.Reject("invalid order")
        if order_id == 2:
            raise fanferro.Discard("test order")
        if order_id == 3 and message.attempt == 1:
            raise fanferro.Requeue("try again", delay=0)
        if order_id == 4 and message.attempt == 1:
            raise fanferro.Retry("not yet", delay=0)

    async with client:
        for order_id in (1, 2, 3, 4):
            await queue.send(OrderCreated(order_id=order_id))
        await consume_until(consumer, lambda: len(outcomes.get(3, [])) == 2 and len(outcomes.get(4, [])) == 2)
        assert queue.dead_letter_queue is not None
        dead = await drain(queue.dead_letter_queue)
    assert outcomes[1] == [1]
    assert outcomes[2] == [1]
    assert outcomes[3] == [1, 2], "requeue increments the attempt counter"
    assert outcomes[4] == [1, 2]
    assert [message.json()["order_id"] for message in dead] == [1]
    assert dead[0].dead_letter_info.reason == "invalid order"  # type: ignore[union-attr]
    assert (await queue.approximate_count()).visible == 0


async def test_explicit_settlement(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("manual"))
    seen: list[int] = []
    consumer = client.consumer(queue, wait_time=1, auto_ack=False)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        seen.append(message.attempt)
        if message.attempt == 1:
            await message.extend(30)
            await message.retry(delay=0)
        else:
            await message.ack()

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: len(seen) == 2)
        await asyncio.sleep(0.2)
    assert seen == [1, 2]
    assert (await queue.approximate_count()).visible == 0


async def test_an_invalid_retry_delay_leaves_the_message_unsettled(client_factory: ClientFactory, name: Any) -> None:
    # message.retry(delay=-1) marked the message settled before the native call refused the delay:
    # it could not be settled any more, and the consumer reported a consumer error.
    client = client_factory()
    queue = client.queue(name("bad-delay"))
    outcomes: list[str] = []
    errors: list[fanferro.Event] = []
    client.on("consumer.error", errors.append)
    consumer = client.consumer(queue, wait_time=1, auto_ack=False)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        with pytest.raises(ValueError, match="delay"):
            await message.retry(delay=-1)
        await message.ack()
        outcomes.append(str(message.outcome))

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: len(outcomes) == 1)
        await consumer.stop()
        assert await queue.approximate_count() == fanferro.QueueCounts(visible=0, in_flight=0, delayed=0)
    assert outcomes == ["acked"]
    assert errors == []


class _DelayedError(Exception):
    def __init__(self, delay: object) -> None:
        super().__init__("not now")
        self.delay = delay


async def test_exceptions_with_an_invalid_delay_attribute_are_retried_with_the_backoff(
    client_factory: ClientFactory, name: Any
) -> None:
    # The consumer takes the delay of a retry from the exception's ``delay`` attribute: one that is
    # no delay must not break the failure handling (the message was neither settled nor reported).
    client = client_factory()
    queue = client.queue(name("bad-delay-error"))
    attempts: list[int] = []
    errors: list[fanferro.Event] = []
    client.on("consumer.error", errors.append)
    consumer = client.consumer(queue, wait_time=1, retry=fanferro.RetryPolicy(max_attempts=3, backoff=FAST_RETRY))

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        attempts.append(message.attempt)
        if message.attempt < 3:
            raise _DelayedError(-1 if message.attempt == 1 else "soon")

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: len(attempts) == 3)
        await consumer.stop()
    assert attempts == [1, 2, 3]
    assert errors == []


async def test_unsettled_messages_are_left_to_time_out(client_factory: ClientFactory, name: Any) -> None:
    # auto_ack=False: a message the handler does not settle comes back once its visibility timeout
    # ran out. It was released at once (and redelivered in a loop) when its delivery was dropped,
    # or kept invisible by heartbeats for as long as the delivery stayed referenced.
    client = client_factory()
    queue = client.queue(name("unsettled"), attributes=fanferro.QueueAttributes(visibility_timeout=3))
    received: list[float] = []
    consumer = client.consumer(queue, wait_time=1, auto_ack=False, heartbeat=fanferro.Heartbeat(interval=0.5))

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        received.append(time.monotonic())
        if len(received) == 2:
            await message.ack()

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: len(received) == 2, timeout=20)
        assert (await queue.approximate_count()).visible == 0
    assert received[1] - received[0] >= 2.5, received
    assert consumer.stats().engine.messages_released == 0


async def test_unsettled_messages_can_be_settled_after_the_handler(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("settle-later"))
    kept: list[fanferro.Message[Any]] = []
    consumer = client.consumer(queue, wait_time=1, auto_ack=False)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        kept.append(message)

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await wait_for(lambda: len(kept) == 1 and consumer.stats().processed == 1)
        await kept[0].ack()
        await consumer.stop()
        assert await queue.approximate_count() == fanferro.QueueCounts(visible=0, in_flight=0, delayed=0)
    assert consumer.stats().engine.messages_acked == 1


async def test_unroutable_and_undecodable(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = queue_with_dlq(client, name("bad"))
    events: list[fanferro.Event] = []
    client.on(["message.unroutable", "message.decode_failed"], events.append)
    consumer = client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        raise AssertionError("must not be called")

    async with client:
        await queue.send({"what": "ever"}, type="unknown.type")
        await queue.send({"order_id": "not-a-number"}, type="test.order_created.v1")
        await queue.send(b"\x00\x01", type="test.order_created.v1", content_type="application/json")
        await consume_until(consumer, lambda: len(events) == 3)
        assert queue.dead_letter_queue is not None
        dead = await drain(queue.dead_letter_queue)
    kinds = sorted(event.kind.value for event in events)
    assert kinds == ["message.decode_failed", "message.decode_failed", "message.unroutable"]
    reasons = sorted(message.dead_letter_info.reason for message in dead)  # type: ignore[union-attr]
    assert reasons == ["decode failed", "decode failed", "no route matched"]


@pytest.mark.parametrize("timeout", [0.2, timedelta(milliseconds=200)], ids=["float", "timedelta"])
async def test_handler_timeout_retries(client_factory: ClientFactory, name: Any, timeout: float | timedelta) -> None:
    client = client_factory()
    queue = client.queue(name("slow"))
    attempts: list[int] = []
    consumer = client.consumer(
        queue, wait_time=1, handler_timeout=timeout, retry=fanferro.RetryPolicy(max_attempts=3, backoff=FAST_RETRY)
    )

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        attempts.append(message.attempt)
        if message.attempt == 1:
            await asyncio.sleep(5)

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: consumer.stats().processed == 1)
    assert attempts == [1, 2]


async def _cancelled_elsewhere() -> None:
    """Awaits a future that something else cancelled: a CancelledError the consumer did not cause."""
    future = asyncio.get_running_loop().create_future()
    future.cancel()
    await future


async def test_a_cancelled_error_the_consumer_did_not_cause_is_a_failure(
    memory_client: fanferro.Client, name: Any
) -> None:
    # Regression: it was taken for a shutdown, so the message was released at once (no backoff, no
    # message.failed event, max_attempts never applied) and came straight back, in a loop.
    queue = queue_with_dlq(memory_client, name("stray-cancel"))
    attempts: list[int] = []
    failures: list[fanferro.Event] = []
    memory_client.on("message.failed", failures.append)
    retry = fanferro.RetryPolicy(max_attempts=2, backoff=FAST_RETRY)
    consumer = memory_client.consumer(queue, wait_time=1, retry=retry)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        attempts.append(message.attempt)
        await _cancelled_elsewhere()

    async with memory_client:
        await queue.send(OrderCreated(order_id=1))
        assert queue.dead_letter_queue is not None
        await consume_until(consumer, lambda: consumer.stats().engine.messages_dead_lettered == 1)
        dead = await drain(queue.dead_letter_queue)
    assert attempts == [1, 2]
    assert consumer.state == "stopped"
    assert [type(event.exception) for event in failures] == [fanferro.HandlerCancelledError] * 2
    assert isinstance(failures[0].exception.__cause__, asyncio.CancelledError)  # type: ignore[union-attr]
    assert [message.dead_letter_info.reason for message in dead] == ["retries exhausted"]  # type: ignore[union-attr]


async def test_a_cancelled_error_a_batch_handler_did_not_cause_is_a_failure(
    memory_client: fanferro.Client, name: Any
) -> None:
    queue = queue_with_dlq(memory_client, name("stray-cancel-batch"))
    attempts: list[int] = []
    retry = fanferro.RetryPolicy(max_attempts=2, backoff=FAST_RETRY)
    consumer = memory_client.consumer(queue, wait_time=1, retry=retry)

    @consumer.route(OrderCreated, batch=fanferro.Batch(max_size=2, max_wait=0.2))
    async def handle(messages: list[fanferro.Message[OrderCreated]]) -> None:
        attempts.extend(message.attempt for message in messages)
        await _cancelled_elsewhere()

    async with memory_client:
        await queue.publish_batch([OrderCreated(order_id=1), OrderCreated(order_id=2)])
        await consume_until(consumer, lambda: consumer.stats().engine.messages_dead_lettered == 2)
    assert sorted(attempts) == [1, 1, 2, 2]
    assert consumer.stats().failed == 4


async def test_a_handler_cancelled_by_stopping_is_not_a_failure(memory_client: fanferro.Client, name: Any) -> None:
    queue = memory_client.queue(name("cancelled-by-stop"))
    failures: list[fanferro.Event] = []
    memory_client.on("message.failed", failures.append)
    started = asyncio.Event()
    consumer = memory_client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        started.set()
        await asyncio.sleep(30)

    async with memory_client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await asyncio.wait_for(started.wait(), 10)
        await consumer.stop(drain_timeout=0)
        assert (await queue.approximate_count()).visible == 1  # released, not retried
    assert failures == []
    assert consumer.stats().failed == 0


class _LibraryTimeout(BaseException):
    """Like the timeouts of some libraries (gevent's, for one): a BaseException, not an Exception."""


@pytest.mark.parametrize("batch", [False, True], ids=["handler", "batch handler"])
async def test_a_handler_raising_a_base_exception_fails_like_any_other(
    memory_client: fanferro.Client, name: Any, batch: bool
) -> None:
    # Regression: only Exceptions were failures; a BaseException left the message to the lease's
    # safety net (released at once, no backoff, no message.failed event, an unretrieved task error).
    # (GeneratorExit is not one of them: it closes a coroutine, which must not await any more.)
    queue = queue_with_dlq(memory_client, name("base-exception"))
    attempts: list[int] = []
    failures: list[fanferro.Event] = []
    memory_client.on("message.failed", failures.append)
    consumer = memory_client.consumer(queue, wait_time=1, retry=fanferro.RetryPolicy(backoff=FAST_RETRY))

    async def fail_first(message: fanferro.Message[OrderCreated]) -> None:
        attempts.append(message.attempt)
        if message.attempt == 1:
            raise _LibraryTimeout("timed out")

    if batch:

        @consumer.route(OrderCreated, batch=fanferro.Batch(max_size=1, max_wait=0.1))
        async def handle_batch(messages: list[fanferro.Message[OrderCreated]]) -> None:
            for message in messages:
                await fail_first(message)

    else:
        consumer.route(OrderCreated)(fail_first)

    async with memory_client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: consumer.stats().engine.messages_acked == 1)
    assert attempts == [1, 2]
    assert [type(event.exception) for event in failures] == [_LibraryTimeout]
    assert consumer.stats().engine.messages_retried == 1


async def test_idempotent_consumer(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("idempotent"))
    processed: list[str] = []
    duplicates: list[fanferro.Event] = []
    client.on("message.duplicate", duplicates.append)
    # One at a time: a copy handled beside the first may find the key claimed, and comes back a minute later.
    consumer = client.consumer(queue, wait_time=1, concurrency=1, middleware=[idempotent()])

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        processed.append(message.id)

    async with client:
        for _ in range(3):
            await queue.send(OrderCreated(order_id=1), id="order-1-created")
        await consume_until(consumer, lambda: len(processed) + len(duplicates) == 3)
    assert processed == ["order-1-created"]
    assert len(duplicates) == 2
    assert consumer.stats().duplicates == 2


async def test_idempotent_consumer_runs_explicit_retries_again(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("idempotent-retry"))
    attempts: list[int] = []
    duplicates: list[fanferro.Event] = []
    client.on("message.duplicate", duplicates.append)
    consumer = client.consumer(queue, wait_time=1, middleware=[idempotent()])

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        attempts.append(message.attempt)
        if message.attempt == 1:
            # Settled explicitly: not processed yet. (Without a delay the message could come back
            # before this handler returned, while its key is still claimed.)
            await message.retry(delay=1)

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: len(attempts) == 2 or bool(duplicates))
    assert attempts == [1, 2]
    assert not duplicates


@pytest.mark.parametrize("suffix", ["", ".fifo"])
async def test_messages_claimed_elsewhere_wait_without_using_up_attempts(
    client_factory: ClientFactory, name: Any, suffix: str
) -> None:
    # A claim held elsewhere (here: by a worker that crashed) postponed the message with a Retry
    # each time, so it was dead-lettered after max_attempts while the claim was still live,
    # without its handler ever running (#175).
    client = client_factory()
    base = name("claimed")
    queue = client.queue(
        f"{base}{suffix}", dead_letter=fanferro.DeadLetterQueue(f"{base}-dlq{suffix}", max_receive_count=50)
    )
    now = [0.0]
    store = InMemoryIdempotencyStore(clock=lambda: now[0])
    postponements: list[fanferro.Event] = []
    failures: list[fanferro.Event] = []
    client.on("message.requeued", postponements.append)
    client.on("message.retry_scheduled", postponements.append)
    client.on("message.failed", failures.append)
    client.on("message.dead_lettered", failures.append)
    consumer = client.consumer(
        queue,
        wait_time=1,
        retry=fanferro.RetryPolicy(max_attempts=2, backoff=FAST_RETRY),
        # On a FIFO queue it waits for as long as its own claims last before what may be the last attempt.
        middleware=[idempotent(store, key=lambda message: message.id, lock_ttl=1, retry_delay=1)],
    )
    attempts: list[int] = []

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        attempts.append(message.attempt)

    assert await store.claim("order-1", lock_ttl=60) is Claim.ACQUIRED  # the crashed worker's claim
    async with client:
        await queue.send(OrderCreated(order_id=1), id="order-1", group_id="g" if suffix else None)
        # Not consume_until twice: a stopping consumer hands back what it prefetched (a receive).
        await consumer.start()
        await wait_for(lambda: len(postponements) >= 3 or bool(attempts))  # more than max_attempts
        assert attempts == []
        now[0] = 61.0  # the claim expires
        await consume_until(consumer, lambda: consumer.stats().processed == 1)
    assert attempts == [1]
    assert failures == []
    assert consumer.stats().failed == 0
    assert await store.claim("order-1", lock_ttl=60) is Claim.COMPLETED


async def test_a_failed_completion_acks_the_message(client_factory: ClientFactory, name: Any) -> None:
    # A complete() that raised failed the message although its handler had succeeded; the key
    # stayed claimed, so every retry was postponed until the message was dead-lettered (#175).
    client = client_factory()
    queue = queue_with_dlq(client, name("uncompleted"))

    class FlakyStore(InMemoryIdempotencyStore):
        async def complete(self, key: str, *, ttl: float) -> None:
            raise ConnectionError("store unavailable")

    errors: list[fanferro.Event] = []
    client.on("consumer.error", errors.append)
    consumer = client.consumer(queue, wait_time=1, middleware=[idempotent(FlakyStore())])
    processed: list[str] = []

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        processed.append(message.id)

    async with client:
        await queue.send(OrderCreated(order_id=1), id="order-1")
        await consume_until(consumer, lambda: bool(errors))
        await wait_for(lambda: consumer.stats().processed == 1)
        counts: list[fanferro.QueueCounts] = []

        async def gone() -> None:
            while (count := await queue.approximate_count()) != fanferro.QueueCounts(visible=0, in_flight=0, delayed=0):
                counts.append(count)
                await asyncio.sleep(0.1)

        await asyncio.wait_for(gone(), 10)  # acked, not retried
    assert processed == ["order-1"]
    assert consumer.stats().failed == 0
    assert [event.kind.value for event in errors] == ["consumer.error"]
    assert "could not mark message order-1 as processed" in errors[0].message


async def test_out_of_range_extensions_are_validation_errors(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("extend-range"))
    raised: list[BaseException] = []
    consumer = client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        try:
            await message.extend(1e30)
        except BaseException as error:  # a panic would surface as a BaseException
            raised.append(error)

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: consumer.stats().processed == 1)
    assert len(raised) == 1
    assert isinstance(raised[0], fanferro.ValidationError), repr(raised[0])


async def test_requeue_strategy_on_fifo_queues_warns(memory_client: fanferro.Client, name: Any) -> None:
    queue = memory_client.queue(f"{name('requeue')}.fifo")
    warnings: list[fanferro.Event] = []
    memory_client.on("config.warning", warnings.append)
    consumer = memory_client.consumer(queue, wait_time=1, retry=fanferro.RetryPolicy(strategy="requeue"))

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None: ...

    async with memory_client:
        await consumer.start()
        await consumer.stop()
    assert any("loses its order" in event.message for event in warnings)


async def test_an_immediate_fifo_retry_hands_the_group_back_once(client_factory: ClientFactory, name: Any) -> None:
    """The group's redelivery is processed, not handed back again while the rest is released."""
    client = client_factory()
    queue = client.queue(f"{name('again')}.fifo")
    seen: list[tuple[int, int]] = []
    retry = fanferro.RetryPolicy(backoff=fanferro.Backoff.immediate())
    consumer = client.consumer(queue, wait_time=1, retry=retry)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        seen.append((message.body.order_id, message.receive_count))
        if message.body.order_id == 0 and message.receive_count == 1:
            raise fanferro.Retry()

    async with client:
        await queue.send_batch(
            [fanferro.OutgoingMessage(body=OrderCreated(order_id=i), group_id="g") for i in range(3)]
        )
        await consume_until(consumer, lambda: len(seen) == 4)
    assert seen == [(0, 1), (0, 2), (1, 2), (2, 2)]
    assert consumer.stats().engine.messages_released == 2


async def test_fifo_hand_backs_do_not_use_up_retries(client_factory: ClientFactory, name: Any) -> None:
    """A group's later messages are handed back while its first one is retried: they are received
    again unprocessed, which SQS counts, but these receives are not processing attempts."""
    client = client_factory()
    base = name("budget")
    queue = client.queue(f"{base}.fifo", dead_letter=fanferro.DeadLetterQueue(f"{base}-dlq.fifo", max_receive_count=50))
    attempts: list[tuple[int, int]] = []
    retry = fanferro.RetryPolicy(max_attempts=3, backoff=fanferro.Backoff.immediate())
    consumer = client.consumer(queue, wait_time=1, retry=retry)
    dead: list[fanferro.Event] = []
    client.on("message.dead_lettered", dead.append)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        order = message.body.order_id
        attempts.append((order, message.attempt))
        if order == 0 or (order == 1 and message.attempt == 1):
            raise ConnectionError("downstream unavailable")

    async with client:
        await queue.send_batch(
            [fanferro.OutgoingMessage(body=OrderCreated(order_id=i), group_id="g") for i in range(3)]
        )
        await consume_until(consumer, lambda: consumer.stats().processed == 2)
    # Message 0 uses its three attempts; 1 and 2, handed back meanwhile, still get theirs.
    assert attempts == [(0, 1), (0, 2), (0, 3), (1, 1), (1, 2), (2, 1)]
    assert len(dead) == 1


async def test_fifo_dead_letter_queues_leave_room_for_hand_backs_by_default(
    client_factory: ClientFactory, name: Any
) -> None:
    """With the default maxReceiveCount, messages behind one that uses up its attempts are still
    processed: SQS does not move them to the dead-letter queue for the receives of their hand-backs."""
    client = client_factory()
    base = name("room")
    queue = client.queue(f"{base}.fifo", dead_letter=fanferro.DeadLetterQueue(f"{base}-dlq.fifo"))
    processed: list[int] = []
    consumer = client.consumer(queue, wait_time=1, retry=fanferro.RetryPolicy(backoff=fanferro.Backoff.immediate()))
    warnings: list[fanferro.Event] = []
    client.on("config.warning", warnings.append)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        if order.order_id < 2:
            raise ConnectionError("downstream unavailable")
        processed.append(order.order_id)

    async with client:
        info = await queue.resolve()
        assert info.redrive_policy is not None
        assert int(info.redrive_policy["maxReceiveCount"]) == 20
        await queue.send_batch(
            [fanferro.OutgoingMessage(body=OrderCreated(order_id=i), group_id="g") for i in range(4)]
        )
        await consume_until(consumer, lambda: consumer.stats().processed == 2, timeout=60)
        assert queue.dead_letter_queue is not None
        dead = await drain(queue.dead_letter_queue)
    assert processed == [2, 3]
    # Both failing messages were dead-lettered by fanferro, after their attempts, with its details.
    assert sorted(message.json()["order_id"] for message in dead) == [0, 1]
    assert all(message.dead_letter_info is not None for message in dead)
    assert not [event for event in warnings if "maxReceiveCount" in event.message]


async def test_a_fifo_max_receive_count_below_twice_max_attempts_warns(
    memory_client: fanferro.Client, name: Any
) -> None:
    base = name("tight")
    queue = memory_client.queue(
        f"{base}.fifo", dead_letter=fanferro.DeadLetterQueue(f"{base}-dlq.fifo", max_receive_count=5)
    )
    warnings: list[fanferro.Event] = []
    memory_client.on("config.warning", warnings.append)
    consumer = memory_client.consumer(queue, wait_time=1)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None: ...

    async with memory_client:
        await consumer.start()
        await consumer.stop()
    assert any("at least 10" in event.message for event in warnings), [event.message for event in warnings]


class _RejectedDelete:
    """A delivery whose delete SQS rejects: the message comes back (at once here, instead of after
    its visibility timeout), and an awaited ack raises."""

    def __init__(self, delivery: Any) -> None:
        self._delivery = delivery
        self._released: Any = None

    def __getattr__(self, attribute: str) -> Any:
        return getattr(self._delivery, attribute)

    def ack_in_background(self) -> None:
        self._released = asyncio.ensure_future(self._delivery.release())

    async def ack(self) -> None:
        await self._delivery.release()
        raise fanferro.FanferroError("DeleteMessageBatch failed")


@pytest.mark.parametrize(("strict", "order"), [(True, [0, 0, 1, 2]), (False, [0, 1, 2, 0])])
async def test_a_failed_delete_keeps_the_fifo_group_in_order(
    client_factory: ClientFactory, name: Any, monkeypatch: pytest.MonkeyPatch, strict: bool, order: list[int]
) -> None:
    """With strict_ordering, a message whose delete failed comes back before the rest of its group."""
    client = client_factory()
    queue = client.queue(f"{name('rejected')}.fifo")
    seen: list[int] = []
    failures: list[fanferro.Event] = []
    client.on("message.ack_failed", failures.append)
    consumer = client.consumer(queue, wait_time=1, strict_ordering=strict)

    @consumer.route(OrderCreated)
    async def handle(order_created: OrderCreated) -> None:
        seen.append(order_created.order_id)

    build = consumer._build_message
    rejected: list[str] = []

    def build_message(delivery: Any) -> fanferro.Message[Any]:
        message = build(delivery)
        if not rejected:  # the first message's delete fails
            rejected.append(delivery.sqs_message_id)
            message.delivery = _RejectedDelete(delivery)  # type: ignore[assignment]
        return message

    monkeypatch.setattr(consumer, "_build_message", build_message)
    async with client:
        await queue.send_batch(
            [fanferro.OutgoingMessage(body=OrderCreated(order_id=i), group_id="g") for i in range(3)]
        )
        await consume_until(consumer, lambda: len(seen) == 4)
    assert seen == order
    if strict:
        assert [event.message for event in failures] == ["failed to ack message"]


async def test_a_message_received_past_its_attempts_gets_one_more(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = queue_with_dlq(client, name("limit"))
    calls: list[int] = []
    late: list[int] = []
    slow_retry = fanferro.RetryPolicy(max_attempts=None, backoff=fanferro.Backoff.constant(1))
    # The next consumer reuses the queue right away: an aborted long poll could hide the retried
    # message for a visibility timeout, so this one lets its last poll finish.
    polite = fanferro.ShutdownPolicy(abort_receives=False)
    first = client.consumer(queue, wait_time=1, retry=slow_retry, shutdown=polite)

    @first.route(OrderCreated)
    async def fail(message: fanferro.Message[OrderCreated]) -> None:
        calls.append(message.attempt)
        raise RuntimeError("boom")

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(first, lambda: len(calls) >= 3)
        strict = client.consumer(queue, wait_time=1, retry=fanferro.RetryPolicy(max_attempts=2), name="strict")

        @strict.route(OrderCreated)
        async def fail_again(message: fanferro.Message[OrderCreated]) -> None:
            late.append(message.attempt)
            raise RuntimeError("boom")

        assert queue.dead_letter_queue is not None
        dlq = queue.dead_letter_queue
        await consume_until(strict, lambda: strict.stats().engine.messages_dead_lettered == 1)
        dead_messages = await drain(dlq)
    # The receives before may have been none that a handler saw.
    assert len(late) == 1
    assert late[0] > 2
    assert dead_messages[0].dead_letter_info.reason == "retries exhausted"  # type: ignore[union-attr]


class _BrokenCloudEvent:
    """Sends a malformed CloudEvent (declared by its content type, missing required attributes)."""

    name = "broken"

    def wrap(self, payload: fanferro.Payload) -> fanferro.WireMessage:
        return fanferro.WireMessage(b'{"specversion":"1.0"}', {"content-type": "application/cloudevents+json"})

    def unwrap(self, wire: fanferro.WireMessage) -> fanferro.Payload | None:
        return None


async def test_envelope_failures_are_decode_failures(client_factory: ClientFactory, name: Any) -> None:
    # The engine unwraps built-in envelopes; failures surface exactly as when Python unwraps them.
    client = client_factory()
    queue = queue_with_dlq(client, name("envelope-failures"))
    events: list[fanferro.Event] = []
    client.on("message.decode_failed", events.append)
    consumer = client.consumer(queue, wait_time=1, envelopes=[fanferro.envelopes.CloudEvents()])

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        raise AssertionError("must not be called")

    async with client:
        await queue.send(OrderCreated(order_id=1))  # raw: no configured envelope recognises it
        await queue.send(OrderCreated(order_id=2), envelope=_BrokenCloudEvent())
        await consume_until(consumer, lambda: len(events) == 2)
    errors = sorted(str(event.exception) for event in events)
    assert errors == [
        'envelope error: CloudEvents attribute "id" is required',
        "no configured envelope recognised the message (tried cloudevents)",
    ]
    assert all(isinstance(event.exception, fanferro.EnvelopeError) for event in events)


@pytest.mark.parametrize("failure", ["raises", "misspelt"])
async def test_a_retry_policy_classify_that_fails_falls_back_to_the_default(
    client_factory: ClientFactory, name: Any, failure: str
) -> None:
    # A classify hook that raised made the message's task fail: the message stayed leased (its
    # heartbeats went on) instead of being retried and dead-lettered. One that answered "dead-letter" retried.
    client = client_factory()
    queue = queue_with_dlq(client, name("classify-fails"))

    def classify(error: BaseException) -> Any:
        if failure == "misspelt":
            return "dead-letter"
        return error.response.status_code  # type: ignore[attr-defined] - the handler's error has no .response

    consumer = client.consumer(
        queue, wait_time=1, retry=fanferro.RetryPolicy(max_attempts=2, backoff=FAST_RETRY, classify=classify)
    )
    errors: list[fanferro.Event] = []
    dead: list[fanferro.Event] = []
    client.on("consumer.error", errors.append)
    client.on("message.dead_lettered", dead.append)
    attempts: list[int] = []

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        attempts.append(message.attempt)
        raise ValueError("cannot process")

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: len(dead) == 1)
    assert attempts == [1, 2]
    assert errors, "the failing classify hook is reported"
    assert errors[0].error is not None
    assert type(errors[0].exception) is (AttributeError if failure == "raises" else fanferro.ConfigurationError)
    assert "classify" in errors[0].message
    if failure == "misspelt":
        assert "must be one of 'retry', 'dead_letter', 'discard'; got 'dead-letter'" in errors[0].error.message


@pytest.mark.parametrize("fifo", [False, True], ids=["standard", "fifo"])
async def test_a_message_whose_task_fails_unexpectedly_is_retried(
    client_factory: ClientFactory, name: Any, monkeypatch: pytest.MonkeyPatch, fifo: bool
) -> None:
    # A failure outside the handler's own error handling left the message unsettled: it stayed
    # leased (heartbeats extended it) until the delivery was garbage collected, which on an idle
    # queue could take as long as the queue stayed idle.
    client = client_factory()
    queue = client.queue(
        name("task-fails") + (".fifo" if fifo else ""), attributes=fanferro.QueueAttributes(visibility_timeout=30)
    )
    consumer = client.consumer(queue, wait_time=1, retry=fanferro.RetryPolicy(backoff=fanferro.Backoff.constant(1)))
    errors: list[fanferro.Event] = []
    client.on("consumer.error", errors.append)
    attempts: list[int] = []
    original = consumer._failed
    broken = [True]

    async def failed(message: fanferro.Message[Any], error: BaseException) -> None:
        if broken:
            broken.clear()
            raise RuntimeError("bug in the failure path")
        await original(message, error)

    monkeypatch.setattr(consumer, "_failed", failed)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        attempts.append(message.attempt)
        if message.attempt == 1:
            raise ValueError("first attempt fails")

    async with client:
        await queue.send(OrderCreated(order_id=1), group_id="g" if fifo else None)
        started = time.monotonic()
        await consume_until(consumer, lambda: consumer.stats().processed == 1, timeout=15)
        elapsed = time.monotonic() - started
        await wait_for(lambda: consumer.stats().engine.in_flight == 0)
    assert attempts == [1, 2]
    assert elapsed >= 0.9, "retried after the backoff, not at once"
    assert [event.error.category for event in errors if event.error] == ["RuntimeError"]


_UNAWAITED: dict[str, Any] = {
    "ack": lambda message: message.ack(),
    "retry": lambda message: message.retry(delay=0),
    "requeue": lambda message: message.requeue(delay=0),
    "dead_letter": lambda message: message.dead_letter("invalid order"),
    "release": lambda message: message.release(),
    "discard": lambda message: message.discard("test order"),
}


@pytest.mark.parametrize("operation", list(_UNAWAITED))
async def test_settlements_that_are_not_awaited_still_happen(
    client_factory: ClientFactory, name: Any, operation: str
) -> None:
    # message.dead_letter() without await only created a coroutine: the message stayed unsettled,
    # the consumer acked it, and the handler's decision was lost (#179).
    client = client_factory()
    queue = queue_with_dlq(client, name(f"unawaited-{operation.replace('_', '-')}"))
    assert queue.dead_letter_queue is not None
    attempts: list[int] = []
    warnings: list[fanferro.Event] = []
    client.on("config.warning", warnings.append)
    consumer = client.consumer(queue, wait_time=1)
    comes_back = operation in ("retry", "requeue", "release")

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        attempts.append(message.attempt)
        if len(attempts) == 1:
            _UNAWAITED[operation](message)  # no await

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: consumer.stats().processed == (2 if comes_back else 1))
        dead = await drain(queue.dead_letter_queue)
        assert await queue.approximate_count() == fanferro.QueueCounts(visible=0, in_flight=0, delayed=0)
    assert len(attempts) == (2 if comes_back else 1)
    if operation == "requeue":
        assert attempts == [1, 2]
    assert [message.dead_letter_info.reason for message in dead] == (  # type: ignore[union-attr]
        ["invalid order"] if operation == "dead_letter" else []
    )
    assert [event.message for event in warnings if "operation" in event.fields] == [
        f"message.{operation}() was not awaited; the consumer completed it after the handler returned "
        "(await it in the handler)"
    ]
    assert [event.fields["operation"] for event in warnings if "operation" in event.fields] == [operation]


async def test_a_failed_settlement_that_is_not_awaited_is_reported(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("unawaited-failure"))
    seen: list[int] = []
    failures: list[fanferro.Event] = []
    errors: list[fanferro.Event] = []
    client.on("message.ack_failed", failures.append)
    client.on("consumer.error", errors.append)
    consumer = client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        seen.append(message.attempt)
        if len(seen) == 1:
            message.delivery = _RejectedDelete(message.delivery)  # type: ignore[assignment]
            message.ack()  # no await: the delete fails, and the message comes back

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: len(seen) == 2 and consumer.stats().processed == 2)
    assert [event.message for event in failures] == ["could not settle message (ack); it will be redelivered"]
    assert isinstance(failures[0].exception, fanferro.FanferroError)
    assert errors == []


async def test_an_unawaited_fifo_retry_keeps_the_group_in_order(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(f"{name('unawaited-group')}.fifo")
    seen: list[int] = []
    consumer = client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        seen.append(message.body.order_id)
        if seen == [0]:
            message.retry(delay=0)  # no await

    async with client:
        await queue.send_batch(
            [fanferro.OutgoingMessage(body=OrderCreated(order_id=i), group_id="g") for i in range(3)]
        )
        await consume_until(consumer, lambda: len(seen) == 4)
        assert await queue.approximate_count() == fanferro.QueueCounts(visible=0, in_flight=0, delayed=0)
    assert seen == [0, 0, 1, 2]


async def test_an_untyped_message_that_no_route_matches_says_why(memory_client: fanferro.Client, name: Any) -> None:
    queue = memory_client.queue(name("untyped"))
    events: list[fanferro.Event] = []
    memory_client.on("message.unroutable", events.append)
    discard = fanferro.DeadLetterPolicy(on_unroutable="discard")
    consumer = memory_client.consumer(queue, wait_time=1, dead_letter=discard)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        raise AssertionError("must not be called")

    async with memory_client:
        await queue.send({"order_id": 1})  # no type: an application that forgot to name it
        await queue.send({"order_id": 2}, type="unknown.type")
        await consume_until(consumer, lambda: len(events) == 2)
    texts = {event.fields.get("message_type"): event.message for event in events}
    assert "has no type" in texts[None]
    assert "the default route and when= routes that name no type" in texts[None]
    assert texts["unknown.type"] == "no route matched the message"


@pytest.mark.parametrize(
    ("fallback", "outcome", "explanation"),
    [
        ("leave", "retried", "retried it after the maximum backoff"),
        ("retry", "retried", "retried it with backoff"),
        ("discard", "discarded", "discarded it"),
    ],
)
async def test_dead_letter_without_a_dead_letter_queue_says_what_happened(
    memory_client: fanferro.Client, name: Any, fallback: Any, outcome: str, explanation: str
) -> None:
    # #399: the outcome said "retried" and a later settlement failed with "already settled
    # (retried)", which read as if the handler had retried the message.
    queue = memory_client.queue(name("no-dlq"))
    events: list[fanferro.Event] = []
    memory_client.on(["config.warning", "message.dropped", "message.processed"], events.append)
    policy = fanferro.DeadLetterPolicy(on_missing_queue=fallback)
    consumer = memory_client.consumer(queue, wait_time=1, dead_letter=policy)
    errors: list[tuple[str, str | None]] = []

    @consumer.default
    async def handle(message: fanferro.Message[bytes]) -> None:
        await message.dead_letter("bad")
        try:
            message.ack()
        except fanferro.LeaseError as error:
            errors.append((str(error), message.outcome))

    async with memory_client:
        await queue.send(b"x", type="x")
        await consume_until(consumer, lambda: bool(errors) and any(e.kind == "message.processed" for e in events))
    ((text, seen),) = errors
    assert seen == outcome
    assert f"already settled ({outcome}: dead_letter() found no dead-letter queue" in text
    assert f"on_missing_queue={fallback!r} {explanation}" in text
    warning = next(event for event in events if event.message.startswith("cannot dead-letter"))
    assert f"on_missing_queue={fallback!r} {explanation}" in warning.message
    processed = next(event for event in events if event.kind == "message.processed")
    assert processed.fields["outcome"] == outcome
    dropped = [event for event in events if event.kind == "message.dropped"]
    assert len(dropped) == (fallback == "discard")
    stats = consumer.stats().engine
    assert (stats.messages_retried, stats.messages_acked, stats.messages_dead_lettered) == (
        (0, 1, 0) if fallback == "discard" else (1, 0, 0)
    )


async def test_events_of_a_consumer_name_its_queue(client_factory: ClientFactory, name: Any) -> None:
    # The core's events held the queue's URL and the consumer's its name: no one search found both.
    client = client_factory()
    queue = client.queue(name("orders"), dead_letter=fanferro.DeadLetterQueue(name("orders-dlq")))
    assert queue.dead_letter_queue is not None
    events: list[fanferro.Event] = []
    client.on(["message.*", "consumer.*", "lease.*", "receive.*"], events.append)
    consumer = client.consumer(queue, wait_time=1, retry=fanferro.RetryPolicy(max_attempts=2, backoff=FAST_RETRY))

    async def handle(message: fanferro.Message[dict[str, Any]]) -> None:
        if message.body["fail"]:
            raise RuntimeError("no")

    consumer.default(handle)
    async with client, consumer:
        await queue.send_batch([{"fail": False}, {"fail": True}])
        await wait_for(lambda: {"message.acked", "message.dead_lettered"} <= {event.kind for event in events})
    kinds = {event.kind for event in events if "queue" in event.fields}
    assert {"message.acked", "message.failed", "message.retry_scheduled", "message.dead_lettered"} <= kinds
    assert {"consumer.started", "consumer.stopped"} <= kinds
    assert {event.fields["queue"] for event in events if "queue" in event.fields} == {queue.name}
    dead = [event.fields["dead_letter_queue"] for event in events if event.kind == "message.dead_lettered"]
    assert dead == [queue.dead_letter_queue.name]


async def test_events_name_a_queue_declared_with_a_url_as_the_application_does(
    client_factory: ClientFactory, name: Any
) -> None:
    owner = client_factory()
    dead = await owner.queue(name("prod-orders-dlq")).resolve()
    live = await owner.queue(name("prod-orders")).resolve()
    client = client_factory()
    queue = client.queue("orders", url=live.url)
    client.queue("orders-dlq", url=dead.url)
    events: list[fanferro.Event] = []
    client.on(["message.*", "consumer.*"], events.append)
    consumer = client.consumer(queue, wait_time=1, dead_letter=fanferro.DeadLetterPolicy(queue="orders-dlq"))

    async def handle(body: dict[str, Any]) -> None:
        raise fanferro.Reject("no")

    consumer.default(handle)
    async with client, consumer:
        await queue.send({"n": 1})
        await wait_for(lambda: "message.dead_lettered" in {event.kind for event in events})
    assert {event.fields["queue"] for event in events if "queue" in event.fields} == {"orders"}
    assert [e.fields["dead_letter_queue"] for e in events if e.kind == "message.dead_lettered"] == ["orders-dlq"]


@pytest.mark.parametrize("how", ["redrive policy", "fallback", "fallback for a url"])
async def test_dead_letter_events_name_the_queue_that_holds_the_message(
    client_factory: ClientFactory, name: Any, how: str
) -> None:
    owner = client_factory()
    source = owner.queue(name("prod-orders"), dead_letter=fanferro.DeadLetterQueue(name("prod-orders-dlq")))
    live = await source.resolve()
    assert source.dead_letter_queue is not None
    dead = await source.dead_letter_queue.resolve()
    client = client_factory()
    queue = client.queue("orders", url=live.url)
    if how == "redrive policy":  # found by its ARN, but declared under a name of the application's own
        client.queue("orders-dlq", url=dead.url)
        policy, expected = fanferro.DeadLetterPolicy(), "orders-dlq"
    else:
        missing = name("missing-dlq")
        fallback = fanferro.Provisioning(on_missing=fanferro.Fallback(lambda _failure: dead))
        # A declared URL does not make the missing queue the one that holds the message.
        url = f"{dead.url}-missing" if how == "fallback for a url" else None
        client.queue(missing, url=url, provisioning=fallback)
        policy, expected = fanferro.DeadLetterPolicy(queue=missing), dead.name
    events: list[fanferro.Event] = []
    client.on("message.dead_lettered", events.append)
    consumer = client.consumer(queue, wait_time=1, dead_letter=policy)

    async def handle(body: dict[str, Any]) -> None:
        raise fanferro.Reject("no")

    consumer.default(handle)
    async with client, consumer:
        await queue.send({"n": 1})
        await wait_for(lambda: bool(events))
    assert [event.fields["dead_letter_queue"] for event in events] == [expected]


@pytest.mark.parametrize("way", ["few attributes", "98 attributes", "99 attributes", "wrapped by SNS"])
async def test_a_claimed_message_without_a_publishers_id_waits_for_the_claim(
    client_factory: ClientFactory, name: Any, way: str
) -> None:
    # Its id is SQS's, and so is its default key. A copy keeps that one: else the handler would run beside the one of
    # the worker that holds the message. Only 99 attributes leave no place for what a copy says of itself: such a message
    # goes back itself, which SQS counts.
    client = client_factory()
    count, itself = int(way[:2]) if way[0] == "9" else 0, way.startswith("99")
    receives = 50 if itself else 1
    queue = client.queue(
        name("foreign"), dead_letter=fanferro.DeadLetterQueue(name("foreign-dlq"), max_receive_count=receives)
    )
    topic = client.topic(name("foreign-topic"))
    if way == "wrapped by SNS":
        client.subscription(topic, queue, raw_message_delivery=False)
    now = [0.0]
    store = InMemoryIdempotencyStore(clock=lambda: now[0])
    postponed: list[str] = []
    warnings: list[str] = []
    client.on("message.requeued", lambda event: postponed.append("copy"))
    client.on("message.retry_scheduled", lambda event: postponed.append("itself"))
    client.on("config.warning", lambda event: warnings.append(event.message))
    claimed: list[str] = []
    handled: list[tuple[str, int]] = []

    async def claim_elsewhere(message: fanferro.Message[Any], call_next: Any) -> None:
        if not claimed:
            claimed.append(message.id)
            assert await store.claim(f"{queue.name}:{message.id}", lock_ttl=60) is Claim.ACQUIRED
        await call_next(message)

    async def handler(message: fanferro.Message[bytes]) -> None:
        handled.append((message.id, message.attempt))

    consumer = client.consumer(
        queue, handler, wait_time=1, middleware=[claim_elsewhere, idempotent(store, lock_ttl=60, retry_delay=1)]
    )
    foreign = fanferro.envelopes.Raw(content_type_attribute=None, type_attribute=None, id_attribute=None)
    async with client:
        await client.provision()
        if way == "wrapped by SNS":
            await topic.publish(b"from boto3", envelope=foreign)
        else:
            await queue.send(b"from boto3", envelope=foreign, attributes={f"a{n}": "x" for n in range(count)})
        await consumer.start()
        await wait_for(lambda: len(postponed) >= 2 or bool(handled))
        assert handled == []
        now[0] = 61.0  # the claim of the other worker runs out
        await consume_until(consumer, lambda: bool(handled))
    assert handled == [(claimed[0], 1)]
    assert set(postponed) == {"itself" if itself else "copy"}
    assert len([text for text in warnings if "send a copy" in text]) == itself


@pytest.mark.parametrize(
    ("envelope", "named"),
    [
        (fanferro.envelopes.Raw(), False),
        (fanferro.envelopes.CloudEvents(), False),
        (fanferro.envelopes.Raw(id_attribute=None), True),
    ],
    ids=["raw", "cloudevents", "without"],
)
async def test_a_copy_names_the_sqs_id_only_where_the_publisher_gave_none(
    client_factory: ClientFactory, name: Any, envelope: fanferro.envelopes.Envelope, named: bool
) -> None:
    seen: list[tuple[str, str | None, bool]] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        seen.append((message.id, message.sqs_message_id, "fanferro.sqs-id" in message.raw_attributes))
        if len(seen) == 1:
            raise RuntimeError("the handler fails")

    client = client_factory()
    queue = client.queue(name("copies"))
    retry = fanferro.RetryPolicy(strategy="requeue", backoff=fanferro.Backoff.constant(1))
    async with client.consumer(queue, handle, wait_time=1, retry=retry):
        await queue.send({"n": 1}, envelope=envelope)
        await wait_for(lambda: len(seen) == 2)
    (first, its_sqs_id, before), (second, other_sqs_id, after) = seen
    assert first == second
    assert its_sqs_id != other_sqs_id
    assert (before, after) == (False, named)


async def test_a_dead_letter_with_98_attributes_says_why_and_keeps_its_first_id(
    client_factory: ClientFactory, name: Any
) -> None:
    # The two of a copy fill the hundred: the reason takes the place of the attempt, which a redrive resets anyway.
    client = client_factory()
    letters = client.queue(name("full-dlq"))
    queue = client.queue(name("full"), dead_letter=fanferro.DeadLetterQueue(letters.name))
    seen: list[tuple[str, int]] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        seen.append((message.id, message.attempt))
        if len(seen) < 3:
            raise RuntimeError("the handler fails")

    retry = fanferro.RetryPolicy(max_attempts=2, strategy="requeue", backoff=fanferro.Backoff.constant(1))
    foreign = fanferro.envelopes.Raw(content_type_attribute=None, type_attribute=None, id_attribute=None)
    async with client:
        await client.provision()
        sent = await queue.send(b"from boto3", envelope=foreign, attributes={f"a{n}": "x" for n in range(98)})
        await consume_until(client.consumer(queue, handle, wait_time=1, retry=retry), lambda: len(seen) == 2)
        (letter,) = await letters.peek(wait_time=5)
        assert letter.dead_letter_info is not None
        assert letter.dead_letter_info.error_message == "the handler fails"
        assert letter.dead_letter_info.attempt == 2
        assert "fanferro.attempt" not in letter.raw_attributes
        assert (await letters.redrive()).moved == 1
        await consume_until(client.consumer(queue, handle, wait_time=1, retry=retry), lambda: len(seen) == 3)
    first = sent.transport_message_id
    assert seen == [(first, 1), (first, 2), (first, 1)]


async def test_a_copy_sent_while_a_codec_is_out_finds_what_was_done_with_the_message(
    client_factory: ClientFactory, name: Any
) -> None:
    # The message was handled, but its delete failed, and it comes back while the schema registry is out.
    class Registry(fanferro.codecs.JsonCodec):
        failures = 2

        def decode(self, data: bytes, target: Any, content_type: str | None) -> Any:
            if self.failures:
                self.failures -= 1
                raise ConnectionError("the registry is out")
            return super().decode(data, target, content_type)

    client = client_factory(codecs=[Registry()])
    queue = client.queue(name("foreign-codec"))
    store = InMemoryIdempotencyStore()
    requeued: list[fanferro.Event] = []
    duplicates: list[fanferro.Event] = []
    client.on("message.requeued", requeued.append)
    client.on("message.duplicate", duplicates.append)
    handled: list[str] = []

    async def handler(message: fanferro.Message[dict[str, int]]) -> None:
        handled.append(message.id)

    consumer = client.consumer(
        queue,
        handler,
        wait_time=1,
        middleware=[idempotent(store)],
        retry=fanferro.RetryPolicy(strategy="requeue"),
    )
    foreign = fanferro.envelopes.Raw(content_type_attribute=None, type_attribute=None, id_attribute=None)
    async with client:
        sent = await queue.send({"n": 1}, envelope=foreign)
        key = f"{queue.name}:{sent.transport_message_id}"
        await store.claim(key, lock_ttl=60)
        await store.complete(key, ttl=3600)
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr("fanferro.consumer._UNFETCHED_BACKOFF", fanferro.Backoff(initial=1, maximum=1))
            await consume_until(consumer, lambda: bool(duplicates or handled))
    assert len(requeued) == 2
    assert handled == []
    assert [event.fields["message_id"] for event in duplicates] == [sent.transport_message_id]


@pytest.mark.parametrize("on_exhausted", ["dead_letter", "discard"])
async def test_a_claimed_message_too_large_for_a_copy_waits_for_the_claim(
    memory_client: fanferro.Client, name: Any, on_exhausted: Literal["dead_letter", "discard"]
) -> None:
    # SNS delivers what is larger than the queue's MaximumMessageSize, but SQS takes no copy of it. Without one the
    # message came back after its visibility timeout instead, each time an attempt, and was given up unseen.
    warnings: list[fanferro.Event] = []
    errors: list[fanferro.Event] = []
    memory_client.on("config.warning", warnings.append)
    memory_client.on("consumer.error", errors.append)
    # A machine that is busy for longer than a short visibility timeout would lose the lease, which is an attempt.
    queue = memory_client.queue(
        name("small"),
        attributes=fanferro.QueueAttributes(visibility_timeout=30, max_message_size=1024),
        dead_letter=fanferro.DeadLetterQueue(name("small-dlq"), max_receive_count=1000),
    )
    topic = memory_client.topic(name("events"))
    memory_client.subscription(topic, queue)
    store = InMemoryIdempotencyStore()
    handled: list[int] = []

    async def handler(message: fanferro.Message[Any]) -> None:
        handled.append(message.attempt)

    consumer = memory_client.consumer(
        queue,
        handler,
        wait_time=1,
        middleware=[idempotent(store, key=lambda message: "taken", lock_ttl=5, retry_delay=1)],
        retry=fanferro.RetryPolicy(max_attempts=1),
        dead_letter=fanferro.DeadLetterPolicy(on_exhausted=on_exhausted),
    )
    async with memory_client:
        await store.claim("taken", lock_ttl=5)  # by a worker that crashed
        await topic.publish({"text": "x" * 3000})
        await consume_until(consumer, lambda: bool(handled), timeout=40)
    assert handled == [1]
    assert not errors
    assert len([event for event in warnings if "could not send a copy" in event.message]) == 1


async def test_a_claimed_message_is_not_tried_by_a_copy_and_a_visibility_change_that_are_refused(name: Any) -> None:
    broker = fanferro.MemoryBroker()
    client = fanferro.testing.memory_client(broker=broker)
    warnings: list[fanferro.Event] = []
    errors: list[fanferro.Event] = []
    client.on("config.warning", warnings.append)
    client.on("consumer.error", errors.append)
    queue = client.queue(
        name("small"), attributes=fanferro.QueueAttributes(visibility_timeout=1, max_message_size=1024)
    )
    topic = client.topic(name("events"))
    client.subscription(topic, queue)
    store = InMemoryIdempotencyStore()
    await store.claim("taken", lock_ttl=2)
    attempts: list[int] = []

    async def handler(message: fanferro.Message[Any]) -> None:
        attempts.append(message.attempt)

    middleware = [idempotent(store, key=lambda message: "taken", lock_ttl=2, retry_delay=1)]
    consumer = client.consumer(queue, handler, wait_time=1, heartbeat=False, middleware=middleware)
    async with client:
        await topic.publish({"text": "x" * 3000})
        with broker.fail("sqs:ChangeMessageVisibility", code="AccessDenied", times=1) as fault:
            await consume_until(consumer, lambda: bool(attempts), timeout=20)
    assert fault.failures == 1
    assert len(errors) == 1, "the message came back after its visibility timeout"
    assert attempts == [1]
    assert len([event for event in warnings if "could not send a copy" in event.message]) == 1


@pytest.mark.parametrize("by", ["policy", "action", "call"])
async def test_a_message_too_large_for_a_copy_is_retried_with_its_delay(
    memory_client: fanferro.Client, name: Any, by: str
) -> None:
    queue = memory_client.queue(
        name("small"), attributes=fanferro.QueueAttributes(visibility_timeout=30, max_message_size=1024)
    )
    topic = memory_client.topic(name("events"))
    memory_client.subscription(topic, queue)
    attempts: list[int] = []
    outcomes: list[str | None] = []

    async def handler(message: fanferro.Message[Any]) -> None:
        attempts.append(message.attempt)
        if len(attempts) == 2:
            return
        if by == "call":
            await message.requeue(delay=1)
            outcomes.append(message.outcome)
        else:
            raise fanferro.Requeue(delay=1) if by == "action" else ValueError("again")

    consumer = memory_client.consumer(
        queue,
        handler,
        wait_time=1,
        retry=fanferro.RetryPolicy(
            strategy="requeue" if by == "policy" else "visibility", backoff=fanferro.Backoff.constant(1)
        ),
    )
    async with memory_client:
        await topic.publish({"text": "x" * 3000})
        await consume_until(consumer, lambda: len(attempts) == 2, timeout=15)  # not after the visibility timeout
    assert attempts == [1, 2]
    assert outcomes == (["retried"] if by == "call" else [])


@pytest.mark.parametrize(
    "how", ["automatic", "sequenced", "offloaded", "awaited", "not awaited", "discarded", "retries exhausted"]
)
async def test_a_delete_that_fails_is_reported_once(how: str) -> None:
    # The engine reports it, and the consumer did a second time, so that twice as many seemed to fail.
    broker = fanferro.testing.MemoryBroker()
    client = fanferro.testing.memory_client(broker=broker)
    payloads = fanferro.LargePayloads("payloads", always=True, create_bucket=True) if how == "offloaded" else None
    queue = client.queue("orders.fifo" if how == "sequenced" else "orders", large_payloads=payloads)
    failures: list[fanferro.Event] = []
    client.on("message.ack_failed", failures.append)
    consumer = client.consumer(
        queue,
        wait_time=1,
        delete_offloaded_payloads=how == "offloaded",
        retry=fanferro.RetryPolicy(max_attempts=1),
        dead_letter=fanferro.DeadLetterPolicy(on_exhausted="discard"),
    )

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        if how == "awaited":
            await message.ack()
        elif how == "not awaited":
            message.ack()
        elif how == "discarded":
            raise fanferro.Discard("not needed")
        elif how == "retries exhausted":
            raise ValueError("broken")

    async with client:
        await client.provision()
        broker.fail("sqs:DeleteMessage", code="AccessDenied")
        await queue.send({"n": 1}, group_id="g" if how == "sequenced" else None)
        async with consumer:
            await wait_for(lambda: consumer.stats().engine.ack_failures == 1, timeout=20)
        await wait_for(lambda: bool(failures))
        await asyncio.sleep(0.2)
        assert consumer.stats().engine.ack_failures == 1
    assert len(failures) == 1, failures


async def test_an_extension_that_fails_and_is_not_awaited_is_reported() -> None:
    # The engine reports deletes only, and the message is acked by then.
    broker = fanferro.testing.MemoryBroker()
    client = fanferro.testing.memory_client(broker=broker)
    queue = client.queue("orders")
    failures: list[fanferro.Event] = []
    client.on("message.ack_failed", failures.append)

    async def handle(message: fanferro.Message[Any]) -> None:
        message.extend(60)

    async with client, client.consumer(queue, handle, wait_time=1) as consumer:
        broker.fail("sqs:ChangeMessageVisibility", code="AccessDenied")
        await queue.send({"n": 1})
        await wait_for(lambda: bool(failures) and consumer.stats().engine.messages_acked == 1, timeout=20)
    assert [event.message for event in failures] == ["could not settle message (extend); it will be redelivered"]


@pytest.mark.parametrize("settlement", ["automatic", "ack", "discard", "awaited"])
async def test_an_ack_that_comes_after_the_client_closed_is_reported(
    client_factory: ClientFactory, name: Any, settlement: str
) -> None:
    # The engine reports it, and nothing fetched its events any more.
    client = client_factory()
    queue = client.queue(name("orders"))
    failed: list[fanferro.Event] = []
    client.on("message.ack_failed", failed.append)
    began, go_on, done = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def handle(message: fanferro.Message[Any]) -> None:
        began.set()
        try:
            while not go_on.is_set():
                with contextlib.suppress(asyncio.CancelledError):
                    await go_on.wait()
            if settlement == "ack":
                message.ack()
            elif settlement == "discard":
                message.discard()
            elif settlement == "awaited":
                await message.ack()
        finally:
            done.set()

    shutdown = fanferro.ShutdownPolicy(drain_timeout=0, cancel_timeout=0.1)
    consumer = client.consumer(queue, handle, wait_time=1, shutdown=shutdown)
    async with client:
        await queue.send({"n": 1})
        await consumer.start()
        await began.wait()
    assert failed == []
    go_on.set()
    await done.wait()
    await wait_for(lambda: len(failed) == 1)
    assert failed[0].fields["queue"] == queue.name


@pytest.mark.parametrize("by", ["stop", "batch", "unawaited", "awaited"])
async def test_each_message_that_cannot_be_handed_back_is_reported_once(name: Any, by: str) -> None:
    # Only a counter told of it, and nothing which message stays away until its visibility timeout has run out.
    broker = fanferro.MemoryBroker()
    client = testing.memory_client(broker=broker)
    queue = client.queue(name("orders"))
    events: list[fanferro.Event] = []
    client.on(["message.release_failed", "message.released", "message.ack_failed", "consumer.error"], events.append)
    began, raised = asyncio.Event(), list[BaseException]()

    async def handler(message: fanferro.Message[Any]) -> None:
        began.set()
        if by == "unawaited":
            message.release()
        elif by == "awaited":
            try:
                await message.release()
            except fanferro.FanferroError as error:
                raised.append(error)
        else:
            await asyncio.sleep(60)

    shutdown = fanferro.ShutdownPolicy(drain_timeout=1 if by == "batch" else 0, cancel_timeout=1)
    prefetch = 9 if by == "batch" else 1
    consumer = client.consumer(queue, concurrency=1, prefetch=prefetch, wait_time=1, shutdown=shutdown)
    if by == "batch":  # both wait for it to fill when the consumer stops

        @consumer.route(batch=fanferro.Batch(max_size=10, max_wait=30))
        async def handle_batch(messages: list[fanferro.Message[Any]]) -> None: ...

    else:
        consumer.default(handler)
    async with client:
        with broker.fail("sqs:ChangeMessageVisibility", code="AccessDenied") as fault:
            batch = await queue.send_batch([{"n": 1}, {"n": 2}][: 2 if by in ("stop", "batch") else 1])
            sent = batch.successful
            await consumer.start()
            await wait_for(lambda: consumer.stats().engine.messages_received == len(sent))
            if by == "batch":
                await asyncio.sleep(0.2)  # until both wait
            else:
                await began.wait()
            if by in ("unawaited", "awaited"):
                await wait_for(lambda: bool(events))
            await consumer.stop()
        assert fault.failures
    assert [event.kind for event in events] == ["message.release_failed"] * len(sent)
    ids = {event.fields["sqs_message_id"] for event in events}
    assert ids == {result.transport_message_id for result in sent}
    assert all(event.error is not None and event.error.code == "AccessDenied" for event in events), events
    assert consumer.stats().engine.release_failures == len(sent)
    assert len(raised) == (by == "awaited")


async def test_a_release_that_sqs_did_not_take_in_time_is_reported_once(name: Any) -> None:
    # SQS throttled it until the visibility had run out: it also came as a message.ack_failed.
    broker = fanferro.MemoryBroker()
    client = testing.memory_client(broker=broker)
    queue = client.queue(name("orders"))
    events: list[fanferro.Event] = []
    client.on(["message.release_failed", "message.ack_failed"], events.append)

    async def handler(message: fanferro.Message[Any]) -> None:
        await asyncio.sleep(1.9)
        message.release()

    consumer = client.consumer(queue, handler, wait_time=1, visibility_timeout=2, heartbeat=False)
    async with client:
        await queue.send({"n": 1})
        with broker.fail("sqs:ChangeMessageVisibility", code="ThrottlingException"):
            await consumer.start()
            await wait_for(lambda: bool(events))
            await asyncio.sleep(0.2)
            await consumer.stop()
    kinds = [event.kind for event in events]
    assert kinds == ["message.release_failed"] * consumer.stats().engine.release_failures


@pytest.mark.parametrize("stop", ["releases", "is refused", "leaves it"])
async def test_a_release_after_a_stop_is_told_once(name: Any, stop: str) -> None:
    # What the stop did is told already, whether it worked or not. Only of a message that it left alone nothing else
    # tells that it stays away.
    broker = fanferro.MemoryBroker()
    client = testing.memory_client(broker=broker)
    queue = client.queue(name("orders"))
    events: list[fanferro.Event] = []
    client.on(["message.release_failed", "message.released", "message.ack_failed"], events.append)
    began, go_on, late = asyncio.Event(), asyncio.Event(), list[BaseException]()

    async def handler(message: fanferro.Message[Any]) -> None:
        began.set()
        while not go_on.is_set():
            with contextlib.suppress(asyncio.CancelledError):
                await go_on.wait()
        try:
            await message.release()
        except fanferro.FanferroError as error:
            late.append(error)

    shutdown = fanferro.ShutdownPolicy(drain_timeout=0, cancel_timeout=0.1, release_unfinished=stop != "leaves it")
    consumer = client.consumer(queue, handler, wait_time=1, shutdown=shutdown)
    async with client:
        await queue.send({"n": 1})
        await consumer.start()
        await began.wait()
        if stop == "is refused":
            broker.fail("sqs:ChangeMessageVisibility", code="AccessDenied")
        await consumer.stop()
        go_on.set()
        await wait_for(lambda: bool(late))
        await asyncio.sleep(0.1)
    engine = consumer.stats().engine
    assert [event.kind for event in events] == ["message.released" if stop == "releases" else "message.release_failed"]
    assert (engine.messages_released, engine.release_failures) == ((1, 0) if stop == "releases" else (0, 1))


@pytest.mark.parametrize("fault_times", [2, 1000], ids=["works at last", "never works"])
@pytest.mark.parametrize("awaited", [True, False])
async def test_a_release_during_the_one_of_a_stop_is_told_once(name: Any, awaited: bool, fault_times: int) -> None:
    # The stop still tries to hand the message back (SQS throttles it) when its handler does so too.
    broker = fanferro.MemoryBroker()
    client = testing.memory_client(broker=broker)
    queue = client.queue(name("orders"))
    events: list[fanferro.Event] = []
    client.on(["message.release_failed", "message.released", "message.ack_failed"], events.append)
    began, go_on, done = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def handler(message: fanferro.Message[Any]) -> None:
        began.set()
        while not go_on.is_set():
            with contextlib.suppress(asyncio.CancelledError):
                await go_on.wait()
        released = message.release()
        if awaited:
            with contextlib.suppress(fanferro.FanferroError):
                await released
        done.set()

    shutdown = fanferro.ShutdownPolicy(drain_timeout=0, cancel_timeout=0)
    consumer = client.consumer(queue, handler, wait_time=1, shutdown=shutdown)
    async with client:
        await queue.send({"n": 1})
        await consumer.start()
        await began.wait()
        with broker.fail("sqs:ChangeMessageVisibility", code="Throttling", times=fault_times) as fault:
            stop = asyncio.create_task(consumer.stop())
            await wait_for(lambda: fault.failures > 0)
            go_on.set()
            await stop
            await done.wait()
            await asyncio.sleep(0.2)
    engine = consumer.stats().engine
    works = fault_times == 2
    assert [event.kind for event in events] == ["message.released" if works else "message.release_failed"]
    assert (engine.messages_released, engine.release_failures) == ((1, 0) if works else (0, 1))
