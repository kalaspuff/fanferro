"""Idempotency keys of messages that their handler left unsettled (``auto_ack=False``)."""

from __future__ import annotations

import asyncio
import contextlib
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pytest

import fanferro
from fanferro.consumer import _hold
from fanferro.idempotency import Claim, InMemoryIdempotencyStore, idempotent
from fanferro.testing import build_message, consume_until, dispatch, memory_client, wait_for
from tests.helpers import OrderCreated

if TYPE_CHECKING:
    from collections.abc import Callable

    from tests.conftest import ClientFactory


class _Store(InMemoryIdempotencyStore):
    """Notes what it is told; ``broken`` makes the calls named there fail or hang."""

    def __init__(self) -> None:
        super().__init__()
        self.told: list[str] = []
        self.broken: dict[str, str] = {}

    async def _tell(self, call: str) -> None:
        self.told.append(call)
        if self.broken.get(call) == "fails":
            raise ConnectionError("the store is out")
        if self.broken.get(call) == "hangs":
            await asyncio.sleep(3600)

    async def complete(self, key: str, *, ttl: float) -> None:
        await self._tell("complete")
        await super().complete(key, ttl=ttl)

    async def release(self, key: str) -> None:
        await self._tell("release")
        await super().release(key)


def _consumer(
    client: fanferro.Client,
    queue: fanferro.Queue,
    handle: Callable[[fanferro.Message[Any]], Any],
    *,
    batch: bool = False,
    **options: Any,
) -> fanferro.Consumer:
    consumer = client.consumer(queue, wait_time=1, auto_ack=False, **options)
    if batch:

        @consumer.route(OrderCreated, batch=fanferro.Batch(max_size=1))
        async def handle_batch(messages: list[fanferro.Message[OrderCreated]]) -> None:
            await handle(messages[0])

    else:
        consumer.route(OrderCreated)(handle)
    return consumer


@pytest.mark.parametrize("batch", [False, True], ids=["single", "batch"])
async def test_a_message_that_its_handler_left_runs_again(
    client_factory: ClientFactory, name: Any, batch: bool
) -> None:
    # Its key was marked completed as the handler returned: the next delivery was acked as a duplicate (#613).
    client = client_factory()
    queue = client.queue(name("left"), attributes=fanferro.QueueAttributes(visibility_timeout=2))
    attempts: list[int] = []
    duplicates: list[fanferro.Event] = []
    client.on("message.duplicate", duplicates.append)

    async def handle(message: fanferro.Message[Any]) -> None:
        attempts.append(message.attempt)
        if len(attempts) == 2:
            await message.ack()

    store = _Store()
    consumer = _consumer(client, queue, handle, batch=batch, middleware=[idempotent(store, retry_delay=1)])
    async with client:
        await queue.send(OrderCreated(order_id=1), id="order-1")
        # On a slow machine it may come before its key is free, and is postponed for a second.
        await consume_until(consumer, lambda: len(attempts) == 2 or bool(duplicates), timeout=20)
    assert attempts == [1, 2]
    assert not duplicates
    assert store.told == ["release", "complete"]


@pytest.mark.parametrize(
    ("settles", "options", "told"),
    [
        ("ack", {}, "complete"),
        ("discard", {}, "complete"),
        ("retry", {"delay": 60}, "release"),
        ("requeue", {"delay": 60}, "release"),
        ("release", {}, "release"),
        ("dead_letter", {}, "release"),
    ],
)
@pytest.mark.parametrize("batch", [False, True], ids=["single", "batch"])
async def test_a_message_that_is_settled_later_keeps_its_key_until_then(
    memory_client: fanferro.Client, name: Any, settles: str, options: dict[str, Any], told: str, batch: bool
) -> None:
    client = memory_client
    base = name("later")
    queue = client.queue(base, dead_letter=fanferro.DeadLetterQueue(f"{base}-dlq"))
    kept: list[fanferro.Message[Any]] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        kept.append(message)

    store = _Store()
    consumer = _consumer(client, queue, handle, batch=batch, middleware=[idempotent(store, key=lambda message: "key")])
    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await wait_for(lambda: consumer.stats().processed == 1)
        assert store.told == []
        assert await store.claim("key", lock_ttl=60) == Claim.IN_PROGRESS  # no copy runs beside the task
        await getattr(kept[0], settles)(**options)
        assert store.told == [told]
        await consumer.stop()
    # Told once, but a released message may have come back before the stop.
    assert store.told == [told] or (settles == "release" and set(store.told) == {told})


async def test_the_key_is_free_before_the_message_comes_back(memory_client: fanferro.Client, name: Any) -> None:
    # A receive that waits has the message as soon as it is visible, before a store on the network has the key free: it
    # was postponed for retry_delay then.
    queue = memory_client.queue(name("early"), attributes=fanferro.QueueAttributes(visibility_timeout=30))

    async def handle(message: fanferro.Message[Any]) -> None:
        pass

    consumer = _consumer(memory_client, queue, handle, middleware=[idempotent()], heartbeat=False)
    async with memory_client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await wait_for(lambda: consumer.stats().processed == 1)
        [held] = consumer._held
        assert held._timer is not None
        assert held._timer.when() - asyncio.get_running_loop().time() <= 29
        await consumer.stop()


async def test_a_settlement_that_outlasts_the_visibility_timeout_keeps_the_key(
    memory_client: fanferro.Client, name: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # SQS was slow to delete the message: its key was released meanwhile, and the message ran again.
    queue = memory_client.queue(name("slow-ack"), attributes=fanferro.QueueAttributes(visibility_timeout=1))
    kept: list[fanferro.Message[Any]] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        kept.append(message)

    store = _Store()
    consumer = _consumer(memory_client, queue, handle, middleware=[idempotent(store)])
    settler_ack = type(consumer._settler).ack

    async def slow_ack(settler: Any, message: fanferro.Message[Any]) -> None:
        await asyncio.sleep(1.2)
        await settler_ack(settler, message)

    monkeypatch.setattr(type(consumer._settler), "ack", slow_ack)
    async with memory_client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await wait_for(lambda: consumer.stats().processed == 1)
        with contextlib.suppress(fanferro.FanferroError):  # the lease is over by then
            await kept[0].ack()
        await consumer.stop()
    assert store.told == ["complete"]
    assert len(kept) == 1


@pytest.mark.parametrize("settles", ["retry", "ack"])
async def test_a_settlement_beside_the_release_drops_no_other_claim(
    memory_client: fanferro.Client, name: Any, settles: str
) -> None:
    # The second release came once the next delivery had the key.
    queue = memory_client.queue(name("twice"), attributes=fanferro.QueueAttributes(visibility_timeout=1))
    kept: list[fanferro.Message[Any]] = []
    answers = asyncio.Event()

    class Slow(_Store):
        async def release(self, key: str) -> None:
            await super().release(key)
            await answers.wait()

    async def handle(message: fanferro.Message[Any]) -> None:
        kept.append(message)

    store = Slow()
    consumer = _consumer(memory_client, queue, handle, middleware=[idempotent(store, key=lambda message: "key")])
    async with memory_client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await wait_for(lambda: store.told == ["release"])
        settled = asyncio.create_task(_settle(kept[0], settles))
        await asyncio.sleep(0.05)
        assert store.told == ["release"]
        if settles == "ack":
            settled.cancel()  # not the ack, which goes on
            [ack] = [task for task in asyncio.all_tasks() if task.get_name() == "fanferro-ack"]
            ack.cancel()  # the application cancels every task
            await asyncio.sleep(0.01)
        answers.set()
        await asyncio.wait([settled])
        await consumer.stop()
        assert store.told == ["release"] + ["complete"] * (settles == "ack")
        await consumer.stop()


@pytest.mark.parametrize("slow", ["store", "sqs"])
async def test_a_stop_waits_for_an_ack_that_came_beside_the_release(
    memory_client: fanferro.Client, name: Any, slow: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Once the release had its answer, the stop no longer knew of the ack, and the key was not marked completed.
    queue = memory_client.queue(name("beside"))
    kept: list[fanferro.Message[Any]] = []
    answers = asyncio.Event()

    class Slow(_Store):
        async def release(self, key: str) -> None:
            await super().release(key)
            await answers.wait()

        async def complete(self, key: str, *, ttl: float) -> None:
            await asyncio.sleep(0.3 if slow == "store" else 0)
            await super().complete(key, ttl=ttl)

    async def handle(message: fanferro.Message[Any]) -> None:
        kept.append(message)

    store = Slow()
    consumer = _consumer(memory_client, queue, handle, middleware=[idempotent(store)])
    settler_ack = type(consumer._settler).ack

    async def slow_ack(settler: Any, message: fanferro.Message[Any]) -> None:
        await settler_ack(settler, message)
        await asyncio.sleep(0.3 if slow == "sqs" else 0)

    monkeypatch.setattr(type(consumer._settler), "ack", slow_ack)
    async with memory_client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await wait_for(lambda: consumer.stats().processed == 1)
        # Told as if the visibility timeout had run out. With a really short one, a busy machine would receive the
        # message again.
        [held] = consumer._held
        held.come_back_after(0)
        await wait_for(lambda: store.told == ["release"])
        ack = kept[0].ack()
        answers.set()
        await asyncio.sleep(0.05)
        await consumer.stop()
        assert store.told == ["release", "complete"]
        await ack
    assert not consumer._held


@pytest.mark.parametrize("released", ["being told", "told"])
async def test_a_stop_waits_for_an_ack_that_came_while_it_released_keys(
    memory_client: fanferro.Client, name: Any, released: str
) -> None:
    queue = memory_client.queue(name("while-stopping"))
    kept: list[fanferro.Message[Any]] = []

    class Slow(_Store):
        async def release(self, key: str) -> None:
            await super().release(key)
            if len(self.told) == 2 or released == "being told":
                await asyncio.sleep(0.2)

        async def complete(self, key: str, *, ttl: float) -> None:
            await asyncio.sleep(0.4)
            await super().complete(key, ttl=ttl)

    async def handle(message: fanferro.Message[Any]) -> None:
        kept.append(message)

    store = Slow()
    consumer = _consumer(memory_client, queue, handle, middleware=[idempotent(store)])
    async with memory_client:
        await queue.send_batch([OrderCreated(order_id=n) for n in range(2)])
        await consumer.start()
        await wait_for(lambda: consumer.stats().processed == 2)
        stopping = asyncio.create_task(consumer.stop())
        await wait_for(lambda: store.told == ["release", "release"], interval=0.001)
        acks = [message.ack() for message in kept]  # the engine may refuse them by now, but the work is done
        await stopping
        assert sorted(store.told) == ["complete", "complete", "release", "release"]
        await asyncio.gather(*acks, return_exceptions=True)
    assert not consumer._held


async def test_a_record_left_by_the_next_invocation_is_not_released_by_the_one_before(
    memory_client: fanferro.Client,
) -> None:
    # What an invocation could not wait for goes on in the next one.
    consumer = _consumer(memory_client, memory_client.queue("orders"), _leave, middleware=[])
    answers, told = asyncio.Event(), []

    async def slow(held: Any, processed: bool) -> None:
        await answers.wait()
        told.append("first")

    async def quick(held: Any, processed: bool) -> None:
        told.append("second")

    def leave(end: Any) -> None:
        message = build_message(OrderCreated(order_id=1))
        message._settler = consumer._settler
        assert _hold(message, end)

    leave(slow)
    ending = asyncio.create_task(consumer._end_held())
    await asyncio.sleep(0)
    leave(quick)
    answers.set()
    await ending
    assert told == ["first"]
    await consumer._end_held()
    assert told == ["first", "second"]


async def _leave(message: fanferro.Message[Any]) -> None:
    pass


async def _settle(message: fanferro.Message[Any], how: str) -> None:
    await (message.ack() if how == "ack" else message.retry(delay=60))


async def test_a_message_that_dispatch_leaves_runs_again(memory_client: fanferro.Client) -> None:
    attempts: list[int] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        attempts.append(message.attempt)

    consumer = _consumer(memory_client, memory_client.queue("orders"), handle, middleware=[idempotent()])
    for attempt in (1, 2):
        message = build_message(OrderCreated(order_id=1), id="order-1", type="test.order_created.v1", attempt=attempt)
        await dispatch(consumer, message)
    assert attempts == [1, 2]
    assert not consumer._held


async def test_an_extension_keeps_the_key(memory_client: fanferro.Client, name: Any) -> None:
    client = memory_client
    queue = client.queue(name("extended"), attributes=fanferro.QueueAttributes(visibility_timeout=1))
    kept: list[fanferro.Message[Any]] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        kept.append(message)

    store = _Store()
    consumer = _consumer(client, queue, handle, middleware=[idempotent(store)])
    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await wait_for(lambda: len(kept) == 1)
        await kept[0].extend(timedelta(seconds=60))
        await asyncio.sleep(1.5)
        assert store.told == []
        await kept[0].extend(0.2)
        await wait_for(lambda: store.told == ["release"], timeout=2)
        await consumer.stop()


async def test_a_claim_that_ran_out_is_not_released(memory_client: fanferro.Client, name: Any) -> None:
    # Another delivery may have it by then, whose claim it would drop.
    client = memory_client
    queue = client.queue(name("ran-out"))
    kept: list[fanferro.Message[Any]] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        kept.append(message)

    store = _Store()
    middleware = idempotent(store, key=lambda message: "key", lock_ttl=0.2)
    consumer = _consumer(client, queue, handle, middleware=[middleware])
    async with client:
        await queue.send_batch([OrderCreated(order_id=1)])
        await consumer.start()
        await wait_for(lambda: consumer.stats().processed == 1)
        await asyncio.sleep(0.3)
        assert await store.claim("key", lock_ttl=60) == Claim.ACQUIRED
        await kept[0].retry(delay=60)
        assert store.told == []
        assert await store.claim("key", lock_ttl=60) == Claim.IN_PROGRESS
        await consumer.stop()


@pytest.mark.parametrize("trouble", [None, "fails", "hangs"])
async def test_a_stop_frees_the_keys_of_messages_left_unsettled(
    memory_client: fanferro.Client, name: Any, trouble: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("fanferro.idempotency._STORE_TIMEOUT", 0.5)
    client = memory_client
    queue = client.queue(name("stopped"))
    errors: list[fanferro.Event] = []
    client.on("consumer.error", errors.append)

    async def handle(message: fanferro.Message[Any]) -> None:
        pass

    store = _Store()
    if trouble is not None:
        store.broken["release"] = trouble
    consumer = _consumer(client, queue, handle, middleware=[idempotent(store)])
    async with client:
        await queue.send_batch([OrderCreated(order_id=n) for n in range(3)])
        await consumer.start()
        await wait_for(lambda: consumer.stats().processed == 3)
        assert store.told == []
        async with asyncio.timeout(3):
            await consumer.stop()
        assert store.told == ["release"] * 3
    assert len(errors) == (0 if trouble is None else 3)
    assert all("could not release the claim" in error.message for error in errors)
    assert not consumer._held


async def test_a_stop_waits_until_the_store_knows_of_a_message_settled_meanwhile(
    memory_client: fanferro.Client, name: Any
) -> None:
    client = memory_client
    queue = client.queue(name("settled-while-stopping"))
    kept: list[fanferro.Message[Any]] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        kept.append(message)

    class Slow(_Store):
        async def complete(self, key: str, *, ttl: float) -> None:
            await asyncio.sleep(0.3)
            await super().complete(key, ttl=ttl)

    store = Slow()
    consumer = _consumer(client, queue, handle, middleware=[idempotent(store)])
    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await wait_for(lambda: consumer.stats().processed == 1)
        kept[0].ack()  # not awaited
        await consumer.stop()
        assert store.told == ["complete"]


async def test_a_stop_waits_for_sqs_and_the_store_together_no_longer_than_for_sqs(
    memory_client: fanferro.Client, name: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # While neither answered, 10 s for the store followed those for the settlement: 20 s, where the guides say 14.
    monkeypatch.setattr("fanferro.consumer._CLOSES_WITHIN", 0.2)
    client = memory_client
    queue = client.queue(name("silent-while-stopping"))
    kept: list[fanferro.Message[Any]] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        kept.append(message)

    store = _Store()
    store.broken["complete"] = "hangs"
    consumer = _consumer(client, queue, handle, middleware=[idempotent(store)])
    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await wait_for(lambda: consumer.stats().processed == 1)
        kept[0].ack()  # not awaited
        async with asyncio.timeout(5):
            await consumer.stop()
        assert store.told == ["complete"]


async def test_a_message_settled_after_the_stop_has_all_the_time_of_the_store(
    memory_client: fanferro.Client, name: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The time limit of the stop still held: a slow store missed the mark, and the message's next receive ran the
    # handler again.
    monkeypatch.setattr("fanferro.consumer._CLOSES_WITHIN", 0.0)
    kept: list[fanferro.Message[Any]] = []
    marked: list[str] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        kept.append(message)

    class Slow(InMemoryIdempotencyStore):
        async def complete(self, key: str, *, ttl: float) -> None:
            await asyncio.sleep(1.3)  # more than a stop that is late leaves it
            await super().complete(key, ttl=ttl)
            marked.append(key)

    client = memory_client
    queue = client.queue(name("settled-after-the-stop"))
    consumer = _consumer(client, queue, handle, middleware=[idempotent(Slow())])
    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await wait_for(lambda: consumer.stats().processed == 1)
        await consumer.stop()
        with pytest.raises(fanferro.ShutdownError):
            await kept[0].ack()
        assert len(marked) == 1


@pytest.mark.parametrize("trouble", ["fails", "hangs"])
async def test_a_store_that_fails_does_not_fail_the_settlement(
    memory_client: fanferro.Client, name: Any, trouble: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("fanferro.idempotency._STORE_TIMEOUT", 0.3)
    client = memory_client
    queue = client.queue(name("store-out"))
    kept: list[fanferro.Message[Any]] = []
    errors: list[fanferro.Event] = []
    client.on("consumer.error", errors.append)

    async def handle(message: fanferro.Message[Any]) -> None:
        kept.append(message)

    store = _Store()
    store.broken["complete"] = trouble
    consumer = _consumer(client, queue, handle, middleware=[idempotent(store)])
    async with client:
        await queue.send(OrderCreated(order_id=1), id="order-1")
        await consumer.start()
        await wait_for(lambda: consumer.stats().processed == 1)
        await kept[0].ack()
        await consumer.stop()
        assert (await queue.approximate_count()) == fanferro.QueueCounts(visible=0, in_flight=0, delayed=0)
    [error] = errors
    assert "could not mark message order-1 as processed" in error.message
    assert error.fields["message_id"] == "order-1"
    assert error.exception is not None


@pytest.mark.parametrize("how", ["raises", "settles", "cancelled"])
async def test_a_middleware_around_it_that_decides_later_frees_the_key(
    memory_client: fanferro.Client, name: Any, how: str
) -> None:
    client = memory_client
    queue = client.queue(name("outer"))
    calls = 0

    async def outer(message: fanferro.Message[Any], call_next: Any) -> None:
        nonlocal calls
        calls += 1
        await call_next(message)
        if how == "raises":
            raise ValueError("after the handler")
        if how == "settles":
            await message.retry(delay=60)
        else:
            await asyncio.sleep(3600)

    async def handle(message: fanferro.Message[Any]) -> None:
        pass

    store = _Store()
    consumer = _consumer(
        client,
        queue,
        handle,
        middleware=[outer, idempotent(store)],
        retry=fanferro.RetryPolicy(backoff=fanferro.Backoff.constant(60)),
        shutdown=fanferro.ShutdownPolicy(drain_timeout=0.1),
    )
    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await wait_for(lambda: calls == 1)
        if how != "cancelled":
            await wait_for(lambda: store.told == ["release"], timeout=2)
        await consumer.stop()
    assert store.told == ["release"]
    assert not consumer._held


@pytest.mark.parametrize("when", ["before", "meanwhile"])
async def test_an_application_that_cancels_every_task_leaves_no_key_behind(
    memory_client: fanferro.Client, name: Any, when: str, caplog: pytest.LogCaptureFixture
) -> None:
    client = memory_client
    queue = client.queue(name("cancelled"))
    kept: list[fanferro.Message[Any]] = []
    begun = 0

    class Slow(_Store):
        async def _tell(self, call: str) -> None:
            nonlocal begun
            begun += 1
            await asyncio.sleep(0.02 * begun)
            await super()._tell(call)

    async def handle(message: fanferro.Message[Any]) -> None:
        kept.append(message)

    first, second = Slow(), Slow()
    consumer = _consumer(client, queue, handle, middleware=[idempotent(first), idempotent(second)])
    async with client:
        await queue.send_batch([OrderCreated(order_id=n) for n in range(4)])
        await consumer.start()
        await wait_for(lambda: consumer.stats().processed == 4)
        acked = kept[0].ack()
        stopping = asyncio.create_task(consumer.stop() if when == "meanwhile" else asyncio.sleep(0))
        if when == "meanwhile":
            await wait_for(lambda: begun >= 4, interval=0.001)
        for task in asyncio.all_tasks() - {asyncio.current_task()}:
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await consumer.stop()
        await asyncio.wait([stopping])
        assert sorted(first.told) == sorted(second.told) == ["complete", "release", "release", "release"]
        assert (first._size(), second._size()) == (1, 1)
        assert acked.done()
    assert "InvalidStateError" not in caplog.text


@pytest.mark.parametrize("how", ["fails", "retry"])
async def test_a_handler_that_outlasts_its_claim_leaves_that_of_the_next_one(how: str) -> None:
    client = memory_client()
    queue = client.queue("outlasted")
    store = _Store()

    async def handle(message: fanferro.Message[Any]) -> None:
        await asyncio.sleep(0.3)
        assert await store.claim("key", lock_ttl=60) == Claim.ACQUIRED  # another worker has the message by now
        if how == "fails":
            raise ValueError("too late")
        await message.retry(delay=60)

    middleware = idempotent(store, key=lambda message: "key", lock_ttl=0.2)
    retry = fanferro.RetryPolicy(backoff=fanferro.Backoff.constant(60))
    consumer = client.consumer(queue, handle, wait_time=1, middleware=[middleware], retry=retry)
    async with client:
        await queue.send({"n": 1})
        await consumer.start()
        await wait_for(lambda: consumer.stats().retried == 1)
        await consumer.stop()
    assert store.told == []
    assert await store.claim("key", lock_ttl=60) == Claim.IN_PROGRESS


async def test_a_message_postponed_after_its_visibility_ran_out_uses_no_attempt() -> None:
    # No copy is sent then, as another consumer may have the message, which comes back itself.
    client = memory_client()
    queue = client.queue("postponed-late")
    store = _Store()
    attempts: list[int] = []

    async def slow_at_first(message: fanferro.Message[Any], call_next: Callable[[fanferro.Message[Any]], Any]) -> None:
        attempts.append(message.attempt)
        if len(attempts) == 1:
            await asyncio.sleep(1.3)
        await call_next(message)

    async def handle(message: fanferro.Message[Any]) -> None:
        pass

    middleware = [slow_at_first, idempotent(store, key=lambda message: "key", retry_delay=1)]
    options: dict[str, Any] = {"concurrency": 1, "prefetch": 0, "visibility_timeout": 1, "heartbeat": False}
    consumer = client.consumer(queue, handle, wait_time=1, middleware=middleware, **options)
    async with client:
        await store.claim("key", lock_ttl=60)
        await queue.send({"n": 1})
        await consumer.start()
        await wait_for(lambda: len(attempts) >= 3)
        await consumer.stop()
    assert set(attempts) == {1}
    assert consumer.stats().engine.requeue_failures == 1
