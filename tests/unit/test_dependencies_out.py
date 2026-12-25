"""Messages while something they need before their handler runs is out: the idempotency store, or what a codec asks."""

from __future__ import annotations

import asyncio
import contextlib
import errno
import gc
import gzip
import logging
import socket
import urllib.error
import weakref
from typing import TYPE_CHECKING, Any, Literal

import pytest

import fanferro
import fanferro.codecs
import fanferro.consumer
from fanferro.idempotency import Claim, InMemoryIdempotencyStore, idempotent
from fanferro.testing import build_message, dispatch, memory_client, peek, wait_for

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Sequence

    from fanferro.codecs import Codec


@pytest.fixture
def delays(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Messages come back after a second; what the delays would have been is noted."""
    noted: list[float] = []
    real = fanferro.consumer._UNFETCHED_BACKOFF

    class Soon:
        def delay(self, attempt: int) -> float:
            noted.append(real.delay(attempt))
            return 1.0

    monkeypatch.setattr(fanferro.consumer, "_UNFETCHED_BACKOFF", Soon())
    return noted


class Store(InMemoryIdempotencyStore):
    """A store that is out for its first ``down`` claims."""

    def __init__(self, down: int) -> None:
        super().__init__()
        self.down = down

    async def claim(self, key: str, *, lock_ttl: float) -> Claim:
        self.down -= 1
        if self.down >= 0:
            raise ConnectionError("the store does not answer")
        return await super().claim(key, lock_ttl=lock_ttl)


class Registry:
    """A codec that asks a schema registry, which is out for the first ``down`` bodies."""

    name = "registry"

    def __init__(self, down: int, error: Exception) -> None:
        self.down = down
        self.error = error

    def can_encode(self, value: object) -> bool:
        return True

    def encode(self, value: Any) -> fanferro.codecs.EncodedBody:
        return fanferro.codecs.EncodedBody(value.encode(), "text/plain")

    def can_decode(self, target: Any, content_type: str | None) -> bool:
        return True

    def decode(self, data: bytes, target: Any, content_type: str | None) -> Any:
        self.down -= 1
        if self.down >= 0:
            raise ValueError("no schema") from self.error
        return data.decode()

    def type_name(self, target: Any) -> str | None:
        return None


class Worker:
    """A consumer at its default settings, with a dead-letter queue."""

    def __init__(
        self,
        *,
        suffix: str = "",
        store: Any = None,
        codecs: Sequence[Codec] = (),
        strategy: Any = "visibility",
        receives: int = 5,
        settings: dict[str, Any] | None = None,
        **options: Any,
    ) -> None:
        self.client = memory_client(codecs=codecs or None)
        dead = fanferro.DeadLetterQueue(f"work-dlq{suffix}", max_receive_count=receives)
        self.queue = self.client.queue(f"work{suffix}", dead_letter=dead)
        self.handled: list[tuple[str, int]] = []
        middleware = [idempotent(store, **options)] if store is not None else []
        policies: dict[str, Any] = {
            "retry": fanferro.RetryPolicy(strategy=strategy),
            "dead_letter": fanferro.DeadLetterPolicy(on_exhausted="discard"),  # not what no handler has seen
        }
        policies |= settings or {}
        self.consumer = self.client.consumer(self.queue, self.handle, middleware=middleware, **policies)

    async def handle(self, message: fanferro.Message[Any]) -> None:
        self.handled.append((message.data.decode(), message.receive_count))

    @contextlib.asynccontextmanager
    async def running(self) -> AsyncIterator[None]:
        async with self.client, self.consumer:
            yield


@pytest.mark.parametrize("suffix", ["", ".fifo"])
@pytest.mark.parametrize("what", ["store", "codec", "codec that says so"])
async def test_messages_outlast_an_hour_without_it(delays: list[float], what: str, suffix: str) -> None:
    says_so = OSError("no answer")
    says_so.retryable = True  # type: ignore[attr-defined]
    if what == "store":
        worker = Worker(suffix=suffix, store=Store(4))
    else:
        worker = Worker(suffix=suffix, codecs=[Registry(4, says_so if "says" in what else TimeoutError())])
    async with worker.running():
        await worker.queue.send("a", group_id="g" if suffix else None)
        await wait_for(lambda: worker.handled == [("a", 5)], timeout=20)
    assert delays == [10, 80, 640, 2700], "as for a payload that cannot be fetched"
    assert worker.consumer.stats().decode_failures == 0


@pytest.mark.parametrize("what", ["store", "codec"])
async def test_copies_do_not_use_up_the_receives_of_the_queue(delays: list[float], what: str) -> None:
    store = Store(3) if what == "store" else None
    codecs = [Registry(3, ConnectionResetError())] if what == "codec" else []
    worker = Worker(store=store, codecs=codecs, strategy="requeue", receives=1)
    async with worker.running():
        await worker.queue.send("a")
        await wait_for(lambda: worker.handled == [("a", 1)], timeout=20)
    assert delays == [10, 80, 640]


async def test_an_order_kept_is_worth_more_than_the_receives(delays: list[float]) -> None:
    # A copy would go behind the group, and FIFO queues know no delay for it.
    worker = Worker(suffix=".fifo", store=Store(2), strategy="requeue")
    async with worker.running():
        await worker.queue.send("a", group_id="g")
        await worker.queue.send("b", group_id="g")
        await wait_for(lambda: len(worker.handled) == 2, timeout=20)
    assert [data for data, _ in worker.handled] == ["a", "b"]


@pytest.mark.parametrize("strategy", ["visibility", "requeue"])
async def test_attempts_without_end_do_not_come_faster_than_the_first(
    delays: list[float], strategy: Literal["visibility", "requeue"]
) -> None:
    keep_trying = fanferro.DeadLetterPolicy(on_exhausted="retry")
    settings = {"retry": fanferro.RetryPolicy(max_attempts=2, strategy=strategy), "dead_letter": keep_trying}
    # Copies go on past max_attempts, too: their receives do not count.
    worker = Worker(store=Store(3), settings=settings, receives=1 if strategy == "requeue" else 20)
    async with worker.running():
        await worker.queue.send("a")
        await wait_for(lambda: worker.handled == [("a", 1 if strategy == "requeue" else 4)], timeout=20)
    assert delays == [10, 80, 640]


class Hangs(InMemoryIdempotencyStore):
    """A store whose client waits for ever, as redis-py's does, at one call."""

    def __init__(self, call: str) -> None:
        super().__init__()
        self.call = call

    async def claim(self, key: str, *, lock_ttl: float) -> Claim:
        await self._maybe("claim")
        return await super().claim(key, lock_ttl=lock_ttl)

    async def complete(self, key: str, *, ttl: float) -> None:
        await self._maybe("complete")
        await super().complete(key, ttl=ttl)

    async def release(self, key: str) -> None:
        await self._maybe("release")
        await super().release(key)

    async def _maybe(self, call: str) -> None:
        if call == self.call:
            await asyncio.Event().wait()


@pytest.mark.parametrize(
    ("call", "handler_timeout", "outcome", "seen"),
    [
        ("claim", None, "retried", "did not answer within 0.2 s"),
        ("claim", 0.05, "retried", "exceeded"),  # no fault of the handler either
        ("complete", None, "acked", "could not mark"),
        ("complete", 0.05, "acked", "could not mark"),  # its effects are done: it ran again
        ("release", None, "dead_lettered", "could not release"),
        ("release", 0.05, "dead_lettered", "could not release"),  # as it decided: it was retried
    ],
)
async def test_a_store_that_hangs_has_failed(
    monkeypatch: pytest.MonkeyPatch, call: str, handler_timeout: float | None, outcome: str, seen: str
) -> None:
    monkeypatch.setattr("fanferro.idempotency._STORE_TIMEOUT", 0.2)

    async def handler(message: fanferro.Message[Any]) -> None:
        if call == "release":
            raise fanferro.Reject("bad card")

    client = memory_client()
    events: list[fanferro.Event] = []
    client.on(["message.failed", "consumer.error"], events.append)
    result = await dispatch(
        handler,
        build_message({"id": 1}),
        client=client,
        middleware=[idempotent(Hangs(call))],
        dead_letter_queue=True,
        handler_timeout=handler_timeout,
    )
    await client.events.flush()
    assert result.outcome == outcome
    assert any(seen in f"{event.message} {event.exception}" for event in events), events
    if call == "claim":
        assert result.calls == [("nack", {"delay": 10.0})]


@pytest.mark.parametrize("after", [0.0, 5.0])
async def test_the_handlers_time_goes_on_after_the_store_and_does_not_count_it(after: float) -> None:
    class Slow(InMemoryIdempotencyStore):
        async def complete(self, key: str, *, ttl: float) -> None:
            await asyncio.sleep(0.4)
            await super().complete(key, ttl=ttl)

    async def outer(message: fanferro.Message[Any], call_next: Any) -> None:
        await call_next(message)
        await asyncio.sleep(after)

    async def handler(message: fanferro.Message[Any]) -> None: ...

    client, store = memory_client(), Slow()
    events: list[fanferro.Event] = []
    client.on(["message.failed", "consumer.error"], events.append)
    middleware = [outer, idempotent(store)]
    result = await dispatch(
        handler, build_message({"id": 1}), client=client, middleware=middleware, handler_timeout=0.3
    )
    await client.events.flush()
    assert len(store._completed) == 1
    if after:
        assert result.outcome == "retried"
        assert "exceeded 0.3 seconds" in str(events[0].exception)
    else:
        assert (result.outcome, events) == ("acked", [])


@pytest.mark.parametrize("for_the_handler", [False, True])
async def test_a_store_that_an_outer_middleware_does_not_wait_for_is_asked(for_the_handler: bool) -> None:
    # The time limit was over with the call: setting it was reported as an error of the store, or came before it.
    class Slow(InMemoryIdempotencyStore):
        async def complete(self, key: str, *, ttl: float) -> None:
            await asyncio.sleep(0.2)
            await super().complete(key, ttl=ttl)

    handled = asyncio.Event()
    inner: list[asyncio.Task[None]] = []

    async def does_not_wait(message: fanferro.Message[Any], call_next: Any) -> None:
        inner.append(asyncio.ensure_future(call_next(message)))
        if for_the_handler:
            await handled.wait()

    async def handler(message: fanferro.Message[Any]) -> None:
        await asyncio.sleep(0 if for_the_handler else 0.1)
        handled.set()

    client, store = memory_client(), Slow()
    errors: list[fanferro.Event] = []
    client.on("consumer.error", errors.append)
    queue = client.queue("orders")
    middleware = [does_not_wait, idempotent(store)]
    async with client, client.consumer(queue, handler, handler_timeout=5, middleware=middleware) as consumer:
        await queue.send({})
        await wait_for(lambda: consumer.stats().processed == 1)
        await inner[0]
    assert (len(store), errors) == (1, [])


async def test_a_message_that_waits_does_not_stay_in_memory() -> None:
    kept: list[weakref.ref[ConnectionError]] = []

    class OutError(ConnectionError):
        def __init__(self) -> None:
            super().__init__("the store is out")
            kept.append(weakref.ref(self))

    class Fails(InMemoryIdempotencyStore):
        async def claim(self, key: str, *, lock_ttl: float) -> Claim:
            raise OutError

    async def handler(message: fanferro.Message[Any]) -> None:
        raise AssertionError

    logging.disable()  # pytest keeps the records, with their errors
    gc.disable()  # it would free a cycle of the message and its error some time
    try:
        result = await dispatch(
            handler, build_message({"id": 1}), client=memory_client(), middleware=[idempotent(Fails())]
        )
        assert result.outcome == "retried"
        assert [error() for error in kept] == [None]
    finally:
        gc.enable()
        logging.disable(logging.NOTSET)


@pytest.mark.parametrize("handler_fails", [False, True])
async def test_a_middleware_may_go_on_without_the_store(handler_fails: bool) -> None:
    async def without(message: fanferro.Message[Any], call_next: Any) -> None:
        try:
            await store_middleware(message, call_next)
        except ConnectionError:
            await call_next(message)

    async def handler(message: fanferro.Message[Any]) -> None:
        if handler_fails:
            raise ValueError("bad")

    store_middleware = idempotent(Store(1))
    client = memory_client()
    failed: list[fanferro.Event] = []
    client.on("message.failed", failed.append)
    result = await dispatch(handler, build_message({"id": 1}), client=client, middleware=[without])
    await client.events.flush()
    assert result.outcome == ("retried" if handler_fails else "acked")
    assert ["handler failed" in event.message for event in failed] == [True] * handler_fails


def test_what_says_that_a_registry_is_out() -> None:
    def raised(make: Callable[[], Any]) -> Exception:
        try:
            make()
        except Exception as error:
            return error
        raise AssertionError

    def wrapped() -> None:
        try:
            raise ConnectionRefusedError
        except OSError as error:
            raise urllib.error.URLError(error)  # noqa: B904 - as urllib does

    def hidden() -> None:
        try:
            raise ConnectionRefusedError
        except OSError:
            raise ValueError("bad data") from None

    may_pass = fanferro.consumer._may_pass
    assert may_pass(raised(wrapped))
    assert may_pass(socket.gaierror(socket.EAI_AGAIN, "try again"))
    assert may_pass(OSError(errno.EHOSTUNREACH, "no route"))
    assert not may_pass(raised(hidden))
    assert not may_pass(gzip.BadGzipFile("not gzip"))  # an OSError, of bad data


async def test_the_dead_letter_queue_gets_them_after_that_with_the_error(delays: list[float]) -> None:
    worker = Worker(store=Store(1000))
    async with worker.running():
        await worker.queue.send("a")
        await wait_for(lambda: worker.consumer.stats().engine.messages_dead_lettered == 1, timeout=20)
        dead = worker.queue.dead_letter_queue
        assert dead is not None
        (letter,) = await peek(dead)
    assert letter.dead_letter_info is not None
    assert letter.dead_letter_info.reason == "retries exhausted"
    assert letter.dead_letter_info.error_type == "builtins.ConnectionError"
    assert (delays, worker.handled) == ([10, 80, 640, 2700], [])


async def test_a_body_that_cannot_be_decoded_is_not_tried_again(delays: list[float]) -> None:
    worker = Worker(codecs=[Registry(1000, KeyError("no such field"))])
    async with worker.running():
        await worker.queue.send("a")
        await wait_for(lambda: worker.consumer.stats().engine.messages_dead_lettered == 1, timeout=20)
        assert worker.consumer.stats().decode_failures == 1
    assert delays == []


async def _never(message: fanferro.Message[Any]) -> None:
    raise AssertionError(message)


async def test_a_message_whose_source_was_not_asked_waits_no_longer_on_a_fifo_queue() -> None:
    client = memory_client()

    async def as_undecodable(message: fanferro.Message[Any], call_next: Any) -> None:
        await consumer._postpone(message, 300.0)

    consumer = client.consumer("orders.fifo", middleware=[as_undecodable])
    consumer.default(_never)
    result = await dispatch(consumer, build_message({"id": 1}, attempt=3, group_id="g"))
    assert result.calls == [("nack", {"delay": 300.0})]


async def test_a_fifo_message_outlasts_the_claim_of_a_worker_that_crashed() -> None:
    # Handed back every 30 s, it used up a maxReceiveCount of 20 in 10 minutes, and the claim lasts for 15.
    store = InMemoryIdempotencyStore()
    worker = Worker(suffix=".fifo", store=store, key=lambda message: message.data.decode(), retry_delay=1)
    scheduled: list[Any] = []
    worker.client.on("message.retry_scheduled", lambda event: scheduled.append(event.fields["delay_seconds"]))
    async with worker.client:
        await worker.queue.send("a", group_id="g")
        assert await store.claim("a", lock_ttl=900) == Claim.ACQUIRED
        async with worker.consumer:
            await wait_for(lambda: len(scheduled) == 3, timeout=20)
    assert scheduled == [1, 2, 4]
    assert sum(min(30 * 2**n, 900) for n in range(19)) > 900


@pytest.mark.parametrize("error", [fanferro.Reject("bad card"), asyncio.CancelledError("a call was cancelled")])
async def test_a_store_that_cannot_release_a_claim_does_not_hide_what_the_handler_raised(
    error: BaseException,
) -> None:
    class Fails(InMemoryIdempotencyStore):
        async def release(self, key: str) -> None:
            raise ConnectionError("the store is out")

    async def handler(message: fanferro.Message[Any]) -> None:
        raise error

    reported: list[fanferro.Event] = []
    client = memory_client()
    client.on("consumer.error", reported.append)
    failed: list[fanferro.Event] = []
    client.on("message.failed", failed.append)
    result = await dispatch(
        handler, build_message({"id": 1}), client=client, middleware=[idempotent(Fails())], dead_letter_queue=True
    )
    await client.events.flush()
    if isinstance(error, fanferro.Reject):
        assert result.outcome == "dead_lettered"
        assert result.calls[0][1]["reason"] == "bad card"
    else:
        assert "ConnectionError" not in str(failed[0].exception)
    assert ["could not release the claim" in event.message for event in reported] == [True]


@pytest.mark.parametrize("cancelled_by", ["the end of the drain", "the application"])
@pytest.mark.parametrize("batch", [False, True])
@pytest.mark.parametrize("call", ["complete", "release"])
async def test_a_stop_while_the_store_is_told_of_a_handled_message_does_not_keep_it_from_the_store(
    call: str, batch: bool, cancelled_by: str
) -> None:
    # The claim stayed, for 15 minutes, and then the handler ran again although its effects were done.
    told = asyncio.Event()

    class Slow(InMemoryIdempotencyStore):
        async def complete(self, key: str, *, ttl: float) -> None:
            told.set()
            await asyncio.sleep(0.2)
            await super().complete(key, ttl=ttl)

        async def release(self, key: str) -> None:
            told.set()
            await asyncio.sleep(0.2)
            await super().release(key)

    store, client = Slow(), memory_client()
    drain = 0.05 if cancelled_by == "the end of the drain" else 30.0
    async with client:
        queue = client.queue("orders")
        consumer = client.consumer(
            queue, wait_time=1, middleware=[idempotent(store)], shutdown=fanferro.ShutdownPolicy(drain_timeout=drain)
        )
        if batch:

            @consumer.route(batch=fanferro.Batch(max_size=2, max_wait=0.05))
            async def handle_batch(messages: list[fanferro.Message[Any]]) -> None:
                if call == "release":
                    raise ValueError("card declined")

        else:

            @consumer.route()
            async def handle(message: fanferro.Message[Any]) -> None:
                if call == "release":
                    raise ValueError("card declined")

        for n in range(2):
            await queue.send({"n": n})
        run = asyncio.create_task(consumer.run(install_signal_handlers=False))
        await asyncio.wait_for(told.wait(), 10)
        consumer.request_stop()
        if cancelled_by == "the application":
            for task in list(consumer._tasks):
                task.cancel()
        await asyncio.wait([run], timeout=10)
        assert run.done()
    assert store._in_progress == {}
    assert len(store._completed) == (2 if call == "complete" else 0)


async def test_a_claim_that_another_worker_may_have_is_not_released_again() -> None:
    client, calls, asked = memory_client(), 0, asyncio.Event()

    class Slow(InMemoryIdempotencyStore):
        async def release(self, key: str) -> None:
            nonlocal calls
            calls += 1
            asked.set()
            await super().release(key)
            await asyncio.sleep(0.2)

    async def handler(message: fanferro.Message[Any]) -> None:
        await message.retry(delay=0)  # now it is anybody's

    task = asyncio.create_task(
        dispatch(handler, build_message({"id": 1}), client=client, middleware=[idempotent(Slow())])
    )
    await asked.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert calls == 1


async def test_a_store_that_goes_on_hanging_does_not_swallow_the_cancellation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("fanferro.idempotency._STORE_TIMEOUT", 0.2)
    client, calls, asked = memory_client(), 0, asyncio.Event()

    class Counts(Hangs):
        async def complete(self, key: str, *, ttl: float) -> None:
            nonlocal calls
            calls += 1
            asked.set()
            await super().complete(key, ttl=ttl)

    async def handler(message: fanferro.Message[Any]) -> None: ...

    events: list[fanferro.Event] = []
    client.on("consumer.error", events.append)
    message = build_message({"id": 1})
    task = asyncio.create_task(dispatch(handler, message, client=client, middleware=[idempotent(Counts("complete"))]))
    await asked.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await client.events.flush()
    assert (calls, message.settled) == (2, False)
    assert "did not answer within 0.1 s" in str(events[0].exception)


async def test_the_receives_of_a_hand_back_count_towards_those_that_a_claim_must_outlast() -> None:
    # SQS counts them too, and would move the message to the dead-letter queue while the claim still lives.
    client = memory_client()

    async def claimed_elsewhere(message: fanferro.Message[Any], call_next: Any) -> None:
        message._handed_back = 2
        assert message.attempt == 2
        await consumer._postpone(message, 1.0, claim=600.0)

    retry = fanferro.RetryPolicy(max_attempts=5)
    consumer = client.consumer("orders.fifo", middleware=[claimed_elsewhere], retry=retry)
    consumer.default(_never)
    result = await dispatch(consumer, build_message({"id": 1}, attempt=4, group_id="g"))
    assert result.calls == [("nack", {"delay": 600.0})]
