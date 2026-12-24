"""Messages while something they need before their handler runs is out: the idempotency store, or what a codec asks."""

from __future__ import annotations

import asyncio
import contextlib
from typing import TYPE_CHECKING, Any

import pytest

import fanferro
import fanferro.codecs
import fanferro.consumer
from fanferro.idempotency import Claim, InMemoryIdempotencyStore, idempotent
from fanferro.testing import build_message, dispatch, memory_client, peek, wait_for

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence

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

    def __init__(self, *, suffix: str = "", store: Any = None, codecs: Sequence[Codec] = (), **options: Any) -> None:
        self.client = memory_client(codecs=codecs or None)
        dead = fanferro.DeadLetterQueue(f"work-dlq{suffix}", max_receive_count=5)
        self.queue = self.client.queue(f"work{suffix}", dead_letter=dead)
        self.handled: list[tuple[str, int]] = []
        middleware = [idempotent(store, **options)] if store is not None else []
        # Neither says anything of a message that nobody has read.
        policies: dict[str, Any] = {
            "retry": fanferro.RetryPolicy(strategy="requeue"),
            "dead_letter": fanferro.DeadLetterPolicy(on_exhausted="discard"),
        }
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
    assert (len(delays), worker.handled) == (4, [])


async def test_a_body_that_cannot_be_decoded_is_not_tried_again(delays: list[float]) -> None:
    worker = Worker(codecs=[Registry(1000, KeyError("no such field"))])
    async with worker.running():
        await worker.queue.send("a")
        await wait_for(lambda: worker.consumer.stats().engine.messages_dead_lettered == 1, timeout=20)
        assert worker.consumer.stats().decode_failures == 1
    assert delays == []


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
