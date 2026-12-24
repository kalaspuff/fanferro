"""OutboxRelay: which failures count towards giving a record up, how run() paces rounds, its defaults."""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import os
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, Mock

import pytest

import fanferro
from fanferro import outbox as outbox_module
from fanferro.outbox import InMemoryOutbox, OutboxRecord, OutboxRelay
from fanferro.testing import drain, wait_for
from fanferro.testing import memory_client as make_client
from tests.helpers import with_size_limit

ROOT = Path(__file__).resolve().parents[2]


def _failing_batches(error: BaseException) -> object:
    """A ``publish_prepared_batch`` that fails every message with ``error``."""

    async def fail(messages: list[fanferro.PreparedMessage], **_: object) -> fanferro.BatchPublishResult:
        return fanferro.BatchPublishResult(tuple(fanferro.BatchFailure(i, m, error) for i, m in enumerate(messages)))

    return fail


async def test_an_error_that_says_nothing_about_retrying_counts_towards_giving_up(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Only errors that say they may pass (retryable = True) are retried forever.
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-plain-error")
    async with memory_client:
        record = outbox.add(await queue.prepare({"n": 1}))
        relay = OutboxRelay(memory_client, outbox, max_attempts=2)
        monkeypatch.setattr(memory_client, "publish_prepared_batch", _failing_batches(RuntimeError("refused")))
        assert await relay.run_once() == 0
        assert outbox.abandoned == []
        assert await relay.run_once() == 0
        assert [(r.id, r.attempts) for r in outbox.abandoned] == [(record, 2)]
        assert outbox.pending == []


async def test_temporary_failures_never_give_a_record_up_even_with_a_single_attempt(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-one-attempt")
    throttled = fanferro.ThrottledError("Rate exceeded")
    throttled.retryable = True  # as raised by the core
    async with memory_client:
        outbox.add(await queue.prepare({"n": 1}))
        relay = OutboxRelay(memory_client, outbox, max_attempts=1)
        with monkeypatch.context() as patched:
            patched.setattr(memory_client, "publish_prepared_batch", _failing_batches(throttled))
            for _ in range(3):
                assert await relay.run_once() == 0
        assert outbox.abandoned == []
        assert [r.attempts for r in outbox.pending] == [3]
        assert await relay.run_once() == 1


async def test_the_relay_remembers_the_failures_of_as_many_records_as_its_limit(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The relay counts failures for good of at most _MAX_FAILING_RECORDS records, forgetting the
    # oldest first: a limit of two keeps the counts of two failing records, not just one.
    monkeypatch.setattr(outbox_module, "_MAX_FAILING_RECORDS", 2)
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-failure-limit")
    async with memory_client:
        records = [outbox.add(await queue.prepare({"n": n})) for n in range(2)]
        relay = OutboxRelay(memory_client, outbox, max_attempts=2)
        monkeypatch.setattr(memory_client, "publish_prepared_batch", _failing_batches(RuntimeError("refused")))
        await relay.run_once()
        assert relay._failures == dict.fromkeys(records, 1)
        await relay.run_once()
        assert [(r.id, r.attempts) for r in outbox.abandoned] == [(i, 2) for i in records]
        # One record more than the limit: the oldest count is forgotten each time, none is given up.
        more = [outbox.add(await queue.prepare({"n": n})) for n in range(3)]
        for _ in range(3):
            await relay.run_once()
        assert [r.id for r in outbox.pending] == more
        assert len(relay._failures) == 2


class _NoRelease:
    """An in-memory store without the optional ``release``, recording the errors of failed attempts."""

    def __init__(self) -> None:
        self.inner = InMemoryOutbox()
        self.claim_batch = self.inner.claim_batch
        self.mark_published = self.inner.mark_published
        self.mark_abandoned = self.inner.mark_abandoned
        self.errors: dict[str, BaseException] = {}

    async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None:
        self.errors[record.id] = error
        await self.inner.mark_failed(record, error)


async def test_stores_are_told_that_records_held_back_or_not_attempted_may_be_retried(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A store that keeps its own count of failures for good reads `retryable` as the relay does:
    # records held back behind a failed one of their FIFO group, and records a round ended before
    # (released with mark_failed by stores without release), are not failures of the record.
    store = _NoRelease()
    fifo = memory_client.queue("outbox-told.fifo")
    interrupted = memory_client.queue("outbox-told-interrupted.fifo")

    async def publish(prepared: fanferro.PreparedMessage) -> fanferro.PublishResult:
        if prepared.destination_name.startswith("outbox-told-interrupted"):
            raise KeyboardInterrupt
        raise fanferro.ValidationError("refused")

    async with memory_client:
        failed, held = [store.inner.add(await fifo.prepare({"n": n}, group_id="g")) for n in range(2)]
        relay = OutboxRelay(memory_client, store)
        with monkeypatch.context() as patched:
            patched.setattr(memory_client, "publish_prepared", publish)
            await relay.run_once()
            assert [getattr(store.errors[i], "retryable", None) for i in (failed, held)] == [False, True]
            await store.inner.mark_published([failed, held])
            store.errors.clear()
            not_attempted = store.inner.add(await interrupted.prepare({"n": 0}, group_id="g"))
            with pytest.raises(KeyboardInterrupt):
                await relay.run_once()
        assert getattr(store.errors[not_attempted], "retryable", None) is True


async def test_a_failure_holds_back_only_what_is_behind_it_in_its_group(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _NoRelease()
    queue = memory_client.queue("outbox-behind.fifo")
    publish_prepared = memory_client.publish_prepared

    async def publish(prepared: fanferro.PreparedMessage) -> fanferro.PublishResult:
        if prepared.message_id == refused.message_id:
            raise fanferro.ValidationError("refused")
        return await publish_prepared(prepared)

    async with memory_client:
        messages = [await queue.prepare({"n": n}, group_id="g") for n in range(4)]
        refused = messages[1]
        _, failed, *behind = [store.inner.add(message) for message in messages]
        other = store.inner.add(await queue.prepare({"n": 4}, group_id="another"))
        monkeypatch.setattr(memory_client, "publish_prepared", publish)
        assert await OutboxRelay(memory_client, store).run_once() == 2
        assert [record.id for record in store.inner.pending] == [failed, *behind]
        assert other not in store.errors
        assert list(store.errors) == [failed, *behind]
        assert [record.attempts for record in store.inner.pending] == [1, 1, 1]


class _CountingStore(InMemoryOutbox):
    """Counts ``claim_batch`` calls; ``fail`` makes them raise (after yielding to the loop)."""

    def __init__(self) -> None:
        super().__init__()
        self.claims = 0
        self.fail = False

    async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
        self.claims += 1
        await asyncio.sleep(0)
        if self.fail:
            raise ConnectionError("database went away")
        return await super().claim_batch(limit)


async def _turns(count: int = 50) -> None:
    """Lets the event loop run other tasks ``count`` times."""
    for _ in range(count):
        await asyncio.sleep(0)


@pytest.mark.parametrize("fail", [False, True], ids=["empty", "failed"])
async def test_the_relay_pauses_after_an_empty_or_failed_round(memory_client: fanferro.Client, fail: bool) -> None:
    store = _CountingStore()
    store.fail = fail
    relay = OutboxRelay(memory_client, store, poll_interval=60)
    task = asyncio.create_task(relay.run())
    try:
        await _turns()
        assert store.claims == 1, "the relay polled the store again without pausing"
    finally:
        relay.stop()
        await asyncio.wait_for(task, 5)


async def test_the_relay_does_not_pause_after_a_round_that_published(memory_client: fanferro.Client) -> None:
    store = _CountingStore()
    queue = memory_client.queue("outbox-no-pause")
    async with memory_client:
        records = [store.add(await queue.prepare({"n": n})) for n in range(3)]
        relay = OutboxRelay(memory_client, store, batch_size=1, poll_interval=60)
        task = asyncio.create_task(relay.run())
        try:
            # One record per round, each round right after the last; then an empty one, and a pause.
            await wait_for(lambda: store.claims == 4, timeout=5, interval=0.001)
            assert store.published == records
            await _turns()
            assert store.claims == 4
        finally:
            relay.stop()
            await asyncio.wait_for(task, 5)


async def test_the_relay_pauses_when_published_records_cannot_be_marked(memory_client: fanferro.Client) -> None:
    # It used to publish the same records again at once: three became 1,146 messages in five seconds.
    class Store(_CountingStore):
        marks = 0
        works = False

        async def mark_published(self, ids: Sequence[str]) -> None:
            self.marks += 1
            if not self.works:
                raise PermissionError("DELETE is not allowed")
            await super().mark_published(ids)

    store = Store()
    queue = memory_client.queue("outbox-unmarked")
    async with memory_client:
        records = [store.add(await queue.prepare({"n": n})) for n in range(3)]
        relay = OutboxRelay(memory_client, store, poll_interval=0.02)
        task = asyncio.create_task(relay.run())
        try:
            await wait_for(lambda: store.claims >= 5, timeout=5, interval=0.001)
            assert store.marks == 2, "once more before the next round, then the claims run out"
            assert store.claimed == records
            assert len(await drain(queue)) == 3
            store._claimed.clear()  # they do, and marking works for the later ones
            store.works = True
            await wait_for(lambda: store.published == records, timeout=5)
        finally:
            relay.stop()
            await asyncio.wait_for(task, 5)
        assert len(await drain(queue)) == 3, "published again once per lease"


@pytest.mark.parametrize("end", ["stop", "cancel", "cancel while marking again"])
async def test_a_relay_that_ends_marks_again(end: str, memory_client: fanferro.Client) -> None:
    # Else what it published goes out again once the lease ends.
    class Store(_CountingStore):
        marks = 0

        def __init__(self) -> None:
            super().__init__()
            self.again = asyncio.Event()

        async def mark_published(self, ids: Sequence[str]) -> None:
            self.marks += 1
            if self.marks == 1:
                raise ConnectionError("the database restarts")
            self.again.set()
            await _turns()
            await super().mark_published(ids)

    store = Store()
    queue = memory_client.queue("outbox-ends")
    async with memory_client:
        record = store.add(await queue.prepare({"n": 1}))
        while_marking = end == "cancel while marking again"
        relay = OutboxRelay(memory_client, store, poll_interval=0.01 if while_marking else 60)
        task = asyncio.create_task(relay.run())
        await wait_for(lambda: relay._unmarked == [record], timeout=5, interval=0.001)
        if end == "stop":
            relay.stop()
            await asyncio.wait_for(task, 5)
        else:
            if while_marking:
                await asyncio.wait_for(store.again.wait(), 5)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, 5)
        assert (store.published, store.marks) == ([record], 2)


async def test_a_second_cancellation_ends_a_relay_whose_last_marking_hangs(memory_client: fanferro.Client) -> None:
    class Store(_CountingStore):
        marks = 0

        async def mark_published(self, ids: Sequence[str]) -> None:
            self.marks += 1
            if self.marks == 1:
                raise ConnectionError("the database restarts")
            await asyncio.Event().wait()

    store = Store()
    queue = memory_client.queue("outbox-hangs")
    async with memory_client:
        store.add(await queue.prepare({"n": 1}))
        relay = OutboxRelay(memory_client, store, poll_interval=60)
        task = asyncio.create_task(relay.run())
        await wait_for(lambda: bool(relay._unmarked), timeout=5, interval=0.001)
        task.cancel()
        await _turns()
        assert (store.marks, task.done()) == (2, False)
        task.cancel()
        await _turns()
        assert task.cancelled()
        for marking in relay._settling:
            marking.cancel()


@pytest.mark.parametrize("eager", [False, True])
@pytest.mark.parametrize("method", ["claim_batch", "mark_published", "marks again"])
async def test_a_store_that_closes_the_client_does_not_wait_for_itself(
    method: str, eager: bool, memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    if eager:
        asyncio.get_running_loop().set_task_factory(asyncio.eager_task_factory)
    # The close waited for the relay, and the relay for the call of the store.
    store = InMemoryOutbox()
    name = "claim_batch" if method == "claim_batch" else "mark_published"
    original = getattr(store, name)
    closed: list[str] = []
    stuck: list[bool] = []
    failures = [ConnectionError("the database restarts")] if method == "marks again" else []

    async def closing(*args: object) -> object:
        if failures:
            raise failures.pop()
        if not stuck:
            await memory_client.close()
        closed.append(relay.state)
        return await original(*args)

    monkeypatch.setattr(store, name, closing)
    queue = memory_client.queue("outbox-closes")
    relay = OutboxRelay(memory_client, store, poll_interval=0.01)
    async with memory_client:
        store.add(await queue.prepare({"n": 1}))
        running = asyncio.create_task(relay.run())
        await asyncio.wait([running], timeout=5)
        if not running.done():  # nothing else ends what waits for itself
            stuck.append(True)
            for task in asyncio.all_tasks() - {asyncio.current_task()}:
                task.cancel()
            pytest.fail("the store and the relay wait for each other")
        assert closed
        assert closed[0] != "stopped", "it goes on once the call returned"
        assert (relay.state, store.claimed) == ("stopped", [])
        assert memory_client._closing is not None
        await asyncio.wait_for(memory_client._closing, 5)


async def test_a_task_that_a_store_started_waits_for_the_relay_as_it_closes_the_client(
    memory_client: fanferro.Client,
) -> None:
    # An application that shuts down as its database goes: it closes that once the relay marked what it published.
    class Store(InMemoryOutbox):
        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            if not closing:
                closing.append(asyncio.create_task(close()))
            return await super().claim_batch(limit)

        async def mark_published(self, ids: Sequence[str]) -> None:
            await _turns()
            await super().mark_published(ids)

    async def close() -> list[str]:
        await memory_client.close()
        return [relay.state, *store.published]

    closing: list[asyncio.Task[list[str]]] = []
    store = Store()
    async with memory_client:
        record = store.add(await memory_client.queue("outbox-shutdown").prepare({"n": 1}))
        relay = OutboxRelay(memory_client, store)
        await asyncio.wait_for(relay.run(), 5)
        assert await asyncio.wait_for(closing[0], 5) == ["stopped", record]


async def test_a_hook_that_closes_the_client_waits_for_the_relay(memory_client: fanferro.Client) -> None:
    class Store(InMemoryOutbox):
        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            raise ConnectionError("the database is down")

    states: list[str] = []

    @memory_client.on("outbox.store_failed")
    async def close(_: fanferro.Event) -> None:
        await memory_client.close()
        states.append(relay.state)

    async with memory_client:
        relay = OutboxRelay(memory_client, Store(), poll_interval=0.01)
        await asyncio.wait_for(relay.run(), 5)
        await wait_for(lambda: bool(states), timeout=5)
    assert states == ["stopped"]


def test_a_client_closed_in_another_event_loop_does_not_wait_for_a_relay() -> None:
    # Its loop is gone, or its own: waiting for a future of another loop raises, or never ends.
    client = make_client()
    claiming = asyncio.Event()

    class Store(InMemoryOutbox):
        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            claiming.set()
            await asyncio.Event().wait()
            return []

    async def begin() -> None:
        tasks.append(asyncio.create_task(OutboxRelay(client, Store()).run()))
        await claiming.wait()

    async def close() -> None:
        await asyncio.wait_for(client.close(), 5)

    tasks: list[asyncio.Task[None]] = []
    first = asyncio.new_event_loop()
    try:
        first.run_until_complete(begin())
        asyncio.run(close())
    finally:
        tasks[0].cancel()
        first.run_until_complete(asyncio.wait(tasks))
        first.close()


async def test_a_store_that_cannot_give_a_record_up_is_warned_about_once(
    memory_client: fanferro.Client, caplog: pytest.LogCaptureFixture
) -> None:
    class Store:
        def __init__(self) -> None:
            self.inner = InMemoryOutbox()
            self.claim_batch = self.inner.claim_batch
            self.mark_published = self.inner.mark_published
            self.mark_failed = self.inner.mark_failed

    store = Store()
    queue = memory_client.queue("outbox-forever")
    assert memory_client.broker is not None
    async with memory_client:
        record = store.inner.add(await queue.prepare({"n": 1}))
        relay = OutboxRelay(memory_client, cast(Any, store), max_attempts=2)
        caplog.set_level("WARNING", logger="fanferro")
        with memory_client.broker.fail("sqs:SendMessage", code="InvalidMessageContents", status=400):
            for warnings in (0, 1, 1, 1):
                assert await relay.run_once() == 0
                texts = [r.getMessage() for r in caplog.records if "has no mark_abandoned()" in r.getMessage()]
                assert len(texts) == warnings
        assert record in texts[0]
        assert await relay.run_once() == 1, "it was tried all along"


async def test_a_record_given_up_is_not_released(memory_client: fanferro.Client) -> None:
    released: list[str] = []

    class Store(InMemoryOutbox):
        async def release(self, records: Sequence[OutboxRecord]) -> None:
            released.extend(record.id for record in records)
            await super().release(records)

    store = Store()
    queue = memory_client.queue("outbox-given-up")
    assert memory_client.broker is not None
    async with memory_client:
        store.add(await queue.prepare({"n": 1}))
        relay = OutboxRelay(memory_client, store, max_attempts=1)
        with memory_client.broker.fail("sqs:SendMessage", code="InvalidMessageContents", status=400):
            await relay.run_once()
        assert (len(store.abandoned), released) == (1, [])


async def test_a_second_cancellation_ends_a_round_whose_claims_cannot_be_released(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Store(InMemoryOutbox):
        async def release(self, records: Sequence[OutboxRecord]) -> None:
            releasing.set()
            await answered.wait()

    releasing, answered, sending = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def hang(*_: object) -> None:
        sending.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(memory_client, "publish_prepared", hang)
    monkeypatch.setattr(memory_client, "publish_prepared_batch", hang)
    store = Store()
    async with memory_client:
        store.add(await memory_client.queue("outbox-cut-off").prepare({"n": 1}))
        relay = OutboxRelay(memory_client, store)
        task = asyncio.create_task(relay.run())
        await asyncio.wait_for(sending.wait(), 5)
        task.cancel()
        await asyncio.wait_for(releasing.wait(), 5)
        await _turns()
        assert not task.done()
        task.cancel()
        await _turns()
        ended = task.cancelled()
        answered.set()
        await asyncio.wait([task, *relay._settling])
        assert ended, "a second cancellation does not wait"


async def test_a_relay_cancelled_as_it_marks_again_waits_for_the_store(memory_client: fanferro.Client) -> None:
    class Store(InMemoryOutbox):
        marks = 0

        async def mark_published(self, ids: Sequence[str]) -> None:
            self.marks += 1
            if self.marks == 1:
                raise ConnectionError("the database restarts")
            marking.set()
            await go_on.wait()
            await super().mark_published(ids)

    marking, go_on = asyncio.Event(), asyncio.Event()
    store = Store()
    async with memory_client:
        record = store.add(await memory_client.queue("outbox-again").prepare({"n": 1}))
        relay = OutboxRelay(memory_client, store, poll_interval=0.01)
        task = asyncio.create_task(relay.run())
        await asyncio.wait_for(marking.wait(), 5)
        task.cancel()
        await _turns()
        assert not task.done(), "the store still marks"
        go_on.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)
    assert (store.published, store.marks) == ([record], 2)


@pytest.mark.parametrize("cancels", [1, 2])
async def test_a_relay_cancelled_as_a_round_ends_waits_for_its_marking(
    cancels: int, memory_client: fanferro.Client
) -> None:
    # It left the marking running: when that failed, nobody marked again, and with another marking that
    # had failed the store got two calls at once.
    class Store(_CountingStore):
        calls = running = most = 0

        def __init__(self) -> None:
            super().__init__()
            self.settling = asyncio.Event()
            self.go = asyncio.Event()

        async def mark_published(self, ids: Sequence[str]) -> None:
            self.calls += 1
            call = self.calls
            self.running += 1
            self.most = max(self.most, self.running)
            try:
                if call == 1:
                    raise ConnectionError("the database restarts")
                await _turns()
                await super().mark_published(ids)
            finally:
                self.running -= 1

        async def release(self, records: Sequence[OutboxRecord]) -> None:
            self.running += 1
            self.settling.set()
            await self.go.wait()
            self.running -= 1
            await super().release(records)

    store = Store()
    queue, refusing = memory_client.queue("outbox-settles"), memory_client.queue("outbox-waits")
    async with memory_client:
        record = store.add(await queue.prepare({"n": 1}))
        store.add(await refusing.prepare({"n": 2}))
        relay = OutboxRelay(memory_client, store, batch_size=2, poll_interval=60)
        # Its record is released, not tried.
        trouble = outbox_module._Trouble("refusing", time.monotonic(), until=float("inf"), seen=time.monotonic())
        relay._troubles[(await refusing.resolve()).url] = trouble
        task = asyncio.create_task(relay.run())
        await asyncio.wait_for(store.settling.wait(), 5)
        for _ in range(cancels):
            task.cancel()
            await _turns()
        assert task.done() == (cancels == 2), "a second cancellation does not wait"
        store.go.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)
        assert store.most == 1, "one call at a time"
        assert store.published == ([record] if cancels == 1 else [])


async def test_the_relay_pauses_before_it_marks_again(memory_client: fanferro.Client) -> None:
    class Store(_CountingStore):
        async def mark_published(self, ids: Sequence[str]) -> None:
            raise PermissionError("DELETE is not allowed")

    store = Store()
    queue = memory_client.queue("outbox-unmarked-pause")
    async with memory_client:
        for n in range(3):
            store.add(await queue.prepare({"n": n}))
        relay = OutboxRelay(memory_client, store, batch_size=1, poll_interval=60)
        task = asyncio.create_task(relay.run())
        try:
            await wait_for(lambda: len(relay._unmarked) == 1, timeout=5, interval=0.001)
            await _turns()
            assert store.claims == 1
        finally:
            relay.stop()
            await asyncio.wait_for(task, 5)


@pytest.mark.parametrize("code", ["AuthorizationError", "ExpiredToken", "KMSDisabled", "NotFound"])
async def test_a_mistake_that_refuses_every_message_gives_no_record_up(
    code: str, caplog: pytest.LogCaptureFixture
) -> None:
    # A missing permission used to give the whole backlog up after ten rounds, about ten seconds.
    broker = fanferro.MemoryBroker()
    client = make_client(broker=broker)
    topic, queue = client.topic("refused.fifo"), client.queue("refused-worker.fifo")
    client.subscription(topic, queue)
    outbox = InMemoryOutbox()
    caplog.set_level(logging.INFO, "fanferro.outbox")
    async with client:
        for n in range(12):
            outbox.add(await topic.prepare({"n": n}, group_id=f"g{n % 3}"))
        relay = OutboxRelay(client, outbox, max_attempts=2)
        with broker.fail("sns:Publish", code=code):
            for _ in range(5):
                assert await relay.run_once() == 0
        assert (len(outbox.pending), outbox.abandoned, outbox.claimed) == (12, [], [])
        while outbox.pending:
            assert await relay.run_once() > 0
        received = [message.json()["n"] for message in await drain(queue)]
    for group in range(3):
        assert [n for n in received if n % 3 == group] == list(range(group, 12, 3))
    records = [r.getMessage() for r in caplog.records if r.name == "fanferro.outbox"]
    assert [("cannot publish to refused.fifo" in r, "to refused.fifo again" in r) for r in records] == [
        (True, False),
        (False, True),
    ], "one error when it starts, and a line when it ends"


@pytest.mark.parametrize(
    ("operation", "code", "message", "status"),
    [
        # What S3 answers for the bucket or the credentials, which other kinds than "access_denied" cover.
        ("s3:PutObject", "InvalidToken", "The provided token is malformed or otherwise invalid.", 400),
        ("s3:PutObject", "PermanentRedirect", "The bucket must be addressed using the specified endpoint.", 400),
        ("s3:PutObject", "AuthorizationHeaderMalformed", "the region 'us-east-1' is wrong", 400),
        # SNS, for a topic of another region than the client's (docs/parity S3).
        ("sns:Publish", "InvalidParameter", "Invalid parameter: TopicArn", 400),
    ],
)
async def test_what_has_nothing_to_do_with_a_record_gives_none_up(
    operation: str, code: str, message: str, status: int
) -> None:
    broker = fanferro.MemoryBroker()
    client = make_client(broker=broker, large_payloads=fanferro.LargePayloads("payloads", threshold=1_000))
    topic = client.topic("elsewhere")
    outbox = InMemoryOutbox()
    async with client:
        ids = [outbox.add(await topic.prepare({"n": n, "text": "x" * 2_000})) for n in range(4)]
        relay = OutboxRelay(client, outbox, max_attempts=2)
        refusals: list[str] = []
        client.on("outbox.*", lambda event: refusals.append(event.kind))
        with broker.fail(operation, code=code, message=message, status=status):
            for _ in range(6):
                assert await relay.run_once() == 0
            assert (len(outbox.pending), outbox.abandoned) == (4, [])
            assert len(relay.health().refusing) == 1
        while outbox.pending:
            assert await relay.run_once() > 0
        assert sorted(outbox.published) == sorted(ids)
    assert refusals == ["outbox.destination_refused", "outbox.destination_recovered"]


@pytest.mark.parametrize(
    ("operation", "code", "message"),
    [
        ("sns:Publish", "InvalidParameter", "Invalid parameter: Message too long"),
        ("s3:PutObject", "KeyTooLongError", "Your key is too long"),  # the key holds the message's id
    ],
)
async def test_a_record_that_aws_refuses_for_itself_is_still_given_up(operation: str, code: str, message: str) -> None:
    broker = fanferro.MemoryBroker()
    client = make_client(broker=broker, large_payloads=fanferro.LargePayloads("payloads", threshold=1_000))
    topic = client.topic("events")
    outbox = InMemoryOutbox()
    async with client:
        outbox.add(await topic.prepare({"text": "x" * 2_000}))
        relay = OutboxRelay(client, outbox, max_attempts=2)
        with broker.fail(operation, code=code, message=message, status=400):
            for _ in range(3):
                await relay.run_once()
    assert (outbox.pending, len(outbox.abandoned)) == ([], 1)


async def test_a_client_without_a_region_gives_no_record_up(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("AWS_REGION", "AWS_DEFAULT_REGION", "AWS_PROFILE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_CONFIG_FILE", os.devnull)
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    memory = make_client()
    outbox = InMemoryOutbox()
    async with memory:
        for n in range(3):
            outbox.add(await memory.queue("orders").prepare({"n": n}))
    client = fanferro.Client(credentials=fanferro.Credentials("key", "secret"))
    relay = OutboxRelay(client, outbox, max_attempts=2)
    for _ in range(4):
        assert await relay.run_once() == 0
    assert (len(outbox.pending), outbox.abandoned) == (3, [])
    assert "no AWS region configured" in str(relay.health().refusing)


async def test_a_relay_of_a_client_from_before_a_fork_gives_no_record_up() -> None:
    client = make_client()
    outbox = InMemoryOutbox()
    async with client:
        for n in range(3):
            outbox.add(await client.queue("orders").prepare({"n": n}))
        relay = OutboxRelay(client, outbox, max_attempts=2)
        with pytest.MonkeyPatch.context() as patch:
            refused = fanferro.ShutdownError("this fanferro client was created before fork()")
            patch.setattr(client, "publish_prepared_batch", AsyncMock(side_effect=refused))
            for _ in range(4):
                assert await relay.run_once() == 0
        assert (len(outbox.pending), outbox.abandoned) == (3, [])
        assert "before fork()" in str(relay.health().refusing)
        while outbox.pending:
            assert await relay.run_once() > 0


async def test_a_refusing_destination_is_tried_with_one_record_and_looked_past(monkeypatch: pytest.MonkeyPatch) -> None:
    broker = fanferro.MemoryBroker()
    client = make_client(broker=broker)
    refusing, other = client.queue("outbox-refusing"), client.queue("outbox-other")
    outbox = InMemoryOutbox()
    async with client:
        waiting = [outbox.add(await refusing.prepare({"n": n})) for n in range(7)]
        others = [outbox.add(await other.prepare({"n": n})) for n in range(3)]
        relay = OutboxRelay(client, outbox, batch_size=2)
        with broker.fail("sqs:SendMessage", code="AccessDenied", resource="outbox-refusing"):
            for _ in range(8):
                await relay.run_once()
        assert outbox.published == others
        attempts = [record.attempts for record in outbox.pending]
        assert [record.id for record in outbox.pending] == waiting
        assert sum(attempts) == 2 + 7, "the first batch of two, then one record a round"
        for _ in range(6):
            await relay.run_once()
        assert outbox.published == [*others, *waiting]

        # No further than the limit, so that a round never claims a whole backlog.
        monkeypatch.setattr(outbox_module, "_MAX_LOOKED_PAST", 3)
        for n in range(7):
            outbox.add(await refusing.prepare({"n": n}))
        behind = outbox.add(await other.prepare({"n": 0}))
        with broker.fail("sqs:SendMessage", code="AccessDenied", resource="outbox-refusing"):
            for _ in range(8):
                await relay.run_once()
                assert relay._waiting <= 3
        assert behind not in outbox.published


@pytest.mark.parametrize("fifo", [False, True], ids=["standard", "fifo"])
async def test_a_record_refused_for_itself_does_not_hide_that_its_destination_recovered(
    fifo: bool, caplog: pytest.LogCaptureFixture
) -> None:
    # The oldest record is too large: trying the destination with it would never succeed.
    broker = fanferro.MemoryBroker()
    client = make_client(broker=broker)
    queue = client.queue("outbox-recovers.fifo" if fifo else "outbox-recovers")
    outbox = InMemoryOutbox()
    async with client:

        async def add(body: dict[str, object], group: str) -> str:
            prepared = await (queue.prepare(body, group_id=group) if fifo else queue.prepare(body))
            return outbox.add(with_size_limit(prepared, 1024))

        too_large = await add({"blob": "x" * 2000}, "a")
        behind = await add({"n": 0}, "a")
        others = [await add({"n": n}, f"g{n}") for n in range(1, 5)]
        relay = OutboxRelay(client, outbox, batch_size=3, max_attempts=None)
        with broker.fail("sqs:SendMessage", code="AccessDenied"):
            for _ in range(5):
                assert await relay.run_once() == 0
        for _ in range(6):
            await relay.run_once()
        # Behind a failing record of its FIFO group, a record waits.
        assert sorted(outbox.published) == (others if fifo else [behind, *others])
        assert outbox.pending[0].id == too_large
    assert sum("cannot publish to" in r.getMessage() for r in caplog.records) == 1


async def test_the_records_a_destination_refused_for_themselves_take_turns_trying_it() -> None:
    # Each was refused once for what it is, the first still is: tried with that one alone, the
    # destination never seemed to recover.
    broker = fanferro.MemoryBroker()
    client = make_client(broker=broker)
    queue = client.queue("outbox-turns")
    outbox = InMemoryOutbox()
    async with client:
        records = [outbox.add(await queue.prepare({"n": n})) for n in range(3)]
        relay = OutboxRelay(client, outbox, max_attempts=None)
        with broker.fail("sqs:SendMessage", code="InvalidMessageContents", status=400):
            assert await relay.run_once() == 0
        with broker.fail("sqs:SendMessage", code="AccessDenied"):
            for _ in range(3):
                assert await relay.run_once() == 0
        first = outbox._pending[records[0]]
        too_large = dataclasses.replace(first.message, wire=fanferro.WireMessage("x" * 2_000_000))
        outbox._pending[records[0]] = dataclasses.replace(first, message=too_large)
        for _ in range(4):
            await relay.run_once()
        assert sorted(outbox.published) == records[1:]


async def test_an_upload_that_sts_refuses_holds_up_no_small_message(monkeypatch: pytest.MonkeyPatch) -> None:
    # An upload looks its account up with STS first (without LargePayloads.bucket_owner). That
    # refusal was taken for one of the queue.
    client = make_client()
    queue = client.queue("outbox-sts")
    outbox = InMemoryOutbox()
    async with client:
        large, *small = [outbox.add(await queue.prepare({"n": n})) for n in range(3)]
        send = client.publish_prepared_batch
        message = outbox._pending[large].message
        refused = fanferro.AwsError("not authorized to perform sts:GetCallerIdentity")
        refused.kind, refused.service = "access_denied", "sts"

        async def refuse(messages: Sequence[fanferro.PreparedMessage], **_: object) -> fanferro.BatchPublishResult:
            sent = iter((await send([m for m in messages if m is not message])).results)
            return fanferro.BatchPublishResult(
                tuple(
                    fanferro.BatchFailure(i, m, refused) if m is message else next(sent) for i, m in enumerate(messages)
                )
            )

        monkeypatch.setattr(client, "publish_prepared_batch", refuse)
        relay = OutboxRelay(client, outbox, batch_size=1)
        for _ in range(4):
            await relay.run_once()
        assert outbox.published == small
        assert [record.id for record in outbox.pending] == [large]


async def test_records_that_wait_cost_a_store_without_release_no_writes() -> None:
    broker = fanferro.MemoryBroker()
    client = make_client(broker=broker)
    refusing, other = client.queue("outbox-refusing"), client.queue("outbox-other")
    store = _NoRelease()
    store.inner.lease = 0.2
    async with client:
        waiting = [store.inner.add(await refusing.prepare({"n": n})) for n in range(20)]
        behind = store.inner.add(await other.prepare({"n": 0}))
        relay = OutboxRelay(client, store, batch_size=5)
        with broker.fail("sqs:SendMessage", code="AccessDenied", resource="outbox-refusing"):
            for _ in range(8):
                await relay.run_once()
        assert store.inner.published == [behind]
        assert sum(record.attempts for record in store.inner.pending) <= 5 + 7, "only what was tried is counted"

        async def recovered() -> bool:
            await relay.run_once()
            return not store.inner.pending

        await wait_for(recovered, timeout=10)
        assert store.inner.published[0] == behind
        assert sorted(store.inner.published[1:]) == waiting


async def test_a_running_relay_tries_a_refusing_destination_once_per_poll_interval() -> None:
    broker = fanferro.MemoryBroker()
    client = make_client(broker=broker)
    refusing, other = client.queue("outbox-refusing"), client.queue("outbox-other")
    outbox = InMemoryOutbox()
    async with client:
        first = outbox.add(await refusing.prepare({"n": 0}))
        for n in range(20):
            outbox.add(await other.prepare({"n": n}))
        relay = OutboxRelay(client, outbox, batch_size=2, poll_interval=60)
        with broker.fail("sqs:SendMessage", code="AccessDenied", resource="outbox-refusing"):
            task = asyncio.create_task(relay.run())
            await wait_for(lambda: len(outbox.published) == 20, timeout=5)
            assert [(r.id, r.attempts) for r in outbox.pending] == [(first, 1)]
            relay.stop()
            await asyncio.wait_for(task, 5)


def test_the_relay_defaults_are_the_documented_ones() -> None:
    relay = OutboxRelay(fanferro.testing.memory_client(), InMemoryOutbox())
    assert (relay.batch_size, relay.poll_interval, relay.round_timeout, relay.max_attempts) == (50, 1.0, 30.0, 10)
    doc = OutboxRelay.__doc__ or ""
    for documented in ("(default 50)", "(default 1 second)", "(default 30 seconds;", "(default 10;"):
        assert documented in doc
    for guide in ("docs/guides/patterns.md", "python/fanferro/AGENT_GUIDE.md"):
        text = (ROOT / guide).read_text(encoding="utf-8")
        assert "OutboxRelay(max_attempts=10)" in text
        assert "OutboxRelay(round_timeout=30)" in text


def _large_payload_client(broker: fanferro.MemoryBroker) -> fanferro.Client:
    return make_client(broker=broker, large_payloads=fanferro.LargePayloads(bucket="payloads", threshold=2000))


LARGE = "x" * 5000


@pytest.mark.parametrize("name", ["outbox-uploads", "outbox-uploads.fifo"], ids=["standard", "fifo"])
async def test_a_refused_upload_holds_back_no_small_message(name: str) -> None:
    # Only large records need the bucket: small ones to the same queue waited behind them for good.
    broker = fanferro.MemoryBroker()
    client = _large_payload_client(broker)
    outbox = InMemoryOutbox()
    queue = client.queue(name)

    async def add(n: int, text: str) -> str:
        group = f"g{n}" if queue.fifo else None
        return outbox.add(await queue.prepare({"n": n, "text": text}, group_id=group))

    async with client:
        large = [await add(n, LARGE) for n in range(4)]
        small = [await add(n, "") for n in range(4, 9)]
        relay = OutboxRelay(client, outbox, batch_size=2, max_attempts=1)
        with broker.fail("s3:PutObject", code="AccessDenied"):
            for _ in range(12):
                await relay.run_once()
            assert sorted(outbox.published) == small
            assert [record.id for record in outbox.pending] == large
            assert outbox.abandoned == []
        for _ in range(6):
            await relay.run_once()
        assert sorted(outbox.published) == large + small


async def test_a_group_waits_for_its_record_whose_upload_is_refused() -> None:
    broker = fanferro.MemoryBroker()
    client = _large_payload_client(broker)
    outbox = InMemoryOutbox()
    queue = client.queue("outbox-upload-order.fifo")

    async def add(group: str, n: int, text: str = "") -> str:
        body = {"n": n, "text": text}
        return outbox.add(await queue.prepare(body, group_id=group, deduplication_id=f"{group}{n}"))

    async with client:
        a = [await add("a", 0), await add("a", 1, LARGE), await add("a", 2), await add("a", 3, LARGE)]
        b = [await add("b", 0, LARGE), await add("b", 1)]
        c = [await add("c", n) for n in range(3)]
        relay = OutboxRelay(client, outbox, batch_size=3)
        with broker.fail("s3:PutObject", code="AccessDenied"):
            for _ in range(12):
                await relay.run_once()
            assert sorted(outbox.published) == sorted([a[0], *c])
        for _ in range(12):
            await relay.run_once()
        assert outbox.pending == []
        for group in (a, b, c):
            assert [record for record in outbox.published if record in group] == group


async def test_a_group_goes_out_in_order_when_uploads_work_again(monkeypatch: pytest.MonkeyPatch) -> None:
    # What waited for the bucket and the rest of its group were taken for two groups, sent side by side.
    broker = fanferro.MemoryBroker()
    client = _large_payload_client(broker)
    outbox = InMemoryOutbox()
    queue = client.queue("outbox-upload-parts.fifo")
    publish = client.publish_prepared

    async def slow_uploads(message: fanferro.PreparedMessage) -> fanferro.PublishResult:
        await asyncio.sleep(0.1 if len(message.wire.body) > 2000 else 0)
        return await publish(message)

    monkeypatch.setattr(client, "publish_prepared", slow_uploads)
    async with client:
        first = outbox.add(await queue.prepare({"text": LARGE}, group_id="a"))
        group = [outbox.add(await queue.prepare({"text": text}, group_id="b")) for text in (LARGE, "", "")]
        relay = OutboxRelay(client, outbox)
        with broker.fail("s3:PutObject", code="AccessDenied"):
            for _ in range(3):
                await relay.run_once()
        assert outbox.published == []
        for _ in range(3):
            await relay.run_once()
        assert sorted(outbox.published) == [first, *group]
        assert [record for record in outbox.published if record in group] == group


async def test_a_busy_relay_with_a_store_without_release_keeps_trying_a_refusing_destination() -> None:
    # Rounds follow each other while others publish: the tried record was claimed again too early to be
    # tried, and then kept until its lease ran out.
    broker = fanferro.MemoryBroker()
    client = make_client(broker=broker)
    store = _NoRelease()
    outbox = store.inner
    refusing, working = client.queue("outbox-busy-refusing"), client.queue("outbox-busy-working")
    async with client:
        first = outbox.add(await refusing.prepare({"n": 0}))
        outbox.add(await refusing.prepare({"n": 1}))
        message = await working.prepare({"n": 0})
        relay = OutboxRelay(client, store, batch_size=1, poll_interval=0.05)
        loop = asyncio.get_running_loop()
        with broker.fail("sqs:SendMessage", code="AccessDenied", resource="outbox-busy-refusing"):
            task = asyncio.create_task(relay.run())
            until = loop.time() + 0.5
            while loop.time() < until:  # rounds that publish, one right after the other
                outbox.add(message)
                await asyncio.sleep(0.001)
        try:
            await wait_for(lambda: first in outbox.published, timeout=5)
        finally:
            relay.stop()
            await asyncio.wait_for(task, 5)


async def test_records_behind_a_refused_upload_take_no_room_from_others() -> None:
    broker = fanferro.MemoryBroker()
    client = _large_payload_client(broker)
    outbox = InMemoryOutbox()
    fifo, other = client.queue("outbox-room.fifo"), client.queue("outbox-room-other")
    async with client:
        behind = [
            outbox.add(await fifo.prepare({"text": LARGE if n == 0 else "", "n": n}, group_id="g")) for n in range(8)
        ]
        others = [outbox.add(await other.prepare({"n": n})) for n in range(5)]
        relay = OutboxRelay(client, outbox, batch_size=3)
        with broker.fail("s3:PutObject", code="AccessDenied"):
            for _ in range(10):
                await relay.run_once()
            assert outbox.published == others
        for _ in range(10):
            await relay.run_once()
        assert outbox.published == [*others, *behind]


async def test_a_recovered_destination_is_not_tried_with_a_record_behind_a_refused_upload() -> None:
    # Both permissions were lost and one came back: the oldest small record can go nowhere before the
    # large one of its group, so another has to find out.
    broker = fanferro.MemoryBroker()
    client = _large_payload_client(broker)
    outbox = InMemoryOutbox()
    queue = client.queue("outbox-partly-recovered.fifo")
    async with client:
        for text in (LARGE, ""):
            outbox.add(await queue.prepare({"text": text}, group_id="g"))
        free = [outbox.add(await queue.prepare({"n": n}, group_id=f"h{n}")) for n in range(3)]
        relay = OutboxRelay(client, outbox)
        with broker.fail("s3:PutObject", code="AccessDenied"):
            with broker.fail("sqs:SendMessage", code="AccessDenied"):
                for _ in range(3):
                    await relay.run_once()
            for _ in range(4):
                await relay.run_once()
            assert sorted(outbox.published) == free


async def test_records_behind_a_refused_upload_cost_a_store_without_release_no_writes() -> None:
    broker = fanferro.MemoryBroker()
    client = _large_payload_client(broker)
    store = _NoRelease()
    queue = client.queue("outbox-behind.fifo")
    async with client:
        for n in range(20):
            store.inner.add(await queue.prepare({"text": LARGE if n == 0 else "", "n": n}, group_id="g"))
        relay = OutboxRelay(client, store, batch_size=50)
        with broker.fail("s3:PutObject", code="AccessDenied"):
            for _ in range(5):
                await relay.run_once()
    assert [record.attempts for record in store.inner.pending] == [1] + [0] * 19


async def test_each_time_uploads_are_refused_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    broker = fanferro.MemoryBroker()
    client = _large_payload_client(broker)
    outbox = InMemoryOutbox()
    queue = client.queue("outbox-upload-log")
    caplog.set_level(logging.INFO, "fanferro.outbox")
    async with client:
        relay = OutboxRelay(client, outbox)
        for _ in range(2):
            refused = outbox.add(await queue.prepare({"text": LARGE}))
            with broker.fail("s3:PutObject", code="AccessDenied"):
                await relay.run_once()
            await outbox.mark_published([refused])  # by another relay
            outbox.add(await queue.prepare({"text": LARGE}))
            await relay.run_once()
    texts = [record.getMessage() for record in caplog.records if record.name == "fanferro.outbox"]
    assert sum("cannot publish to outbox-upload-log (large payloads)" in text for text in texts) == 2
    assert (
        sum("payloads of an outbox relay for outbox-upload-log (large payloads) again" in text for text in texts) == 2
    )


async def test_a_relay_runs_with_a_mock_for_its_client() -> None:
    relay = OutboxRelay(Mock(), InMemoryOutbox(), poll_interval=0.01)
    run = asyncio.create_task(relay.run())
    await wait_for(lambda: relay.state == "running")
    relay.stop()
    await asyncio.wait_for(run, 5)
