"""OutboxRelay: which failures count towards giving a record up, how run() paces rounds, its defaults."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from pathlib import Path

import pytest

import fanferro
from fanferro import outbox as outbox_module
from fanferro.outbox import InMemoryOutbox, OutboxRecord, OutboxRelay
from fanferro.testing import wait_for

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


def test_the_relay_defaults_are_the_documented_ones() -> None:
    relay = OutboxRelay(fanferro.testing.memory_client(), InMemoryOutbox())
    assert (relay.batch_size, relay.poll_interval, relay.max_attempts) == (50, 1.0, 10)
    doc = OutboxRelay.__doc__ or ""
    for documented in ("(default 50)", "(default 1 second)", "(default 10;"):
        assert documented in doc
    for guide in ("docs/guides/patterns.md", "python/fanferro/AGENT_GUIDE.md"):
        assert "OutboxRelay(max_attempts=10)" in (ROOT / guide).read_text(encoding="utf-8")
