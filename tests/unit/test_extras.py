"""Idempotency, outbox, testing helpers, CLI and package consistency."""

from __future__ import annotations

import ast
import asyncio
import gc
import json
import os
import re
import subprocess
import sys
import warnings
from collections import OrderedDict
from collections.abc import Awaitable, Sequence
from pathlib import Path

import pytest

import fanferro
from fanferro import _core
from fanferro.__main__ import main
from fanferro.consumer import Duplicate, _Postpone
from fanferro.idempotency import Claim, InMemoryIdempotencyStore, idempotent
from fanferro.outbox import InMemoryOutbox, OutboxRecord, OutboxRelay, _together
from fanferro.testing import build_message, drain, wait_for

ROOT = Path(__file__).resolve().parents[2]


async def test_in_memory_idempotency_store() -> None:
    now = [0.0]
    store = InMemoryIdempotencyStore(clock=lambda: now[0])
    assert await store.claim("k", lock_ttl=10) is Claim.ACQUIRED
    assert await store.claim("k", lock_ttl=10) is Claim.IN_PROGRESS
    now[0] = 11
    assert await store.claim("k", lock_ttl=10) is Claim.ACQUIRED, "expired claims can be taken over"
    await store.complete("k", ttl=100)
    assert await store.claim("k", lock_ttl=10) is Claim.COMPLETED
    await store.release("k")
    assert await store.claim("k", lock_ttl=10) is Claim.ACQUIRED
    assert len(store) == 1


async def test_idempotency_middleware() -> None:
    middleware = idempotent()
    message = build_message({"a": 1}, id="same")
    calls: list[str] = []

    async def handler(msg: fanferro.Message[object]) -> None:
        calls.append(msg.id)

    await middleware(message, handler)
    with pytest.raises(Duplicate):
        await middleware(build_message({"a": 1}, id="same"), handler)

    async def failing(msg: fanferro.Message[object]) -> None:
        raise ValueError("boom")

    with pytest.raises(ValueError, match="boom"):
        await middleware(build_message({}, id="other"), failing)
    await middleware(build_message({}, id="other"), handler)
    assert calls == ["same", "other"]


async def test_idempotency_middleware_releases_messages_handed_back() -> None:
    """A handler that settles the message for another attempt must run again on the next delivery."""
    middleware = idempotent()
    handed_back = {
        "retry": lambda msg: msg.retry(delay=0),
        "requeue": lambda msg: msg.requeue(delay=0),
        "release": lambda msg: msg.release(),
        "dead_letter": lambda msg: msg.dead_letter("later"),
    }
    for name, settle in handed_back.items():
        calls: list[str] = []

        async def handler(msg: fanferro.Message[object], settle=settle, calls=calls) -> None:
            calls.append(msg.id)
            if len(calls) == 1:
                await settle(msg)

        await middleware(build_message({}, id=name), handler)
        await middleware(build_message({}, id=name), handler)
        assert calls == [name, name], name

    finished = {"ack": lambda msg: msg.ack(), "discard": lambda msg: msg.discard("irrelevant")}
    for name, settle in finished.items():

        async def settling(msg: fanferro.Message[object], settle=settle) -> None:
            await settle(msg)

        await middleware(build_message({}, id=name), settling)
        with pytest.raises(Duplicate):
            await middleware(build_message({}, id=name), settling)


async def test_in_memory_idempotency_store_forgets_expired_keys() -> None:
    now = [0.0]
    store = InMemoryIdempotencyStore(clock=lambda: now[0])
    for index in range(100):
        await store.claim(f"done-{index}", lock_ttl=10)
        await store.complete(f"done-{index}", ttl=600)
        await store.claim(f"abandoned-{index}", lock_ttl=10)
    now[0] = 300.0
    await store.claim("new", lock_ttl=10)
    assert len(store) == 101, "expired claims are forgotten, completed keys are kept for their ttl"
    now[0] = 700.0
    await store.claim("newer", lock_ttl=10)
    assert len(store) == 1
    assert await store.claim("done-1", lock_ttl=10) is Claim.ACQUIRED


async def test_in_memory_idempotency_store_sweeps_only_expired_keys() -> None:
    """A sweep stops at the first live key instead of scanning every key the store holds."""
    now = [0.0]
    store = InMemoryIdempotencyStore(clock=lambda: now[0], sweep_interval=0, max_entries=None)
    for index in range(1000):
        now[0] = float(index)
        await store.claim(f"k{index}", lock_ttl=10)
        await store.complete(f"k{index}", ttl=5000)
    deadlines_read = 0

    class CountingDict(OrderedDict[str, float]):
        def items(self):  # the sweep reads the oldest entry through items()
            nonlocal deadlines_read
            deadlines_read += 1
            return super().items()

    store._completed = CountingDict(store._completed)
    now[0] = 5600.0  # the first 601 keys (deadlines 5000-5600) have expired
    await store.claim("new", lock_ttl=10)
    assert len(store) == 1000 - 601 + 1
    assert deadlines_read == 602, "each expired key and the first live one, not the 399 others"
    assert await store.claim("k600", lock_ttl=10) is Claim.ACQUIRED
    assert await store.claim("k601", lock_ttl=10) is Claim.COMPLETED


async def test_in_memory_idempotency_store_completed_keys_deduplicate_within_their_ttl() -> None:
    now = [0.0]
    store = InMemoryIdempotencyStore(clock=lambda: now[0], sweep_interval=1)
    await store.claim("done", lock_ttl=10)
    await store.complete("done", ttl=100)
    for step in range(1, 100):
        now[0] = float(step)
        await store.claim(f"other-{step}", lock_ttl=10)
        assert await store.claim("done", lock_ttl=10) is Claim.COMPLETED, step
    now[0] = 100.0
    assert await store.claim("done", lock_ttl=10) is Claim.ACQUIRED
    assert await store.claim("other-95", lock_ttl=10) is Claim.IN_PROGRESS, "claims stay live for their lock_ttl"


async def test_in_memory_idempotency_store_evicts_the_oldest_keys_beyond_max_entries() -> None:
    store = InMemoryIdempotencyStore(max_entries=3)
    for key in ("a", "b", "c"):
        await store.claim(key, lock_ttl=10)
        await store.complete(key, ttl=100)
    await store.claim("d", lock_ttl=10)
    assert len(store) == 3
    assert await store.claim("a", lock_ttl=10) is Claim.ACQUIRED, "the oldest completed key was forgotten"
    assert await store.claim("d", lock_ttl=10) is Claim.IN_PROGRESS, "claims are evicted only after completed keys"
    assert await store.claim("c", lock_ttl=10) is Claim.COMPLETED
    await store.claim("e", lock_ttl=10)
    await store.claim("f", lock_ttl=10)
    assert len(store) == 3
    assert await store.claim("d", lock_ttl=10) is Claim.ACQUIRED, "with only claims left, the oldest claim goes"
    assert len(store) == 3


async def test_in_memory_idempotency_store_forgets_expired_keys_before_live_ones() -> None:
    # Found by tests/unit/test_properties_stores.py: expired claims the last sweep had not reached
    # yet took the place of a live completed key, whose next duplicate then ran the handler again.
    now = [0.0]
    store = InMemoryIdempotencyStore(clock=lambda: now[0], sweep_interval=60, max_entries=3)
    await store.claim("stale-1", lock_ttl=10)
    await store.claim("stale-2", lock_ttl=10)
    await store.claim("done", lock_ttl=10)
    await store.complete("done", ttl=100)
    now[0] = 30.0  # the claims expired; the next sweep is due at 60
    await store.claim("new", lock_ttl=10)
    assert await store.claim("done", lock_ttl=10) is Claim.COMPLETED
    assert len(store) == 2


@pytest.mark.parametrize(("value", "error"), [(0, ValueError), (-1, ValueError), (1.5, TypeError), (True, TypeError)])
def test_in_memory_idempotency_store_validates_max_entries(value: object, error: type[Exception]) -> None:
    with pytest.raises(error, match="max_entries"):
        InMemoryIdempotencyStore(max_entries=value)  # type: ignore[arg-type]


async def test_in_memory_idempotency_store_keeps_one_key_with_max_entries_1() -> None:
    store = InMemoryIdempotencyStore(max_entries=1)
    await store.complete("a", ttl=100)
    assert await store.claim("a", lock_ttl=10) is Claim.COMPLETED
    await store.complete("b", ttl=100)
    assert len(store) == 1
    assert await store.claim("b", lock_ttl=10) is Claim.COMPLETED


async def test_in_memory_idempotency_store_keys_expire_at_their_deadline() -> None:
    now = [0.0]
    store = InMemoryIdempotencyStore(clock=lambda: now[0])
    await store.claim("claimed", lock_ttl=10)
    await store.complete("done", ttl=20)
    now[0] = 10.0
    assert await store.claim("claimed", lock_ttl=10) is Claim.ACQUIRED, "a claim ends at its deadline"
    now[0] = 20.0
    assert await store.claim("done", lock_ttl=10) is Claim.ACQUIRED, "a completion ends at its deadline"


async def test_in_memory_idempotency_store_forgets_expired_keys_every_sweep_interval() -> None:
    now = [0.0]
    store = InMemoryIdempotencyStore(clock=lambda: now[0], sweep_interval=60)
    await store.complete("old", ttl=10)
    now[0] = 30.0
    await store.claim("a", lock_ttl=100)
    assert len(store) == 2, "expired keys are kept until the next sweep"
    now[0] = 60.0
    await store.claim("b", lock_ttl=100)
    assert len(store) == 2, "the sweep at 60 forgot the expired key"
    await store.complete("c", ttl=1)
    now[0] = 100.0
    await store.claim("d", lock_ttl=100)
    assert len(store) == 4, "the next sweep is due a sweep_interval later, at 120"
    now[0] = 120.0
    await store.claim("e", lock_ttl=100)
    assert len(store) == 4


def test_idempotency_defaults_match_the_documentation() -> None:
    middleware = idempotent()
    assert (middleware.ttl, middleware.lock_ttl, middleware.retry_delay) == (7 * 24 * 3600, 15 * 60, 30)
    assert isinstance(middleware.store, InMemoryIdempotencyStore)
    store = InMemoryIdempotencyStore()
    assert (store._sweep_interval, store._max_entries) == (60, 100_000)


async def test_idempotency_stores_may_answer_with_strings() -> None:
    class StringStore:
        answer = "acquired"

        async def claim(self, key: str, *, lock_ttl: float) -> str:
            return self.answer

        async def complete(self, key: str, *, ttl: float) -> None:
            pass

        async def release(self, key: str) -> None:
            pass

    handled: list[str] = []

    async def handler(message: fanferro.Message[object]) -> None:
        handled.append(message.id)

    store = StringStore()
    middleware = idempotent(store)
    await middleware(build_message({}, id="m"), handler)
    assert handled == ["m"]
    store.answer = "completed"
    with pytest.raises(Duplicate):
        await middleware(build_message({}, id="m"), handler)
    store.answer = "in_progress"
    with pytest.raises(_Postpone) as postponed:
        await middleware(build_message({}, id="m"), handler)
    assert postponed.value.delay == 30
    assert handled == ["m"]


async def test_idempotency_keys_hash_only_ids_longer_than_200_characters() -> None:
    store = InMemoryIdempotencyStore()

    async def handler(message: fanferro.Message[object]) -> None:
        pass

    await idempotent(store)(build_message({}, id="x" * 200), handler)
    await idempotent(store)(build_message({}, id="y" * 201), handler)
    kept, hashed = list(store._completed)
    assert kept.endswith(":" + "x" * 200)
    assert re.fullmatch(r".*:sha256:[0-9a-f]{64}", hashed), hashed


async def test_concurrent_claims_retry() -> None:
    middleware = idempotent(retry_delay=7)
    started = asyncio.Event()
    release = asyncio.Event()

    async def slow(msg: fanferro.Message[object]) -> None:
        started.set()
        await release.wait()

    first = asyncio.create_task(middleware(build_message({}, id="x"), slow))
    await started.wait()
    with pytest.raises(_Postpone) as raised:
        await middleware(build_message({}, id="x"), slow)
    assert raised.value.delay == 7, "postponed, not retried: no attempt is used up"
    release.set()
    await first


async def test_idempotency_stores_may_return_strings() -> None:
    """Claims are compared by value: a store reading them back from a database returns strings."""

    class StringStore:
        def __init__(self) -> None:
            self.state: dict[str, str] = {}

        async def claim(self, key: str, *, lock_ttl: float) -> str:
            if key in self.state:
                return self.state[key]
            self.state[key] = "in_progress"
            return "acquired"

        async def complete(self, key: str, *, ttl: float) -> None:
            self.state[key] = "completed"

        async def release(self, key: str) -> None:
            self.state.pop(key, None)

    store = StringStore()
    middleware = idempotent(store)
    calls: list[str] = []

    async def handler(msg: fanferro.Message[object]) -> None:
        calls.append(msg.id)

    await middleware(build_message({}, id="s"), handler)
    with pytest.raises(Duplicate):
        await middleware(build_message({}, id="s"), handler)
    store.state["queue:t"] = "in_progress"
    with pytest.raises(_Postpone):
        await middleware(build_message({}, id="t", queue="queue"), handler)
    assert calls == ["s"]


async def test_idempotency_middleware_survives_a_failed_completion() -> None:
    class FailingStore(InMemoryIdempotencyStore):
        async def complete(self, key: str, *, ttl: float) -> None:
            raise ConnectionError("store unavailable")

    calls: list[str] = []

    async def handler(msg: fanferro.Message[object]) -> None:
        calls.append(msg.id)

    await idempotent(FailingStore())(build_message({}, id="c"), handler)  # does not raise
    assert calls == ["c"]


def test_idempotent_keeps_an_empty_store() -> None:
    store = InMemoryIdempotencyStore()
    assert idempotent(store).store is store, "an empty store has a length of 0, but is the store to use"


async def test_in_memory_outbox() -> None:
    outbox = InMemoryOutbox()
    prepared = fanferro.PreparedMessage(
        destination={"kind": "queue"}, destination_name="q", wire=fanferro.WireMessage("x"), message_id="1"
    )
    first = outbox.add(prepared)
    outbox.add(prepared, record_id="custom")
    claimed = await outbox.claim_batch(10)
    assert [r.id for r in claimed] == [first, "custom"]
    assert await outbox.claim_batch(10) == []
    await outbox.mark_failed(claimed[1], RuntimeError("x"))
    await outbox.mark_published([first])
    assert outbox.published == [first]
    assert [r.attempts for r in outbox.pending] == [1]
    retried = await outbox.claim_batch(10)
    await outbox.mark_abandoned(retried[0], RuntimeError("x"))
    assert outbox.pending == []
    assert [(r.id, r.attempts) for r in outbox.abandoned] == [("custom", 2)]
    assert await outbox.claim_batch(10) == []


async def test_the_outbox_relay_never_gives_up_on_temporary_failures(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    queue = memory_client.queue("outbox-throttled")
    outbox = InMemoryOutbox()
    throttled = fanferro.ThrottledError("Rate exceeded")
    throttled.retryable = True  # as raised by the core

    async def fail(messages: list[fanferro.PreparedMessage], **_: object) -> fanferro.BatchPublishResult:
        return fanferro.BatchPublishResult(
            tuple(fanferro.BatchFailure(i, m, throttled) for i, m in enumerate(messages))
        )

    async with memory_client:
        outbox.add(await queue.prepare({"n": 1}))
        relay = OutboxRelay(memory_client, outbox, max_attempts=2)
        with monkeypatch.context() as patched:
            patched.setattr(memory_client, "publish_prepared_batch", fail)
            for _ in range(4):
                assert await relay.run_once() == 0
        assert outbox.abandoned == []
        assert [r.attempts for r in outbox.pending] == [4]
        assert await relay.run_once() == 1


async def test_the_outbox_relay_counts_only_failures_for_good(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Rounds of throttling (or of waiting behind an earlier record of a FIFO group) are attempts for
    # the store, but must not bring a record closer to being given up.
    queue = memory_client.queue("outbox-later-refused")
    outbox = InMemoryOutbox()
    errors: list[BaseException] = []
    throttled = fanferro.ThrottledError("Rate exceeded")
    throttled.retryable = True

    async def fail(messages: list[fanferro.PreparedMessage], **_: object) -> fanferro.BatchPublishResult:
        error = errors.pop(0)
        return fanferro.BatchPublishResult(tuple(fanferro.BatchFailure(i, m, error) for i, m in enumerate(messages)))

    async with memory_client:
        outbox.add(await queue.prepare({"n": 1}))
        relay = OutboxRelay(memory_client, outbox, max_attempts=3)
        monkeypatch.setattr(memory_client, "publish_prepared_batch", fail)
        errors.extend([throttled] * 5 + [fanferro.ValidationError("refused")] * 3)
        for _ in range(7):
            await relay.run_once()
        assert outbox.abandoned == [], "two failures for good of three"
        await relay.run_once()
        assert [(r.attempts, len(outbox.pending)) for r in outbox.abandoned] == [(8, 0)]


class _FlakyOutbox(InMemoryOutbox):
    """Its ``mark_failed`` raises once (a database blip)."""

    def __init__(self) -> None:
        super().__init__()
        self.blips = 1

    async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None:
        if self.blips:
            self.blips -= 1
            raise ConnectionError("database went away")
        await super().mark_failed(record, error)


async def test_an_outbox_store_error_on_a_failed_record_does_not_end_the_round(memory_client: fanferro.Client) -> None:
    # A mark_failed() that raised ended the round before mark_published: the records already sent
    # stayed claimed (and pending), so they were never relayed again, nor marked.
    outbox = _FlakyOutbox()
    gone = memory_client.queue("outbox-blip-gone")
    worker = memory_client.queue("outbox-blip-worker")
    fifo = memory_client.queue("outbox-blip.fifo")
    async with memory_client:
        lost = outbox.add(await gone.prepare({"n": 0}))
        sent = [outbox.add(await worker.prepare({"n": i})) for i in (1, 2)]
        ordered = outbox.add(await fifo.prepare({"n": 3}, group_id="g"))
        await gone.delete()
        relay = OutboxRelay(memory_client, outbox)
        assert await relay.run_once() == 3
        assert sorted(outbox.published) == sorted([*sent, ordered]), "FIFO groups and batches go out at once"
        assert outbox.claimed == [], "the record whose failure was not recorded is released"
        assert [(r.id, r.attempts) for r in outbox.pending] == [(lost, 0)]
        assert await relay.run_once() == 0
        assert [(r.id, r.attempts) for r in outbox.pending] == [(lost, 1)]
        assert len(await drain(worker)) == 2


async def test_an_outbox_store_error_marking_published_records_publishes_nothing_twice(
    memory_client: fanferro.Client,
) -> None:
    class Store(InMemoryOutbox):
        blips = 1

        async def mark_published(self, ids: Sequence[str]) -> None:
            if self.blips:
                self.blips -= 1
                raise ConnectionError("database went away")
            await super().mark_published(ids)

    outbox = Store()
    worker = memory_client.queue("outbox-mark-blip")
    async with memory_client:
        record = outbox.add(await worker.prepare({"n": 1}))
        relay = OutboxRelay(memory_client, outbox)
        assert await relay.run_once() == 1
        assert outbox.claimed == [record], "not released: the next round would publish it again"
        assert await relay.run_once() == 0
        assert (outbox.published, outbox.pending) == ([record], [])
        assert len(await drain(worker)) == 1


async def test_a_failing_prepared_batch_call_fails_its_records(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-batch-raises")

    async def fail(messages: list[fanferro.PreparedMessage], **_: object) -> fanferro.BatchPublishResult:
        raise fanferro.AccessDeniedError("not allowed")

    async with memory_client:
        outbox.add(await queue.prepare({"n": 1}))
        relay = OutboxRelay(memory_client, outbox)
        with monkeypatch.context() as patched:
            patched.setattr(memory_client, "publish_prepared_batch", fail)
            assert await relay.run_once() == 0
        assert outbox.claimed == []
        assert [r.attempts for r in outbox.pending] == [1]
        assert await relay.run_once() == 1


async def test_a_cancelled_outbox_round_marks_what_it_published(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Cancelling relay.run() at shutdown mid-round left the standard records it had sent unmarked
    # (they were published again) and every claim held (the in-memory store never handed them out).
    outbox = InMemoryOutbox()
    worker = memory_client.queue("outbox-cancel-worker")
    fifo = memory_client.queue("outbox-cancel.fifo")
    sending = asyncio.Event()

    async def hang(prepared: fanferro.PreparedMessage) -> fanferro.PublishResult:
        sending.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    async with memory_client:
        sent = [outbox.add(await worker.prepare({"n": i})) for i in range(2)]
        held = [outbox.add(await fifo.prepare({"n": i}, group_id="g")) for i in range(2)]
        relay = OutboxRelay(memory_client, outbox)
        with monkeypatch.context() as patched:
            patched.setattr(memory_client, "publish_prepared", hang)
            task = asyncio.create_task(relay.run())
            await asyncio.wait_for(sending.wait(), 5)
            # The standard records' batch goes out alongside the FIFO group.
            await wait_for(lambda: len(outbox.published) == 2)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert outbox.published == sent
        assert outbox.claimed == []
        assert [(r.id, r.attempts) for r in outbox.pending] == [(i, 0) for i in held]
        assert await relay.run_once() == 2
        assert outbox.published == [*sent, *held]
        assert len(await drain(worker)) == 2


async def test_an_outbox_round_falls_back_to_mark_failed_without_release(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Store:
        """An in-memory store without the optional ``release``."""

        def __init__(self, inner: InMemoryOutbox) -> None:
            self.inner = inner
            self.claim_batch = inner.claim_batch
            self.mark_published = inner.mark_published
            self.mark_failed = inner.mark_failed
            self.mark_abandoned = inner.mark_abandoned

    outbox = InMemoryOutbox()
    fifo = memory_client.queue("outbox-norelease.fifo")

    async def boom(prepared: fanferro.PreparedMessage) -> fanferro.PublishResult:
        raise KeyboardInterrupt

    async with memory_client:
        outbox.add(await fifo.prepare({"n": 1}, group_id="g"))
        relay = OutboxRelay(memory_client, Store(outbox), max_attempts=1)
        with monkeypatch.context() as patched:
            patched.setattr(memory_client, "publish_prepared", boom)
            with pytest.raises(KeyboardInterrupt):
                await relay.run_once()
        assert outbox.claimed == []
        assert outbox.abandoned == [], "a record not attempted does not count towards giving up"
        assert [r.attempts for r in outbox.pending] == [1]


async def test_in_memory_outbox_claims_fifo_groups_exclusively(memory_client: fanferro.Client) -> None:
    outbox = InMemoryOutbox()
    fifo = memory_client.queue("outbox-groups.fifo")
    standard = memory_client.queue("outbox-groups")
    a1, b1, s1, a2, b2 = [
        outbox.add(await fifo.prepare({"n": 1}, group_id="a")),
        outbox.add(await fifo.prepare({"n": 1}, group_id="b")),
        outbox.add(await standard.prepare({"n": 1}, group_id="a")),
        outbox.add(await fifo.prepare({"n": 2}, group_id="a")),
        outbox.add(await fifo.prepare({"n": 2}, group_id="b")),
    ]
    first = await outbox.claim_batch(1)
    assert [r.id for r in first] == [a1]
    assert first[0].message.fifo_group == "queue:outbox-groups.fifo:a"
    second = await outbox.claim_batch(10)
    assert [r.id for r in second] == [b1, s1, b2], "group a is claimed by the first relay"
    assert await outbox.claim_batch(10) == []
    await outbox.mark_published([a1])
    assert [r.id for r in await outbox.claim_batch(10)] == [a2]


async def test_several_outbox_relays_keep_each_fifo_group_in_order(memory_client: fanferro.Client) -> None:
    # With claims that skipped only claimed rows, a second relay sent the later records of a group
    # while the first still sent the earlier ones: one group of six arrived as [1, 4, 2, 5, 3, 6].
    outbox = InMemoryOutbox()
    fifo = memory_client.queue("outbox-relays.fifo")
    async with memory_client:
        for n in range(6):
            for group in ("a", "b", "c"):
                outbox.add(await fifo.prepare({"group": group, "n": n}, group_id=group))
        relays = [OutboxRelay(memory_client, outbox, batch_size=3) for _ in range(3)]

        async def drive(relay: OutboxRelay) -> None:
            # Until the outbox is empty, not a number of rounds: while one relay holds the claims
            # of every group and awaits its publish, the others find nothing to claim, and a
            # budget of rounds ran out before the publish came back (#235).
            deadline = asyncio.get_running_loop().time() + 10
            while outbox.pending and asyncio.get_running_loop().time() < deadline:
                if not await relay.run_once():
                    await asyncio.sleep(0.001)

        await asyncio.gather(*(drive(relay) for relay in relays))
        assert outbox.pending == []
        received = [message.json() for message in await drain(fifo)]
    for group in ("a", "b", "c"):
        assert [body["n"] for body in received if body["group"] == group] == list(range(6))


class _Overlap:
    """Counts calls in progress at once (the highest count in ``peak``)."""

    def __init__(self) -> None:
        self.running = 0
        self.peak = 0

    async def around[T](self, call: Awaitable[T]) -> T:
        self.running += 1
        self.peak = max(self.peak, self.running)
        try:
            await asyncio.sleep(0.05)
            return await call
        finally:
            self.running -= 1


async def test_an_outbox_round_that_stops_early_leaves_no_coroutine_unawaited() -> None:
    # Found by tests/unit/test_properties_stores.py: when one part of a round raised (an exception
    # the round does not catch, such as KeyboardInterrupt) before the others had started, their
    # coroutines were never awaited, and Python warned so as it collected them.
    started: list[str] = []

    async def fails() -> None:
        raise RuntimeError("the store went away")

    async def publishes() -> None:
        started.append("publishes")

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        with pytest.raises(RuntimeError, match="store went away"):
            await _together([fails(), publishes()], set())
        gc.collect()
    assert started == []


async def test_an_outbox_round_publishes_fifo_groups_at_once(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # FIFO records went out one at a time across every group: a round cost a round trip per record.
    outbox = InMemoryOutbox()
    fifo = memory_client.queue("outbox-lanes.fifo")
    overlap = _Overlap()
    publish = memory_client.publish_prepared
    poisoned: set[str] = set()

    async def slow(prepared: fanferro.PreparedMessage) -> fanferro.PublishResult:
        if prepared.message_id in poisoned:
            raise fanferro.ValidationError("refused")
        return await overlap.around(publish(prepared))

    async with memory_client:
        records: dict[str, list[str]] = {}
        for n in range(3):
            for group in ("a", "b", "c", "d"):
                prepared = await fifo.prepare({"group": group, "n": n}, group_id=group)
                records.setdefault(group, []).append(outbox.add(prepared, record_id=prepared.message_id))
        poisoned.add(records["c"][1])
        relay = OutboxRelay(memory_client, outbox)
        monkeypatch.setattr(memory_client, "publish_prepared", slow)
        assert await relay.run_once() == 10
        assert overlap.peak == 4, "the groups were not published at once"
        assert [r.id for r in outbox.pending] == records["c"][1:], "the failure held back only its own group"
        assert [r.attempts for r in outbox.pending] == [1, 1]
        received = [message.json() for message in await drain(fifo)]
    for group in ("a", "b", "d"):
        assert [body["n"] for body in received if body["group"] == group] == [0, 1, 2]
    assert [body["n"] for body in received if body["group"] == "c"] == [0]


async def test_prepared_batches_send_their_destinations_at_once(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    overlap = _Overlap()
    transport_for = memory_client._transport_for_destination

    async def slow(prepared: fanferro.PreparedMessage) -> object:
        return await overlap.around(transport_for(prepared))

    queues = [memory_client.queue(f"prepared-lanes-{i}") for i in range(3)]
    async with memory_client:
        messages = [await queues[n % 3].prepare({"n": n}) for n in range(9)]
        monkeypatch.setattr(memory_client, "_transport_for_destination", slow)
        batch = await memory_client.publish_prepared_batch(messages, raise_on_failure=True)
        assert overlap.peak == 3
        assert [result.message_id for result in batch.successful] == [m.message_id for m in messages]
        for queue in queues:
            assert len(await drain(queue)) == 3


async def test_prepared_batches_report_events(memory_client: fanferro.Client) -> None:
    # Records for standard destinations went out with publish_prepared_batch, which emitted no
    # events: a relay failing against a missing queue showed nothing.
    events: list[fanferro.Event] = []
    memory_client.events.subscribe("publish.*", events.append)
    gone = memory_client.queue("prepared-batch-gone")
    worker = memory_client.queue("prepared-batch-worker")
    async with memory_client:
        messages = [await gone.prepare({"n": 0}), await worker.prepare({"n": 1}), await worker.prepare({"n": 2})]
        await gone.delete()
        events.clear()
        batch = await memory_client.publish_prepared_batch(messages)
        await wait_for(lambda: len(events) >= 2)
    assert [result.__class__.__name__ for result in batch.results] == ["BatchFailure", "PublishResult", "PublishResult"]
    failed = [e for e in events if e.kind is fanferro.EventKind.PUBLISH_FAILED]
    succeeded = [e for e in events if e.kind is fanferro.EventKind.PUBLISH_SUCCEEDED]
    assert [(e.fields["destination"], e.fields["message_id"]) for e in failed] == [
        ("prepared-batch-gone", messages[0].message_id)
    ]
    assert failed[0].error is not None
    assert [(e.fields["destination"], e.fields["count"]) for e in succeeded] == [("prepared-batch-worker", 2)]


def test_cli(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["version"]) == 0
    assert capsys.readouterr().out.strip() == fanferro.__version__
    main(["events"])
    assert "message.acked" in capsys.readouterr().out
    main(["attributes"])
    assert "fanferro.claim-check" in capsys.readouterr().out
    main(["guide"])
    assert "fanferro" in capsys.readouterr().out
    main(["guide", "patterns"])
    assert "class MyPostgresOutbox" in capsys.readouterr().out
    with pytest.raises(SystemExit):
        main(["guide", "no-such-topic"])
    assert "patterns" in capsys.readouterr().err  # quoted in some versions of Python
    main([])
    assert "usage" in capsys.readouterr().out


def test_printed_guides_link_to_pages_that_are_not_installed(capsys: pytest.CaptureFixture[str]) -> None:
    pages = f"https://github.com/kalaspuff/fanferro/blob/v{fanferro.__version__}"
    main(["guide", "consuming"])
    printed = capsys.readouterr().out
    assert f"]({pages}/docs/reference/life-cycle.md)" in printed
    assert "](failure-handling.md" in printed  # fanferro guide failure-handling
    main(["guide", "getting-started"])
    printed += capsys.readouterr().out
    assert f"]({pages}/examples/README.md)" in printed
    assert "](../" not in printed


@pytest.mark.parametrize("arguments", [["guide"], ["guide", "deployment"]], ids=" ".join)
def test_guides_are_written_as_utf_8_where_the_locale_has_no_arrows(arguments: list[str]) -> None:
    # As on Windows, whose code page a pipe or a file gets: it raised UnicodeEncodeError.
    result = subprocess.run(
        [sys.executable, "-m", "fanferro", *arguments],
        env={**os.environ, "PYTHONIOENCODING": "cp1252"},
        capture_output=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    assert "→" in result.stdout.decode("utf-8")


def test_cli_escapes_what_messages_hold(capsys: pytest.CaptureFixture[str]) -> None:
    # The body and fanferro.dead-letter are the sender's to write: escape sequences in them
    # retitled, cleared or recoloured the terminal of whoever ran `fanferro dlq peek`.
    from fanferro.__main__ import _print_peeked

    forged = "x\x1b]0;PWNED\x07\x1b[2J\u009b31m\nfake line"
    info = {"reason": forged, "error_type": "ValueError", "error_message": forged, "source": forged}
    peeked = fanferro.PeekedMessage(
        sqs_message_id="s-1",
        body=forged,
        raw_attributes={"fanferro.dead-letter": fanferro.AttributeValue.string(json.dumps(info))},
        receive_count=1,
        sent_at=None,
        first_received_at=None,
        group_id=forged,
        deduplication_id=None,
        sequence_number=None,
        trace_header=None,
        dead_letter_source_arn=None,
        source=forged,
    )
    _print_peeked(peeked)
    lines = capsys.readouterr().out.splitlines()
    assert all(line.isprintable() for line in lines), lines
    assert "  body:          x\\x1b]0;PWNED\\x07\\x1b[2J\\x9b31m\\nfake line" in lines


def test_public_api_is_exported() -> None:
    for name in fanferro.__all__:
        assert hasattr(fanferro, name), name
    assert sorted(fanferro.__all__) == fanferro.__all__


def test_stub_matches_native_module() -> None:
    tree = ast.parse((ROOT / "python" / "fanferro" / "_core.pyi").read_text(encoding="utf-8"))
    stub_names = {node.name for node in tree.body if isinstance(node, ast.ClassDef | ast.FunctionDef)} | {
        node.target.id for node in tree.body if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)
    }
    stub_names -= {"AttributeInput", "HeaderValue"}
    runtime_names = {name for name in dir(_core) if not name.startswith("__") or name == "__version__"}
    assert stub_names == runtime_names


def test_version_consistency() -> None:
    cargo = (ROOT / "Cargo.toml").read_text(encoding="utf-8")
    version = re.search(r'^version = "([^"]+)"', cargo, re.MULTILINE)
    assert version is not None
    assert fanferro.__version__ == version.group(1)
