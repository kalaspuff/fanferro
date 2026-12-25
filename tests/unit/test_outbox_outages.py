"""OutboxRelay when AWS or the store does not answer: rounds end in time, and pauses grow while nothing works."""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import logging
import math
import random
import selectors
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Coroutine, Sequence
from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import pytest

import fanferro
from fanferro import outbox as outbox_module
from fanferro.messages import BatchFailure
from fanferro.outbox import InMemoryOutbox, OutboxRecord, OutboxRelay
from fanferro.testing import drain, memory_client, wait_for


class _Hanging:
    """Publishes of a client that AWS leaves without an answer, to destinations whose name starts so."""

    def __init__(self, client: fanferro.Client, *prefixes: str) -> None:
        self.prefixes = prefixes
        self.hung = 0
        self._publish = client.publish_prepared
        self._publish_batch = client.publish_prepared_batch

    async def _hang(self, message: fanferro.PreparedMessage) -> None:
        if message.destination_name.startswith(self.prefixes):
            self.hung += 1
            await asyncio.sleep(3600)

    async def publish(self, message: fanferro.PreparedMessage) -> fanferro.PublishResult:
        await self._hang(message)
        return await self._publish(message)

    async def publish_batch(self, messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
        batch = await self._publish_batch([m for m in messages if not m.destination_name.startswith(self.prefixes)])
        for message in messages:
            await self._hang(message)
        return batch


def _hang(monkeypatch: pytest.MonkeyPatch, client: fanferro.Client, *prefixes: str) -> _Hanging:
    hanging = _Hanging(client, *prefixes)
    monkeypatch.setattr(client, "publish_prepared", hanging.publish)
    monkeypatch.setattr(client, "publish_prepared_batch", hanging.publish_batch)
    return hanging


class _Clock(selectors.SelectSelector):
    """The time of an event loop that never waits: it is as late as what the loop waits for.

    With ``step``, it goes on in steps of that many seconds, as Python's clock does on Windows before 3.13.
    """

    def __init__(self, step: float = 0.0) -> None:
        super().__init__()
        self.step = step
        self.now = 1000.0

    def monotonic(self) -> float:
        return self.now // self.step * self.step if self.step else self.now

    def select(self, timeout: float | None = None) -> list[tuple[selectors.SelectorKey, int]]:
        assert timeout is not None, "nothing left to wait for"
        if timeout > 0:
            self.now += max(timeout, 1e-6)
            if self.step:
                self.now = (self.now // self.step + 1) * self.step
        return []

    def run[T](self, coroutine: Coroutine[Any, Any, T]) -> T:
        def loop() -> asyncio.AbstractEventLoop:
            loop = asyncio.SelectorEventLoop(self)
            loop.time = self.monotonic  # type: ignore[method-assign]
            return loop

        with asyncio.Runner(loop_factory=loop) as runner:
            return runner.run(coroutine)


def _on_a_clock[T](
    monkeypatch: pytest.MonkeyPatch,
    answer: Callable[[Sequence[fanferro.PreparedMessage]], Awaitable[None]],
    main: Callable[[fanferro.Client], Coroutine[Any, Any, T]],
    clock: _Clock,
) -> T:
    """Runs ``main`` on ``clock``, with a client whose messages go out once ``answer`` returns."""
    monkeypatch.setattr(outbox_module, "time", SimpleNamespace(monotonic=clock.monotonic))

    async def batch(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
        await answer(messages)
        await asyncio.sleep(0.001)
        return fanferro.BatchPublishResult(tuple(fanferro.PublishResult(m.message_id, "", "") for m in messages))

    async def one(message: fanferro.PreparedMessage) -> Any:
        return (await batch([message])).results[0]

    client: Any = SimpleNamespace(publish_prepared=one, publish_prepared_batch=batch)
    return clock.run(main(client))


def _prepared(*names: str) -> dict[str, fanferro.PreparedMessage]:
    """A message to each queue, as a template (FIFO ones in group "g")."""

    async def prepare() -> dict[str, fanferro.PreparedMessage]:
        async with memory_client() as client:
            return {
                name: await client.queue(name).prepare({}, group_id="g" if name.endswith(".fifo") else None)
                for name in dict.fromkeys(names)
            }

    return asyncio.run(prepare())


@pytest.mark.parametrize("others", [False, True], ids=["alone", "beside-one-that-works"])
async def test_a_try_that_hangs_is_followed_by_a_long_pause_only_for_the_sake_of_others(
    others: bool, memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The network went away in the middle of a round: what waits goes out soon after it is back, not three rounds
    later, unless another destination still works after the try."""
    outbox = InMemoryOutbox()
    dead, works = memory_client.queue("outbox-hanging"), memory_client.queue("outbox-working")
    tries: list[float] = []
    async with memory_client:
        publish = memory_client.publish_prepared_batch

        async def batch(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
            if messages[0].destination_name == "outbox-hanging":
                tries.append(time.monotonic())
                await asyncio.Event().wait()
            return await publish(messages)

        monkeypatch.setattr(memory_client, "publish_prepared_batch", batch)
        outbox.add(await dead.prepare({"n": 0}))
        outbox.add(await works.prepare({"n": 0}))
        relay = OutboxRelay(memory_client, outbox, round_timeout=0.8, poll_interval=0.05)
        async with _running(relay), asyncio.timeout(15):
            while len(tries) < 2:
                if others:
                    outbox.add(await works.prepare({"n": 0}))
                await asyncio.sleep(0.05)
        (trouble,) = relay._troubles.values()
        assert trouble.failure
        assert (trouble.failure.category, trouble.failure.retryable) == ("timeout", True)
    pause = tries[1] - tries[0] - 0.8
    assert pause >= 1.5 if others else pause < 1.2


@pytest.mark.parametrize("name", ["outbox-hanging", "outbox-hanging.fifo"])
async def test_a_round_ends_when_aws_does_not_answer(
    name: str, memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = InMemoryOutbox()
    queue = memory_client.queue(name)
    async with memory_client:
        group = "g" if name.endswith(".fifo") else None
        for n in range(3):
            outbox.add(await queue.prepare({"n": n}, group_id=group))
        relay = OutboxRelay(memory_client, outbox, round_timeout=0.5)
        with monkeypatch.context() as patched:
            hanging = _hang(patched, memory_client, "outbox-hanging")
            async with asyncio.timeout(5):
                assert await relay.run_once() == 0
        assert hanging.hung
        assert outbox.claimed == []  # free for the next round, of any relay
        assert [record.attempts for record in outbox.pending] == [0, 0, 0]
        relay.round_timeout = 30
        assert [await relay.run_once() for _ in range(3)] == [1, 2, 0]  # careful at first
        assert [m.json()["n"] for m in await drain(queue)] == [0, 1, 2]


async def test_a_round_publishes_nothing_once_its_claims_have_ended(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Eight FIFO groups are sent at once. When each waits for AWS, a round of 40 went on long after its lease,
    # with records that another relay had claimed and published meanwhile.
    outbox = InMemoryOutbox(lease=0.6)
    queue = memory_client.queue("outbox-slow-groups.fifo")
    late: list[bool] = []

    async def slow(message: fanferro.PreparedMessage) -> fanferro.PublishResult:
        late.append(not outbox.claimed)
        await asyncio.sleep(0.25)
        raise fanferro.ThrottledError("no answer")

    async with memory_client:
        for n in range(40):
            outbox.add(await queue.prepare({"n": n}, group_id=f"g-{n}"))
        monkeypatch.setattr(memory_client, "publish_prepared", slow)
        async with asyncio.timeout(10):
            await OutboxRelay(memory_client, outbox, round_timeout=0.3).run_once()
    assert len(late) >= 8
    assert not any(late)


async def test_what_was_published_is_marked_when_another_destination_hangs(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Else every round publishes it again, for as long as the other one hangs.
    outbox = InMemoryOutbox()
    healthy, dead = memory_client.queue("outbox-answers"), memory_client.queue("outbox-dead")
    async with memory_client:
        for n in range(12):
            outbox.add(await healthy.prepare({"n": n}))
            outbox.add(await dead.prepare({"n": n}))
        relay = OutboxRelay(memory_client, outbox, round_timeout=1)
        with monkeypatch.context() as patched:
            _hang(patched, memory_client, "outbox-dead")
            async with asyncio.timeout(5):
                assert await relay.run_once() == 12
                assert await relay.run_once() == 0
        assert sorted(m.json()["n"] for m in await drain(healthy)) == list(range(12))
        assert {r.message.destination_name for r in outbox.pending} == {"outbox-dead"}


async def test_what_was_published_is_marked_when_another_batch_hangs(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-half")
    async with memory_client:
        records = [outbox.add(await queue.prepare({"n": n})) for n in range(30)]
        publish = memory_client.publish_prepared_batch

        async def half(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
            if json.loads(messages[0].wire.body)["n"] == 10:
                await asyncio.sleep(3600)
            return await publish(messages)

        monkeypatch.setattr(memory_client, "publish_prepared_batch", half)
        assert await OutboxRelay(memory_client, outbox, round_timeout=1).run_once() == 20
    assert [record.id for record in outbox.pending] == records[10:20]


class _HangingStore(InMemoryOutbox):
    """Never answers ``claim_batch`` while ``hangs`` is set, like a database behind a dead connection."""

    hangs = True
    claims = 0

    async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
        self.claims += 1
        if self.hangs:
            await asyncio.sleep(3600)
        return await super().claim_batch(limit)


async def test_a_relay_goes_on_when_its_store_did_not_answer(
    memory_client: fanferro.Client, caplog: pytest.LogCaptureFixture
) -> None:
    store = _HangingStore()
    queue = memory_client.queue("outbox-dead-store")
    async with memory_client:
        store.add(await queue.prepare({"n": 0}))
        relay = OutboxRelay(memory_client, store, poll_interval=0.01, round_timeout=0.05)
        with caplog.at_level(logging.ERROR, "fanferro.outbox"):
            running = asyncio.create_task(relay.run())
            await wait_for(lambda: store.claims >= 2, timeout=5)
            store.hangs = False
            await wait_for(lambda: len(store.published) == 1, timeout=5)
        relay.stop()
        await running
    assert "round_timeout" in str(caplog.records[0].exc_info)


async def _rounds(relay: OutboxRelay, store: InMemoryOutbox, seconds: float) -> int:
    """How many rounds a running relay begins in ``seconds``."""
    rounds = 0
    claim = store.claim_batch

    async def counted(limit: int) -> Sequence[OutboxRecord]:
        nonlocal rounds
        rounds += 1
        return await claim(limit)

    store.claim_batch = counted  # type: ignore[method-assign]
    running = asyncio.create_task(relay.run())
    await asyncio.sleep(seconds)
    relay.stop()
    await running
    return rounds


@pytest.mark.parametrize("outage", ["aws", "store"])
async def test_a_long_outage_is_asked_after_less_and_less(
    outage: str, memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Each round of an outage claims a batch, sends it, and writes and logs every failed attempt.
    monkeypatch.setattr(outbox_module, "_LONGEST_PAUSE", 5.0, raising=False)
    store = InMemoryOutbox()
    queue = memory_client.queue("outbox-outage")
    sends = 0
    async with memory_client:
        store.add(await queue.prepare({"n": 0}))
        if outage == "store":

            async def fail(limit: int) -> Sequence[OutboxRecord]:
                raise ConnectionError("the database is down")

            store.claim_batch = fail  # type: ignore[method-assign]
        else:
            unavailable = fanferro.ThrottledError("Rate exceeded")
            unavailable.retryable = True  # as raised by the core

            async def refuse(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
                nonlocal sends
                sends += 1
                raise unavailable

            monkeypatch.setattr(memory_client, "publish_prepared_batch", refuse)
        rounds = await _rounds(OutboxRelay(memory_client, store, poll_interval=0.01), store, 1.0)
    assert 3 <= (sends or rounds) <= 8  # pauses of 10, 20, 40, 80, 160, 320 and 640 ms, rather than a hundred of 10 ms


async def test_a_dead_destination_takes_no_turns_from_others(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Its older records fill every slot of the round: the others would never go out.
    outbox = InMemoryOutbox()
    queues = [memory_client.queue(f"outbox-{name}") for name in ("dead", "dead.fifo", "alive", "alive.fifo")]
    async with memory_client:
        for queue in queues:
            for n in range(90 if "dead" in queue.name else 1):
                group = f"g-{n}" if queue.name.endswith(".fifo") else None
                outbox.add(await queue.prepare({"n": n}, group_id=group))
        relay = OutboxRelay(memory_client, outbox, batch_size=200, round_timeout=1)
        _hang(monkeypatch, memory_client, "outbox-dead")
        assert await relay.run_once() == 2
    assert {record.message.destination_name for record in outbox.pending} == {"outbox-dead", "outbox-dead.fifo"}


async def test_a_published_record_ends_the_long_pauses(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    pauses: list[float] = []
    outcomes = iter([-1, 0, 0, -1, 5, 0, -1, -1, None])  # -1: the store fails; 0: nothing to do; None: stop
    relay = OutboxRelay(memory_client, InMemoryOutbox(), poll_interval=1)

    async def run_once() -> int:
        outcome = next(outcomes)
        if outcome is None:
            relay.stop()
        if outcome == -1:
            raise ConnectionError("the database is down")
        return outcome or 0

    async def wait_for_stop(waiter: Coroutine[Any, Any, bool], timeout: float) -> None:
        waiter.close()
        pauses.append(timeout)

    monkeypatch.setattr(relay, "run_once", run_once)
    monkeypatch.setattr(asyncio, "wait_for", wait_for_stop)
    await relay.run()
    # A round that publishes is followed by the next at once.
    assert pauses == [1, 1, 1, 1, 1, 1, 2, 1]


async def test_the_pauses_of_an_outage_have_a_limit(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    for poll_interval, expected in (
        (1, [1, 2, 4, 8, 10, 10]),
        (60, [60] * 6),
        (0, [0, 0.1, 0.2, 0.4, 0.8, 1.6]),
    ):
        pauses: list[float] = []
        relay = OutboxRelay(memory_client, InMemoryOutbox(), poll_interval=poll_interval)

        async def fail() -> int:
            raise ConnectionError("the database is down")

        async def wait_for_stop(
            waiter: Coroutine[Any, Any, bool],
            timeout: float,
            pauses: list[float] = pauses,
            relay: OutboxRelay = relay,
        ) -> None:
            waiter.close()
            pauses.append(timeout)
            if len(pauses) == 6:
                relay.stop()

        with monkeypatch.context() as patched:
            patched.setattr(relay, "run_once", fail)
            patched.setattr(asyncio, "wait_for", wait_for_stop)
            await relay.run()
        assert pauses == expected


@contextlib.asynccontextmanager
async def _running(relay: OutboxRelay) -> AsyncGenerator[None]:
    task = asyncio.create_task(relay.run())
    try:
        yield
    finally:
        relay.stop()
        await task


async def test_a_destination_in_trouble_makes_no_pause_longer(memory_client: fanferro.Client) -> None:
    # What comes in for the others must not wait longer for that.
    outbox = InMemoryOutbox()
    refusing, other = memory_client.queue("outbox-refusing"), memory_client.queue("outbox-prompt")
    assert memory_client.broker is not None
    async with memory_client:
        outbox.add(await refusing.prepare({"n": 0}))
        relay = OutboxRelay(memory_client, outbox, poll_interval=0.05)
        with memory_client.broker.fail("sqs:SendMessage", code="AccessDenied", status=403, resource=refusing.name):
            async with _running(relay):
                await wait_for(lambda: any(trouble.wait >= 0.8 for trouble in relay._troubles.values()))
                record = outbox.add(await other.prepare({"n": 1}))
                await wait_for(lambda: record in outbox.published, timeout=0.6)


async def test_a_long_outage_with_many_records_does_not_keep_the_store_busy(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-everything")
    claims: list[int] = []
    claim = outbox.claim_batch

    async def counted(limit: int) -> Sequence[OutboxRecord]:
        records = await claim(limit)
        claims.append(len(records))
        return records

    monkeypatch.setattr(outbox, "claim_batch", counted)
    assert memory_client.broker is not None
    async with memory_client:
        for n in range(200):
            outbox.add(await queue.prepare({"n": n}))
        relay = OutboxRelay(memory_client, outbox, batch_size=10, poll_interval=0.05)
        with memory_client.broker.fail("sqs:SendMessage", code="ThrottlingException", status=400):
            async with _running(relay):
                await wait_for(lambda: 200 in claims, timeout=10)  # it has looked at all of them
                claims.clear()
                began = time.monotonic()
                await asyncio.sleep(2)
                # As many a second as a batch in each poll_interval, and some for the tries; it was 40 times all.
                assert sum(claims) < (time.monotonic() - began) * (10 / 0.05) + 10 * 200
        async with _running(relay):
            await wait_for(lambda: not outbox.pending, timeout=5)


async def test_records_behind_a_long_backlog_of_a_destination_in_trouble_go_out_soon(
    memory_client: fanferro.Client,
) -> None:
    # The relay looks a batch further each round, and must not rest before it has seen them.
    outbox = InMemoryOutbox()
    refusing, works = memory_client.queue("outbox-backlog"), memory_client.queue("outbox-works")
    gone = memory_client.queue("outbox-gone")
    assert memory_client.broker is not None
    async with memory_client:
        for n in range(200):
            outbox.add(await refusing.prepare({"n": n}))
        last = outbox.add(await works.prepare({"n": 0}))
        relay = OutboxRelay(memory_client, outbox, batch_size=10, poll_interval=0.05)
        with memory_client.broker.fail("sqs:SendMessage", code="AccessDenied", status=403, resource=refusing.name):
            async with _running(relay):
                await wait_for(lambda: last in outbox.published, timeout=4)  # it took 10 s
                # A destination whose records another relay published does not end the rest.
                relay._troubles[(await gone.resolve()).url] = outbox_module._Trouble("outbox-gone", time.monotonic())
                await wait_for(lambda: relay._idle() > 0.5, timeout=15)


async def test_marks_that_failed_are_made_again_soon_however_many_records_wait(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = InMemoryOutbox()
    mark = outbox.mark_published
    marks: list[str] = []

    async def fails_once(ids: Sequence[str]) -> None:
        marks.extend(ids)
        if len(marks) == 1:
            raise OSError("connection lost")
        await mark(ids)

    monkeypatch.setattr(outbox, "mark_published", fails_once)
    async with memory_client:
        record = outbox.add(await memory_client.queue("outbox-marks").prepare({"n": 0}))
        relay = OutboxRelay(memory_client, outbox, poll_interval=0.05)
        monkeypatch.setattr(relay, "_idle", lambda: 10.0)
        async with _running(relay):
            await wait_for(lambda: outbox.published == [record], timeout=3)


@pytest.mark.parametrize(("lease", "warned"), [(20, True), (30, True), (60, False)])
async def test_a_round_timeout_longer_than_the_lease_is_warned_about(
    lease: float, warned: bool, memory_client: fanferro.Client
) -> None:
    warnings: list[str] = []
    memory_client.on("config.warning", lambda event: warnings.append(event.message))
    relay = OutboxRelay(memory_client, InMemoryOutbox(lease=lease))
    running = asyncio.create_task(relay.run())
    await asyncio.sleep(0)
    relay.stop()
    await running
    assert [("round_timeout" in text and f"{lease} s" in text) for text in warnings] == [True] * warned


def test_a_round_timeout_of_nothing_is_refused(memory_client: fanferro.Client) -> None:
    with pytest.raises(fanferro.ConfigurationError, match="round_timeout"):
        OutboxRelay(memory_client, InMemoryOutbox(), round_timeout=0)
    assert OutboxRelay(memory_client, InMemoryOutbox(), round_timeout=None).round_timeout is None


def _slow_batches(client: fanferro.Client, monkeypatch: pytest.MonkeyPatch, slow: set[int]) -> list[list[int]]:
    """Leaves batches with one of these numbers without an answer; returns what each batch held."""
    batches: list[list[int]] = []
    publish = client.publish_prepared_batch

    async def answer(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
        numbers = [json.loads(message.wire.body)["n"] for message in messages]
        batches.append(numbers)
        if slow & set(numbers):
            await asyncio.sleep(3600)
        return await publish(messages)

    monkeypatch.setattr(client, "publish_prepared_batch", answer)
    return batches


async def test_a_record_that_takes_too_long_holds_up_no_other(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A batch is sent once the large payloads of all its records are uploaded: with one that needs longer than
    # a round, the others of its batch never went out.
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-large")
    async with memory_client:
        records = [outbox.add(await queue.prepare({"n": n})) for n in range(25)]
        batches = _slow_batches(memory_client, monkeypatch, {3})
        relay = OutboxRelay(memory_client, outbox, round_timeout=0.3)
        published = [await relay.run_once() for _ in range(3)]
        assert published[0] == 15
        assert [record.id for record in outbox.pending] == [records[3]]
        await relay.run_once()  # nothing else waits
        assert batches[-1] == [3]


@pytest.mark.parametrize("retryable", [True, False])
async def test_a_record_that_fails_holds_up_no_other_after_an_outage(
    retryable: bool, memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # With one record at a time after a round in which nothing worked, the oldest one kept the only turn.
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-failing-head")
    error = fanferro.ThrottledError("SlowDown") if retryable else fanferro.ValidationError("refused")
    error.retryable = retryable  # as raised by the core
    outage = fanferro.ThrottledError("Rate exceeded")
    outage.retryable = True
    down = True
    async with memory_client:
        first = outbox.add(await queue.prepare({"n": 0}))
        publish = memory_client.publish_prepared_batch

        async def answer(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
            if down:
                raise outage
            batch = await publish([m for m in messages if json.loads(m.wire.body)["n"]])
            sent = iter(batch.results)
            return fanferro.BatchPublishResult(
                tuple(
                    next(sent) if json.loads(m.wire.body)["n"] else fanferro.BatchFailure(i, m, error)
                    for i, m in enumerate(messages)
                )
            )

        monkeypatch.setattr(memory_client, "publish_prepared_batch", answer)
        relay = OutboxRelay(memory_client, outbox, max_attempts=None)
        await relay.run_once()
        for n in range(1, 30):
            outbox.add(await queue.prepare({"n": n}))
        down = False
        for _ in range(12):
            await relay.run_once()
        assert [record.id for record in outbox.pending] == [first]


async def test_the_failures_of_a_round_that_was_cut_off_count(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Those of a batch that had an answer while another one had none.
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-cut-off")
    async with memory_client:
        for n in range(20):
            outbox.add(await queue.prepare({"n": n}))

        async def answer(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
            if json.loads(messages[0].wire.body)["n"] == 10:
                await asyncio.sleep(3600)
            raise fanferro.ValidationError("refused")

        monkeypatch.setattr(memory_client, "publish_prepared_batch", answer)
        relay = OutboxRelay(memory_client, outbox, round_timeout=0.3)
        await relay.run_once()
        assert [record.attempts for record in outbox.pending] == [1] * 10 + [0] * 10
        assert len(relay._failures) == 10


@pytest.mark.parametrize("timeout", [30, 0.4])
@pytest.mark.parametrize("name", ["orders", "orders.fifo"])
def test_a_locked_database_holds_up_a_round_once_not_for_each_record(
    monkeypatch: pytest.MonkeyPatch, name: str, timeout: float
) -> None:
    # Each record of a batch that failed had the store told of it, for as long as the store's timeout: 50 records
    # at 30 s held up a round, and the shutdown that waited for it, for 25 minutes.
    clock = _Clock()

    class Locked(InMemoryOutbox):
        calls: list[str]

        async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None:
            self.calls.append("mark_failed")
            await asyncio.sleep(timeout)
            raise TimeoutError("database is locked")

        async def release(self, records: Sequence[OutboxRecord]) -> None:
            self.calls.append(f"release {len(records)}")
            await super().release(records)

    async def refuse(messages: Sequence[fanferro.PreparedMessage]) -> None:
        raise fanferro.ValidationError("refused")

    async def main(client: fanferro.Client) -> tuple[float, list[str], int]:
        outbox = Locked(lease=600)
        outbox.calls = []
        for n in range(50):
            outbox.add(replace(prepared, message_id=str(n)))
        relay = OutboxRelay(client, outbox)
        began = clock.now
        await relay.run_once()
        return clock.now - began, outbox.calls, len(relay._failures)

    prepared = _prepared(name)[name]
    took, calls, counted = _on_a_clock(monkeypatch, refuse, main, clock)
    assert took < timeout + 10
    tried = 2 if timeout < 0.5 else 1  # short timeouts add up
    assert calls == [*["mark_failed"] * tried, f"release {50 - tried}", f"release {tried}"]
    assert counted == (1 if name.endswith(".fifo") else 50)  # towards max_attempts all the same


@pytest.mark.parametrize("name", ["orders", "orders.fifo"])
@pytest.mark.parametrize("locked", [1, 2])
@pytest.mark.parametrize("timeout", [0.6, 30])  # the store's, or the round's cuts the call off
@pytest.mark.parametrize("release", ["goes on", "waits as well", "missing"])
@pytest.mark.parametrize("arriving", [False, True])  # else the next rounds claim nothing until the leases end
def test_rows_that_stay_locked_keep_no_others_from_being_given_up(
    monkeypatch: pytest.MonkeyPatch, name: str, locked: int, timeout: float, release: str, arriving: bool
) -> None:
    clock = _Clock()

    class RowsLocked(InMemoryOutbox):
        async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None:
            await self._wait(record)
            await super().mark_failed(record, error)

        async def mark_abandoned(self, record: OutboxRecord, error: BaseException) -> None:
            await self._wait(record)
            await super().mark_abandoned(record, error)

        async def _wait(self, record: OutboxRecord) -> None:
            if int(record.message.message_id) < locked:
                await asyncio.sleep(timeout)
                raise TimeoutError("canceling statement due to lock timeout")

        async def release(self, records: Sequence[OutboxRecord]) -> None:
            if release == "waits as well":
                for record in records:
                    await self._wait(record)
            await super().release(records)

    if release == "missing":
        monkeypatch.setattr(RowsLocked, "release", None)

    async def refuse(messages: Sequence[fanferro.PreparedMessage]) -> None:
        raise fanferro.ValidationError("refused")

    async def main(client: fanferro.Client) -> tuple[float, list[str]]:
        outbox = RowsLocked(lease=120)

        def add(n: int) -> None:
            outbox.add(replace(prepared, message_id=str(n), group_id=f"g{n}" if prepared.group_id else None))

        for n in range(6):
            add(n)
        relay = OutboxRelay(client, outbox, max_attempts=3)
        longest = 0.0
        for turn in range(100):
            began = clock.now
            await relay.run_once()
            longest = max(longest, clock.now - began)
            await asyncio.sleep(10)
            if arriving:
                add(100 + turn)
        return longest, [record.message.message_id for record in outbox.pending if len(record.message.message_id) < 3]

    prepared = _prepared(name)[name]
    longest, left = _on_a_clock(monkeypatch, refuse, main, clock)
    assert left == [str(n) for n in range(locked)]
    assert longest < timeout * (1 if release == "goes on" else 2) + 10


def test_a_row_that_stays_locked_ends_the_relay_after_max_store_failures(monkeypatch: pytest.MonkeyPatch) -> None:
    class RowLocked(InMemoryOutbox):
        async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None:
            await asyncio.sleep(0.6)
            raise TimeoutError("canceling statement due to lock timeout")

    async def refuse(messages: Sequence[fanferro.PreparedMessage]) -> None:
        raise fanferro.ValidationError("refused")

    async def main(client: fanferro.Client) -> list[int]:
        outbox = RowLocked(lease=600)
        outbox.add(prepared)
        relay = OutboxRelay(client, outbox)
        failures: list[int] = []
        for _ in range(5):
            await relay.run_once()
            failures.append(relay.health().consecutive_store_failures)
        return failures

    prepared = _prepared("orders")["orders"]
    # Every second round leaves the record out, which does not tell that the store works again.
    assert _on_a_clock(monkeypatch, refuse, main, _Clock()) == [1, 1, 2, 2, 3]


async def test_a_store_that_refuses_one_record_at_once_is_told_of_the_others(memory_client: fanferro.Client) -> None:
    class Picky(InMemoryOutbox):
        async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None:
            if record.id == first.id:
                raise ValueError("cannot store this error")
            await super().mark_failed(record, error)

    outbox = Picky()
    queue = memory_client.queue("outbox-picky")

    async def refuse(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
        raise fanferro.ValidationError("refused")

    async with memory_client:
        for n in range(3):
            outbox.add(await queue.prepare({"n": n}))
        first = outbox.pending[0]
        memory_client.publish_prepared_batch = refuse  # type: ignore[method-assign]
        await OutboxRelay(memory_client, outbox).run_once()
    assert [record.attempts for record in outbox.pending] == [0, 1, 1]


@pytest.mark.parametrize("reason", ["no answer", "throttled"])
async def test_more_waiting_records_than_a_batch_hide_no_other_destination(
    reason: str, memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = InMemoryOutbox()
    dead, alive = memory_client.queue("outbox-dead"), memory_client.queue("outbox-alive")
    assert memory_client.broker is not None
    async with memory_client:
        for n in range(60):
            outbox.add(await dead.prepare({"n": n}))
        outbox.add(await alive.prepare({"n": 0}))
        relay = OutboxRelay(memory_client, outbox, round_timeout=0.3)
        if reason == "throttled":
            memory_client.broker.fail("sqs:SendMessage", code="ThrottlingException", status=400, resource=dead.name)
        else:
            _hang(monkeypatch, memory_client, "outbox-dead")
        published = [await relay.run_once() for _ in range(3)]
    assert sum(published) == 1
    # One record tries the destination from the second round on, rather than a batch of them.
    assert sum(record.attempts for record in outbox.pending) <= 52


async def test_a_fifo_group_keeps_its_order_while_groups_take_turns(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-turns.fifo")
    hanging = {"a"}
    async with memory_client:
        for n in range(4):
            for group in ("a", "b", "c"):
                outbox.add(await queue.prepare({"n": f"{group}{n}"}, group_id=group))
        publish = memory_client.publish_prepared

        async def answer(message: fanferro.PreparedMessage) -> fanferro.PublishResult:
            if message.group_id in hanging:
                await asyncio.sleep(3600)
            return await publish(message)

        monkeypatch.setattr(memory_client, "publish_prepared", answer)
        relay = OutboxRelay(memory_client, outbox, round_timeout=0.3)
        for _ in range(3):
            await relay.run_once()
        assert {record.message.group_id for record in outbox.pending} == {"a"}
        hanging.clear()
        while outbox.pending:
            await relay.run_once()
        order = [m.json()["n"] for m in await drain(queue)]
    for group in ("a", "b", "c"):
        assert [n for n in order if n[0] == group] == [f"{group}{n}" for n in range(4)]


async def test_a_refusing_destination_is_tried_with_a_record_that_gets_an_answer(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Its oldest record has none, for a reason of its own: the destination's recovery was never noticed.
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-refused-slow")
    assert memory_client.broker is not None
    async with memory_client:
        records = [outbox.add(await queue.prepare({"n": n})) for n in range(21)]
        _slow_batches(memory_client, monkeypatch, {0})
        relay = OutboxRelay(memory_client, outbox, round_timeout=0.3)
        with memory_client.broker.fail("sqs:SendMessage", code="AccessDenied", status=403):
            for _ in range(3):
                await relay.run_once()
        for _ in range(12):
            await relay.run_once()
        assert [record.id for record in outbox.pending] == records[:1]


async def test_a_group_that_publishes_slowly_is_not_postponed(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Each round ends while one of its records is being sent: that says nothing about the group.
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-steady-group.fifo")
    async with memory_client:
        for n in range(12):
            outbox.add(await queue.prepare({"n": n}, group_id="steady"))
        for n in range(80):
            outbox.add(await queue.prepare({"n": n}, group_id=f"other-{n % 8}"))
        publish = memory_client.publish_prepared

        async def slowly(message: fanferro.PreparedMessage) -> fanferro.PublishResult:
            await asyncio.sleep(0.12 if message.group_id == "steady" else 0.05)
            return await publish(message)

        monkeypatch.setattr(memory_client, "publish_prepared", slowly)
        relay = OutboxRelay(memory_client, outbox, round_timeout=0.5)
        for _ in range(12):
            await relay.run_once()
        assert not outbox.pending


async def test_a_slow_claim_hides_no_destination_that_gives_no_answer(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Little of the round is left for publishing: the records of the others behind them were never looked at.
    outbox = InMemoryOutbox()
    dead, works = memory_client.queue("outbox-dead"), memory_client.queue("outbox-works")
    async with memory_client:
        publish, claim = memory_client.publish_prepared_batch, outbox.claim_batch

        async def batch(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
            if messages[0].destination_name == "outbox-dead":
                await asyncio.Event().wait()
            return await publish(messages)

        async def slow_claim(limit: int) -> Sequence[OutboxRecord]:
            await asyncio.sleep(0.12)
            return await claim(limit)

        monkeypatch.setattr(memory_client, "publish_prepared_batch", batch)
        monkeypatch.setattr(outbox, "claim_batch", slow_claim)
        for n in range(10):
            outbox.add(await dead.prepare({"n": n}))
        last = outbox.add(await works.prepare({"n": 0}))
        relay = OutboxRelay(memory_client, outbox, batch_size=5, round_timeout=0.2, poll_interval=0.01)
        async with _running(relay):
            await wait_for(lambda: last in outbox.published, timeout=5)


async def test_marking_that_takes_long_does_not_make_the_pause_longer(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = InMemoryOutbox()
    dead, works = memory_client.queue("outbox-dead"), memory_client.queue("outbox-works")
    tries: list[float] = []
    async with memory_client:
        publish, mark = memory_client.publish_prepared_batch, outbox.mark_published
        loop = asyncio.get_running_loop()

        async def batch(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
            if messages[0].destination_name == "outbox-dead":
                tries.append(loop.time())
                await asyncio.Event().wait()
            await asyncio.sleep(0.15)  # marked as the round ends
            return await publish(messages)

        async def slow_mark(ids: Sequence[str]) -> None:
            await asyncio.sleep(1)
            await mark(ids)

        monkeypatch.setattr(memory_client, "publish_prepared_batch", batch)
        monkeypatch.setattr(outbox, "mark_published", slow_mark)
        for queue in (dead, works):
            outbox.add(await queue.prepare({"n": 0}))
        async with _running(OutboxRelay(memory_client, outbox, round_timeout=0.2, poll_interval=0.01)):
            await wait_for(lambda: len(tries) == 2, timeout=10)
    assert tries[1] - tries[0] < 0.2 + 1 + 1 + 0.4 + 0.4  # the round, marking (twice at most), the pause, some room


async def test_a_destination_that_fails_slowly_leaves_the_others_most_of_the_time(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A network that drops connections: the client gives up before the round does, which is an answer too.
    outbox = InMemoryOutbox()
    dead, works = memory_client.queue("outbox-dead"), memory_client.queue("outbox-works")
    tries: list[float] = []
    async with memory_client:
        publish = memory_client.publish_prepared_batch
        loop = asyncio.get_running_loop()

        async def batch(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
            if messages[0].destination_name == "outbox-dead":
                tries.append(loop.time())
                await asyncio.sleep(0.4)
                error = fanferro.AwsError("HTTP connect timeout")
                error.retryable = True  # as raised by the core
                raise error
            return await publish(messages)

        monkeypatch.setattr(memory_client, "publish_prepared_batch", batch)
        outbox.add(await dead.prepare({"n": 0}))
        relay = OutboxRelay(memory_client, outbox, round_timeout=0.7, poll_interval=0.01)
        async with _running(relay):
            async with asyncio.timeout(10):
                while len(tries) < 3:
                    outbox.add(await works.prepare({"n": 0}))
                    await asyncio.sleep(0.05)
            last = outbox.add(await works.prepare({"n": 0}))
            await wait_for(lambda: last in outbox.published, timeout=5)
    pauses = [after - before - 0.4 for before, after in itertools.pairwise(tries)]
    assert min(pauses) >= 0.75


@pytest.mark.parametrize("name", ["many", "many.fifo"])
def test_many_records_without_an_answer_hold_up_no_other(name: str, monkeypatch: pytest.MonkeyPatch) -> None:
    # More of them than go out at once, which would leave no turn to those behind them.
    template, clock = _prepared(name)[name], _Clock()
    hanging: set[str] = set()

    async def answer(messages: Sequence[fanferro.PreparedMessage]) -> None:
        if hanging & {message.message_id for message in messages}:
            await asyncio.sleep(3600)

    async def main(client: fanferro.Client) -> None:
        outbox = InMemoryOutbox()

        def add(n: int, *, hangs: bool = False) -> str:
            if hangs:
                hanging.add(str(n))
            return outbox.add(replace(template, message_id=str(n), group_id=f"g{n}" if template.group_id else None))

        others = {add(n) for n in range(10)}
        slow = {add(n, hangs=True) for n in range(10, 22)}
        others |= {add(n) for n in range(22, 30)}
        relay = OutboxRelay(client, outbox, batch_size=30, round_timeout=0.2, poll_interval=0.01)
        task = asyncio.create_task(relay.run())

        async def out_within(limit: float) -> None:
            started = clock.now
            while not others <= set(outbox.published):
                assert clock.now - started < limit
                await asyncio.sleep(0.01)

        await out_within(3)
        for later in range(100):
            others.add(add(100 + later))
            await asyncio.sleep(0.02)
        await out_within(1.5)
        assert {record.id for record in outbox.pending} == slow
        relay.stop()
        await task

    _on_a_clock(monkeypatch, answer, main, clock)


@pytest.mark.parametrize("outage", [0.5, 1.5])  # over before the destination is tried again, and later
async def test_records_caught_in_an_outage_go_out_as_it_ends(
    outage: float, memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-caught")
    async with memory_client:
        publish = memory_client.publish_prepared_batch
        answers = asyncio.Event()
        calls = most = 0

        async def batch(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
            nonlocal calls, most
            await answers.wait()
            calls += 1
            most = max(most, calls)
            try:
                await asyncio.sleep(0.001)
            finally:  # also at the end of a round
                calls -= 1
            return await publish(messages)

        monkeypatch.setattr(memory_client, "publish_prepared_batch", batch)
        caught = {outbox.add(await queue.prepare({"n": n})) for n in range(50)}
        relay = OutboxRelay(memory_client, outbox, round_timeout=0.3, poll_interval=0.01)
        async with _running(relay):
            await asyncio.sleep(outage)
            assert not outbox.published
            answers.set()
            ended = asyncio.get_running_loop().time()
            while caught - set(outbox.published):  # newer ones keep coming
                outbox.add(await queue.prepare({"n": 0}))
                await asyncio.sleep(0.01)
            # Two round_timeouts, as the guide says, and room for a busy machine.
            assert asyncio.get_running_loop().time() - ended < 0.6 + 1
        assert most <= 2 * 8  # those that were caught go one by one, eight at a time, beside the newer ones


@pytest.mark.parametrize(
    "slow",
    [
        ["silent-1"],
        ["silent-1", "silent-2", "silent-3"],  # taking turns, they would hold up every round
        ["silent-1.fifo", "silent-2"],
        ["busy"],  # a slow record of a destination that works
        ["busy.fifo"],
        ["busy", "busy.fifo", "silent-1"],
    ],
)
@pytest.mark.parametrize("denied", [False, True])  # refused before: then tried with one record from the start
def test_what_gives_no_answer_leaves_the_others_most_of_the_time(
    slow: list[str], denied: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Else each round would last round_timeout and send one batch of the others.
    templates, clock = _prepared("busy", "busy.fifo", *slow), _Clock()
    hangs: list[float] = []  # when each round that hangs began to
    never: set[str] = set()
    refused = False

    async def answer(messages: Sequence[fanferro.PreparedMessage]) -> None:
        if refused:
            raise fanferro.AccessDeniedError("denied")
        if never & {message.message_id for message in messages}:
            if not hangs or clock.now - hangs[-1] > 0.3:
                hangs.append(clock.now)
            await asyncio.sleep(3600)

    async def main(client: fanferro.Client) -> None:
        nonlocal refused
        outbox, numbers = InMemoryOutbox(), itertools.count()

        def add(name: str, group: str = "slow") -> str:
            message = replace(templates[name], message_id=str(next(numbers)))
            outbox.add(replace(message, group_id=group) if message.group_id else message)
            return message.message_id

        relay = OutboxRelay(client, outbox, round_timeout=0.4, poll_interval=0.01)
        never.add(add(slow[0]))
        if denied:
            refused = True
            await relay.run_once()
            refused = False
        started = clock.now
        task = asyncio.create_task(relay.run())
        for name in slow[1:]:
            await asyncio.sleep(0.15)  # not in step
            never.add(add(name))
        while clock.now - started < 6:
            for n in range(20):
                add("busy")
                add("busy.fifo", f"g{n % 4}")
            await asyncio.sleep(0.05)
        ended = clock.now
        while {record.message.message_id for record in outbox.pending} != never:
            await asyncio.sleep(0.05)
            assert clock.now - ended < 5
        relay.stop()
        await task

    _on_a_clock(monkeypatch, answer, main, clock)
    # A round that hangs lasts 0.4 s, and 0.8 s go to the others before the next: 5 in 6 s, and those at first.
    assert 0 < len(hangs) <= 5 + len(slow) + 1


@pytest.mark.parametrize("backlog", [200, 500])
@pytest.mark.parametrize("dead", ["a-queue", "a-fifo-group"])
@pytest.mark.parametrize("clock", ["defaults", "slow-store-and-coarse-clock"])
def test_a_backlog_without_an_answer_is_looked_past_before_it_is_tried_again(
    clock: str, dead: str, backlog: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What works may be behind it. Each try holds up everything for a round, half a minute by default."""

    async def prepare() -> tuple[fanferro.PreparedMessage, fanferro.PreparedMessage]:
        async with memory_client() as client:
            if dead == "a-queue":
                return await client.queue("dead").prepare({}), await client.queue("alive").prepare({})
            queue = client.queue("both.fifo")
            return await queue.prepare({}, group_id="dead"), await queue.prepare({}, group_id="alive")

    hangs, works = asyncio.run(prepare())
    defaults = clock == "defaults"

    async def relay_all(time: _Clock, order: random.Random) -> tuple[int, float]:
        """In how many rounds the backlog was tried, and how long it took until all others were out."""
        store = InMemoryOutbox()
        claim = store.claim_batch

        rounds = 0

        async def slow_claim(limit: int) -> Sequence[OutboxRecord]:
            nonlocal rounds
            rounds += 1
            await asyncio.sleep(0.005 if defaults else 0.04)
            return await claim(limit)

        monkeypatch.setattr(store, "claim_batch", slow_claim)
        messages = [hangs] * backlog
        first = order.choice([0, backlog])  # among the others, or before them
        for n in range(order.choice([20, 120])):
            other = replace(works, group_id=f"alive-{n % 10}" if works.group_id else None)
            messages.insert(order.randint(first, len(messages)), other)
        for n, message in enumerate(messages):
            store.add(replace(message, message_id=str(n)))
        tries: set[int] = set()

        async def publish(message: fanferro.PreparedMessage) -> fanferro.PublishResult:
            if "dead" in (message.destination_name, message.group_id):
                tries.add(rounds)
                await asyncio.sleep(3600)
            await asyncio.sleep(0.001)
            return fanferro.PublishResult(message.message_id, message.message_id, message.destination_name)

        async def publish_batch(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
            return fanferro.BatchPublishResult(tuple([await publish(message) for message in messages]))

        client: Any = SimpleNamespace(publish_prepared=publish, publish_prepared_batch=publish_batch)
        relay = OutboxRelay(client, store)
        if not defaults:
            relay = OutboxRelay(client, store, round_timeout=2, poll_interval=0.01)
        started = time.now
        task = asyncio.create_task(relay.run())
        while len(store.pending) > backlog:
            await asyncio.sleep(0.01)
            assert time.now - started < 600
        took = time.now - started
        relay.stop()
        await task
        return len(tries), took

    for seed in range(8):
        time = _Clock(0.0 if defaults else 0.016)
        monkeypatch.setattr(outbox_module, "time", SimpleNamespace(monotonic=time.monotonic))
        tries, took = time.run(relay_all(time, random.Random(seed)))
        # A dead group needs a second one, which tells it from its queue.
        most = 1 if dead == "a-queue" else 2
        assert tries <= most, seed
        if defaults:  # the relay looks further at once, and tries a group that works a second later
            assert took <= most * 30 + 3, seed


class _Quiet:
    """A client whose queue "dead" gives no answer until ``back``, and that refuses every message to queues "bad"."""

    def __init__(self, time: _Clock, back: float) -> None:
        self.time, self.back = time, back

    async def publish_prepared(self, message: fanferro.PreparedMessage) -> fanferro.PublishResult:
        assert message.destination_name == "bad.fifo"
        raise fanferro.ConfigurationError("never")

    async def publish_prepared_batch(self, messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
        name = messages[0].destination_name
        if name == "dead" and self.time.now < self.back:
            await asyncio.sleep(3600)
        await asyncio.sleep(0.001)
        if name == "bad":
            error = fanferro.ConfigurationError("never")
            return fanferro.BatchPublishResult(tuple(BatchFailure(n, m, error) for n, m in enumerate(messages)))
        return fanferro.BatchPublishResult(tuple(fanferro.PublishResult(m.message_id, "", name) for m in messages))


def _quiet_relay(
    time: _Clock, monkeypatch: pytest.MonkeyPatch, back: float, *names: str, **options: Any
) -> tuple[OutboxRelay, InMemoryOutbox, list[float]]:
    """A relay on ``time`` with a record for each of the queues ``names``, and when it claims."""

    async def prepare() -> dict[str, fanferro.PreparedMessage]:
        async with memory_client() as client:
            return {
                name: await client.queue(name).prepare({}, group_id="g" if name.endswith(".fifo") else None)
                for name in set(names)
            }

    prepared = asyncio.run(prepare())
    store, claims = InMemoryOutbox(), list[float]()
    for n, name in enumerate(names):
        store.add(replace(prepared[name], message_id=str(n)))
    claim = store.claim_batch

    async def timed(limit: int) -> Sequence[OutboxRecord]:
        claims.append(time.now)
        return await claim(limit)

    monkeypatch.setattr(store, "claim_batch", timed)
    monkeypatch.setattr(outbox_module, "time", SimpleNamespace(monotonic=time.monotonic))
    client: Any = _Quiet(time, back)
    return OutboxRelay(client, store, **options), store, claims


@pytest.mark.parametrize("failing", [[], ["bad"], ["bad.fifo"] * 2])  # one keeps failing, and holds up its group
@pytest.mark.parametrize("backlog", [20, 1000, 1500])
def test_what_waits_goes_out_soon_after_an_outage_however_much_it_is(
    backlog: int, failing: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    time = _Clock()
    names = [*failing, *["dead"] * backlog]
    relay, store, _claims = _quiet_relay(time, monkeypatch, time.now + 20, *names, max_attempts=None)

    async def first() -> float:
        started = time.now
        task = asyncio.create_task(relay.run())
        while not store.published:
            await asyncio.sleep(0.05)
            assert time.now < 2000
        took = time.now - started
        relay.stop()
        await task
        return took

    assert time.run(first()) < 30 + 3  # the round that hangs, and the first pause of a second, or two of them


def test_a_record_that_keeps_failing_does_not_keep_the_store_busy(monkeypatch: pytest.MonkeyPatch) -> None:
    # It leaves the destination without an answer its long pauses, and the store has to be spared for as long.
    time = _Clock()
    names = ["bad", "bad.fifo", "bad.fifo", *["dead"] * 500]
    relay, _store, claims = _quiet_relay(time, monkeypatch, math.inf, *names, max_attempts=None)

    async def some_minutes() -> None:
        task = asyncio.create_task(relay.run())
        await asyncio.sleep(400)
        relay.stop()
        await task

    time.run(some_minutes())
    assert len([claim for claim in claims if 1200 <= claim < 1400]) <= 20  # one every 10 s, not every second


def test_a_store_that_fails_while_the_relay_looks_further_is_left_alone_for_a_while(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Else a short fault of the store is as many failed rounds in no time, and max_store_failures ends the relay.
    time = _Clock()
    relay, store, claims = _quiet_relay(time, monkeypatch, math.inf, *["dead"] * 1500, max_store_failures=4)

    async def release(records: Sequence[OutboxRecord]) -> None:
        raise ConnectionError("the database is down")

    monkeypatch.setattr(store, "release", release)
    with pytest.raises(ConnectionError):
        time.run(relay.run())
    assert claims[-1] - claims[1] >= 2


def test_a_store_that_cannot_release_claims_is_not_emptied_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    # What the relay looks past stays claimed until the lease ends, for other relays too. It looks all the same.
    time = _Clock()
    relay, store, claims = _quiet_relay(time, monkeypatch, math.inf, *["dead"] * 300, "alive")

    names = ("lease", "claim_batch", "mark_published", "mark_failed", "mark_abandoned")
    without: Any = SimpleNamespace(**{name: getattr(store, name) for name in names})
    relay.store = without

    async def until_the_last_is_out() -> None:
        task = asyncio.create_task(relay.run())
        while not store.published:
            await asyncio.sleep(0.05)
            assert time.now < 2000
        relay.stop()
        await task

    time.run(until_the_last_is_out())
    assert time.now - 1000 < 30 + 6  # one round without an answer
    assert min(after - before for before, after in itertools.pairwise(claims[1:-1])) > 0.9


def test_a_round_whose_answers_are_slow_is_not_stuck(monkeypatch: pytest.MonkeyPatch) -> None:
    # health() measures the time since the last answer, not that of the round.
    gaps: list[float] = []

    class Store(InMemoryOutbox):
        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            await asyncio.sleep(25)
            gaps.append(relay.health().round_gap)
            return await super().claim_batch(limit)

        async def mark_published(self, ids: Sequence[str]) -> None:
            await asyncio.sleep(25)
            gaps.append(relay.health().round_gap)
            await super().mark_published(ids)

    async def answer(_: Sequence[fanferro.PreparedMessage]) -> None:
        await asyncio.sleep(25)
        gaps.append(relay.health().round_gap)

    async def main(client: fanferro.Client) -> int:
        nonlocal relay
        store = Store()
        store.add(message)
        relay = OutboxRelay(client, store, round_timeout=100)
        return await relay.run_once()

    relay: OutboxRelay
    message = _prepared("slow")["slow"]
    assert _on_a_clock(monkeypatch, answer, main, _Clock()) == 1
    assert gaps == pytest.approx([25] * 3, abs=0.1)


def test_a_relay_hurried_as_its_round_times_out_ends(monkeypatch: pytest.MonkeyPatch) -> None:
    # The timeout swallows a cancellation that comes in the same turn of the event loop: the relay ran on.
    claims = 0

    class Store(InMemoryOutbox):
        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            nonlocal claims
            claims += 1
            if claims == 1:
                asyncio.get_running_loop().call_later(10, hurry)
                await asyncio.Event().wait()
            return await super().claim_batch(limit)

    def hurry(turns: int = 10) -> None:
        if task.cancelling():  # by the timeout, and has not run since
            relay._hurry(task)
        elif turns:
            asyncio.get_running_loop().call_soon(hurry, turns - 1)

    async def answer(_: Sequence[fanferro.PreparedMessage]) -> None:
        raise AssertionError("nothing to publish")

    async def main(client: fanferro.Client) -> None:
        nonlocal relay, task
        relay = OutboxRelay(client, Store(), round_timeout=10)
        task = relay._start()
        await asyncio.wait([task], timeout=60)
        assert task.done()
        assert (task.cancelled(), task.exception(), claims) == (False, None, 1)

    relay: OutboxRelay
    task: asyncio.Task[None]
    _on_a_clock(monkeypatch, answer, main, _Clock())


@pytest.mark.parametrize("max_attempts", [20, None], ids=["given-up", "kept"])
@pytest.mark.parametrize("before", ["AccessDenied", "ThrottlingException"])
def test_health_tells_why_the_records_that_are_left_are_not_published(
    before: str, max_attempts: int | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The permission was given, and the relay went on naming it: the record that was left is refused for what it is.
    def error(kind: type[fanferro.AwsError], code: str, *, retryable: bool) -> fanferro.AwsError:
        failure = kind(f"sqs:SendMessage failed [{code}]")
        failure.service, failure.operation, failure.code, failure.retryable = "sqs", "SendMessage", code, retryable
        return failure

    denied = before == "AccessDenied"
    outage = error(fanferro.AccessDeniedError if denied else fanferro.ThrottledError, before, retryable=not denied)
    invalid = error(fanferro.AwsError, "InvalidMessageContents", retryable=False)
    clock = _Clock()
    answers: list[Exception] = [outage]

    async def answer(_messages: Sequence[fanferro.PreparedMessage]) -> None:
        raise answers[-1]

    async def main(client: fanferro.Client) -> None:
        store = InMemoryOutbox()
        store.add(_prepared_here["orders"])
        relay = OutboxRelay(client, store, max_attempts=max_attempts)
        running = asyncio.ensure_future(relay.run())
        await asyncio.sleep(30)
        health = relay.health()
        assert (health.refusing or health.failing)["orders"].code == before
        answers.append(fanferro.ValidationError("not sent"))  # says nothing of the destination
        await asyncio.sleep(10)
        health = relay.health()
        assert (health.refusing or health.failing)["orders"].code == before
        answers.append(invalid)
        await asyncio.sleep(60)
        health = relay.health()
        told = health.refusing or health.failing
        assert {name: failure.code for name, failure in told.items()} == {"orders": "InvalidMessageContents"}
        assert (health.oldest_pending_at is None) == (max_attempts is not None) == bool(store.abandoned)
        relay.stop()
        await running

    _prepared_here = _prepared("orders")
    _on_a_clock(monkeypatch, answer, main, clock)
