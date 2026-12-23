"""OutboxRelay when AWS or the store does not answer: rounds end in time, and pauses grow while nothing works."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Coroutine, Sequence
from typing import Any

import pytest

import fanferro
from fanferro import outbox as outbox_module
from fanferro.outbox import InMemoryOutbox, OutboxRecord, OutboxRelay
from fanferro.testing import drain, wait_for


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
        relay = OutboxRelay(memory_client, outbox, round_timeout=0.1)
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
                raise unavailable

            monkeypatch.setattr(memory_client, "publish_prepared_batch", refuse)
        rounds = await _rounds(OutboxRelay(memory_client, store, poll_interval=0.01), store, 1.0)
    assert 3 <= rounds <= 8  # pauses of 10, 20, 40, 80, 160, 320 and 640 ms, rather than a hundred of 10 ms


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
    outcomes = iter([-1, 0, 0, -1, 5, 0, -1, -1, None])  # -1: nothing works; 0: nothing to do; None: stop
    relay = OutboxRelay(memory_client, InMemoryOutbox(), poll_interval=1)

    async def run_once() -> int:
        outcome = next(outcomes)
        if outcome is None:
            relay.stop()
        relay._nothing_works = outcome == -1
        return max(outcome or 0, 0)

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


async def test_a_refusing_destination_makes_no_pause_longer(memory_client: fanferro.Client) -> None:
    # Its records wait, and are tried every poll_interval: what else comes in must not wait longer for that.
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-refusing")
    assert memory_client.broker is not None
    async with memory_client:
        outbox.add(await queue.prepare({"n": 0}))
        relay = OutboxRelay(memory_client, outbox)
        with memory_client.broker.fail("sqs:SendMessage", code="AccessDenied", status=403):
            assert await relay.run_once() == 0
        assert not relay._nothing_works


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


async def test_a_record_that_takes_too_long_slows_no_backlog_down(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Every round with it takes the whole round_timeout: it is left out for a while when others wait.
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-backlog")
    async with memory_client:
        records = [outbox.add(await queue.prepare({"n": n})) for n in range(300)]
        batches = _slow_batches(memory_client, monkeypatch, {5})
        relay = OutboxRelay(memory_client, outbox, round_timeout=1)
        rounds = 0
        while len(outbox.pending) > 1:
            await relay.run_once()
            rounds += 1
        assert [record.id for record in outbox.pending] == [records[5]]
        assert rounds <= 8
        assert sum(5 in batch for batch in batches) <= 2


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


async def test_a_hanging_fifo_group_with_a_backlog_is_looked_past(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-hanging-group.fifo")
    async with memory_client:
        for n in range(200):
            outbox.add(await queue.prepare({"n": n}, group_id="dead"))
        for n in range(100):
            outbox.add(await queue.prepare({"n": n}, group_id=f"alive-{n % 10}"))
        publish = memory_client.publish_prepared
        hung = 0

        async def answer(message: fanferro.PreparedMessage) -> fanferro.PublishResult:
            nonlocal hung
            if message.group_id == "dead":
                hung += 1
                await asyncio.sleep(3600)
            return await publish(message)

        monkeypatch.setattr(memory_client, "publish_prepared", answer)
        relay = OutboxRelay(memory_client, outbox, round_timeout=0.5)
        rounds = 0
        while len(outbox.pending) > 200:
            await relay.run_once()
            rounds += 1
            assert rounds < 30
        assert hung <= 8


async def test_one_missed_answer_postpones_nothing(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-missed-once")
    async with memory_client:
        for n in range(20):
            outbox.add(await queue.prepare({"n": n}))
        slow = {3}
        _slow_batches(memory_client, monkeypatch, slow)
        relay = OutboxRelay(memory_client, outbox, round_timeout=0.5)
        assert await relay.run_once() == 10
        slow.clear()
        outbox.add(await queue.prepare({"n": 20}))
        assert await relay.run_once() == 11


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


async def test_records_caught_in_an_outage_go_out_as_it_ends(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-caught")
    async with memory_client:
        publish = memory_client.publish_prepared_batch
        answers = asyncio.Event()

        async def batch(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
            await answers.wait()
            return await publish(messages)

        monkeypatch.setattr(memory_client, "publish_prepared_batch", batch)
        caught = {outbox.add(await queue.prepare({"n": n})) for n in range(50)}
        relay = OutboxRelay(memory_client, outbox, round_timeout=0.2)
        for _ in range(4):
            assert await relay.run_once() == 0
        answers.set()
        for n in range(10):  # newer ones keep coming
            for _ in range(20):
                outbox.add(await queue.prepare({"n": n}))
            await relay.run_once()
        assert not caught & {record.id for record in outbox.pending}


async def test_a_silent_destination_leaves_half_of_the_time_to_the_others(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Its only record never gets an answer: each round would last round_timeout and send one batch of the others.
    outbox = InMemoryOutbox()
    async with memory_client:
        slow = outbox.add(await memory_client.queue("outbox-silent-slow").prepare({"n": -1}))
        hanging = _Hanging(memory_client, "outbox-silent-slow")
        monkeypatch.setattr(memory_client, "publish_prepared_batch", hanging.publish_batch)
        busy = memory_client.queue("outbox-silent-busy")
        for n in range(600):
            outbox.add(await busy.prepare({"n": n}))
        relay = OutboxRelay(memory_client, outbox, round_timeout=1)
        while len(outbox.pending) > 1:
            await relay.run_once()
        assert [record.id for record in outbox.pending] == [slow]
        assert hanging.hung <= 3
        await relay.run_once()  # nobody else waits: it is tried at once
        assert hanging.hung <= 4


async def test_a_destination_that_accepts_most_records_gets_its_room_back(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-partly-throttled")
    async with memory_client:
        for n in range(500):
            outbox.add(await queue.prepare({"n": n}))
        publish = memory_client.publish_prepared_batch
        calls = 0

        async def throttled(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
            nonlocal calls
            calls += 1
            if calls <= 5:
                raise fanferro.ThrottledError("all of the first round")
            batch = await publish(messages)
            error = fanferro.ThrottledError("one of each batch of more")
            if len(messages) == 1:
                return batch
            return fanferro.BatchPublishResult((fanferro.BatchFailure(0, messages[0], error), *batch.results[1:]))

        monkeypatch.setattr(memory_client, "publish_prepared_batch", throttled)
        relay = OutboxRelay(memory_client, outbox)
        rounds = 0
        while outbox.pending:
            await relay.run_once()
            rounds += 1
            assert rounds < 40


@pytest.mark.parametrize("fifo", [False, True])
async def test_a_slow_record_that_is_sent_last_is_left_out_too(
    fifo: bool, memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = InMemoryOutbox()
    queue = memory_client.queue("outbox-slow-last" + ".fifo" * fifo)

    async def add(n: int, group: str) -> None:
        outbox.add(await queue.prepare({"n": n}, group_id=group) if fifo else await queue.prepare({"n": n}))

    async with memory_client:
        publish, publish_batch = memory_client.publish_prepared, memory_client.publish_prepared_batch
        hung = 0

        async def hang(messages: Sequence[fanferro.PreparedMessage]) -> None:
            nonlocal hung
            if any(json.loads(message.wire.body)["n"] == -1 for message in messages):
                hung += 1
                await asyncio.sleep(3600)

        async def one(message: fanferro.PreparedMessage) -> fanferro.PublishResult:
            await hang([message])
            return await publish(message)

        async def batch(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
            await hang(messages)
            return await publish_batch(messages)

        monkeypatch.setattr(memory_client, "publish_prepared", one)
        monkeypatch.setattr(memory_client, "publish_prepared_batch", batch)
        relay = OutboxRelay(memory_client, outbox, round_timeout=0.4)
        for n in range(49):
            await add(n, f"g{n % 10}")
        await add(-1, "slow")
        for _ in range(12):
            await relay.run_once()
            for n in range(49):
                await add(n, f"g{n % 10}")
        assert hung <= 4
