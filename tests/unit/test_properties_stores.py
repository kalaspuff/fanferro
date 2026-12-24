"""Property-based tests of the in-memory stores and the outbox relay.

A state machine drives each store with random operations on a fake clock and compares it with a
model that has the behaviour the store documents.

All examples share one event loop: a loop of its own for each operation took thousands of connections within
seconds on Windows, where a loop has a pair of TCP sockets, and their ports stay taken for a while (WinError 10055).
"""

from __future__ import annotations

import asyncio
import contextlib
import random
from collections import Counter, OrderedDict
from typing import TYPE_CHECKING, ClassVar, cast

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition, rule

from fanferro.idempotency import Claim, InMemoryIdempotencyStore
from fanferro.messages import BatchFailure, BatchPublishResult, PreparedMessage, PublishResult
from fanferro.outbox import InMemoryOutbox, OutboxRecord, OutboxRelay
from fanferro.testing import memory_client
from tests.helpers import examples

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from fanferro import Client

_KEYS = st.sampled_from([f"key-{n}" for n in range(6)])
_LOCK_TTL = 10.0
_TTL = 100.0


@pytest.fixture(scope="module", autouse=True)
def runner() -> Iterator[asyncio.Runner]:
    with asyncio.Runner() as runner:
        IdempotencyStoreMachine.runner = runner
        yield runner


class IdempotencyStoreMachine(RuleBasedStateMachine):
    """The store against a model that forgets expired keys at once.

    Claims all use one lock_ttl and completions one ttl, as the middleware's do. A key the store
    forgets early (to stay within ``max_entries``) is one the model forgets too: the oldest
    completed key first, then the oldest claim, and only when the live keys exceed the bound, so a
    key that has expired never takes the place of a live one.
    """

    runner: ClassVar[asyncio.Runner]

    def __init__(self) -> None:
        super().__init__()
        self.now = 0.0
        self.max_entries = 3
        self.store = InMemoryIdempotencyStore(clock=lambda: self.now, sweep_interval=25.0, max_entries=self.max_entries)
        # Key -> (completed, deadline), in the order the store keeps them.
        self.model: OrderedDict[str, tuple[bool, float]] = OrderedDict()

    def _expire(self) -> None:
        for key, (_, until) in list(self.model.items()):
            if until <= self.now:
                del self.model[key]

    def _bound(self) -> None:
        while len(self.model) > self.max_entries:
            completed = [key for key, (done, _) in self.model.items() if done]
            del self.model[completed[0] if completed else next(iter(self.model))]

    @rule(seconds=st.sampled_from([0.5, 1.0, 5.0, 9.5, 10.0, 30.0, 99.0, 100.0, 150.0]))
    def advance(self, seconds: float) -> None:
        self.now += seconds

    @rule(key=_KEYS)
    def claim(self, key: str) -> None:
        result = self.runner.run(self.store.claim(key, lock_ttl=_LOCK_TTL))
        self._expire()
        entry = self.model.get(key)
        if entry is not None:
            expected = Claim.COMPLETED if entry[0] else Claim.IN_PROGRESS
        else:
            expected = Claim.ACQUIRED
            self.model[key] = (False, self.now + _LOCK_TTL)
            self._bound()
        assert result == expected, (key, self.now, dict(self.model))

    @precondition(lambda self: self.model)
    @rule(data=st.data())
    def complete(self, data: st.DataObject) -> None:
        key = data.draw(st.sampled_from(sorted(self.model)))
        self.runner.run(self.store.complete(key, ttl=_TTL))
        self._expire()
        self.model.pop(key, None)
        self.model[key] = (True, self.now + _TTL)
        self._bound()

    @rule(key=_KEYS)
    def release(self, key: str) -> None:
        self.runner.run(self.store.release(key))
        self._expire()
        self.model.pop(key, None)

    @invariant()
    def bounded(self) -> None:
        assert len(self.store) <= self.max_entries


IdempotencyStoreMachine.TestCase.settings = settings(max_examples=examples(200), stateful_step_count=40, deadline=None)
test_idempotency_store = IdempotencyStoreMachine.TestCase


class _PublishError(Exception):
    """A publish that failed (``retryable``: it may pass when tried again)."""

    def __init__(self, retryable: bool) -> None:
        super().__init__("retryable" if retryable else "for good")
        self.retryable = retryable


class _ChaosPublisher:
    """Stands in for the client of a relay: fails, loses answers and logs what was really sent.

    While ``chaos`` is on, each message fails before it is sent (for a moment or for good), or is
    sent and its answer lost; whole batch calls fail too. Then everything is sent.
    """

    def __init__(self, rng: random.Random) -> None:
        self.rng = rng
        self.chaos = True
        self.sent: list[str] = []
        self.failed_for_good: Counter[str] = Counter()

    async def _send(self, message: PreparedMessage) -> PublishResult:
        for _ in range(self.rng.randint(0, 2)):
            await asyncio.sleep(0)
        roll = self.rng.random() if self.chaos else 1.0
        if roll < 0.15:
            raise _PublishError(retryable=True)
        if roll < 0.25:
            self.failed_for_good[message.message_id] += 1
            raise _PublishError(retryable=False)
        self.sent.append(message.message_id)
        if roll < 0.35:
            raise _PublishError(retryable=True)  # sent, but the answer was lost
        return PublishResult(message.message_id, f"sqs-{len(self.sent)}", message.destination_name)

    async def publish_prepared(self, message: PreparedMessage) -> PublishResult:
        return await self._send(message)

    async def publish_prepared_batch(self, messages: Sequence[PreparedMessage]) -> BatchPublishResult:
        if self.chaos and self.rng.random() < 0.1:
            raise _PublishError(retryable=True)
        results: list[PublishResult | BatchFailure] = []
        for index, message in enumerate(messages):
            try:
                results.append(await self._send(message))
            except _PublishError as error:
                results.append(BatchFailure(index, message, error))
        return BatchPublishResult(tuple(results))


class _ChaosOutbox(InMemoryOutbox):
    """An in-memory outbox whose marks fail now and then while ``chaos`` is on (before they apply)."""

    def __init__(self, rng: random.Random) -> None:
        super().__init__()
        self.rng = rng
        self.chaos = True

    async def mark_published(self, ids: Sequence[str]) -> None:
        if self.chaos and self.rng.random() < 0.1:
            raise RuntimeError("the database went away")
        await super().mark_published(ids)

    async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None:
        if self.chaos and self.rng.random() < 0.1:
            raise RuntimeError("the database went away")
        await super().mark_failed(record, error)


@settings(max_examples=examples(100), deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    seed=st.integers(min_value=0, max_value=2**32),
    standard=st.integers(min_value=0, max_value=8),
    groups=st.lists(st.integers(min_value=1, max_value=6), max_size=4),
    relays=st.integers(min_value=1, max_value=3),
    batch_size=st.integers(min_value=1, max_value=8),
)
def test_outbox_relays_publish_every_record_and_keep_fifo_order_under_faults(
    runner: asyncio.Runner, seed: int, standard: int, groups: list[int], relays: int, batch_size: int
) -> None:
    """Whatever fails, every record is published or given up, and a FIFO group goes out in order.

    Several relays share the outbox; their publishes fail, are sent but answered with an error, or
    are cancelled midway, and the store fails to record what happened. Then the faults stop and the
    relays run until the outbox is empty. Each record of a FIFO group is sent first after the
    records before it (it may be sent again later: a duplicate the queue deduplicates by its id),
    and a record is given up only after failing for good ``max_attempts`` times.
    """
    # A seeded generator rather than hypothesis's: its draws end a test case by raising inside the
    # relay's tasks.
    runner.run(_relay_under_faults(random.Random(seed), standard, groups, relays, batch_size))


async def _relay_under_faults(
    rng: random.Random, standard: int, groups: list[int], relays: int, batch_size: int
) -> None:
    client = memory_client()
    publisher = _ChaosPublisher(rng)
    outbox = _ChaosOutbox(rng)
    order: dict[str, list[str]] = {}
    queue = client.queue("outbox-standard")
    fifo = client.queue("outbox-groups.fifo")
    for n in range(standard):
        outbox.add(await queue.prepare({"n": n}))
    for group, size in enumerate(groups):
        for n in range(size):
            prepared = await fifo.prepare({"n": n}, group_id=f"g{group}")
            outbox.add(prepared)
            order.setdefault(f"g{group}", []).append(prepared.message_id)
    everything = {record.message.message_id for record in outbox.pending}
    workers = [
        OutboxRelay(cast("Client", publisher), outbox, batch_size=batch_size, max_attempts=2) for _ in range(relays)
    ]

    async def drive(relay: OutboxRelay, rounds: int) -> None:
        for _ in range(rounds):
            round_ = asyncio.ensure_future(relay.run_once())
            if publisher.chaos and rng.random() < 0.2:
                for _ in range(rng.randint(0, 6)):
                    await asyncio.sleep(0)
                round_.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await round_
            await asyncio.sleep(0)

    await asyncio.gather(*(drive(relay, 6) for relay in workers))
    publisher.chaos = outbox.chaos = False
    await asyncio.gather(*(settle for relay in workers for settle in list(relay._settling)))
    outbox._claimed.clear()  # the lease of what was sent and could not be marked runs out
    for _ in range(100):
        if not outbox.pending:
            break
        await asyncio.gather(*(drive(relay, 1) for relay in workers))
    await asyncio.gather(*(settle for relay in workers for settle in list(relay._settling)))

    assert outbox.pending == [], "records left behind"
    assert outbox.claimed == []
    abandoned = {record.message.message_id for record in outbox.abandoned}
    published = everything - abandoned  # no record is left pending
    assert published <= set(publisher.sent), "a record marked published was never sent"
    for message_id in abandoned:
        assert publisher.failed_for_good[message_id] >= 2, "given up before max_attempts failures for good"
    for group, ids in order.items():
        first_sends = list(dict.fromkeys(message_id for message_id in publisher.sent if message_id in ids))
        expected = [message_id for message_id in ids if message_id in first_sends]
        assert first_sends == expected, f"group {group} was sent out of order"
