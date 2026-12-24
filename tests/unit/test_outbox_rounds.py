"""What a round of an OutboxRelay takes on of the records it claimed, and how SqliteOutbox waits for its database."""

from __future__ import annotations

import asyncio
import itertools
import math
import sqlite3
from typing import TYPE_CHECKING, cast

import pytest

import fanferro
from fanferro.outbox import InMemoryOutbox, OutboxRecord, OutboxRelay, SqliteOutbox, _Round, _Trouble

if TYPE_CHECKING:
    from collections.abc import Sequence


async def _records(client: fanferro.Client, *of: str) -> list[OutboxRecord]:
    """Records for destinations named ``"queue"`` or ``"queue.fifo/group"``, with the ids 0, 1, and so on."""
    records: list[OutboxRecord] = []
    for number, name in enumerate(of):
        queue, _, group = name.partition("/")
        message = await client.queue(queue).prepare({"n": number}, group_id=group or None)
        records.append(OutboxRecord(str(number), message))
    return records


def _tried(relay: OutboxRelay, records: list[OutboxRecord]) -> list[int]:
    return [int(record.id) for record in _Round(relay, records)._attempted()]


def _in_trouble(relay: OutboxRelay, record: OutboxRecord, *, until: float = 0.0) -> None:
    name = relay._destination(record)
    relay._troubles[name] = _Trouble(name, since=0.0, until=until)


async def test_a_round_publishes_a_batch_and_one_record_for_each_destination_in_trouble(
    memory_client: fanferro.Client,
) -> None:
    relay = OutboxRelay(memory_client, InMemoryOutbox(), batch_size=2)
    async with memory_client:
        records = await _records(memory_client, "dead", "works", "dead", "works", "works", "works")
        assert _tried(relay, records) == [0, 1]
        _in_trouble(relay, records[0])
        assert _tried(relay, records) == [0, 1, 3], "the one that tries a destination takes no place of the others"


async def test_a_group_goes_on_only_from_its_first_record(memory_client: fanferro.Client) -> None:
    relay = OutboxRelay(memory_client, InMemoryOutbox(), batch_size=3)
    async with memory_client:
        records = await _records(memory_client, "dead.fifo/a", "dead.fifo/a", "works.fifo/a", "works.fifo/a", "works")
        _in_trouble(relay, records[0])
        assert _tried(relay, records) == [0, 2, 3, 4]


@pytest.mark.parametrize(
    ("destinations", "refused", "expected"),
    [
        (["dead", "dead", "dead"], [], [0, 1, 2, 0]),
        (["dead", "dead", "dead"], [0], [1, 2, 1, 2]),
        (["dead.fifo/a", "dead.fifo/a", "dead.fifo/b"], [0], [2, 2, 2]),  # 1 must not go before 0
        (["dead.fifo/a", "dead.fifo/a"], [0], [0, 0]),  # there is no other
    ],
    ids=["in turns", "not the refused", "nor those behind it", "unless there is no other"],
)
async def test_what_a_destination_in_trouble_is_tried_with(
    memory_client: fanferro.Client, destinations: list[str], refused: list[int], expected: list[int]
) -> None:
    relay = OutboxRelay(memory_client, InMemoryOutbox())
    async with memory_client:
        records = await _records(memory_client, *destinations)
        _in_trouble(relay, records[0])
        relay._failures = {str(number): 1 for number in refused}
        assert [_tried(relay, records) for _ in expected] == [[number] for number in expected]


@pytest.mark.parametrize("names", [["works", "dead"], ["dead", "works"]])
async def test_a_destination_that_accepts_one_record_and_not_another_is_in_no_trouble(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch, names: list[str]
) -> None:
    store = InMemoryOutbox()
    publish_prepared = memory_client.publish_prepared

    async def publish(message: fanferro.PreparedMessage) -> fanferro.PublishResult:
        if message.group_id == "refused":
            raise fanferro.ThrottledError("slow down")
        return await publish_prepared(message)

    monkeypatch.setattr(memory_client, "publish_prepared", publish)
    async with memory_client:
        store.add(await memory_client.queue("works.fifo").prepare({}, group_id="accepted"))
        for name in names:
            store.add(await memory_client.queue(f"{name}.fifo").prepare({}, group_id="refused"))
        relay = OutboxRelay(memory_client, store)
        assert await relay.run_once() == 1
        assert [trouble.name for trouble in relay._troubles.values()] == ["dead.fifo"]


class _NoRelease:
    """A store without the optional ``release``, and what it was told of records that were not published."""

    def __init__(self) -> None:
        self.inner = InMemoryOutbox()
        self.claim_batch = self.inner.claim_batch
        self.mark_published = self.inner.mark_published
        self.mark_abandoned = self.inner.mark_abandoned
        self.told: list[str] = []

    async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None:
        self.told.append(record.id)
        await self.inner.mark_failed(record, error)


async def test_a_store_without_release_gets_back_one_record_of_each_destination_in_trouble(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A write for each record that waits, in every round, would be many. The others come back as their claims end.
    async def hangs(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
        await asyncio.Event().wait()
        raise AssertionError

    monkeypatch.setattr(memory_client, "publish_prepared_batch", hangs)
    store = _NoRelease()
    async with memory_client:
        relay = OutboxRelay(memory_client, store, round_timeout=0.1)
        ids = [
            store.inner.add(record.message) for record in await _records(memory_client, "dead", "dead", "slow", "slow")
        ]
        _in_trouble(relay, store.inner.pending[0], until=math.inf)
        relay._state = "running"  # by hand, it would try each destination
        relay._task = asyncio.current_task()
        assert await relay.run_once() == 0
        relay._state = "created"
    assert store.told == [ids[0], ids[2]]


def test_a_pause_is_longer_after_a_slow_try_for_the_sake_of_others() -> None:
    def due(took: float, wait: float, *, accepted: int, others: bool) -> float:
        trouble = _Trouble("dead", since=0.0, until=100.0 + wait, wait=wait, took=took, accepted=5)
        return trouble.due(accepted, others=others) - 100.0

    assert due(20.0, 4.0, accepted=5, others=False) == 4.0, "nothing else works"
    assert due(20.0, 4.0, accepted=5, others=True) == 40.0, "twice what the try took"
    assert due(20.0, 4.0, accepted=6, others=False) == 40.0
    assert due(1.0, 4.0, accepted=6, others=True) == 4.0, "never shorter"


class _Database:
    """A connection to a database whose write lock others hold until ``free``, on a clock of its own."""

    def __init__(self, free: float = 0.0, code: int = sqlite3.SQLITE_BUSY, taken_again: float | None = None) -> None:
        self.now = 1000.0
        self.free = self.now + free
        self.taken_again = taken_again
        """For how long somebody takes the lock each time it is given back."""
        self.code = code
        self.asked: list[float] = []
        self.began: list[float] = []
        self.pragma = ""

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        assert seconds >= 0
        self.now += seconds

    def execute(self, statement: str) -> None:
        if statement == "BEGIN IMMEDIATE":
            assert len(self.asked) < 5000, "this never ends"
            self.asked.append(self.now - 1000)
            if self.now < self.free:
                error = sqlite3.OperationalError("database is locked")
                error.sqlite_errorcode = self.code
                raise error
            self.began.append(self.now - 1000)
        elif statement.startswith("PRAGMA busy_timeout"):
            self.pragma = statement.rpartition(" ")[2]
        else:
            assert statement == "ROLLBACK"
            if self.taken_again is not None:
                self.free = self.now + self.taken_again


def _begin(monkeypatch: pytest.MonkeyPatch, database: _Database, timeout: float = 30.0) -> _Database:
    monkeypatch.setattr("fanferro.outbox.time", database)
    SqliteOutbox("unused.db", timeout=timeout)._begin(cast("sqlite3.Connection", database))
    return database


def test_a_free_database_is_written_to_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    database = _begin(monkeypatch, _Database())
    assert (database.asked, database.began, database.pragma) == ([0], [0], "30000")
    assert _begin(monkeypatch, _Database(), timeout=1e9).pragma == str(2**31 - 1), "SQLite takes no more"


def test_a_store_asks_for_a_lock_more_often_the_longer_it_waits(monkeypatch: pytest.MonkeyPatch) -> None:
    database = _begin(monkeypatch, _Database(free=5.0))
    pauses = [later - earlier for earlier, later in itertools.pairwise(database.asked) if later <= 5.0]
    assert pauses[0] == pytest.approx(0.001), "the lock may be held for an instant only"
    assert max(pauses) <= 0.1
    asked_at_4 = next(n for n, at in enumerate(database.asked) if at >= 4.0)
    assert pauses[asked_at_4] == pytest.approx(0.004, abs=0.0005)
    assert database.began[0] <= 5.005
    # It leaves the lock to those that look every 100 ms. Nobody took it.
    assert [at - database.began[0] for at in database.began] == pytest.approx([0, 0.11])


def test_a_store_lets_others_go_first_twice(monkeypatch: pytest.MonkeyPatch) -> None:
    database = _begin(monkeypatch, _Database(free=1.0, taken_again=0.5))
    assert len(database.began) == 3, "however often others take the lock"


def test_a_store_that_waited_for_a_moment_stays_away_no_longer_than_that(monkeypatch: pytest.MonkeyPatch) -> None:
    database = _begin(monkeypatch, _Database(free=0.02))
    first, *others = database.began
    assert len(others) == 1, "nobody took the lock meanwhile"
    assert 0 < others[0] - first <= first


@pytest.mark.parametrize("timeout", [0.0, 0.5, 3.0])
def test_a_store_gives_up_after_its_timeout(monkeypatch: pytest.MonkeyPatch, timeout: float) -> None:
    database = _Database(free=1e9)
    with pytest.raises(sqlite3.OperationalError, match="locked"):
        _begin(monkeypatch, database, timeout)
    assert database.now - 1000 == pytest.approx(timeout)


def test_a_lock_that_came_late_is_kept(monkeypatch: pytest.MonkeyPatch) -> None:
    database = _begin(monkeypatch, _Database(free=2.95), timeout=3.0)
    assert len(database.began) == 1, "no time is left to let others go first"


def test_only_a_lock_is_waited_for(monkeypatch: pytest.MonkeyPatch) -> None:
    database = _Database(free=1.0, code=sqlite3.SQLITE_READONLY)
    with pytest.raises(sqlite3.OperationalError):
        _begin(monkeypatch, database)
    assert database.asked == [0]
    assert _begin(monkeypatch, _Database(free=1.0, code=sqlite3.SQLITE_BUSY_SNAPSHOT)).began, "a kind of being busy"
