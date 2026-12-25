"""fanferro.testing.check_outbox_store: passes good stores, and names the rule a broken one breaks."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import gc
import json
import pickle
import re
import sqlite3
import threading
import time
import types
from collections.abc import Awaitable, Callable, Coroutine, Sequence
from pathlib import Path
from typing import Any

import pytest

import fanferro
from fanferro.outbox import InMemoryOutbox, OutboxRecord, OutboxStore, SqliteOutbox
from fanferro.testing import OutboxContractError, check_outbox_store

LEASE = 0.5
"""For broken stores: the check polls more often with a short lease, so that races show."""
ROOMY_LEASE = 2
"""For stores that must pass: the check is inconclusive when a relay holds records for half its lease, as on a
busy CI runner."""


async def check(store: InMemoryOutbox, *, lease: float = LEASE, relays: int = 3) -> None:
    await check_outbox_store(lambda: store, store.add, lease=lease, relays=relays)


async def broken(new_store: Callable[[], InMemoryOutbox], *, lease: float = LEASE) -> OutboxContractError:
    return await breaks(lambda: check(new_store(), lease=lease))


async def breaks(checked: Callable[[], Coroutine[Any, Any, None]]) -> OutboxContractError:
    """The error of a check that fails, which begins with a new store each time."""
    for again in (True, True, True, False):
        with pytest.raises((OutboxContractError, fanferro.ConfigurationError)) as failure:
            await checked()
        if isinstance(failure.value, OutboxContractError):
            break
        # The machine was busy for half a lease: the check says so, rather than blame the store.
        assert again
        assert "the check is inconclusive" in str(failure.value)
    assert isinstance(failure.value, OutboxContractError)
    text = str(failure.value)
    assert text.startswith(f'the outbox store breaks the rule "{failure.value.rule}": ')
    assert "\nThe rule: " in text
    return failure.value


@pytest.mark.parametrize("relays", [2, 5])
async def test_the_in_memory_store_keeps_the_contract(relays: int) -> None:
    store = InMemoryOutbox(lease=ROOMY_LEASE)
    await check(store, lease=ROOMY_LEASE, relays=relays)
    assert store.pending == []
    assert len(store.abandoned) == 1


async def test_a_store_without_release_keeps_the_contract() -> None:
    class NoRelease:
        """The four methods of the protocol."""

        def __init__(self) -> None:
            self.inner = InMemoryOutbox(lease=ROOMY_LEASE)
            self.claim_batch = self.inner.claim_batch
            self.mark_published = self.inner.mark_published
            self.mark_failed = self.inner.mark_failed
            self.mark_abandoned = self.inner.mark_abandoned

    store = NoRelease()
    typed: OutboxStore = store
    await check_outbox_store(lambda: typed, store.inner.add, lease=ROOMY_LEASE)


# -- broken stores -----------------------------------------------------------------------------


class _NoGroupRule(InMemoryOutbox):
    """SKIP LOCKED or a lease per row, and nothing about FIFO groups."""

    async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
        now = time.monotonic()
        free = [r for key, r in self._pending.items() if self._claimed.get(key, 0) <= now][:limit]
        self._claimed.update(dict.fromkeys((r.id for r in free), now + self.lease))
        return free


async def test_no_group_rule() -> None:
    error = await broken(lambda: _NoGroupRule(lease=LEASE))
    assert error.rule == "one relay per FIFO group"
    assert "relay 2 claimed a-2, a-3 while relay 1 held a-1 of the same group" in str(error)
    assert "a second relay would send its later records before the earlier ones" in str(error)


class _RacyGroupRule(InMemoryOutbox):
    """Looks for busy groups first and claims afterwards: two claims at once both find one free."""

    async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
        now = time.monotonic()
        held = [self._pending[k] for k, until in self._claimed.items() if until > now and k in self._pending]
        busy = {record.message.fifo_group for record in held} - {None}
        await asyncio.sleep(0.002)
        free = [
            r
            for key, r in self._pending.items()
            if self._claimed.get(key, 0) <= now and r.message.fifo_group not in busy
        ][:limit]
        self._claimed.update(dict.fromkeys((r.id for r in free), now + self.lease))
        return free


async def test_a_group_rule_with_a_race_shows_with_several_relays() -> None:
    error = await broken(lambda: _RacyGroupRule(lease=LEASE))
    assert error.rule == "one relay per FIFO group"


async def test_claims_that_race_are_told_from_claims_that_hold_nothing() -> None:
    class Racy(InMemoryOutbox):
        """Reads what is free, and claims it a moment later."""

        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            records = await super().claim_batch(limit)
            claims = {r.id: self._claimed[r.id] for r in records}
            await self.release(records)
            await asyncio.sleep(0.002)
            self._claimed.update((key, until) for key, until in claims.items() if key in self._pending)
            return records

    error = await broken(lambda: Racy(lease=LEASE))
    assert error.rule == "exclusive claims"
    assert "ran at the same time: let the store take claims one at a time, under a lock" in str(error)


async def test_a_lease_that_never_ends() -> None:
    error = await broken(lambda: InMemoryOutbox(lease=3600))
    assert error.rule == "claims end"
    assert "relay 1 died with c-2, standard-10 claimed" in str(error)
    assert "though the lease is 0.5 s" in str(error)


async def test_records_lost_when_a_relay_dies_mid_batch() -> None:
    class Store(InMemoryOutbox):
        """Takes a claim that ran out for a record that was sent."""

        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            for key, until in self._claimed.items():
                if until <= time.monotonic():
                    self._pending.pop(key, None)
            return await super().claim_batch(limit)

    error = await broken(lambda: Store(lease=LEASE))
    assert error.rule == "claims end"
    # Which one it notices first depends on how busy the machine is.
    assert re.search(r"relay \d claimed .+, but not .+ before it, which a relay had claimed that died", str(error))


async def test_a_lost_release() -> None:
    class Store(InMemoryOutbox):
        async def release(self, records: Sequence[OutboxRecord]) -> None:
            pass

    error = await broken(lambda: Store(lease=LEASE))
    assert error.rule == "releases are not attempts"
    assert "returned nothing, not a-2, a-3" in str(error)


async def test_a_release_that_counts_an_attempt() -> None:
    class Store(InMemoryOutbox):
        async def release(self, records: Sequence[OutboxRecord]) -> None:
            for record in records:
                await self.mark_failed(record, RuntimeError())

    error = await broken(lambda: Store(lease=LEASE))
    assert error.rule == "releases are not attempts"
    assert "a-2 has 2 attempts, not 1" in str(error)


async def test_published_twice() -> None:
    class Store(InMemoryOutbox):
        async def mark_published(self, ids: Sequence[str]) -> None:
            for identifier in ids:
                self._claimed.pop(identifier, None)  # and forgets to mark them

    error = await broken(lambda: Store(lease=LEASE))
    assert error.rule == "published for good"
    assert "relay 1 claimed order-1 after it was marked published" in str(error)


async def test_marking_twice_raises_or_loses_the_other_ids() -> None:
    class Raises(InMemoryOutbox):
        async def mark_published(self, ids: Sequence[str]) -> None:
            for identifier in ids:
                del self._pending[identifier]

    error = await broken(lambda: Raises(lease=LEASE))
    assert error.rule == "marking twice is harmless"
    assert "mark_published() with an id marked before raised KeyError" in str(error)
    assert isinstance(error.__cause__, KeyError)

    class Skips(InMemoryOutbox):
        async def mark_published(self, ids: Sequence[str]) -> None:
            if all(identifier in self._pending for identifier in ids):  # a row count that must match
                await super().mark_published(ids)
            else:
                for identifier in ids:
                    self._claimed.pop(identifier, None)

    error = await broken(lambda: Skips(lease=LEASE))
    assert error.rule == "marking twice is harmless"
    assert "relay 1 claimed standard-4 after it was marked published" in str(error)


async def test_the_order_within_a_group() -> None:
    class NewestFirst(InMemoryOutbox):
        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            self._pending = dict(reversed(self._pending.items()))
            try:
                return await super().claim_batch(limit)
            finally:
                self._pending = dict(reversed(self._pending.items()))

    error = await broken(lambda: NewestFirst(lease=LEASE))
    assert error.rule == "oldest first"
    assert "relay 1 claimed order-12, order-11," in str(error)
    assert "whose pending records were, in order, order-1, order-2," in str(error)

    class Unordered(InMemoryOutbox):
        """UPDATE ... RETURNING keeps no order."""

        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            records = await super().claim_batch(limit)
            return records if len(records) > 2 else records[::-1]

    error = await broken(lambda: Unordered(lease=LEASE))
    assert error.rule == "oldest first"
    assert "claim_batch(2) returned standard-2, standard-1, not standard-1, standard-2" in str(error)

    class NumbersAsText(InMemoryOutbox):
        """ORDER BY id::text, or a sort of OutboxRecord.id: 1, 10, 11, 12, 2..."""

        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            records = await super().claim_batch(limit)
            return sorted(records, key=lambda record: str(int(record.id)))

    error = await broken(lambda: NumbersAsText(lease=LEASE))
    assert error.rule == "oldest first"
    assert "relay 1 claimed order-1, order-10, order-11, order-12, order-2," in str(error)
    assert "as a number" in str(error)

    class FailedLast(InMemoryOutbox):
        """A failed record goes to the end of the queue."""

        async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None:
            await super().mark_failed(record, error)
            self._pending[record.id] = self._pending.pop(record.id)

    error = await broken(lambda: FailedLast(lease=LEASE))
    assert error.rule == "oldest first"
    assert "relay 2 claimed a-3, a-2 of a FIFO group" in str(error)


async def test_a_limit_that_is_ignored_or_applied_before_the_group_rule() -> None:
    class Ignores(InMemoryOutbox):
        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            return await super().claim_batch(1000)

    error = await broken(lambda: Ignores(lease=LEASE))
    assert (error.rule, "claim_batch(2) returned 3 records" in str(error)) == ("oldest first", True)

    class LimitFirst(InMemoryOutbox):
        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            now = time.monotonic()
            free = [key for key in self._pending if self._claimed.get(key, 0) <= now][:limit]
            behind = {
                key: self._pending.pop(key)
                for key in list(self._pending)
                if key not in free and key not in self._claimed
            }
            try:
                return await super().claim_batch(limit)
            finally:
                self._pending |= behind

    error = await broken(lambda: LimitFirst(lease=LEASE))
    assert error.rule == "a busy group holds up no other"
    assert "returned nothing, not b-1, standard-5" in str(error)


async def test_claims_that_hold_nothing() -> None:
    class Store(InMemoryOutbox):
        """FOR UPDATE SKIP LOCKED in a transaction that ends with the call."""

        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            records = await super().claim_batch(limit)
            self._claimed.clear()
            return records

    error = await broken(lambda: Store(lease=LEASE))
    assert error.rule == "exclusive claims"
    assert "relay 2 claimed standard-1 while relay 1 held it.\n" in str(error)


async def test_failed_attempts() -> None:
    class Keeps(InMemoryOutbox):
        async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None:
            until = self._claimed[record.id]
            await super().mark_failed(record, error)
            self._claimed[record.id] = until

    error = await broken(lambda: Keeps(lease=LEASE))
    assert error.rule == "failed attempts are released and counted"
    assert "returned nothing, not a-2, a-3" in str(error)

    class Counts(InMemoryOutbox):
        async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None:
            await self.release([record])

    error = await broken(lambda: Counts(lease=LEASE))
    assert error.rule == "failed attempts are released and counted"
    assert "a-2 has 0 attempts, not 1" in str(error)


async def test_a_record_lost_when_its_attempt_fails() -> None:
    class GivesUp(InMemoryOutbox):
        async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None:
            await self.mark_abandoned(record, error)

    error = await broken(lambda: GivesUp(lease=LEASE))
    assert error.rule == "failed attempts are released and counted"
    assert "relay 2 claimed a-3, but not a-2 before it, which was marked failed" in str(error)


@pytest.mark.parametrize("most", [3, 5, 25])
async def test_a_cap_on_the_attempts(most: int) -> None:
    class Capped(InMemoryOutbox):
        """``WHERE attempts < 5``: a throttled record is never published, and nobody hears of it."""

        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            capped = {key: r for key, r in self._pending.items() if r.attempts >= most}
            self._pending = {key: r for key, r in self._pending.items() if key not in capped}
            try:
                return await super().claim_batch(limit)
            finally:
                self._pending |= capped

    error = await broken(lambda: Capped(lease=LEASE))
    assert error.rule == "failed attempts are released and counted"
    assert f"returned nothing, not e-1 (it was marked failed {most} times)" in str(error)


async def test_a_release_of_every_claim() -> None:
    class Store(InMemoryOutbox):
        """``UPDATE outbox SET claimed_until = NULL``, and no WHERE."""

        async def release(self, records: Sequence[OutboxRecord]) -> None:
            self._claimed.clear()

    error = await broken(lambda: Store(lease=LEASE))
    assert error.rule == "exclusive claims"
    assert "relay 2 claimed e-1 while relay 1 held it (relay 2 had released f-1, and must release nothing" in str(error)


async def test_claims_that_do_not_hold_for_their_own_relay() -> None:
    class Relay:
        """Hands a relay its own claims again, as ``WHERE claimed_by = $me OR claimed_until < now()`` does."""

        def __init__(self, shared: InMemoryOutbox) -> None:
            self.shared = shared
            self.mine: set[str] = set()
            self.mark_published = shared.mark_published
            self.mark_failed = shared.mark_failed
            self.mark_abandoned = shared.mark_abandoned

        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            for identifier in self.mine:
                self.shared._claimed.pop(identifier, None)
            records = await self.shared.claim_batch(limit)
            self.mine = {record.id for record in records}
            return records

    async def checked() -> None:
        shared = InMemoryOutbox(lease=LEASE)
        await check_outbox_store(lambda: Relay(shared), shared.add, lease=LEASE)

    error = await breaks(checked)
    assert error.rule == "exclusive claims"
    assert "relay 1 claimed standard-1 while relay 1 held it" in str(error)


class _Reading(InMemoryOutbox):
    """Reads each message when it is claimed, as a store on a database does.

    ``unreadable`` is what it does with one it cannot read: ``raise``, ``skip`` it without a claim of its own,
    ``forget the group`` behind it, ``give up``, ``never again``, or ``keep`` its claim, which is right.
    """

    def __init__(self, unreadable: str, lease: float = LEASE) -> None:
        super().__init__(lease=lease)
        self.unreadable = unreadable

    async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
        records: list[OutboxRecord] = []
        held: set[str] = set()
        for record in await super().claim_batch(limit):
            group = record.message.fifo_group
            if group in held:
                continue
            try:
                message = fanferro.PreparedMessage.from_json(record.message.to_json())
            except ValueError:
                if self.unreadable == "raise":
                    raise
                if self.unreadable == "give up":
                    await self.mark_abandoned(record, ValueError("unreadable"))
                    continue
                if self.unreadable == "skip":
                    await self.release([record])
                if self.unreadable == "never again":
                    self._claimed[record.id] = time.monotonic() + 3600
                if group is not None and self.unreadable != "forget the group":
                    held.add(group)
            else:
                records.append(dataclasses.replace(record, message=message))
        return records


async def test_a_store_that_keeps_the_claim_of_an_unreadable_record_keeps_the_contract() -> None:
    store = _Reading("keep", ROOMY_LEASE)
    await check(store, lease=ROOMY_LEASE)
    assert store.pending == [], "published once they could be read"


@pytest.mark.parametrize(
    ("unreadable", "what"),
    [
        ("raise", "claim_batch() raised ValueError: unsupported prepared message version"),
        (
            "skip",
            "claim_batch(3) did not return d-1, standard-9 in 6 calls, while standard-6, standard-7, standard-8, d-2",
        ),
        (
            "forget the group",
            "relay 1 claimed d-1, d-3, but not d-2 before it in the group, whose message cannot be read",
        ),
        ("give up", "relay 1 claimed d-1, d-3, but not d-2 before it in the group, whose message cannot be read"),
        ("never again", "standard-6, standard-7, standard-8, d-2, d-3 cannot be claimed"),
    ],
)
async def test_unreadable_records(unreadable: str, what: str) -> None:
    error = await broken(lambda: _Reading(unreadable))
    assert error.rule == "an unreadable record stops no other"
    assert what in str(error)


async def test_records_given_up() -> None:
    class Retries(InMemoryOutbox):
        async def mark_abandoned(self, record: OutboxRecord, error: BaseException) -> None:
            await self.mark_failed(record, error)

    error = await broken(lambda: Retries(lease=LEASE))
    assert error.rule == "given up for good"
    assert "relay 1 claimed a-2 after it was marked given up" in str(error)

    class Denies(InMemoryOutbox):
        """The relay would not report the record."""

        async def mark_abandoned(self, record: OutboxRecord, error: BaseException) -> bool:
            await super().mark_abandoned(record, error)
            return False

    error = await broken(lambda: Denies(lease=LEASE))
    assert error.rule == "given up for good"
    assert "mark_abandoned() returned False for a-2, whose claim relay 2 held" in str(error)

    class Holds(InMemoryOutbox):
        """The claim of the abandoned row still blocks its group."""

        async def mark_abandoned(self, record: OutboxRecord, error: BaseException) -> None:
            self.blocked = record.message.fifo_group

        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            if hasattr(self, "blocked"):
                return []
            return await super().claim_batch(limit)

    error = await broken(lambda: Holds(lease=LEASE))
    assert error.rule == "given up for good"
    assert "returned nothing, not a-3" in str(error)


async def test_messages_that_change() -> None:
    class Store(InMemoryOutbox):
        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            records = await super().claim_batch(limit)
            return [dataclasses.replace(r, message=dataclasses.replace(r.message, delay=None)) for r in records]

    error = await broken(lambda: Store(lease=LEASE))
    assert error.rule == "messages come back unchanged"


async def test_calls_that_raise_or_hang(monkeypatch: pytest.MonkeyPatch) -> None:
    class Locked(InMemoryOutbox):
        """Works alone, but not when several relays call it."""

        calls = 0

        async def mark_published(self, ids: Sequence[str]) -> None:
            self.calls += 1
            if self.calls > 1:
                self.calls -= 1
                raise sqlite3.OperationalError("database is locked")
            await asyncio.sleep(0.02)  # with 5 ms, the relays did not meet here in 1 of 190 runs
            self.calls -= 1
            await super().mark_published(ids)

    error = await broken(lambda: Locked(lease=LEASE))
    assert error.rule == "calls succeed"
    assert "raised OperationalError: database is locked" in str(error)
    assert isinstance(error.__cause__, sqlite3.OperationalError)

    class Collapses(InMemoryOutbox):
        """Fails one of two calls at the same time, and then the other with an error of its own."""

        waiting = False
        failed = asyncio.Event()

        async def mark_published(self, ids: Sequence[str]) -> None:
            if self.waiting:
                self.failed.set()
                raise sqlite3.OperationalError("disk I/O error")
            self.waiting = True
            try:
                await asyncio.wait_for(self.failed.wait(), 0.05)
            except TimeoutError:  # no other call came
                return await super().mark_published(ids)
            finally:
                self.waiting = False
            raise ConnectionError("the server is gone")

    error = await broken(lambda: Collapses(lease=LEASE))
    assert "raised OperationalError: disk I/O error" in str(error)
    assert isinstance(error.__cause__, sqlite3.OperationalError), "the error that broke the rule, not the last one"

    class Waits(InMemoryOutbox):
        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            if self.claimed:  # FOR UPDATE without SKIP LOCKED
                await asyncio.Event().wait()
            return await super().claim_batch(limit)

    monkeypatch.setattr("fanferro._outbox_contract._CALL_TIMEOUT", 0.3)
    error = await broken(lambda: Waits(lease=LEASE))
    assert error.rule == "calls succeed"
    assert "claim_batch() did not return within" in str(error)


# -- how it is used ----------------------------------------------------------------------------


async def test_the_outbox_must_be_empty() -> None:
    store = InMemoryOutbox(lease=LEASE)
    client = fanferro.testing.memory_client()
    async with client:
        identifier = store.add(await client.queue("real").prepare({"n": 1}))
    with pytest.raises(
        fanferro.ConfigurationError, match=f"returned record '{identifier}', which this check did not add"
    ):
        await check(store)
    assert [record.id for record in store.pending] == [identifier]
    assert store.pending[0].attempts == 0
    assert store.claimed == []


async def test_a_lease_too_short_for_the_store_is_not_called_a_broken_rule() -> None:
    class Slow(InMemoryOutbox):
        async def mark_published(self, ids: Sequence[str]) -> None:
            await asyncio.sleep(0.25)
            await super().mark_published(ids)

        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            await asyncio.sleep(0.25)
            return await super().claim_batch(limit)

    with pytest.raises(fanferro.ConfigurationError, match=r"inconclusive.*longer lease, such as 5 s, both"):
        await check(Slow(lease=0.2), lease=0.2)


async def test_arguments_are_checked() -> None:
    with pytest.raises(ValueError, match="lease must be more than 0"):
        await check(InMemoryOutbox(), lease=0)
    with pytest.raises(ValueError, match="relays must be at least 2"):
        await check(InMemoryOutbox(), relays=1)
    with pytest.raises(ValueError, match="lease must be more than 0"):
        InMemoryOutbox(lease=0)


def test_the_error_pickles() -> None:
    error = OutboxContractError("claims end", "nothing came back")
    copy = pickle.loads(pickle.dumps(error))
    assert (type(copy), copy.rule, str(copy)) == (OutboxContractError, "claims end", str(error))
    assert isinstance(error, AssertionError)


# -- SqliteOutbox ------------------------------------------------------------------------------


@pytest.fixture
def database(tmp_path: Path) -> Path:
    return tmp_path / "app.db"


def _adder(path: Path) -> Callable[[fanferro.PreparedMessage], None]:
    """Adds messages the way an application does: its own connection, in its transaction."""

    def add(message: fanferro.PreparedMessage) -> None:
        with sqlite3.connect(path) as db:
            SqliteOutbox(path).add(db, message)
        db.close()

    return add


async def test_the_sqlite_store_keeps_the_contract(database: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    connect = sqlite3.connect

    def without_fsync(path: str | Path, timeout: float = 30, **options: Any) -> sqlite3.Connection:
        """Commits write to the file but do not wait for the disk, which takes seconds on some CI runners."""
        db = connect(path, timeout=30, **options)
        db.execute("PRAGMA synchronous = OFF")
        db.execute(f"PRAGMA busy_timeout = {round(timeout * 1000)}")
        return db

    monkeypatch.setattr(sqlite3, "connect", without_fsync)
    await SqliteOutbox(database).create_table()
    await check_outbox_store(lambda: SqliteOutbox(database, lease=5), _adder(database), lease=5)
    with sqlite3.connect(database) as db:
        rows = db.execute("SELECT abandoned, attempts, error FROM outbox").fetchall()
    db.close()
    assert rows == [(1, 2, "ThrottledError: Rate exceeded (simulated by check_outbox_store)")]


@pytest.mark.parametrize("waiting", ["relay", "application"])
async def test_no_writer_starves_while_sqlite_relays_commit_slowly(database: Path, waiting: str) -> None:
    """SQLite gives its write lock to whoever looks first, and those that wait look every 100 ms."""
    commits = 0

    class SlowDisk(SqliteOutbox):
        async def _run(self, work: Callable[[sqlite3.Connection], object]) -> None:
            def slowly(db: sqlite3.Connection) -> None:
                nonlocal commits
                work(db)
                time.sleep(0.12)  # holds the lock, as a commit that waits for the disk
                commits += 1

            await super()._run(slowly)

    async def busy() -> None:
        relay = SlowDisk(database)
        while True:
            await relay.claim_batch(1)

    def write() -> None:
        with contextlib.closing(sqlite3.connect(database, timeout=30)) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS orders (id TEXT)")
            db.execute("INSERT INTO orders VALUES ('o-1')")

    await SqliteOutbox(database).create_table()
    relays = [asyncio.ensure_future(busy()) for _ in range(2)]
    overtaken = []
    try:
        for _ in range(6):
            await asyncio.sleep(0.05)  # the relays are at it
            before = commits
            await (SqliteOutbox(database).claim_batch(1) if waiting == "relay" else asyncio.to_thread(write))
            overtaken.append(commits - before)
    finally:
        for relay in relays:
            relay.cancel()
        await asyncio.gather(*relays, return_exceptions=True)
    assert max(overtaken) <= 15, overtaken


async def _prepared(count: int) -> list[fanferro.PreparedMessage]:
    client = fanferro.testing.memory_client()
    async with client:
        queue = client.queue("sqlite")
        return [await queue.prepare({"n": n}) for n in range(count)]


async def test_sqlite_rows_commit_with_the_application(database: Path) -> None:
    outbox = SqliteOutbox(str(database), table="messages_out")
    await outbox.create_table()
    await outbox.create_table()
    first, second = await _prepared(2)
    db = sqlite3.connect(database)
    outbox.add(db, first)
    db.rollback()
    outbox.add(db.cursor(), second)
    db.commit()
    db.close()
    assert [record.id for record in await outbox.claim_batch(10)] == [second.message_id]


async def test_sqlite_given_up_records_can_be_published_after_all(database: Path) -> None:
    outbox = SqliteOutbox(database)
    await outbox.create_table()
    (message,) = await _prepared(1)
    _adder(database)(message)
    (record,) = await outbox.claim_batch(1)
    await outbox.mark_abandoned(record, ValueError("too large"))
    assert await outbox.claim_batch(1) == []
    db = sqlite3.connect(database)
    assert db.execute("SELECT attempts, error FROM outbox WHERE abandoned = 1").fetchall() == [
        (1, "ValueError: too large")
    ]
    with db:
        db.execute("UPDATE outbox SET abandoned = 0")
    db.close()
    assert [(r.id, r.attempts) for r in await outbox.claim_batch(1)] == [(record.id, 1)]


async def test_an_unreadable_sqlite_row_stops_no_other(
    database: Path, memory_client: fanferro.Client, caplog: pytest.LogCaptureFixture
) -> None:
    # As while a deployment replaces a relay whose version of fanferro reads no newer messages.
    standard, fifo = memory_client.queue("unreadable"), memory_client.queue("unreadable.fifo")
    outbox = SqliteOutbox(database)
    await outbox.create_table()
    add = _adder(database)
    async with memory_client:
        prepared = [await standard.prepare({"n": n}) for n in range(5)]
        prepared += [await fifo.prepare({"n": n}, group_id=group) for group in "ab" for n in range(3)]
        for message in prepared:
            add(message)
        ids = [message.message_id for message in prepared]
        unreadable = {ids[0]: '{"version": 2}', ids[1]: "null", ids[2]: "{", ids[6]: '{"version": 1}'}
        with contextlib.closing(sqlite3.connect(database)) as db, db:
            db.executemany("UPDATE outbox SET message = ? WHERE id = ?", [(m, i) for i, m in unreadable.items()])
        # Batches of three: the first holds nothing else, and the claim looks behind them.
        relay = fanferro.outbox.OutboxRelay(memory_client, outbox, batch_size=3)
        assert [await relay.run_once() for _ in range(5)] == [3, 1, 2, 0, 0]
        logged = [r.getMessage() for r in caplog.records if r.name == "fanferro.outbox"]
        assert [next(i for i in ids if i in text) for text in logged] == list(unreadable), "each once a lease"
        assert ["its FIFO group waits" in text for text in logged] == [False, False, False, True]
        with contextlib.closing(sqlite3.connect(database)) as db, db:
            left = db.execute("SELECT id, attempts, abandoned FROM outbox ORDER BY seq").fetchall()
            assert left == [(ids[n], 0, 0) for n in (0, 1, 2, 6, 7)]
            # The lease runs out, and the relay of the new version is there.
            db.executemany(
                "UPDATE outbox SET message = ? WHERE id = ?", [(m.to_json(), m.message_id) for m in prepared]
            )
            db.execute("UPDATE outbox SET claimed_until = 0")
        assert [await relay.run_once() for _ in range(3)] == [3, 2, 0]
        received = [(m.group_id, m.json()["n"]) for m in await fanferro.testing.drain(fifo)]
        assert sorted(received) == [(group, n) for group in "ab" for n in range(3)]
        assert [n for group, n in received if group == "a"] == [0, 1, 2]


def _damage(database: Path, ids: Sequence[str]) -> None:
    with contextlib.closing(sqlite3.connect(database)) as db, db:
        db.executemany("UPDATE outbox SET message = '{}' WHERE id = ?", [(identifier,) for identifier in ids])


async def test_a_sqlite_claim_looks_behind_the_rows_it_cannot_read(
    database: Path, memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The relay pauses after an empty claim: with enough such rows, the others were not reached before
    # the claims of the first ones ended.
    queue = memory_client.queue("behind")
    now, seconds = 0.0, 0.0
    # The store's clock, except for leases: how long a transaction takes does not depend on the disk.
    clock = types.SimpleNamespace(monotonic=lambda: now, time=time.time, sleep=time.sleep)
    monkeypatch.setattr("fanferro.outbox.time", clock)

    class Clocked(SqliteOutbox):
        async def _run(self, work: Callable[[sqlite3.Connection], object]) -> None:
            nonlocal now
            await super()._run(work)
            now += seconds

    outbox = Clocked(database)
    await outbox.create_table()
    add = _adder(database)
    async with memory_client:
        prepared = [await queue.prepare({"n": n}) for n in range(30)]
        for message in prepared:
            add(message)
        _damage(database, [message.message_id for message in prepared[:-1]])
        seconds = 2.0
        assert await outbox.claim_batch(2) == [], "it looks for 5 s: a relay has more to do"
        with contextlib.closing(sqlite3.connect(database)) as db:
            assert db.execute("SELECT count(*) FROM outbox WHERE claimed_until > 0").fetchone() == (6,)
        seconds = 0.0
        assert [record.id for record in await outbox.claim_batch(2)] == [prepared[-1].message_id]
        assert await outbox.claim_batch(2) == []


async def test_a_sqlite_group_with_an_unreadable_row_holds_up_no_other(
    database: Path, memory_client: fanferro.Client
) -> None:
    # Its first row is refused each time, and more rows than a claim takes wait behind the unreadable one.
    fifo, standard = memory_client.queue("stuck.fifo"), memory_client.queue("moving")
    outbox = SqliteOutbox(database)
    await outbox.create_table()
    add = _adder(database)
    async with memory_client:
        group = [await fifo.prepare({"n": n}, group_id="g") for n in range(12)]
        refused = dataclasses.replace(group[0], wire=fanferro.WireMessage("x" * 2_000_000))
        others = [await standard.prepare({"n": n}) for n in range(7)]
        for message in [refused, *group[1:], *others]:
            add(message)
        _damage(database, [group[1].message_id])
        relay = fanferro.outbox.OutboxRelay(memory_client, outbox, batch_size=3)
        for _ in range(8):
            await relay.run_once()
        assert [m.json()["n"] for m in await fanferro.testing.drain(standard)] == list(range(7))
        with contextlib.closing(sqlite3.connect(database)) as db:
            left = db.execute("SELECT id, abandoned FROM outbox ORDER BY seq").fetchall()
        assert left == [(m.message_id, 0) for m in group]


async def test_a_damaged_sqlite_row_gives_no_other_up(database: Path, memory_client: fanferro.Client) -> None:
    # The core refuses a batch with a field of the wrong type as a whole: each record was counted as invalid.
    queue = memory_client.queue("damaged")
    outbox = SqliteOutbox(database)
    await outbox.create_table()
    add = _adder(database)
    async with memory_client:
        prepared = [await queue.prepare({"n": n}) for n in range(3)]
        for message in prepared:
            add(message)
        damaged = json.dumps({**prepared[1].to_dict(), "delay": "abc"})
        with contextlib.closing(sqlite3.connect(database)) as db, db:
            db.execute("UPDATE outbox SET message = ? WHERE id = ?", (damaged, prepared[1].message_id))
        assert await fanferro.outbox.OutboxRelay(memory_client, outbox).run_once() == 2
        with contextlib.closing(sqlite3.connect(database)) as db:
            left = db.execute("SELECT id, attempts, abandoned FROM outbox").fetchall()
        assert left == [(prepared[1].message_id, 0, 0)]


async def test_a_sqlite_record_with_too_long_a_delay_is_given_up(
    database: Path, memory_client: fanferro.Client
) -> None:
    # prepare() refuses it, but an earlier version did not: the row can be read, and is not one of a newer version.
    queue = memory_client.queue("late")
    outbox = SqliteOutbox(database)
    await outbox.create_table()
    add = _adder(database)
    async with memory_client:
        late = dataclasses.replace(await queue.prepare({"n": 1}), delay=3600)
        add(late)
        add(await queue.prepare({"n": 2}))
        relay = fanferro.outbox.OutboxRelay(memory_client, outbox, max_attempts=2)
        assert [await relay.run_once() for _ in range(3)] == [1, 0, 0]
        with contextlib.closing(sqlite3.connect(database)) as db:
            left = db.execute("SELECT id, attempts, abandoned FROM outbox").fetchall()
        assert left == [(late.message_id, 2, 1)]


async def test_a_cancelled_sqlite_claim_holds_nothing(database: Path) -> None:
    outbox = SqliteOutbox(database)
    await outbox.create_table()
    for message in await _prepared(2):
        _adder(database)(message)
    blocker = sqlite3.connect(database, isolation_level=None)
    blocker.execute("BEGIN IMMEDIATE")
    claim = asyncio.ensure_future(outbox.claim_batch(10))
    await asyncio.sleep(0.1)
    claim.cancel()
    await asyncio.sleep(0.1)
    assert not claim.done(), "its thread may still claim: it waits for it"
    blocker.execute("COMMIT")
    blocker.close()
    with pytest.raises(asyncio.CancelledError):
        await claim
    assert len(await outbox.claim_batch(10)) == 2


@pytest.mark.parametrize("late", ["mark_failed", "mark_abandoned", "release"])
@pytest.mark.parametrize("store", ["memory", "sqlite"])
async def test_a_relay_that_lost_its_claim_ends_no_other(store: str, late: str, database: Path) -> None:
    # Else a third relay publishes the group at the same time as the one that took it over.
    outbox, claims = await _late_relay(store, database)
    (lost,) = await outbox.claim_batch(1)
    await asyncio.sleep(0.1)
    outbox.lease = 60
    (taken,) = await outbox.claim_batch(1)
    assert taken.id == lost.id
    await claims[late](lost)
    assert await outbox.claim_batch(10) == []
    await outbox.mark_failed(taken, RuntimeError())
    records = await outbox.claim_batch(10)
    assert [record.attempts for record in records] == [1, 0]


@pytest.mark.parametrize("store", ["memory", "sqlite"])
async def test_a_late_failure_revives_no_record_that_was_given_up(store: str, database: Path) -> None:
    outbox, _ = await _late_relay(store, database)
    (lost,) = await outbox.claim_batch(1)
    await asyncio.sleep(0.1)
    outbox.lease = 60
    (taken,) = await outbox.claim_batch(1)
    await outbox.mark_abandoned(taken, RuntimeError())
    await outbox.mark_failed(lost, RuntimeError())
    await outbox.mark_failed(OutboxRecord(lost.id, lost.message), RuntimeError())  # one that no claim returned
    (behind,) = await outbox.claim_batch(10)
    assert behind.message.message_id != lost.message.message_id


async def _late_relay(
    store: str, database: Path
) -> tuple[InMemoryOutbox | SqliteOutbox, dict[str, Callable[[OutboxRecord], Awaitable[object]]]]:
    """A store with two records of a FIFO group and a short lease, and what a relay may do too late."""
    outbox = InMemoryOutbox(lease=0.05) if store == "memory" else SqliteOutbox(database, lease=0.05)
    client = fanferro.testing.memory_client()
    async with client:
        prepared = [await client.queue("late.fifo").prepare({"n": n}, group_id="g") for n in range(2)]
    if isinstance(outbox, SqliteOutbox):
        await outbox.create_table()
    for message in prepared:
        outbox.add(message) if isinstance(outbox, InMemoryOutbox) else _adder(database)(message)
    return outbox, {
        "mark_failed": lambda record: outbox.mark_failed(record, RuntimeError()),
        "mark_abandoned": lambda record: outbox.mark_abandoned(record, RuntimeError()),
        "release": lambda record: outbox.release([record]),
    }


@pytest.mark.parametrize("ends", ["the program", "two cancellations"])
def test_a_sqlite_claim_holds_nothing_once_its_relay_has_ended(database: Path, ends: str) -> None:
    """``asyncio.run`` cancels every task as it ends, those a store or a relay started included."""
    blocker = sqlite3.connect(database, isolation_level=None, check_same_thread=False)

    async def main() -> None:
        outbox = SqliteOutbox(database)
        await outbox.create_table()
        for message in await _prepared(3):
            _adder(database)(message)
        blocker.execute("BEGIN IMMEDIATE")  # the claim waits in its thread
        relay = asyncio.create_task(fanferro.outbox.OutboxRelay(fanferro.testing.memory_client(), outbox).run())
        await asyncio.sleep(0.1)
        threading.Timer(0.2, blocker.execute, ["COMMIT"]).start()
        if ends == "two cancellations":
            for _ in range(2):
                relay.cancel()
                await asyncio.sleep(0.01)
            await asyncio.wait([relay])

    asyncio.run(main())
    blocker.close()
    assert _claims(database) == [False] * 3


def test_a_sqlite_relay_releases_what_waits_when_the_program_ends_while_it_marks(database: Path) -> None:
    blocker = sqlite3.connect(database, isolation_level=None, check_same_thread=False)
    marking = threading.Event()

    class Outbox(SqliteOutbox):
        async def mark_published(self, ids: Sequence[str]) -> None:
            if not marking.is_set():
                marking.set()
                blocker.execute("BEGIN IMMEDIATE")
                threading.Timer(0.3, blocker.execute, ["COMMIT"]).start()
            await super().mark_published(ids)

    async def main() -> None:
        outbox = Outbox(database)
        await outbox.create_table()
        broker = fanferro.MemoryBroker()
        client = fanferro.testing.memory_client(broker=broker)
        await client.connect()  # and not closed, which would end the relay before
        refusing, open_ = client.queue("refusing.fifo"), client.queue("open.fifo")
        for message in [await refusing.prepare({"n": n}, group_id="g") for n in range(3)]:
            _adder(database)(message)
        _adder(database)(await open_.prepare({"n": 3}, group_id="h"))
        with broker.fail("sqs:SendMessage", code="AccessDenied", resource="refusing.fifo"):
            relay = asyncio.create_task(fanferro.outbox.OutboxRelay(client, outbox).run())
            await fanferro.testing.wait_for(marking.is_set, timeout=10, interval=0.01)
            await asyncio.sleep(0.05)
        assert not relay.done()

    asyncio.run(main())
    blocker.close()
    assert _claims(database) == [False] * 3


def _claims(database: Path) -> list[bool]:
    """Whether each row left is claimed."""
    with contextlib.closing(sqlite3.connect(database)) as db:
        rows = db.execute("SELECT claimed_until FROM outbox ORDER BY seq").fetchall()
    return [until > time.time() for (until,) in rows]


async def test_a_sqlite_relay_ends_when_cancelled_while_the_database_is_locked(database: Path) -> None:
    outbox = SqliteOutbox(database, timeout=0.3)
    await outbox.create_table()
    client = fanferro.testing.memory_client()
    blocker = sqlite3.connect(database, isolation_level=None)
    blocker.execute("BEGIN EXCLUSIVE")
    async with client:
        running = asyncio.ensure_future(fanferro.outbox.OutboxRelay(client, outbox).run())
        await asyncio.sleep(0.1)
        running.cancel()
        await asyncio.wait([running], timeout=10)
        assert running.cancelled()
    blocker.close()


async def test_a_round_that_ends_while_the_database_is_locked_says_so(
    database: Path, caplog: pytest.LogCaptureFixture
) -> None:
    # asyncio logged the error of the database by itself, and the relay's told only of the limit.
    outbox = SqliteOutbox(database, timeout=0.3)
    await outbox.create_table()
    client = fanferro.testing.memory_client()
    with contextlib.closing(sqlite3.connect(database, isolation_level=None)) as blocker:
        blocker.execute("BEGIN EXCLUSIVE")
        async with client:
            relay = fanferro.outbox.OutboxRelay(client, outbox, round_timeout=0.1)
            with pytest.raises(TimeoutError):
                await relay.run_once()
    gc.collect()
    assert {record.name for record in caplog.records} == {"fanferro.outbox"}
    assert "database is locked" in caplog.text


async def test_a_cancelled_sqlite_claim_stays_cancelled_when_its_release_fails(
    database: Path, caplog: pytest.LogCaptureFixture
) -> None:
    class Outbox(SqliteOutbox):
        async def release(self, records: Sequence[OutboxRecord]) -> None:
            raise sqlite3.OperationalError("database is locked")

    outbox = Outbox(database)
    await outbox.create_table()
    for message in await _prepared(2):
        _adder(database)(message)
    blocker = sqlite3.connect(database, isolation_level=None)
    blocker.execute("BEGIN IMMEDIATE")
    claim = asyncio.ensure_future(outbox.claim_batch(10))
    await asyncio.sleep(0.1)
    claim.cancel()
    await asyncio.sleep(0.1)
    blocker.execute("COMMIT")
    blocker.close()
    with pytest.raises(asyncio.CancelledError):
        await claim
    assert "outbox store failed to release 2 claimed records" in caplog.text


@pytest.mark.parametrize("timeout", [float("inf"), 1e10])
async def test_sqlite_commits_wait_for_readers_with_the_longest_timeouts(database: Path, timeout: float) -> None:
    """SQLite takes milliseconds in 32 bits, and waits for nobody when given more."""
    outbox = SqliteOutbox(database, timeout=timeout)
    await outbox.create_table()
    (message,) = await _prepared(1)
    with contextlib.closing(sqlite3.connect(database, isolation_level=None)) as reader:
        with reader:
            outbox.add(reader, message)
        reader.execute("BEGIN")
        reader.execute("SELECT * FROM outbox").fetchall()  # a commit has to wait until this one ends
        claim = asyncio.ensure_future(outbox.claim_batch(1))
        await asyncio.sleep(0.3)
        assert not claim.done()
        reader.execute("ROLLBACK")
        assert len(await claim) == 1


def test_sqlite_arguments_are_checked(database: Path) -> None:
    for path in (":memory:", ""):
        with pytest.raises(ValueError, match="needs a database file"):
            SqliteOutbox(path)
    with pytest.raises(ValueError, match="table must be a plain name"):
        SqliteOutbox(database, table="outbox; DROP TABLE orders")
    with pytest.raises(ValueError, match="lease must be more than 0"):
        SqliteOutbox(database, lease=0)
    store = SqliteOutbox(database)
    assert (store.table, store.lease, store.timeout) == ("outbox", 60, 30)
