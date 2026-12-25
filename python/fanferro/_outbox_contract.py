"""The contract of :class:`fanferro.outbox.OutboxStore`, as a test (``fanferro.testing.check_outbox_store``)."""

from __future__ import annotations

import asyncio
import dataclasses
import itertools
import math
import random
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, cast

from fanferro._utils import Duration, maybe_await, seconds
from fanferro.errors import ConfigurationError, ThrottledError
from fanferro.messages import _READABLE_VERSIONS, BatchFailure, BatchPublishResult, PreparedMessage, PublishResult
from fanferro.outbox import OutboxRelay

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from fanferro.client import Client
    from fanferro.outbox import OutboxRecord, OutboxStore

__all__ = ["OutboxContractError", "OutboxRule", "check_outbox_store"]

type OutboxRule = Literal[
    "messages come back unchanged",
    "oldest first",
    "exclusive claims",
    "one relay per FIFO group",
    "a busy group holds up no other",
    "an unreadable record stops no other",
    "claims end",
    "published for good",
    "marking twice is harmless",
    "failed attempts are released and counted",
    "given up for good",
    "releases are not attempts",
    "calls succeed",
]

_RULES: dict[OutboxRule, str] = {
    "messages come back unchanged": (
        "claim_batch() returns each message as it was stored: PreparedMessage.from_json() of its to_json()"
    ),
    "oldest first": (
        "claim_batch(limit) returns the oldest pending records, in the order they were added, at most limit"
        " (sort by a sequence, as a number)"
    ),
    "exclusive claims": (
        "a claimed record is claimed by no one, the relay that holds it included, until it is marked or released, or"
        " its claim ends"
    ),
    "one relay per FIFO group": (
        "while a record of a FIFO group (PreparedMessage.fifo_group) is claimed, no one else claims a record of that"
        " group: a second relay would send its later records before the earlier ones"
    ),
    "a busy group holds up no other": (
        "claim_batch(limit) skips groups that another relay holds and still returns up to limit other records:"
        " skip them in the query, before its LIMIT"
    ),
    "an unreadable record stops no other": (
        "claim_batch() leaves out a record that PreparedMessage.from_json() cannot read (a newer version of fanferro"
        " stored it) and those behind it in its FIFO group, and returns the others: keep its claim until the lease"
        " ends, so that it takes no room in the LIMIT, and then try it again"
    ),
    "claims end": (
        "the claims of a relay that died end by themselves (a lease), so that another relay takes its records over"
    ),
    "published for good": "a record marked published is never claimed again",
    "marking twice is harmless": (
        "mark_published() takes ids that are already marked, and marks the others passed with them"
    ),
    "failed attempts are released and counted": (
        "mark_failed() ends the claim at once, keeps the record's place in the order and adds 1 to its attempts,"
        " which claim_batch() returns, however many they are"
    ),
    "given up for good": "mark_abandoned() ends the claim, and the record is never claimed again",
    "releases are not attempts": (
        "release() ends the claims of the records it is given at once and leaves the attempts as they were"
    ),
    "calls succeed": "the store's methods work while several relays call them at the same time",
}


_now = time.perf_counter
"""Not ``time.monotonic``, whose 16 ms steps on Windows (Python 3.12) hide which of two claims came first."""

_FAILURES = 25
"""How often a record fails and must come back: more often than a query with a cap on the attempts would allow."""

_CALL_TIMEOUT = 10.0
"""Seconds, besides twice the lease, after which a call of the store counts as hanging."""


class OutboxContractError(AssertionError):
    """An outbox store breaks a rule of the :class:`~fanferro.outbox.OutboxStore` contract.

    Raised by :func:`fanferro.testing.check_outbox_store`. The message says which rule, what
    happened and what the rule asks for.
    """

    def __init__(self, rule: OutboxRule, what: str) -> None:
        super().__init__(f'the outbox store breaks the rule "{rule}": {what}.\nThe rule: {_RULES[rule]}.')
        self.rule: OutboxRule = rule
        """The name of the rule."""

    def __reduce__(self) -> tuple[Callable[..., OutboxContractError], tuple[OutboxRule, str]]:
        return _unpickled, (self.rule, str(self))


def _unpickled(rule: OutboxRule, text: str) -> OutboxContractError:
    error = OutboxContractError(rule, "")
    error.args = (text,)
    return error


_VERSIONS = itertools.count(1_000_000)
"""Versions of prepared messages that nothing reads, until the check says so."""


class _NewerMessage(PreparedMessage):
    """A message as a newer version of fanferro would store it."""

    version: int

    @classmethod
    def of(cls, message: PreparedMessage, version: int) -> _NewerMessage:
        newer = cls(**{f.name: getattr(message, f.name) for f in dataclasses.fields(message)})
        object.__setattr__(newer, "version", version)
        return newer

    def to_dict(self) -> dict[str, Any]:
        return {**PreparedMessage.to_dict(self), "version": self.version}


@dataclass(eq=False)
class _Entry:
    """A record the check added, and what it knows about it."""

    name: str
    message: PreparedMessage
    attempts: int = 0
    held_by: _Relay | None = None
    held_since: float = 0.0
    """When the claim was asked for."""
    held_from: float = 0.0
    """When the claim was returned."""
    done: Literal["published", "given up"] | None = None
    done_at: float = 0.0
    done_rule: OutboxRule = "published for good"
    """The rule that a claim after :attr:`done_at` breaks."""
    marking: bool = False
    """``mark_published`` or ``mark_abandoned`` was called for it and has not returned."""
    last: str = "was added"
    last_rule: OutboxRule = "oldest first"
    unreadable: bool = False
    """Its message is of a version that cannot be read now."""

    @property
    def group(self) -> str | None:
        return self.message.fifo_group


@dataclass(eq=False)
class _Check:
    """What the relays hold: every call to the store is checked against it."""

    lease: float
    entries: dict[str, _Entry] = field(default_factory=dict)
    """By message id, in the order they were added."""
    longest_hold: float = 0.0
    before: str = ""
    """What came just before, where that may be the cause of a failure."""
    broken: BaseException | None = None
    """The first error found: a relay only logs errors raised by the marks."""

    def fail(self, rule: OutboxRule, what: str) -> None:
        if self.broken is None:
            now = _now()
            held = [now - e.held_since for e in self.entries.values() if e.held_by is not None and not e.held_by.dead]
            longest = max([self.longest_hold, *held])
            if longest >= self.lease / 2:
                self.broken = ConfigurationError(
                    f"the check is inconclusive (the store may be right): a relay held records for {longest:.2f} s,"
                    f" more than half their lease of {self.lease:g} s, so claims may have run out by themselves, on a"
                    f" slow database or a busy machine. Use a longer lease, such as {max(5, math.ceil(longest * 4))} s,"
                    " both for the store under test and for check_outbox_store(lease=...)"
                )
            else:
                self.broken = OutboxContractError(rule, what + self.before)
        raise self.broken

    def claimed(self, relay: _Relay, records: Sequence[OutboxRecord], limit: int, started: float) -> None:
        now = _now()
        if len(records) > limit:
            self.fail("oldest first", f"claim_batch({limit}) returned {len(records)} records")
        claimed: list[_Entry] = []
        for record in records:
            entry = self.entries.get(record.message.message_id)
            if entry is None:
                raise ConfigurationError(
                    f"claim_batch() returned record {record.id!r}, which this check did not add: run it on an outbox"
                    " that is empty and that nothing else uses"
                )
            if PreparedMessage.to_dict(record.message) != entry.message.to_dict():  # whatever its version
                self.fail("messages come back unchanged", f"{entry.name} was claimed with another message than stored")
            if entry in claimed:
                self.fail("exclusive claims", f"one claim_batch() returned {entry.name} twice")
            claimed.append(entry)
        for entry in claimed:
            if entry.done is not None and entry.done_at <= started:
                self.fail(entry.done_rule, f"{relay.name} claimed {entry.name} after it was marked {entry.done}")
            if entry.done is not None or entry.marking:
                self.fail("exclusive claims", f"{relay.name} claimed {entry.name} while it was being marked")
            if entry.held_by is not None and self._still_held(entry, now):
                self.fail(
                    "exclusive claims",
                    f"{relay.name} claimed {entry.name} while {entry.held_by.name} held it{_overlap(entry, started)}",
                )
        for group in dict.fromkeys(entry.group for entry in claimed if entry.group is not None):
            mine = [entry for entry in claimed if entry.group == group]
            waiting = [e for e in self.entries.values() if e.group == group and e.done is None and not e.marking]
            for other in waiting:
                if other not in mine and other.held_by is not None and self._still_held(other, now):
                    self.fail(
                        "one relay per FIFO group",
                        f"{relay.name} claimed {_names(mine)} while {other.held_by.name} held {other.name}"
                        f" of the same group{_overlap(other, started)}",
                    )
            lost = [e for e in waiting if e not in mine and e.held_by is not None and e.held_by.dead]
            if lost and waiting.index(lost[0]) < waiting.index(mine[-1]):
                self.fail(
                    "claims end",
                    f"{relay.name} claimed {_names(mine)}, but not {_names(lost)} before it, which a relay had claimed"
                    " that died",
                )
            skipped = next((e for e in waiting[: waiting.index(mine[-1])] if e not in mine), None)
            if skipped is not None and skipped.unreadable:
                self.fail(
                    "an unreadable record stops no other",
                    f"{relay.name} claimed {_names(mine)}, but not {skipped.name} before it in the group, whose message"
                    " cannot be read",
                )
            if skipped is not None and skipped.last_rule in _ENDED:
                self.fail(
                    skipped.last_rule,
                    f"{relay.name} claimed {_names(mine)}, but not {skipped.name} before it, which {skipped.last}",
                )
            if mine != waiting[: len(mine)]:
                self.fail(
                    "oldest first",
                    f"{relay.name} claimed {_names(mine)} of a FIFO group whose pending records were, in order,"
                    f" {_names(waiting)}",
                )
        for entry, record in zip(claimed, records, strict=True):
            entry.held_by, entry.held_since, entry.held_from = relay, started, now
            entry.last, entry.last_rule = f"was claimed by {relay.name}", "claims end"
            relay.ids[record.id] = entry

    def _still_held(self, entry: _Entry, now: float) -> bool:
        """Whether its claim cannot have run out (a claim that ends early is accepted from half its lease on)."""
        return now - entry.held_since < self.lease / 2

    def let_go(self, entry: _Entry, relay: _Relay) -> None:
        """The relay is about to end its claim (it ends some time before the call returns)."""
        if entry.held_by is relay:
            self.longest_hold = max(self.longest_hold, _now() - entry.held_since)
            entry.held_by = None

    @property
    def unfinished(self) -> list[_Entry]:
        return [entry for entry in self.entries.values() if entry.done is None]


class _Relay:
    """The store of one relay, with every call checked; also what :class:`OutboxRelay` calls."""

    def __init__(self, check: _Check, store: OutboxStore, name: str) -> None:
        self.check = check
        self.store = store
        self.name = name
        self.ids: dict[str, _Entry] = {}
        """The entries it claimed, by the ids the store gave them."""
        self.dead = False
        """It crashed: nothing it does reaches the store any more."""
        self.idle = asyncio.Event()
        """No call of the store is waiting for its answer."""
        self.idle.set()
        release: Callable[[Sequence[OutboxRecord]], Awaitable[None]] | None = getattr(store, "release", None)
        self._store_release = release
        if release is not None:
            self.release = self._release  # the relay looks for it

    async def _call[T](self, method: str, call: Awaitable[T], rule: OutboxRule = "calls succeed") -> T:
        """Awaits a call of the store: errors (and calls that hang) are failures of the check."""
        limit = 2 * self.check.lease + _CALL_TIMEOUT
        self.idle.clear()
        timeout = asyncio.timeout(limit)
        try:
            async with timeout:
                return await call
        except Exception as error:  # noqa: BLE001 - becomes the cause of what is raised
            if self.check.broken is None:
                hung = isinstance(error, TimeoutError) and timeout.expired()
                what = f"did not return within {limit:g} s" if hung else f"raised {type(error).__name__}: {error}"
                self.check.broken = OutboxContractError(rule, f"{method} {what}")
                self.check.broken.__cause__ = error
            raise self.check.broken from self.check.broken.__cause__  # not a later error of another relay
        finally:
            self.idle.set()

    async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
        started = _now()
        unreadable = any(entry.unreadable for entry in self.check.entries.values())
        rule: OutboxRule = "an unreadable record stops no other" if unreadable else "calls succeed"
        records = list(await self._call("claim_batch()", self.store.claim_batch(limit), rule))
        if self._store_release is not None and any(r.message.message_id not in self.check.entries for r in records):
            await self._store_release(records)  # someone's real records: the check fails, hands off
        self.check.claimed(self, records, limit, started)
        return records

    async def mark_published(self, ids: Sequence[str]) -> None:
        if self.dead:
            return
        entries = [self.ids[identifier] for identifier in ids]
        again = any(entry.done is not None for entry in entries)
        call = self._call(
            "mark_published() with an id marked before" if again else "mark_published()",
            self.store.mark_published(ids),
            "marking twice is harmless" if again else "calls succeed",
        )
        await self._finish(entries, call, "published", "marking twice is harmless" if again else "published for good")

    async def mark_abandoned(self, record: OutboxRecord, error: BaseException) -> bool | None:
        if self.dead:
            return None
        entry = self.ids[record.id]
        held = entry.held_by is self and entry.done is None
        call = self._call("mark_abandoned()", self.store.mark_abandoned(record, error))
        given_up = await self._finish([entry], call, "given up", "given up for good")
        if given_up is False and held and self.check._still_held(entry, _now()):
            what = f"mark_abandoned() returned False for {entry.name}, whose claim {self.name} held"
            self.check.fail("given up for good", what)
        return given_up

    async def _finish[T](
        self, entries: list[_Entry], call: Awaitable[T], done: Literal["published", "given up"], rule: OutboxRule
    ) -> T:
        for entry in entries:
            entry.marking = entry.done is None
            self.check.let_go(entry, self)
        answer = await call
        for entry in entries:
            entry.marking = False
            if entry.done is None:
                entry.done, entry.done_at, entry.done_rule = done, _now(), rule
        return answer

    async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None:
        if self.dead:
            return
        entry = self.ids[record.id]
        self.check.let_go(entry, self)
        entry.attempts += 1
        entry.last, entry.last_rule = "was marked failed", "failed attempts are released and counted"
        await self._call("mark_failed()", self.store.mark_failed(record, error))

    async def _release(self, records: Sequence[OutboxRecord]) -> None:
        if self.dead:
            return
        assert self._store_release is not None
        for record in records:
            entry = self.ids[record.id]
            self.check.let_go(entry, self)
            entry.last, entry.last_rule = "was released", "releases are not attempts"
        await self._call("release()", self._store_release(records))


_ENDED: tuple[OutboxRule, ...] = ("failed attempts are released and counted", "releases are not attempts")
"""The rules about claims that a store ends while the record stays pending."""


def _overlap(held: _Entry, started: float) -> str:
    """The cause, when two claims at the same moment took the same records or group."""
    if started >= held.held_from:
        return ""
    return " (their claim_batch() calls ran at the same time: let the store take claims one at a time, under a lock)"


def _names(entries: Sequence[_Entry]) -> str:
    return ", ".join(entry.name for entry in entries) or "nothing"


class _Crash(Exception):  # noqa: N818 - not an error: ends a relay's round
    pass


class _Publisher:
    """Stands in for the client of a relay: slow, now and then throttled, and the end of some relays."""

    def __init__(self, rng: random.Random, plan: list[str]) -> None:
        self.rng = rng
        self.plan = plan
        self.sent = 0
        self.ended: asyncio.Future[str] = asyncio.get_running_loop().create_future()

    async def publish_prepared(self, message: PreparedMessage) -> PublishResult:
        await asyncio.sleep(self.rng.random() * 0.004)
        if self.sent >= 3 and self.plan and not self.ended.done():
            self.ended.set_result(self.plan.pop())
        if self.ended.done():
            await asyncio.get_running_loop().create_future()  # the driver cancels the round
        if self.rng.random() < 0.1:
            raise ThrottledError("Rate exceeded (simulated by check_outbox_store)")
        self.sent += 1
        return PublishResult(message.message_id, f"check-{self.sent}", message.destination_name)

    async def publish_prepared_batch(self, messages: Sequence[PreparedMessage]) -> BatchPublishResult:
        results: list[PublishResult | BatchFailure] = []
        for index, message in enumerate(messages):
            try:
                results.append(await self.publish_prepared(message))
            except ThrottledError as error:
                results.append(BatchFailure(index, message, error))
        return BatchPublishResult(tuple(results))


async def check_outbox_store(
    store: Callable[[], OutboxStore],
    add: Callable[[PreparedMessage], object],
    *,
    lease: Duration,
    relays: int = 3,
) -> None:
    """Checks that an application's outbox store keeps the contract of :class:`~fanferro.outbox.OutboxStore`.

    Calls the store as relays do: first one rule after another, then with several
    :class:`~fanferro.outbox.OutboxRelay` at once, whose publishes fail at times, one of which
    is cancelled and one of which dies in the middle of a batch. Nothing is sent. Run it as a test
    against the real database, with an empty outbox (best a new table: ids sorted as text show only
    where they get another digit) and a lease of about 5 seconds (it takes about three times the
    lease). Races between claims show in most runs, not in every one::

        async def test_outbox_store(pool: asyncpg.Pool) -> None:
            async def add(message: fanferro.PreparedMessage) -> None:
                await pool.execute("INSERT INTO outbox ...", message.message_id, message.to_json(), message.fifo_group)

            await fanferro.testing.check_outbox_store(lambda: MyPostgresOutbox(pool, lease=5), add, lease=5)

    Args:
        store: Returns the store of one relay; called once for each relay. Return a new store on
            the same database, as each process would have, or the same one if relays share it.
        add: Stores a message as the application does in its transaction, committed when it returns
            (sync or async). Records are expected back in the order they were added.
        lease: How long the claims of ``store()`` last (seconds or a ``timedelta``): configure it with
            a lease of about 5 seconds. With a shorter one the check may be inconclusive, or blame a
            correct store, on a busy machine such as a CI runner: its claims run out while it works.
            Use at least 2 if it keeps times in whole seconds.
        relays: How many relays run at once.

    Raises:
        OutboxContractError: An ``AssertionError`` that names the rule the store breaks (``.rule``) and
            says what happened.
        ConfigurationError: If the outbox was not empty, or the lease is too short for this database.
    """
    duration = seconds(lease, "lease")
    if duration == 0:
        raise ConfigurationError("lease must be more than 0 seconds")
    if relays < 2:
        raise ConfigurationError("relays must be at least 2")
    from fanferro.testing import memory_client  # it imports this module

    client = memory_client()
    standard = client.queue("outbox-check")
    fifo = client.topic("outbox-check.fifo")
    check = _Check(duration)
    counts: dict[str, int] = {}

    async def added(group: str | None = None, body: object = None, version: int | None = None) -> _Entry:
        """Adds a record: of a FIFO group, or of a standard queue (stored with another ``version``)."""
        number = counts[group or ""] = counts.get(group or "", 0) + 1
        content = {"n": number} if body is None else body
        if group is None:
            message = await standard.prepare(content, attributes={"n": number}, delay=number)
        else:
            message = await fifo.prepare(content, group_id=group)
        entry = _Entry(f"{group}-{number}" if group else f"standard-{number}", message, unreadable=version is not None)
        check.entries[message.message_id] = entry
        await maybe_await(add(message if version is None else _NewerMessage.of(message, version)))
        return entry

    def relay(name: str) -> _Relay:
        return _Relay(check, store(), name)

    version = next(_VERSIONS)
    try:
        async with client:
            await _one_by_one(check, relay, added, version)
            await _all_at_once(check, relay, added, relays)
    finally:
        _READABLE_VERSIONS.discard(version)


async def _expect(relay: _Relay, limit: int, expected: list[_Entry], rule: OutboxRule) -> list[OutboxRecord]:
    """Claims, and fails with ``rule`` when a record is missing (the ledger checks those claimed)."""
    records = list(await relay.claim_batch(limit))
    claimed = [relay.ids[record.id] for record in records]
    if claimed != expected and set(claimed) == set(expected):
        relay.check.fail("oldest first", f"claim_batch({limit}) returned {_names(claimed)}, not {_names(expected)}")
    if claimed != expected:
        relay.check.fail(
            rule, f"claim_batch({limit}) of {relay.name} returned {_names(claimed)}, not {_names(expected)}"
        )
    for record, entry in zip(records, claimed, strict=True):
        if record.attempts != entry.attempts:
            counting: OutboxRule = "releases are not attempts"
            if rule != counting:
                counting = "failed attempts are released and counted"
            relay.check.fail(counting, f"{entry.name} has {record.attempts} attempts, not {entry.attempts}")
    return records


async def _one_by_one(
    check: _Check, relay: Callable[[str], _Relay], added: Callable[..., Awaitable[_Entry]], version: int
) -> None:
    """The rules one after another, with two relays that take turns (``version``: of messages it cannot read)."""
    first, second = relay("relay 1"), relay("relay 2")
    error = ThrottledError("Rate exceeded (simulated by check_outbox_store)")

    async def published(owner: _Relay, records: Sequence[OutboxRecord]) -> None:
        await owner.mark_published([record.id for record in records])

    await _expect(first, 10, [], "published for good")  # raises when the outbox is not empty

    # More than ten, so that numbers sorted as text show ("10" before "9") in a new table.
    twelve = [await added("order") for _ in range(12)]
    await published(first, await _expect(first, 20, twelve, "oldest first"))

    # Claims: order, limit, exclusive; published for good, also when marked again.
    s1, s2 = await added(body={"text": 'żółć "quoted" \\ \n 𝄞'}), await added(body=b"\x00\xff binary")
    s3 = await added(body="it's; -- $1 ? %s")
    mine = await _expect(first, 2, [s1, s2], "oldest first")
    others = await _expect(second, 10, [s3], "exclusive claims")
    await _expect(first, 10, [], "exclusive claims")  # nor its own, which it could not mark
    await published(first, mine)
    await published(second, others)
    await _expect(second, 10, [], "published for good")
    s4 = await added()
    others = await _expect(second, 10, [s4], "oldest first")
    second.ids.update(first.ids)
    await published(second, [mine[0], *others])
    await _expect(first, 10, [], "marking twice is harmless")
    await published(second, others)
    await _expect(first, 10, [], "marking twice is harmless")

    # FIFO groups: one relay each, which keeps nobody from the other records.
    a1, a2, a3 = await added("a"), await added("a"), await added("a")
    b1, s5 = await added("b"), await added()
    mine = await _expect(first, 1, [a1], "oldest first")
    others = await _expect(second, 2, [b1, s5], "a busy group holds up no other")
    await published(first, mine)
    mine = await _expect(first, 1, [a2], "published for good")

    # Failed attempts, releases and records given up.
    await first.mark_failed(mine[0], error)
    await published(second, others)
    others = await _expect(second, 10, [a2, a3], "failed attempts are released and counted")
    if second._store_release is not None:
        await second._release(others)
        others = await _expect(second, 10, [a2, a3], "releases are not attempts")
    await second.mark_abandoned(others[0], error)
    await second.mark_failed(others[1], error)
    mine = await _expect(first, 10, [a3], "given up for good")
    await published(first, mine)

    # A record fails as often as it takes, and a release ends no other relay's claims.
    e1 = await added("e")
    mine = await _expect(first, 10, [e1], "oldest first")
    for failures in range(1, _FAILURES + 1):
        await first.mark_failed(mine[0], error)
        check.before = f" (it was marked failed {failures} times)"
        mine = await _expect(first, 10, [e1], "failed attempts are released and counted")
    check.before = ""
    f1 = await added("f")
    others = await _expect(second, 10, [f1], "exclusive claims")
    if second._store_release is not None:
        await second._release(others)
        check.before = f" ({second.name} had released {f1.name}, and must release nothing else)"
        others = await _expect(second, 10, [f1], "releases are not attempts")
        check.before = ""
    await published(first, mine)
    await published(second, others)

    # Records that cannot be read, as many as a claim takes: the others go out, but none behind them in a group.
    unreadable = [await added(version=version) for _ in range(3)]
    d1, d2 = await added("d"), await added("d", version=version)
    d3, s7 = await added("d"), await added()
    unreadable.append(d2)
    held: list[OutboxRecord] = []
    for _ in range(6):
        held += await first.claim_batch(3)
        if d1.held_by is first and s7.held_by is first:
            break
    else:
        missing = [entry for entry in (d1, s7) if entry.held_by is None]
        check.fail(
            "an unreadable record stops no other",
            f"claim_batch(3) did not return {_names(missing)} in 6 calls, while {_names(unreadable)} cannot be read",
        )
    await published(first, held)
    if d2.done is not None and d3.done is None:  # a store that keeps the messages themselves reads nothing
        await published(first, await _expect(first, 10, [d3], "oldest first"))

    # A relay that dies after it published the first of its records: the rest is taken over.
    c1, c2, s6 = await added("c"), await added("c"), await added()
    started = _now()
    mine = await _expect(first, 10, [c1, c2, s6], "oldest first")
    await published(first, mine[:1])
    first.dead = True
    _READABLE_VERSIONS.add(version)  # the relay that is left is of the newer version
    for entry in unreadable:
        entry.unreadable = False
    c3 = await added("c")  # belongs to the group the dead relay holds
    while check.unfinished:
        await published(second, await second.claim_batch(10))
        missing = [entry for entry in (c2, s6, c3) if entry.done is None]
        waited = _now() - started
        if missing and waited > check.lease * 1.5 + 2:
            check.fail(
                "claims end",
                f"relay 1 died with {_names([e for e in (c2, s6) if e in missing] or missing)} claimed, and"
                f" {waited:.1f} s later no other relay could claim {_names(missing)}, though the lease is"
                f" {check.lease:g} s",
            )
        if check.unfinished and waited > check.lease * 1.5 + 2:
            check.fail(
                "an unreadable record stops no other",
                f"{_names(check.unfinished)} cannot be claimed {waited:.1f} s after a relay that can read them started",
            )
        await asyncio.sleep(min(check.lease / 20, 0.25))
    await _expect(second, 10, [], "published for good")


async def _all_at_once(
    check: _Check, relay: Callable[[str], _Relay], added: Callable[..., Awaitable[_Entry]], relays: int
) -> None:
    """Several relays run while records are added; one is cancelled in a round and one dies."""
    rng = random.Random(0)
    plan = ["dies", "is cancelled"]
    numbers = iter(range(3, 1_000_000))
    progress = _now()
    writing = True

    async def write() -> None:
        nonlocal writing
        for number in range(48):
            await added(f"group-{number % 4}" if number % 4 != 3 else None)
            if number >= 16:  # the rest while the relays run
                await asyncio.sleep(rng.random() * 0.01)
        writing = False

    async def drive() -> None:
        nonlocal progress
        while check.broken is None and (writing or check.unfinished):
            watched = relay(f"relay {next(numbers)}")
            publisher = _Publisher(rng, plan)
            running = OutboxRelay(cast("Client", publisher), watched, batch_size=5, max_attempts=None)
            while check.broken is None and (writing or check.unfinished) and not publisher.ended.done():
                round_ = asyncio.ensure_future(running.run_once())
                try:
                    await asyncio.wait([round_, publisher.ended], return_when=asyncio.FIRST_COMPLETED)
                    if publisher.ended.done() and publisher.ended.result() == "dies":
                        await watched.idle.wait()  # else nobody could tell whether its last call applied
                        watched.dead = True
                finally:
                    round_.cancel()  # unless it is done
                    await asyncio.gather(round_, return_exceptions=True)
                if round_.cancelled():
                    break
                if round_.result():
                    progress = _now()
                elif _now() - progress > check.lease * 1.5 + 2 and not writing:
                    left = check.unfinished
                    entry = next((e for e in left if e.last_rule == "claims end"), left[0])
                    check.fail(
                        entry.last_rule,
                        f"{_names(left)} cannot be claimed any more; {entry.name} {entry.last}"
                        + (", which died" if entry.held_by is not None and entry.held_by.dead else ""),
                    )
                else:
                    await asyncio.sleep(min(check.lease / 50, 0.05))

    tasks = [asyncio.ensure_future(write()), *(asyncio.ensure_future(drive()) for _ in range(relays))]
    try:
        await asyncio.gather(*tasks)
    except Exception:
        if check.broken is not None:
            raise check.broken from check.broken.__cause__
        raise
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    if check.broken is not None:
        raise check.broken
