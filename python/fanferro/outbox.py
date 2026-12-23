"""Transactional outbox: publish messages reliably together with database changes.

Writing to a database and publishing to SNS/SQS are two separate systems; doing both in a request
can lose messages (crash after commit) or publish phantom ones (rollback after publish). The
outbox pattern fixes this:

1. In the business transaction, insert the encoded message into an outbox table::

       prepared = await orders_topic.prepare(OrderCreated(...))  # no network I/O for the message
       await db.execute("INSERT INTO outbox (id, message) VALUES ($1, $2)", prepared.message_id, prepared.to_json())

2. A relay (:class:`OutboxRelay`) publishes pending rows and marks them published.

Delivery is at-least-once: a crash between publishing and marking can publish a row twice. The
message id is stable, so FIFO destinations deduplicate it and idempotent consumers
(:mod:`fanferro.idempotency`) skip it. A row that its destination refuses for what it is (too
large, an invalid attribute) is given up after ``OutboxRelay.max_attempts`` attempts, so
that it does not hold back the rows behind it.

The table lives in your database, so the relay reads it through an :class:`OutboxStore`:
:class:`SqliteOutbox` is one for SQLite, ``fanferro guide patterns`` prints one for PostgreSQL, and
:func:`fanferro.testing.check_outbox_store` checks one you write against the rules it must keep.
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import itertools
import logging
import os
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal, Protocol

from fanferro._fork import ForkSafeLock
from fanferro._utils import Duration, optional_seconds, seconds
from fanferro.errors import ConfigurationError
from fanferro.events import EventKind
from fanferro.messages import BatchFailure, PreparedMessage, PublishResult
from fanferro.stats import RelayFailure, RelayHealth

if TYPE_CHECKING:
    import sqlite3
    from collections.abc import Awaitable, Callable, Coroutine, Sequence

    from fanferro.client import Client

__all__ = ["InMemoryOutbox", "OutboxRecord", "OutboxRelay", "OutboxStore", "RelayState", "SqliteOutbox"]

_LOGGER = logging.getLogger("fanferro.outbox")

type RelayState = Literal["created", "running", "stopping", "stopped"]
"""State of an outbox relay: ``stopping`` until the round in progress has ended."""

_MAX_PAUSE = 0.11
"""Seconds: longer than the 100 ms between two looks of a connection that waits for SQLite's write lock."""
_TURNS = 2
"""How many times a store that waits for the write lock leaves it to others when it finds it free."""


@dataclass(frozen=True, slots=True)
class OutboxRecord:
    """A pending outbox entry."""

    id: str
    """Row id (often the message id)."""
    message: PreparedMessage
    """The message to publish."""
    attempts: int = 0
    """Previous publish attempts."""
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    _claimed_until: float | None = field(default=None, repr=False, compare=False, kw_only=True)
    """When the claim that returned it ends, by which fanferro's own stores tell it from later claims."""


class OutboxStore(Protocol):
    """Persistence of outbox entries: implement it on your database.

    :attr:`OutboxRecord.id` is whatever text finds the row again: the message id, or ``str()`` of a
    number. The relay hands it back in ``mark_published(ids)`` and in the records of the others.

    :func:`fanferro.testing.check_outbox_store` checks a store against this contract, in a test on
    the real database. The rules, by the names it reports:

    * **messages come back unchanged**: store ``message.to_json()``, return
      ``PreparedMessage.from_json(...)`` of it.
    * **oldest first**: :meth:`claim_batch` returns the oldest pending records in the order they were
      added, at most ``limit``. Order by a sequence, not by a timestamp (records of one transaction
      may share theirs), and as a number, not as text (``"10"`` sorts before ``"9"``). A sequence is
      handed out before the commit: transactions that add to the same FIFO group must run one at a
      time, else the one that commits first is sent first.
    * **exclusive claims**: a claimed record is claimed by no one, the relay that holds it included,
      until it is marked or released, or its claim ends. The claim must outlast the call that takes
      it, since the relay publishes afterwards: ``SELECT ... FOR UPDATE SKIP LOCKED`` alone holds
      nothing once its transaction ends. Write a lease into the row (``claimed_until``).
    * **one relay per FIFO group**: while a record of a FIFO group is claimed, no one else claims a
      record of that group, else a second relay sends its later records before the earlier ones. Store
      :attr:`PreparedMessage.fifo_group <fanferro.PreparedMessage.fifo_group>` in a column.
      Two claims at the same moment must not both find the group free: take them one at a time.
    * **a busy group holds up no other**: the query skips such groups before its ``LIMIT``.
    * **an unreadable record stops no other**: ``PreparedMessage.from_json`` raises for a message that
      a newer version of fanferro stored, as during a deployment, or that is damaged (``ValueError``).
      :meth:`claim_batch` logs it and returns the others, but none behind it in its FIFO group. Keep
      its claim: it is tried again when that runs out, and takes no room in the ``LIMIT`` until then.
      When it could read none of the rows it found, it claims again at once, since the relay pauses
      after an empty claim.
    * **claims end**: a relay that dies releases nothing, so claims run out by themselves. Make the
      lease longer than a round takes (a minute): one that runs out while its relay still publishes
      lets another relay publish the same records.
    * **published for good**, and **marking twice is harmless**: a relay marks again what it is not
      sure was marked, possibly together with new ids.
    * **failed attempts are released and counted**: :meth:`mark_failed` ends the claim at once, and
      the record keeps its place in the order, however often it fails: throttling may last long. The
      relay decides when a record is given up, not the query (``WHERE attempts < 5``).
    * **given up for good**: after :meth:`mark_abandoned` a record is never claimed again, and the
      next one of its group can be.
    * **releases are not attempts**: see ``release`` below. It ends the claims of the records it is
      given, and no others.
    * **calls succeed** while several relays make them at the same time.

    A store may also define ``async def release(self, records: Sequence[OutboxRecord]) -> None``
    (not part of the protocol, so that stores without it still type-check): the relay calls it
    when a round ends early (its task is cancelled, or an error stops it) for the records it had
    claimed but not attempted, and for records whose ``mark_failed`` raised,
    to end their claims; they stay pending and are not counted as attempts. It is also called for
    records that wait for a destination that refuses every message (see :class:`OutboxRelay`).
    Without it, the relay calls :meth:`mark_failed` for them instead, and leaves the claims of those
    that wait to run out, so that a FIFO group of such a destination may wait for its lease.

    A relay calls its store one call at a time. Delivery stays at least once whatever the store
    does: a relay that dies between publishing and marking has its records published again.
    """

    async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
        """Claims and returns the oldest ``limit`` pending records that nobody holds.

        Leaves out every record of a FIFO group of which another relay holds a record (see the rules
        above).
        """
        ...

    async def mark_published(self, ids: Sequence[str]) -> None:
        """Marks records as published (or deletes them), which ends their claims.

        Called as soon as records are published, also when the round fails or is cancelled
        afterwards. Ids may have been marked before.
        """
        ...

    async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None:
        """Counts a failed attempt and ends the claim; the record stays pending, in its place."""
        ...

    async def mark_abandoned(self, record: OutboxRecord, error: BaseException) -> None:
        """Gives a record up: it was refused ``OutboxRelay.max_attempts`` times for what it is.

        Keep the record for inspection and count the attempt, but never claim it again (and end its
        claim). Without this method the relay retries such records forever, and they hold back
        the records behind them.
        """
        ...


_MAX_FAILING_RECORDS = 10_000
"""Records whose failures a relay counts (the oldest are forgotten first)."""

_MAX_LOOKED_PAST = 1000
"""Records of refusing destinations that a round claims on top of its batch, to see those behind them."""

_REFUSED_BY_DESTINATION = frozenset({"access_denied", "kms", "not_found"})
"""Kinds of AWS errors that would refuse any message: permissions, credentials, a key or a missing destination."""

_LONGEST_PAUSE = 10.0
"""Seconds between the rounds of a relay for which nothing works (or ``poll_interval``, if that is longer)."""

_MAX_CONCURRENT_GROUPS = 8
"""FIFO message groups of a destination a round publishes at once (each group's records one after another)."""

_MAX_CONCURRENT_BATCHES = 8
"""Batches of a standard destination a round publishes at once."""

_BATCH = 10
"""Records per batch: what one call takes, so that a round that ends loses the results of no other calls."""


_REPORTED_EVERY = 60.0
"""Seconds between two events about a failing method of a store."""

_FORGOTTEN_AFTER = 120.0
"""Seconds after which :meth:`OutboxRelay.health` forgets a failure whose records no round saw again.

A refusing destination, records that could not be published, and marks that failed: another relay published the
records, or they were given up by hand. Longer than the usual lease: until it ends, the records may be claimed, by
another relay or for a store without ``release``."""


@dataclass(slots=True)
class _Refusal:
    """A destination that refuses every message."""

    name: str
    failure: RelayFailure
    again: float
    """When to try it again (monotonic)."""
    seen: float
    """When a round last had a record for it (monotonic)."""


_PAYLOADS = " payloads"
"""Ends the name of what stands for a destination's records whose payload S3 refused."""


def _destination(record: OutboxRecord) -> str:
    """What tells a record's destination from others (its ARN or URL, or else its name)."""
    destination = record.message.destination
    return str(destination.get("arn") or destination.get("url") or record.message.destination_name)


def _prepared_at(record: OutboxRecord) -> datetime:
    """When the message was prepared, by its id (a UUIDv7 unless the application gives one), or else stored."""
    now = datetime.now(UTC)
    created: object = record.created_at
    if not isinstance(created, datetime):  # a store that gives something else, or None
        created = now
    elif created.tzinfo is None:
        created = created.replace(tzinfo=UTC)
    with contextlib.suppress(ValueError, OverflowError, OSError):  # an id of another kind
        identifier = uuid.UUID(record.message.message_id)
        if identifier.version == 7:
            return min(created, datetime.fromtimestamp((identifier.int >> 80) / 1000, UTC))
    return created


class _HeldBack(Exception):  # noqa: N818 - not an error of the record itself
    """A FIFO record not attempted because an earlier record of its group failed this round."""

    retryable = True


class _NotAttempted(Exception):  # noqa: N818 - not an error of the record itself
    """Passed to ``mark_failed`` for a record the round did not attempt (stores without ``release``)."""

    retryable = True


def _may_pass(error: BaseException) -> bool:
    """Whether AWS may accept the record later: it throttled, failed or did not answer."""
    return bool(getattr(error, "retryable", False)) and not isinstance(error, _HeldBack)


def _turn(record: OutboxRecord) -> str:
    """What takes turns with others: a record, or its FIFO group as a whole."""
    return record.message.fifo_group or record.id


async def _together(coroutines: list[Coroutine[Any, Any, None]]) -> None:
    """Runs coroutines at once, raising the first error as it is.

    When one raises, the others are cancelled and waited for first. ``KeyboardInterrupt`` is
    raised here too, rather than handed to the event loop as a task would.
    """
    tasks: list[asyncio.Future[BaseException | None]] = []

    async def guarded(coroutine: Coroutine[Any, Any, None]) -> BaseException | None:
        try:
            await coroutine
        except asyncio.CancelledError:
            raise
        except BaseException as error:  # noqa: BLE001 - raised by the caller
            for task in tasks:
                if task is not asyncio.current_task():
                    task.cancel()
            return error
        return None

    tasks.extend(asyncio.ensure_future(guarded(coroutine)) for coroutine in coroutines)
    try:
        outcomes = await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        # A task cancelled before it started never awaited its coroutine: close it, or Python
        # warns that it was never awaited (closing one that ran is a no-op).
        for coroutine in coroutines:
            coroutine.close()
    for outcome in outcomes:
        if isinstance(outcome, BaseException) and not isinstance(outcome, asyncio.CancelledError):
            raise outcome


class _Round:
    """One round of a relay: what it published, marked and still has to release."""

    def __init__(self, relay: OutboxRelay, records: list[OutboxRecord]) -> None:
        self.relay = relay
        self.records = records
        self.published: list[str] = []
        """Ids of the records published this round."""
        self._marked = 0
        """How many of :attr:`published` were passed to ``mark_published``."""
        self._unsettled = {r.id: r for r in records}
        """Claimed records whose claims the store has not released yet."""
        self.failed: list[tuple[OutboxRecord, BaseException]] = []
        self._refused: dict[str, tuple[str, BaseException]] = {}
        """Destinations that refused a record for a reason that holds for every message: name and error."""
        self._waiting: set[str] = set()
        """Ids of the records that wait for a refusing destination, or behind one that does in their FIFO group."""
        self._store_turn = asyncio.Lock()
        """Held around calls to the store: groups publish at once, but the store sees one call at a time."""
        self.timed_out = False
        """Whether the round ended because of ``round_timeout``."""
        self._tried: list[OutboxRecord] = []
        """The records the round chose to publish."""
        self._sending: dict[str, OutboxRecord] = {}
        """Records whose publish has no result yet: AWS did not answer for them, if the round is over."""
        self._sent_at: dict[str, float] = {}
        """When each record was sent."""
        self._accepting: set[str] = set()
        """Destinations that accepted a record this round."""
        self._postponed = 0
        """Records left out because they had no answer lately, and others of their destination wait."""
        self._unrecorded: list[tuple[OutboxRecord, BaseException]] = []
        """Failures of batches that the store has not been told of."""

    @property
    def unanswered(self) -> Sequence[str]:
        """Ids of the records that were being sent when the round ended."""
        return list(self._sending)

    def why_nothing(self) -> BaseException | None:
        """An error of a round that published none of the records it tried."""
        if self.published or not self._tried:
            return None
        if (error := self.nothing_works()) is not None:
            return error
        return self.failed[0][1] if self.failed else None

    def nothing_works(self) -> BaseException | None:
        """Why nothing could be published, if that may pass: AWS throttles, fails or does not answer."""
        if self.published:
            return None
        for _record, error in self.failed:
            if _may_pass(error):
                return error
        return TimeoutError("no answer within round_timeout") if self.timed_out else None

    def oldest_pending(self) -> datetime | None:
        """When the oldest of the records not published (yet) was prepared."""
        published = set(self.published)
        return min((_prepared_at(record) for record in self.records if record.id not in published), default=None)

    def _attempted(self) -> list[OutboxRecord]:
        """The records to publish now: a batch of them, and one for each destination that refused the last.

        The others are released without an attempt when the round ends, those of a FIFO group behind
        one of them included.
        """
        now = time.monotonic()
        refusing = self.relay._refusing
        waiting: dict[str, list[OutboxRecord]] = {}
        blocked: set[str] = set()  # groups with a record that waits: those behind it cannot try a destination
        for record in self.records:
            group = record.message.fifo_group
            if (destination := self.relay._destination(record)) in refusing:
                if group is None or group not in blocked:
                    waiting.setdefault(destination, []).append(record)
                if group is not None:
                    blocked.add(group)
        probes = {self._probe(records).id for name, records in waiting.items() if refusing[name].again <= now}
        chosen: list[OutboxRecord] = []
        room = self.relay.batch_size
        room_of = dict(self.relay._room_of)
        held: set[str] = set()
        postponed: set[str] = set()
        # Those that failed come last, in turn (a FIFO group keeps its order), so that none keeps the others back.
        silent = {name for name, until in self.relay._silent_until.items() if until > now}
        if not {self.relay._destination(record) for record in self.records} - silent - refusing.keys():
            silent = set()  # it holds up nobody
        failed = self.relay._failed_last
        turns = {key: position for position, key in enumerate(failed)}
        records = sorted(self.records, key=lambda record: turns.get(_turn(record), -1)) if turns else self.records
        others = {self.relay._destination(record) for record in self.records if failed.get(_turn(record)) is None}
        for record in records:
            group = record.message.fifo_group
            if group is not None and group in held:
                self._postponed += group in postponed
                continue
            destination = self.relay._destination(record)
            waits = destination in refusing
            again = failed.get(_turn(record))
            if again is not None and again > now and destination in others and destination not in room_of:
                self._postponed += 1
                if group is not None:
                    held.add(group)
                    postponed.add(group)
                continue
            free = not waits and destination not in silent and room > 0 and room_of.get(destination, 1) > 0
            if attempted := record.id in probes or free:
                chosen.append(record)
                room -= not waits
                if destination in room_of:
                    room_of[destination] -= 1
            if group is not None and (waits or not attempted):
                held.add(group)
        return chosen

    def _probe(self, records: list[OutboxRecord]) -> OutboxRecord:
        """The oldest record that can tell whether the destination accepts messages again.

        Not one that was refused for what it is, which would be refused either way, or that had no answer, nor
        a later one of its FIFO group, which must not go first. If there is no other, they take turns: what was
        wrong with one of them may have passed.
        """
        last = self.relay._failed_last
        unfit = self.relay._failures
        groups = {r.message.fifo_group for r in records if r.id in unfit} - {None}
        for record in records:
            if record.id not in unfit and record.message.fifo_group not in groups and _turn(record) not in last:
                return record
        turns = {key: position for position, key in enumerate(last)}  # the last to fail is last
        return min(records, key=lambda record: turns.get(_turn(record), -1))

    async def run(self) -> None:
        standard: dict[str, list[OutboxRecord]] = {}
        groups: dict[str, dict[str | None, list[OutboxRecord]]] = {}
        self._tried = self._attempted()
        for record in self._tried:
            destination = _destination(record)
            if record.message.destination.get("fifo"):
                groups.setdefault(destination, {}).setdefault(record.message.fifo_group, []).append(record)
            else:
                standard.setdefault(destination, []).append(record)

        async def in_turn(limit: asyncio.Semaphore, records: list[OutboxRecord]) -> None:
            async with limit:
                await self._publish_group(records)

        work = [self._publish_standard(records) for records in standard.values()]
        for by_group in groups.values():
            # Of the destination: one that does not answer takes no turns from the others.
            limit = asyncio.Semaphore(_MAX_CONCURRENT_GROUPS)
            work.extend(in_turn(limit, group) for group in by_group.values())
        await _together(work)

    async def _publish_standard(self, records: list[OutboxRecord]) -> None:
        """Publishes the records of a standard destination in batches, then marks them."""
        limit = asyncio.Semaphore(_MAX_CONCURRENT_BATCHES)

        async def publish(records: list[OutboxRecord]) -> None:
            async with limit:
                self._sends(records)
                try:
                    batch = await self.relay.client.publish_prepared_batch([r.message for r in records])
                except Exception as error:  # noqa: BLE001 - every record of the batch failed
                    self._unrecorded.extend((self._answered(record), error) for record in records)
                    return
                finally:
                    self.relay._progressed()
            for record, result in zip(records, batch.results, strict=True):
                if isinstance(result, PublishResult):
                    self._published(record, result)
                elif isinstance(result, BatchFailure):
                    self._unrecorded.append((self._answered(record), result.error))

        # Alone, if it had no answer before: its batch is sent once the large payloads of all are uploaded.
        failed = self.relay._failed_last
        alone = [record for record in records if failed.get(_turn(record)) is not None]
        rest = [record for record in records if failed.get(_turn(record)) is None]
        batches = [rest[start : start + _BATCH] for start in range(0, len(rest), _BATCH)]
        await _together([publish(batch) for batch in [*batches, *([record] for record in alone)]])
        await self.mark_published()
        await self._record_failures()

    async def _record_failures(self) -> None:
        """Tells the store of the failures of batches."""
        while self._unrecorded:
            await self.failed_attempt(*self._unrecorded.pop(0))

    async def _publish_group(self, records: list[OutboxRecord]) -> None:
        """Publishes one FIFO group's records one by one in order, holding back the rest after a failure."""
        for position, record in enumerate(records):
            if self.relay._destination(record) in self._refused:
                return  # released, not attempted: another group was refused for a reason that holds for this one
            self._sends([record])
            try:
                result = await self.relay.client.publish_prepared(record.message)
            except Exception as error:  # noqa: BLE001 - record and hold back the rest of the group
                self.relay._progressed()
                await self.failed_attempt(record, error)
                if self.relay._destination(record) in self._refused:
                    return
                for held_back in records[position + 1 :]:
                    await self.failed_attempt(held_back, _HeldBack("an earlier message of the group failed"))
                return
            self.relay._progressed()
            self._published(record, result)

    def _sends(self, records: Sequence[OutboxRecord]) -> None:
        now = time.monotonic()
        for record in records:
            self._sending[record.id] = record
            self._sent_at[record.id] = now

    def _slow(self, record: OutboxRecord) -> bool:
        """Whether ``record``, not its destination, is why there was no answer in time.

        It then had half of the round to be answered, and others of its destination were. (Not only those sent
        after it: a record that had no answer before goes last.)
        """
        waited = time.monotonic() - self._sent_at[record.id]
        return self.relay._destination(record) in self._accepting and waited >= (self.relay.round_timeout or 0.0) / 2

    def _answered(self, record: OutboxRecord) -> OutboxRecord:
        """Notes that publishing ``record`` had a result, or failed."""
        self._sending.pop(record.id, None)
        return record

    def _published(self, record: OutboxRecord, result: PublishResult) -> None:
        self._answered(record)
        self._accepting.add(self.relay._destination(record))
        self.published.append(record.id)
        self._unsettled.pop(record.id, None)
        self.relay._note_upload(record, refused=False, uploaded=result.offloaded is not None)
        if self.relay._refusing.pop(self.relay._destination(record), None) is not None:
            self.relay._recovered(record.message.destination_name, "published")

    async def failed_attempt(self, record: OutboxRecord, error: BaseException) -> None:
        """Tells the store (an error of the store is logged: the round goes on)."""
        self._answered(record)
        self.failed.append((record, error))
        if getattr(error, "kind", None) in _REFUSED_BY_DESTINATION:
            # Only records with a large payload need its bucket: the others of the destination go out.
            # (An upload asks STS for the account that owns the bucket; nothing else here does.)
            upload = getattr(error, "service", None) in ("s3", "sts")
            self.relay._note_upload(record, refused=upload)
            name = record.message.destination_name + (" (large payloads)" if upload else "")
            self._refused.setdefault(self.relay._destination(record), (name, error))
        try:
            async with self._store_turn:
                if not await self.relay._failed(record, error):
                    return  # the claim may still be held: settle() releases it with the records not attempted
        finally:
            self.relay._progressed()
        # Not on cancellation either: the record is then released with the others not attempted.
        self._unsettled.pop(record.id, None)

    async def mark_published(self) -> None:
        """Marks the records published since the last call."""
        async with self._store_turn:
            await self._mark_published()

    async def _mark_published(self) -> None:
        ids = self.published[self._marked :]
        if not ids:
            return
        try:
            await self.relay.store.mark_published(ids)
        except Exception as error:  # noqa: BLE001 - reported, and marked again
            text = f"outbox store failed to mark {len(ids)} published records: trying again before the next round"
            self.relay._store_failed(error, "mark_published", text, record_ids=ids[:10])
            self._marked += len(ids)
            # Not released, or the next round would publish them again, and so on without a pause.
            self.relay._unmarked.extend(ids)
            return
        finally:
            self.relay._progressed()
        # Not on cancellation: settle() then marks them again (marking twice must be harmless).
        self._marked += len(ids)
        self.relay._marks_fail = None
        self.relay._forget_failures(ids)

    def _note_refusals(self) -> None:
        """Remembers which destinations refuse everything, and how many records wait for them."""
        refusing = self.relay._refusing
        now = time.monotonic()
        for destination, (name, error) in self._refused.items():
            if destination not in refusing:
                self.relay._emit(
                    EventKind.OUTBOX_DESTINATION_REFUSED,
                    f"outbox relay cannot publish to {name}: its records wait until that is fixed",
                    exception=error,
                    destination=name,
                )
            failure = RelayFailure._from_error(error, datetime.now(UTC))
            refusing[destination] = _Refusal(name, failure, now + self.relay._refused_pause, now)
        groups: set[str] = set()
        for record in self.records if refusing else ():
            group = record.message.fifo_group
            if (refusal := refusing.get(self.relay._destination(record))) is not None:
                refusal.seen = now
            if refusal is not None or (group is not None and group in groups):
                self._waiting.add(record.id)
                if group is not None:
                    groups.add(group)
        self.relay._waiting = min(len(self._waiting), _MAX_LOOKED_PAST)
        self.relay._forget_refusals()

    def _note_room(self) -> None:
        """Lets a destination that accepted nothing try one record, then twice as many each time it accepts half.

        The records left out are looked past, as those of a refusing destination. One that gave no answer at all is
        left alone for ``round_timeout`` while there are records of others, whose rounds would last as long:
        half of the time is theirs. Records that failed go behind
        the others, and one without an answer is tried alone. If others of its destination were answered in two
        rounds in a row and it was not, it is left out for ten rounds' time while there are others: a round that
        tries it takes ``round_timeout``. (In an outage none is answered: its records go out as it ends.)
        """
        relay = self.relay
        last = relay._failed_last
        limited = set(relay._room_of)
        now = time.monotonic()
        published = set(self.published)
        tries = Counter(relay._destination(record) for record in self._tried)
        worked: Counter[str] = Counter()
        failed: set[str] = set()
        silent: set[str] = set()
        for record in self._tried:
            destination = relay._destination(record)
            if record.id in published:
                worked[destination] += 1
                last.pop(_turn(record), None)
            elif self.timed_out and record.id in self._sending:
                failed.add(destination)
                silent.add(destination)
                before = last.pop(_turn(record), None)
                pause = 10 * (relay.round_timeout or 0.0) if before else 0.0
                last[_turn(record)] = now + pause if self._slow(record) else 0.0
        for record, error in self.failed:
            if not isinstance(error, _HeldBack) and getattr(error, "kind", None) not in _REFUSED_BY_DESTINATION:
                last.pop(_turn(record), None)
                last[_turn(record)] = None
        failed.update(relay._destination(record) for record, error in self.failed if _may_pass(error))
        while len(last) > _MAX_FAILING_RECORDS:
            del last[next(iter(last))]
        for destination in tries:
            relay._silent_until.pop(destination, None)
        answered = worked.keys() | {relay._destination(record) for record, _error in self.failed}
        for destination in silent - answered:
            relay._silent_until[destination] = now + (relay.round_timeout or 0.0)
        for destination in worked.keys() | failed:
            if destination not in worked:
                relay._room_of[destination] = 1
            elif destination in relay._room_of:
                room = relay._room_of[destination] * (2 if worked[destination] * 2 >= tries[destination] else 1)
                if room < relay.batch_size:
                    relay._room_of[destination] = room
                else:
                    del relay._room_of[destination]
        # Of one that has all its room again too: the next round would otherwise claim the oldest only, which may
        # all wait behind one that gets no answer.
        limited.update(relay._room_of)
        tried = {record.id for record in self._tried}
        relay._left_out = self._postponed
        if getattr(relay.store, "release", None) is not None:  # else each costs a write per round
            relay._left_out += sum(
                record.id not in tried and relay._destination(record) in limited for record in self.records
            )

    async def settle(self) -> None:
        """Marks what is published and releases the claims of the records not attempted."""
        if self.timed_out:
            await self.mark_published()
            await self._record_failures()
        self._note_refusals()
        self._note_room()
        await self.mark_published()
        unsettled_records = list(self._unsettled.values())
        store = self.relay.store
        if unsettled_records:
            _LOGGER.debug("outbox round ended early: releasing the claims of %d records", len(unsettled_records))
            release = getattr(store, "release", None)
            try:
                if release is not None:
                    await release(unsettled_records)
                else:
                    # The claims of records that wait run out by themselves (a write for each, every round,
                    # would be many), but for one of each destination, to try it with.
                    free = {self.relay._destination(record) for record, _error in self.failed}
                    for record in unsettled_records:
                        if record.id in self._waiting:
                            destination = self.relay._destination(record)
                            if destination in free or destination not in self.relay._refusing:
                                continue
                            free.add(destination)
                        await store.mark_failed(record, _NotAttempted("the relay round ended before this record"))
                        self.relay._progressed()
            except Exception as error:  # noqa: BLE001 - reported: the claims run out
                text = f"outbox store failed to release {len(unsettled_records)} claimed records"
                self.relay._store_failed(error, "release" if release is not None else "mark_failed", text)
            finally:
                self.relay._progressed()
        self._unsettled.clear()  # not on cancellation: OutboxRelay._finish() then settles again
        if self.failed:
            record, error = self.failed[0]
            _LOGGER.debug(
                "outbox round: %d published, %d failed (first: record %s, %s: %s)",
                len(self.published),
                len(self.failed),
                record.id,
                type(error).__name__,
                error,
            )


class InMemoryOutbox:
    """An in-memory :class:`OutboxStore` for tests and examples, for relays of any thread's event loop.

    Args:
        lease: How long a relay holds the records it claimed, unless it marks or releases them
            before (seconds or a ``timedelta``).
    """

    def __init__(self, *, lease: Duration = 60.0) -> None:
        self.lease: float = _lease(lease)
        self._pending: dict[str, OutboxRecord] = {}
        self._claimed: dict[str, float] = {}  # until when (monotonic)
        self.published: list[str] = []
        self.abandoned: list[OutboxRecord] = []
        """Records the relay gave up (in the order it did)."""
        self._ids = itertools.count(1)
        self._lock = ForkSafeLock()  # never held across an await

    def add(self, message: PreparedMessage, record_id: str | None = None) -> str:
        """Stores a message (call this inside your unit of work)."""
        with self._lock:
            identifier = record_id or f"{next(self._ids):012d}"
            self._pending[identifier] = OutboxRecord(identifier, message)
        return identifier

    async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
        """Claims up to ``limit`` pending records, skipping FIFO groups with a claimed record."""
        with self._lock:
            now = time.monotonic()
            self._claimed = {key: until for key, until in self._claimed.items() if until > now}
            busy = {self._pending[key].message.fifo_group for key in self._claimed if key in self._pending} - {None}
            records: list[OutboxRecord] = []
            for key, record in self._pending.items():
                if len(records) >= limit:
                    break
                if key not in self._claimed and record.message.fifo_group not in busy:
                    records.append(record)
            until = now + self.lease
            self._claimed.update(dict.fromkeys((r.id for r in records), until))
            return [replace(record, _claimed_until=until) for record in records]

    def _let_go(self, record: OutboxRecord) -> bool:
        """Ends the claim that returned ``record``; False if it ran out and another relay holds the record."""
        claim = record._claimed_until
        if claim is not None and self._claimed.get(record.id, claim) != claim:
            return False
        self._claimed.pop(record.id, None)
        return True

    async def mark_published(self, ids: Sequence[str]) -> None:
        """Removes published records."""
        with self._lock:
            for identifier in ids:
                self._pending.pop(identifier, None)
                self._claimed.pop(identifier, None)
                self.published.append(identifier)

    async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None:
        """Releases the claim and counts the attempt."""
        with self._lock:
            if self._let_go(record) and record.id in self._pending:
                current = self._pending[record.id]
                self._pending[record.id] = OutboxRecord(
                    current.id, current.message, current.attempts + 1, current.created_at
                )

    async def mark_abandoned(self, record: OutboxRecord, error: BaseException) -> None:
        """Moves the record to :attr:`abandoned`."""
        with self._lock:
            current = self._pending.pop(record.id, None) if self._let_go(record) else None
            if current is not None:
                self.abandoned.append(
                    OutboxRecord(current.id, current.message, current.attempts + 1, current.created_at)
                )

    async def release(self, records: Sequence[OutboxRecord]) -> None:
        """Releases the claims (the records stay pending, their attempts unchanged)."""
        with self._lock:
            for record in records:
                self._let_go(record)

    @property
    def claimed(self) -> list[str]:
        """Ids of the records claimed by a relay and not yet marked."""
        with self._lock:
            now = time.monotonic()
            return [key for key in self._pending if self._claimed.get(key, now) > now]

    @property
    def pending(self) -> list[OutboxRecord]:
        """Records not yet published (nor given up)."""
        with self._lock:
            return list(self._pending.values())


def _lease(lease: Duration) -> float:
    if (duration := seconds(lease, "lease")) == 0:
        raise ConfigurationError("lease must be more than 0 seconds (and longer than a relay's round takes)")
    return duration


# ruff: disable[S608] - the table's name is checked, everything else is a parameter

_ITS_CLAIM = "id = ? AND claimed_until = ifnull(?, claimed_until)"
"""The row of a record, unless the claim that returned the record ran out and another relay has it, or had it."""


class SqliteOutbox:
    """An :class:`OutboxStore` in a table of your SQLite database, for any number of relays.

    :meth:`add` stores a message with your own connection, in the transaction of the change it
    tells about. The relays' side works on connections of its own, in threads, so it neither
    blocks the event loop nor touches a transaction of yours::

        outbox = fanferro.outbox.SqliteOutbox("shop.db")
        await outbox.create_table()

        prepared = await orders_topic.prepare(OrderPlaced(...))
        with contextlib.closing(sqlite3.connect("shop.db")) as connection, connection:  # one transaction
            connection.execute("INSERT INTO orders ...")
            outbox.add(connection, prepared)

        relay = fanferro.outbox.OutboxRelay(client, outbox)

    A row whose message cannot be read, such as one that a newer version of fanferro stored during a
    deployment, is logged as an error and tried again after each ``lease``. The other rows go out, but
    those behind it in its FIFO group wait.

    Published rows are deleted. Rows given up stay, with ``abandoned`` 1 and their last ``error``:
    set ``abandoned`` to 0 to publish them after all.

    Args:
        path: The database file (not ``":memory:"``, which each connection has of its own).
        table: The table's name.
        lease: How long a relay holds the records it claimed, unless it marks or releases them
            before (seconds or a ``timedelta``). Longer than a round takes: when it runs out, another
            relay publishes them. Also how long the records of a relay that died wait.
        timeout: How long to wait for another writer of the database (a cancelled call waits as long).
    """

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        table: str = "outbox",
        lease: Duration = 60.0,
        timeout: Duration = 30.0,
    ) -> None:
        self.path: str = os.fspath(path)
        if self.path in ("", ":memory:"):
            raise ConfigurationError(
                "SqliteOutbox needs a database file: every connection to ':memory:' has a database of its own"
                " (in tests, use a file in tmp_path, or InMemoryOutbox)"
            )
        if not table.isidentifier():
            raise ConfigurationError(f"table must be a plain name (letters, digits and _), got {table!r}")
        self.table = table
        self.lease: float = _lease(lease)
        self.timeout: float = seconds(timeout, "timeout")
        self._pause_until = 0.0

    @property
    def schema(self) -> str:
        """The SQL that creates the table and its index, for your migrations."""
        return f"""
            CREATE TABLE IF NOT EXISTS {self.table} (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                id TEXT NOT NULL UNIQUE,
                message TEXT NOT NULL,
                fifo_group TEXT,
                attempts INTEGER NOT NULL DEFAULT 0,
                claimed_until REAL NOT NULL DEFAULT 0,
                abandoned INTEGER NOT NULL DEFAULT 0,
                error TEXT
            );
            CREATE INDEX IF NOT EXISTS {self.table}_groups ON {self.table} (fifo_group, claimed_until);
        """

    async def create_table(self) -> None:
        """Creates the table unless it exists."""
        await self._run(lambda db: db.executescript(self.schema))

    def add(self, db: sqlite3.Connection | sqlite3.Cursor, message: PreparedMessage) -> None:
        """Stores a message with your connection (or cursor); it is relayed once you commit."""
        db.execute(
            f"INSERT INTO {self.table} (id, message, fifo_group) VALUES (?, ?, ?)",
            (message.message_id, message.to_json(), message.fifo_group),
        )

    async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
        """Claims up to ``limit`` pending records, skipping FIFO groups with a claimed record."""
        claimed: list[OutboxRecord] = []
        rows: list[Any] = []

        def claim(db: sqlite3.Connection) -> None:
            nonlocal rows
            now = time.time()
            until = now + self.lease
            rows = db.execute(
                f"SELECT seq, id, message, attempts, fifo_group FROM {self.table}"
                " WHERE abandoned = 0 AND claimed_until <= ? AND (fifo_group IS NULL OR fifo_group NOT IN"
                f" (SELECT fifo_group FROM {self.table} WHERE fifo_group IS NOT NULL AND claimed_until > ?))"
                " ORDER BY seq LIMIT ?",
                (now, now, limit),
            ).fetchall()
            db.executemany(
                f"UPDATE {self.table} SET claimed_until = ? WHERE seq = ?", [(until, row[0]) for row in rows]
            )
            held: set[str] = set()
            for _seq, identifier, message, attempts, group in rows:
                if group in held:
                    continue
                try:
                    prepared = PreparedMessage.from_json(message)
                    claimed.append(OutboxRecord(identifier, prepared, attempts, _claimed_until=until))
                except ValueError:  # the others go out
                    # Its claim and those behind it in its group run out: then a relay tries it again.
                    _LOGGER.exception(
                        "outbox record %s cannot be read (did a newer version of fanferro store it?): it is tried"
                        " again in %g s%s",
                        identifier,
                        self.lease,
                        "" if group is None else ", and its FIFO group waits",
                    )
                    if group is not None:
                        held.add(group)

        give_up = time.monotonic() + min(self.lease / 2, 5.0)
        while True:
            try:
                await self._run(claim)
            except asyncio.CancelledError:
                if claimed:  # else nobody publishes them before the lease runs out
                    try:
                        await self.release(claimed)
                    except Exception:  # it must not replace the cancellation, which ends the relay
                        _LOGGER.exception("outbox store failed to release %d claimed records", len(claimed))
                raise
            # When no row could be read, it looks behind them at once: the relay pauses after an empty claim, and
            # behind enough such rows the others were never reached before the first claims ran out.
            if claimed or not rows or time.monotonic() >= give_up:
                return claimed

    async def mark_published(self, ids: Sequence[str]) -> None:
        """Deletes published records."""
        await self._write(f"DELETE FROM {self.table} WHERE id = ?", [(identifier,) for identifier in ids])

    async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None:
        """Releases the claim and counts the attempt."""
        await self._failed(record, error, abandoned=0)

    async def mark_abandoned(self, record: OutboxRecord, error: BaseException) -> None:
        """Keeps the record, with ``abandoned`` 1, but never claims it again."""
        await self._failed(record, error, abandoned=1)

    async def release(self, records: Sequence[OutboxRecord]) -> None:
        """Releases the claims (the records stay pending, their attempts unchanged)."""
        await self._write(
            f"UPDATE {self.table} SET claimed_until = 0 WHERE {_ITS_CLAIM}", [(r.id, r._claimed_until) for r in records]
        )

    async def _failed(self, record: OutboxRecord, error: BaseException, *, abandoned: int) -> None:
        await self._write(
            f"UPDATE {self.table} SET claimed_until = 0, attempts = attempts + 1, abandoned = max(abandoned, ?),"
            f" error = ? WHERE {_ITS_CLAIM}",
            [(abandoned, f"{type(error).__name__}: {error}", record.id, record._claimed_until)],
        )

    async def _write(self, statement: str, rows: list[tuple[str | float | None, ...]]) -> None:
        await self._run(lambda db: db.executemany(statement, rows))

    def _begin(self, db: sqlite3.Connection) -> None:
        """Begins a write transaction, waiting up to ``timeout`` for other writers.

        SQLite has no queue for its write lock: a waiting connection looks every 100 ms, so one that asks again
        right after a commit gets the lock nearly every time. With commits of 0.6 s (a slow disk), a relay waited
        25 s while 44 later requests, of other relays and the application, went first. So a store looks more often
        the longer it waits, stays away for a moment after a transaction of its own (``_pause_until``), and leaves
        a lock it waited for free for as long, up to ``_TURNS`` times: with several relays, one of them would
        otherwise take it before the application looks again.
        """
        import sqlite3

        started = busy_since = time.monotonic()
        busy, turns = False, _TURNS
        while True:
            try:
                # IMMEDIATE: one claim at a time, so that two never both find a FIFO group free.
                db.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as error:
                now = time.monotonic()
                waited = now - started
                if error.sqlite_errorcode & 0xFF != sqlite3.SQLITE_BUSY or waited >= self.timeout:
                    raise
                if not busy:
                    busy, busy_since = True, now
                often = max(0.002, 0.1 / (1 + waited) ** 2)  # 100 ms at first, 25 ms after 1 s, 4 ms after 4 s
                time.sleep(min(often, waited + 0.001, self.timeout - waited))
                continue
            now = time.monotonic()
            pause = min(now - busy_since, _MAX_PAUSE)
            if not busy or not turns or now - started + pause >= self.timeout:
                break
            db.execute("ROLLBACK")  # free after others had it: those that look every 100 ms go first
            busy, turns = False, turns - 1
            time.sleep(pause)
        milliseconds = int(min(self.timeout * 1000, 2**31 - 1))  # SQLite takes no more, and more means 0 to it
        db.execute(f"PRAGMA busy_timeout = {milliseconds}")  # the commit may wait for readers

    async def _run(self, work: Callable[[sqlite3.Connection], object]) -> None:
        """Runs ``work`` in a write transaction of its own, in a thread, and waits for its end.

        Also when it is cancelled: a call that applied later might end the claim of another relay.
        """

        def transaction() -> None:
            import sqlite3  # not every Python has it

            time.sleep(max(0.0, self._pause_until - time.monotonic()))
            with contextlib.closing(sqlite3.connect(self.path, timeout=0, isolation_level=None)) as db:
                self._begin(db)
                began = time.monotonic()
                try:
                    with db:
                        work(db)
                finally:
                    ended = time.monotonic()
                    self._pause_until = ended + min(ended - began, _MAX_PAUSE)

        # Not a task (asyncio.to_thread): asyncio.run cancels every task as it ends, and the thread goes on.
        running = asyncio.get_running_loop().run_in_executor(None, contextvars.copy_context().run, transaction)
        try:
            await asyncio.shield(running)
        except asyncio.CancelledError:
            while not running.done():  # however often it is cancelled
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.wait([running])
            running.exception()  # retrieved: the cancellation goes first
            raise


# ruff: enable[S608]


class OutboxRelay:
    """Publishes pending outbox records.

    Records for standard destinations are sent in batches of ten, up to eight at once per destination.
    Records for FIFO destinations are sent one by one in order within their message group, and a
    failure stops the rest of that group for the round, so the group's order is preserved; up to
    eight groups per destination are sent at once. The destinations are sent to at the same time. The
    relay calls the store one call at a time. Several relays keep that order only if the store claims the
    records of a FIFO group exclusively (see :class:`OutboxStore`); otherwise run a single relay for
    FIFO destinations.

    A round marks the records it published as soon as it knows, and releases the claims of those it
    did not attempt, also when it fails or is cancelled (e.g. the task running :meth:`run` at
    shutdown). A store must therefore accept a record being marked published again. When marking
    fails, the relay pauses for ``poll_interval`` and tries once more (without the pause when it is stopped or
    cancelled); if that fails too, the records are published again when their claims run out, not before.

    A record that its destination refuses ``max_attempts`` times for what it is (an invalid
    attribute, too large) is given up (:meth:`OutboxStore.mark_abandoned`): it no longer holds back
    the records behind it, and a FIFO group continues with its next record, as after dead-lettering.
    The relay counts these failures itself (a restarted relay starts again from zero).

    Nothing else counts, and such records are retried until they are published: errors that may pass
    (throttling, timeouts, network errors), rounds spent behind an earlier record of a FIFO group,
    and errors that would refuse any message (a missing permission, expired credentials, a KMS key, a
    topic or queue that does not exist). A destination with an error of that last sort is logged once
    as an error by the ``fanferro.outbox`` logger, and tried with one record every ``poll_interval``.
    Records of other destinations go out meanwhile, past up to 1,000 that wait, and so do records that
    need no upload when S3 refuses large payloads. :meth:`health` tells which destinations refuse, and
    when the oldest record that waits was prepared.

    :meth:`Client.run() <fanferro.Client.run>` runs a relay beside the consumers, or alone, and ends its last
    round before the client closes.

    A round ends within ``round_timeout``, whatever AWS does, and releases what it has not published. While
    nothing works, because AWS throttles, fails or does not answer, or because the store fails, the pauses
    between rounds double from ``poll_interval`` up to 10 seconds; one published record ends that. A
    destination that accepted nothing in a round is tried with one record in the next, then with twice as
    many after each that worked, while the relay looks past its other records.

    Args:
        client: The fanferro client.
        store: The outbox store.
        batch_size: Records claimed per round (default 50).
        poll_interval: Pause after an empty or failed round, or one whose records could not be marked,
            in seconds or a ``timedelta`` (default 1 second). Longer while nothing works (see above).
        round_timeout: How long a round may take to claim and publish its records, in seconds or a
            ``timedelta`` (default 30 seconds; ``None``: no limit). Records that AWS or the store did not
            answer for by then are released, without counting an attempt, and a later round publishes
            them. A message that AWS accepted without the relay knowing is then sent twice, as after any
            timeout. Make it longer than the upload of your largest payload takes, since a record that needs
            more is never published, and keep it below the lease of the store, with room to mark what was
            published: a relay that still publishes when its claims run out sends the same records as another.
        max_attempts: Attempts refused for what the record is before it is given up (default 10;
            ``None``: retry it forever).
        max_store_failures: End :meth:`run` with the error of the store once calls of it failed in this
            many rounds in a row, so that the process ends and is restarted, as ``max_receive_failures`` does
            for a consumer (default ``None``: go on trying, since a database comes back). With the pauses
            of a failing store, 10 rounds take about a minute.
        name: Tells the relay from others in :meth:`health`, ``client.health().relays`` and probes.
    """

    def __init__(
        self,
        client: Client,
        store: OutboxStore,
        *,
        batch_size: int = 50,
        poll_interval: Duration = 1.0,
        round_timeout: Duration | None = 30.0,
        max_attempts: int | None = 10,
        max_store_failures: int | None = None,
        name: str = "outbox",
    ) -> None:
        if max_attempts is not None and max_attempts < 1:
            raise ConfigurationError("max_attempts must be at least 1 (or None)")
        if max_store_failures is not None and max_store_failures < 1:
            raise ConfigurationError(f"max_store_failures must be at least 1 (or None), got {max_store_failures}")
        self.client = client
        self.store = store
        self.batch_size = batch_size
        self.poll_interval: float = seconds(poll_interval, "poll_interval")
        self.round_timeout: float | None = optional_seconds(round_timeout, "round_timeout")
        if self.round_timeout == 0:
            raise ConfigurationError("round_timeout must be more than 0 seconds (or None)")
        self.max_attempts = max_attempts
        self.max_store_failures = max_store_failures
        self.name = name
        self._task: asyncio.Task[Any] | None = None
        """What runs :meth:`run`."""
        self._ended: asyncio.Future[None] | None = None
        self._gave_up = False
        """Whether :meth:`run` ended with an error."""
        self._stopped = asyncio.Event()
        self._state: RelayState = "created"
        self._waiting_since: float | None = None
        """Since when the relay has waited for an answer (monotonic; ``None`` while it pauses)."""
        self._store_error: BaseException | None = None
        """An error of the store in the current round."""
        self._store_failures = 0
        self._store_reported: dict[str, float] = {}
        """When a failure of each method of the store was last reported (monotonic)."""
        self._marks_fail: float | None = None
        """When marking published records last failed, unless it worked since (monotonic)."""
        self._driven = False
        """Whether the application calls :meth:`run_once` itself rather than run the relay."""
        self._last_store_error: RelayFailure | None = None
        self._last_publish_error: RelayFailure | None = None
        self._last_round_at: datetime | None = None
        self._unpublished_since: float | None = None
        """Since when rounds have found records and published none (monotonic)."""
        self._last_unpublished: float = 0.0
        """When the latest such round ended (monotonic)."""
        self._oldest_pending: datetime | None = None
        self._warned_store = False
        # Failures for good per record id: rounds of temporary errors, or of waiting behind an earlier
        # record of a FIFO group, are attempts for the store but do not count towards giving up.
        self._failures: dict[str, int] = {}
        self._uploads_refused: dict[str, None] = {}
        """Ids of the records whose payload S3 refused when they were last tried (oldest first)."""
        self._refusing: dict[str, _Refusal] = {}
        """Destinations that refuse every message."""
        self._refused_pause = 0.0
        """Seconds between two tries of such a destination: ``poll_interval`` in :meth:`run`, 0 for single rounds."""
        self._waiting = 0
        """Records of such destinations in the last round: the next one claims as many more."""
        self._unmarked: list[str] = []
        """Ids of records published in the last round that the store failed to mark."""
        self._nothing_works = False
        """Whether the last round could publish nothing for a reason that may pass."""
        self._room_of: dict[str, int] = {}
        """How many records a round tries for a destination that accepted nothing lately (the others: no limit)."""
        self._silent_until: dict[str, float] = {}
        """Destinations that gave no answer when last tried, and until when others go first (monotonic)."""
        self._left_out = 0
        """Records that the last round left out for that: the next one claims as many more."""
        self._failed_last: dict[str, float | None] = {}
        """Records and FIFO groups that failed when they were last tried (the latest last).

        For those that had no answer in time, when to try them again although there are others (monotonic).
        """
        self._settling: set[asyncio.Task[None]] = set()
        self._register()

    def _register(self) -> None:
        register = getattr(self.client, "_register_relay", None)  # a stand-in for the client may lack it
        if register is not None:
            register(self)

    def __repr__(self) -> str:
        return f"OutboxRelay(name={self.name!r}, store={type(self.store).__name__}, state={self._state!r})"

    @property
    def state(self) -> RelayState:
        """What :meth:`run` does: ``"created"``, ``"running"``, ``"stopping"`` or ``"stopped"``."""
        return self._state

    def health(self) -> RelayHealth:
        """Liveness and readiness of :meth:`run`: whether a round is stuck, the store fails, or AWS refuses.

        ``relay.health().healthy()`` is the liveness verdict, ``ready()`` the readiness verdict, and
        ``problems()`` and ``not_ready()`` say why not (see :class:`~fanferro.stats.RelayHealth`). Cheap: it asks
        neither the store nor AWS; safe to call from another thread. ``client.health()`` and the probes of
        :mod:`fanferro.health` include every relay of a client.
        """
        now = time.monotonic()
        waiting_since, unpublished_since = self._waiting_since, self._unpublished_since
        store_timeout = getattr(self.store, "timeout", None)
        return RelayHealth(
            name=self.name,
            store=type(self.store).__name__,
            state=self._state,
            failed=self._gave_up,
            last_round_at=self._last_round_at,
            round_gap=round(max(0.0, now - waiting_since), 6) if waiting_since is not None else 0.0,
            round_timeout=self.round_timeout,
            store_timeout=float(store_timeout) if isinstance(store_timeout, int | float) else None,
            publish_gap=(
                round(max(0.0, self._last_unpublished - unpublished_since), 6) if unpublished_since is not None else 0.0
            ),
            last_publish_error=self._last_publish_error,
            consecutive_store_failures=self._store_failures,
            last_store_error=self._last_store_error,
            refusing={refusal.name: refusal.failure for refusal in list(self._refusing.values())},
            waiting=self._waiting,
            oldest_pending_at=self._oldest_pending,
        )

    def _progressed(self) -> None:
        """Notes that the store or AWS answered: the next answer may take as long again."""
        if self._waiting_since is not None:
            self._waiting_since = time.monotonic()

    def _store_failed(self, error: BaseException, method: str, text: str, **fields: Any) -> None:
        """Notes an error of the store in the current round, and reports it at most once a minute per method."""
        now = time.monotonic()
        if method == "mark_published":
            self._marks_fail = now
        self._store_error = error
        self._last_store_error = RelayFailure._from_error(error, datetime.now(UTC))
        reported = self._store_reported.get(method)
        if reported is not None and now - reported < _REPORTED_EVERY:
            _LOGGER.debug("%s", text, exc_info=error)
            return
        self._store_reported[method] = now
        self._emit(
            EventKind.OUTBOX_STORE_FAILED,
            text,
            exception=error,
            store=type(self.store).__name__,
            method=method,
            consecutive_failures=self._store_failures + 1,
            **fields,
        )

    def _emit(self, kind: EventKind, text: str, *, exception: BaseException | None = None, **fields: Any) -> None:
        events = getattr(self.client, "events", None)  # a stand-in for the client may lack it
        if events is not None:
            events.emit(kind, text, exception=exception, relay=self.name, **fields)

    def _recovered(self, destination: str, reason: str) -> None:
        text = (
            "outbox relay publishes to {} again" if reason == "published" else "no outbox record waits for {} any more"
        )
        kind = EventKind.OUTBOX_DESTINATION_RECOVERED
        self._emit(kind, text.format(destination), destination=destination, reason=reason)

    def _forget_refusals(self) -> None:
        """Forgets the refusing destinations that no record has waited for in a while."""
        now = time.monotonic()
        for destination, refusal in list(self._refusing.items()):
            if now - refusal.seen > _FORGOTTEN_AFTER:
                del self._refusing[destination]
                self._recovered(refusal.name, "nothing waits")

    async def run_once(self) -> int:
        """Publishes one round of records; returns how many were published.

        Published records are marked as soon as they are known, and the claims of records not
        attempted are released (``OutboxStore.release``), also when the round is cancelled or
        stopped by an error. An error of the store while recording one record's failure is logged
        and does not end the round. Records that the store failed to mark stay claimed, and the next
        round marks them first. A round that takes longer than ``round_timeout`` ends as if it were
        cancelled, and returns.

        Raises:
            TimeoutError: The store did not answer the claim within ``round_timeout``.
        """
        if self._state == "created" and not self._driven:
            self._driven = True
            self._register()
        self._waiting_since = time.monotonic()
        self._store_error = None
        try:
            count = await self._run_round()
        except asyncio.CancelledError as error:
            task = asyncio.current_task()
            if task is None or task.cancelling():
                raise
            # Nobody cancelled the relay: it goes on, as after other errors.
            failure = RuntimeError("the outbox store raised CancelledError, although the relay was not cancelled")
            self._store_failed(failure, "claim_batch", "outbox relay round failed")
            self._store_failures += 1
            raise failure from error
        except Exception as error:
            if self._store_error is None:
                self._store_failed(error, "claim_batch", "outbox store failed to claim records")
            self._store_failures += 1
            raise
        finally:
            self._waiting_since = None
        if self._store_error is not None:
            self._store_failures += 1
            return count
        self._last_round_at = datetime.now(UTC)
        # What was published and could not be marked stays claimed, so that the next rounds are empty: they do not
        # tell that marking works again.
        if self._marks_fail is None or time.monotonic() - self._marks_fail > _FORGOTTEN_AFTER:
            self._store_failures = 0
        return count

    async def _run_round(self) -> int:
        await self._mark_again()
        self._progressed()
        self._nothing_works = False
        deadline = None if self.round_timeout is None else asyncio.get_running_loop().time() + self.round_timeout
        looked_past = min(self._waiting + self._left_out, _MAX_LOOKED_PAST)
        clock = asyncio.timeout_at(deadline)
        try:
            async with clock:
                records = list(await self.store.claim_batch(self.batch_size + looked_past))
        except TimeoutError as error:
            if not clock.expired():
                raise
            raise TimeoutError(
                f"the outbox store did not answer claim_batch() within {self.round_timeout:g} s (round_timeout)"
            ) from error
        self._progressed()
        if not records:
            self._waiting = self._left_out = 0
            # Another relay may hold the records that could not be published.
            if self._unpublished_since is None or time.monotonic() - self._last_unpublished > _FORGOTTEN_AFTER:
                self._oldest_pending = self._unpublished_since = None
            self._forget_refusals()
            return 0
        round_ = _Round(self, records)
        self._oldest_pending = round_.oldest_pending()
        cancelled = False
        clock = asyncio.timeout_at(deadline)
        try:
            async with clock:
                await round_.run()
        except asyncio.CancelledError:
            cancelled = True
            raise
        except TimeoutError:
            if not clock.expired():
                raise
            round_.timed_out = True
        finally:
            # A cancelled round (relay.run() cancelled at shutdown) still marks what it published and
            # releases the rest.
            self._progressed()
            await self._finish(round_.settle, cancelled=cancelled)
            self._oldest_pending = round_.oldest_pending()
        if round_.timed_out:
            unanswered = round_.unanswered
            _LOGGER.warning(
                "outbox round ended after %g s (round_timeout): %d of %d records published; no answer for %d (%s)",
                self.round_timeout,
                len(round_.published),
                len(records),
                len(unanswered),
                ", ".join(unanswered[:10]) + (", ..." if len(unanswered) > 10 else ""),
            )
        self._nothing_works = round_.nothing_works() is not None
        if round_.published:
            self._unpublished_since = None
        elif (error := round_.why_nothing()) is not None:
            self._last_publish_error = RelayFailure._from_error(error, datetime.now(UTC))
            self._last_unpublished = time.monotonic()
            if self._unpublished_since is None:
                self._unpublished_since = self._last_unpublished
        return len(round_.published)

    async def _finish(self, work: Callable[[], Coroutine[Any, Any, None]], *, cancelled: bool = False) -> None:
        """Waits for ``work``, also when it is cancelled meanwhile; the second cancellation leaves it to finish.

        ``asyncio.run`` cancels every task as it ends, that of ``work`` included, which is then done again:
        it is the last chance to mark what was published and to release the rest.
        """
        task = self._settle(work)
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            if not cancelled or task.cancelling():
                await asyncio.wait([task])
                if task.cancelled():
                    await asyncio.shield(self._settle(work))
            raise

    def _settle(self, work: Callable[[], Coroutine[Any, Any, None]]) -> asyncio.Task[None]:
        task = asyncio.create_task(work())
        self._settling.add(task)
        task.add_done_callback(self._settling.discard)
        return task

    async def _mark_again(self, *, cancelled: bool = False) -> None:
        """Marks what the store failed to mark in the last round, once: their claims may run out later."""
        ids, self._unmarked = self._unmarked, []
        if ids:
            await self._finish(lambda: self._mark(ids), cancelled=cancelled)

    async def _mark(self, ids: list[str]) -> None:
        try:
            await self.store.mark_published(ids)
        except Exception as error:  # noqa: BLE001 - reported: the claims run out
            text = (
                f"outbox store failed again to mark {len(ids)} published records: they are published again when their"
                " claims run out"
            )
            self._store_failed(error, "mark_published", text, record_ids=ids[:10])
        else:
            self._marks_fail = None
            self._forget_failures(ids)

    def _forget_failures(self, ids: Sequence[str]) -> None:
        if self._failures:
            for identifier in ids:
                self._failures.pop(identifier, None)

    def _destination(self, record: OutboxRecord) -> str:
        """What tells a record's destination from others (its ARN or URL, or else its name).

        Records whose payload S3 refused have one of their own: they wait for the bucket.
        """
        name = _destination(record)
        return name + _PAYLOADS if record.id in self._uploads_refused else name

    def _note_upload(self, record: OutboxRecord, *, refused: bool, uploaded: bool = False) -> None:
        """Remembers whether S3 refused the payload of ``record``."""
        if refused:
            self._uploads_refused[record.id] = None
            if len(self._uploads_refused) > _MAX_FAILING_RECORDS:
                del self._uploads_refused[next(iter(self._uploads_refused))]
            return
        if record.id in self._uploads_refused:
            del self._uploads_refused[record.id]
            uploaded = True
        # The others that waited for the bucket are due.
        if uploaded and self._refusing.pop(_destination(record) + _PAYLOADS, None) is not None:
            self._recovered(record.message.destination_name + " (large payloads)", "published")

    async def _failed(self, record: OutboxRecord, error: BaseException) -> bool:
        """Records a failed attempt, or gives the record up (see :class:`OutboxRelay`): whether the store did."""
        failures = self._failures
        count = 0
        its_own_fault = getattr(error, "kind", None) not in _REFUSED_BY_DESTINATION
        if its_own_fault and not getattr(error, "retryable", False):
            count = failures.pop(record.id, 0) + 1
            failures[record.id] = count  # most recent last
            if len(failures) > _MAX_FAILING_RECORDS:
                del failures[next(iter(failures))]
        if self.max_attempts is not None and count >= self.max_attempts:
            abandon = getattr(self.store, "mark_abandoned", None)
            if abandon is not None:
                if not await self._tells(record, "mark_abandoned", abandon(record, error)):
                    return False
                failures.pop(record.id, None)
                telemetry = getattr(self.client, "_telemetry", None)
                if telemetry is not None:
                    telemetry.record_abandoned(self.name, record.message.destination_name)
                self._emit(
                    EventKind.OUTBOX_RECORD_ABANDONED,
                    f"outbox record {record.id} given up after {count} attempts that failed for good",
                    exception=error,
                    record_id=record.id,
                    destination=record.message.destination_name,
                    message_id=record.message.message_id,
                    message_type=record.message.message_type,
                    attempt=count,
                )
                return True
            if not self._warned_store:
                self._warned_store = True
                _LOGGER.warning(
                    "outbox record %s keeps failing (%s), but %s has no mark_abandoned(): it is retried forever "
                    "and holds back the records behind it",
                    record.id,
                    error,
                    type(self.store).__name__,
                )
        return await self._tells(record, "mark_failed", self.store.mark_failed(record, error))

    async def _tells(self, record: OutboxRecord, method: str, call: Awaitable[None]) -> bool:
        """Awaits a call that tells the store of a failed attempt: whether it worked (else its error is reported)."""
        try:
            await call
        except Exception as error:  # noqa: BLE001 - reported, and the round goes on
            text = f"outbox store failed to record the failed attempt of record {record.id}"
            self._store_failed(error, method, text, record_id=record.id)
            return False
        return True

    async def run(self) -> None:
        """Publishes continuously until :meth:`stop` is called.

        ``await client.run()`` does the same, with signals and the other relays and consumers.

        Raises:
            RuntimeError: The relay is running already.
            Exception: The error of the store, after ``max_store_failures``.
        """
        self._begin()
        await self._run()

    def _start(self) -> asyncio.Task[None]:
        """:meth:`run` in a task: running, and so stopped by :meth:`stop`, from now on."""
        self._begin()
        task = asyncio.get_running_loop().create_task(self._run(), name=f"fanferro-outbox-{self.name}")
        task.add_done_callback(lambda _: self._end())  # a task cancelled before it began runs no code
        return task

    def _check_idle(self) -> None:
        if self._state in ("running", "stopping"):
            raise RuntimeError(
                f"outbox relay {self.name!r} is already {self._state}: client.run() runs the relays of its client,"
                " so don't run them in a task of your own as well"
            )

    def _begin(self) -> None:
        self._check_idle()
        self._state = "running"
        self._gave_up = False
        self._store_failures = 0
        self._driven = False
        self._register()
        self._stopped.clear()
        self._ended = asyncio.get_running_loop().create_future()

    async def _run(self) -> None:
        self._task = asyncio.current_task()
        self._refused_pause = pause = self.poll_interval
        cancelled = False
        try:
            self._check_lease()
            while not self._stopped.is_set():
                try:
                    count = await self.run_once()
                except Exception as error:
                    _LOGGER.debug("outbox relay round failed", exc_info=True)  # reported by run_once()
                    count, self._nothing_works = 0, True
                    self._give_up(error)
                else:
                    self._give_up(self._store_error)
                if not self._nothing_works:
                    pause = self.poll_interval
                if count == 0 or self._unmarked:
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(self._stopped.wait(), timeout=pause)
                if self._nothing_works:
                    pause = min(pause * 2 or 0.1, max(_LONGEST_PAUSE, self.poll_interval))
        except asyncio.CancelledError:
            cancelled = True
            raise
        except BaseException:
            self._gave_up = True
            raise
        finally:
            # No next round does: else they are published again after the lease. (Cancelled twice, the
            # last round may still be settling: the store gets one call at a time.)
            try:
                if all(task.done() for task in self._settling):
                    await self._mark_again(cancelled=cancelled)
            finally:
                self._end()

    def _end(self) -> None:
        if self._ended is None or self._ended.done():
            return
        self._ended.set_result(None)
        self._state = "stopped"
        self._task = None

    def _give_up(self, error: BaseException | None) -> None:
        """Raises the store's error once it failed in ``max_store_failures`` rounds in a row."""
        if error is None or self.max_store_failures is None or self._store_failures < self.max_store_failures:
            return
        self._emit(
            EventKind.OUTBOX_STORE_FAILED,
            f"outbox relay {self.name} stops: its store failed in {self._store_failures} rounds in a row",
            exception=error,
            store=type(self.store).__name__,
            consecutive_failures=self._store_failures,
        )
        raise error

    async def _wait_ended(self) -> None:
        """Waits until :meth:`run` has ended, unless it is what calls this or belongs to another event loop."""
        ended = self._ended
        if ended is None or asyncio.current_task() is self._task or ended.get_loop() is not asyncio.get_running_loop():
            return
        await asyncio.wait([ended])

    def _check_lease(self) -> None:
        """Warns when claims run out before a round ends, if the store has a ``lease`` as fanferro's have."""
        lease = getattr(self.store, "lease", None)
        if not isinstance(lease, int | float) or isinstance(lease, bool):
            return
        if self.round_timeout is None or self.round_timeout < lease:
            return
        self.client.events.emit(
            EventKind.CONFIG_WARNING,
            f"the outbox relay's round_timeout ({self.round_timeout:g} s) is not shorter than the lease of its store"
            f" ({lease:g} s): another relay may publish the records that this one still publishes; pass a longer"
            " lease or a shorter round_timeout",
        )

    def stop(self) -> None:
        """Stops :meth:`run` after the current round."""
        if self._state == "running":
            self._state = "stopping"
        self._stopped.set()
