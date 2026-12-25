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
import inspect
import itertools
import logging
import math
import os
import time
import uuid
import weakref
from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal, Protocol

from fanferro._checks import check_options
from fanferro._fork import ForkSafeLock
from fanferro._utils import Duration, PendingRun, cancelled_by_itself, optional_seconds, seconds
from fanferro.errors import ConfigurationError, ShutdownError
from fanferro.events import EventKind, failure_is_due
from fanferro.messages import BatchFailure, PreparedMessage, PublishResult
from fanferro.stats import RelayFailure, RelayHealth

if TYPE_CHECKING:
    import sqlite3
    from collections.abc import Awaitable, Callable, Coroutine, Generator, Iterable, Sequence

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
    when a round ends early (its time is over, its task is cancelled, or an error stops it) for the records it had
    claimed but not attempted, and for records whose ``mark_failed`` raised,
    to end their claims; they stay pending and are not counted as attempts. It is also called for
    records that wait for a destination that accepts nothing (see :class:`OutboxRelay`) and, once calls of
    the store that failed took half a second in a round, for the other records that fail in it, and in the
    next round for those whose calls were slow, without a ``mark_failed`` (the relay counts such attempts
    towards ``max_attempts`` itself). A round may call it twice.
    Without it, the relay calls :meth:`mark_failed` for them instead, and leaves the claims of those
    that wait to run out, so that a FIFO group of such a destination may wait for its lease.

    A relay calls its store one call at a time. Once it is to stop or was cancelled, it cancels a call that takes longer
    than 30 seconds, or than 5 seconds more than twice the store's ``timeout`` if that is longer: a store
    that waits for its database longer than that has an attribute ``timeout`` with the seconds it waits.
    All calls after a cancelled one get 5 seconds together. So set a timeout in the database driver,
    and let a cancelled call end. A method that closes the client awaits ``client.close()`` directly, not
    through a task made for it (``asyncio.gather()``), as the relay would wait for that task.

    Delivery stays at least once whatever the store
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

    async def mark_abandoned(self, record: OutboxRecord, error: BaseException) -> bool | None:
        """Gives a record up: it was refused ``OutboxRelay.max_attempts`` times for what it is.

        Keep the record for inspection and count the attempt, but never claim it again (and end its
        claim). Without this method the relay retries such records forever, and they hold back
        the records behind them.

        Return ``False`` when you gave nothing up because the claim had run out, and the record is another
        relay's now, is published or was given up by that relay: this one then does not report it. A store that
        cannot tell returns nothing.
        """
        ...


_MAX_FAILING_RECORDS = 10_000
"""Records whose failures a relay counts (the oldest are forgotten first)."""

_MAX_LOOKED_PAST = 1000
"""Records of destinations in trouble that a round claims on top of its batch, to see those behind them."""

_REFUSED_BY_DESTINATION = frozenset({"access_denied", "kms", "not_found"})
"""Kinds of AWS errors that would refuse any message: permissions, credentials, a key or a missing destination."""

_LONGEST_PAUSE = 10.0
"""Seconds between the tries of a destination that fails, or of a store (or ``poll_interval``, if that is longer)."""

_STOP_PATIENCE = 30.0
"""Seconds that a call of the store may take once the relay was asked to stop, before it is cut off."""

_LAST_ANSWERS = 5.0
"""Seconds that all further calls may take together after that."""

_FAILING_CALLS = 0.5
"""Seconds that a round's calls of the store may take to fail, before it tells it of no other failed record alone."""

_MAX_CONCURRENT_GROUPS = 8
"""FIFO message groups of a destination a round publishes at once (each group's records one after another)."""

_MAX_CONCURRENT_BATCHES = 8
"""Batches of a standard destination a round publishes at once."""

_BATCH = 10
"""Records per batch: what one call takes, so that a round that ends loses the results of no other calls."""


_REPORTED_EVERY = 60.0
"""Seconds between two events about a failing method of a store, and about the same failure of a destination."""

_MAX_REPORTED = 10_000
"""Failures of destinations and records whose last report a relay remembers."""

_FORGOTTEN_AFTER = 120.0
"""Seconds after which :meth:`OutboxRelay.health` forgets a failure whose records no round saw again.

A destination in trouble, and marks that failed: another relay published the
records, or they were given up by hand. Longer than the usual lease: until it ends, the records may be claimed, by
another relay or for a store without ``release``."""


_PAYLOADS = " payloads"
"""Ends the name of what stands for a destination's records whose payload S3 did not take."""


def _address(message: PreparedMessage) -> str:
    """What tells a message's destination from others (its ARN or URL, or else its name)."""
    return str(message.destination.get("arn") or message.destination.get("url") or message.destination_name)


def _destination(record: OutboxRecord) -> str:
    """The :func:`_address` of a record's message."""
    return _address(record.message)


def _kind(record: OutboxRecord) -> str:
    """Whether a record goes to a ``"queue"`` or a ``"topic"``."""
    return str(record.message.destination.get("kind", "queue"))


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


def _answers(error: BaseException) -> bool:
    """Whether ``error`` is an answer of SNS or SQS, rather than of S3 or from before the call."""
    return getattr(error, "service", None) in ("sns", "sqs")


class _HeldBack(Exception):  # noqa: N818 - not an error of the record itself
    """A FIFO record not attempted because an earlier record of its group failed this round."""

    retryable = True


class _NoAnswer(TimeoutError):  # noqa: N818 - reported by the name of what it is, a TimeoutError
    """A call of the store that was cut off after a stop."""


class _NotAttempted(Exception):  # noqa: N818 - not an error of the record itself
    """Passed to ``mark_failed`` for a record the round did not attempt (stores without ``release``)."""

    retryable = True


def _refuses_any(error: BaseException) -> bool:
    """Whether the destination, its bucket or the relay's client would fail any message this way."""
    if getattr(error, "kind", None) in _REFUSED_BY_DESTINATION:
        return True
    if getattr(error, "retryable", False):
        return False
    if isinstance(error, (ShutdownError, ConfigurationError)):  # a client from before a fork, or without a region
        return True
    if getattr(error, "service", None) in ("s3", "sts"):  # of the message they get only its id, in the object's key
        return getattr(error, "code", None) != "KeyTooLongError"
    # What SNS says to the ARN of a topic in another region (docs/parity S3).
    return getattr(error, "kind", None) == "invalid_request" and "TopicArn" in str(error)


def _may_pass(error: BaseException) -> bool:
    """Whether AWS may accept the record later: it throttled, failed or did not answer."""
    return bool(getattr(error, "retryable", False)) and not isinstance(error, _HeldBack)


def _turn(record: OutboxRecord) -> str:
    """What takes turns with others: a record, or its FIFO group as a whole."""
    return record.message.fifo_group or record.id


@dataclass(slots=True)
class _Trouble:
    """A destination that accepted nothing when it was last tried, whatever the reason. One accepted record ends it."""

    name: str
    """What :meth:`OutboxRelay.health` calls it; empty for a slow record, which is no destination."""
    since: float
    """When it first accepted nothing (monotonic)."""
    kind: str = "queue"
    """Or ``"topic"``: one of each may share a name."""
    until: float = 0.0
    """When to try it again, with one record (monotonic), unless others work (:meth:`due`)."""
    wait: float = 0.0
    """The pause after the last try, unless that took long: twice the one before, up to 10 seconds."""
    took: float = 0.0
    """Seconds the last try took, up to the end of the round."""
    accepted: int = 0
    """How many records the relay had published when the last try ended."""
    refusing: bool = False
    """Whether it refuses every message (a missing permission, topic or key)."""
    failure: RelayFailure | None = None
    seen: float = 0.0
    """When a round last had a record for it (monotonic)."""
    missing: float | None = None
    """When a round first had none since."""
    tried: dict[str, bool] = field(default_factory=dict[str, bool])
    """Records and FIFO groups it was tried with, and whether they had no answer: they take turns."""

    def due(self, accepted: int, *, others: bool) -> float:
        """When to try it again (monotonic), by how many records the relay has published so far.

        Once others work after the last try they get twice the time that it took, and so they do while there are, or
        may be, records for ``others`` to try first. If none works (the network is gone, or there is no other),
        waiting longer would only keep back what could go out again.
        """
        if accepted == self.accepted and not others:
            return self.until
        return self.until + max(0.0, 2 * self.took - self.wait)


def _note_running_task(known: set[asyncio.Future[Any]] | set[asyncio.Task[None]]) -> None:
    task: Any = asyncio.current_task()
    known.add(task)


async def _together(coroutines: list[Coroutine[Any, Any, None]], known: set[asyncio.Future[Any]]) -> None:
    """Runs coroutines at once, raising the first error as it is. Their tasks are ``known`` while they run.

    When one raises, the others are cancelled and waited for first. ``KeyboardInterrupt`` is
    raised here too, rather than handed to the event loop as a task would.
    """
    tasks: list[asyncio.Future[BaseException | None]] = []

    async def guarded(coroutine: Coroutine[Any, Any, None]) -> BaseException | None:
        _note_running_task(known)  # an eager task factory runs this before its task is returned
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
    known.update(tasks)
    for task in tasks:
        task.add_done_callback(known.discard)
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
        self._limit = relay._claims()
        """How many records the round claimed at most."""
        self.published: list[str] = []
        """Ids of the records published this round."""
        self._marked = 0
        """How many of :attr:`published` were passed to ``mark_published``."""
        self._unsettled = {r.id: r for r in records}
        """Claimed records whose claims the store has not released yet."""
        self.failed: list[tuple[OutboxRecord, BaseException]] = []
        self._refused: dict[str, tuple[str, str, BaseException]] = {}
        """Destinations that refused a record for a reason that holds for every message: name, kind and error."""
        self._waiting: set[str] = set()
        """Ids of the records that wait for a destination in trouble, or behind one that does in their FIFO group."""
        self._store_turn = asyncio.Lock()
        """Held around calls to the store: groups publish at once, but the store sees one call at a time."""
        self.timed_out = False
        """Whether the round ended because of ``round_timeout``."""
        self._tried: list[OutboxRecord] = []
        """The records the round chose to publish."""
        self._sending: dict[str, float] = {}
        """Ids of the records whose publish has no result yet, and when they were sent."""
        self._took: dict[str, float] = {}
        """Seconds until the result of each record, or until the end of the round."""
        self._unrecorded: list[tuple[OutboxRecord, BaseException]] = []
        """Failures of batches that the store has not been told of."""

    @property
    def unanswered(self) -> Sequence[str]:
        """Ids of the records that were being sent when the round ended."""
        return list(self._sending)

    def oldest_pending(self) -> datetime | None:
        """When the oldest of the records not published (yet) was prepared."""
        done = self.relay._given_up.union(self.published)
        return min((_prepared_at(record) for record in self.records if record.id not in done), default=None)

    def _attempted(self) -> list[OutboxRecord]:
        """The records to publish now: a batch of them, and one for each destination in trouble that is due.

        The others are released without an attempt when the round ends, those of a FIFO group behind
        one of them included.
        """
        now = time.monotonic()
        troubles = self.relay._troubles
        others = self._unseen() or self._others()
        waiting: dict[str, list[OutboxRecord]] = {}
        blocked: set[str] = set()  # groups with a record that waits: those behind it cannot try a destination
        for record in self.records:
            group = record.message.fifo_group
            if (destination := self.relay._destination(record)) in troubles:
                if group is None or group not in blocked:
                    waiting.setdefault(destination, []).append(record)
                if group is not None:
                    blocked.add(group)
        due = {
            name
            for name in waiting
            if troubles[name].due(self.relay._accepted, others=others) <= now
            or self.relay._state not in ("running", "stopping")
        }
        slow = {name for name in waiting if troubles[name].took >= self.relay._half_a_round()}
        if due & slow:  # together: taking turns, they would hold up every round
            due |= slow
        probes = {self._probe(waiting[name], troubles[name]) for name in due}
        chosen: list[OutboxRecord] = []
        room = self.relay.batch_size
        held: set[str] = set()
        for record in self.records:
            group = record.message.fifo_group
            if group is not None and group in held:
                continue
            waits = self.relay._destination(record) in troubles
            if attempted := record.id in probes or (not waits and room > 0):
                chosen.append(record)
                room -= not waits
            if group is not None and (waits or not attempted):
                held.add(group)
        return chosen

    def _probe(self, records: list[OutboxRecord], trouble: _Trouble) -> str:
        """The id of the record to try the destination with: the oldest that was not tried yet, in turns.

        Not one that was refused for what it is, which would be refused either way, nor a later one of
        its FIFO group, which must not go first, unless there is no other.
        """
        unfit = self.relay._failures
        groups = {r.message.fifo_group for r in records if r.id in unfit} - {None}
        fit = [r for r in records if r.id not in unfit and r.message.fifo_group not in groups] or records
        if all(_turn(record) in trouble.tried for record in fit):
            trouble.tried.clear()
        record = next(record for record in fit if _turn(record) not in trouble.tried)
        trouble.tried[_turn(record)] = False
        return record.id

    async def run(self) -> None:
        standard: dict[str, list[OutboxRecord]] = {}
        groups: dict[str | None, list[OutboxRecord]] = {}
        self._tried = self._attempted()
        for record in self._tried:
            if record.message.destination.get("fifo"):
                # Whole, whatever its records wait for: two parts would go out side by side, in any order.
                groups.setdefault(record.message.fifo_group, []).append(record)
            else:
                standard.setdefault(self.relay._destination(record), []).append(record)

        async def in_turn(limit: asyncio.Semaphore, records: list[OutboxRecord]) -> None:
            async with limit:
                await self._publish_group(records)

        # Of the destination: one that does not answer takes no turns from the others. Nor do records that go
        # alone: they share a limit until one gets no answer, and then have one each.
        limits: dict[str, asyncio.Semaphore] = {}

        def limit(record: OutboxRecord, calls: int) -> asyncio.Semaphore:
            name = self.relay._destination(record)
            if _turn(record) in self.relay._alone and name not in self.relay._troubles:
                name = _destination(record) + " alone"
            return limits.setdefault(name, asyncio.Semaphore(calls))

        work = [
            self._publish_standard(records, limit(records[0], _MAX_CONCURRENT_BATCHES)) for records in standard.values()
        ]
        work.extend(in_turn(limit(group[0], _MAX_CONCURRENT_GROUPS), group) for group in groups.values())
        try:
            await _together(work, self.relay._working)
        finally:  # before the store marks what was published, which may take long
            now = time.monotonic()
            self._took.update({identifier: now - sent for identifier, sent in self._sending.items()})

    async def _publish_standard(self, records: list[OutboxRecord], limit: asyncio.Semaphore) -> None:
        """Publishes the records of a standard destination in batches, then marks them."""

        async def publish(records: list[OutboxRecord]) -> None:
            async with limit:
                self._sending.update(dict.fromkeys((record.id for record in records), time.monotonic()))
                try:
                    with self.relay._publishing():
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

        batches = [records[start : start + _BATCH] for start in range(0, len(records), _BATCH)]
        await _together([publish(batch) for batch in batches], self.relay._working)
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
            self._sending[record.id] = time.monotonic()
            try:
                with self.relay._publishing():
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

    def _answered(self, record: OutboxRecord) -> OutboxRecord:
        """Notes that publishing ``record`` had a result, or failed: it need not go alone any more."""
        if (sent := self._sending.pop(record.id, None)) is not None:
            self._took[record.id] = time.monotonic() - sent
        if _turn(record) in self.relay._alone:
            self.relay._troubles.pop(self.relay._destination(record), None)
            del self.relay._alone[_turn(record)]
        return record

    def _published(self, record: OutboxRecord, result: PublishResult) -> None:
        self._answered(record)
        self.published.append(record.id)
        self._unsettled.pop(record.id, None)
        self.relay._note_upload(record, refused=False, uploaded=result.offloaded is not None)
        self.relay._accepted += 1
        self.relay._works_again(self.relay._destination(record))

    async def failed_attempt(self, record: OutboxRecord, error: BaseException) -> None:
        """Tells the store (an error of the store is logged: the round goes on)."""
        self._answered(record)
        self.failed.append((record, error))
        refused = _refuses_any(error)
        # Only records with a large payload need its bucket: the others of the destination go out.
        # (An upload asks STS for the account that owns the bucket; nothing else here does.)
        upload = getattr(error, "service", None) in ("s3", "sts")
        if refused or _may_pass(error) or _answers(error):
            # An answer of SNS or SQS, whatever it is, comes after the upload.
            self.relay._note_upload(record, refused=upload)
        if refused:
            told = (self.relay._named(record), _kind(record), error)
            self._refused.setdefault(self.relay._destination(record), told)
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
        self.relay._calling = "mark_published"
        try:
            with self.relay._noting_waits():
                await self.relay._answer(self.relay.store.mark_published(ids))
        except Exception as error:  # noqa: BLE001 - reported, and marked again
            text = (
                f"outbox store failed to mark {len(ids)} published records: trying again once before the next round,"
                " else they are published again when their claims run out"
            )
            self.relay._store_failed(error, text, record_ids=ids[:10])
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

    def _note_troubles(self) -> None:
        """Remembers the destinations that accepted nothing, and how many records wait for them."""
        relay = self.relay
        relay._forget_troubles(self.records)
        now = time.monotonic()
        published = set(self.published)
        accepted = {_turn(record) for record in self._tried if record.id in published}
        # Had half of the round to be answered, and nothing else of its FIFO group was.
        slow = {
            record.id
            for record in self._tried
            if self.timed_out
            and record.id in self._sending
            and self._took[record.id] >= relay._half_a_round()
            and _turn(record) not in accepted
        }
        working = {relay._destination(record) for record in self._tried if record.id in published}
        for record in self._tried:
            if record.id in slow and relay._destination(record) in working:
                relay._alone[_turn(record)] = None  # it is slow, not its destination: from now on one of its own
        while len(relay._alone) > _MAX_FAILING_RECORDS:
            del relay._alone[next(iter(relay._alone))]
        errors = {
            relay._destination(record): (relay._named(record), _kind(record), error)
            for record, error in reversed(self.failed)
            if _may_pass(error)
        }
        took: dict[str, float] = {}
        for record in self._tried:
            destination = relay._destination(record)
            took[destination] = max(took.get(destination, 0.0), self._took.get(record.id, 0.0))
            if self.timed_out and record.id in self._sending:  # however little time was left for it
                name = "" if _turn(record) in relay._alone else relay._named(record)
                errors[destination] = (name, _kind(record), TimeoutError("no answer within round_timeout"))
        errors.update(self._refused)
        for destination, (name, kind, error) in errors.items():
            if destination in working:
                continue
            trouble = relay._troubles.setdefault(destination, _Trouble(name, now, kind))
            trouble.failure = RelayFailure._from_error(error, datetime.now(UTC))
            if isinstance(error, TimeoutError):  # says neither by itself
                trouble.failure = replace(trouble.failure, category="timeout", retryable=True)
            if destination in self._refused and not trouble.refusing:
                trouble.name, trouble.refusing = name, True
                relay._emit(
                    EventKind.OUTBOX_DESTINATION_REFUSED,
                    f"outbox relay cannot publish to {name}: its records wait until that is fixed",
                    exception=error,
                    destination=name,
                    kind=trouble.kind,
                )
            trouble.seen = now
            trouble.wait = relay._longer(trouble.wait)
            trouble.took = took.get(destination, 0.0)
            trouble.until = now + trouble.wait
            trouble.accepted = relay._accepted
        for record, error in self.failed:
            destination = relay._destination(record)
            if destination in errors or destination in working or not _answers(error):
                continue
            if (trouble := relay._troubles.get(destination)) is not None:
                # Refused for what it is. Nothing shows yet that others are accepted, but the reason is another now.
                trouble.failure = RelayFailure._from_error(error, datetime.now(UTC))
        for record in self._tried:
            if record.id in slow and (trouble := relay._troubles.get(relay._destination(record))) is not None:
                trouble.tried[_turn(record)] = True
        groups: set[str] = set()
        for record in self.records if relay._troubles else ():
            group = record.message.fifo_group
            if (trouble := relay._troubles.get(relay._destination(record))) is not None:
                trouble.seen = now
            if trouble is not None or (group is not None and group in groups):
                self._waiting.add(record.id)
                if group is not None:
                    groups.add(group)
        before, relay._waiting = relay._waiting, min(len(self._waiting), _MAX_LOOKED_PAST)
        others = self._others()
        relay._due = 0.0
        relay._further = 0
        if not self._unseen():
            waiting_for = {relay._destination(record) for record in self.records} & relay._troubles.keys()
            relay._due = min(
                (relay._troubles[name].due(relay._accepted, others=others) for name in waiting_for), default=0.0
            )
        elif not others and relay._waiting > before and hasattr(relay.store, "release"):
            # Each claim holds more that waits, so there are few until all is seen. Not with a store that cannot
            # release them: what is looked past stays claimed until the lease ends.
            relay._further = relay._waiting

    def _others(self) -> bool:
        """Whether a record that is left could go out: its destination works, as does what goes before it in its group.

        Not one that was refused for what it is, which may be for ever.
        """
        published = set(self.published)
        held: set[str] = set()
        for record in self.records:
            group = record.message.fifo_group
            if record.id in published or (group is not None and group in held):
                continue
            if record.id not in self.relay._failures and self.relay._destination(record) not in self.relay._troubles:
                return True
            if group is not None:
                held.add(group)
        return False

    def _unseen(self) -> bool:
        """Whether records of others may be behind those that wait: the claim came back full, and can look further."""
        return len(self.records) >= self._limit and self.relay._waiting < _MAX_LOOKED_PAST

    async def settle(self) -> None:
        """Marks what is published and releases the claims of the records not attempted."""
        await self.mark_published()
        if self.timed_out:
            await self._record_failures()
        self._note_troubles()
        unsettled_records = list(self._unsettled.values())
        store = self.relay.store
        if unsettled_records:
            _LOGGER.debug("outbox round ended early: releasing the claims of %d records", len(unsettled_records))
            release = getattr(store, "release", None)
            self.relay._calling = "release" if release is not None else "mark_failed"
            try:
                # Those the store kept a call waiting for come last, in a call of their own: a row that is locked would
                # keep the claims of all the others too, which are then tried after it once more when their leases end.
                slow = self.relay._held_up()
                unsettled_records.sort(key=lambda record: record.id in slow)
                if release is not None:
                    first = [record for record in unsettled_records if record.id not in slow]
                    for part in (first, unsettled_records[len(first) :]):
                        if part:
                            await self.relay._answer(release(part))
                            del unsettled_records[: len(part)]
                            self.relay._progressed()
                else:
                    # The claims of records that wait run out by themselves (a write for each, every round,
                    # would be many), but for one of each destination, to try it with.
                    free = {self.relay._destination(record) for record, _error in self.failed}
                    for record in unsettled_records:
                        if record.id in self._waiting:
                            destination = self.relay._destination(record)
                            if destination in free or destination not in self.relay._troubles:
                                continue
                            free.add(destination)
                        reason = _NotAttempted("the relay round ended before this record")
                        await self.relay._answer(store.mark_failed(record, reason))
                        self.relay._progressed()
            except Exception as error:  # noqa: BLE001 - reported: the claims run out
                text = f"outbox store failed to release {len(unsettled_records)} claimed records"
                self.relay._store_failed(error, text)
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

    async def mark_abandoned(self, record: OutboxRecord, error: BaseException) -> bool | None:
        """Moves the record to :attr:`abandoned`; ``False`` if another relay took it over."""
        with self._lock:
            current = self._pending.pop(record.id, None) if self._let_go(record) else None
            if current is not None:
                self.abandoned.append(
                    OutboxRecord(current.id, current.message, current.attempts + 1, current.created_at)
                )
            return current is not None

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

    async def mark_abandoned(self, record: OutboxRecord, error: BaseException) -> bool | None:
        """Keeps the record, with ``abandoned`` 1, but never claims it again; ``False`` if another relay has it."""
        return await self._failed(record, error, abandoned=1)

    async def release(self, records: Sequence[OutboxRecord]) -> None:
        """Releases the claims (the records stay pending, their attempts unchanged)."""
        await self._write(
            f"UPDATE {self.table} SET claimed_until = 0 WHERE {_ITS_CLAIM}", [(r.id, r._claimed_until) for r in records]
        )

    async def _failed(self, record: OutboxRecord, error: BaseException, *, abandoned: int) -> bool:
        """Whether the record was still that of the claim."""
        changed = await self._write(
            f"UPDATE {self.table} SET claimed_until = 0, attempts = attempts + 1, abandoned = max(abandoned, ?),"
            f" error = ? WHERE {_ITS_CLAIM}",
            [(abandoned, f"{type(error).__name__}: {error}", record.id, record._claimed_until)],
        )
        return changed > 0

    async def _write(self, statement: str, rows: list[tuple[str | float | None, ...]]) -> int:
        """Runs ``statement`` for each of ``rows``: how many rows of the table it changed."""
        changed = 0

        def write(db: sqlite3.Connection) -> None:
            nonlocal changed
            changed = db.executemany(statement, rows).rowcount

        await self._run(write)
        return changed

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
        cancelled: asyncio.CancelledError | None = None
        while not running.done():  # however often it is cancelled
            try:
                await asyncio.wait([running])
            except asyncio.CancelledError as error:
                cancelled = error
        if cancelled is not None:
            raise cancelled from running.exception()  # which says what the database did meanwhile
        running.result()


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
    topic or queue that does not exist or is in another region, whatever S3 refuses, a client that was
    created before a ``fork()`` or has no region). A destination with an error of that last sort is reported once,
    as an ``outbox.destination_refused`` event and in the log. :meth:`health` tells which destinations refuse, and
    when the oldest record that waits was prepared.

    :meth:`Client.run() <fanferro.Client.run>` runs a relay beside the consumers, or alone, and ends its last
    round before the client closes.

    A destination that accepted nothing when it was last tried is in trouble, whatever the reason. Its
    records wait, and the relay looks past up to 1,000 of them. It is tried with one record after pauses that
    double from ``poll_interval`` to 10 seconds, and last at least twice as long as the last try took once another
    destination has accepted a record after it, or while records of others may wait; one accepted record ends
    that. While many records wait, rounds without one to publish are up to 10 seconds apart, to spare the store. A
    record or FIFO group that had no answer while others of its destination had is treated as a destination of its
    own, and records whose payload S3 does not take as one for the bucket.
    (Rounds of :meth:`run_once` that you run yourself try every destination each time.)

    Args:
        client: The fanferro client.
        store: The outbox store.
        batch_size: Records claimed per round (default 50).
        poll_interval: Pause after an empty or failed round, or one whose records could not be marked,
            in seconds or a ``timedelta`` (default 1 second). While the store fails, it doubles up to 10
            seconds.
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
            of a failing store, 10 rounds take about a minute. When marking published records failed, rounds
            that find nothing to mark do not end the row, for two minutes.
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
        check_options(OutboxRelay.__init__, locals(), but=("client",))
        if max_attempts is not None and max_attempts < 1:
            raise ConfigurationError("max_attempts must be at least 1 (or None)")
        if max_store_failures is not None and max_store_failures < 1:
            raise ConfigurationError(f"max_store_failures must be at least 1 (or None), got {max_store_failures}")
        if batch_size < 1:
            raise ConfigurationError(f"batch_size must be at least 1, got {batch_size}")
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
        self._pending_runs: weakref.WeakSet[PendingRun] = weakref.WeakSet()
        self._gave_up = False
        """Whether :meth:`run` ended with an error."""
        self._removed = False
        """Whether the client forgets the relay as it ends (see :meth:`Client.remove`)."""
        self._stopped = asyncio.Event()
        self._one_more = False
        """Whether to run a last round once :meth:`stop` was called."""
        self._round_after = 0
        """How many consumers of the client had stopped when the last round began."""
        self._emptied_after = 0
        """How many of them when a round last found no records left."""
        self._hurried = False
        """Whether :meth:`run` was cut off: no further round follows."""
        self._state: RelayState = "created"
        self._waiting_since: float | None = None
        """Since when the relay has waited for an answer (monotonic; ``None`` while it pauses)."""
        self._store_error: BaseException | None = None
        """An error of the store in the current round."""
        self._store_failures = 0
        self._calling = "claim_batch"
        """The method of the store that was called last."""
        self._cut_off: dict[str, float] = {}
        """When records were reported as given up, although the call that told the store was cut off (monotonic)."""
        self._store_reported: dict[str, float] = {}
        """When a failure of each method of the store was last reported (monotonic)."""
        self._publish_reported: dict[tuple[str, ...], float] = {}
        """When a failure of each kind and destination, or of a record of its own, was last reported (monotonic)."""
        self._marks_fail: float | None = None
        """When marking published records last failed, unless it worked since (monotonic)."""
        self._driven = False
        """Whether the application calls :meth:`run_once` itself rather than run the relay."""
        self._last_store_error: RelayFailure | None = None
        self._last_round_at: datetime | None = None
        self._oldest_pending: datetime | None = None
        self._given_up: set[str] = set()
        """Records that the latest round gave up."""
        self._warned_store = False
        # Failures for good per record id: rounds of temporary errors, or of waiting behind an earlier
        # record of a FIFO group, are attempts for the store but do not count towards giving up.
        self._failures: dict[str, int] = {}
        self._uploads_refused: dict[str, None] = {}
        """Ids of the records whose payload S3 did not take when they were last tried (oldest first)."""
        self._alone: dict[str, None] = {}
        """Records and FIFO groups that had no answer while others of their destination had (oldest first).

        Each stands for a destination of its own until it is answered.
        """
        self._accepted = 0
        """How many records it published."""
        self._troubles: dict[str, _Trouble] = {}
        """The destinations that accepted nothing when they were last tried."""
        self._waiting = 0
        """Records of such destinations in the last round: the next one claims as many more."""
        self._further = 0
        """How many more it claims, at once: the last claim left nothing of others, and more may be behind it."""
        self._due = 0.0
        """When to try the first of the destinations that these wait for (monotonic), unless more is to be looked at."""
        self._unmarked: list[str] = []
        """Ids of records published in the last round that the store failed to mark."""
        self._settling: set[asyncio.Task[None]] = set()
        self._working: set[asyncio.Future[Any]] = set()
        """The tasks of the round in progress, but for the one that settles it."""
        self._clocks: set[asyncio.Timeout] = set()
        """Those of the calls of the store in progress: they run from the stop on."""
        self._waited = 0.0
        """Seconds that calls of the store took in this round to fail, or to be cut off (a locked database)."""
        self._untold: list[str] = []
        """The records whose own calls of the store failed in this round."""
        self._slow: set[str] = set()
        """Those of rounds that waited too long for them: the store is told of the others first, until a round that
        claimed them goes without (one row may be locked for long, and the others would never be given up)."""
        self._skipped_slow = False  # in this round
        self._claimed: set[str] = set()  # by this round
        self._answers_left: float | None = None
        """Seconds left for the store's answers, once it did not answer in time after a stop or a cancellation."""
        self._cancelled = False
        """The current round was cancelled: calls of the store have a last time, as when :meth:`run` is to stop."""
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
        waiting_since = self._waiting_since
        troubles = [(key, trouble) for key, trouble in list(self._troubles.items()) if trouble.name and trouble.failure]
        named = [trouble for _key, trouble in troubles]
        # A topic and a queue may share a name, and so may two of a kind in other accounts or regions.
        shared = Counter(trouble.name for trouble in named)
        alike = Counter((trouble.name, trouble.kind) for trouble in named)

        def told(chosen: Iterable[_Trouble]) -> dict[str, RelayFailure]:
            names: dict[str, RelayFailure] = {}
            keys = {id(trouble): key for key, trouble in troubles}
            for trouble in chosen:
                name = trouble.name
                if alike[name, trouble.kind] > 1:
                    name = f"{name} ({keys[id(trouble)].removesuffix(_PAYLOADS)})"
                elif shared[name] > 1:
                    name = f"{name} ({trouble.kind})"
                if trouble.failure is not None:
                    names[name] = trouble.failure
            return names

        failing = sorted((trouble for trouble in named if not trouble.refusing), key=lambda t: t.since - t.seen)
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
            publish_gap=round(max(0.0, failing[0].seen - failing[0].since), 6) if failing else 0.0,
            failing=told(failing),
            consecutive_store_failures=self._store_failures,
            last_store_error=self._last_store_error,
            refusing=told(trouble for trouble in named if trouble.refusing),
            waiting=self._waiting,
            oldest_pending_at=self._oldest_pending,
        )

    def _progressed(self) -> None:
        """Notes that the store or AWS answered: the next answer may take as long again."""
        if self._waiting_since is not None:
            self._waiting_since = time.monotonic()

    def _store_failed(self, error: BaseException, text: str, **fields: Any) -> None:
        """Notes an error of the store in the current round, and reports it at most once a minute per method."""
        now, method = time.monotonic(), self._calling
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

    @contextlib.contextmanager
    def _publishing(self) -> Generator[None]:
        """Has the client report what fails meanwhile as :meth:`_failure_is_due` says."""
        token = failure_is_due.set(self._failure_is_due)
        try:
            yield
        finally:
            failure_is_due.reset(token)

    def _failure_is_due(self, message: PreparedMessage, error: BaseException) -> bool:
        """Whether a record that failed gets an event: each failure of a destination does once a minute at most.

        A failure that says nothing about the record itself is the same for all of its destination.
        """
        now = time.monotonic()
        about = (str(getattr(error, name, None)) for name in ("service", "category", "code"))
        name = (_address(message), type(error).__name__, *about)
        if not _may_pass(error) and not _refuses_any(error):
            name = (*name, message.message_id)
        reported = self._publish_reported
        while reported and now - reported[oldest := next(iter(reported))] >= _REPORTED_EVERY:
            del reported[oldest]
        if name in reported:
            return False
        if len(reported) >= _MAX_REPORTED:
            del reported[next(iter(reported))]
        reported[name] = now
        return True

    def _emit(self, kind: EventKind, text: str, /, *, exception: BaseException | None = None, **fields: Any) -> None:
        events = getattr(self.client, "events", None)  # a stand-in for the client may lack it
        if events is not None:
            events.emit(kind, text, exception=exception, relay=self.name, **fields)

    def _recovered(self, trouble: _Trouble, reason: str) -> None:
        destination = trouble.name
        text = {
            "published": f"outbox relay publishes to {destination} again",
            "uploaded": f"S3 takes the payloads of an outbox relay for {destination} again",
            "nothing waits": f"no outbox record waits for {destination} any more",
        }[reason]
        self._emit(
            EventKind.OUTBOX_DESTINATION_RECOVERED, text, destination=destination, kind=trouble.kind, reason=reason
        )

    def _forget_troubles(self, claimed: Sequence[OutboxRecord] = ()) -> None:
        """Forgets the destinations in trouble that rounds have had no record for in a while."""
        now = time.monotonic()
        present = {self._destination(record) for record in claimed}
        for destination, trouble in list(self._troubles.items()):
            forgotten = trouble.missing is not None and now - trouble.missing > _FORGOTTEN_AFTER
            if destination in present:
                if forgotten:  # one of long ago is not the same
                    trouble.since = now
                trouble.missing = None
            elif trouble.missing is None:
                trouble.missing = now
            elif forgotten:
                del self._troubles[destination]
                if trouble.refusing:
                    self._recovered(trouble, "nothing waits")

    async def run_once(self) -> int:
        """Publishes one round of records; returns how many were published.

        Published records are marked as soon as they are known, and the claims of records not
        attempted are released (``OutboxStore.release``), also when the round is cancelled or
        stopped by an error. An error of the store while recording one record's failure is reported
        and does not end the round; once such errors took long, the other failures are released instead.
        Records that the store failed to mark stay claimed, and the next
        round marks them first. A round that takes longer than ``round_timeout`` ends as if it were
        cancelled, and returns.

        Raises:
            RuntimeError: :meth:`run` or ``client.run()`` runs the relay.
            TimeoutError: The store did not answer the claim within ``round_timeout``.
        """
        if self._state in ("running", "stopping") and asyncio.current_task() is not self._task:
            raise RuntimeError(f"outbox relay {self.name!r} is running: its store gets one call at a time")
        if self._state == "created" and not self._driven:
            self._driven = True
            self._register()
        if self._state != "stopping":  # else a run is, and this is its last round
            self._cancelled = self._hurried = False
            self._answers_left = None
        self._waiting_since = time.monotonic()
        self._store_error = None
        if len(self._slow) > _MAX_FAILING_RECORDS:
            self._slow = set()
        elif self._waited >= _FAILING_CALLS:
            self._slow = self._held_up()
        else:
            self._slow = self._slow - self._claimed
        self._claimed = set()
        self._waited = 0.0
        self._untold.clear()
        self._skipped_slow = False
        try:
            count = await self._run_round()
        except asyncio.CancelledError as error:
            if not cancelled_by_itself():
                raise
            # Only what settles the round was cancelled, twice: the relay goes on, as after other errors.
            failure = RuntimeError("the end of an outbox round was cancelled, although the relay was not")
            self._store_failed(failure, "outbox relay round failed")
            self._store_failures += 1
            raise failure from error
        except Exception as error:
            claiming = self._calling == "claim_batch"
            self._store_failed(
                error, "outbox store failed to claim records" if claiming else "outbox relay round failed"
            )
            self._store_failures += 1
            raise
        finally:
            self._waiting_since = None
        if self._store_error is not None:
            self._store_failures += 1
            return count
        self._last_round_at = datetime.now(UTC)
        # What was published and could not be marked stays claimed, so that the next rounds are empty: they do not
        # tell that marking works again. Nor does a round that left out the records whose calls the store kept waiting.
        if self._skipped_slow:
            return count
        if self._marks_fail is None or time.monotonic() - self._marks_fail > _FORGOTTEN_AFTER:
            self._store_failures = 0
        return count

    async def _run_round(self) -> int:
        self._round_after = self._ended_consumers()
        await self._mark_again()
        self._progressed()
        deadline = None if self.round_timeout is None else asyncio.get_running_loop().time() + self.round_timeout
        clock = asyncio.timeout_at(deadline)
        self._calling = "claim_batch"
        try:
            async with clock:
                records = list(await self._answer(self.store.claim_batch(self._claims())))
        except TimeoutError as error:
            if not clock.expired():
                raise
            raise TimeoutError(
                f"the outbox store did not answer claim_batch() within {self.round_timeout:g} s (round_timeout)"
            ) from error
        self._progressed()
        self._claimed = {record.id for record in records}
        if not records:
            self._emptied_after = self._round_after
            self._waiting = self._further = 0
            self._forget_troubles()
            if not self._troubles:  # else another relay may hold the records that could not be published
                self._oldest_pending = None
            return 0
        self._given_up.clear()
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
                "outbox round ended after %g s (round_timeout): %d of the %d records tried were published;"
                " no answer for %d (%s)",
                self.round_timeout,
                len(round_.published),
                len(round_._tried),
                len(unanswered),
                ", ".join(unanswered[:10]) + (", ..." if len(unanswered) > 10 else ""),
            )
        return len(round_.published)

    async def _finish(self, work: Callable[[], Coroutine[Any, Any, None]], *, cancelled: bool = False) -> None:
        """Waits for ``work``, also when it is cancelled meanwhile; the second cancellation leaves it to finish.

        ``asyncio.run`` cancels every task as it ends, that of ``work`` included, which is then done again:
        it is the last chance to mark what was published and to release the rest.
        """
        if cancelled:
            self._cancelled = True
        task = self._settle(work)
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            self._cancelled = True
            self._limit_clocks()
            if not cancelled or task.cancelling():
                await asyncio.wait([task])
                if task.cancelled():
                    await asyncio.shield(self._settle(work))
            raise

    def _settle(self, work: Callable[[], Coroutine[Any, Any, None]]) -> asyncio.Task[None]:
        async def settle() -> None:
            _note_running_task(self._settling)  # an eager task factory runs this before its task is returned
            await work()

        task = asyncio.create_task(settle())
        self._settling.add(task)
        task.add_done_callback(self._settling.discard)
        return task

    async def _answer[T](self, call: Awaitable[T]) -> T:
        """Waits for a call of the store, for a while only once :meth:`run` is to stop or the round was cancelled.

        It would never end if the call waited for that stop, or the database did not answer.
        """
        name, run = self._calling, self._ended
        loop = asyncio.get_running_loop()
        began = loop.time()
        clock = asyncio.timeout_at(None)
        try:
            async with clock:
                self._clocks.add(clock)  # first: a stop from now on finds it
                try:
                    clock.reschedule(self._last_answer_at())
                    return await call
                finally:
                    self._clocks.discard(clock)
                    # Only the store's time counts: the round may still publish to another destination meanwhile.
                    if self._answers_left is not None and self._ended is run:
                        self._answers_left = max(0.0, self._answers_left - (loop.time() - began))
        except Exception as error:
            if not clock.expired():
                raise
            # What is left to tell the store gets little time, and no round follows, unless the relay runs anew by now.
            if self._answers_left is None and self._ended is run:
                self._answers_left = _LAST_ANSWERS
                self._hurried = True
            raise _NoAnswer(
                f"the outbox store did not answer {name}() after the relay was asked to stop or cancelled. If the"
                " method waits for client.close() or for the relay, it waits for itself: await client.close() in it"
                " directly, without a task in between (asyncio.gather()), or close the client elsewhere"
            ) from error
        except asyncio.CancelledError as error:
            if not cancelled_by_itself():
                raise
            raise RuntimeError(
                f"the outbox store raised CancelledError in {name}(), although nobody cancelled it"
            ) from error

    def _patience(self) -> float:
        """Seconds that a call of the store may take once :meth:`run` is to stop: longer than its own timeout.

        Twice that, as ``SqliteOutbox`` waits as long for writers as for readers.
        """
        own = getattr(self.store, "timeout", None)
        return max(_STOP_PATIENCE, 2 * float(own) + _LAST_ANSWERS if isinstance(own, int | float) else 0.0)

    def _limit_answers(self) -> None:
        """Has the calls of the store in progress end in time, now that :meth:`run` is to stop."""
        if self._ended is None:
            return

        loop = self._ended.get_loop()
        try:
            here = asyncio.get_running_loop() is loop
        except RuntimeError:
            here = False
        if here:
            self._limit_clocks()
        else:  # a timer belongs to the loop of its task
            with contextlib.suppress(RuntimeError):  # that one is closed
                loop.call_soon_threadsafe(self._limit_clocks)

    def _limit_clocks(self) -> None:
        for clock in list(self._clocks):
            if clock.when() is None:
                clock.reschedule(self._last_answer_at())

    def _last_answer_at(self) -> float | None:
        if self._state != "stopping" and not self._cancelled:
            return None
        left = self._answers_left if self._answers_left is not None else self._patience()
        return asyncio.get_running_loop().time() + left

    async def _mark_again(self, *, cancelled: bool = False) -> None:
        """Marks what the store failed to mark in the last round, once: their claims may run out later."""
        ids, self._unmarked = self._unmarked, []
        if ids:
            await self._finish(lambda: self._mark(ids), cancelled=cancelled)

    async def _mark(self, ids: list[str]) -> None:
        self._calling = "mark_published"
        try:
            await self._answer(self.store.mark_published(ids))
        except Exception as error:  # noqa: BLE001 - reported: the claims run out
            text = (
                f"outbox store failed again to mark {len(ids)} published records: they are published again when their"
                " claims run out"
            )
            self._store_failed(error, text, record_ids=ids[:10])
        else:
            self._marks_fail = None
            self._forget_failures(ids)

    def _forget_failures(self, ids: Sequence[str]) -> None:
        if self._failures:
            for identifier in ids:
                self._failures.pop(identifier, None)

    def _destination(self, record: OutboxRecord) -> str:
        """What tells a record's destination from others (its ARN or URL, or else its name).

        Records whose payload S3 did not take have one of their own: they wait for the bucket. So has one
        that had no answer while others of its destination had.
        """
        name = _destination(record)
        if record.id in self._uploads_refused:
            name += _PAYLOADS
        if self._alone and (turn := _turn(record)) in self._alone:
            name += f" {turn}"
        return name

    def _named(self, record: OutboxRecord) -> str:
        """The name to report ``record``'s destination by."""
        return record.message.destination_name + (" (large payloads)" if record.id in self._uploads_refused else "")

    def _claims(self) -> int:
        """How many records the next round claims at most: a batch on top of those it looks past."""
        return self.batch_size + min(self._waiting + self._further, _MAX_LOOKED_PAST)

    def _idle(self) -> float:
        """How long to leave the store alone when records of destinations in trouble wait, until one is due.

        A ``poll_interval`` for each batch of them: each round claims them all, and releases them.
        """
        rest = self.poll_interval * self._waiting / self.batch_size
        return min(rest, _LONGEST_PAUSE, self._due - time.monotonic())

    def _half_a_round(self) -> float:
        """Seconds without an answer after which a record, or its destination, holds up the others."""
        return (self.round_timeout or 2 * _LONGEST_PAUSE) / 2

    def _longer(self, pause: float) -> float:
        """The pause after one of ``pause`` seconds that did not help."""
        return min(max(pause * 2, self.poll_interval, 0.1), max(_LONGEST_PAUSE, self.poll_interval))

    def _works_again(self, destination: str) -> None:
        """Ends the trouble of a destination that accepted a record."""
        if (trouble := self._troubles.pop(destination, None)) is None:
            return
        # It answers, but did not answer for these: they would hold up their batch.
        self._alone.update(dict.fromkeys(turn for turn, unanswered in trouble.tried.items() if unanswered))
        if trouble.refusing:
            self._recovered(trouble, "uploaded" if destination.endswith(_PAYLOADS) else "published")

    def _note_upload(self, record: OutboxRecord, *, refused: bool, uploaded: bool = False) -> None:
        """Remembers whether S3 did not take the payload of ``record``."""
        if refused:
            self._uploads_refused[record.id] = None
            if len(self._uploads_refused) > _MAX_FAILING_RECORDS:
                del self._uploads_refused[next(iter(self._uploads_refused))]
            return
        if record.id in self._uploads_refused:
            del self._uploads_refused[record.id]
            uploaded = True
        # The others that waited for the bucket are due.
        if uploaded:
            self._works_again(_destination(record) + _PAYLOADS)

    async def _failed(self, record: OutboxRecord, error: BaseException) -> bool:
        """Records a failed attempt, or gives the record up (see :class:`OutboxRelay`): whether the store did."""
        failures = self._failures
        count = 0
        if not getattr(error, "retryable", False) and not _refuses_any(error):
            count = failures.pop(record.id, 0) + 1
            failures[record.id] = count  # most recent last
            if len(failures) > _MAX_FAILING_RECORDS:
                del failures[next(iter(failures))]
        slow = record.id in self._slow
        self._skipped_slow |= slow
        if slow or self._waited >= _FAILING_CALLS:
            return False  # released with the others, in one call: each of its own would wait for the store as long
        if self.max_attempts is not None and count >= self.max_attempts:
            abandon = getattr(self.store, "mark_abandoned", None)
            if abandon is not None:
                try:
                    given_up = await self._tells(record, error, "mark_abandoned", abandon)
                    if given_up is None:
                        if isinstance(self._store_error, _NoAnswer):  # as below
                            self._abandoned(record, error, count)
                        return False
                except asyncio.CancelledError:
                    # The store may have done it, and then no round sees the record again.
                    self._abandoned(record, error, count)
                    raise
                if not given_up:  # the claim ran out: the relay that has the record now decides, and reports it
                    return True
                failures.pop(record.id, None)
                self._abandoned(record, error, count)
                self._cut_off.pop(record.id, None)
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
        return await self._tells(record, error, "mark_failed", self.store.mark_failed) is not None

    def _held_up(self) -> set[str]:
        """Ids of the records whose calls the store kept waiting, in this round or the last."""
        return self._slow.union(self._untold) if self._waited >= _FAILING_CALLS else self._slow

    @contextlib.contextmanager
    def _noting_waits(self, record: OutboxRecord | None = None) -> Generator[None]:
        """Adds up how long the store's calls take to fail, or to be cut off, and notes the record one was about."""
        began = time.monotonic()
        try:
            yield
        except BaseException:
            self._waited += time.monotonic() - began
            if record is not None:
                self._untold.append(record.id)
            raise

    async def _tells(
        self,
        record: OutboxRecord,
        error: BaseException,
        name: str,
        method: Callable[[OutboxRecord, BaseException], Awaitable[bool | None]],
    ) -> bool | None:
        """Tells the store of a failed attempt: whether it was the relay's to tell, or ``None`` if that failed.

        The store's error is reported then.
        """
        self._calling = name
        try:
            with self._noting_waits(record):
                answer = await self._answer(method(record, error))
        except Exception as store_error:  # noqa: BLE001 - reported, and the round goes on
            text = f"outbox store failed to record the failed attempt of record {record.id}"
            self._store_failed(store_error, text, record_id=record.id)
            return None
        return answer is not False

    def _abandoned(self, record: OutboxRecord, error: BaseException, attempts: int) -> None:
        """Reports a record as given up, not again within two minutes when the store has to be told again."""
        self._given_up.add(record.id)
        now = time.monotonic()
        if now - self._cut_off.get(record.id, -math.inf) < _FORGOTTEN_AFTER:
            return
        self._cut_off[record.id] = now
        if len(self._cut_off) > _MAX_FAILING_RECORDS:
            del self._cut_off[next(iter(self._cut_off))]
        message = record.message
        telemetry = getattr(self.client, "_telemetry", None)
        if telemetry is not None:
            telemetry.record_abandoned(self.name, message.destination_name)
        self._emit(
            EventKind.OUTBOX_RECORD_ABANDONED,
            f"outbox record {record.id} given up after {attempts} attempts that failed for good",
            exception=error,
            record_id=record.id,
            destination=message.destination_name,
            kind=_kind(record),
            message_id=message.message_id,
            message_type=message.message_type,
            attempt=attempts,
        )

    @inspect.markcoroutinefunction
    def run(self) -> Coroutine[Any, Any, None]:
        """Publishes continuously until :meth:`stop` is called, or ``client.close()``.

        ``await client.run()`` does the same, with signals and the other relays and consumers. Both stops reach
        it from this call on, also before its task has begun: it then does nothing.

        Raises:
            RuntimeError: The relay is running already.
            Exception: The error of the store, after ``max_store_failures``.
        """
        # Not an async function: that would run no code before its task begins, and miss a stop until then.
        run = PendingRun()
        self._pending_runs.add(run)
        pending = getattr(self.client, "_pending_runs", None)  # a stand-in for the client may lack it
        if isinstance(pending, weakref.WeakSet):
            pending.add(run)
        return self._run_until_stopped(run)

    async def _run_until_stopped(self, run: PendingRun) -> None:
        self._pending_runs.discard(run)
        if not run.stopped:
            self._begin()
            await self._run()

    _run_until_stopped.__qualname__ = "OutboxRelay.run"  # in the repr of its task

    def _ended_consumers(self) -> int:
        """How often a consumer of the client has stopped."""
        return getattr(self.client, "_consumers_ended", 0)  # a stand-in for the client may lack it

    def _stop_pending_runs(self) -> None:
        """Keeps the calls of :meth:`run` whose tasks have not begun from starting the relay."""
        for run in list(self._pending_runs):
            run.stopped = True

    def _start(self) -> asyncio.Task[None]:
        """:meth:`run` in a task: running, and so stopped by :meth:`stop`, from now on."""
        self._begin()
        task = asyncio.get_running_loop().create_task(self._run(), name=f"fanferro-outbox-{self.name}")
        ended = self._ended
        task.add_done_callback(lambda _: self._end(ended))  # a task cancelled before it began runs no code
        return task

    def _hurry(self, task: asyncio.Task[None]) -> None:
        """Ends the round in progress of ``task``, which :meth:`_start` returned, and with it the relay.

        Cancels the task once: a second time would leave the marking of its last round behind. While a timeout
        of the relay's own cancels it, what it waited for ends anyway, and no round follows.
        """
        if not task.done():  # else it may run again by now
            self._hurried = True
            if not task.cancelling():
                task.cancel()

    def _check_idle(self) -> None:
        if self._state in ("running", "stopping"):
            refused = (
                f"outbox relay {self.name!r} is already {self._state}: client.run() runs the relays of its client,"
                " so don't run them in a task of your own as well"
            )
            # Often the error of a task that nobody awaits before the shutdown, while no consumer runs.
            self._emit(EventKind.CONFIG_WARNING, f"a second run was refused and started nothing itself: {refused}")
            raise RuntimeError(refused)
        running = getattr(self.client, "_running_consumers", None)
        for consumer in running if isinstance(running, set) else ():  # a stand-in for the client may lack it
            if consumer._within_handler():
                raise RuntimeError(
                    f"outbox relay {self.name!r} was run by a handler of consumer {consumer.name!r}: relays stop after"
                    " the consumers, which would wait for that handler; run it beside the consumers instead"
                    " (client.run() without arguments runs both)"
                )

    def _begin(self) -> None:
        self._check_idle()
        self._state = "running"
        self._gave_up = False
        self._store_failures = 0
        self._driven = False
        self._removed = False
        self._register()
        self._stopped = asyncio.Event()  # of this event loop
        self._one_more = False
        self._hurried = self._cancelled = False
        self._answers_left = None
        self._ended = asyncio.get_running_loop().create_future()

    async def _run(self) -> None:
        self._task = asyncio.current_task()
        for trouble in self._troubles.values():  # no round has looked since the relay stopped
            trouble.missing = trouble.seen
        pause = self.poll_interval
        cancelled = False
        try:
            self._check_lease()
            while not self._hurried and (not self._stopped.is_set() or self._one_more):
                if self._stopped.is_set():
                    self._one_more = False
                try:
                    count = await self.run_once()
                except Exception as error:
                    _LOGGER.debug("outbox relay round failed", exc_info=True)  # reported by run_once()
                    count, failing = 0, True  # a last round that was asked for meanwhile still follows
                    self._give_up(error)
                else:
                    failing, pause = False, self.poll_interval
                    self._give_up(self._store_error)
                if count == 0 or self._unmarked:  # marked again soon: the claims run out
                    rest = pause if self._unmarked else max(pause, self._idle())
                    if self._further and not self._unmarked and not failing and self._store_error is None:
                        rest = 0.0  # what works may be behind what waits
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(self._stopped.wait(), timeout=rest)
                if failing:
                    pause = self._longer(pause)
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
                self._end(self._ended)

    def _end(self, ended: asyncio.Future[None] | None) -> None:
        if ended is None or ended.done():  # by an earlier run
            return
        ended.set_result(None)
        self._state = "stopped"
        self._task = None
        if self._removed:
            self.client._forget_relay(self)
        else:
            self._register()  # one that took its place may run already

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

    def _within_round(self) -> bool:
        """Whether the running task is one of the relay's: a call of its store is what runs."""
        task = asyncio.current_task()
        return task is not None and (task is self._task or task in self._settling or task in self._working)

    async def _wait_ended(self) -> None:
        """Waits until :meth:`run` has ended, unless it belongs to another event loop."""
        ended = self._ended
        if ended is None or ended.get_loop() is not asyncio.get_running_loop():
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
        """Stops :meth:`run` after the current round (one whose task has not begun yet does nothing).

        From now on a call of the store has 30 seconds, or 5 more than twice the store's own ``timeout`` if that is
        longer. One without an answer by then is cancelled and reported, and the relay ends.

        A :meth:`Client.run` that has not come to this relay yet, as its consumers still start, does without it.
        """
        keep = getattr(self.client, "_keep_from_starting", None)  # a stand-in for the client may lack it
        if keep is not None:
            keep(self)
        self._stop_for_run()

    def _stop_for_run(self, *, one_more: bool | None = False) -> None:
        """:meth:`stop`, called by what ran the relay: a :meth:`Client.run` called since may start it again.

        ``one_more``: after one more round, for what the last handlers of the consumers added. ``None``: only if a
        consumer has stopped since a round found no records left.
        """
        self._stop_pending_runs()
        ended = self._ended_consumers()
        if self._state == "running":
            self._one_more = one_more or self._one_more or (one_more is None and ended != self._emptied_after)
        elif self._state == "stopping" and one_more is not False and ended != self._round_after:
            self._one_more = True  # the round in progress may have looked before
        if self._state == "running":
            self._state = "stopping"
            self._limit_answers()
        self._stopped.set()
