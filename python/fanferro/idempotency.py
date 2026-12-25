"""Idempotent consumers (the "inbox" pattern).

SQS delivers at least once, and producers may publish the same message twice after a retry, so
handlers with side effects should be idempotent. The :class:`IdempotencyMiddleware` claims a key
(the message id by default - stable across producer retries) before the handler runs:

* new key: the handler runs; the key is marked completed on success, released on failure and when
  the handler hands the message back for another attempt (``message.retry()``, ``requeue()``,
  ``release()``, or ``dead_letter()``, which a redrive may undo; a message handed back without a
  delay may arrive again before the handler returned, and is then retried after ``retry_delay``);
  With ``auto_ack=False``, a message that its handler left unsettled keeps its claim: the key is marked
  completed or released once the message is settled (by a task the handler started), and released when it
  comes back unsettled: its visibility timeout runs out, the consumer stops or the invocation ends;
* completed key: the message is acknowledged without running the handler (``message.duplicate``);
* key in progress elsewhere: the message is postponed by ``retry_delay`` seconds (another consumer
  is working on it, or crashed while holding the claim, which expires after ``lock_ttl``).
  Postponements are not processing attempts: they never use up ``RetryPolicy.max_attempts``, so a
  message is not dead-lettered while a claim on it is live.

A store that fails to claim a key is no fault of the message, whose handler never ran: the message goes
back to its queue for longer each time, like one whose payload cannot be fetched, and is dead-lettered
after its ``RetryPolicy.max_attempts``, about an hour by default.

A store that fails to mark a key completed after the handler succeeded does not fail the message:
the error is reported (``consumer.error``) and the message is acknowledged; its claim expires after
``lock_ttl``. One that fails to release a key is reported too, and the message goes on as its handler
decided. A store that takes longer than 10 seconds has failed. What it takes once the handler is done
does not count towards ``handler_timeout``; in AWS Lambda it ends with the invocation, within
0.9 seconds after the time of its handlers is up (``timeout_margin``).

For exactly-once *effects*, record the key in the same database transaction as the handler's
writes (see ``fanferro guide patterns``); :class:`InMemoryIdempotencyStore` is for tests and
single-process workers.
"""

from __future__ import annotations

import asyncio
import functools
import time
from collections import OrderedDict
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Protocol

from fanferro._checks import check_function, check_options
from fanferro._fork import ForkSafeLock
from fanferro._utils import Duration, cancelled_by_itself, seconds
from fanferro.actions import HandlerAction
from fanferro.consumer import (
    Duplicate,
    _after_handler,
    _cut_short,
    _Held,
    _hold,
    _Postpone,
    _processed_again,
    _report_error,
    _warn,
)
from fanferro.errors import ConfigurationError

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from fanferro.messages import Message
    from fanferro.middleware import HandlerNext

__all__ = ["Claim", "IdempotencyMiddleware", "IdempotencyStore", "InMemoryIdempotencyStore", "idempotent"]

_STORE_TIMEOUT = 10.0
"""How long a call of the store may take. Some clients, such as redis-py, wait for ever by default."""

_SHARED_BY = 5
"""How many messages skipped for one key of the application's own are worth a warning."""

_KEYS_WATCHED = 1000
"""For how many keys the ids of the skipped messages are kept."""


class Claim(StrEnum):
    """Result of claiming an idempotency key."""

    ACQUIRED = "acquired"
    """New key: process the message."""
    COMPLETED = "completed"
    """Already processed: skip it."""
    IN_PROGRESS = "in_progress"
    """Being processed elsewhere: try again later."""


class IdempotencyStore(Protocol):
    """Storage for idempotency keys (implement it on Redis, DynamoDB or your SQL database)."""

    async def claim(self, key: str, *, lock_ttl: float) -> Claim | str:
        """Atomically claims ``key`` for ``lock_ttl`` seconds unless it is completed or claimed.

        Returns a :class:`Claim` or its value (``"acquired"``, ``"completed"``, ``"in_progress"``).
        """
        ...

    async def complete(self, key: str, *, ttl: float) -> None:
        """Marks ``key`` as processed for ``ttl`` seconds."""
        ...

    async def release(self, key: str) -> None:
        """Drops the claim on ``key`` so the message can be processed again."""
        ...


class InMemoryIdempotencyStore:
    """Process-local store (tests, single-process workers), for consumers of any thread's event loop.

    Claims and completed keys are kept in the order they expire in, so forgetting expired keys
    (at most once per ``sweep_interval`` seconds) only touches the expired ones, however many live
    keys the store holds. Each key takes about 200 bytes, and a worker keeps every key of its last
    ``ttl`` seconds: at 100 messages per second, the middleware's default ``ttl`` of 7 days would be
    60 million keys. The store therefore keeps at most ``max_entries`` keys and forgets the oldest
    completed keys beyond that (only deduplication of very old messages is lost), and an in-memory
    store suits a shorter ``ttl``: duplicates from publishers and redeliveries after a lost delete
    usually arrive within minutes, for example ``idempotent(ttl=timedelta(hours=1))``.

    Args:
        clock: Monotonic time in seconds (tests pass a fake one).
        sweep_interval: How often expired keys are forgotten (seconds or a ``timedelta``).
        max_entries: Most keys kept (``None``: unbounded). Beyond it the oldest completed keys are
            forgotten first, then the oldest claims (expired keys are always forgotten before
            live ones).
    """

    def __init__(
        self,
        *,
        clock: Callable[[], float] = time.monotonic,
        sweep_interval: Duration = 60.0,
        max_entries: int | None = 100_000,
    ) -> None:
        sweep_interval = seconds(sweep_interval, "sweep_interval")
        if max_entries is not None and (isinstance(max_entries, bool) or not isinstance(max_entries, int)):
            raise TypeError(f"max_entries must be an int or None, got {type(max_entries).__name__}")
        if max_entries is not None and max_entries < 1:
            raise ConfigurationError(f"max_entries must be at least 1 (or None for no bound), got {max_entries}")
        self._clock = clock
        # Key -> deadline, in insertion order. Every claim uses the middleware's lock_ttl and every
        # completion its ttl, so insertion order is expiry order and a sweep stops at the first
        # live key. (With varying ttls a live key may shield expired ones behind it until it
        # expires; lookups still check each deadline.) A key is in at most one of them.
        self._in_progress: OrderedDict[str, float] = OrderedDict()
        self._completed: OrderedDict[str, float] = OrderedDict()
        self._sweep_interval = sweep_interval
        self._max_entries = max_entries
        self._next_sweep = clock() + sweep_interval
        self._lock = ForkSafeLock()  # claims are atomic across threads too; never held across an await

    def _forget_expired(self, now: float, *, force: bool = False) -> None:
        if now < self._next_sweep and not force:
            return
        self._next_sweep = now + self._sweep_interval
        for entries in (self._in_progress, self._completed):
            while entries:
                key, until = next(iter(entries.items()))
                if until > now:
                    break
                del entries[key]

    def _bound(self, now: float) -> None:
        if self._max_entries is None or self._size() <= self._max_entries:
            return
        # Expired keys go first, however recently the last sweep ran: a live key must not be
        # forgotten (and its next duplicate processed again) while expired ones hold its place.
        self._forget_expired(now, force=True)
        while self._size() > self._max_entries:
            (self._completed or self._in_progress).popitem(last=False)

    async def claim(self, key: str, *, lock_ttl: float) -> Claim:
        """Claims ``key`` unless it is completed or claimed by someone else."""
        with self._lock:
            now = self._clock()
            self._forget_expired(now)
            until = self._completed.get(key)
            if until is not None:
                if until > now:
                    return Claim.COMPLETED
                del self._completed[key]
            until = self._in_progress.get(key)
            if until is not None:
                if until > now:
                    return Claim.IN_PROGRESS
                del self._in_progress[key]  # taken over: appended again with its new deadline
            self._in_progress[key] = now + lock_ttl
            self._bound(now)
            return Claim.ACQUIRED

    async def complete(self, key: str, *, ttl: float) -> None:
        """Marks ``key`` as processed for ``ttl`` seconds."""
        with self._lock:
            self._in_progress.pop(key, None)
            self._completed.pop(key, None)
            now = self._clock()
            self._completed[key] = now + ttl
            self._bound(now)

    async def release(self, key: str) -> None:
        """Drops the claim on ``key``."""
        with self._lock:
            self._in_progress.pop(key, None)
            self._completed.pop(key, None)

    def _size(self) -> int:
        return len(self._in_progress) + len(self._completed)

    def __len__(self) -> int:
        with self._lock:
            return self._size()


_MAX_ID_LENGTH = 200
"""Longer message ids are keyed by their SHA-256 (ids are the sender's to choose)."""


async def _answer[T](call: Awaitable[T], limit: float) -> T:
    """What the store answers, unless it takes longer than ``limit`` seconds."""
    clock = asyncio.timeout(limit)
    try:
        async with clock:
            return await call
    except TimeoutError as error:
        if not clock.expired():
            raise  # the store's own
        raise TimeoutError(f"the idempotency store did not answer within {limit:.3g} s") from error
    except asyncio.CancelledError as error:
        if not cancelled_by_itself():
            raise
        raise RuntimeError("the idempotency store raised CancelledError, although nobody cancelled its call") from error


def _default_key(message: Message[Any]) -> str:
    message_id = message.id
    if len(message_id) > _MAX_ID_LENGTH:
        import hashlib  # only for long ids: importing it costs every process 1.3 MiB

        message_id = "sha256:" + hashlib.sha256(message_id.encode("utf-8", "surrogatepass")).hexdigest()
    return f"{message.queue}:{message_id}"


class IdempotencyMiddleware:
    """Consume middleware that skips already processed messages.

    Args:
        store: Where keys are kept.
        key: Derives the key from a message (default: ``"<queue>:<message id>"``, with ids longer
            than 200 characters replaced by ``"sha256:<hex digest>"`` of them, since senders choose
            ids and stores limit the length of keys). A key has to differ from message to message: when a
            process skips messages of five different ids for one key, a ``config.warning`` says so once.
        ttl: How long completed keys are remembered (seconds; cover your maximum redelivery window).
        lock_ttl: How long an in-progress claim is held (should exceed the handler's run time, and with
            ``auto_ack=False`` that of a task that settles the message later).
            A message whose earlier delivery crashed while holding the claim waits this long.
        retry_delay: Delay before a message that is in progress elsewhere is tried again
            (postponements do not count as attempts of the retry policy). On FIFO queues, and for messages whose
            ``key`` reads SQS's id (``message.id`` is that without a publisher's id), SQS counts them toward
            ``maxReceiveCount``: there it doubles with each receive, up to 15 minutes, and is ``lock_ttl`` before
            the receive that is the last attempt for a process that has not seen the message.

    The durations are given in seconds or as a ``timedelta`` and kept as float seconds.
    """

    def __init__(
        self,
        store: IdempotencyStore,
        *,
        key: Callable[[Message[Any]], str] = _default_key,
        ttl: Duration = 7 * 24 * 3600,
        lock_ttl: Duration = 15 * 60,
        retry_delay: Duration = 30.0,
    ) -> None:
        check_options(IdempotencyMiddleware.__init__, locals())
        check_function(key, "key")
        self.store = store
        self.key = key
        self.ttl: float = seconds(ttl, "ttl")
        self.lock_ttl: float = seconds(lock_ttl, "lock_ttl")
        self.retry_delay: float = seconds(retry_delay, "retry_delay")
        # The ids of the messages skipped for each key of an application's own, until one is told.
        self._skipped: OrderedDict[str, set[str]] | None = None if key is _default_key else OrderedDict()

    async def __call__(self, message: Message[Any], call_next: HandlerNext) -> None:
        """Runs the handler unless the message was already processed."""
        message._gave_sqs_id = False
        key = self.key(message)
        if message._gave_sqs_id:
            message._keyed_by_sqs_id = True  # the consumer sends no copy of it, whose key nobody has claimed
        claimed = time.monotonic()
        try:
            # A store may return strings.
            claim = Claim(await _answer(self.store.claim(key, lock_ttl=self.lock_ttl), _STORE_TIMEOUT))
        except HandlerAction:
            raise  # a store that decides about the message
        except BaseException as error:
            message._unprepared = error  # the consumer does not take it for the handler's
            raise
        if claim == Claim.COMPLETED:
            self._note_skipped(message, key)
            raise Duplicate(f"message {message.id} was already processed")
        if claim == Claim.IN_PROGRESS:
            raise _Postpone(
                f"message {message.id} is being processed elsewhere", delay=self.retry_delay, claim=self.lock_ttl
            )
        try:
            await call_next(message)
        except BaseException:
            await self._give_back(message, key, claimed)
            raise
        if _hold(message, functools.partial(self._settled_later, key, claimed)):
            return  # auto_ack=False: a task that the handler gave the message to may still settle it
        if _processed_again(message):
            # The handler handed the message back (or to the dead-letter queue, from where it may be
            # redriven): its next delivery must run the handler again, not be skipped as a duplicate.
            await self._give_back(message, key, claimed)
            return
        await self._complete(message, key)

    def _note_skipped(self, message: Message[Any], key: str) -> None:
        """Warns once when a key is that of many messages: made of what they lack, it drops all but the first."""
        skipped = self._skipped
        if skipped is None:
            return
        ids = skipped.setdefault(key, set())
        ids.add(message.id)
        if len(ids) >= _SHARED_BY:
            self._skipped = None
            _warn(
                message,
                f"{len(ids)} messages with different ids had the idempotency key of one processed before, and were"
                " deleted without running the handler. If they are not copies of it, idempotent(key=...) makes keys"
                " that do not tell messages apart, for example of an attribute that they lack"
                " (message.attribute(...) is None then)",
            )
        elif len(skipped) > _KEYS_WATCHED:
            skipped.popitem(last=False)

    async def _give_back(self, message: Message[Any], key: str, claimed: float) -> None:
        if time.monotonic() - claimed < self.lock_ttl:  # else it is over, and another delivery may have the key by now
            await self._release(message, key, repeat=not message.settled)

    async def _settled_later(self, key: str, claimed: float, held: _Held, processed: bool) -> None:
        """Ends the claim of a message that its handler left, now that it is settled or comes back."""
        if processed:
            await self._complete(held, key)
        elif time.monotonic() - claimed < self.lock_ttl:  # as in _give_back()
            await self._release(held, key, repeat=held.settled is None)

    async def _complete(self, message: Message[Any] | _Held, key: str) -> None:
        """Marks the message as processed."""
        # A store that fails does not fail the message, which would run the handler again (or, while the
        # claim is live, postpone it until it expires): the effects are done, so the message is acked.
        await self._tell(
            message, lambda: self.store.complete(key, ttl=self.ttl), f"could not mark message {message.id} as processed"
        )

    async def _release(self, message: Message[Any] | _Held, key: str, *, repeat: bool) -> None:
        """Drops the claim; it expires after ``lock_ttl`` if the store fails."""
        # Not twice when the handler has handed the message back: another worker may have the claim by then.
        await self._tell(
            message,
            lambda: self.store.release(key),
            f"could not release the claim on message {message.id}",
            repeat=repeat,
        )

    async def _tell(
        self,
        message: Message[Any] | _Held,
        call: Callable[[], Awaitable[None]],
        failure: str,
        *,
        patience: float | None = None,
        repeat: bool = True,
    ) -> None:
        """Tells the store what became of the message, whose handler is done; errors are reported as ``failure``.

        A cancellation (the consumer stops, and its drain is over) may come before the store knows. The message comes
        back then, and without its mark the handler would run again, so the store is told once more, in less time
        than the consumer gives cancelled handlers by default.
        """
        try:
            with _after_handler(message, _STORE_TIMEOUT if patience is None else patience) as limit:
                if isinstance(message, _Held) or (consumer := _cut_short(message, limit)) is None:
                    await _answer(call(), limit)
                else:
                    await consumer._ask_late(message, lambda limit: _answer(call(), limit), limit, failure)
        except asyncio.CancelledError:
            if repeat:
                await self._tell(message, call, failure, patience=_STORE_TIMEOUT / 2, repeat=False)
            raise
        except Exception as error:  # noqa: BLE001 - reported; it must not replace what became of the message
            _report_error(message, failure, error)


def idempotent(
    store: IdempotencyStore | None = None,
    *,
    key: Callable[[Message[Any]], str] = _default_key,
    ttl: Duration = 7 * 24 * 3600,
    lock_ttl: Duration = 15 * 60,
    retry_delay: Duration = 30.0,
) -> IdempotencyMiddleware:
    """Creates an :class:`IdempotencyMiddleware` (in-memory store by default; see it for the options)."""
    # Not `store or ...`: an empty InMemoryIdempotencyStore is falsy (it has a length).
    return IdempotencyMiddleware(
        store if store is not None else InMemoryIdempotencyStore(),
        key=key,
        ttl=ttl,
        lock_ttl=lock_ttl,
        retry_delay=retry_delay,
    )
