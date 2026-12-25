"""The consumer runtime: receive, route, decode, handle, settle.

A :class:`Consumer` pulls messages from one queue through the Rust engine (which owns long
polling, rate limiting, in-flight limits, visibility heartbeats and batched settlement) and runs
handlers on the asyncio event loop:

1. transport decoding (SNS unwrapping, claim-check download, base64) happens in Rust;
2. the envelope is unwrapped (first matching envelope);
3. messages past ``RetryPolicy.max_attempts`` whose last attempt failed here, or that are so far past
   it that they must crash their workers, get ``DeadLetterPolicy.on_exhausted`` without running a
   handler (dead-lettered by default), except with ``"retry"``, which keeps processing them;
4. the router picks a route; the body is decoded into the route's type;
5. middleware and the handler run (with an optional timeout) inside an OpenTelemetry span; a
   batch route's messages join a batch at the end of their middleware, and its handler runs once
   per batch (see :mod:`fanferro.batching`);
6. success acks the message; failures follow the :class:`~fanferro.RetryPolicy` and
   :class:`~fanferro.DeadLetterPolicy`; handlers may also settle explicitly.

FIFO queues are processed in order per message group (groups run concurrently).
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import dataclasses
import datetime
import errno
import functools
import inspect
import socket
import time
import weakref
from collections import deque
from types import EllipsisType
from typing import TYPE_CHECKING, Any, Literal, NoReturn, Self, overload

from fanferro._checks import check_options
from fanferro._core import (
    Delivery,
    FanferroError,
    LeaseError,
    ShutdownError,
)
from fanferro._utils import Duration, PendingRun, as_encodable, check_choice, optional_seconds, seconds
from fanferro.actions import Discard, HandlerAction, Reject, Requeue, Retry
from fanferro.batching import BatchResult
from fanferro.codecs import is_json_content_type, media_type
from fanferro.envelopes import (
    _BUILTIN_ENVELOPES,
    Envelope,
    default_envelopes,
    unwrap_first,
)
from fanferro.errors import (
    AccessDeniedError,
    BatchItemFailedError,
    ConfigurationError,
    ConsumerStateError,
    EnvelopeError,
    HandlerCancelledError,
    HandlerTimeoutError,
    ResourceNotFoundError,
    ResourceUnavailableError,
    error_details,
)
from fanferro.events import EventKind
from fanferro.messages import MAX_ATTRIBUTES, Message, Outcome
from fanferro.middleware import ConsumeMiddleware, chain_consume
from fanferro.policies import (
    Backoff,
    DeadLetterPolicy,
    FailureAction,
    Heartbeat,
    RateLimit,
    RetryPolicy,
    ShutdownPolicy,
)
from fanferro.provisioning import FIFO_MAX_RECEIVE_COUNT, allows_source
from fanferro.stats import ConsumerHealth, ConsumerStats, EngineStats, ReceiveFailure
from fanferro.telemetry import monotonic

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Coroutine, Generator, Iterable, Iterator, Mapping, Sequence
    from types import TracebackType

    from fanferro.batching import Batch
    from fanferro.client import Client
    from fanferro.matchers import Matcher, MessagePredicate
    from fanferro.resources import Queue
    from fanferro.routing import AnyBatchHandler, AnyHandler, BatchRouteDecorator, Route, RouteDecorator, Router

    type _Failure = tuple[BaseException, TracebackType | None]
    """A batch message's error, with the traceback it had in the batch handler."""

__all__ = ["Consumer", "Duplicate"]

type ConsumerState = Literal["created", "starting", "running", "stopping", "stopped"]

_MAX_VISIBILITY_DELAY = 12 * 3600 - 60
_MAX_REQUEUE_DELAY = 900.0
_UNFETCHED_BACKOFF = Backoff(initial=10, maximum=2700, multiplier=8, jitter=False)
"""How long a message goes back to the queue whose payload or certificate could not be fetched, or whose codec or
idempotency store could not reach what it asks: 10 s, 80 s, 11 minutes
and 45 minutes, about an hour in all with the five attempts, and ``maxReceiveCount``, of the defaults."""
_UNASKED_DELAY = 300.0
"""The least that one goes back for whose source was not even asked, since it is silent. That is no attempt."""
_DENIED_COPIES = 600.0
"""How long no message goes back as a copy after ``sqs:SendMessage`` on the queue was denied."""
_MAX_HANDED_BACK = 10_000
"""Messages whose hand-backs a consumer remembers (the oldest are forgotten first)."""
_UNSEEN_RECEIVES = 5
"""Receives past ``max_attempts`` after which a standard queue's message is taken for one that crashes its workers."""
_DEADLINE_GRACE = 0.25
"""Seconds after an invocation's deadline in which the retries of the handlers it cut off are sent."""
_ANSWER_ON_ITS_WAY = 0.1
"""Seconds that ``run_until_idle()`` waits for the answer to a receive that SQS may have counted already."""
_DECODED_TOGETHER = 0.05
"""Seconds an invocation waits for all of its records to be decoded, before it handles those that are."""
_CLOSES_WITHIN = 14.0
"""Seconds after which a stop waits no longer for stores that are told of messages settled late (``auto_ack=False``).

As long as the engine waits for SQS at most: settlements come before the store, and one wait would follow the other."""
_DELIVERY_WAIT = 0.5
"""Seconds the dispatcher waits for deliveries per call (stopping wakes it at once)."""


def _unroutable(message: Message[Any]) -> str:
    """The text of a ``message.unroutable`` event: why typed routes did not match a message without a type."""
    if message.type is not None:
        return "no route matched the message"
    return (
        "no route matched the message, which has no type: typed routes match the fanferro.type attribute (or the "
        "type an envelope reads, such as aws.s3.event for an S3 notification without fanferro.id and fanferro.type "
        "attributes), and messages without one only match the default route and when= routes that name no type"
    )


class Duplicate(Discard):
    """Raised by idempotency middleware for messages that were already processed."""

    def __init__(self, reason: str = "duplicate message") -> None:
        super().__init__(reason)


_UNREACHABLE = frozenset({errno.EHOSTUNREACH, errno.ENETUNREACH, errno.ENETDOWN})


def _causes(error: BaseException, *, context: bool) -> Iterator[BaseException]:
    """An error and those it was raised from (at most ten), or, with ``context``, was raised while handling."""
    cause: BaseException | None = error
    for _ in range(10):
        if cause is None:
            return
        yield cause
        cause = cause.__cause__ or (cause.__context__ if context and not cause.__suppress_context__ else None)


def _may_pass(error: BaseException) -> bool:
    """Whether a codec failed because something it asks (a schema registry) could not be reached.

    Codecs may say so with ``retryable = True`` on the error; HTTP clients raise theirs from a network error.
    """
    return any(
        isinstance(cause, ConnectionError | TimeoutError | socket.gaierror)
        or (isinstance(cause, OSError) and cause.errno in _UNREACHABLE)
        or getattr(cause, "retryable", False) is True
        for cause in _causes(error, context=True)
    )


class _Postpone(HandlerAction):
    """Hands a message back unprocessed for ``delay`` seconds, without spending a processing attempt.

    Raised by the idempotency middleware for messages whose claim is held elsewhere.

    Standard queues get a copy that keeps the attempt number (which also resets SQS's receive count
    for a ``RedrivePolicy``); FIFO queues, messages without room for ``fanferro.attempt`` and those
    whose key holds SQS's id change the visibility, and only the consumer that postponed the message
    knows it was no attempt.
    ``claim`` is how long the claim lasts at most.
    """

    def __init__(self, reason: str, *, delay: float, claim: float) -> None:
        super().__init__(reason)
        self.delay = delay
        self.claim = claim


class _Release(HandlerAction):
    """Hands back a message that never reached its handler (the consumer stops, an invocation ends)."""


def _ids(message: Message[Any]) -> dict[str, Any]:
    """The fields that name ``message`` in events."""
    return {
        "message_id": message.id,
        "sqs_message_id": message.sqs_message_id,
        "message_type": message.type,
        "attempt": message.attempt,
        "group_id": message.group_id,
    }


def _report_error(message: Message[Any] | _Held, text: str, error: BaseException) -> None:
    """Reports an error of middleware that does not fail the message (``consumer.error``)."""
    if isinstance(message, _Held):
        message._consumer._emit(EventKind.CONSUMER_ERROR, text, exception=error, **message._ids)
        return
    settler = message._settler
    if isinstance(settler, _Settler):
        settler._consumer._emit(EventKind.CONSUMER_ERROR, text, message=message, exception=error)


def _warn(message: Message[Any], text: str) -> None:
    """Reports what looks like a mistake in how middleware is set up (``config.warning``)."""
    settler = message._settler
    if isinstance(settler, _Settler):
        settler._consumer._emit(EventKind.CONFIG_WARNING, text)


def _within_invocation(consumer: Consumer, limit: float, clock: asyncio.Timeout | None = None) -> float:
    """``limit``, or what the invocation has left and half of the time from then on (see :func:`_after_handler`)."""
    deadline = consumer._deadline
    if deadline is None:
        return limit
    begun = asyncio.get_running_loop().time()
    late = max(deadline, begun)
    left = deadline + _DEADLINE_GRACE - late
    task = asyncio.current_task()
    # The handler's time limit (``clock``) cancels it, too.
    cancelled = task is not None and task.cancelling() > (clock is not None and clock.expired())
    if cancelled or left <= 0:
        left = _DEADLINE_GRACE  # what became of the message is decided, and the claim still worth a try
    return min(limit, late + left / 2 - begun)


@contextlib.contextmanager
def _after_handler(message: Message[Any] | _Held, limit: float) -> Generator[float]:
    """Keeps the time limit of a handler that is done from ending, or counting, what a middleware asks then.

    Yields how long that may take: ``limit`` seconds, or what an invocation has left and half of the time from then on
    until the message's task is cancelled and what became of the message is lost (another middleware may ask, too).
    """
    if isinstance(message, _Held):  # its handler's time limit is over
        closes_at = message._consumer._closes_at
        if closes_at is not None:
            limit = min(limit, max(closes_at - time.monotonic(), 1.0))
        within = _within_invocation(message._consumer, limit)
        # The invocation waits for these at the end, for its grace at least: also when they are asked just before it is
        # over (see Consumer._process_records).
        yield min(limit, max(within, _DEADLINE_GRACE / 2))
        return
    loop = asyncio.get_running_loop()
    begun = loop.time()
    settler, clock = message._settler, message._clock
    deadline = None
    if isinstance(settler, _Settler):
        deadline = settler._consumer._deadline
        limit = _within_invocation(settler._consumer, limit, clock)
    ends = None if clock is None or clock.expired() else clock.when()
    if clock is None or ends is None:
        yield limit
        return
    # A clock that cannot be set any more: the call is over, an outer middleware did not wait for this one.
    with contextlib.suppress(RuntimeError):
        clock.reschedule(None)
    try:
        yield limit
    finally:
        ends += loop.time() - begun
        with contextlib.suppress(RuntimeError):
            clock.reschedule(ends if deadline is None else min(ends, deadline))


def _cut_short(message: Message[Any], limit: float) -> Consumer | None:
    """The consumer of ``message``, if the end of its invocation leaves a middleware less time than most stores take.

    So does a clean-up of a handler that ends just before the message's task is cancelled (then there is more again).
    """
    settler = message._settler
    if not isinstance(settler, _Settler) or settler._consumer._deadline is None or limit >= _DEADLINE_GRACE * 0.4:
        return None
    return settler._consumer


class _Held:
    """What middleware does once a message is settled that its handler left to be settled later (``auto_ack=False``).

    That is when a settlement is confirmed, or when the message comes back unsettled: its visibility timeout ran out,
    the consumer stopped or the invocation ended. It refers to the message by its ids only, as whoever left it for
    good holds it no longer.
    """

    __slots__ = ("_came_back", "_consumer", "_ends", "_ids", "_task", "_timer", "_told", "id", "settled")

    def __init__(self, message: Message[Any], consumer: Consumer) -> None:
        self._consumer = consumer
        self.id = message.id
        self._ids = _ids(message)
        self._ends: list[Callable[[_Held, bool], Awaitable[None]]] = []
        self._told: asyncio.Future[None] | None = None  # resolved once the middleware was told what it was told last
        self._timer: asyncio.TimerHandle | None = None
        self._task: asyncio.Task[None] | None = None  # kept: the loop holds tasks weakly
        self._came_back = False  # the middleware was told so, or is being told
        self.settled: asyncio.Future[None] | None = None
        """Resolved once a settlement ended that began after the handler, and the middleware knows of it."""
        consumer._held.add(self)

    @property
    def waits(self) -> bool:
        """Whether the message was left until its visibility timeout runs out."""
        return self._timer is not None

    @property
    def ending(self) -> bool:
        """Whether its message is being settled, or the middleware was told or is being told that it comes back."""
        return self.settled is not None or self._told is not None

    def come_back_after(self, delay: float) -> None:
        """Notes that the message comes back after ``delay`` seconds, unless it is settled or extended before.

        The middleware is told a little earlier: a receive may be waiting for the message, and what it still holds then
        would postpone it.
        """
        if self.settled is not None or self._came_back:
            return
        if self._timer is not None:
            self._timer.cancel()
        delay = max(delay - min(delay / 10, 1.0), 0.0)
        context = self._consumer._batch_context or contextvars.Context()  # not the message's: it may be long
        self._timer = asyncio.get_running_loop().call_later(delay, self._give_up, context=context)

    def _give_up(self) -> None:
        self._task = _begun_task(self.end(), "fanferro-message-came-back")

    async def settle(self, message: Message[Any], settlement: Awaitable[None]) -> None:
        """Runs a ``settlement`` of ``message``, then tells the middleware what became of it."""
        settled = self.settled = asyncio.get_running_loop().create_future()
        if self._timer is not None:  # the settlement decides, even if it takes longer
            self._timer.cancel()
        self._consumer._held.add(self)  # again, when its visibility timeout has run out
        try:
            await settlement
        finally:
            try:
                await self.end(message)
            finally:
                self._consumer._held.discard(self)
                settled.set_result(None)

    async def end(self, message: Message[Any] | None = None) -> None:
        """Tells the middleware whether the message was processed (``None``: it comes back unsettled)."""
        if self._timer is not None:
            self._timer.cancel()
        processed = message is not None and not _processed_again(message)
        # Told once that it comes back: another delivery may hold something by the second time.
        untold = processed or not self._came_back
        self._came_back = self._came_back or not processed
        cancelled: asyncio.CancelledError | None = None
        before, told = self._told, asyncio.get_running_loop().create_future()
        self._told = told
        try:
            if before is not None:
                cancelled = await _outlast(before)
            for end in reversed(self._ends) if untold else ():
                try:
                    await end(self, processed)
                except asyncio.CancelledError as error:
                    cancelled = error
        finally:
            told.set_result(None)
            if self.settled is None and self._told is told:  # else a stop still has to wait for what follows
                self._consumer._held.discard(self)
        if cancelled is not None:
            raise cancelled


def _hold(message: Message[Any], end: Callable[[_Held, bool], Awaitable[None]]) -> bool:
    """Keeps ``end`` until ``message`` is settled or comes back, if its handler has left it unsettled.

    ``False`` when it is known what becomes of the message: it is settled, or the consumer acks it.
    """
    settler = message._settler
    if message.settled or not isinstance(settler, _Settler) or settler._consumer.auto_ack:
        return False
    if message._held is None:
        message._held = _Held(message, settler._consumer)
    message._held._ends.append(end)
    return True


_PROCESSED_AGAIN = frozenset({"retried", "requeued", "released", "dead_lettered"})
"""Outcomes of explicit settlements after which the message is delivered again (or may be)."""


def _processed_again(message: Message[Any]) -> bool:
    """Whether a settled message was handed back, even if it was dropped then."""
    return message.outcome in _PROCESSED_AGAIN or message._settled_as is not None


class _Stats:
    __slots__ = (
        "decode_failures",
        "discarded",
        "duplicates",
        "failed",
        "handler_seconds",
        "processed",
        "retried",
        "unroutable",
    )

    def __init__(self) -> None:
        self.processed = 0
        self.failed = 0
        self.retried = 0
        self.discarded = 0
        self.duplicates = 0
        self.unroutable = 0
        self.decode_failures = 0
        self.handler_seconds = 0.0


class _Slot:
    """A handler slot (one of ``concurrency``), held while decoding, middleware and the handler run.

    It is released before the message is settled (auto-ack, retries, dead-lettering), so the next
    message can start while the settlement's round trip completes. The consumer's counters forget
    slots whose handler outlives a stop or a Lambda invocation (see :meth:`Consumer._count_anew`).
    """

    __slots__ = ("_consumer", "_counts", "_semaphore", "_waits", "held")

    def __init__(self, consumer: Consumer, semaphore: asyncio.Semaphore) -> None:
        self._consumer = consumer
        self._counts = consumer._counts
        self._semaphore = semaphore
        self._waits = 0
        self.held = True

    def release(self) -> None:
        """Frees the slot (idempotent)."""
        if self.held:
            self.held = False
            consumer = self._consumer
            self._semaphore.release()
            if self._counts is not consumer._counts:
                return
            consumer._active -= 1
            if consumer._batchers:
                consumer._flush_if_idle()
            if consumer._stopping:
                consumer._begin_grace_if_idle()

    def block(self) -> bool:
        """Notes that the handler waits for a settlement it requested (an explicit ``ack()``...).

        Returns whether every handler that could request another settlement is waiting now: then
        no other settlement can join the batch, unless some of these handlers wait for a
        settlement that was sent already (the engine checks that, see ``Delivery.mark_awaited``).
        """
        consumer = self._consumer
        self._waits += 1
        if self._waits == 1 and self._counts is consumer._counts:
            consumer._blocked += 1
        return consumer._all_waiting()

    def unblock(self, _settlement: object = None) -> None:
        """Ends a wait started with :meth:`block` (usable as a done callback)."""
        self._waits -= 1
        if self._waits == 0 and self._counts is self._consumer._counts:
            self._consumer._blocked -= 1


def _reported(message: Message[Any], error: BaseException) -> bool:
    """Whether the engine reported ``error`` itself, as it does for each delete or release that fails.

    (``message.ack_failed`` and ``message.release_failed``.) Not when nothing was deleted: a message settled twice, or a
    claim on it that could not be kept.
    """
    if not isinstance(message.delivery, Delivery):
        return False
    if message.outcome == "released":
        return True  # also with a LeaseError: SQS did not take it before the visibility ran out
    return message.outcome in ("acked", "discarded") and not isinstance(error, LeaseError)


_COUNTED = frozenset({"retried", "requeued", "discarded"})
"""Outcomes that :meth:`Consumer._count_settled` counts."""


async def _outlasted(call: asyncio.Future[None]) -> None:
    """Waits for a call that goes on when the wait is cancelled (``asyncio.shield()`` logs it if it fails then)."""
    await asyncio.wait((call,))
    call.result()


class _Settler:
    """Settles messages for the consumer (used by :class:`Message` methods)."""

    __slots__ = ("_consumer", "_dead_letter")

    def __init__(self, consumer: Consumer, *, dead_letter: bool | None = None) -> None:
        self._consumer = consumer
        # Whether a dead-letter queue is known: the consumer's resolved one (None), or what a
        # settler of fanferro.testing.dispatch() was told.
        self._dead_letter = dead_letter

    def _has_dead_letter_queue(self) -> bool:
        if self._dead_letter is not None:
            return self._dead_letter
        return bool(self._consumer._dead_letter_url)

    def _delivery(self, message: Message[Any]) -> Delivery:
        if message.delivery is None:
            raise ConsumerStateError("message has no delivery")
        return message.delivery

    async def _call(
        self,
        message: Message[Any],
        operation: Callable[[Delivery], Awaitable[None]],
        *,
        settlement: bool = True,
        made: Callable[[], None] | None = None,
    ) -> None:
        """Runs one settlement call on the message's delivery.

        A handler that still holds its slot (an explicit ``await message.ack()``...) counts as
        waiting for the call until the call completes (see :meth:`_Slot.block`), and so does the
        message group of a sequenced message, whose next message waits for it. When everything
        that could request another settlement is waiting, the engine sends the batch as soon as
        it holds all their settlements instead of waiting to fill it.

        A settlement call that raises is noted on the message: its group's later messages are
        then handed back (see :class:`_GroupSequencer`). ``settlement=False`` (extensions) does not.
        ``made`` is called once SQS took it, also when the wait for it was cancelled.
        """
        delivery = self._delivery(message)
        consumer = self._consumer
        slot: _Slot | None = message._slot
        kept: asyncio.Future[None] | None = None

        def begin() -> Awaitable[None]:
            nonlocal kept
            call = operation(delivery)
            if settlement and message.outcome in _COUNTED and asyncio.isfuture(call):
                kept = call  # its answer tells whether it counts, also when a stop cuts off the wait for it
                return _outlasted(call)
            return call

        try:
            if slot is not None and slot.held:
                delivery.mark_awaited(consumer._awaited_settlements() if slot.block() else None)
                future = asyncio.ensure_future(begin())
                # Not waiting any more once the call completed, even before the handler resumes.
                future.add_done_callback(slot.unblock)
                await future
            elif consumer._sequenced and message.group_id is not None:
                counts = consumer._counts
                consumer._group_waits += 1
                try:
                    delivery.mark_awaited(consumer._awaited_settlements() if consumer._all_waiting() else None)
                    await begin()
                finally:
                    if counts is consumer._counts:  # else its invocation, or run, is over (Consumer._count_anew)
                        consumer._group_waits -= 1
            else:
                await begin()
        except asyncio.CancelledError:
            if kept is not None:  # the engine has it, and completes it
                kept.add_done_callback(functools.partial(consumer._count_answered, message.outcome, made))
            raise
        except Exception:
            if settlement:
                message._settlement_failed = True
            raise
        # Here, and not once the handler returned: a task it started may settle the message later.
        if settlement:
            consumer._count_settled(message.outcome)
        if made is not None:
            made()

    async def ack(self, message: Message[Any]) -> None:
        await self._call(message, lambda delivery: delivery.ack())
        await self._consumer._after_ack(message)

    async def retry(self, message: Message[Any], delay: float | None, error: BaseException | None) -> None:
        if await self._gave_up(message, error):
            return
        policy = self._consumer.retry_policy
        if delay is None:
            delay = policy.backoff.delay(message.attempt)
        if policy.strategy == "requeue":
            message.outcome = "requeued"
            await self._send_back_copy(message, message.attempt, delay, delay)
        else:
            await self._call(message, lambda delivery: delivery.nack(min(delay, _MAX_VISIBILITY_DELAY)))

    async def _gave_up(self, message: Message[Any], error: BaseException | None) -> bool:
        """Applies ``on_exhausted`` instead of another try if this was the last attempt."""
        consumer = self._consumer
        if not consumer.retry_policy.exhausted(message.attempt):
            return False
        on_exhausted = consumer.dead_letter_policy.on_exhausted
        consumer._emit(
            EventKind.MESSAGE_FAILED,
            f"retries exhausted after {message.attempt} attempts; applying {on_exhausted!r}",
            message=message,
        )
        consumer._stats.failed += 1
        message._settled_as = f"its last attempt ended, so on_exhausted={on_exhausted!r} applied"
        await self.perform(message, on_exhausted, "retries exhausted", error)
        return True

    async def perform(
        self,
        message: Message[Any],
        action: FailureAction,
        reason: str,
        error: BaseException | None,
        delay: float | None = None,
        failure: dict[str, str] | None = None,
    ) -> None:
        """Applies a failure action to an already-begun settlement (sets the final outcome); ``delay`` is a retry's."""
        backoff = self._consumer.retry_policy.backoff
        if action == "dead_letter":
            message.outcome = "dead_lettered"
            await self.dead_letter(message, reason, error, failure)
        elif action == "discard":
            message.outcome = "discarded"
            await self.discard(message, reason)
        elif action == "retry":
            message.outcome = "retried"
            delay = min(backoff.delay(message.attempt) if delay is None else delay, _MAX_VISIBILITY_DELAY)
            await self._call(message, lambda delivery: delivery.nack(delay))
        else:
            message.outcome = "retried"
            await self._call(message, lambda delivery: delivery.nack(min(backoff.maximum, _MAX_VISIBILITY_DELAY)))

    async def requeue(self, message: Message[Any], delay: float | None, error: BaseException | None) -> None:
        # With "retry", copies go on: those that _unprepared() sends must not become receives, which SQS counts.
        if self._consumer.dead_letter_policy.on_exhausted != "retry" and await self._gave_up(message, error):
            return
        if delay is None:
            delay = self._consumer.retry_policy.backoff.delay(message.attempt)
        await self._send_back_copy(message, message.attempt, delay, delay)

    async def _send_back_copy(self, message: Message[Any], attempt: int, delay: float, otherwise: float) -> None:
        """Sends a copy in place of the message, which itself comes back after ``otherwise`` if it is too large."""
        copy_after, back_after = min(delay, _MAX_REQUEUE_DELAY), min(otherwise, _MAX_VISIBILITY_DELAY)
        delivery = self._delivery(message)
        try:
            await self._call(message, lambda delivery: delivery.requeue(attempt, copy_after, otherwise=back_after))
        finally:  # also when the message could not go back itself either
            if delivery.copy_refused:
                message.outcome = "retried"
                self._consumer._warn_of_refused_copy(message)

    async def dead_letter(
        self,
        message: Message[Any],
        reason: str,
        error: BaseException | None,
        failure: dict[str, str] | None = None,
    ) -> None:
        """Forwards the message; ``failure`` describes the error of an earlier try that SQS refused."""
        consumer = self._consumer
        if not self._has_dead_letter_queue():
            fallback = consumer.dead_letter_policy.on_missing_queue
            backoff = consumer.retry_policy.backoff
            if fallback == "discard":
                happened = "discarded it"
            elif fallback == "retry":
                delay = min(backoff.delay(message.attempt), _MAX_VISIBILITY_DELAY)
                happened = f"retried it with backoff ({delay:g} s)"
            else:
                delay = min(backoff.maximum, _MAX_VISIBILITY_DELAY)
                happened = f"retried it after the maximum backoff ({delay:g} s)"
            # The outcome is what happened, and says so with the error of a later settlement.
            message._settled_as = (
                f"dead_letter() found no dead-letter queue, so on_missing_queue={fallback!r} {happened}"
            )
            consumer._emit(
                EventKind.CONFIG_WARNING,
                f"cannot dead-letter message {message.id}: no dead-letter queue configured; "
                f"on_missing_queue={fallback!r} {happened}",
                message=message,
                reason=reason,
            )
            if fallback == "discard":
                message.outcome = "discarded"
                await self.discard(message, reason)
            else:
                message.outcome = "retried"
                await self._call(message, lambda delivery: delivery.nack(delay))
            return
        details: dict[str, str] = {"queue": consumer.queue.name, "attempt": str(message.attempt)}
        if message.type:
            details["message_type"] = message.type
        if message.id:
            details["message_id"] = message.id
        failure = failure or {}
        if error is not None:
            info = error_details(error)
            failure = {"error_type": info["error_type"], "error_message": info["error_message"]}
        if consumer.dead_letter_policy.include_error:
            details |= failure
        details = {name: as_encodable(value) for name, value in details.items()}
        # A handler that waits for it keeps its slot, which others could use while the dead-letter queue is out.
        slot: _Slot | None = message._slot
        patient = slot is None or not slot.held
        try:
            await self._call(
                message, lambda delivery: delivery.dead_letter(as_encodable(reason), details, patient=patient)
            )
        except FanferroError as refusal:
            consumer._note_refused(message, reason, failure)
            if getattr(refusal, "operation", "").startswith("DeleteMessage"):  # the dead-letter queue has its copy
                consumer._dead_letters_arrive()
            elif not isinstance(refusal, LeaseError | ShutdownError):  # else the dead-letter queue was not asked
                consumer._dead_letters_fail(refusal)
            raise
        consumer._dead_letters_arrive()

    async def release(self, message: Message[Any]) -> None:
        await self._call(message, lambda delivery: delivery.release())

    async def discard(self, message: Message[Any], reason: str) -> None:
        def report() -> None:
            text = f"message dropped: {reason}"
            self._consumer._emit(EventKind.MESSAGE_DROPPED, text, message=message, reason=reason)

        await self._call(message, lambda delivery: delivery.ack(), made=report)

    async def extend(self, message: Message[Any], timeout: float) -> None:
        begun = monotonic()
        await self._call(message, lambda delivery: delivery.extend(timeout), settlement=False)
        held: _Held | None = message._held
        if held is not None and held.waits:
            held.come_back_after(min(timeout, _MAX_VISIBILITY_DELAY) - (monotonic() - begun))


async def _outlast(future: asyncio.Future[Any]) -> asyncio.CancelledError | None:
    """Waits until ``future`` is done, however it ends; returns the last cancellation of this wait, if any."""
    cancelled: asyncio.CancelledError | None = None
    while not future.done():
        try:
            await asyncio.wait([future])
        except asyncio.CancelledError as error:
            cancelled = error
    if not future.cancelled():
        future.exception()  # retrieved: for the caller to look at
    return cancelled


def _begun_task[T](coroutine: Coroutine[Any, Any, T], name: str) -> asyncio.Task[T]:
    """A task that has begun: one that is cancelled before that runs no code, and so cleans nothing up."""
    return asyncio.Task(coroutine, loop=asyncio.get_running_loop(), name=name, eager_start=True)


def _cancelled() -> bool:
    """Whether the current task was cancelled, although what it ran went on."""
    task = asyncio.current_task()
    return task is not None and task.cancelling() > 0


class _GroupSequencer:
    """Processes messages of the same FIFO group one at a time, in order.

    A message whose settlement did not complete (it was retried or released, or a delete
    failed) hands the group's later messages back, so SQS redelivers the group in order. With
    ``strict_ordering``, the group's next message also waits until the automatic ack of the
    previous one is confirmed.
    """

    def __init__(self, consumer: Consumer) -> None:
        self._consumer = consumer
        self._pending: dict[str, deque[Delivery]] = {}
        self._left: list[Delivery] = []
        """What waited behind messages whose tasks were cancelled."""

    def take(self) -> list[Delivery]:
        """What waits and is not to begin any more: for the stop to hand back."""
        waiting, self._left = self._left, []
        for queue in self._pending.values():
            waiting.extend(queue)
            queue.clear()
        return waiting

    def submit(self, group: str, delivery: Delivery) -> None:
        queue = self._pending.get(group)
        if queue is not None:
            queue.append(delivery)
            return
        self._pending[group] = deque([delivery])
        self._consumer._waiting += 1  # the group's first message competes for a slot right away
        self._consumer._spawn(self._drain(group))

    def _over(self) -> bool:
        """Whether what waits is to be dropped: the consumer stopped (and maybe started again), or drained enough."""
        consumer = self._consumer
        if consumer._sequencer is not self or consumer._state == "stopped":
            return True
        if consumer._state != "stopping" or consumer.shutdown_policy.release_prefetched:
            return False  # a stop that releases what waits does so message by message, in _run()
        deadline = consumer._drain_deadline
        return deadline is not None and time.monotonic() >= deadline

    async def _drain(self, group: str) -> None:
        queue = self._pending[group]
        counted = True  # whether the next message is already counted as waiting for a slot
        self._consumer._task_began()
        try:
            while queue:
                delivery = queue.popleft()
                was_counted, counted = counted, False
                outcome = await self._consumer._run(delivery, counted=was_counted)
                if outcome in ("acked", "discarded", "dead_lettered", "requeued"):  # gone from the queue
                    self._consumer._forget_handed_back(delivery)
                if self._over():
                    # The handler ignored its cancellation: the stop hands the rest back, or leaves it.
                    for other in queue:
                        self._consumer._note_handed_back(other)
                    queue.clear()
                elif _cancelled():
                    break  # settled all the same (its batch had ended), but nothing would cancel the next one
                elif outcome not in ("acked", "discarded", "dead_lettered"):
                    # The message comes back: hand back the rest of its batch, so that SQS
                    # redelivers the group in order. What arrives meanwhile is that redelivery.
                    later = list(queue)
                    queue.clear()
                    for other in later:
                        self._consumer._note_handed_back(other)
                    await asyncio.gather(*(self._consumer._release_quietly(other) for other in later))
        except Exception as error:  # noqa: BLE001 - deliberate catch-all; the error is reported, never swallowed silently
            self._consumer._task_failed(error)
        finally:
            if counted:
                self._consumer._waiting -= 1
            self._pending.pop(group, None)
            if queue:
                self._left.extend(queue)
                if not self._consumer._stopping:  # a handler cancelled itself, or something its task
                    self._consumer._spawn(self._hand_back())
            self._consumer._task_ended()

    async def _hand_back(self) -> None:
        """Hands back what waited behind a cancelled message, so that SQS redelivers its group in order."""
        try:
            await asyncio.sleep(0)  # an eager task factory would run this before a stop has begun
            if self._consumer._stopping:
                return  # as its policy says
            left, self._left = self._left, []
            for delivery in left:
                self._consumer._note_handed_back(delivery)
            await asyncio.gather(*(self._consumer._release_quietly(delivery) for delivery in left))
        finally:
            self._consumer._task_ended()


class _Batcher:
    """Collects the messages of one batch route into batches (see :mod:`fanferro.batching`).

    A batch is handed to a task of its own (:meth:`Consumer._run_batch`) once it is full, or
    ``max_wait`` seconds after its first message joined it. Each message's task waits for the
    future it got from :meth:`add`: ``None`` once its batch succeeded, or its error.
    """

    __slots__ = ("_consumer", "_entries", "_route", "_timer", "batch")

    def __init__(self, consumer: Consumer, route: Route, batch: Batch) -> None:
        self._consumer = consumer
        self._route = route
        self.batch = batch
        self._entries: list[tuple[Message[Any], asyncio.Future[_Failure | None]]] = []
        self._timer: asyncio.TimerHandle | None = None

    def add(self, message: Message[Any]) -> asyncio.Future[_Failure | None]:
        loop = asyncio.get_running_loop()
        future: asyncio.Future[_Failure | None] = loop.create_future()
        self._entries.append((message, future))
        if len(self._entries) >= self.batch.max_size:
            self.flush()
        elif self._timer is None:
            wait = self.batch.max_wait
            if (until := self._consumer._batches_until) is not None:
                wait = min(wait, max(until - loop.time(), 0.0))
            self._timer = loop.call_later(wait, self.flush)
        return future

    def discard(self, future: asyncio.Future[_Failure | None]) -> None:
        """Takes the message of ``future`` out of the batch being collected (its task was cancelled)."""
        for index, (_message, entry) in enumerate(self._entries):
            if entry is future:
                del self._entries[index]
                break
        if not self._entries:
            self._cancel_timer()

    def flush(self) -> None:
        """Hands the batch being collected to its handler (no-op when it is empty)."""
        self._cancel_timer()
        # Without those whose tasks were cancelled and have not run since, to call discard().
        entries = [(message, future) for message, future in self._entries if not future.done()]
        self._entries = []
        if entries:
            self._consumer._spawn_batch(self._route, entries)

    def release_all(self) -> None:
        """Hands the messages being collected back unprocessed (the consumer stops)."""
        self._cancel_timer()
        entries, self._entries = self._entries, []
        for _message, future in entries:
            if not future.done():
                future.set_result((_Release("the consumer stopped before the batch was handled"), None))

    def close(self) -> None:
        """Forgets the batch being collected (its messages' tasks were cancelled)."""
        self._cancel_timer()
        self._entries = []

    def _cancel_timer(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    def __len__(self) -> int:
        return len(self._entries)


class Consumer:
    """Consumes one queue. Create it with ``client.consumer(queue, handler_or_router, ...)``.

    Use it as ``await consumer.run()`` (until stopped or a signal arrives), as an async context
    manager, or with explicit ``await consumer.start()`` / ``await consumer.stop()``. Routes can be
    added directly on the consumer (``@consumer.route(...)``).

    Options in seconds also take a ``timedelta``; invalid values raise ``ConfigurationError``,
    and seconds or counts of a wrong type ``TypeError``.

    Args:
        client: The client (``client.consumer(...)`` passes it).
        queue: The queue to consume.
        router: The routes (``client.consumer(...)`` builds one around a single handler).
        name: Name in events and metrics (default: the queue's name).
        concurrency: Handlers (or batch handler calls) running at once. Raise it for throughput:
            receives follow, so ``pollers`` rarely needs changing.
        prefetch: Messages leased ahead of the handlers (default: a receive batch per poller, or
            ``concurrency`` if that is less, and at least the largest ``Batch.max_size`` of the batch routes).
        batch_size: Messages per receive call (1-10).
        min_receive_batch: Free slots a poller waits for before receiving (default ``batch_size``,
            1 on FIFO queues).
        receive_batch_wait: Seconds a poller waits for ``min_receive_batch`` free slots (0-20).
        wait_time: Long-poll wait in seconds (0-20; fractions round up). Tests use ``wait_time=1``:
            a stopped consumer's long poll keeps running in SQS until it ends.
        pollers: Receive loops that always run (1-64).
        max_pollers: Most receive loops at once; extra ones run while receives come back full.
        rate_limit: Messages per second, or a :class:`RateLimit`.
        visibility_timeout: Visibility timeout applied on receive (default: the queue's).
        heartbeat: Extends the visibility of messages whose handlers run long (``True``: every
            third of the visibility timeout, for up to 12 hours; a :class:`Heartbeat`; ``False``: then a message is
            received again, and handled twice at once, when it takes longer than the visibility timeout from
            its receive to its settlement, the wait for a free handler included).
        retry: How failed handlers are retried (default ``RetryPolicy()``: 5 attempts with
            exponential backoff, then the dead-letter queue).
        dead_letter: What happens to messages that are exhausted, cannot be decoded or match no
            route (default ``DeadLetterPolicy()``: all three are dead-lettered), and which queue
            gets them (default: the queue's ``DeadLetterQueue`` or ``RedrivePolicy``).
        shutdown: How the consumer stops (default ``ShutdownPolicy()``: running handlers get 30 s
            to finish, then they are cancelled and their messages released).
        handler_timeout: Cancels a handler after this many seconds; the message is then retried.
        ordering: ``"auto"`` sequences each message group on FIFO queues (one message of a group at
            a time, in order; groups run concurrently), ``"fifo"`` forces it, ``"none"`` turns it off.
        strict_ordering: A group's next message waits until the delete of the previous one is
            confirmed (``False`` acks in the background: faster, but a failed delete reorders the
            group).
        envelopes: Envelopes tried in order to unwrap received messages (default: the client's
            ``accept_envelopes``: CloudEvents, AWS notifications, raw).
        middleware: Consume middleware of this consumer, after the client's (e.g.
            ``[fanferro.idempotency.idempotent()]``).
        auto_ack: Ack when the handler returns (``False``: the handler settles with
            ``message.ack()``...; a message left unsettled when the handler ends can still be
            settled until its visibility timeout runs out, then SQS delivers it again).
        settle_linger: Seconds a batch of acks waits to fill up (0-1).
        sns_unwrap: Unwrap SNS notification JSON from subscriptions without raw message delivery.
            Turn it off for queues that only get raw deliveries: SNS does not sign the notifications
            of FIFO topics, so whoever may send to the queue can write one.
        auto_confirm_subscriptions: Confirm SNS subscription confirmations that arrive on the
            queue (signed by SNS) for the topics the client subscribes the queue to
            (``client.subscription(topic, queue)``); confirmations of other topics are dropped with
            a ``config.warning`` event.
        delete_offloaded_payloads: Delete a message's S3 payload when it is acked (point-to-point
            queues only: with SNS fan-out other subscribers still need the object).
        max_receive_failures: Stop after this many failed receives in a row whose last error is
            not retryable (missing queue, access denied): ``run()`` then raises it, so an
            orchestrator restarts the task (default ``None``: retry forever).
    """

    def __init__(
        self,
        client: Client,
        queue: Queue,
        router: Router,
        *,
        name: str | None = None,
        concurrency: int = 10,
        prefetch: int | None = None,
        batch_size: int = 10,
        min_receive_batch: int | None = None,
        receive_batch_wait: Duration = 0.1,
        wait_time: Duration = 20.0,
        pollers: int = 1,
        max_pollers: int | None = None,
        rate_limit: RateLimit | float | None = None,
        visibility_timeout: Duration | None = None,
        heartbeat: Heartbeat | bool = True,
        retry: RetryPolicy | None = None,
        dead_letter: DeadLetterPolicy | None = None,
        shutdown: ShutdownPolicy | None = None,
        handler_timeout: Duration | None = None,
        ordering: Literal["auto", "fifo", "none"] = "auto",
        strict_ordering: bool = True,
        envelopes: Sequence[Envelope] | None = None,
        middleware: Sequence[ConsumeMiddleware] = (),
        auto_ack: bool = True,
        settle_linger: Duration = 0.005,
        sns_unwrap: bool = True,
        auto_confirm_subscriptions: bool = False,
        delete_offloaded_payloads: bool = False,
        max_receive_failures: int | None = None,
    ) -> None:
        check_options(Consumer.__init__, locals(), but=("client", "queue", "router"))
        if concurrency < 1:
            raise ConfigurationError("concurrency must be at least 1")
        if prefetch is not None and prefetch < 0:
            raise ConfigurationError("prefetch must be non-negative")
        if not 1 <= batch_size <= 10:
            raise ConfigurationError("batch_size must be between 1 and 10")
        if min_receive_batch is not None and not 1 <= min_receive_batch <= batch_size:
            raise ConfigurationError(f"min_receive_batch must be between 1 and batch_size ({batch_size})")
        receive_batch_wait = seconds(receive_batch_wait, "receive_batch_wait")
        if receive_batch_wait > 20:
            raise ConfigurationError(f"receive_batch_wait must be between 0 and 20 seconds, got {receive_batch_wait}")
        wait_time = seconds(wait_time, "wait_time")
        if wait_time > 20:
            raise ConfigurationError(f"wait_time must be between 0 and 20 seconds, got {wait_time}")
        visibility_timeout = optional_seconds(visibility_timeout, "visibility_timeout")
        if visibility_timeout is not None and not 0 < visibility_timeout <= 43200:
            # 0 would leave received messages visible to every other receive.
            raise ConfigurationError(
                f"visibility_timeout must be more than 0 and at most 43200 seconds, got {visibility_timeout}"
            )
        handler_timeout = optional_seconds(handler_timeout, "handler_timeout")
        if handler_timeout is not None and handler_timeout <= 0:
            raise ConfigurationError(f"handler_timeout must be positive (or None), got {handler_timeout}")
        if not 1 <= pollers <= 64:
            raise ConfigurationError("pollers must be between 1 and 64")
        if max_pollers is not None and not pollers <= max_pollers <= 64:
            raise ConfigurationError(f"max_pollers must be between pollers ({pollers}) and 64")
        settle_linger = seconds(settle_linger, "settle_linger")
        if settle_linger > 1:
            raise ConfigurationError(f"settle_linger must be between 0 and 1 second, got {settle_linger}")
        if max_receive_failures is not None and max_receive_failures < 1:
            raise ConfigurationError(f"max_receive_failures must be at least 1 (or None), got {max_receive_failures}")
        self._client = client
        self.queue = queue
        self.router = router
        self.name: str = name or queue.name
        self.concurrency = concurrency
        # One receive batch per poller ahead of the handlers (the next receive overlaps with them),
        # but not more than the handlers can take at once; extra receive loops bring one each too.
        self.prefetch: int = min(batch_size, concurrency) * pollers if prefetch is None else prefetch
        # Without an explicit prefetch, a start raises it to the largest batch of the batch routes.
        self._default_prefetch = self.prefetch if prefetch is None else None
        self._extra_poller_slots = min(batch_size, concurrency) if prefetch is None else 0
        self.batch_size = batch_size
        self.min_receive_batch = min_receive_batch
        self.receive_batch_wait = receive_batch_wait
        self.wait_time = wait_time
        self.pollers = pollers
        self.max_pollers = max_pollers
        self.rate_limit: RateLimit | None = RateLimit(rate_limit) if isinstance(rate_limit, int | float) else rate_limit
        self.visibility_timeout = visibility_timeout
        self.heartbeat = heartbeat
        self.retry_policy: RetryPolicy = retry or RetryPolicy()
        self.dead_letter_policy: DeadLetterPolicy = dead_letter or DeadLetterPolicy()
        self.shutdown_policy: ShutdownPolicy = shutdown or ShutdownPolicy()
        self.handler_timeout = handler_timeout
        self.ordering = ordering
        self.strict_ordering = strict_ordering
        self._envelopes = tuple(envelopes) if envelopes is not None else None
        self._middleware = tuple(middleware)
        self.auto_ack = auto_ack
        self.settle_linger = settle_linger
        self.sns_unwrap = sns_unwrap
        self.auto_confirm_subscriptions = auto_confirm_subscriptions
        self.delete_offloaded_payloads = delete_offloaded_payloads
        self.max_receive_failures = max_receive_failures
        self._state: ConsumerState = "created"
        self._engine: Any = None
        self._engine_started = False  # whether it is of the latest start
        self._dispatcher: asyncio.Task[None] | None = None
        self._tasks: set[asyncio.Task[Any]] = set()
        self._left_running: set[asyncio.Task[Any]] = set()  # handlers that ignored the cancellation of an earlier stop
        self._paused = False  # from pause() until resume(), whether it runs or not
        self._semaphore: asyncio.Semaphore | None = None
        self._stopping = False
        self._stop_event: asyncio.Event | None = None
        self._force_stop = False
        self._dead_letter_url: str | None = None
        self._dead_letter_name: str | None = None
        self._fifo = queue.fifo
        self._sequenced = False  # FIFO per-group sequencing (resolved on start)
        self._unwrap_with: tuple[Envelope, ...] = ()  # envelopes tried (resolved on start)
        self._envelope_names: tuple[str, ...] = ()
        self._sequencer = _GroupSequencer(self)
        # Receives of a FIFO message that were not processing attempts: handed back unprocessed
        # while an earlier message of its group was retried (by SQS message id).
        self._handed_back: dict[str, int] = {}
        self._tried: dict[str, None] = {}  # messages whose last attempt failed here (see _used_up())
        # Messages that were to be dead-lettered and could not be: the reason and the error (by SQS message id).
        self._refused: dict[str, tuple[str, dict[str, str]]] = {}
        # Messages that the dead-letter queue did not take since it last took one (see health()).
        self._dead_letter_failures = 0
        self._dead_letter_failing_since: datetime.datetime | None = None
        self._last_dead_letter_error: ReceiveFailure | None = None
        self._receives_end_first = False  # the queue's maxReceiveCount is below RetryPolicy.max_attempts
        self._copy_refused = False  # reported: SQS takes no copies of messages larger than its queue's limit
        self._no_copies_until = 0.0  # monotonic: the consumer may not send to its queue
        self._whole_batches = False  # set by a Lambda handler whose failed records return the whole batch
        self._settler = _Settler(self)
        self._stats = _Stats()
        self._counts = object()  # what the slots that count belong to, see _count_anew()
        self._active = 0  # handlers holding a slot
        self._batched = 0  # messages of batch routes whose middleware has not ended, which hold none after their batch
        self._waiting = 0  # messages scheduled for a handler that have no slot yet
        self._received = 0  # messages the engine of this run handed over
        self._blocked = 0  # handlers waiting for a settlement they requested
        self._group_waits = 0  # settlements of sequenced messages whose group's next message waits
        self._last_activity = 0.0
        self._dispatched: tuple[float, float] | None = None  # when the dispatcher last ran: monotonic, wall
        self._failure: BaseException | None = None  # why it stopped by itself: a failed start or receive
        self._starting: asyncio.Future[None] | None = None  # resolved when a start ends
        self._run_by: object = None  # the latest client.run() that started it, which stops it too
        # The drain timeout and abort_receives of a stop that began while the consumer was starting.
        self._stops_when_started: list[tuple[float | EllipsisType | None, bool | None]] = []
        self._pending_runs: weakref.WeakSet[PendingRun] = weakref.WeakSet()  # calls of run() that have not begun
        self._stops_waiting = 0  # calls of stop() that wait for the start to end
        self._stopped: asyncio.Future[None] | None = None  # resolved when the stop in progress (or the last one) ends
        self._stop_task: asyncio.Task[None] | None = None  # what stops it (kept: the loop holds tasks weakly)
        self._drain_deadline: float | None = None  # when the stop in progress stops waiting for handlers
        self._hurry: asyncio.Event | None = None  # set when a later stop request moved the deadline
        self._aborting = False  # the stop in progress aborts the long poll in flight
        self._abort_receiving: asyncio.Future[None] | None = None
        self._abandoned = False  # the stop in progress began since every task was cancelled, the handlers' too
        #: The receives of a consumer that stops have ended.
        self._received_last = False
        self._slot_waiters: set[asyncio.Task[Any]] = set()  # tasks of messages waiting for a slot
        self._releasing: set[asyncio.Task[Any]] = set()  # waiters cancelled to release their message
        self._batchers: dict[int, _Batcher] = {}  # of the batch routes, by Route.order (created on use)
        self._batch_context: contextvars.Context | None = None  # batch handlers run in a copy (from start)
        self._external = False  # processing records someone else received (no receives)
        self._deadline: float | None = None  # when handlers must end, in the event loop's time (an invocation)
        self._late: set[asyncio.Task[None]] = set()  # calls of middleware that a message did not wait for
        # How long batches wait for records whose payload may never come: half of that time, not each of them again.
        self._batches_until: float | None = None
        self._dispatches = 0  # messages being processed by fanferro.testing.dispatch()
        self._held: set[_Held] = set()  # of messages that their handlers left unsettled (auto_ack=False)
        self._closes_at: float | None = None  # when a stop is to end that waits for these (monotonic)

    # -- routing shortcuts -----------------------------------------------------------------

    @overload
    def route[H: AnyHandler](self, handler: H, /) -> H: ...
    @overload
    def route[T](
        self,
        message_type: type[T],
        /,
        *,
        batch: Batch,
        when: Matcher | MessagePredicate | None = None,
        priority: int = 0,
        name: str | None = None,
    ) -> BatchRouteDecorator[T]: ...
    @overload
    def route[T](
        self,
        message_type: type[T],
        /,
        *,
        batch: None = None,
        when: Matcher | MessagePredicate | None = None,
        priority: int = 0,
        name: str | None = None,
    ) -> RouteDecorator[T]: ...
    @overload
    def route[H: AnyBatchHandler](
        self,
        message_type: str | None = None,
        /,
        *,
        batch: Batch,
        when: Matcher | MessagePredicate | None = None,
        priority: int = 0,
        name: str | None = None,
    ) -> Callable[[H], H]: ...
    @overload
    def route[H: AnyHandler](
        self,
        message_type: str | None = None,
        /,
        *,
        batch: None = None,
        when: Matcher | MessagePredicate | None = None,
        priority: int = 0,
        name: str | None = None,
    ) -> Callable[[H], H]: ...
    def route(
        self,
        message_type: Any = None,
        /,
        *,
        batch: Batch | None = None,
        when: Matcher | MessagePredicate | None = None,
        priority: int = 0,
        name: str | None = None,
    ) -> Any:
        """Registers a route on this consumer's router (see :meth:`fanferro.Router.route`)."""
        return self.router.route(message_type, batch=batch, when=when, priority=priority, name=name)

    def default[H: AnyHandler](self, handler: H) -> H:
        """Registers the fallback route (see :meth:`fanferro.Router.default`)."""
        return self.router.default(handler)

    # -- properties ------------------------------------------------------------------------

    @property
    def state(self) -> ConsumerState:
        """Lifecycle state."""
        return self._state

    @property
    def queue_name(self) -> str:
        """Name of the consumed queue."""
        return self.queue.name

    @property
    def envelopes(self) -> tuple[Envelope, ...]:
        """Envelopes tried when unwrapping, in order."""
        return self._envelopes or self._client.accept_envelopes or default_envelopes()

    @property
    def in_flight(self) -> int:
        """Handler calls running right now (that of a batch counts once)."""
        return self._active

    def stats(self) -> ConsumerStats:
        """Processing statistics: Python outcomes and the Rust engine's counters.

        ``consumer.stats().processed``, ``consumer.stats().engine.messages_acked``; ``as_dict()``
        gives the plain dictionary.
        """
        stats = self._stats
        return ConsumerStats(
            name=self.name,
            queue=self.queue.name,
            state=self._state,
            active=self._active,
            processed=stats.processed,
            failed=stats.failed,
            retried=stats.retried,
            discarded=stats.discarded,
            duplicates=stats.duplicates,
            unroutable=stats.unroutable,
            decode_failures=stats.decode_failures,
            handler_seconds=round(stats.handler_seconds, 6),
            engine=EngineStats._from_core(self._engine.stats() if self._engine is not None else None),
        )

    def health(self) -> ConsumerHealth:
        """Liveness and readiness: receive failures, the receive and dispatch gaps, the state.

        ``consumer.health().healthy()`` is the liveness verdict, ``ready()`` the readiness verdict
        and ``problems()`` and ``not_ready()`` say why not (see :class:`~fanferro.stats.ConsumerHealth`). Cheap:
        no AWS call; safe to call from another thread.
        """
        engine = self._engine
        # Not of an earlier run, while this one starts or could not.
        raw: Mapping[str, Any] = engine.receive_health() if engine is not None and self._engine_started else {}

        def failure(name: str) -> ReceiveFailure | None:
            error = raw.get(name)
            return ReceiveFailure._from_error(error, raw[f"{name}_at"]) if error is not None else None

        dispatched = self._dispatched
        in_flight = 0
        if engine is not None:
            in_flight = int(engine.stats().get("metrics", {}).get("in_flight", 0))
        return ConsumerHealth(
            name=self.name,
            queue=self.queue.name,
            state=self._state,
            paused=self._paused,
            last_receive_at=raw.get("last_receive_at"),
            receive_gap=float(raw.get("receive_gap", 0.0)),
            consecutive_receive_failures=int(raw.get("consecutive_failures", 0)),
            last_error=failure("last_error"),
            payload_failures=int(raw.get("payload_failures", 0)),
            payload_failing_since=raw.get("payload_failing_since"),
            last_payload_error=failure("last_payload_error"),
            sns_certificate_failures=int(raw.get("sns_certificate_failures", 0)),
            sns_certificate_failing_since=raw.get("sns_certificate_failing_since"),
            last_sns_certificate_error=failure("last_sns_certificate_error"),
            foreign_certificate_failures=int(raw.get("foreign_certificate_failures", 0)),
            foreign_certificate_failing_since=raw.get("foreign_certificate_failing_since"),
            last_foreign_certificate_error=failure("last_foreign_certificate_error"),
            dead_letter_failures=self._dead_letter_failures,
            dead_letter_failing_since=self._dead_letter_failing_since,
            last_dead_letter_error=self._last_dead_letter_error,
            last_dispatch_at=(
                datetime.datetime.fromtimestamp(dispatched[1], datetime.UTC) if dispatched is not None else None
            ),
            dispatch_gap=round(time.monotonic() - dispatched[0], 6) if dispatched is not None else None,
            active=self._active,
            in_flight=in_flight,
            failed=self._failure is not None,
        )

    def pause(self) -> None:
        """Stops receiving new messages until :meth:`resume` (in-flight messages continue).

        Long polls that are in flight go on, and each may still deliver up to ``batch_size`` messages.

        A consumer that is paused before it runs, or while it starts, starts without receiving.
        """
        self._paused = True
        if self._engine is not None:
            self._engine.pause()

    def resume(self) -> None:
        """Resumes receiving."""
        self._paused = False
        if self._engine is not None:
            self._engine.resume()

    # -- lifecycle -------------------------------------------------------------------------

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.stop()

    async def start(self) -> None:
        """Resolves the queue (and its subscriptions), starts receiving and dispatching."""
        self._begin_start()
        starting = self._starting = asyncio.get_running_loop().create_future()
        # Registered right away: closing the client meanwhile stops the consumer once it started.
        self._client._register_consumer(self)
        try:
            self._emit(EventKind.CONSUMER_STARTING, f"consumer {self.name} starting")
            await self._start()
        except BaseException as error:
            if isinstance(error, Exception):  # a cancelled start was asked to end
                self._failure = error
            self._state = "stopped"
            self._client._unregister_consumer(self)
            raise
        else:
            # Stops that nobody waits for began while it started: the later ones may hurry the first.
            for number, stop in enumerate(self._stops_when_started):
                self._hurry_stop(*stop) if number else self._begin_stop(*stop)
        finally:
            self._starting = None
            starting.set_result(None)

    def _begin_start(self) -> None:
        if self._state not in ("created", "stopped"):
            raise ConsumerStateError(f"consumer {self.name!r} is {self._state}")
        if not len(self.router):
            raise ConsumerStateError(f"consumer {self.name!r} has no routes; add a handler or routes")
        self._state = "starting"
        self._failure = None
        self._engine_started = False
        self._dead_letter_failures, self._dead_letter_failing_since = 0, None
        self._last_dead_letter_error = None
        self._dispatched = None
        self._stops_when_started = []
        # From now on, not from when it runs: request_stop() reaches a run that still starts.
        self._stop_event = asyncio.Event()
        self._force_stop = False

    async def _start_records(self) -> None:
        """Starts processing records that someone else received (see :mod:`fanferro.aws_lambda`).

        The engine runs no receive loops and no heartbeats; :meth:`_process_records` hands it
        each batch of records. The consumer is not registered with the client (closing the client
        does not stop it), and no dispatcher task runs.
        """
        self._begin_start()
        try:
            self._emit(EventKind.CONSUMER_STARTING, f"consumer {self.name} starting")
            await self._start(external=True)
        except BaseException:
            self._state = "stopped"
            raise

    async def _process_records(self, records: Sequence[Mapping[str, Any]], timeout: float | None) -> set[str]:
        """Processes records of an SQS event (see :meth:`_start_records`) like received messages.

        Returns the receipt handles of the records that left the queue (acked, discarded,
        dead-lettered, requeued): whoever received them deletes them. Handlers still running after
        ``timeout`` seconds fail with a :class:`~fanferro.errors.HandlerTimeoutError`, so that the
        retry policy spaces their retries out; what is not fetched by then goes back as one that
        cannot be fetched, and records whose handler did not start for another reason are released.
        """
        engine, loop = self._engine, asyncio.get_running_loop()
        # What an earlier invocation did not wait for any longer goes on, and must not take the time of this one.
        going_on = {*self._late, *(held for held in self._held if held.ending)}
        self._deadline = None if timeout is None else loop.time() + timeout
        self._batches_until = None if timeout is None else loop.time() + timeout / 2
        accepted = engine.accept_records(records, timeout)
        # Those that need nothing fetched are decoded together, and handled in the order of the event.
        await asyncio.wait([record for _group, record in accepted], timeout=_DECODED_TOGETHER)
        self._last_activity = time.monotonic()
        earlier = set(self._tasks)  # a batch handler of an invocation that was cut off, still ending
        in_orders = self._in_order(accepted)
        # The first one of each is on its way, which batches wait for: an eager task factory runs each task right here.
        self._waiting += len(in_orders)
        for in_order in in_orders:
            self._spawn(self._run_records(in_order))
        del accepted  # a delivery nothing else holds must be dropped when its task ends
        tasks = self._tasks - earlier
        if tasks:
            # The handlers' own deadline comes first; what is left then did not start, or ignores it.
            limit = None if self._deadline is None else self._deadline + _DEADLINE_GRACE - loop.time()
            _done, pending = await asyncio.wait(tasks, timeout=limit)
            if pending:
                self._emit(
                    EventKind.CONSUMER_ERROR,
                    f"consumer {self.name} cancelled {len(pending)} unfinished message tasks: the invocation's time "
                    "runs out; their messages are reported as failures",
                    in_flight=len(pending),
                )
                # Batches that wait for a slot, too: one may come free during the next invocation.
                pending |= self._slot_waiters
                for task in pending:
                    task.cancel()
                # Not for longer than the grace: a handler that is slow to end, or an SQS that is silent as messages go
                # back, must not take the time in which what was handled is reported.
                _done, slow = await asyncio.wait(pending, timeout=_DEADLINE_GRACE)
                self._leave_running(slow)
                self._tasks.difference_update(pending)
                self._count_anew()
                self._semaphore = asyncio.Semaphore(self.concurrency)
                self._close_batchers()
        settled = asyncio.ensure_future(engine.wait_settlements())
        left = None
        if self._deadline is not None:
            left = max(self._deadline + _DEADLINE_GRACE - loop.time(), _DEADLINE_GRACE / 2)
        _done, unsettled = await asyncio.wait([settled], timeout=left)
        if unsettled:  # SQS is silent: these come back, but what was handled must still be reported in time
            settled.cancel()
        else:
            settled.result()
        deleted = set(engine.take_deleted())
        late, held = self._late - going_on, self._held - going_on
        if late or held:  # what is not settled by now comes back, and the process may be frozen
            left = None
            if self._deadline is not None:
                left = max(self._deadline + _DEADLINE_GRACE - loop.time(), _DEADLINE_GRACE)
            await asyncio.wait([asyncio.ensure_future(self._end_held(held)), *late], timeout=left)
        return deleted

    def _in_order(
        self, records: list[tuple[str | None, Awaitable[Delivery | None]]]
    ) -> list[list[Awaitable[Delivery | None]]]:
        """The records that are processed one after another: those of a FIFO group; any other alone."""
        groups: dict[str, list[Awaitable[Delivery | None]]] = {}
        alone: list[list[Awaitable[Delivery | None]]] = []
        for group, record in records:
            if self._sequenced and group is not None:
                groups.setdefault(group, []).append(record)
            else:
                alone.append([record])
        return [*alone, *groups.values()]

    async def _run_records(self, records: list[Awaitable[Delivery | None]]) -> None:
        """Processes a record once it is decoded, or those of a FIFO group in order.

        The others do not wait for one whose payload is long in coming. Like :class:`_GroupSequencer`, it hands back the
        rest of a group behind a record that comes back.
        """
        counts = self._counts
        waiting = True
        delivery: Delivery | None = None
        try:
            while records:
                delivery = await records.pop(0)
                if delivery is None:
                    continue  # an SNS subscription confirmation
                self._note_received(1)
                counted, waiting = waiting, False
                outcome = await self._run(delivery, counted=counted)
                if outcome in ("acked", "discarded", "dead_lettered", "requeued"):  # gone from the queue
                    self._forget_handed_back(delivery)
                if _cancelled() or outcome not in ("acked", "discarded", "dead_lettered"):
                    later, records = records, []
                    await asyncio.gather(*map(self._hand_back, later))
        except asyncio.CancelledError:
            # The invocation's time is over. What had no slot yet would stay hidden for its visibility timeout.
            later = [record for record in records if isinstance(record, asyncio.Future) and record.done()]
            if delivery is not None and delivery.lease_status == "buffered":
                self._note_handed_back(delivery)
                await self._release_quietly(delivery)
            await asyncio.gather(*map(self._hand_back, later))
            raise
        except Exception as error:  # noqa: BLE001 - deliberate catch-all; the error is reported, never swallowed silently
            self._task_failed(error)
        finally:
            if waiting and counts is self._counts:
                self._waiting -= 1
                self._flush_if_idle()
            self._task_ended()

    def _note_received(self, count: int) -> None:
        self._received += count
        self._client._telemetry.record_consumed(self.queue.name, count)

    async def _hand_back(self, record: Awaitable[Delivery | None]) -> None:
        delivery = await record
        if delivery is not None:
            self._note_received(1)
            self._note_handed_back(delivery)
            await self._release_quietly(delivery)

    async def _start(self, *, external: bool = False) -> None:
        client = self._client
        info = await self.queue.resolve()
        await client._provision_subscriptions_for(self.queue)
        self._dead_letter_name, self._dead_letter_url = await self._resolve_dead_letter_queue(info)
        visibility = self.visibility_timeout if self.visibility_timeout is not None else info.visibility_timeout or 30
        self._fit_batches()
        heartbeat: dict[str, Any]
        if self.heartbeat is False or external:
            heartbeat = {"enabled": False}
        elif isinstance(self.heartbeat, Heartbeat):
            heartbeat = self.heartbeat.to_core()
        else:
            heartbeat = {"enabled": True}
        config = {
            "queue_url": info.url,
            "queue_name": self.queue.name,
            "queue_arn": info.arn,
            "fifo": info.fifo,
            "max_in_flight": self.concurrency + self.prefetch,
            "batch_size": self.batch_size,
            "min_receive_batch": self.min_receive_batch,
            "receive_batch_wait": float(self.receive_batch_wait),
            "wait_time": float(self.wait_time),
            "pollers": self.pollers,
            "max_pollers": self.max_pollers,
            "extra_poller_slots": self._extra_poller_slots,
            "rate_limit": (
                {"per_second": self.rate_limit.per_second, "burst": self.rate_limit.burst} if self.rate_limit else None
            ),
            "visibility_timeout": float(visibility),
            "heartbeat": heartbeat,
            "settle": {"linger": float(self.settle_linger)},
            "dead_letter_queue_url": self._dead_letter_url,
            "dead_letter_queue_name": self._dead_letter_name,
            # It may be of the other type (DeadLetterPolicy(queue=...)): FIFO needs a group id.
            "dead_letter_fifo": self._dead_letter_url.endswith(".fifo") if self._dead_letter_url else None,
            "sns_unwrap": "auto" if self.sns_unwrap else "never",
            "auto_confirm_subscriptions": self.auto_confirm_subscriptions,
            "subscribed_topics": self._subscribed_topics(),
            "verify_md5": client.verify_md5,
            "external": external,
        }
        self._check_configuration(info)
        self._sequenced = self.ordering == "fifo" or (self.ordering == "auto" and self._fifo)
        self._unwrap_with = self.envelopes
        self._envelope_names = tuple(envelope.name for envelope in self._unwrap_with)
        core = await client._core()
        # Built-in envelopes are unwrapped by the engine while it decodes messages (off the event
        # loop); custom ones here, for each message.
        builtin = [envelope for envelope in self._unwrap_with if isinstance(envelope, _BUILTIN_ENVELOPES)]
        self._received = 0
        self._engine = core.consumer(config, builtin if len(builtin) == len(self._unwrap_with) else None)
        self._engine_started = True
        if self._paused and not external:
            self._engine.pause()
        self._semaphore = asyncio.Semaphore(self.concurrency)
        self._stopping = False
        self._closes_at = None
        self._forget_finished_tasks()
        self._leave_running(self._tasks)  # handlers that an earlier stop could not end: no stop of this run waits
        self._tasks = set()
        self._count_anew()
        # A group task cancelled before it ran (stopping) left its group behind in the last one.
        self._sequencer = _GroupSequencer(self)
        self._close_batchers()
        self._external = external
        self._batch_context = contextvars.copy_context()
        if external:
            self._engine.start()
            self._last_activity = time.monotonic()
            self._state = "running"
            return
        client._acquire_pump()
        try:
            self._engine.start()
        except BaseException:
            client._release_pump()
            raise
        self._last_activity = time.monotonic()
        self._state = "running"
        self._dispatcher = _begun_task(self._dispatch_loop(), f"fanferro-{self.name}")

    def _fit_batches(self) -> None:
        """Makes room in flight (``concurrency + prefetch``) for the largest batch of the batch routes.

        Raises:
            ConfigurationError: If an explicit ``prefetch`` leaves no room for it.
        """
        largest = max((route.batch.max_size for route in self.router.routes if route.batch is not None), default=0)
        if self._default_prefetch is not None:
            # At least one full batch ahead of the handlers, like a receive batch otherwise.
            self.prefetch = max(self._default_prefetch, largest)
        elif largest > self.concurrency + self.prefetch:
            raise ConfigurationError(
                f"a batch route of consumer {self.name!r} collects up to {largest} messages, but at most "
                f"concurrency + prefetch = {self.concurrency + self.prefetch} are in flight: raise prefetch to at "
                f"least {largest - self.concurrency}, or leave it unset, or lower Batch.max_size"
            )

    def _subscribed_topics(self) -> list[str]:
        """The ARNs of the topics the client subscribes the queue to (those already resolved, or declared by ARN)."""
        topics: list[str] = []
        for subscription in self._client._subscriptions:
            if subscription.queue is self.queue:
                with contextlib.suppress(ResourceUnavailableError):
                    topics.append(subscription.topic.arn)
        return topics

    def _check_configuration(self, info: Any) -> None:
        redrive = info.redrive_policy
        max_attempts = self.retry_policy.max_attempts
        redrive_count = 0
        if redrive:
            with contextlib.suppress(TypeError, ValueError):
                redrive_count = int(redrive.get("maxReceiveCount", 0))
        self._receives_end_first = redrive_count > 0 and (max_attempts is None or redrive_count < max_attempts)
        if max_attempts is not None:
            if redrive_count and self.retry_policy.strategy == "visibility" and max_attempts > redrive_count:
                self._emit(
                    EventKind.CONFIG_WARNING,
                    f"RetryPolicy.max_attempts ({max_attempts}) exceeds the queue's maxReceiveCount ({redrive_count}); "
                    "SQS will move messages to the dead-letter queue before fanferro's retries are exhausted",
                )
            elif redrive_count and info.fifo and redrive_count < 2 * max_attempts:
                self._emit(
                    EventKind.CONFIG_WARNING,
                    f"the FIFO queue's maxReceiveCount ({redrive_count}) is below twice RetryPolicy.max_attempts "
                    f"({max_attempts}): SQS also counts the receives of messages handed back while an earlier message "
                    "of their group is retried, and moves them to the dead-letter queue unprocessed; set "
                    f"DeadLetterQueue(max_receive_count=...) to at least {2 * max_attempts}, more where several "
                    "messages of a group may fail in a row (unset, FIFO queues get 20)",
                )
        if not self._dead_letter_url and "dead_letter" in (
            self.dead_letter_policy.on_exhausted,
            self.dead_letter_policy.on_decode_error,
            self.dead_letter_policy.on_unroutable,
        ):
            self._emit(
                EventKind.CONFIG_WARNING,
                f"no dead-letter queue is configured for {self.queue.name}; messages that should be dead-lettered "
                f"will be handled with on_missing_queue={self.dead_letter_policy.on_missing_queue!r}",
            )
        if self.retry_policy.strategy == "requeue" and info.fifo:
            self._emit(
                EventKind.CONFIG_WARNING,
                "RetryPolicy(strategy='requeue') on a FIFO queue sends a failed message behind the rest of its "
                "message group, which then loses its order; strategy='visibility' keeps the group waiting instead",
            )
        visibility = self.visibility_timeout if self.visibility_timeout is not None else info.visibility_timeout
        if self.heartbeat is False and self.handler_timeout and visibility and self.handler_timeout > visibility:
            self._emit(
                EventKind.CONFIG_WARNING,
                "handler_timeout exceeds the visibility timeout while heartbeats are disabled; "
                "messages may be redelivered while still being processed",
            )

    async def _resolve_dead_letter_queue(self, info: Any) -> tuple[str | None, str | None]:
        """The name of the dead-letter queue, as the application calls it, and its URL."""
        client = self._client
        queue = self.queue.dead_letter_queue
        if self.dead_letter_policy.queue is not None:
            queue = client.queue(self.dead_letter_policy.queue)
        redrive = info.redrive_policy
        target = redrive.get("deadLetterTargetArn") if redrive else None
        if queue is not None:
            found = await queue.resolve()
            if target == found.arn:
                self._check_redrive_target(info, found.arn, found.attributes)
            elif self.queue.provisioning.lookup:  # what is left to SQS goes to another queue than what is forwarded
                with contextlib.suppress(FanferroError):  # one it needs not read
                    await self._look_up_redrive_target(info, target)
            return found.name, found.url  # another name than declared if a fallback took its place
        resource = await self._look_up_redrive_target(info, target)
        if resource is None:
            return None, None
        url = resource["url"]
        declared = (queue.name for queue in client._queues.values() if queue._url == url)
        return next(declared, resource["arn"].rpartition(":")[2]), url

    async def _look_up_redrive_target(self, info: Any, target: object) -> dict[str, Any] | None:
        """The queue that the ``RedrivePolicy`` names, if it exists; warns when it is closed to the consumer's."""
        if not isinstance(target, str) or target.count(":") < 5:
            return None
        parts = target.split(":")
        core = await self._client._core()
        report = await core.ensure_queue(
            {"name": parts[5], "owner_account_id": parts[4], "policy": {"lookup": True, "verify": False}}
        )
        resource: dict[str, Any] | None = report.get("resource")
        if resource:
            self._check_redrive_target(info, target, resource["attributes"])
        return resource or None

    def _check_redrive_target(self, info: Any, arn: str, attributes: Mapping[str, str]) -> None:
        """Warns when SQS does not move the queue's messages to ``arn``, which its ``RedrivePolicy`` names."""
        allow = attributes.get("RedriveAllowPolicy")
        if not allow or allows_source(allow, info.arn):
            return
        name = arn.rpartition(":")[2]
        self._emit(
            EventKind.CONFIG_WARNING,
            f"the redrive_allow_policy of {name} does not allow {self.queue.name}, so SQS moves none of its messages "
            "there: one that is left to SQS comes back until it expires, however often it was received (the consumer "
            f"still forwards what it dead-letters itself); add {info.arn} to the sourceQueueArns of {name} (byQueue, "
            "at most 10), or set it to allowAll",
        )

    def request_stop(self) -> None:
        """Asks :meth:`run` to stop (safe to call from signal handlers).

        It reaches every :meth:`run` from its call on, also one that still starts the consumer (it stops it
        once it started) or whose task has not begun yet (it starts nothing), and :meth:`run_until_idle`. A
        consumer that :meth:`start`, ``async with`` or ``client.run()`` started goes on until :meth:`stop` (or
        ``client.stop()``), and one that ``client.run()`` has not come to is still started.

        A second request skips the drain: a stop in progress stops waiting for handlers (they are
        cancelled) and aborts the long poll in flight.
        """
        self._stop_pending_runs()
        if self._stop_event is not None:
            if self._stop_event.is_set():
                self._force_stop = True
                self._hurry_stop(0, True)
            self._stop_event.set()

    def _stop_pending_runs(self) -> None:
        """Keeps the calls of :meth:`run` whose tasks have not begun from starting the consumer."""
        for run in list(self._pending_runs):
            run.stopped = True

    @inspect.markcoroutinefunction
    def run(self, *, install_signal_handlers: bool = True) -> Coroutine[Any, Any, None]:
        """Starts the consumer and processes messages until stopped, then shuts down gracefully.

        Stops on :meth:`request_stop`, :meth:`stop` or SIGINT/SIGTERM (a second signal skips the
        drain). With ``max_receive_failures``, a consumer whose receives keep failing with an error
        that is not retryable stops by itself and ``run()`` raises that error (a
        :class:`~fanferro.errors.ResourceNotFoundError` for a deleted queue,
        :class:`~fanferro.errors.AccessDeniedError`...), so that the process ends and is restarted.

        :meth:`request_stop`, :meth:`stop` and ``client.close()`` reach it from this call on, also before its
        task has begun: it then starts nothing.
        """
        # Not an async function: that would run no code before its task begins, and miss a stop until then.
        run = PendingRun()
        self._pending_runs.add(run)
        self._client._pending_runs.add(run)
        return self._run_until_stopped(run, install_signal_handlers)

    async def _run_until_stopped(self, run: PendingRun, install_signal_handlers: bool) -> None:
        self._pending_runs.discard(run)
        if run.stopped:
            return
        await self.start()
        remove_signal_handler = self._client._on_signals(self.request_stop) if install_signal_handlers else None
        try:
            assert self._stop_event is not None
            await self._stop_event.wait()
        finally:
            # The handlers stay installed while the consumer drains: a second signal cuts it short.
            try:
                await self._stop_as_requested()
            finally:
                if remove_signal_handler is not None:
                    remove_signal_handler()
        if self._failure is not None:
            raise self._failure

    _run_until_stopped.__qualname__ = "Consumer.run"  # in the repr of its task and the warning when nobody awaits it

    async def run_until_idle(
        self, *, idle_for: Duration = 0.3, timeout: Duration = 30.0, pending: bool = False
    ) -> None:
        """Processes messages until nothing has happened for ``idle_for`` seconds, then stops.

        Intended for tests and batch jobs. The queue is idle when it has no visible messages left;
        with ``pending=True`` it must also have none in flight or delayed, so that messages waiting
        for a retry (their visibility timeout) or sent with a delay are processed before this
        returns. Messages another consumer holds count as in flight too.

        On a FIFO queue, the messages of a group behind one that waits for its retry stay visible, so the
        queue is not idle: this waits for the retry and then for them, with or without ``pending``. Give a
        ``timeout`` longer than the backoffs of a group's retries together.

        A stop meanwhile (a handler's ``consumer.stop()``, :meth:`request_stop`, ``client.close()``) ends it like
        :meth:`run`, whatever the queue still holds.

        Args:
            idle_for: How long nothing must have happened (seconds or a ``timedelta``).
            timeout: How long to wait at most (seconds or a ``timedelta``).
            pending: Also wait for in-flight and delayed messages (SQS's approximate counts, which
                real SQS updates with a delay; exact on the in-memory broker).

        Raises:
            TimeoutError: If the queue does not go idle within ``timeout`` (the consumer is stopped
                either way).
        """
        idle_for = seconds(idle_for, "idle_for")
        timeout = seconds(timeout, "timeout")
        if self._state != "running":
            await self.start()
        elif self._stop_event is not None and self._stop_event.is_set():
            # A request before this call was nothing to a consumer that start() started.
            self._stop_event, self._force_stop = asyncio.Event(), False
        deadline = time.monotonic() + timeout
        stop_event = self._stop_event
        assert stop_event is not None
        try:
            while not stop_event.is_set():
                now = time.monotonic()
                self._forget_finished_tasks()
                engine_in_flight = self._engine_in_flight()
                idle = not self._tasks and engine_in_flight == 0
                if idle and now - self._last_activity >= idle_for:
                    # Locally idle: make sure the queue has nothing visible (or pending) left either.
                    last = self._last_activity
                    counts = await self.queue.approximate_count()
                    if (counts.total if pending else counts.visible) == 0:
                        if counts.in_flight:  # perhaps received by this consumer just now
                            await asyncio.sleep(_ANSWER_ON_ITS_WAY)
                        # What was received since the look above is not visible to SQS any more.
                        if not self._tasks and self._engine_in_flight() == 0 and self._last_activity == last:
                            break
                    self._last_activity = time.monotonic()
                if now >= deadline and not stop_event.is_set():
                    busy = await self._still_busy(len(self._tasks), engine_in_flight, pending)
                    raise TimeoutError(f"consumer {self.name!r} did not become idle within {timeout} seconds: {busy}")
                if not idle:
                    self._last_activity = now
                await asyncio.sleep(min(0.05, idle_for / 4))
        finally:
            await self._stop_as_requested()
        if self._failure is not None:
            raise self._failure

    def _engine_in_flight(self) -> int:
        """Messages that the engine holds, dispatched to a handler or not."""
        return 0 if self._engine is None else int(self._engine.stats().get("metrics", {}).get("in_flight", 0))

    async def _stop_as_requested(self) -> None:
        """Stops the consumer, without a drain when :meth:`request_stop` was called twice."""
        if self._force_stop:
            await self._stop_for_run(0, True)
        else:
            await self._stop_for_run()

    async def _still_busy(self, handlers: int, in_flight: int, pending: bool) -> str:
        """What kept :meth:`run_until_idle` from returning, for its timeout error."""
        if handlers or in_flight:
            return f"{handlers} handler call(s) running, {in_flight} message(s) in flight in the consumer"
        try:
            counts = await self.queue.approximate_count()
        except Exception as error:  # noqa: BLE001 - only describes the timeout
            return f"the queue's counts could not be read ({type(error).__name__})"
        busy = f"the queue holds {counts.visible} visible message(s)"
        if self.queue.fifo and counts.visible and counts.in_flight:
            busy += (
                " (which may wait behind one of their message group that is in flight: due for a retry, or held by"
                " another consumer; if so, give a longer timeout=)"
            )
        if pending:
            busy += (
                f", {counts.in_flight} in flight and {counts.delayed} delayed (waiting for a retry's backoff,"
                " an idempotency postponement's retry_delay or a send's delay; pending=True waits for them)"
            )
        return busy

    async def stop(
        self, *, drain_timeout: Duration | EllipsisType | None = ..., abort_receives: bool | None = None
    ) -> None:
        """Gracefully stops the consumer (see :class:`~fanferro.ShutdownPolicy`).

        A consumer that is starting is stopped as soon as its start completed. A :meth:`run` whose task
        has not begun yet starts nothing, and a :meth:`Client.run` that has not come to this consumer yet starts
        the others only. While a stop is in
        progress, ``stop()`` waits for it; a shorter ``drain_timeout`` or ``abort_receives=True``
        then cuts it short (``drain_timeout=0`` stops waiting for handlers at once). Called by one
        of the consumer's handlers, it begins the stop and returns at once: the stop waits for that
        handler too (like :meth:`request_stop`).

        Args:
            drain_timeout: Overrides the policy's drain timeout (seconds or a ``timedelta``; ``None``
                waits forever).
            abort_receives: Overrides the policy's ``abort_receives``.
        """
        if not isinstance(drain_timeout, EllipsisType):
            drain_timeout = optional_seconds(drain_timeout, "drain_timeout")
        self._client._keep_from_starting(self)
        await self._stop_for_run(drain_timeout, abort_receives)

    async def _stop_for_run(
        self, drain_timeout: float | EllipsisType | None = ..., abort_receives: bool | None = None
    ) -> None:
        """:meth:`stop`, called by what ran the consumer: a :meth:`Client.run` called since may start it again."""
        self._stop_pending_runs()
        if self._state == "starting" and self._starting is not None:
            self._stops_waiting += 1
            try:
                await asyncio.shield(self._starting)
            except asyncio.CancelledError:
                self._begin_stop_now(drain_timeout, abort_receives)  # like a stop in progress, which goes on too
                raise
            finally:
                self._stops_waiting -= 1
        if self._state == "running":
            self._begin_stop(drain_timeout, abort_receives)
        elif self._state == "stopping":
            self._hurry_stop(drain_timeout, abort_receives)
        else:
            return
        assert self._stopped is not None
        if self._within_handler():
            return  # the stop waits for this handler: waiting for the stop here would never end
        # Shielded: a cancelled caller must not interrupt the shutdown (it releases messages).
        await asyncio.shield(self._stopped)

    def _begin_stop_now(
        self, drain_timeout: float | EllipsisType | None = ..., abort_receives: bool | None = None
    ) -> None:
        """Begins a stop without waiting for it (see :meth:`stop`).

        A consumer that is starting begins its stop once it started.
        """
        if self._state == "running":
            self._begin_stop(drain_timeout, abort_receives)
        elif self._state == "starting":
            self._stops_when_started.append((drain_timeout, abort_receives))

    def _asked_to_stop(self) -> bool:
        """Whether a stop was requested or is in progress."""
        if self._stops_waiting:  # also right after the start, before stop() goes on
            return True
        if self._state == "starting" and self._stops_when_started:
            return True
        return self._state == "stopping" or (
            self._state in ("starting", "running") and self._stop_event is not None and self._stop_event.is_set()
        )

    def _within_handler(self) -> bool:
        """Whether the running task is one of the consumer's message or batch tasks."""
        task = asyncio.current_task()
        return task is not None and task in self._tasks

    def _begin_stop(self, drain_timeout: float | EllipsisType | None, abort_receives: bool | None) -> None:
        """Moves to ``stopping`` at once (later requests see it) and runs the shutdown as a task."""
        self._note_stop(drain_timeout, abort_receives)
        self._stop_task = _begun_task(self._stop(), f"fanferro-{self.name}-stop")

    def _note_stop(self, drain_timeout: float | EllipsisType | None, abort_receives: bool | None) -> None:
        policy = self.shutdown_policy
        timeout = policy.drain_timeout if isinstance(drain_timeout, EllipsisType) else drain_timeout
        self._drain_deadline = None if timeout is None else time.monotonic() + timeout
        self._hurry = asyncio.Event()
        self._received_last = False
        self._aborting = policy.abort_receives if abort_receives is None else abort_receives
        self._abort_receiving = None
        self._abandoned = False
        self._state = "stopping"
        self._stopping = True
        if self._stop_event is not None:
            self._stop_event.set()
        self._stopped = asyncio.get_running_loop().create_future()

    def _hurry_stop(self, drain_timeout: float | EllipsisType | None, abort_receives: bool | None) -> None:
        """Applies a later stop request to the stop in progress: an earlier deadline, an aborted poll."""
        if self._state != "stopping":
            return
        if isinstance(drain_timeout, float | int):
            deadline = time.monotonic() + drain_timeout
            if self._drain_deadline is None or deadline < self._drain_deadline:
                self._drain_deadline = deadline
                if self._hurry is not None:
                    self._hurry.set()
        if abort_receives and not self._aborting and self._engine is not None:
            self._aborting = True
            self._abort_receiving = asyncio.ensure_future(self._engine.stop_receiving(True))

    async def _stop(self) -> None:
        """Runs the shutdown and tells those who wait for it, however it ends (see :meth:`_shut_down`)."""
        stopped = self._stopped
        assert stopped is not None
        error: Exception | None = None
        try:
            await self._shut_down()
        except Exception as failure:  # noqa: BLE001 - raised by the stop() calls that wait for it
            error = failure
        finally:
            self._client._unregister_consumer(self)
            self._client._release_pump()
            self._state = "stopped"
            # Not the task itself: one that was cancelled would cancel whoever waits for the stop.
            if error is None:
                stopped.set_result(None)
            else:
                stopped.set_exception(error)

    async def _shut_down(self) -> None:
        policy = self.shutdown_policy
        self._emit(EventKind.CONSUMER_STOPPING, f"consumer {self.name} stopping", in_flight=self._active)
        engine = self._engine
        if not policy.release_unfinished:
            # Also the messages of cancelled tasks and of FIFO groups that never reached a handler.
            engine.leave_unsettled()
        # The batches being collected never reached a handler: like prefetched messages.
        for batcher in self._batchers.values():
            if policy.release_prefetched:
                batcher.release_all()
            else:
                batcher.flush()
        stop_receiving = asyncio.ensure_future(engine.stop_receiving(self._aborting))
        stop_receiving.add_done_callback(self._receiving_ended)
        releases: list[asyncio.Future[Any]] = []
        try:
            await self._finish_work(stop_receiving, releases)
        except asyncio.CancelledError:
            # The event loop ends, or the application cancels every task: the handlers' too, those not cancelled yet
            # are now. What is left takes no time, and leaves nothing leased while the process lives.
            for task in self._tasks:
                if not task.cancelling():
                    task.cancel()
            self._aborting = True
            self._abort_receiving = asyncio.ensure_future(engine.stop_receiving(True))
            raise
        finally:
            self._close_batchers()
            if policy.release_prefetched:
                # Those of groups whose handler was cancelled, or still runs: with release_unfinished=False the engine
                # leaves them.
                for delivery in self._sequencer.take():
                    self._note_handed_back(delivery)
                    releases.append(_begun_task(self._release_quietly(delivery), f"fanferro-{self.name}-release"))
            # To the end also when this is cancelled meanwhile, as when every task is: what the engine still sends
            # would be lost with the process, and hide its messages until their visibility timeouts ran out. It
            # gives up what gets no answer after about 10 s. (Futures of the engine's, which nobody else cancels.)
            cancelled = await _outlast(stop_receiving)
            if self._abort_receiving is not None:
                cancelled = await _outlast(self._abort_receiving) or cancelled
            self._closes_at = time.monotonic() + _CLOSES_WITHIN
            closing = asyncio.ensure_future(engine.close(policy.release_unfinished))
            held = _begun_task(self._end_held(), f"fanferro-{self.name}-unsettled")
            cancelled = await _outlast(closing) or cancelled
            cancelled = await _outlast(held) or cancelled
            for release in releases:
                cancelled = await _outlast(release) or cancelled
            self._closes_at = None  # nothing waits for a message that is settled from now on
            closing.result()
            # And those that never came here: confirmations of SNS, and those whose payload was still being downloaded.
            if (received := engine.stats()["metrics"].get("messages_received", 0)) > self._received:
                self._note_received(received - self._received)
            if cancelled is not None:
                raise cancelled

    async def _ask_late(
        self, message: Message[Any], ask: Callable[[float], Coroutine[Any, Any, None]], limit: float, failure: str
    ) -> None:
        """Has a middleware ``ask`` with ``limit`` seconds to go, then lets the message go on without the answer.

        What becomes of the message must not wait longer, but the invocation can: :meth:`_process_records` waits for the
        answer last, and an error is reported as ``failure`` then.
        """
        asked = _begun_task(ask(_DEADLINE_GRACE), f"fanferro-{self.name}-late")
        try:
            await asyncio.wait([asked], timeout=limit)
        except asyncio.CancelledError:
            asked.cancel()
            raise
        if asked.done():
            asked.result()
            return

        async def end() -> None:
            try:
                await asked
            except Exception as error:  # noqa: BLE001 - reported: it changes nothing about the message
                _report_error(message, failure, error)

        late = _begun_task(end(), f"fanferro-{self.name}-late-end")
        self._late.add(late)
        late.add_done_callback(self._late.discard)

    async def _end_held(self, held_now: Iterable[_Held] | None = None) -> None:
        """Ends what middleware holds for unsettled messages, which come back, and waits for those being settled."""
        # Not those of a next invocation, which this one may outlast.
        known = list(self._held if held_now is None else held_now)
        while left := [held for held in known if held in self._held]:  # again: some may be settled meanwhile
            ends: list[asyncio.Future[None]] = [
                _begun_task(held.end(), f"fanferro-{self.name}-came-back") if held.settled is None else held.settled
                for held in left
            ]
            for end in ends:
                await _outlast(end)  # to the end, also when every task is cancelled

    async def _finish_work(self, stop_receiving: asyncio.Future[None], releases: list[asyncio.Future[Any]]) -> None:
        """Waits for the handlers within the drain deadline, and hands back or cancels what is left."""
        policy = self.shutdown_policy
        engine = self._engine
        await self._dispatcher_ended()
        if policy.release_prefetched:
            self._release_waiting_messages()
        # Handlers keep running while a final long poll completes.
        await self._drain()
        await self._wait_for_receiving(stop_receiving)
        buffered = engine.drain_buffered()
        if buffered:
            self._note_received(len(buffered))
        deadline = self._drain_deadline
        if not policy.release_prefetched and (deadline is None or time.monotonic() < deadline):
            for delivery in buffered:
                self._schedule(delivery)
        elif policy.release_prefetched or policy.release_unfinished:
            # Past the drain deadline their tasks would be cancelled before they ran.
            # They are waited for last: handlers that still run get all their time.
            releases.extend(asyncio.ensure_future(self._release_quietly(delivery)) for delivery in buffered)
            await asyncio.sleep(0)
        # Otherwise they are left to time out, like unfinished messages (engine.leave_unsettled()).
        await self._drain()
        if not self._tasks:
            return
        for task in list(self._tasks):
            if not (self._abandoned and task.cancelling()):  # a second time would cut its cleaning up short
                task.cancel()
        await asyncio.wait(list(self._tasks), timeout=policy.cancel_timeout)
        self._forget_finished_tasks()
        if self._tasks:
            # Their messages are released (or left) by the caller while their handlers still run.
            self._emit(
                EventKind.CONSUMER_ERROR,
                f"consumer {self.name} stopped with {len(self._tasks)} message tasks still running "
                f"{policy.cancel_timeout} seconds after they were cancelled (a handler that catches "
                "CancelledError, or blocks the event loop?); their messages are handed back unfinished, "
                "and the event loop waits for those tasks when it closes",
                in_flight=len(self._tasks),
            )

    async def _dispatcher_ended(self) -> None:
        """Waits for the dispatcher, which exits on its own: ``next_batch`` returns as soon as receiving stops."""
        dispatcher = self._dispatcher
        if dispatcher is None or dispatcher is asyncio.current_task():
            return
        _done, pending = await asyncio.wait([dispatcher], timeout=5.0)
        if pending:
            dispatcher.cancel()
            await asyncio.wait([dispatcher])
        if not dispatcher.cancelled() and (error := dispatcher.exception()) is not None:
            self._emit(EventKind.CONSUMER_ERROR, f"the dispatcher of consumer {self.name} failed", exception=error)

    async def _wait_for_receiving(self, stop_receiving: asyncio.Future[None]) -> None:
        """Waits for receiving to stop; past the drain deadline, aborts it.

        A stop that does not abort receiving waits for a final long poll and for the payload
        downloads of received messages, which can take minutes (#188): the drain deadline bounds
        that too, and the messages still being decoded are released.
        """
        hurry = self._hurry
        while not self._aborting and not stop_receiving.done():
            # A later stop request may bring an earlier deadline (`_hurry_stop` sets `hurry`).
            deadline = self._drain_deadline
            if deadline is not None and time.monotonic() >= deadline:
                if self._engine is not None:
                    self._aborting = True
                    self._abort_receiving = asyncio.ensure_future(self._engine.stop_receiving(True))
                break
            waiters: set[asyncio.Future[Any]] = {stop_receiving}
            hurried = asyncio.ensure_future(hurry.wait()) if hurry is not None else None
            if hurried is not None:
                waiters.add(hurried)
            try:
                await asyncio.wait(
                    waiters,
                    timeout=None if deadline is None else deadline - time.monotonic(),
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                if hurried is not None:
                    hurried.cancel()
            if hurry is not None:
                hurry.clear()
        await stop_receiving

    def _receiving_ended(self, _receiving: object) -> None:
        self._received_last = True
        self._begin_grace_if_idle()

    def _begin_grace_if_idle(self) -> None:
        """Lets settlements take their last seconds once a stop has no handler to wait for, and no message to come.

        Nor middleware of a batch route's message, which may still decide what becomes of it after the batch.
        """
        if (
            self._received_last
            and not self._active
            and not self._batched
            and self.shutdown_policy.release_prefetched
            and self._engine is not None
        ):
            self._engine.begin_grace()

    def _release_waiting_messages(self) -> None:
        """Releases the prefetched messages that wait for a handler slot (stopping: they never start)."""
        for task in list(self._slot_waiters):
            self._releasing.add(task)
            task.cancel()

    async def _drain(self) -> None:
        """Waits for the message tasks until they end or the drain deadline passes."""
        if not self._tasks:
            return
        started = reported = time.monotonic()
        interval = self.shutdown_policy.progress_interval
        hurry = self._hurry
        while self._tasks:
            now = time.monotonic()
            deadline = self._drain_deadline
            if deadline is not None and now >= deadline:
                return
            wait = interval - (now - reported) if deadline is None else min(interval - (now - reported), deadline - now)
            waiters: set[asyncio.Future[Any]] = set(self._tasks)
            hurried = asyncio.ensure_future(hurry.wait()) if hurry is not None else None
            if hurried is not None:
                waiters.add(hurried)
            try:
                done, _pending = await asyncio.wait(waiters, timeout=max(wait, 0), return_when=asyncio.FIRST_COMPLETED)
            finally:
                if hurried is not None:
                    hurried.cancel()
            if hurry is not None:
                hurry.clear()
            self._tasks.difference_update(done)  # also tasks cancelled before they started
            now = time.monotonic()
            if self._tasks and now - reported >= interval:
                reported = now
                self._emit(
                    EventKind.CONSUMER_DRAINING,
                    f"waiting for {len(self._tasks)} in-flight messages",
                    in_flight=len(self._tasks),
                    waited=round(now - started, 3),
                )

    # -- dispatching -----------------------------------------------------------------------

    async def _dispatch_loop(self) -> None:
        try:
            await self._dispatch_deliveries()
        except asyncio.CancelledError:
            if not self._stopping:
                # Cancelled while nothing stops the consumer: its event loop is ending
                # (asyncio.run cancels every task left), or the application cancels every task to
                # shut down. Without this, the engine would go on receiving and extending leases
                # for as long as the process lives.
                await self._abandon()
            raise

    async def _abandon(self) -> None:
        """Stops a consumer whose event loop ends while it runs, or whose application cancelled every task.

        In this task: a new one would not run any more when the loop ends. Nothing is drained.
        """
        self._note_stop(0, True)
        self._abandoned = True
        await self._stop()

    async def _dispatch_deliveries(self) -> None:
        engine = self._engine
        while not self._stopping:
            self._dispatched = (time.monotonic(), time.time())
            if self.max_receive_failures is not None and self._stop_after_receive_failures(engine):
                return
            try:
                deliveries = await engine.next_batch(self.concurrency + self.prefetch, _DELIVERY_WAIT)
            except asyncio.CancelledError:
                raise
            except Exception as error:  # noqa: BLE001 - deliberate catch-all; the error is reported, never swallowed silently
                self._emit(
                    EventKind.CONSUMER_ERROR, f"consumer {self.name} failed to fetch deliveries", exception=error
                )
                await asyncio.sleep(1.0)
                continue
            if not deliveries:
                continue
            self._last_activity = time.monotonic()
            self._note_received(len(deliveries))
            self._schedule_all(deliveries)
            # Not kept across the next wait for deliveries: a delivery nothing else holds must be
            # dropped (released) when its task ends.
            del deliveries

    def _stop_after_receive_failures(self, engine: Any) -> bool:
        """Stops the consumer after ``max_receive_failures`` failed receives in a row.

        Only when the last one failed with an error that is not retryable; ``True`` if it stopped.
        """
        assert self.max_receive_failures is not None
        health = engine.receive_health()
        failures = int(health["consecutive_failures"])
        error = health["last_error"]
        if failures < self.max_receive_failures or error is None or getattr(error, "retryable", True):
            return False
        self._failure = error
        self._emit(
            EventKind.CONSUMER_ERROR,
            f"consumer {self.name} stops: {failures} receives in a row failed with an error that is not retryable",
            exception=error,
            consecutive_failures=failures,
        )
        self._begin_stop(..., None)
        self._client._consumer_failed(self)
        return True

    def _schedule_all(self, deliveries: list[Delivery]) -> None:
        for delivery in deliveries:
            self._schedule(delivery)

    def _schedule(self, delivery: Delivery) -> None:
        if self._sequenced and (group := delivery.group_id) is not None:
            self._sequencer.submit(group, delivery)
        else:
            self._waiting += 1
            self._spawn(self._run(delivery, counted=True, task=True))

    def _spawn(self, coroutine: Any) -> None:
        """Runs ``coroutine`` as a task (it calls :meth:`_task_ended` when it ends: no done callback).

        With an eager task factory the task has begun, and maybe ended, before this knows it: one that calls a handler
        begins with :meth:`_task_began` (see :meth:`_within_handler`).
        """
        self._note_task(asyncio.get_running_loop().create_task(coroutine))

    def _note_task(self, task: asyncio.Task[Any]) -> None:
        if not task.done():
            self._tasks.add(task)

    def _task_began(self) -> None:
        """Notes the running task (called by the task itself, at its very beginning)."""
        self._tasks.add(asyncio.current_task())  # type: ignore[arg-type]

    def _task_ended(self) -> None:
        """Forgets the running task (called by the task itself, at its very end)."""
        self._tasks.discard(asyncio.current_task())  # type: ignore[arg-type]
        self._last_activity = time.monotonic()
        if self._state == "stopped":
            # A handler outlived the stop: with the client closed too, nothing else fetches what the engine reports.
            self._client._drain_core_events()

    def _forget_finished_tasks(self) -> None:
        """Forgets tasks that ended without :meth:`_task_ended` (cancelled before they ever ran)."""
        self._tasks.difference_update([task for task in self._tasks if task.done()])

    def _leave_running(self, tasks: Iterable[asyncio.Task[Any]]) -> None:
        """Keeps cancelled tasks that have not ended until they do; nothing waits for them any more."""
        for task in tasks:
            self._left_running.add(task)
            task.add_done_callback(self._left_running.discard)

    def _count_anew(self) -> None:
        """Counts handlers and waits from zero; those that still run no longer count, nor does their end."""
        self._counts = object()
        self._active = self._waiting = self._blocked = self._group_waits = 0

    def _all_waiting(self) -> bool:
        """Whether every handler that could request another settlement waits for one."""
        return self._blocked >= self._active and (self._waiting == 0 or self._active >= self.concurrency)

    def _awaited_settlements(self) -> int:
        """Settlements that handlers and message groups wait for (see :meth:`_Settler._call`)."""
        return self._blocked + self._group_waits

    async def _acquire_slot(self, semaphore: asyncio.Semaphore) -> bool:
        """Waits for a handler slot; ``False`` when stopping released the message instead."""
        task = asyncio.current_task()
        assert task is not None
        self._slot_waiters.add(task)
        try:
            await semaphore.acquire()
        except asyncio.CancelledError:
            if task not in self._releasing:
                raise
            self._releasing.discard(task)
            task.uncancel()
            return False
        finally:
            self._slot_waiters.discard(task)
        return True

    def _note_handed_back(self, delivery: Delivery) -> None:
        """Counts a hand-back of ``delivery``: its next receive is not a processing attempt."""
        handed_back = self._handed_back
        count = handed_back.pop(delivery.sqs_message_id, 0) + 1
        handed_back[delivery.sqs_message_id] = count  # most recent last
        if len(handed_back) > _MAX_HANDED_BACK:
            del handed_back[next(iter(handed_back))]

    def _forget_handed_back(self, delivery: Delivery) -> None:
        """Forgets the hand-backs of a message that left the queue."""
        if self._handed_back:
            self._handed_back.pop(delivery.sqs_message_id, None)

    def _task_failed(self, error: Exception) -> None:
        self._emit(EventKind.CONSUMER_ERROR, f"unexpected error in consumer {self.name}", exception=error)

    async def _release_quietly(self, delivery: Delivery) -> None:
        with contextlib.suppress(FanferroError):
            await delivery.release()

    async def _release_unless_stopping(self, delivery: Delivery) -> None:
        """Releases a message whose task was cancelled, unless a stop has begun that leaves the unfinished.

        As a task of its own: an application that cancels all its tasks may cancel the message's before the run's.
        """
        try:
            await asyncio.sleep(0)  # an eager task factory would run this before the stop has begun
            if not self._stopping:
                await self._release_quietly(delivery)
        finally:
            self._task_ended()

    async def _run(self, delivery: Delivery, *, counted: bool = False, task: bool = False) -> Outcome | None:
        """Processes one delivery; ``task``: this call is the message's whole task (see :meth:`_spawn`)."""
        if task:
            self._task_began()
        try:
            semaphore = self._semaphore
            assert semaphore is not None
            if self._stopping and self.shutdown_policy.release_prefetched:
                if counted:
                    self._waiting -= 1
                await self._release_quietly(delivery)
                return "released"
            if not counted:
                self._waiting += 1
            try:
                if not semaphore.locked():
                    await semaphore.acquire()  # a free slot: no wait
                elif not await self._acquire_slot(semaphore):
                    await self._release_quietly(delivery)
                    return "released"
            finally:
                self._waiting -= 1
            if self._stopping and self.shutdown_policy.release_prefetched:
                semaphore.release()  # the slot came free while the consumer began to stop
                await self._release_quietly(delivery)
                return "released"
            delivery.mark_active()
            self._active += 1
            slot = _Slot(self, semaphore)
            try:
                return await self._process(delivery, slot)
            finally:
                slot.release()
        except Exception as error:  # noqa: BLE001 - deliberate catch-all; the error is reported, never swallowed silently
            self._task_failed(error)
            await self._settle_failed_task(delivery)
            return None
        finally:
            if task:
                self._task_ended()

    async def _settle_failed_task(self, delivery: Delivery) -> None:
        """Settles a message whose task failed unexpectedly, instead of leaving it leased.

        A processed message is retried after the retry policy's backoff (its next receive counts
        as an attempt, so ``max_attempts`` and the dead-letter policy still apply); one that never
        started is released.
        """
        status = delivery.lease_status
        if status == "buffered":
            await self._release_quietly(delivery)
        elif status == "active":
            try:
                delay = self.retry_policy.backoff.delay(max(delivery.receive_count, 1))
                await delivery.nack(min(delay, _MAX_VISIBILITY_DELAY))
                self._count_settled("retried")
            except Exception:  # noqa: BLE001 - last resort: make it visible again
                await self._release_quietly(delivery)

    # -- processing ------------------------------------------------------------------------

    def _emit(
        self,
        kind: EventKind,
        text: str,
        *,
        message: Message[Any] | None = None,
        exception: BaseException | None = None,
        **fields: Any,
    ) -> None:
        events = self._client.events
        if not events.is_enabled(kind):
            return
        context: dict[str, Any] = {"consumer": self.name, "queue": self.queue.name}
        if message is not None:
            context.update(_ids(message))
        context.update(fields)
        events.emit(kind, text, exception=exception, **context)

    def _build_message(self, delivery: Delivery) -> Message[Any]:
        # Raises decoding errors (transport, or the envelope that recognised the message).
        payload, index, attributes, visible = delivery.parts()
        if payload is None or index is None:  # custom envelopes: unwrapped here
            wire = delivery.wire
            assert wire is not None
            payload, envelope = unwrap_first(self._unwrap_with or self.envelopes, wire)
            name = envelope.name
        else:
            name = self._envelope_names[index]
        message = Message._received(payload, attributes, visible, name, delivery, self.queue.name, self._settler)
        if self._handed_back:
            message._handed_back = self._handed_back.get(delivery.sqs_message_id, 0)
        return message

    def _decode_body(self, message: Message[Any], route: Route) -> Any:
        target = route.body_type
        content_type = message.content_type
        if target is Any or target is object:
            if content_type is None:
                if message.data[:1] in (b"{", b"["):
                    return message.json()
                return message.data
            if _is_json(content_type):
                return message.json()
            essence = media_type(content_type)
            if essence is not None and essence.startswith("text/"):
                return self._client.codecs.decode(message.data, str, content_type)
            return message.data
        return self._client.codecs.decode(message.data, target, content_type)

    async def _process(self, delivery: Delivery, slot: _Slot) -> Outcome | None:
        started = monotonic()
        failure: BaseException
        try:
            message = self._build_message(delivery)
        except (KeyboardInterrupt, SystemExit, GeneratorExit, asyncio.CancelledError):
            raise
        except BaseException as error:  # noqa: BLE001 - also a PanicException of the core; the error is reported
            failure = error
            if type(error).__name__ == "PanicException":
                # A panic in the core, or in another extension written with PyO3: like the core's own
                # report of one, without its text, which may hold a part of the message.
                failure = EnvelopeError(
                    "decoding the message panicked, which is a fault of fanferro's or of an envelope (standard error "
                    "says where)"
                )
        else:
            return await self._process_message(message, slot, started)
        # Out of the except block: an error of an event hook would carry the panic along as its context.
        slot.release()
        try:
            if self.delete_offloaded_payloads and _is_missing_payload(failure):
                return await self._payload_gone(delivery, failure)
            return await self._undecodable(delivery, failure)
        finally:
            del failure  # its traceback refers to this frame: no cycle that holds the delivery

    def _count_settled(self, outcome: Outcome | None) -> None:
        """Counts a message settled to be retried or discarded in the statistics."""
        if outcome in ("retried", "requeued"):
            self._stats.retried += 1
        elif outcome == "discarded":
            self._stats.discarded += 1

    def _count_answered(
        self, outcome: Outcome | None, made: Callable[[], None] | None, call: asyncio.Future[None]
    ) -> None:
        """Counts a settlement that nobody waited for any more, once SQS took it."""
        if not call.cancelled() and call.exception() is None:
            self._count_settled(outcome)
            if made is not None:
                made()

    async def _process_message(self, message: Message[Any], slot: _Slot, started: float) -> Outcome | None:
        """Handles a message built from a delivery (or by :func:`fanferro.testing.dispatch`)."""
        delivery = message.delivery
        assert delivery is not None
        message._slot = slot
        telemetry = self._client._telemetry
        with telemetry.process_span(message, self.queue.name) as span:
            error: BaseException | None = None
            try:
                await self._handle(message, slot)
            except asyncio.CancelledError as cancelled:
                if message._settlements is not None:
                    self._abandon_settlements(message)
                if not message.settled:
                    error = cancelled
                    if (cut_off := message._cut_off) is not None and asyncio.get_running_loop().time() >= cut_off[0]:
                        # Its handler had its time, and its clean-up outlasts the invocation: a failure all the same.
                        error = HandlerTimeoutError(cut_off[1])
                        telemetry.mark_error(span, error)
                        await self._failed(message, error)
                    else:
                        telemetry.mark_error(span, error, "cancelled before the message was handled")
                        if self.shutdown_policy.release_unfinished:
                            with contextlib.suppress(Exception):
                                message.outcome = "released"
                                await delivery.release()
                        elif not self._stopping:
                            self._spawn(self._release_unless_stopping(delivery))
                if message._held is not None:
                    await self._end_undecided(message._held, message)
                raise
            except (KeyboardInterrupt, SystemExit, GeneratorExit):
                # The process is ending, or the coroutine is being closed (it must not await then):
                # like a cancellation, the message stays unfinished.
                raise
            except BaseException as exc:  # noqa: BLE001 - also libraries' own BaseExceptions
                # Not of a message that was skipped or handed back before its handler started.
                if not isinstance(exc, _Release | _Postpone | Duplicate):
                    error = exc
                    telemetry.mark_error(span, exc)
                await self._failed(message, exc)
            finally:
                telemetry.record_process(self.queue.name, monotonic() - started, error)
                # The traceback refers to this frame: no cycle that holds the delivery until the
                # garbage collector runs.
                error = None
                message._unprepared = None
            if message._held is not None:
                await self._end_undecided(message._held, message)
            if message._settlements is not None:
                await self._confirm_settlements(message)
        # None when a settlement failed: the message comes back, so a FIFO group must wait for it.
        return None if message._settlement_failed else message.outcome

    async def _end_undecided(self, held: _Held, message: Message[Any]) -> None:
        """Ends what middleware holds for a message that did not get to wait: one around it failed, or was cancelled."""
        if not held.waits:
            message._held = None
            await held.end(message if message.settled else None)

    def _settler_of(self, message: Message[Any]) -> _Settler:
        """The settler of ``message``: the consumer's, or the one :func:`fanferro.testing.dispatch` gave it."""
        settler = message._settler
        return settler if isinstance(settler, _Settler) else self._settler

    async def _dispatch(self, message: Message[Any], *, dead_letter_queue: bool | None) -> Outcome | None:
        """Processes one message outside the receive loop (:func:`fanferro.testing.dispatch`).

        ``dead_letter_queue``: whether a dead-letter queue is known (``None``: the consumer's).
        """
        message._settler = _Settler(self, dead_letter=dead_letter_queue)
        semaphore = asyncio.Semaphore(1)
        await semaphore.acquire()
        # A batch is handed over once every dispatched message joined it (none is waiting any more).
        self._dispatches += 1
        if self._batch_context is None:
            self._batch_context = contextvars.copy_context()  # of the consumer's first dispatch
        self._active += 1
        slot = _Slot(self, semaphore)
        try:
            return await self._process_message(message, slot, monotonic())
        finally:
            slot.release()
            self._dispatches -= 1
            if message._held is not None:  # it has no visibility timeout that runs out
                await message._held.end()

    def _handler_limit(self, limit: float | None) -> tuple[float, str]:
        """How long what starts now may run, ``limit`` at most, and what its error says when it runs longer.

        Raises:
            _Release: If the invocation (:meth:`_process_records`) has no time left for it.
        """
        if self._deadline is not None:
            left = self._deadline - asyncio.get_running_loop().time()
            if left <= 0:
                raise _Release("the invocation's time ran out before the handler started")
            if limit is None or left < limit:
                return left, "was still running when the invocation's time ran out"
        assert limit is not None
        return limit, f"exceeded {limit} seconds"

    def _used_up(self, message: Message[Any]) -> bool:
        """Whether a message that came back after its last attempt is given up without another one.

        Not before many more, which tell of a message that crashes its workers. SQS also counts receives that no
        handler saw: a FIFO message handed back behind an earlier one of its group, a prefetched one whose process
        stopped or crashed, one whose claim another worker held. Only the process that had it knows, so for any other
        the receive after the last attempt may be the first one that reaches a handler.
        """
        limit = self.retry_policy.max_attempts
        if limit is None or message.attempt <= limit:
            return False
        # Behind failing messages of a FIFO group they add up, on other queues they are few.
        most = max(FIFO_MAX_RECEIVE_COUNT, 2 * limit) if self._fifo else limit + _UNSEEN_RECEIVES
        return message.attempt > most or message.sqs_message_id in self._tried

    def _note_tried(self, message: Message[Any]) -> None:
        """Remembers a message that was tried here if that was its last attempt, as it may stay in its queue.

        It does with ``"leave"``, without a dead-letter queue, or when SQS refuses to take the message there.
        """
        if message.sqs_message_id is not None and self.retry_policy.exhausted(message.attempt):
            self._tried[message.sqs_message_id] = None
            if len(self._tried) > _MAX_HANDED_BACK:
                del self._tried[next(iter(self._tried))]

    def _note_refused(self, message: Message[Any], reason: str, failure: dict[str, str]) -> None:
        """Remembers why a message was to be dead-lettered that stays in its queue, as that failed."""
        if message.sqs_message_id is not None:
            self._refused[message.sqs_message_id] = (reason, failure)
            if len(self._refused) > _MAX_HANDED_BACK:
                del self._refused[next(iter(self._refused))]

    def _dead_letters_arrive(self) -> None:
        """Ends the run of :meth:`_dead_letters_fail`: the dead-letter queue took a message."""
        self._dead_letter_failures, self._dead_letter_failing_since = 0, None

    def _dead_letters_fail(self, error: FanferroError) -> None:
        """Counts a message that the dead-letter queue did not take, for :meth:`health`."""
        now = datetime.datetime.now(datetime.UTC)
        self._dead_letter_failures += 1
        self._dead_letter_failing_since = self._dead_letter_failing_since or now
        self._last_dead_letter_error = ReceiveFailure._from_error(error, now)

    async def _give_up(self, message: Message[Any]) -> None:
        """Settles a message that came back after its last attempt.

        One that was to be dead-lettered then still is, for the same reason: ``on_exhausted`` may drop it.
        """
        refused = self._refused.pop(message.sqs_message_id or "", None)
        if refused is None:
            await self._apply_action(message, self.dead_letter_policy.on_exhausted, "maximum attempts exceeded", None)
        else:
            reason, failure = refused
            await self._apply_action(message, "dead_letter", reason, None, failure=failure)

    async def _handle(self, message: Message[Any], slot: _Slot) -> None:
        """Routes, decodes and runs the handler while holding ``slot``, then settles without it."""
        # With on_exhausted="retry", retries go on past max_attempts: the handler runs each time.
        if self._used_up(message) and self.dead_letter_policy.on_exhausted != "retry":
            slot.release()
            await self._give_up(message)
            return
        if self._refused:
            self._refused.pop(message.sqs_message_id or "", None)  # this attempt decides anew
        route = self.router.resolve(message, self._client.types)
        if route is None:
            self._stats.unroutable += 1
            self._emit(EventKind.MESSAGE_UNROUTABLE, _unroutable(message), message=message)
            slot.release()
            self._note_tried(message)
            await self._apply_action(message, self.dead_letter_policy.on_unroutable, "no route matched", None)
            return
        try:
            message._set_body(self._decode_body(message, route))
        except Exception as error:  # noqa: BLE001 - deliberate catch-all; the error is reported, never swallowed silently
            if _may_pass(error):
                slot.release()
                await self._unprepared(message, error)
                return
            self._stats.decode_failures += 1
            self._emit(
                EventKind.MESSAGE_DECODE_FAILED,
                f"cannot decode message body for route {route.name}",
                message=message,
                exception=error,
                route=route.name,
            )
            slot.release()
            self._note_tried(message)
            await self._apply_action(message, self.dead_letter_policy.on_decode_error, "decode failed", error)
            return
        handler_started = monotonic()
        batch = route.batch is not None
        # A batch route's messages end their middleware by joining a batch (the batch's task runs
        # the handler, with the handler timeout). Until then they have the time of the invocation.
        timeout = None if batch else self.handler_timeout
        final = functools.partial(self._join_batch, route) if batch else route.invoke
        if self._client.consume_middleware or self._middleware:
            call = chain_consume((*self._client.consume_middleware, *self._middleware), final)
        else:
            call = final
        self._batched += batch
        try:
            if timeout is not None or self._deadline is not None:
                limit, exceeded = self._handler_limit(timeout)
                clock = message._clock = asyncio.timeout(limit)
                if self._deadline is not None and not batch:
                    message._cut_off = (asyncio.get_running_loop().time() + limit, f"handler {route.name} {exceeded}")
                try:
                    async with clock:
                        await call(message)
                except TimeoutError as error:
                    if not clock.expired():
                        raise  # the handler's own, e.g. of a call it made
                    raise HandlerTimeoutError(f"handler {route.name} {exceeded}") from error
                finally:
                    message._clock = None
            else:
                await call(message)
        except asyncio.CancelledError as error:
            _raise_if_cancelled(error, route)
        finally:
            if not batch:
                self._stats.handler_seconds += monotonic() - handler_started
            # Settling (auto-ack below, or the failure handling in `_process`) needs no slot.
            slot.release()
            if batch:
                self._batched -= 1
                if self._stopping:
                    self._begin_grace_if_idle()
        if not message.settled and self.auto_ack:
            try:
                if (
                    self.delete_offloaded_payloads
                    or message.delivery is None
                    or (self._sequenced and self.strict_ordering and message.group_id is not None)
                ):
                    # Awaited: a sequenced group's next message starts once the delete is confirmed.
                    message._begin("acked")
                    await self._settler_of(message).ack(message)
                else:
                    # The engine deletes the message in the background (batched, tracked until the
                    # consumer closes, failures reported as `message.ack_failed` events): no
                    # awaitable per message.
                    message._begin("acked")
                    message.delivery.ack_in_background()
            except (LeaseError, FanferroError) as error:
                if not _reported(message, error):
                    self._emit(EventKind.MESSAGE_ACK_FAILED, "failed to ack message", message=message, exception=error)
                return
        elif message.outcome not in ("acked", "discarded"):
            self._note_tried(message)
            if not message.settled and message.delivery is not None:
                # Left to time out: heartbeats stop and the slot is free, but the message can still be
                # settled (by a task the handler started) until its visibility timeout runs out.
                if message._held is not None:
                    message._held.come_back_after(message.delivery.remaining_visibility)
                message.delivery.leave()
        self._stats.processed += 1
        if self._client.events.is_enabled(EventKind.MESSAGE_PROCESSED):
            self._emit(
                EventKind.MESSAGE_PROCESSED,
                f"message processed by {route.name}",
                message=message,
                route=route.name,
                duration=round(monotonic() - handler_started, 6),
                outcome=message.outcome,
            )

    # -- batch routes ----------------------------------------------------------------------

    async def _join_batch(self, route: Route, message: Message[Any]) -> None:
        """Adds ``message`` to its batch route's batch and waits until the batch was handled.

        The end of a batch route's middleware chain. Raises the error the message failed with:
        the batch handler's, or the one its :class:`~fanferro.BatchResult` gave it.
        """
        slot = message._slot
        if self._stopping and self.shutdown_policy.release_prefetched:
            raise _Release("the consumer stopped before the message joined a batch")
        assert route.batch is not None
        batcher = self._batchers.get(route.order)
        if batcher is None:
            batcher = self._batchers[route.order] = _Batcher(self, route, route.batch)
        if (clock := message._clock) is not None and not clock.expired():
            clock.reschedule(None)  # the batch's call has that limit from here on
        future = batcher.add(message)
        if isinstance(slot, _Slot) and slot.held:
            slot.release()  # the batch's call takes a slot of its own (and this may complete the batch)
        else:
            self._flush_if_idle()
        try:
            failure = await future
        except asyncio.CancelledError:
            batcher.discard(future)
            if not future.done() or future.cancelled():
                raise
            failure = future.result()  # the batch was handled just before: the message is settled as it says
        if failure is not None:
            error, traceback = failure
            # The batch's messages share the error: each raises it with the handler's traceback.
            raise error.with_traceback(traceback)

    def _flush_if_idle(self) -> None:
        """Hands the batches being collected over when no more messages can join them soon.

        That is when the consumer receives no messages (it processes records it was given, it is
        stopping, or :func:`fanferro.testing.dispatch` runs) and none is on its way to a batch.
        """
        if self._active or self._waiting or not (self._external or self._stopping or self._dispatches):
            return
        for batcher in self._batchers.values():
            batcher.flush()

    def _close_batchers(self) -> None:
        for batcher in self._batchers.values():
            batcher.close()
        self._batchers = {}

    def _spawn_batch(self, route: Route, entries: list[tuple[Message[Any], asyncio.Future[_Failure | None]]]) -> None:
        """Runs a batch's handler as a task of the consumer's (stopping waits for it)."""
        # In the context the consumer started in, not in that of the message that filled the batch
        # (its span, its context variables).
        assert self._batch_context is not None
        context = self._batch_context.copy()
        loop = asyncio.get_running_loop()
        self._note_task(loop.create_task(self._run_batch(route, entries), context=context))

    async def _run_batch(
        self, route: Route, entries: list[tuple[Message[Any], asyncio.Future[_Failure | None]]]
    ) -> None:
        """Calls a batch route's handler in a handler slot and hands each message its outcome."""
        futures = [future for _message, future in entries]
        self._task_began()
        try:
            # Messages of fanferro.testing.dispatch() have no consumer slots (it need not be started).
            semaphore = self._semaphore if self._semaphore is not None else asyncio.Semaphore(1)
            if not semaphore.locked():
                await semaphore.acquire()
            elif not await self._acquire_slot(semaphore):
                _resolve(futures, (_Release("the consumer stopped before the batch was handled"), None))
                return
            if self._stopping and self.shutdown_policy.release_prefetched and self._semaphore is semaphore:
                semaphore.release()  # the slot came free while the consumer began to stop
                _resolve(futures, (_Release("the consumer stopped before the batch was handled"), None))
                return
            self._active += 1
            slot = _Slot(self, semaphore)
            # Without those whose tasks were cancelled while the batch waited for its slot.
            entries = [(message, future) for message, future in entries if not future.done()]
            if not entries:
                slot.release()
                return
            messages = [message for message, _future in entries]
            for message in messages:
                # Settlements the handler awaits count as waits of the batch's handler call.
                message._slot = slot
            started = monotonic()
            outcomes: list[_Failure | None]
            try:
                try:
                    if self.handler_timeout is not None or self._deadline is not None:
                        limit, exceeded = self._handler_limit(self.handler_timeout)
                        clock = asyncio.timeout(limit)
                        if self._deadline is not None:
                            until = asyncio.get_running_loop().time() + limit
                            for message in messages:
                                message._cut_off = (until, f"handler {route.name} {exceeded}")
                        try:
                            async with clock:
                                result = await route.invoke_batch(messages)
                        except TimeoutError as error:
                            if not clock.expired():
                                raise
                            raise HandlerTimeoutError(f"handler {route.name} {exceeded}") from error
                    else:
                        result = await route.invoke_batch(messages)
                    outcomes = _batch_outcomes(route, messages, result)
                except asyncio.CancelledError as cancelled:
                    try:
                        _raise_if_cancelled(cancelled, route)
                    except HandlerCancelledError as error:
                        outcomes = [(error, error.__traceback__)] * len(messages)
                        error = None  # no cycle through this frame
                except (KeyboardInterrupt, SystemExit, GeneratorExit):
                    raise
                except BaseException as error:  # noqa: BLE001 - every message of the batch fails with it
                    outcomes = [(error, error.__traceback__)] * len(messages)
                    error = None  # no cycle through this frame
            finally:
                self._stats.handler_seconds += monotonic() - started
                slot.release()
            for (message, future), outcome in zip(entries, outcomes, strict=True):
                if outcome is None:
                    message._cut_off = None  # handled: a middleware that is cut off after it does not fail it
                if not future.done():
                    future.set_result(outcome)
        except BaseException:
            # Cancelled (stopping) or interrupted: the messages are unfinished, like a cancelled handler's.
            for future in futures:
                future.cancel()
            raise
        finally:
            self._task_ended()

    async def _confirm_settlements(self, message: Message[Any]) -> None:
        """Completes the settlements the handler started (``message.ack()``...) but did not await.

        Each one is waited for (a sequenced group's next message waits for its confirmation), a
        failure is reported like a failed automatic ack (``message.ack_failed``, or ``message.release_failed``), and a
        ``config.warning`` names the call.
        """
        settlements = message._settlements
        assert settlements is not None
        message._settlements = None
        for settlement in settlements:
            task = settlement._task
            assert task is not None
            if settlement._awaited:
                if not task.done():
                    # The handler was cancelled while it waited (handler_timeout): still complete it.
                    with contextlib.suppress(Exception):
                        await asyncio.shield(task)
                continue
            self._emit(
                EventKind.CONFIG_WARNING,
                f"message.{settlement.operation}() was not awaited; the consumer completed it after the handler "
                "returned (await it in the handler)",
                message=message,
                operation=settlement.operation,
            )
            try:
                await asyncio.shield(task)
            except FanferroError as settle_error:  # LeaseError, ShutdownError and AWS errors
                if settlement.operation == "extend" or not _reported(message, settle_error):
                    self._emit(
                        EventKind.MESSAGE_ACK_FAILED,
                        f"could not settle message ({settlement.operation}); it will be redelivered",
                        message=message,
                        exception=settle_error,
                    )
            except Exception as settle_error:  # noqa: BLE001 - deliberate catch-all; the error is reported, never swallowed silently
                self._emit(
                    EventKind.CONSUMER_ERROR,
                    f"failed to settle message ({settlement.operation}); "
                    "it will be redelivered after its visibility timeout",
                    message=message,
                    exception=settle_error,
                )

    def _abandon_settlements(self, message: Message[Any]) -> None:
        """Lets the settlements of a cancelled handler complete on their own, errors retrieved."""
        settlements = message._settlements
        assert settlements is not None
        message._settlements = None
        for settlement in settlements:
            task = settlement._task
            assert task is not None
            task.add_done_callback(_retrieve_error)

    async def _failed(self, message: Message[Any], error: BaseException) -> None:
        if message.settled and not isinstance(error, _Postpone | _Release | Duplicate | Discard):
            # Also a Retry, Requeue or Reject: the message is gone, or on its way back, already.
            self._note_tried(message)
            self._stats.failed += 1
            self._emit(
                EventKind.MESSAGE_FAILED, "handler failed after settling the message", message=message, exception=error
            )
            return
        if isinstance(error, _Postpone):
            await self._postpone(message, error.delay, claim=error.claim)
            return
        if isinstance(error, _Release):
            if not message.settled:
                await self._settle_safely(message, "release", None)
            return
        if isinstance(error, Duplicate):
            self._stats.duplicates += 1
            self._emit(EventKind.MESSAGE_DUPLICATE, "duplicate message skipped", message=message)
            await self._settle_safely(message, "ack", None)
            return
        if isinstance(error, Discard):
            await self._settle_safely(message, "discard", None, reason=str(error))
            return
        # The store's error, or what a middleware or a timeout raised from it. One raised while handling it is the
        # handler's, which a middleware may run without the store.
        store_error = message._unprepared
        if store_error is not None and any(cause is store_error for cause in _causes(error, context=False)):
            await self._unprepared(message, error)
            return
        self._note_tried(message)
        self._stats.failed += 1
        action: str
        if isinstance(error, Reject):
            action = "dead_letter"
        elif isinstance(error, Requeue):
            action = "requeue"
        elif isinstance(error, Retry):
            action = "retry"
        else:
            action = self._decide(message, error)
        exhausted = action in ("retry", "requeue") and self.retry_policy.exhausted(message.attempt)
        if exhausted:
            action = self.dead_letter_policy.on_exhausted
        self._emit(
            EventKind.MESSAGE_FAILED,
            f"handler failed ({action}{', retries exhausted' if exhausted else ''})",
            message=message,
            exception=None if isinstance(error, HandlerAction) else error,
            action=action,
            exhausted=exhausted,
            error=str(error),
            error_type=type(error).__qualname__,
        )
        try:
            delay = optional_seconds(getattr(error, "delay", None), "delay")
        except (TypeError, ValueError):
            delay = None  # an exception's own ``delay`` attribute that is not a delay: the backoff applies
        if exhausted:
            await self._apply_action(message, action, "retries exhausted", error)  # type: ignore[arg-type]
        elif action == "dead_letter":
            await self._settle_safely(message, "dead_letter", error, reason=str(error) or "rejected")
        elif action == "requeue":
            await self._settle_safely(message, "requeue", error, delay=delay)
        elif action == "discard":
            await self._settle_safely(message, "discard", error, reason=str(error) or "discarded")
        else:
            await self._settle_safely(message, "retry", error, delay=delay)

    def _decide(self, message: Message[Any], error: BaseException) -> Literal["retry", "dead_letter", "discard"]:
        """The retry policy's decision; one that raises (e.g. its ``classify``) is reported and skipped."""
        policy = self.retry_policy
        try:
            return _decision(policy, error)
        except Exception as hook_error:  # noqa: BLE001 - deliberate catch-all; the error is reported, never swallowed silently
            self._emit(
                EventKind.CONSUMER_ERROR,
                f"retry policy of consumer {self.name} failed to classify {type(error).__qualname__}; "
                "the default classification applies",
                message=message,
                exception=hook_error,
            )
        try:
            return _decision(dataclasses.replace(policy, classify=None), error)
        except Exception:  # noqa: BLE001 - a subclass whose decide() raises anyway: retry
            return "retry"

    async def _postpone(self, message: Message[Any], delay: float, *, claim: float | None = None) -> None:
        """Hands ``message`` back for ``delay`` seconds without spending a processing attempt.

        ``claim``: another worker holds the claim on it for so many seconds at most, or crashed with it.
        """
        if message.settled or message.delivery is None:
            return
        delivery = message.delivery
        attributes = message.raw_attributes
        room = len(attributes) < MAX_ATTRIBUTES or "fanferro.attempt" in attributes
        copy = room and self._copies and time.monotonic() >= self._no_copies_until
        if claim is not None and message._keyed_by_sqs_id:
            copy = False  # a copy has another id, and with it a key that finds no claim
        itself_after = delay
        if claim is not None:
            # Its next receive is one of the queue's ``maxReceiveCount``, which must outlast a crashed worker's claim.
            itself_after = min(delay * 2 ** min(delivery.receive_count - 1, 10), max(delay, _MAX_REQUEUE_DELAY))
            limit = self.retry_policy.max_attempts
            given_up = self.dead_letter_policy.on_exhausted != "retry"
            if limit is not None and given_up and message.attempt + message._handed_back == limit - 1:
                # It should also find the claim over before the receives reach ``max_attempts``: a queue's own
                # ``maxReceiveCount`` may be no higher (which a consumer warns of), and SQS moves the message then.
                itself_after = max(itself_after, claim)
        message._begin("requeued" if copy else "retried")
        try:
            if copy:
                # The copy's receive is attempt (attempt - 1) + 1: the same attempt as this one.
                attempt = message.attempt - 1
                try:
                    await self._settler_of(message)._send_back_copy(message, attempt, delay, itself_after)
                finally:
                    if delivery.copy_refused:
                        self._note_handed_back(delivery)
            else:
                self._note_handed_back(delivery)  # its next receive here is not an attempt
                await self._settler_of(message)._call(
                    message, lambda delivery: delivery.nack(min(itself_after, _MAX_VISIBILITY_DELAY))
                )
        except (LeaseError, ShutdownError) as settle_error:
            if copy and not delivery.copy_refused:
                self._note_handed_back(delivery)  # it comes back itself, and its next receive here is not an attempt
            self._emit(
                EventKind.MESSAGE_ACK_FAILED,
                "could not postpone message; it will be redelivered",
                message=message,
                exception=settle_error,
            )
        except FanferroError as settle_error:
            # Refused credentials are access errors too, but they pass, and a receive needs them as well.
            denied = isinstance(settle_error, AccessDeniedError) and "AccessDenied" in (settle_error.code or "")
            if denied and copy and not delivery.copy_refused:  # else it is the visibility change that was denied
                self._note_handed_back(delivery)  # its next receive here is not an attempt
                # The consumer needs no permission to send to its queue otherwise.
                now = time.monotonic()
                told, self._no_copies_until = now < self._no_copies_until, now + _DENIED_COPIES
                if not told:
                    # Without the delete after it, each receive of the message and of its copies would add another copy.
                    if not settle_error.operation.startswith("SendMessage"):
                        missing = "delete from its queue (sqs:DeleteMessage)"
                    elif (settle_error.code or "").upper().startswith("KMS"):
                        missing = "encrypt messages with its queue's KMS key (kms:GenerateDataKey and kms:Decrypt)"
                    else:
                        missing = "send to its queue (sqs:SendMessage)"
                    self._emit(
                        EventKind.CONFIG_WARNING,
                        f"consumer {self.name} may not {missing}, as it does to hand back "
                        "messages that were not tried: for the next ten minutes they go back themselves, which "
                        "counts towards the queue's maxReceiveCount",
                        message=message,
                        exception=settle_error,
                    )
                return
            self._emit(
                EventKind.CONSUMER_ERROR,
                "failed to postpone message; it will be redelivered after its visibility timeout",
                message=message,
                exception=settle_error,
            )

    def _warn_of_refused_copy(self, message: Message[Any]) -> None:
        if self._copy_refused:
            return
        self._copy_refused = True
        self._emit(
            EventKind.CONFIG_WARNING,
            f"SQS refused the copy of a message that consumer {self.name} sends back to its queue, most likely as it "
            "is larger than the queue's MaximumMessageSize (which SNS deliveries need not keep to): such messages go "
            "back themselves, which counts towards maxReceiveCount. Raise the queue's maximum message size (reported "
            "once per consumer)",
            message=message,
        )

    @property
    def _copies(self) -> bool:
        """Whether a message may go back as a copy: not to the end of its FIFO group, nor beside the original.

        A Lambda function that does not report batch item failures returns the original as well if another record fails.
        """
        return not self._fifo and not self._whole_batches

    async def _apply_action(
        self,
        message: Message[Any],
        action: FailureAction,
        reason: str,
        error: BaseException | None,
        delay: float | None = None,
        failure: dict[str, str] | None = None,
    ) -> None:
        if message.settled:
            return
        message._begin("retried")
        try:
            await self._settler_of(message).perform(message, action, reason, error, delay, failure)
        except (LeaseError, ShutdownError) as settle_error:
            if not _reported(message, settle_error):
                self._emit(
                    EventKind.MESSAGE_ACK_FAILED,
                    f"could not settle message ({action}); it will be redelivered",
                    message=message,
                    exception=settle_error,
                )
        except FanferroError as settle_error:
            self._emit(
                EventKind.CONSUMER_ERROR,
                f"failed to settle message ({action}); it will be redelivered after its visibility timeout",
                message=message,
                exception=settle_error,
            )

    async def _settle_safely(
        self,
        message: Message[Any],
        operation: Literal["ack", "retry", "requeue", "dead_letter", "discard", "release"],
        error: BaseException | None,
        *,
        reason: str = "",
        delay: float | None = None,
    ) -> None:
        if message.settled:
            return
        try:
            if operation == "ack":
                await message.ack()
            elif operation == "retry":
                await message.retry(delay=delay, error=error)
            elif operation == "requeue":
                await message.requeue(delay=delay, error=error)
            elif operation == "dead_letter":
                await message.dead_letter(reason, error=error)
            elif operation == "release":
                await message.release()
            else:
                await message.discard(reason)
        except (LeaseError, ShutdownError) as settle_error:
            if not _reported(message, settle_error):
                self._emit(
                    EventKind.MESSAGE_ACK_FAILED,
                    f"could not settle message ({operation}); it will be redelivered",
                    message=message,
                    exception=settle_error,
                )
        except FanferroError as settle_error:
            if operation == "release" and _reported(message, settle_error):
                return
            self._emit(
                EventKind.CONSUMER_ERROR,
                f"failed to settle message ({operation}); it will be redelivered after its visibility timeout",
                message=message,
                exception=settle_error,
            )

    async def _unprepared(self, message: Message[Any], error: BaseException) -> None:
        """Tries a message later whose handler could not run, since something it needs is out."""
        self._stats.failed += 1
        exhausted = self.retry_policy.exhausted(message.attempt)
        action = self._unread_action if exhausted else "retry"
        delay = _UNFETCHED_BACKOFF.delay(message.attempt) if action == "retry" else None
        self._emit(
            EventKind.MESSAGE_FAILED,
            f"handler could not run ({action}{', retries exhausted' if exhausted else ''})",
            message=message,
            exception=error,
            action=action,
            exhausted=exhausted,
            error=str(error),
            error_type=type(error).__qualname__,
        )
        # A copy is no receive for ``maxReceiveCount``. With SQS's id in its key it would have another one, which finds
        # no claim once the store answers again (see _postpone()); a codec that failed says nothing of a claim.
        keyless = message._unprepared is not None and message._keyed_by_sqs_id
        copy = self.retry_policy.strategy == "requeue" and self._copies and not keyless
        if action == "retry" and copy:
            await self._settle_safely(message, "requeue", error, delay=delay)
        else:
            await self._apply_action(message, action, "retries exhausted", error, delay)

    @property
    def _unread_action(self) -> FailureAction:
        """What becomes of a message without attempts that no handler has seen: it is not dropped."""
        action = self.dead_letter_policy.on_exhausted
        return "dead_letter" if action == "discard" else action

    async def _undecodable(self, delivery: Delivery, error: BaseException) -> Outcome | None:
        message = self._undecoded_message(delivery)
        if delivery.unasked:
            await self._postpone(message, max(_UNASKED_DELAY, _UNFETCHED_BACKOFF.delay(delivery.receive_count)))
            return None if message._settlement_failed else message.outcome
        if delivery.unfetched and not self.retry_policy.exhausted(message.attempt):
            # Reported by the engine, once a minute. A copy waits for 15 minutes at most, so it takes one only where
            # the queue's redrive policy would move the message before its attempts are used up.
            delay = _UNFETCHED_BACKOFF.delay(message.attempt)
            if self._receives_end_first and self.retry_policy.strategy == "requeue" and self._copies:
                await self._settle_safely(message, "requeue", error, delay=delay)
            else:
                await self._apply_action(message, "retry", "not fetched", error, delay)
            return None if message._settlement_failed else message.outcome
        self._stats.decode_failures += 1
        retryable = bool(getattr(error, "retryable", False))
        self._emit(
            EventKind.MESSAGE_DECODE_FAILED,
            "cannot decode message",
            exception=error,
            sqs_message_id=delivery.sqs_message_id,
            receive_count=delivery.receive_count,
            retryable=retryable,
        )
        if delivery.unfetched:
            action = self._unread_action
            delay = _UNFETCHED_BACKOFF.delay(message.attempt) if action == "retry" else None
            await self._apply_action(message, action, "maximum attempts exceeded", error, delay)
        elif retryable and not self.retry_policy.exhausted(message.attempt):
            await self._apply_action(message, "retry", "transient decode failure", error)
        else:
            await self._apply_action(message, self.dead_letter_policy.on_decode_error, "decode failed", error)
        return None if message._settlement_failed else message.outcome

    async def _payload_gone(self, delivery: Delivery, error: BaseException) -> Outcome | None:
        # The offloaded payload no longer exists: with delete_offloaded_payloads, the ack of
        # another copy of this message (a duplicate delivery or a publisher retry) deleted it, so
        # this copy is skipped as already processed. A payload that expired for another reason (a
        # lifecycle rule) is acked this way too: that is the documented cost of the option. Nothing here
        # tells the two apart, so an event of its own warns of it.
        message = self._undecoded_message(delivery)
        self._stats.duplicates += 1
        self._emit(
            EventKind.MESSAGE_DUPLICATE,
            "duplicate message skipped: its offloaded payload was already deleted",
            message=message,
            reason="payload_deleted",
        )
        self._emit(
            EventKind.PAYLOAD_MISSING,
            "message acked without a handler: its offloaded payload no longer exists, because the ack of another copy "
            "deleted it, or because it is lost (a lifecycle rule, a delete)",
            message=message,
            receive_count=delivery.receive_count,
            error=str(error),
        )
        await self._settle_safely(message, "ack", None)
        return None if message._settlement_failed else message.outcome

    def _undecoded_message(self, delivery: Delivery) -> Message[Any]:
        message = Message(
            payload=_raw_payload(delivery),
            attributes=delivery.raw_attributes,
            envelope="undecodable",
            delivery=delivery,
            queue=self.queue.name,
            settler=self._settler,
        )
        message._handed_back = self._handed_back.get(delivery.sqs_message_id, 0)
        return message

    async def _after_ack(self, message: Message[Any]) -> None:
        if not self.delete_offloaded_payloads:
            return
        pointer = message.pointer
        if pointer is None or pointer.bucket is None or pointer.key is None:
            return
        try:
            core = await self._client._core()
            await core.delete_payload(pointer.bucket, pointer.key)
            self._emit(
                EventKind.PAYLOAD_DELETED,
                "offloaded payload deleted",
                message=message,
                bucket=pointer.bucket,
                key=pointer.key,
            )
        except FanferroError as error:
            self._emit(EventKind.CONSUMER_ERROR, "failed to delete offloaded payload", message=message, exception=error)

    def __repr__(self) -> str:
        return f"Consumer({self.name!r}, queue={self.queue.name!r}, state={self._state!r})"


def _decision(policy: RetryPolicy, error: BaseException) -> Literal["retry", "dead_letter", "discard"]:
    """What ``policy`` decides, refused if a subclass's ``decide()`` returns anything else."""
    decision = policy.decide(error)
    check_choice(decision, "what RetryPolicy.decide() returns", ("retry", "dead_letter", "discard"))
    return decision


def _resolve(futures: list[asyncio.Future[_Failure | None]], outcome: _Failure | None) -> None:
    for future in futures:
        if not future.done():
            future.set_result(outcome)


def _batch_outcomes(route: Route, messages: list[Message[Any]], result: object) -> list[_Failure | None]:
    """Each message's outcome from what a batch handler returned (``None``: it succeeded).

    Raises:
        TypeError: If the handler returned something other than ``None`` or a :class:`BatchResult`.
        ValueError: If the result names a message that is not in the batch.
    """
    if result is None:
        return [None] * len(messages)
    if not isinstance(result, BatchResult):
        raise TypeError(
            f"the handler of batch route {route.name} returned {type(result).__name__}: "
            "return None (every message succeeded) or a fanferro.BatchResult"
        )
    outcomes: list[_Failure | None] = []
    for failed, error in result._errors_for(messages):
        if not failed:
            outcomes.append(None)
        elif error is None:
            outcomes.append((BatchItemFailedError(f"handler {route.name} reported the message as failed"), None))
        else:
            outcomes.append((error, error.__traceback__))
    return outcomes


def _raise_if_cancelled(error: asyncio.CancelledError, route: Route) -> NoReturn:
    """Re-raises a cancellation of the running task; a handler's own ``CancelledError`` becomes a failure.

    A handler that awaited something another task cancelled raises ``CancelledError`` while its own
    task is not being cancelled (``cancelling()`` is 0): that is a failure of the handler, to retry,
    not a shutdown that releases the message.
    """
    task = asyncio.current_task()
    if task is None or task.cancelling():
        raise error
    raise HandlerCancelledError(
        f"handler {route.name} raised CancelledError, but the consumer did not cancel it (something it awaited "
        "was cancelled)"
    ) from error


def _retrieve_error(task: asyncio.Task[None]) -> None:
    if not task.cancelled():
        task.exception()


@functools.lru_cache(maxsize=256)
def _is_json(content_type: str) -> bool:
    """:func:`is_json_content_type`, memoized for the few content types a consumer sees."""
    return is_json_content_type(content_type)


def _is_missing_payload(error: BaseException) -> bool:
    """Whether a delivery could not be decoded because S3 no longer has its offloaded payload."""
    return isinstance(error, ResourceNotFoundError) and getattr(error, "code", None) == "NoSuchKey"


def _raw_payload(delivery: Delivery) -> Any:
    from fanferro._core import Payload

    return Payload(delivery.raw_body)
