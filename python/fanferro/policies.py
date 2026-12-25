"""Consumer policies: retries, dead-lettering, shutdown, heartbeats and rate limits.

Failure handling, in order of precedence for a handler error:

1. A handler action exception (:class:`fanferro.Retry`, :class:`fanferro.Requeue`,
   :class:`fanferro.Reject`, :class:`fanferro.Discard`) decides explicitly.
2. :attr:`RetryPolicy.dead_letter_on` exceptions are dead-lettered immediately.
3. Otherwise, if the attempt number reached :attr:`RetryPolicy.max_attempts`,
   :attr:`DeadLetterPolicy.on_exhausted` applies (by default the message is dead-lettered); else it
   is retried after the :class:`Backoff` delay, either by
   changing its visibility (``strategy="visibility"``: cheap, keeps the SQS receive count, delays up
   to 12 hours) or by sending a copy with an attempt counter (``strategy="requeue"``: resets SQS'
   receive count so a queue ``RedrivePolicy`` never cuts a retry sequence short; delays up to 15
   minutes on standard queues, none on FIFO queues).
"""

from __future__ import annotations

import math
import random
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal

from fanferro._checks import check_fields, check_function, check_options
from fanferro._utils import Duration, check_choice, optional_seconds, seconds
from fanferro.errors import ConfigurationError

__all__ = [
    "Backoff",
    "DeadLetterPolicy",
    "Heartbeat",
    "RateLimit",
    "RetryPolicy",
    "ShutdownPolicy",
]


@dataclass(frozen=True, slots=True, init=False)
class Backoff:
    """Retry delays: ``initial * multiplier ** (attempt - 1)``, capped at ``maximum``.

    Delays are given in seconds or as a ``timedelta`` and kept as float seconds. SQS takes
    visibility timeouts and message delays in whole seconds, so a retry waits at least the delay
    rounded up to a whole second (0.05 s waits a second): tests that should retry at once use
    :meth:`immediate`.

    Attributes:
        initial: Delay before the first retry (seconds).
        maximum: Maximum delay (seconds; visibility retries are capped at 12 hours, requeues with a
            delay at 15 minutes).
        multiplier: Growth factor per attempt (``1.0`` = constant delay).
        jitter: Randomize delays between 50% and 100% of the computed value (avoids synchronized
            retries after an outage).
    """

    initial: float
    maximum: float
    multiplier: float
    jitter: bool

    def __init__(
        self, initial: Duration = 1.0, maximum: Duration = 300.0, multiplier: float = 2.0, jitter: bool = True
    ) -> None:
        if isinstance(multiplier, bool) or not isinstance(multiplier, int | float):
            raise TypeError(f"multiplier must be a number, got {type(multiplier).__name__}")
        if not multiplier >= 1:  # also NaN
            raise ConfigurationError(f"multiplier must be at least 1, got {multiplier!r}")
        object.__setattr__(self, "initial", seconds(initial, "initial"))
        object.__setattr__(self, "maximum", seconds(maximum, "maximum"))
        object.__setattr__(self, "multiplier", multiplier)
        object.__setattr__(self, "jitter", jitter)

    @classmethod
    def exponential(cls, initial: Duration = 1.0, maximum: Duration = 300.0, multiplier: float = 2.0) -> Backoff:
        """Exponential backoff with jitter."""
        return cls(initial, maximum, multiplier)

    @classmethod
    def constant(cls, delay: Duration) -> Backoff:
        """The same delay for every retry."""
        value = seconds(delay, "delay")
        return cls(value, value, 1.0, jitter=False)

    @classmethod
    def immediate(cls) -> Backoff:
        """Retry as soon as possible (the message becomes visible again immediately)."""
        return cls(0.0, 0.0, 1.0, jitter=False)

    def delay(self, attempt: int) -> float:
        """The delay before retrying after attempt number ``attempt`` (1-based)."""
        try:
            # Float powers: an integer multiplier would build ever larger integers instead.
            growth = float(self.multiplier) ** max(0, attempt - 1)
        except OverflowError:  # beyond ~1.8e308, far past any maximum
            growth = math.inf
        base = min(self.maximum, self.initial * growth) if self.initial else 0.0
        if self.jitter and base > 0:
            return base * (0.5 + random.random() / 2)
        return base


type ErrorClassifier = Callable[[BaseException], Literal["retry", "dead_letter", "discard"] | None]
"""Custom error classification; ``None`` falls through to the default rules."""


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """How failed messages are retried.

    Attributes:
        max_attempts: Processing attempts before a message is dead-lettered (``None`` = retry until
            SQS' own redrive policy moves it). Counts SQS receives plus requeues. No promise of at most as many
            runs: a message whose last attempt did not end (a crash, a stop) runs again, also with 1.
        backoff: Delays between attempts.
        strategy: ``"visibility"`` changes the message visibility (cheap, keeps SQS receive count) -
            ``"requeue"`` sends a copy with ``fanferro.attempt`` and deletes the original
            (delays of at most 900 seconds; on FIFO queues none applies, and it loses the order).
        retry_on: Exceptions considered transient (others are dead-lettered immediately when
            ``dead_letter_unknown`` is set; by default every exception is retried).
        dead_letter_on: Exceptions that are never retried.
        classify: Custom classification hook evaluated first.
        dead_letter_unknown: Dead-letter exceptions not listed in ``retry_on`` immediately.
    """

    max_attempts: int | None = 5
    backoff: Backoff = field(default_factory=Backoff)
    strategy: Literal["visibility", "requeue"] = "visibility"
    retry_on: tuple[type[BaseException], ...] = (Exception,)
    dead_letter_on: tuple[type[BaseException], ...] = ()
    classify: ErrorClassifier | None = None
    dead_letter_unknown: bool = False

    def __post_init__(self) -> None:
        check_fields(self)
        if self.max_attempts is not None:
            if isinstance(self.max_attempts, bool) or not isinstance(self.max_attempts, int):
                raise TypeError(f"max_attempts must be an integer or None, got {type(self.max_attempts).__name__}")
            if self.max_attempts < 1:
                raise ConfigurationError("max_attempts must be at least 1 (or None)")
        check_choice(self.strategy, "strategy", ("visibility", "requeue"))

    def decide(self, error: BaseException) -> Literal["retry", "dead_letter", "discard"]:
        """Classifies an error raised by a handler."""
        if self.classify is not None:
            decision = self.classify(error)
            if decision is not None:
                return decision
        if self.dead_letter_on and isinstance(error, self.dead_letter_on):
            return "dead_letter"
        if isinstance(error, self.retry_on):
            return "retry"
        return "dead_letter" if self.dead_letter_unknown else "retry"

    def exhausted(self, attempt: int) -> bool:
        """Whether ``attempt`` was the last allowed attempt."""
        return self.max_attempts is not None and attempt >= self.max_attempts


type FailureAction = Literal["dead_letter", "retry", "discard", "leave"]
"""What to do with a message: forward to the dead-letter queue, retry with backoff, delete it, or
leave it: it comes back after the longest backoff (``Backoff.maximum``, 300 seconds by default), until SQS
moves it if the queue has a ``RedrivePolicy``."""

_FAILURE_ACTIONS: tuple[FailureAction, ...] = ("dead_letter", "retry", "discard", "leave")


@dataclass(frozen=True, slots=True)
class DeadLetterPolicy:
    """Where dead-lettered messages go and what happens to messages that cannot be processed.

    Attributes:
        queue: Dead-letter queue name (the client's ``queue_prefix`` is prepended). Defaults to the
            queue's ``DeadLetterQueue`` declaration or the target of its ``RedrivePolicy``.
        on_exhausted: Action when retries are exhausted, also for messages that crash their
            workers (more than five attempts past ``max_attempts``; on FIFO queues past attempt 20, or
            twice ``max_attempts`` if that is more), and those whose payload in S3
            could not be fetched, or whose idempotency store or codec could not reach what it asks,
            until then (which ``"discard"`` dead-letters, as no handler has seen them). ``"retry"``
            keeps retrying with backoff, running the handler each time (until SQS redrive moves the
            message, if the queue has a ``RedrivePolicy``); ``"leave"`` lets SQS redrive do it.
        on_decode_error: Action for messages that cannot be decoded (bad envelope or body).
        on_unroutable: Action for messages no route matches.
        on_missing_queue: Action when dead-lettering is requested but no dead-letter queue is known.
            ``"discard"`` also deletes messages that could not be read (a payload that is gone).
        include_error: Add the exception type and message to the ``fanferro.dead-letter`` attribute.
    """

    queue: str | None = None
    on_exhausted: FailureAction = "dead_letter"
    on_decode_error: FailureAction = "dead_letter"
    on_unroutable: FailureAction = "dead_letter"
    on_missing_queue: Literal["retry", "leave", "discard"] = "leave"
    include_error: bool = True

    def __post_init__(self) -> None:
        check_fields(self)
        # Any other value fell through to "leave": on_exhausted="dead-letter" left messages to SQS.
        for name in ("on_exhausted", "on_decode_error", "on_unroutable"):
            check_choice(getattr(self, name), name, _FAILURE_ACTIONS)
        check_choice(self.on_missing_queue, "on_missing_queue", ("retry", "leave", "discard"))


@dataclass(frozen=True, slots=True, init=False)
class ShutdownPolicy:
    """Graceful shutdown of a consumer.

    1. Receiving stops at once: a long poll that is in flight is aborted (``abort_receives``). SQS
       keeps serving the abandoned poll on its side until its wait time ends and may hand it a
       message, which then stays invisible until its visibility timeout expires (redelivery is
       delayed, nothing is lost); messages released during shutdown stay invisible until the
       abandoned poll is over, so it cannot capture them. With ``abort_receives=False`` the poll is
       allowed to finish instead (at most the consumer's ``wait_time``, overlapping with step 2) and
       whatever it returns is released immediately. Messages whose payloads are still being
       downloaded from S3 are released when receiving is aborted, and waited for otherwise, until
       ``drain_timeout`` has passed: then the poll is aborted and they are released too.
       Prefetched messages that have not started are released (made visible) when
       ``release_prefetched`` is set, otherwise they are processed as part of the drain (those
       still waiting to be dispatched once ``drain_timeout`` has passed are handled like unfinished
       messages, step 4).
    2. In-flight handlers get ``drain_timeout`` seconds to finish (``None`` waits forever); a
       ``consumer.draining`` event reports progress every ``progress_interval`` seconds.
    3. Still-running handlers are cancelled and get ``cancel_timeout`` seconds to unwind (a
       ``consumer.error`` event reports those still running then).
    4. Unfinished messages are released (``release_unfinished``) or left to time out. The last acks and
       releases take milliseconds; while SQS does not answer, the stop waits about 10 s for them.

    The timeouts are given in seconds or as a ``timedelta`` and kept as float seconds.
    """

    drain_timeout: float | None
    cancel_timeout: float
    progress_interval: float
    release_unfinished: bool
    release_prefetched: bool
    abort_receives: bool

    def __init__(
        self,
        drain_timeout: Duration | None = 30.0,
        cancel_timeout: Duration = 10.0,
        progress_interval: Duration = 5.0,
        release_unfinished: bool = True,
        release_prefetched: bool = True,
        abort_receives: bool = True,
    ) -> None:
        interval = seconds(progress_interval, "progress_interval")
        if interval <= 0:
            raise ConfigurationError(f"progress_interval must be positive, got {progress_interval!r}")
        object.__setattr__(self, "drain_timeout", optional_seconds(drain_timeout, "drain_timeout"))
        object.__setattr__(self, "cancel_timeout", seconds(cancel_timeout, "cancel_timeout"))
        object.__setattr__(self, "progress_interval", interval)
        object.__setattr__(self, "release_unfinished", release_unfinished)
        object.__setattr__(self, "release_prefetched", release_prefetched)
        object.__setattr__(self, "abort_receives", abort_receives)


@dataclass(frozen=True, slots=True)
class Heartbeat:
    """Visibility heartbeats that keep messages invisible while they are processed.

    Attributes:
        interval: Seconds between extensions (default: a third of the visibility timeout, or of ``extend_by`` if
            that is shorter).
        extend_by: Visibility timeout set by each extension (default: the visibility timeout).
        max_duration: Stop extending after this long (default and maximum: 12 hours after receipt);
            the message then becomes visible again when its visibility runs out.
    """

    interval: Duration | None = None
    extend_by: Duration | None = None
    max_duration: Duration | None = None

    def __post_init__(self) -> None:
        check_fields(self)
        for name in ("interval", "extend_by", "max_duration"):
            optional_seconds(getattr(self, name), f"heartbeat.{name}")

    def to_core(self) -> dict[str, object]:
        """The core representation."""
        return {
            "enabled": True,
            "interval": seconds(self.interval, "heartbeat.interval") if self.interval is not None else None,
            "extend_by": seconds(self.extend_by, "heartbeat.extend_by") if self.extend_by is not None else None,
            "max_lease": seconds(self.max_duration, "heartbeat.max_duration")
            if self.max_duration is not None
            else None,
        }


@dataclass(frozen=True, slots=True)
class RateLimit:
    """Limits how many messages per second a consumer receives.

    Attributes:
        per_second: Sustained rate.
        burst: Bucket size (defaults to ``per_second`` rounded up).
    """

    per_second: float
    burst: int | None = None

    def __post_init__(self) -> None:
        check_fields(self)
        if isinstance(self.per_second, bool) or not isinstance(self.per_second, int | float):
            raise TypeError(f"per_second must be a number, got {type(self.per_second).__name__}")
        if not 0 < self.per_second < math.inf:  # also NaN
            raise ConfigurationError(f"per_second must be positive and finite, got {self.per_second!r}")
        if self.burst is not None:
            if isinstance(self.burst, bool) or not isinstance(self.burst, int):
                raise TypeError(f"burst must be an integer or None, got {type(self.burst).__name__}")
            if self.burst < 1:
                raise ConfigurationError("burst must be at least 1")
