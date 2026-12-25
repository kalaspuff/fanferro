"""Typed snapshots of statistics, metrics and queue counts.

* :class:`QueueCounts` - :meth:`Queue.approximate_count() <fanferro.Queue.approximate_count>`.
* :class:`ConsumerStats` with :class:`EngineStats` - :meth:`Consumer.stats() <fanferro.Consumer.stats>`.
* :class:`ClientMetrics` with :class:`ClientCounters` - :meth:`Client.metrics() <fanferro.Client.metrics>`.
* :class:`ConsumerHealth` with :class:`ReceiveFailure` - :meth:`Consumer.health() <fanferro.Consumer.health>`,
  :class:`RelayHealth` with :class:`RelayFailure` -
  :meth:`OutboxRelay.health() <fanferro.outbox.OutboxRelay.health>`, and :class:`ClientHealth` -
  :meth:`Client.health() <fanferro.Client.health>`: liveness and readiness.

Each is a frozen dataclass read by attribute (``counts.visible``), so type checkers catch misspelt
names and editors complete them; ``as_dict()`` gives the plain dictionary, e.g. to log it as JSON.
The counters of :class:`EngineStats` and :class:`ClientCounters` are the Rust core's metrics
(``crates/fanferro-core/src/metrics.rs``); ``scripts/check_consistency.py`` keeps them in step.
"""

from __future__ import annotations

import dataclasses
import datetime
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Self

from fanferro._utils import Duration, seconds

if TYPE_CHECKING:
    from fanferro.consumer import ConsumerState
    from fanferro.outbox import RelayState

__all__ = [
    "DEFAULT_MAX_DISPATCH_GAP",
    "DEFAULT_MAX_RECEIVE_GAP",
    "DEFAULT_MAX_RELAY_GAP",
    "ClientCounters",
    "ClientHealth",
    "ClientMetrics",
    "ConsumerHealth",
    "ConsumerStats",
    "EngineState",
    "EngineStats",
    "QueueCounts",
    "ReceiveFailure",
    "RelayFailure",
    "RelayHealth",
]

DEFAULT_MAX_RECEIVE_GAP = 60.0
"""Seconds a running consumer may go without a successful receive before it counts as unhealthy.

Long enough for a long poll (``wait_time`` of at most 20 seconds) and a few retried failures (the
receive backoff starts at 1 second and doubles up to 10), short enough to catch a queue that is
gone or credentials that stopped working within a minute or two."""

DEFAULT_MAX_DISPATCH_GAP = 30.0
"""Seconds a running consumer's dispatcher may go without running before it counts as unhealthy.

The dispatcher runs at least twice a second while the event loop is responsive; a longer gap
means the loop was blocked (a CPU-bound or blocking handler)."""

DEFAULT_MAX_RELAY_GAP = 60.0
"""Seconds an outbox relay may wait for one answer before it counts as unhealthy, or publish nothing before it
is not ready.

Twice the ``round_timeout`` of a relay and the ``timeout`` of ``SqliteOutbox``: a call that takes longer hangs."""

type EngineState = Literal["created", "running", "stopping", "stopped"]
"""State of a consumer's receive engine."""


class _Snapshot:
    __slots__ = ()
    if TYPE_CHECKING:
        __dataclass_fields__: ClassVar[dict[str, dataclasses.Field[Any]]]

    def as_dict(self) -> dict[str, Any]:
        """The snapshot as a plain (JSON-serializable) dictionary, nested snapshots included."""
        return _plain(self)


def _plain(value: Any) -> Any:
    """``value`` as plain data: snapshots and mappings as dicts, datetimes as ISO 8601 strings.

    Not ``dataclasses.asdict``, which rebuilds a mapping with its own type (a ``MappingProxyType``
    cannot be).
    """
    if isinstance(value, _Snapshot):
        return {field.name: _plain(getattr(value, field.name)) for field in dataclasses.fields(value)}
    if isinstance(value, Mapping):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, datetime.datetime):
        return value.isoformat()
    return value


def _counters[T: _Snapshot](cls: type[T], values: Mapping[str, int], **extra: Any) -> T:
    """Builds ``cls`` from the core's counters by field name (a counter it does not report is 0)."""
    names = [field.name for field in dataclasses.fields(cls) if field.name not in extra]
    return cls(**{name: values.get(name, 0) for name in names}, **extra)


@dataclass(frozen=True, slots=True, kw_only=True)
class QueueCounts(_Snapshot):
    """Approximate message counts of a queue (SQS updates them with a delay of up to a minute).

    Attributes:
        visible: Messages available for receiving (``ApproximateNumberOfMessages``).
        in_flight: Messages received and not yet deleted or made visible again
            (``ApproximateNumberOfMessagesNotVisible``).
        delayed: Messages sent with a delay that are not available yet
            (``ApproximateNumberOfMessagesDelayed``).
    """

    visible: int
    in_flight: int
    delayed: int

    @property
    def total(self) -> int:
        """All messages in the queue: visible, in flight and delayed."""
        return self.visible + self.in_flight + self.delayed

    @classmethod
    def from_attributes(cls, attributes: Mapping[str, str]) -> Self:
        """Reads the counts from the queue attributes SQS returns (``GetQueueAttributes``)."""
        return cls(
            visible=int(attributes.get("ApproximateNumberOfMessages", 0)),
            in_flight=int(attributes.get("ApproximateNumberOfMessagesNotVisible", 0)),
            delayed=int(attributes.get("ApproximateNumberOfMessagesDelayed", 0)),
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class EngineStats(_Snapshot):
    """Counters and gauges of a consumer's receive engine (the Rust core).

    Counters count since the consumer last started (those of :class:`ConsumerStats` since it was
    created); gauges (``in_flight``, ``settling``, ``buffered``,
    ``pollers``) are current values. Before the consumer first starts, every value is 0.

    Attributes:
        state: The engine's state.
        paused: Whether receiving is paused (:meth:`Consumer.pause() <fanferro.Consumer.pause>`).
        leases: Messages whose lease the engine holds.
        available_permits: Free in-flight slots (of ``max_in_flight``).
        receive_requests: ReceiveMessage calls.
        empty_receives: ReceiveMessage calls that returned nothing.
        receive_errors: ReceiveMessage calls that failed.
        delete_requests: DeleteMessageBatch calls made to settle messages (acks, dead-letters,
            requeues).
        visibility_requests: ChangeMessageVisibilityBatch calls made to settle messages (retries,
            releases, explicit extensions; heartbeats are counted as ``lease_extensions``).
        messages_received: Messages received and leased to the consumer (not those a receive
            returned after the consumer began to stop, or beyond its permits, which are released
            at once).
        messages_acked: Messages deleted after processing.
        ack_failures: Deletes after processing that failed.
        messages_retried: Messages whose visibility was changed for a retry.
        retry_failures: Retries whose visibility change failed (the message becomes visible again
            when its visibility timeout runs out instead).
        messages_requeued: Messages re-enqueued as new messages.
        requeue_failures: Requeues that failed (the copy could not be sent, or was not, as the
            visibility had run out, or the original was not deleted).
        messages_dead_lettered: Messages forwarded to the dead-letter queue.
        dead_letter_failures: Dead-letter forwards that failed (the copy could not be sent, or the
            original not deleted).
        messages_released: Messages released (made visible again) without processing: releases
            that succeeded, including those of messages released as soon as they were received,
            which ``messages_received`` does not count.
        release_failures: Releases that failed (the message becomes visible again when its
            visibility timeout runs out instead).
        decode_failures: Messages that failed transport decoding.
        payloads_fetched: Offloaded payloads fetched.
        lease_extensions: Successful visibility extensions.
        lease_extension_failures: Failed visibility extensions.
        leases_lost: Leases whose receipt handle became invalid.
        leases_lapsed: Leases whose visibility ran out while they were held (heartbeats failed, or
            a settlement started too late): the message may have been received again, so it may
            be processed twice. Counted once per lease.
        leases_expired: Leases that hit the maximum lease duration.
        in_flight: Messages leased and not yet settled (buffered, processing or settling).
        settling: Messages whose settlement is in progress (their in-flight slot is free again).
        buffered: Messages decoded and waiting to be picked up by the dispatcher.
        pollers: Receive loops running.
    """

    state: EngineState
    paused: bool
    leases: int
    available_permits: int
    receive_requests: int
    empty_receives: int
    receive_errors: int
    delete_requests: int
    visibility_requests: int
    messages_received: int
    messages_acked: int
    ack_failures: int
    messages_retried: int
    retry_failures: int
    messages_requeued: int
    requeue_failures: int
    messages_dead_lettered: int
    dead_letter_failures: int
    messages_released: int
    release_failures: int
    decode_failures: int
    payloads_fetched: int
    lease_extensions: int
    lease_extension_failures: int
    leases_lost: int
    leases_lapsed: int
    leases_expired: int
    in_flight: int
    settling: int
    buffered: int
    pollers: int

    @classmethod
    def _from_core(cls, raw: Mapping[str, Any] | None) -> Self:
        """Builds the snapshot from ``_core.ConsumerEngine.stats()`` (``None``: no engine yet)."""
        if raw is None:
            return _counters(cls, {}, state="created", paused=False, leases=0, available_permits=0)
        return _counters(
            cls,
            raw.get("metrics", {}),
            state=raw["state"],
            paused=bool(raw["paused"]),
            leases=int(raw["leases"]),
            available_permits=int(raw["available_permits"]),
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class ConsumerStats(_Snapshot):
    """Processing statistics of a consumer.

    Attributes:
        name: The consumer's name.
        queue: Name of the consumed queue.
        state: The consumer's state.
        active: Handler calls running right now (that of a batch counts once).
        processed: Messages whose handler returned (or that were settled by an action).
        failed: Handler calls that raised, those that raised :class:`~fanferro.Retry`,
            :class:`~fanferro.Requeue` or :class:`~fanferro.Reject` included (not
            :class:`~fanferro.Discard`, which counts as ``discarded``), and messages whose handler could
            not run, since the idempotency store or what their codec asks was out. Also messages that
            their handler handed back (``message.retry()``, ``message.requeue()``) at their last attempt,
            when ``on_exhausted`` applies instead: one for each ``message.failed`` event.
        retried: Messages settled to be processed again: retried after a backoff (by the handler,
            an exception or a failure action) or requeued as a new copy. Settlements that failed
            are not counted (the message comes back when its visibility timeout runs out).
        discarded: Messages deleted without being processed successfully: ``Discard``,
            ``message.discard()`` and the ``"discard"`` failure actions.
        duplicates: Messages skipped as duplicates by the idempotency store.
        unroutable: Messages no route matched.
        decode_failures: Messages whose envelope, transport or codec could not decode them (not those whose
            codec could not reach what it asks, which count as ``failed``).
        handler_seconds: Total time spent in handlers, in seconds.
        engine: The receive engine's counters and gauges.
    """

    name: str
    queue: str
    state: ConsumerState
    active: int
    processed: int
    failed: int
    retried: int
    discarded: int
    duplicates: int
    unroutable: int
    decode_failures: int
    handler_seconds: float
    engine: EngineStats


@dataclass(frozen=True, slots=True, kw_only=True)
class ClientCounters(_Snapshot):
    """Client-wide publishing and payload counters (since the client was created).

    Attributes:
        messages_published: Messages sent to queues or published to topics.
        publish_failures: Publish operations that failed.
        bytes_published: Encoded bytes published (body plus attributes).
        publish_retries: Batch entries sent again after they, or their call, failed.
        payloads_offloaded: Payloads offloaded to external storage.
        bytes_offloaded: Bytes offloaded to external storage.
    """

    messages_published: int
    publish_failures: int
    bytes_published: int
    publish_retries: int
    payloads_offloaded: int
    bytes_offloaded: int

    @classmethod
    def _from_core(cls, raw: Mapping[str, int] | None) -> Self:
        """Builds the snapshot from ``_core.CoreClient.metrics()`` (``None``: not connected yet)."""
        return _counters(cls, raw or {})


@dataclass(frozen=True, slots=True, kw_only=True)
class ClientMetrics(_Snapshot):
    """On-demand metrics of a client and its consumers.

    Attributes:
        client: Publishing and payload counters.
        consumers: Statistics of each consumer, by consumer name (a second one of the name is ``"orders#2"``).
    """

    client: ClientCounters
    consumers: Mapping[str, ConsumerStats]


class _HealthSnapshot(_Snapshot):
    __slots__ = ()

    def as_dict(self) -> dict[str, Any]:
        """The snapshot as a plain (JSON-serializable) dictionary; times are ISO 8601 strings."""
        return _plain(self)


@dataclass(frozen=True, slots=True, kw_only=True)
class ReceiveFailure(_HealthSnapshot):
    """A call of a consumer that failed.

    A receive (:attr:`ConsumerHealth.last_error`), the fetch of an SNS signing certificate
    (:attr:`ConsumerHealth.last_sns_certificate_error`, :attr:`ConsumerHealth.last_foreign_certificate_error`), or the
    forward of a message to the dead-letter queue (:attr:`ConsumerHealth.last_dead_letter_error`).

    Attributes:
        error_type: Qualified name of the exception, e.g. ``fanferro.errors.ResourceNotFoundError``.
        category: The error's category, e.g. ``not_found``, ``access_denied``, ``throttling``.
        code: The AWS error code, e.g. ``AWS.SimpleQueueService.NonExistentQueue``, if AWS answered.
        message: The error message.
        retryable: Whether the same call may succeed later unchanged (throttling, timeouts,
            network errors); a missing queue or denied access are not.
        at: When the call failed (UTC).
    """

    error_type: str
    category: str
    code: str | None
    message: str
    retryable: bool
    at: datetime.datetime

    @classmethod
    def _from_error(cls, error: BaseException, at: datetime.datetime) -> Self:
        kind = type(error)
        return cls(
            error_type=f"{kind.__module__}.{kind.__qualname__}",
            category=str(getattr(error, "category", "unknown")),
            code=getattr(error, "code", None),
            message=str(error),
            retryable=bool(getattr(error, "retryable", False)),
            at=at,
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class ConsumerHealth(_HealthSnapshot):
    """Liveness and readiness of a consumer, for health checks and dashboards.

    :meth:`healthy` is the liveness verdict: ``False`` when only a restart may help, because the
    consumer is stuck (its event loop is blocked, its receives get no answer), receives fail with
    an error that retrying cannot fix, or it stopped by itself (its start failed, or
    ``max_receive_failures`` receives did).
    :meth:`problems` says why. :meth:`ready` is the readiness verdict: ``True`` while the consumer
    does its work. :meth:`not_ready` says why it does not: it has not started yet, its first
    receives failed, it is paused or stopping, or it backs off because AWS throttles it or the
    network fails, which a restart would only make worse, so such a consumer stays healthy.

    Attributes:
        name: The consumer's name.
        queue: Name of the consumed queue.
        state: The consumer's state.
        paused: Whether receiving is paused (:meth:`Consumer.pause() <fanferro.Consumer.pause>`).
        last_receive_at: When a receive last succeeded, an empty one included (UTC; ``None`` before
            the first).
        receive_gap: Seconds the consumer has been receiving without a success: since the last
            successful receive (or the start), leaving out the time it waited for free in-flight
            slots, the rate limiter or a resume, when it did not want messages.
        consecutive_receive_failures: Receives that failed since the last one that succeeded.
        last_error: The latest failed receive, also after later receives succeeded (``None`` if
            none failed).
        payload_failures: Payloads in S3 that could not be fetched for a reason that may pass (no answer, an error of
            S3 or KMS, denied access), since a payload was last fetched.
            The run also ends when none failed for 6 minutes.
        payload_failing_since: When the current run of :attr:`payload_failures` started (UTC; ``None`` while there is
            none).
        last_payload_error: The latest failed fetch of a payload, also after later ones succeeded (``None`` if none
            failed).
        sns_certificate_failures: Likewise the certificates of SNS signatures that could not be fetched from the SNS
            endpoint of the queue's own region (a network
            failure, a timeout, an error of the SNS endpoint: see :class:`~fanferro.Client`
            ``verify_sns_signatures``) since a signature was last checked.
        sns_certificate_failing_since: When the current run of :attr:`sns_certificate_failures`
            started (UTC; ``None`` while there is none).
        last_sns_certificate_error: The latest failed fetch of an SNS signing certificate, also after
            later ones succeeded (``None`` if none failed).
        foreign_certificate_failures: Likewise those of other regions. They do not keep the consumer from being
            :meth:`ready`: a message names the region, so whoever may send to the queue can name one that does not
            exist.
        foreign_certificate_failing_since: When the current run of :attr:`foreign_certificate_failures` started
            (UTC; ``None`` while there is none).
        last_foreign_certificate_error: The latest of them, also after later ones succeeded (``None`` if none
            failed).
        dead_letter_failures: Messages that the dead-letter queue did not take (denied access, a queue that is gone, no
            answer) since it last took one. They come back to the consumer's queue, so one message may count several
            times. They keep the consumer neither from being :meth:`healthy` nor :meth:`ready`, as it handles other
            messages: alert on them.
        dead_letter_failing_since: When the current run of :attr:`dead_letter_failures` started (UTC; ``None`` while
            there is none). It ends with a message that the dead-letter queue takes, or a new start of the consumer.
        last_dead_letter_error: The latest of them, also after the dead-letter queue took a message (``None`` if none
            failed).
        last_dispatch_at: When the dispatcher, which hands received messages to handlers on the
            event loop, last ran (UTC; ``None`` before it first ran).
        dispatch_gap: Seconds since the dispatcher last ran (``None`` before it first ran). It runs
            at least twice a second while the event loop is responsive.
        active: Handler calls running right now (that of a batch counts once).
        in_flight: Messages received and not yet settled (buffered, processing or settling).
        failed: Whether the consumer stopped by itself: its start failed, or ``max_receive_failures``
            receives did.
    """

    name: str
    queue: str
    state: ConsumerState
    paused: bool
    last_receive_at: datetime.datetime | None
    receive_gap: float
    consecutive_receive_failures: int
    last_error: ReceiveFailure | None
    payload_failures: int = 0
    payload_failing_since: datetime.datetime | None = None
    last_payload_error: ReceiveFailure | None = None
    sns_certificate_failures: int = 0
    sns_certificate_failing_since: datetime.datetime | None = None
    last_sns_certificate_error: ReceiveFailure | None = None
    foreign_certificate_failures: int = 0
    foreign_certificate_failing_since: datetime.datetime | None = None
    last_foreign_certificate_error: ReceiveFailure | None = None
    dead_letter_failures: int = 0
    dead_letter_failing_since: datetime.datetime | None = None
    last_dead_letter_error: ReceiveFailure | None = None
    last_dispatch_at: datetime.datetime | None
    dispatch_gap: float | None
    active: int
    in_flight: int
    failed: bool = False

    def problems(
        self,
        *,
        max_receive_gap: Duration = DEFAULT_MAX_RECEIVE_GAP,
        max_dispatch_gap: Duration = DEFAULT_MAX_DISPATCH_GAP,
    ) -> tuple[str, ...]:
        """Why the consumer is not :meth:`healthy`; empty when it is.

        Args:
            max_receive_gap: Longest :attr:`receive_gap` of a healthy running consumer (seconds or a
                ``timedelta``; :data:`DEFAULT_MAX_RECEIVE_GAP`), well above its ``wait_time``: a long
                poll on an empty queue counts only when it ends. A consumer whose receives keep being
                answered with a retryable error (throttling, a network failure) is healthy beyond it.
            max_dispatch_gap: Longest :attr:`dispatch_gap` of a healthy running consumer (seconds or
                a ``timedelta``; :data:`DEFAULT_MAX_DISPATCH_GAP`).
        """
        return tuple(text for text, fatal in self._findings(max_receive_gap, max_dispatch_gap) if fatal)

    def not_ready(
        self,
        *,
        max_receive_gap: Duration = DEFAULT_MAX_RECEIVE_GAP,
        max_dispatch_gap: Duration = DEFAULT_MAX_DISPATCH_GAP,
    ) -> tuple[str, ...]:
        """Why the consumer is not :meth:`ready`, its :meth:`problems` included; empty when it is.

        See :meth:`problems` for the arguments.
        """
        return tuple(text for text, _ in self._findings(max_receive_gap, max_dispatch_gap))

    def _findings(self, max_receive_gap: Duration, max_dispatch_gap: Duration) -> list[tuple[str, bool]]:
        """What keeps the consumer from being ready, and whether it makes it unhealthy too."""
        receive_limit = seconds(max_receive_gap, "max_receive_gap")
        dispatch_limit = seconds(max_dispatch_gap, "max_dispatch_gap")
        if self.failed and self.state == "stopped" and not self.consecutive_receive_failures:
            return [(f"consumer {self.name} failed to start", True)]
        if self.failed:
            return [
                (
                    f"consumer {self.name} is {self.state} after {self.consecutive_receive_failures} failed receives"
                    f" ({self._last_error_text()})",
                    self.state == "stopped",  # while it stops, its handlers may still drain
                )
            ]
        if self.state != "running":
            state = "has not started" if self.state == "created" else f"is {self.state}"
            return [(f"consumer {self.name} {state}", False)]
        findings: list[tuple[str, bool]] = []
        if self.paused:
            findings.append((f"consumer {self.name} is paused", False))
        elif self.receive_gap > receive_limit:
            text = f"consumer {self.name} has received nothing from queue {self.queue} for {self.receive_gap:.0f} s"
            if self.consecutive_receive_failures:
                text += f": {self.consecutive_receive_failures} receives failed ({self._last_error_text()})"
            findings.append((text, not self._backing_off(receive_limit)))
        elif self.last_receive_at is None and self.consecutive_receive_failures:
            # Not only after the gap: a rollout with a wrong queue or permission must not pass.
            text = (
                f"consumer {self.name} has not received from queue {self.queue} yet:"
                f" {self.consecutive_receive_failures} receives failed ({self._last_error_text()})"
            )
            findings.append((text, False))
        since = self.sns_certificate_failing_since  # of the queue's own region: a sender can name any other
        if self.sns_certificate_failures and since is not None:
            failing = (datetime.datetime.now(datetime.UTC) - since).total_seconds()
            if failing > receive_limit:
                error = self.last_sns_certificate_error
                text = (
                    f"consumer {self.name} has not fetched the certificate of SNS signatures for {failing:.0f} s"
                    f" ({self.sns_certificate_failures} messages went back to the queue"
                    f"{self._failure_text(error, ', ')}): it needs outbound HTTPS to the"
                    " SNS endpoint (a NAT gateway or an SNS interface VPC endpoint), or verify_sns_signatures=False"
                    " when only your topics may send to the queue"
                )
                findings.append((text, error is None or not error.retryable))
        if self.dispatch_gap is not None and self.dispatch_gap > dispatch_limit:
            text = (
                f"consumer {self.name} has not dispatched messages for {self.dispatch_gap:.0f} s;"
                " is the event loop blocked?"
            )
            findings.append((text, True))
        return findings

    def _backing_off(self, receive_limit: float) -> bool:
        """Whether receives still fail with an error that may pass, rather than hang.

        The latest failure must be recent: a receive may take 35 s to fail and the next one start 10 s later, so
        a limit below the default does not shorten that.
        """
        error = self.last_error
        if not self.consecutive_receive_failures or error is None or not error.retryable:
            return False
        age = (datetime.datetime.now(datetime.UTC) - error.at).total_seconds()
        return age <= max(receive_limit, DEFAULT_MAX_RECEIVE_GAP)

    def healthy(
        self,
        *,
        max_receive_gap: Duration = DEFAULT_MAX_RECEIVE_GAP,
        max_dispatch_gap: Duration = DEFAULT_MAX_DISPATCH_GAP,
    ) -> bool:
        """Liveness: no restart is needed. Also ``True`` before the start and after a stop.

        See :meth:`problems` for the arguments.
        """
        return not self.problems(max_receive_gap=max_receive_gap, max_dispatch_gap=max_dispatch_gap)

    def ready(
        self,
        *,
        max_receive_gap: Duration = DEFAULT_MAX_RECEIVE_GAP,
        max_dispatch_gap: Duration = DEFAULT_MAX_DISPATCH_GAP,
    ) -> bool:
        """Readiness: the consumer is running, not paused, and receives (see :meth:`not_ready`)."""
        return not self.not_ready(max_receive_gap=max_receive_gap, max_dispatch_gap=max_dispatch_gap)

    def _last_error_text(self) -> str:
        return self._failure_text(self.last_error, "") or "no error recorded"

    @staticmethod
    def _failure_text(error: ReceiveFailure | None, prefix: str) -> str:
        if error is None:
            return ""
        name = error.error_type.rpartition(".")[2]
        return f"{prefix}last: {name} {error.code}" if error.code else f"{prefix}last: {name}"


@dataclass(frozen=True, slots=True, kw_only=True)
class RelayFailure(_HealthSnapshot):
    """What an outbox relay last failed with: an error of its store, or of publishing.

    Attributes:
        error_type: Qualified name of the exception, e.g. ``sqlite3.OperationalError``.
        category: The error's category if it is one of fanferro's, e.g. ``access_denied``, ``throttling``,
            else ``unknown``.
        code: The AWS error code, e.g. ``AccessDenied``, if AWS answered.
        message: The error message.
        retryable: Whether AWS may accept the same call later unchanged; ``False`` for errors that do
            not say, such as those of a store.
        at: When it failed (UTC).
    """

    error_type: str
    category: str
    code: str | None
    message: str
    retryable: bool
    at: datetime.datetime

    @classmethod
    def _from_error(cls, error: BaseException, at: datetime.datetime) -> Self:
        kind = type(error)
        code = getattr(error, "code", None)
        return cls(
            error_type=f"{kind.__module__}.{kind.__qualname__}",
            category=str(getattr(error, "category", "unknown")),
            code=code if isinstance(code, str) else None,
            message=str(error),
            retryable=bool(getattr(error, "retryable", False)),
            at=at,
        )

    def _text(self) -> str:
        name = self.error_type.rpartition(".")[2]
        return f"{name} {self.code}" if self.code else name


@dataclass(frozen=True, slots=True, kw_only=True)
class RelayHealth(_HealthSnapshot):
    """Liveness and readiness of an outbox relay, for health checks and dashboards.

    The same split as :class:`ConsumerHealth`. :meth:`healthy` is the liveness verdict: ``False`` when only
    a restart may help: a round is stuck (its store or AWS gives no answer, not even an error, and the relay
    cannot give up the call by itself), or the relay stopped by itself (``max_store_failures``).
    :meth:`ready` is the readiness verdict: ``True`` while the relay does its work. It is ``False`` before the
    relay runs and once it stops, while its store fails, while a destination refuses every message, and
    when one has accepted none for long. A restart would not help these, so such a
    relay stays healthy. :meth:`problems` and :meth:`not_ready` say why.

    Attributes:
        name: The relay's name.
        store: The class of its store.
        state: The relay's state.
        failed: Whether the relay stopped by itself: its store failed ``max_store_failures`` times.
        last_round_at: When a round last ended without an error of the store, an empty one included (UTC;
            ``None`` before the first).
        round_gap: Seconds the relay has waited for an answer of its store or AWS; 0 while it pauses.
        round_timeout: The relay's ``round_timeout``.
        store_timeout: The ``timeout`` of the store, if it has one, as ``SqliteOutbox`` does.
        failing: Destinations that accept nothing for a reason that may pass (AWS throttles, fails or does not
            answer), by name, with their latest errors, the one that records waited for longest first. One stays while
            rounds find no records for it, since another relay may hold them, and is forgotten after two minutes
            of that. A record refused for what it is, or too slow by itself, does not count: see
            :attr:`oldest_pending_at`.
        publish_gap: Seconds that records have waited for the first of :attr:`failing`; 0 if there is none. Two
            outages of a destination count as one if rounds had no record for it in between.
        consecutive_store_failures: Rounds in which a call of the store failed since one without an error. When it
            was marking published records that failed, only marking some, or two minutes, ends the row.
        last_store_error: The latest error of the store, also after later calls succeeded (``None``
            if there was none).
        refusing: Destinations that refuse every message (a missing permission or topic, expired
            credentials), by name, with their errors. ``"orders (large payloads)"`` is the bucket of the
            large payloads for ``orders``. Here and in :attr:`failing`, one stays until it accepts a record, or is
            forgotten after two minutes of rounds without one for it. If it answers again, but refuses what is left
            for what it is, the error is that of the latest record.
            A topic and a queue of one name are ``"orders (topic)"`` and ``"orders (queue)"`` while both are in
            trouble; two topics, or two queues, of one name in other accounts or regions are
            ``"orders (<ARN or URL>)"``.
        waiting: Records that waited for such destinations in the last round (at most 1,000 are looked at).
        oldest_pending_at: When the oldest record was prepared that the latest round claimed and has not
            published (UTC; ``None``: there was none). Records claimed by another relay, and those that cannot
            be read, do not count. It is known from the message id fanferro gives (a UUIDv7) or the
            ``created_at`` that the store sets; for a record with neither it is when it was claimed.
    """

    name: str
    store: str
    state: RelayState
    failed: bool = False
    last_round_at: datetime.datetime | None
    round_gap: float
    round_timeout: float | None
    store_timeout: float | None = None
    failing: Mapping[str, RelayFailure]
    publish_gap: float
    consecutive_store_failures: int
    last_store_error: RelayFailure | None
    refusing: Mapping[str, RelayFailure]
    waiting: int
    oldest_pending_at: datetime.datetime | None

    def problems(self, *, max_relay_gap: Duration = DEFAULT_MAX_RELAY_GAP) -> tuple[str, ...]:
        """Why the relay is not :meth:`healthy`; empty when it is.

        Args:
            max_relay_gap: Longest :attr:`round_gap` of a healthy relay (seconds or a ``timedelta``;
                :data:`DEFAULT_MAX_RELAY_GAP`), well above what a call of the store takes. At least
                twice its ``round_timeout`` (10 minutes if that is ``None``) and four times the ``timeout`` of its
                store, after which calls end by themselves. For
                :meth:`not_ready` also the longest :attr:`publish_gap` of a ready one.
        """
        return tuple(text for text, fatal in self._findings(max_relay_gap) if fatal)

    def not_ready(self, *, max_relay_gap: Duration = DEFAULT_MAX_RELAY_GAP) -> tuple[str, ...]:
        """Why the relay is not :meth:`ready`, its :meth:`problems` included; empty when it is.

        See :meth:`problems` for the argument.
        """
        return tuple(text for text, _ in self._findings(max_relay_gap))

    def healthy(self, *, max_relay_gap: Duration = DEFAULT_MAX_RELAY_GAP) -> bool:
        """Liveness: no restart is needed. Also ``True`` before the start and after a stop.

        See :meth:`problems` for the argument.
        """
        return not self.problems(max_relay_gap=max_relay_gap)

    def ready(self, *, max_relay_gap: Duration = DEFAULT_MAX_RELAY_GAP) -> bool:
        """Readiness: the relay runs, and its store and destinations work (see :meth:`not_ready`)."""
        return not self.not_ready(max_relay_gap=max_relay_gap)

    def _findings(self, max_relay_gap: Duration) -> list[tuple[str, bool]]:
        """What keeps the relay from being ready, and whether it makes it unhealthy too."""
        limit = seconds(max_relay_gap, "max_relay_gap")
        if self.failed:
            error = f" (last: {self.last_store_error._text()})" if self.last_store_error is not None else ""
            return [(f"outbox relay {self.name} stopped by itself: its store kept failing{error}", True)]
        if self.state != "running":
            state = "has not started" if self.state == "created" else f"is {self.state}"
            return [(f"outbox relay {self.name} {state}", False)]
        findings: list[tuple[str, bool]] = []
        # A call of SqliteOutbox may wait for another writer twice, and so may the release of what it claimed.
        # Without a round_timeout, the AWS SDK gives up by itself after some minutes.
        rounds_limit = 2 * (self.round_timeout if self.round_timeout is not None else 300.0)
        if self.round_gap > max(limit, rounds_limit, 4 * (self.store_timeout or 0.0)):
            text = (
                f"outbox relay {self.name} has waited for an answer of {self.store} or AWS for {self.round_gap:.0f} s"
            )
            findings.append((text, True))
        if self.consecutive_store_failures:
            rounds = "round" if self.consecutive_store_failures == 1 else "rounds"
            error = f" (last: {self.last_store_error._text()})" if self.last_store_error is not None else ""
            text = (
                f"{self.store} of outbox relay {self.name} failed in {self.consecutive_store_failures} {rounds}{error}"
            )
            findings.append((text, False))
        findings.extend(
            (f"outbox relay {self.name} cannot publish to {name}: {error._text()}", False)
            for name, error in self.refusing.items()
        )
        if self.publish_gap > limit:
            name, error = next(iter(self.failing.items()))
            gap = f"{self.publish_gap:.0f} s (last: {error._text()})"
            findings.append((f"outbox relay {self.name} could publish nothing to {name} for {gap}", False))
        return findings


@dataclass(frozen=True, slots=True, kw_only=True)
class ClientHealth(_HealthSnapshot):
    """Liveness and readiness of a client with all its consumers and outbox relays.

    See :class:`ConsumerHealth` and :class:`RelayHealth`. A client that has some is ready when they all
    are; one without (it only publishes, or they are not created yet) when it is :attr:`connected`.

    Attributes:
        consumers: Health of each consumer, by consumer name; consumers that share a name (by default
            the queue's) after the first are ``name#2``, ``name#3``... in the order they were created.
        relays: Health of each outbox relay, by relay name, told apart in the same way.
        connected: Whether the client is connected and not provisioning: once ``async with client``
            has provisioned (or ``client.connect()``, or a first operation, has connected) and until
            the client closes.
    """

    consumers: Mapping[str, ConsumerHealth]
    relays: Mapping[str, RelayHealth] = field(default_factory=dict)
    connected: bool

    def problems(
        self,
        *,
        max_receive_gap: Duration = DEFAULT_MAX_RECEIVE_GAP,
        max_dispatch_gap: Duration = DEFAULT_MAX_DISPATCH_GAP,
        max_relay_gap: Duration = DEFAULT_MAX_RELAY_GAP,
    ) -> tuple[str, ...]:
        """Why the client is not :meth:`healthy` (see :meth:`ConsumerHealth.problems`, :meth:`RelayHealth.problems`)."""
        consumers = (
            problem
            for health in self.consumers.values()
            for problem in health.problems(max_receive_gap=max_receive_gap, max_dispatch_gap=max_dispatch_gap)
        )
        relays = (
            problem for health in self.relays.values() for problem in health.problems(max_relay_gap=max_relay_gap)
        )
        return (*consumers, *relays)

    def not_ready(
        self,
        *,
        max_receive_gap: Duration = DEFAULT_MAX_RECEIVE_GAP,
        max_dispatch_gap: Duration = DEFAULT_MAX_DISPATCH_GAP,
        max_relay_gap: Duration = DEFAULT_MAX_RELAY_GAP,
    ) -> tuple[str, ...]:
        """Why the client is not :meth:`ready` (see :meth:`ConsumerHealth.not_ready`, :meth:`RelayHealth.not_ready`)."""
        if not self.consumers and not self.relays:
            return () if self.connected else ("the client is not connected: enter it with `async with client`",)
        consumers = (
            reason
            for health in self.consumers.values()
            for reason in health.not_ready(max_receive_gap=max_receive_gap, max_dispatch_gap=max_dispatch_gap)
        )
        relays = (reason for health in self.relays.values() for reason in health.not_ready(max_relay_gap=max_relay_gap))
        return (*consumers, *relays)

    def healthy(
        self,
        *,
        max_receive_gap: Duration = DEFAULT_MAX_RECEIVE_GAP,
        max_dispatch_gap: Duration = DEFAULT_MAX_DISPATCH_GAP,
        max_relay_gap: Duration = DEFAULT_MAX_RELAY_GAP,
    ) -> bool:
        """Liveness: every consumer and relay is healthy (see :meth:`ConsumerHealth.healthy`)."""
        return not self.problems(
            max_receive_gap=max_receive_gap, max_dispatch_gap=max_dispatch_gap, max_relay_gap=max_relay_gap
        )

    def ready(
        self,
        *,
        max_receive_gap: Duration = DEFAULT_MAX_RECEIVE_GAP,
        max_dispatch_gap: Duration = DEFAULT_MAX_DISPATCH_GAP,
        max_relay_gap: Duration = DEFAULT_MAX_RELAY_GAP,
    ) -> bool:
        """Readiness: every consumer and relay is ready, or without any, the client is connected."""
        return not self.not_ready(
            max_receive_gap=max_receive_gap, max_dispatch_gap=max_dispatch_gap, max_relay_gap=max_relay_gap
        )
