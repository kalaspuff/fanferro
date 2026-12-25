"""Message types: incoming, outgoing, publish results and prepared (outbox) messages.

* :class:`Message` - a received message with its decoded body.
* :class:`OutgoingMessage` - a message to publish with every option.
* :class:`PublishResult` / :class:`BatchPublishResult` - publish outcomes.
* :class:`PreparedMessage` - a fully encoded message, e.g. for a transactional outbox.
"""

from __future__ import annotations

import asyncio
import base64
import json
from asyncio import _get_running_loop
from collections.abc import Coroutine, Generator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Literal, Protocol, overload
from urllib.parse import urlsplit

from fanferro._core import AttributeValue, Delivery, Payload, WireMessage, is_sqs_safe_text, new_message_id
from fanferro._utils import Duration, encodable, optional_seconds, seconds
from fanferro.codecs._base import loads_json
from fanferro.errors import DecodeError, LeaseError

if TYPE_CHECKING:
    from fanferro.codecs import Codec
    from fanferro.envelopes import Envelope

__all__ = [
    "AttributeInput",
    "AttributeScalar",
    "BatchFailure",
    "BatchPublishResult",
    "DeadLetterInfo",
    "HeaderValue",
    "Message",
    "Outcome",
    "OutgoingMessage",
    "PayloadPointer",
    "PreparedMessage",
    "PublishResult",
    "Settlement",
    "Settler",
    "attribute_python_value",
    "to_attribute_value",
]

type HeaderValue = str | int | bool
"""Envelope header (CloudEvents extension) value."""

type AttributeInput = AttributeValue | str | int | float | Decimal | bool | bytes
"""Accepted message attribute values: ``str`` -> String, numbers -> Number, ``bytes`` -> Binary."""

type AttributeScalar = str | int | float | Decimal | bytes
"""The Python value of a received message attribute (see :func:`attribute_python_value`)."""

type Outcome = Literal["acked", "retried", "requeued", "dead_lettered", "released", "discarded"]
"""How a message was settled."""

_INTERNAL_PREFIX = "fanferro."
MAX_ATTRIBUTES = 100
"""Message attributes SQS and SNS accept per message (``MAX_ATTRIBUTES`` of the core)."""
_MAX_REQUEUED = 1_000_000_000
"""Most attempts ``fanferro.attempt`` counts: requeued copies carry the number in 32 bits."""
_HIDDEN_ATTRIBUTES = frozenset({"ExtendedPayloadSize", "SQSLargePayloadSize"})


def to_attribute_value(value: AttributeInput) -> AttributeValue:
    """Converts a Python value to an :class:`AttributeValue`."""
    if isinstance(value, AttributeValue):
        return value
    if isinstance(value, bool):
        return AttributeValue.string("true" if value else "false")
    if isinstance(value, str):
        return AttributeValue.string(value)
    if isinstance(value, int | float | Decimal):
        return AttributeValue.number(value)
    if isinstance(value, bytes | bytearray | memoryview):
        return AttributeValue.binary(bytes(value))
    raise TypeError(f"unsupported attribute value type {type(value).__name__}")


def attribute_python_value(value: AttributeValue) -> AttributeScalar:
    """The natural Python value of an attribute (``Number`` -> ``int``/``Decimal``)."""
    raw = value.value
    if value.base_type == "Number" and isinstance(raw, str):
        try:
            return int(raw)
        except ValueError:
            number = Decimal(raw)
            return float(number) if "float" in value.data_type.lower() else number
    return raw


@dataclass(frozen=True, slots=True)
class PayloadPointer:
    """Where an offloaded (claim-check) payload is stored."""

    bucket: str | None
    key: str | None
    url: str | None
    size: int | None
    sha256: str | None
    format: Literal["fanferro", "aws_extended"]

    def __repr__(self) -> str:
        # A presigned URL grants access to the payload until it expires: only its host is shown.
        url = "None" if self.url is None else f"<presigned URL of {urlsplit(self.url).hostname or 'unknown host'}>"
        return (
            f"PayloadPointer(bucket={self.bucket!r}, key={self.key!r}, url={url}, size={self.size!r}, "
            f"sha256={self.sha256!r}, format={self.format!r})"
        )

    @classmethod
    def from_core(cls, data: Mapping[str, Any] | None) -> PayloadPointer | None:
        """Converts the core representation."""
        if not data:
            return None
        return cls(
            bucket=data.get("bucket"),
            key=data.get("key"),
            url=data.get("url"),
            size=data.get("size"),
            sha256=data.get("sha256"),
            format=data.get("format", "fanferro"),
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class DeadLetterInfo:
    """Why fanferro dead-lettered a message (its ``fanferro.dead-letter`` attribute).

    Attributes:
        reason: Why the message was dead-lettered (``"retries exhausted"``, a :class:`Reject` reason, ...).
        source: The ARN (or URL) of the queue the message was dead-lettered from.
        queue: The name of that queue, as the consumer declared it.
        message_id: The fanferro message id, when the message was decoded.
        sqs_message_id: The SQS message id in that queue.
        receive_count: How many times SQS had delivered the message there.
        attempt: The processing attempt that dead-lettered it.
        message_type: The message type, when the message was decoded.
        error_type: The qualified name of the exception's type, when an exception caused it.
        error_message: The exception's message (truncated).
        time: When the message was dead-lettered.
        document: The whole JSON document, including keys this class does not describe.
    """

    reason: str
    source: str | None = None
    queue: str | None = None
    message_id: str | None = None
    sqs_message_id: str | None = None
    receive_count: int | None = None
    attempt: int | None = None
    message_type: str | None = None
    error_type: str | None = None
    error_message: str | None = None
    time: datetime | None = None
    document: Mapping[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @classmethod
    def from_json(cls, text: str) -> DeadLetterInfo | None:
        """Parses the attribute's JSON document (``None`` when it is not one fanferro wrote)."""
        try:
            document = json.loads(text)
        except (ValueError, RecursionError):
            return None
        if not isinstance(document, dict) or not isinstance(document.get("reason"), str):
            return None

        def text_of(key: str) -> str | None:
            value = document.get(key)
            return None if value is None else str(value)

        def int_of(key: str) -> int | None:
            try:
                return int(document[key])
            except (KeyError, TypeError, ValueError, OverflowError):  # OverflowError: Infinity
                return None

        try:
            time = datetime.fromisoformat(str(document["time"]))
        except (KeyError, ValueError):
            time = None
        return cls(
            reason=document["reason"],
            source=text_of("source"),
            queue=text_of("queue"),
            message_id=text_of("message_id"),
            sqs_message_id=text_of("sqs_message_id"),
            receive_count=int_of("receive_count"),
            attempt=int_of("attempt"),
            message_type=text_of("message_type"),
            error_type=text_of("error_type"),
            error_message=text_of("error_message"),
            time=time,
            document=document,
        )


class Settler(Protocol):
    """Settles messages on behalf of :class:`Message` (implemented by the consumer and by test doubles)."""

    async def ack(self, message: Message[Any]) -> None:
        """Deletes the message (processing succeeded)."""
        ...

    async def retry(self, message: Message[Any], delay: float | None, error: BaseException | None) -> None:
        """Schedules a retry (respecting the retry policy unless ``delay`` is given)."""
        ...

    async def requeue(self, message: Message[Any], delay: float | None, error: BaseException | None) -> None:
        """Re-enqueues a copy with an incremented attempt counter and deletes the original."""
        ...

    async def dead_letter(self, message: Message[Any], reason: str, error: BaseException | None) -> None:
        """Forwards the message to the dead-letter queue."""
        ...

    async def release(self, message: Message[Any]) -> None:
        """Makes the message visible again immediately."""
        ...

    async def discard(self, message: Message[Any], reason: str) -> None:
        """Deletes the message without processing it."""
        ...

    async def extend(self, message: Message[Any], timeout: float) -> None:
        """Sets the visibility timeout to ``timeout`` seconds from now."""
        ...


def requeued_attempts(attributes: Mapping[str, AttributeValue]) -> int:
    """The attempts that ``fanferro.attempt`` counts, from 0 to 1,000,000,000.

    Bounded, as senders can set the attribute: a negative count would keep a failing message from
    ever running out of attempts, and one that no counter holds from being settled.
    """
    value = attributes.get("fanferro.attempt")
    if value is None:
        return 0
    try:
        return min(max(0, int(str(value.value))), _MAX_REQUEUED)
    except ValueError:
        return 0


_UNSET: Any = object()


class _NotJson:
    """Why ``data`` is no JSON."""

    __slots__ = ("data", "error")

    def __init__(self, data: bytes, error: ValueError) -> None:
        self.data = data
        self.error = error


class Settlement:
    """The confirmation of a settlement that :class:`Message` started (``message.ack()``...).

    The settlement methods record the decision and start the settlement when they are called;
    awaiting the returned object waits until SQS confirmed it and raises its error, if any. In a
    consumer, a settlement that the handler did not await still completes: the consumer waits for
    it after the handler returns, reports a failure as it does for automatic acks, and emits a
    ``config.warning`` event about the missing ``await``.
    """

    __slots__ = ("_awaited", "_error", "_task", "operation")

    def __init__(self, operation: str, coroutine: Coroutine[Any, Any, None] | None) -> None:
        self.operation: str = operation
        """The method that started the settlement (``"ack"``, ``"dead_letter"``, ``"extend"``...)."""
        self._awaited = False
        self._error: BaseException | None = None
        self._task: asyncio.Task[None] | None = None
        if coroutine is None:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            self._run_now(coroutine)
            return
        # Eagerly: the settlement starts (and joins the engine's batch) before the method returns.
        # (Python < 3.14 needs the loop passed to start a task eagerly.)
        self._task = asyncio.Task(coroutine, loop=loop, name=f"fanferro-{operation}", eager_start=True)

    def _run_now(self, coroutine: Coroutine[Any, Any, None]) -> None:
        """Runs a settlement outside an event loop (test settlers complete without suspending)."""
        try:
            coroutine.send(None)
        except StopIteration:
            return
        except Exception as error:  # noqa: BLE001 - kept for whoever awaits the settlement
            self._error = error
            return
        coroutine.close()
        raise RuntimeError(f"message.{self.operation}() needs a running event loop")

    def done(self) -> bool:
        """Whether the settlement completed (successfully or not)."""
        return self._task is None or self._task.done()

    def __await__(self) -> Generator[Any, None, None]:
        self._awaited = True
        task = self._task
        if task is None:
            if self._error is not None:
                raise self._error
            return
        if not task.done():
            # Shielded: a handler cancelled while it waits (handler_timeout) does not stop it.
            yield from asyncio.shield(task).__await__()
        task.result()

    def __repr__(self) -> str:
        state = "done" if self.done() else "pending"
        return f"Settlement({self.operation!r}, {state})"


class Message[T]:
    """A received message.

    ``message.body`` is the decoded application object (its type is chosen by the handler's
    annotation, e.g. ``Message[OrderCreated]``). Everything else describes the message: envelope
    metadata (``id``, ``type``, ``time``, ``headers``...), transport metadata (``receive_count``,
    ``group_id``, ``sent_at``...) and user attributes.

    Handlers normally just return (the message is acked) or raise (the retry policy applies).
    The settlement methods (:meth:`ack`, :meth:`retry`, :meth:`dead_letter`, ...) settle a
    message explicitly; once settled, the consumer does nothing further with it. They settle the
    message when called and return a :class:`Settlement`: ``await`` it to wait for SQS's
    confirmation (a settlement that is not awaited still completes, see :class:`Settlement`).
    """

    __slots__ = (
        "_body",
        "_clock",
        "_cut_off",
        "_data",
        "_gave_sqs_id",
        "_handed_back",
        "_held",
        "_json",
        "_keyed_by_sqs_id",
        "_settled",
        "_settled_as",
        "_settlement_failed",
        "_settlements",
        "_settler",
        "_slot",
        "_unprepared",
        "attributes",
        "delivery",
        "envelope",
        "outcome",
        "payload",
        "queue",
        "raw_attributes",
    )

    def __init__(
        self,
        *,
        payload: Payload,
        attributes: Mapping[str, AttributeInput] | None = None,
        envelope: str = "raw",
        delivery: Delivery | None = None,
        queue: str | None = None,
        settler: Settler | None = None,
        body: T = _UNSET,
    ) -> None:
        raw = {name: to_attribute_value(value) for name, value in (attributes or {}).items()}
        self.payload: Payload = payload
        """The encoded payload and its metadata (as produced by the envelope)."""
        self.raw_attributes: dict[str, AttributeValue] = raw
        """All message attributes, including fanferro's own."""
        self.attributes: dict[str, AttributeValue] = {
            name: value
            for name, value in raw.items()
            if not name.startswith(_INTERNAL_PREFIX) and name not in _HIDDEN_ATTRIBUTES
        }
        """Message attributes without fanferro's internal ones."""
        self.envelope: str = envelope
        """Name of the envelope the message arrived in."""
        self.delivery: Delivery | None = delivery
        """The low-level delivery (``None`` for messages built in tests)."""
        self.queue: str | None = queue
        """Name of the queue the message was received from."""
        self.outcome: Outcome | None = None
        """How the message was settled (``None`` while unsettled)."""
        self._settler = settler
        self._settled = False
        self._settled_as: str | None = None  # how the outcome came about, when not as asked
        self._settlement_failed = False  # a settlement call raised (see the consumer's _Settler)
        self._settlements: list[Settlement] | None = None  # started by the methods below
        self._slot: Any = None  # the consumer's handler slot while the handler runs
        self._clock: asyncio.Timeout | None = None  # the limit the middleware and the handler run in
        self._held: Any = None  # what middleware does once the message is settled, when its handler has not
        self._cut_off: tuple[float, str] | None = None  # in an invocation: when that ends, and what its error says
        self._gave_sqs_id = False  # to whoever asked for it (see the idempotency middleware)
        self._keyed_by_sqs_id = False  # a copy would have another idempotency key (set by the middleware)
        self._unprepared: BaseException | None = None  # what kept the handler from running (see the consumer)
        self._body: Any = body
        self._data: tuple[Payload, bytes] | None = None  # (payload, its data): read once per payload
        self._json: Any = _UNSET
        self._handed_back = 0  # receives that were hand-backs, not attempts (see the consumer)

    @classmethod
    def _received(
        cls,
        payload: Payload,
        raw_attributes: dict[str, AttributeValue],
        attributes: dict[str, AttributeValue],
        envelope: str,
        delivery: Delivery,
        queue: str,
        settler: Settler,
    ) -> Message[Any]:
        """A received message from parts the consumer prepared (no conversions, no copies)."""
        message = cls.__new__(cls)
        message.payload = payload
        message.raw_attributes = raw_attributes
        message.attributes = attributes
        message.envelope = envelope
        message.delivery = delivery
        message.queue = queue
        message.outcome = None
        message._settler = settler
        message._settled = False
        message._settled_as = None
        message._settlement_failed = False
        message._settlements = None
        message._slot = None
        message._clock = None
        message._held = None
        message._cut_off = None
        message._gave_sqs_id = False
        message._keyed_by_sqs_id = False
        message._unprepared = None
        message._body = _UNSET
        message._data = None
        message._json = _UNSET
        message._handed_back = 0
        return message

    # -- payload ---------------------------------------------------------------------------

    @property
    def body(self) -> T:
        """The decoded body.

        Raises:
            RuntimeError: When accessed before routing decoded it (in router matchers use
                :meth:`json`, :attr:`data` or :attr:`attributes` instead).
        """
        if self._body is _UNSET:
            raise RuntimeError("message.body is decoded after routing; use message.json() or message.data in matchers")
        return self._body

    def _set_body(self, body: Any) -> None:
        self._body = body

    @property
    def data(self) -> bytes:
        """The encoded body bytes."""
        cached = self._data
        payload = self.payload
        if cached is None or cached[0] is not payload:
            cached = self._data = (payload, payload.data)
        return cached[1]

    def json(self) -> Any:
        """Parses the body as JSON (cached).

        Raises:
            DecodeError: If the body is not valid JSON.
        """
        data = self.data  # another when the payload was replaced
        parsed = self._json
        if parsed is _UNSET or (isinstance(parsed, _NotJson) and parsed.data is not data):
            try:
                parsed = loads_json(data)
            except ValueError as error:
                parsed = _NotJson(data, error.with_traceback(None))  # whose frames hold this message
            self._json = parsed
        if isinstance(parsed, _NotJson):  # kept, since the matchers of every route may ask
            raise DecodeError(f"message body is not valid JSON: {parsed.error}") from parsed.error
        return parsed

    @property
    def id(self) -> str:
        """The message id (envelope id, or the SQS message id for envelope-less messages).

        A copy that a consumer sent back to the queue has another SQS message id. Without an envelope id this is still
        the first one.
        """
        if self.payload.id:
            return self.payload.id
        first = self.raw_attributes.get("fanferro.sqs-id")
        if first is not None and isinstance(first.value, str) and first.value:
            return first.value
        return (self.delivery.sqs_message_id if self.delivery is not None else None) or ""

    @property
    def type(self) -> str | None:
        """Logical message type (e.g. ``orders.created.v1``)."""
        return self.payload.message_type

    @property
    def content_type(self) -> str | None:
        """Media type of the body."""
        return self.payload.content_type

    @property
    def time(self) -> datetime | None:
        """When the message was created (falls back to the SQS sent timestamp)."""
        if self.payload.time is not None:
            return self.payload.time
        return self.delivery.sent_at if self.delivery is not None else None

    @property
    def source(self) -> str | None:
        """The producer (CloudEvents ``source``)."""
        return self.payload.source

    @property
    def subject(self) -> str | None:
        """The subject (CloudEvents ``subject``)."""
        return self.payload.subject

    @property
    def headers(self) -> dict[str, HeaderValue]:
        """Envelope headers (CloudEvents extension attributes)."""
        return self.payload.headers

    @overload
    def attribute(self, name: str) -> AttributeScalar | None: ...
    @overload
    def attribute[D](self, name: str, default: D) -> AttributeScalar | D: ...
    def attribute(self, name: str, default: object = None) -> object:
        """The Python value of attribute ``name`` (``str``, ``int``, ``float``, ``Decimal`` or ``bytes``)."""
        value = self.raw_attributes.get(name)
        return default if value is None else attribute_python_value(value)

    # -- transport metadata ----------------------------------------------------------------

    @property
    def sqs_message_id(self) -> str | None:
        """The SQS message id."""
        self._gave_sqs_id = True
        return self.delivery.sqs_message_id if self.delivery is not None else None

    @property
    def receive_count(self) -> int:
        """How many times SQS delivered this copy of the message (``ApproximateReceiveCount``)."""
        return self.delivery.receive_count if self.delivery is not None else 1

    @property
    def attempt(self) -> int:
        """The processing attempt number across re-enqueues (requeues add to SQS' receive count).

        Receives of a FIFO message that the consumer handed back unprocessed, because an earlier
        message of its group was retried, are not attempts (they still count for SQS's
        ``maxReceiveCount``, and in another consumer process that receives the group next).
        """
        return max(1, requeued_attempts(self.raw_attributes) + self.receive_count - self._handed_back)

    @property
    def group_id(self) -> str | None:
        """FIFO message group id."""
        return self.delivery.group_id if self.delivery is not None else None

    @property
    def sequence_number(self) -> str | None:
        """FIFO sequence number."""
        return self.delivery.sequence_number if self.delivery is not None else None

    @property
    def sent_at(self) -> datetime | None:
        """When SQS accepted the message."""
        return self.delivery.sent_at if self.delivery is not None else None

    @property
    def received_at(self) -> datetime | None:
        """When this consumer received the message."""
        return self.delivery.received_at if self.delivery is not None else None

    @property
    def topic_arn(self) -> str | None:
        """The SNS topic the message was published to, for deliveries wrapped in a notification.

        SNS names no topic with raw delivery. It signs the notifications of standard topics but not those of
        FIFO topics, so an ARN that ends in ``.fifo`` is only what the sender of the message says: see
        :attr:`topic_verified`.
        """
        sns = self.delivery.sns if self.delivery is not None else None
        return sns["topic_arn"] if sns else None

    @property
    def topic_verified(self) -> bool | None:
        """Whether a signature of SNS proves that :attr:`topic_arn` published the message.

        ``False`` for FIFO topics, whose notifications SNS does not sign, and with
        ``Client(verify_sns_signatures=False)``: whoever may send to the queue, or publish to a topic
        it subscribes to with raw delivery, can then have written the ARN. The signature covers the
        ARN and the body, not the attributes. ``None`` when there is no :attr:`topic_arn`.
        """
        sns = self.delivery.sns if self.delivery is not None else None
        return sns["verified"] if sns else None

    @property
    def trace_header(self) -> str | None:
        """The AWS X-Ray trace header (``AWSTraceHeader``), if any."""
        return self.delivery.aws_trace_header if self.delivery is not None else None

    @property
    def pointer(self) -> PayloadPointer | None:
        """Where the payload was stored, when it was offloaded (claim check)."""
        return PayloadPointer.from_core(self.delivery.pointer if self.delivery is not None else None)

    @property
    def dead_letter_info(self) -> DeadLetterInfo | None:
        """Why fanferro dead-lettered this message (when consuming a dead-letter queue)."""
        value = self.raw_attributes.get("fanferro.dead-letter")
        return None if value is None else DeadLetterInfo.from_json(str(value.value))

    @property
    def remaining_visibility(self) -> float | None:
        """Seconds until the message becomes visible to other consumers (``None`` outside a consumer)."""
        return self.delivery.remaining_visibility if self.delivery is not None else None

    # -- settlement ------------------------------------------------------------------------

    @property
    def settled(self) -> bool:
        """Whether the message has been settled."""
        return self._settled

    def _already_settled(self) -> LeaseError:
        """The error of a second settlement: says how the first one settled the message."""
        how = f"{self.outcome}: {self._settled_as}" if self._settled_as else self.outcome
        return LeaseError(f"message {self.id} was already settled ({how})")

    def _begin(self, outcome: Outcome) -> Settler | None:
        if self._settled:
            raise self._already_settled()
        self._check_loop(outcome)
        self._settled = True
        self.outcome = outcome
        return self._settler

    def _check_loop(self, operation: str) -> None:
        """Refuses to settle a received message outside an event loop, before it counts as settled.

        A thread of ``asyncio.to_thread`` or an executor has no loop to run the settlement on: the
        settlement could not start, and the message, marked settled, would keep its lease until
        the consumer stopped.
        """
        if not isinstance(self.delivery, Delivery):
            return  # built in a test: its settler may complete without a loop
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            raise RuntimeError(
                f"cannot settle message {self.id} ({operation}) outside an event loop: settle it in the handler, "
                "on the consumer's event loop (after `await asyncio.to_thread(...)` returns, or with "
                "loop.call_soon_threadsafe from the thread)"
            ) from None

    def _start(self, operation: str, coroutine: Coroutine[Any, Any, None] | None) -> Settlement:
        if self._settled and self._held is not None and coroutine is not None and _get_running_loop() is not None:
            held, self._held = self._held, None
            coroutine = held.settle(self, coroutine)
        settlement = Settlement(operation, coroutine)
        if settlement._task is not None:
            if self._settlements is None:
                self._settlements = [settlement]
            else:
                self._settlements.append(settlement)
        return settlement

    def ack(self) -> Settlement:
        """Deletes the message: processing succeeded.

        Like every settlement method, it settles the message when called and returns a
        :class:`Settlement` to await for SQS's confirmation (``await message.ack()``).
        """
        settler = self._begin("acked")
        return self._start("ack", settler.ack(self) if settler is not None else None)

    def retry(self, *, delay: Duration | None = None, error: BaseException | None = None) -> Settlement:
        """Retries later (after ``delay`` seconds or ``timedelta``, or the retry policy's backoff).

        The delay is at most 12 hours less a minute. With ``strategy="requeue"`` this is :meth:`requeue`, with its
        limits.

        At the last attempt (``RetryPolicy.max_attempts``), ``DeadLetterPolicy.on_exhausted`` applies instead.

        Raises:
            ConfigurationError: If ``delay`` is negative or NaN (the message stays unsettled).
            LeaseError: If the message was already settled, or, when awaited, if its visibility ran out before: another
                consumer may have it then, and it comes back by itself, without the delay.
        """
        delay = optional_seconds(delay, "delay")  # before _begin: an invalid delay settles nothing
        settler = self._begin("retried")
        return self._start("retry", settler.retry(self, delay, error) if settler is not None else None)

    def requeue(self, *, delay: Duration | None = None, error: BaseException | None = None) -> Settlement:
        """Re-enqueues a copy (attempt counter + 1) and deletes this one.

        ``delay`` is at most 900 seconds. On a FIFO queue it has no effect, and the copy goes behind the later
        messages of its group: use :meth:`retry` with the ``"visibility"`` strategy to keep the order.

        At the last attempt (``RetryPolicy.max_attempts``), ``DeadLetterPolicy.on_exhausted`` applies instead.

        Raises:
            ConfigurationError: If ``delay`` is negative or NaN (the message stays unsettled).
            LeaseError: If the message was already settled, or, when awaited, if its visibility ran out before: another
                consumer may have it then, and it comes back by itself, without the delay.
        """
        delay = optional_seconds(delay, "delay")  # before _begin: an invalid delay settles nothing
        settler = self._begin("requeued")
        return self._start("requeue", settler.requeue(self, delay, error) if settler is not None else None)

    def dead_letter(
        self, reason: str = "dead-lettered by handler", *, error: BaseException | None = None
    ) -> Settlement:
        """Forwards the message to the dead-letter queue.

        Without one, ``DeadLetterPolicy.on_missing_queue`` applies: by default the message stays in its queue.
        """
        settler = self._begin("dead_lettered")
        return self._start("dead_letter", settler.dead_letter(self, reason, error) if settler is not None else None)

    def release(self) -> Settlement:
        """Makes the message visible again immediately.

        SQS counts the receive, so it counts as an attempt: a message released at its last one is given up
        when it comes back (``DeadLetterPolicy.on_exhausted``), or may run again if it comes back to another consumer or
        before this handler has returned.

        Raises:
            LeaseError: If the message was already settled, or, when awaited, if its visibility ran out before: another
                consumer may have it then, and it comes back by itself.
        """
        settler = self._begin("released")
        return self._start("release", settler.release(self) if settler is not None else None)

    def discard(self, reason: str = "discarded by handler") -> Settlement:
        """Deletes the message without processing it."""
        settler = self._begin("discarded")
        return self._start("discard", settler.discard(self, reason) if settler is not None else None)

    def extend(self, timeout: Duration) -> Settlement:
        """Keeps the message invisible until ``timeout`` seconds from now (heartbeats do this automatically).

        That shortens its visibility timeout if more was left.

        Raises:
            ConfigurationError: If ``timeout`` is negative or NaN.
            LeaseError: If the message was already settled.
        """
        timeout = seconds(timeout, "timeout")
        if self._settled:
            raise self._already_settled()
        self._check_loop("extend")
        settler = self._settler
        return self._start("extend", settler.extend(self, timeout) if settler is not None else None)

    def __repr__(self) -> str:
        return (
            f"Message(id={self.id!r}, type={self.type!r}, queue={self.queue!r}, "
            f"receive_count={self.receive_count}, outcome={self.outcome!r})"
        )


@dataclass(slots=True)
class OutgoingMessage:
    """A message to publish, with every option. Middleware receives and may modify it.

    The message holds its own copies of ``attributes`` and ``headers``: changing them never changes
    the dicts it was created with.

    Attributes:
        body: The application object (encoded by a codec).
        type: Message type name (defaults to the name registered for the body's class).
        attributes: User message attributes (at most 100 in total, including fanferro's own).
        headers: Envelope headers (CloudEvents extension attributes; lowercase alphanumeric names).
        id: Message id (stable across retries; used for deduplication).
        time: Creation time (defaults to now).
        subject: CloudEvents ``subject``.
        source: CloudEvents ``source`` (defaults to the client's ``source``).
        data_schema: CloudEvents ``dataschema``.
        content_type: Overrides the codec's content type (for ``bytes``/``str`` bodies).
        group_id: Message group id (required for FIFO destinations).
        deduplication_id: FIFO deduplication id (defaults to ``id``). A destination with content-based
            deduplication gets none by default, and drops a message with the body of another within five
            minutes, whatever their ids.
        delay: Delivery delay in seconds or as a ``timedelta`` (standard queues only, at most 900
            seconds; kept as float seconds).
        sns_subject: SNS ``Subject`` (topics only; shown in email notifications).
        codec: Codec (or codec name) to use instead of automatic selection.
        envelope: Envelope to use instead of the destination's.
        trace_header: AWS X-Ray trace header (telemetry sends that of the current span when there is none).
    """

    body: Any
    type: str | None = None
    attributes: dict[str, AttributeInput] = field(default_factory=dict)
    headers: dict[str, HeaderValue] = field(default_factory=dict)
    id: str = field(default_factory=new_message_id)
    time: datetime | None = None
    subject: str | None = None
    source: str | None = None
    data_schema: str | None = None
    content_type: str | None = None
    group_id: str | None = None
    deduplication_id: str | None = None
    delay: Duration | None = None
    sns_subject: str | None = None
    codec: Codec | str | None = None
    envelope: Envelope | None = None
    trace_header: str | None = None

    def __repr__(self) -> str:
        # Bodies and the values of attributes and headers are application data (personal data,
        # maybe), and reprs end up in logs and in errors (a BatchFailure holds its message).
        parts = [f"<{type(self.body).__name__}>", f"type={self.type!r}", f"id={self.id!r}"]
        parts.extend(
            f"{name}={list(getattr(self, name))!r}" for name in ("attributes", "headers") if getattr(self, name)
        )
        parts.extend(f"{name}={getattr(self, name)!r}" for name in _OUTGOING_DETAILS if getattr(self, name) is not None)
        return f"OutgoingMessage({', '.join(parts)})"

    def __post_init__(self) -> None:
        # Own copies: middleware and telemetry add entries (tenant, trace context...), and the dicts
        # passed in may be shared by several messages (constants, the defaults of publish_batch).
        # None (an optional argument passed through) means none.
        self.attributes = dict(self.attributes) if self.attributes is not None else {}
        self.headers = dict(self.headers) if self.headers is not None else {}
        self.delay = optional_seconds(self.delay, "delay")


@dataclass(frozen=True, slots=True)
class PublishResult:
    """The outcome of a successful publish/send."""

    message_id: str
    """fanferro message id."""
    transport_message_id: str
    """SQS/SNS message id."""
    destination: str
    """Queue or topic name."""
    sequence_number: str | None = None
    """FIFO sequence number."""
    size: int = 0
    """Encoded size in bytes (body plus attributes)."""
    offloaded: PayloadPointer | None = None
    """Where the payload was stored when it was offloaded (claim check)."""

    @classmethod
    def from_core(cls, data: Mapping[str, Any], destination: str) -> PublishResult:
        """Converts the core receipt."""
        offloaded = data.get("offloaded")
        return cls(
            data["message_id"],
            data["transport_message_id"],
            destination,
            data.get("sequence_number"),
            data.get("size", 0),
            PayloadPointer.from_core(offloaded) if offloaded else None,
        )


_OUTGOING_DETAILS = (
    "time",
    "subject",
    "source",
    "data_schema",
    "content_type",
    "group_id",
    "deduplication_id",
    "delay",
    "sns_subject",
    "codec",
    "envelope",
    "trace_header",
)
"""The fields of an OutgoingMessage its repr shows when they are set, after the type and id."""


@dataclass(frozen=True, slots=True)
class BatchFailure:
    """A batch entry that could not be published."""

    index: int
    """Position in the input sequence."""
    message: OutgoingMessage | PreparedMessage
    """The message."""
    error: BaseException
    """Why it failed (``error.retryable`` tells whether retrying may help)."""


@dataclass(frozen=True, slots=True)
class BatchPublishResult:
    """Per-entry outcomes of a batch publish, in input order."""

    results: tuple[PublishResult | BatchFailure, ...]

    @property
    def successful(self) -> list[PublishResult]:
        """Entries that were published."""
        return [r for r in self.results if isinstance(r, PublishResult)]

    @property
    def failed(self) -> list[BatchFailure]:
        """Entries that failed."""
        return [r for r in self.results if isinstance(r, BatchFailure)]

    @property
    def ok(self) -> bool:
        """Whether every entry was published."""
        return not self.failed

    def __len__(self) -> int:
        return len(self.results)

    def raise_for_failures(self) -> None:
        """Raises :class:`fanferro.errors.BatchPublishError` if any entry failed."""
        if self.failed:
            from fanferro.errors import BatchPublishError

            first = self.failed[0].error
            raise BatchPublishError(
                f"{len(self.failed)} of {len(self.results)} messages failed to publish (first error: {first})", self
            )


def _encode_attribute(value: AttributeValue) -> dict[str, str]:
    raw = value.value
    if isinstance(raw, bytes):
        return {"data_type": value.data_type, "binary": base64.b64encode(raw).decode()}
    return {"data_type": value.data_type, "text": raw}


def _decode_attribute(data: Mapping[str, str]) -> AttributeValue:
    if "binary" in data:
        return AttributeValue(data["data_type"], base64.b64decode(data["binary"]))
    if not isinstance(data["text"], str):
        raise TypeError("an attribute's text is not text")
    return AttributeValue(data["data_type"], data["text"])


_DESTINATION_FIELDS = ("kind", "fifo", "content_based_deduplication", "max_message_size")
"""What the ``destination`` of a prepared message holds, besides the queue's ``url`` or the topic's ``arn``."""

_READABLE_VERSIONS = {1}
"""Versions of :meth:`PreparedMessage.to_dict` that this version of fanferro reads."""


@dataclass(frozen=True, slots=True)
class PreparedMessage:
    """A fully encoded message ready to be sent later, e.g. from a transactional outbox.

    Produced by ``topic.prepare(...)`` / ``queue.prepare(...)`` (codec, envelope, attributes and
    trace context applied; only the destination is looked up, or created if ``provisioning`` says so, on first
    use) and sent with ``client.publish_prepared(...)``.
    :meth:`to_json`/:meth:`from_json` round-trip it through a database column. Large payloads
    are offloaded at send time, not at prepare time, so the client that sends it needs the
    ``large_payloads`` of the one that prepared it.
    """

    destination: Mapping[str, Any]
    destination_name: str
    wire: WireMessage
    message_id: str
    message_type: str | None = None
    group_id: str | None = None
    deduplication_id: str | None = None
    delay: float | None = None
    sns_subject: str | None = None
    trace_header: str | None = None
    trace_attributes: tuple[str, ...] = ()
    """Attributes with trace context that are left out, the last one first, if the message is too large with them
    once the URL of its offloaded payload is signed."""

    def to_dict(self) -> dict[str, Any]:
        """A JSON-compatible representation."""
        body = self.wire.body
        text = self.wire.body_text
        if text is not None and not is_sqs_safe_text(text):
            # Control characters such as NUL are valid UTF-8 but not text that every store keeps
            # (PostgreSQL rejects the JSON escape of U+0000 in jsonb): such bodies go as base64.
            text = None
        data: dict[str, Any] = {
            "version": 1,
            "destination": dict(self.destination),
            "destination_name": self.destination_name,
            "body": {"text": text} if text is not None else {"base64": base64.b64encode(body).decode()},
            "attributes": {name: _encode_attribute(value) for name, value in self.wire.attributes.items()},
            "message_id": self.message_id,
            "message_type": self.message_type,
            "group_id": self.group_id,
            "deduplication_id": self.deduplication_id,
            "delay": self.delay,
            "sns_subject": self.sns_subject,
            "trace_header": self.trace_header,
        }
        if self.trace_attributes:  # rare; versions of fanferro that do not know them ignore them
            data["trace_attributes"] = list(self.trace_attributes)
        return data

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> PreparedMessage:
        """Reverses :meth:`to_dict`.

        Raises:
            ValueError: ``data`` is no prepared message, or one of a version this version of fanferro does
                not read.
        """
        try:
            version = data.get("version")
            if version in _READABLE_VERSIONS:
                return cls._read(data)
        except Exception as error:  # a field that is missing or of another type
            raise ValueError(f"not a prepared message ({type(error).__name__}: {error})") from error
        raise ValueError(f"unsupported prepared message version {version!r}")

    @classmethod
    def _read(cls, data: Mapping[str, Any]) -> PreparedMessage:
        # Checked here, where only this message fails: the core refuses the whole batch it is sent with.
        def text(name: str) -> str | None:
            value = data.get(name)
            if value is not None and not isinstance(value, str):
                raise TypeError(f"{name} is not text")
            if value is not None and not encodable(value):
                raise ValueError(f"{name} has a lone surrogate")
            return value

        destination, destination_name, message_id = data["destination"], text("destination_name"), text("message_id")
        address = {"queue": "url", "topic": "arn"}[destination["kind"]]
        if not isinstance(destination[address], str):
            raise TypeError(f"the {address} of its destination is not text")
        if unknown := destination.keys() - {address, *_DESTINATION_FIELDS}:
            raise TypeError(f"its destination has unknown fields: {', '.join(sorted(unknown))}")
        if destination_name is None or message_id is None:
            raise TypeError("destination_name and message_id are required")
        delay = data.get("delay")
        # One over the 900 seconds of SQS is read: only its own message is refused, and an outbox gives it up.
        if delay is not None and (isinstance(delay, bool) or not 0 <= delay < 2**63):
            raise ValueError("delay is not a non-negative, finite number of seconds")
        body_data = data["body"]
        body: bytes | str = body_data["text"] if "text" in body_data else base64.b64decode(body_data["base64"])
        attributes = {name: _decode_attribute(value) for name, value in data.get("attributes", {}).items()}
        return cls(
            destination=dict(destination),
            destination_name=destination_name,
            wire=WireMessage(body, attributes),
            message_id=message_id,
            message_type=text("message_type"),
            group_id=text("group_id"),
            deduplication_id=text("deduplication_id"),
            delay=delay,
            sns_subject=text("sns_subject"),
            trace_header=text("trace_header"),
            trace_attributes=tuple(name for name in data.get("trace_attributes", ()) if name in attributes),
        )

    def to_json(self) -> str:
        """Serializes to a JSON string."""
        return json.dumps(self.to_dict(), separators=(",", ":"))

    @classmethod
    def from_json(cls, text: str | bytes) -> PreparedMessage:
        """Parses :meth:`to_json` output.

        Raises:
            ValueError: ``text`` is no prepared message, or one of a version this version of fanferro does
                not read.
        """
        try:
            data = json.loads(text)
        except (TypeError, RecursionError) as error:
            raise ValueError(f"not a prepared message ({type(error).__name__}: {error})") from error
        return cls.from_dict(data)

    @property
    def fifo_group(self) -> str | None:
        """The FIFO message group that orders this message, or ``None`` for a standard destination.

        A string ``"<kind>:<destination name>:<group id>"``, e.g. ``"queue:orders.fifo:customer-7"``.
        Outbox stores that several relays share claim the records of one such group exclusively
        (see :meth:`fanferro.outbox.OutboxStore.claim_batch`): store it in a column next to the
        message.
        """
        if not self.destination.get("fifo"):
            return None
        return f"{self.destination.get('kind', 'queue')}:{self.destination_name}:{self.group_id or ''}"

    def core_entry(self) -> dict[str, Any]:
        """The batch entry passed to the core."""
        return {
            "wire": self.wire,
            "message_id": self.message_id,
            "group_id": self.group_id,
            "deduplication_id": self.deduplication_id,
            "delay": self.delay,
            "subject": self.sns_subject,
            "trace_header": self.trace_header,
            "trace_attributes": self.trace_attributes,
        }


def ensure_sequence[T](value: T | Sequence[T]) -> list[T]:
    """Wraps a single value in a list (strings count as single values)."""
    if isinstance(value, Sequence) and not isinstance(value, str | bytes):
        return list(value)
    return [value]  # type: ignore[list-item]
