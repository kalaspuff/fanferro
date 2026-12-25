"""Handles to topics, queues and subscriptions.

Handles are declared on a :class:`fanferro.Client` (``client.topic(...)``, ``client.queue(...)``,
``client.subscription(...)``) and resolved lazily according to their provisioning policy - on
first use, or up front with ``await client.provision()``.
"""

from __future__ import annotations

import asyncio
import contextlib
import enum
import time
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal, Unpack

from fanferro._core import (
    AttributeValue,
    AwsNotificationsEnvelope,
    MetadataProtobufEnvelope,
    Payload,
    TomodachiJSONEnvelope,
    TomodachiProtobufEnvelope,
    Transport,
    is_sqs_safe_text,
)
from fanferro._utils import Duration, LoopLocal, encodable, optional_seconds, seconds
from fanferro.envelopes import default_envelopes
from fanferro.envelopes.compat import _outgoing_metadata
from fanferro.errors import (
    ConfigurationError,
    DeleteMessagesError,
    FanferroError,
    MessageTooLargeError,
    RedriveError,
    ResourceUnavailableError,
    ShutdownError,
    ValidationError,
)
from fanferro.events import EventKind
from fanferro.messages import (
    MAX_ATTRIBUTES,
    BatchFailure,
    BatchPublishResult,
    OutgoingMessage,
    PreparedMessage,
    PublishResult,
    to_attribute_value,
)
from fanferro.middleware import PrepareNext, PublishContext, chain_publish
from fanferro.provisioning import (
    DEFAULT_DEAD_LETTER_ATTRIBUTES,
    DeadLetterQueue,
    Provisioning,
    ProvisioningReport,
    QueueAttributes,
    QueueInfo,
    SubscriptionInfo,
    TopicAttributes,
    TopicInfo,
    attributes_to_aws,
)
from fanferro.redrive import DeleteMessagesResult, PeekedMessage, RedriveResult
from fanferro.stats import QueueCounts
from fanferro.telemetry import monotonic

if TYPE_CHECKING:
    from fanferro._core import CoreClient, WireMessage
    from fanferro.client import Client
    from fanferro.codecs import Codec
    from fanferro.consumer import Consumer
    from fanferro.envelopes import Envelope
    from fanferro.options import ConsumerOptions, QueuePublishOptions, SubscriptionOptions, TopicPublishOptions
    from fanferro.payloads import LargePayloads
    from fanferro.routing import AnyHandler, Router

__all__ = ["Queue", "Subscription", "Topic"]


class _Unset(enum.Enum):
    """Marks an option left unset where ``None`` is a setting of its own (``large_payloads=None``)."""

    UNSET = "unset"

    def __repr__(self) -> str:
        return "<unset>"


_UNSET: Final = _Unset.UNSET
_RETRY_AFTER_FAILURE = (1.0, 60.0)
MAX_MESSAGE_SIZE = {"queue": 1024 * 1024, "topic": 256 * 1024}
"""The size limit of a destination whose own is not known, as the core has it."""
_MAX_URL_LENGTH = 8192
"""The longest presigned URL that a pointer is read with, as the core has it."""
_NO_NAMES: frozenset[str] = frozenset()
_DESTINATION_ENVELOPES = (TomodachiJSONEnvelope, TomodachiProtobufEnvelope, MetadataProtobufEnvelope)
"""Envelopes whose layout depends on the destination (``wrap_for(payload, kind, name)``)."""

type GroupId = str | Callable[[OutgoingMessage], str]
"""A FIFO message group id, or a function deriving it from the message."""


_PLAIN_BODIES = (str, bytes, bytearray, memoryview, int, float, bool, dict, list, tuple, type(None))


def _structured(body: Any) -> bool:
    return not isinstance(body, _PLAIN_BODIES)


def _is_text(body: bytes) -> bool:
    """Whether the transport sends ``body`` as it is (no base64 and no encoding attribute)."""
    try:
        return is_sqs_safe_text(body.decode())
    except UnicodeDecodeError:
        return False


class _Resource:
    """Shared resolution logic (lookup/verify/create with failure modes and back-off)."""

    @property
    def kind(self) -> Literal["queue", "topic", "subscription"]:
        """The resource kind."""
        raise NotImplementedError

    def __init__(self, client: Client, name: str, provisioning: Provisioning | None) -> None:
        self._client = client
        self.name = name
        self._provisioning = provisioning
        self._info: Any = None
        self._lock: LoopLocal[asyncio.Lock] = LoopLocal(asyncio.Lock)
        self._failures = 0
        self._retry_at = 0.0
        self._last_error: BaseException | None = None
        self.last_report: ProvisioningReport | None = None
        """The most recent provisioning report (after resolution)."""
        # What the resolution of another resource (a queue provisioning its dead-letter queue)
        # settled for this one, while client.provision() waits for it instead of resolving again.
        self._adopted: ProvisioningReport | BaseException | None = None

    @property
    def provisioning(self) -> Provisioning:
        """The effective provisioning policy."""
        return self._provisioning or self._client.provisioning

    @property
    def resolved(self) -> bool:
        """Whether the resource has been resolved."""
        return self._info is not None

    async def _provision(self) -> Any:  # pragma: no cover - implemented by subclasses
        raise NotImplementedError

    async def _resolve(self, *, force: bool = False) -> Any:
        if self._info is not None and not force:
            return self._info
        async with self._lock.get():
            if self._info is not None and not force:
                return self._info
            if not force and time.monotonic() < self._retry_at:
                raise ResourceUnavailableError(
                    f"{self.kind} {self.name!r} is unavailable (retrying resolution shortly): {self._last_error}"
                )
            try:
                info = await self._provision()
            except Exception as error:  # not a cancellation: the caller went away, nothing failed
                self._note_failure(error)
                raise
            if info is None:
                error = ResourceUnavailableError(f"{self.kind} {self.name!r} is not available")
                self._note_failure(error)
                raise error
            self._info = info
            self._failures = 0
            self._retry_at = 0.0
            return info

    def _note_failure(self, error: BaseException) -> None:
        self._failures += 1
        self._last_error = error
        initial, maximum = _RETRY_AFTER_FAILURE
        self._retry_at = time.monotonic() + min(maximum, initial * 2 ** (self._failures - 1))

    def _record(self, report: ProvisioningReport) -> None:
        # Assigned here, not in the subclasses: an attribute assigned in a subclass is a declaration
        # of its own there, which type checkers may infer differently (pyright --verifytypes).
        self.last_report = report

    def _reset(self) -> None:
        self._info = None
        self._failures = 0
        self._retry_at = 0.0


class _Destination(_Resource):
    """Publishing logic shared by topics and queues."""

    def __init__(
        self,
        client: Client,
        name: str,
        provisioning: Provisioning | None,
        *,
        envelope: Envelope | None,
        large_payloads: LargePayloads | _Unset | None,
        group_id: GroupId | None,
        codec: Codec | str | None,
    ) -> None:
        super().__init__(client, name, provisioning)
        if large_payloads is not None and large_payloads is not _UNSET:
            large_payloads.bucket_name(client.bucket_prefix)  # fail fast on a name S3 rejects
        self._envelope = envelope
        self._large_payloads = large_payloads
        self._group_id = group_id
        if isinstance(codec, str):
            client.codecs.by_name(codec)  # fail fast on a codec name that is not registered
        self._codec = codec
        self._transport: Transport | None = None
        self._destination_cache: tuple[Any, dict[str, Any]] | None = None
        if client._core_client is not None:
            self._add_own_payload_bucket(client._core_client)
        self._native_destination_cache: tuple[Mapping[str, Any], Any] | None = None
        self._pending_subscriptions: list[Subscription] = []
        """Subscriptions of this topic declared after the client provisioned, resolved before publishing."""

    async def _resolve_pending_subscriptions(self) -> None:
        """Resolves subscriptions declared after the client provisioned, so the next message reaches them.

        A subscription that is unavailable (its provisioning policy logs the failure) stays pending
        and is tried again, after the usual back-off, by a later publish.
        """
        for subscription in list(self._pending_subscriptions):
            with contextlib.suppress(ResourceUnavailableError):
                await subscription.resolve()
        self._pending_subscriptions = [s for s in self._pending_subscriptions if not s.resolved]

    @property
    def kind(self) -> Literal["queue", "topic"]:  # pragma: no cover - implemented by subclasses
        """The resource kind."""
        raise NotImplementedError

    @property
    def envelope(self) -> Envelope:
        """The envelope used for publishing."""
        return self._envelope or self._client.envelope

    @property
    def large_payloads(self) -> LargePayloads | None:
        """Effective large payload settings."""
        return self._client.large_payloads if self._large_payloads is _UNSET else self._large_payloads

    @property
    def fifo(self) -> bool:
        """Whether the destination is FIFO (``.fifo`` suffix)."""
        return self.name.endswith(".fifo")

    def _destination(self, info: Any) -> dict[str, Any]:  # pragma: no cover - implemented by subclasses
        raise NotImplementedError

    def _destination_for(self, info: Any) -> dict[str, Any]:
        """The core destination of ``info``, built once per resolved resource (read-only)."""
        cache = self._destination_cache
        if cache is None or cache[0] is not info:
            cache = self._destination_cache = (info, self._destination(info))
        return cache[1]

    def _native_destination(self, core: Any, destination: Mapping[str, Any]) -> Any:
        """The core's converted ``destination``.

        Converted once for this resource's own destination (what :meth:`_destination_for` returns),
        on every call for any other mapping.
        """
        cache = self._native_destination_cache
        if cache is not None and cache[0] is destination:
            return cache[1]
        native = core.destination(destination)
        own = self._destination_cache
        if own is not None and own[1] is destination:
            self._native_destination_cache = (destination, native)
        return native

    def _add_own_payload_bucket(self, core: CoreClient) -> None:
        """Allows the client's consumers to read payloads in this destination's own bucket.

        As they do in the client's bucket, while ``PayloadFetch.allowed_buckets`` is unset.
        """
        if self._large_payloads is not _UNSET and self._large_payloads is not None:
            settings = self._large_payloads
            core.add_own_payload_bucket(settings.bucket_name(self._client.bucket_prefix), settings.bucket_owner)

    async def _transport_for(self) -> Transport | None:
        if self._large_payloads is _UNSET:
            return None
        if self._transport is None:
            core = await self._client._core()
            settings = self.large_payloads
            self._transport = core.transport(
                settings.to_core(self._client.bucket_prefix) if settings is not None else None
            )
        return self._transport

    def _message(self, body: Any, options: Mapping[str, Any]) -> OutgoingMessage:
        if isinstance(body, OutgoingMessage):
            if options:
                raise TypeError(
                    f"publish options ({', '.join(options)}) cannot be given with an OutgoingMessage: "
                    "set them on the message instead"
                )
            return body
        try:
            return OutgoingMessage(body=body, **options)
        except TypeError as error:
            raise TypeError(f"invalid publish option: {error}") from None

    async def _encode(self, context: PublishContext, info: Any) -> PreparedMessage:
        return self._encode_now(context.message, info)

    def _encode_now(self, message: OutgoingMessage, info: Any) -> PreparedMessage:
        wire, message_type, trace_header, trace_attributes = self._encode_wire(message)
        return PreparedMessage(
            destination=self._destination_for(info),
            destination_name=self.name,
            wire=wire,
            message_id=message.id,
            message_type=message_type,
            group_id=message.group_id,
            deduplication_id=message.deduplication_id,
            # Middleware may have set a timedelta after the message was created.
            delay=optional_seconds(message.delay, "delay"),
            sns_subject=message.sns_subject,
            trace_header=trace_header,
            trace_attributes=trace_attributes,
        )

    def _encode_wire(self, message: OutgoingMessage) -> tuple[WireMessage, str | None, str | None, tuple[str, ...]]:
        """Encodes and wraps ``message`` (setting its group id).

        Returns its wire message, type and AWS trace header, and the attributes that the core leaves out again if
        the message is too large with them (``PreparedMessage.trace_attributes``).
        """
        client = self._client
        if message.group_id is None and self._group_id is not None:
            message.group_id = self._group_id(message) if callable(self._group_id) else self._group_id
        if self.fifo and not message.group_id:
            raise ValidationError(f"publishing to FIFO {self.kind} {self.name!r} requires group_id")
        _refuse_unencodable_text(message)
        envelope = message.envelope or self.envelope
        # AWS services send their notifications without trace context (and without attributes):
        # those sent as they do (tests that put S3 or EventBridge events on a queue) carry none, so
        # their consumer's span does not join the sender's trace.
        #
        # What inject() adds is of this send only, also when it fails: the application may send the message again.
        own_headers = frozenset(message.headers) if message.headers else _NO_NAMES
        own_trace_header = message.trace_header
        trace_attributes = (
            None if isinstance(envelope, AwsNotificationsEnvelope) else client._telemetry.inject(message, envelope)
        )
        trace_headers = message.headers.keys() - own_headers if len(message.headers) > len(own_headers) else _NO_NAMES
        headers, data_schema = message.headers, message.data_schema
        trace_header, message.trace_header = message.trace_header, own_trace_header
        if trace_headers:
            headers = dict(headers)
            for name in trace_headers:
                del message.headers[name]
        codec = message.codec if message.codec is not None else self._codec
        if isinstance(codec, str):
            codec = client.codecs.by_name(codec)
        encoded = client.codecs.encode(message.body, codec)
        message_type = message.type
        if message_type is None and _structured(message.body):
            message_type = client.types.name_of(message.body)
        content_type = message.content_type or encoded.content_type
        if isinstance(envelope, MetadataProtobufEnvelope):
            headers, data_schema = _outgoing_metadata(envelope, message.body, content_type, headers, data_schema)
        payload = Payload(
            encoded.data,
            content_type=content_type,
            message_type=message_type,
            id=message.id,
            time=message.time,
            source=message.source or client.source,
            subject=message.subject,
            data_schema=data_schema,
            headers=headers,
        )
        wire = self._wrap(payload, envelope)
        attributes: dict[str, AttributeValue] | None = None
        if message.attributes or trace_attributes:
            attributes = dict(wire.attributes)
            for name, value in message.attributes.items():
                if name.startswith("fanferro."):
                    raise ValidationError(f"attribute {name!r} uses the reserved 'fanferro.' prefix")
                attributes[name] = to_attribute_value(value)
            if trace_attributes:
                self._add_trace_attributes(attributes, trace_attributes, wire.body, trace_header)
            wire = wire.replace(attributes=attributes)
        droppable: tuple[str, ...] = ()
        if trace_attributes or trace_headers:
            if attributes is None:
                attributes = dict(wire.attributes)
            wire, droppable = self._fit_trace(
                wire, attributes, trace_attributes or {}, trace_headers, trace_header, message, payload, envelope
            )
        return wire, message_type, trace_header, droppable

    def _wrap(self, payload: Payload, envelope: Envelope) -> WireMessage:
        if isinstance(envelope, _DESTINATION_ENVELOPES):
            # The topic as tomodachi names it: without the prefix (its aws_sns_sqs.topic_prefix).
            return envelope.wrap_for(payload, self.kind, self.name.removeprefix(self._client.topic_prefix))
        return envelope.wrap(payload)

    def _add_trace_attributes(
        self,
        attributes: dict[str, AttributeValue],
        trace: dict[str, str],
        body: bytes,
        trace_header: str | None,
    ) -> None:
        """Adds the trace context attributes that fit into the attribute limit.

        Propagation must never make a message fail that would be sent without it: ``tracestate``
        (and other keys) go first, ``traceparent`` last, with a ``config.warning`` the first time
        for this destination. One slot stays free when the transport may need one (the encoding
        of a binary body, the pointer of an offloaded payload).
        """
        free = MAX_ATTRIBUTES - len(attributes)
        if len(trace) > free - 1 and (self.large_payloads is not None or not _is_text(body)):
            free -= 1
        for key, value in trace.items():
            if free <= 0:
                break
            attributes[key] = AttributeValue.string(value)
            free -= 1
        dropped = [key for key in trace if key not in attributes]
        if dropped and len(attributes) <= MAX_ATTRIBUTES:
            self._client._warn_of_trace_left_out(
                self.kind,
                self.name,
                dropped,
                trace_header,
                f"a message carries at most {MAX_ATTRIBUTES} attributes",
                "the attributes",
            )

    def _fit_trace(
        self,
        wire: WireMessage,
        attributes: dict[str, AttributeValue],
        trace: dict[str, str],
        headers: Collection[str],
        trace_header: str | None,
        message: OutgoingMessage,
        payload: Payload,
        envelope: Envelope,
    ) -> tuple[WireMessage, tuple[str, ...]]:
        """Takes the trace context out again as far as it takes the message over the destination's size limit.

        First the ``headers`` that it added to the envelope (attributes, where there are any, say the same), then the
        attributes, ``traceparent`` last of each. A message that is too large without them keeps them: it is refused,
        and its error tells the size.

        The length of a presigned URL is known once the payload is uploaded. The attributes that may have to go for
        it are returned, for the core to leave out then.
        """
        core, info = self._client._core_client, self._info
        if core is None or info is None:
            return wire, ()
        limit = info.max_message_size or MAX_MESSAGE_SIZE[self.kind]
        # The exact size takes the transport's encoding: asked only of messages that may come near the limit. What
        # is offloaded leaves a pointer, whose length is mostly that of the object's key.
        body, near, payloads, pointer = 2 * len(wire.body), limit, self.large_payloads, 4096
        if payloads is not None:
            if payloads.reference != "s3":
                pointer += _MAX_URL_LENGTH
            if payloads.max_bytes is not None and body > payloads.max_bytes:
                # It may be too large to be offloaded, which the trace may make it.
                body, near = max(body, pointer), min(limit, payloads.threshold)
            else:
                body = pointer
        beside = sum(
            len(name) + 4 * len(str(value.value)) + len(value.data_type) + 64 for name, value in attributes.items()
        )
        if body + beside <= near:
            return wire, ()
        added = [key for key in trace if key in attributes and key not in message.attributes]
        carried = sorted(headers, key=lambda name: (name != "traceparent", name))
        kept = dict(payload.headers)
        dropped: list[str] = []
        fitting = wire
        while (offloaded := self._is_offloaded(core, info, fitting, message)) is None:
            if carried:
                dropped.append(carried.pop())
                del kept[dropped[-1]]
                fitting = self._wrap(payload.replace(headers=kept), envelope).replace(attributes=attributes)
            elif added:
                dropped.append(added.pop())
                del attributes[dropped[-1]]
                fitting = fitting.replace(attributes=attributes)
            else:
                return wire, ()
        # Left out for the size as it is, or as it may be once the URL is signed.
        reason = f"it would be larger than {limit} bytes" if dropped else f"it may be larger than {limit} bytes"
        tight = offloaded and payloads is not None and payloads.reference != "s3" and pointer + beside > limit
        if tight and carried:
            # What the envelope carries cannot be taken out once the payload is uploaded. It takes no room there,
            # unless it is the reason for a pointer, or for one more digit in the size that the pointer tells.
            for name in carried:
                del kept[name]
            bare = self._wrap(payload.replace(headers=kept), envelope)
            untraced = {name: value for name, value in attributes.items() if name not in added}
            if len(str(len(bare.body))) != len(str(len(fitting.body))) or not self._is_offloaded(
                core, info, bare.replace(attributes=untraced), message
            ):
                dropped.extend(reversed(carried))
                carried.clear()
                fitting = bare.replace(attributes=attributes)
        lost = [key for key in dict.fromkeys(reversed(dropped)) if key not in added and key not in carried]
        if lost:
            self._client._warn_of_trace_left_out(self.kind, self.name, lost, trace_header, reason, "the size")
        return fitting, tuple(added) if tight else ()

    def _is_offloaded(self, core: CoreClient, info: Any, wire: WireMessage, message: OutgoingMessage) -> bool | None:
        """Whether the core offloads the payload of ``wire`` when it sends it, ``None`` if ``wire`` is too large."""
        try:
            return core.check(
                self._native_destination(core, self._destination_for(info)),
                wire,
                message.id,
                group_id=message.group_id,
                deduplication_id=message.deduplication_id,
                transport=self._transport,
            )
        except MessageTooLargeError:
            return None
        except FanferroError:
            return False  # refused for something else, with or without the trace

    async def _prepare_message(
        self, message: OutgoingMessage, info: Any, failed: list[OutgoingMessage] | None = None
    ) -> PreparedMessage:
        """Runs the publish middleware and encodes.

        ``failed`` gets what the middleware had made of the message where it failed.
        """
        if not self._client.publish_middleware:
            return self._encode_now(message, info)
        context = PublishContext(message=message, destination=self.name, kind=self.kind, fifo=self.fifo)  # type: ignore[arg-type]
        middleware = self._client.publish_middleware

        async def final(ctx: PublishContext) -> PreparedMessage:
            if failed is not None and isinstance(ctx.message, OutgoingMessage):
                failed.append(ctx.message)  # a middleware may still fail with what comes back, or return nothing
            return await self._encode(ctx, info)

        if failed is not None:

            async def note(ctx: PublishContext, call_next: PrepareNext) -> PreparedMessage:
                failed.clear()  # of a call that a middleware makes again
                try:
                    return await call_next(ctx)
                except Exception:
                    # Here, as the middleware before may put another message back; it may also have passed on anything.
                    given: object = getattr(ctx, "message", None)
                    if not failed and isinstance(given, OutgoingMessage):
                        failed.append(given)
                    raise

            middleware = [note, *(step for item in middleware for step in (item, note))]
        return await chain_publish(middleware, final)(context)

    async def _prepare(self, body: Any, options: Mapping[str, Any]) -> PreparedMessage:
        message = self._message(body, options)
        info = await self._resolve()
        if self._pending_subscriptions:
            await self._resolve_pending_subscriptions()
        client = self._client
        core = client._core_client if client._core_client is not None else await client._core()
        transport = await self._transport_for()
        prepared = await self._prepare_message(message, info)
        core.check(
            self._native_destination(core, prepared.destination),
            prepared.wire,
            prepared.message_id,
            group_id=prepared.group_id,
            deduplication_id=prepared.deduplication_id,
            delay=prepared.delay,
            subject=prepared.sns_subject,
            trace_header=prepared.trace_header,
            transport=transport,
        )
        return prepared

    async def _publish(self, body: Any, options: Mapping[str, Any]) -> PublishResult:
        message = self._message(body, options)
        client = self._client
        info = self._info if self._info is not None else await self._resolve()
        if self._pending_subscriptions:
            await self._resolve_pending_subscriptions()
        started = monotonic()
        core = client._core_client if client._core_client is not None else await client._core()
        transport = None if self._large_payloads is _UNSET else await self._transport_for()
        with client._telemetry.publish_span(self.name, self.kind, message.id) as span:
            try:
                if client.publish_middleware:
                    prepared = await self._prepare_message(message, info)
                    destination = prepared.destination
                    wire, message_id, message_type = prepared.wire, prepared.message_id, prepared.message_type
                    group_id, deduplication_id = prepared.group_id, prepared.deduplication_id
                    delay, sns_subject, trace_header = prepared.delay, prepared.sns_subject, prepared.trace_header
                    trace_attributes = prepared.trace_attributes
                else:
                    # Without middleware nothing reads a PreparedMessage: pass the fields directly.
                    wire, message_type, trace_header, trace_attributes = self._encode_wire(message)
                    destination = self._destination_for(info)
                    message_id, group_id, deduplication_id = message.id, message.group_id, message.deduplication_id
                    delay = optional_seconds(message.delay, "delay")  # may have been changed after creation
                    sns_subject = message.sns_subject
                receipt = await core.publish(
                    self._native_destination(core, destination),
                    wire,
                    message_id,
                    group_id=group_id,
                    deduplication_id=deduplication_id,
                    delay=delay,
                    subject=sns_subject,
                    trace_header=trace_header,
                    trace_attributes=trace_attributes,
                    transport=transport,
                )
            except Exception as error:
                duration = monotonic() - started
                client._telemetry.mark_error(span, error)
                client._telemetry.record_publish(self.name, self.kind, duration, 1, error)
                client.events.emit(
                    EventKind.PUBLISH_FAILED,
                    f"failed to publish to {self.kind} {self.name}",
                    exception=error,
                    destination=self.name,
                    kind=self.kind,
                    message_id=message.id,
                    message_type=message.type,
                )
                client._drain_core_events()
                raise
        if receipt["trace_left_out"]:
            client._warn_of_trace_size(destination, self.name, wire, receipt, trace_header)
        result = PublishResult.from_core(receipt, self.name)
        duration = monotonic() - started
        client._telemetry.record_publish(self.name, self.kind, duration, 1, None)
        if client.events.is_enabled(EventKind.PUBLISH_SUCCEEDED):
            client.events.emit(
                EventKind.PUBLISH_SUCCEEDED,
                f"published to {self.kind} {self.name}",
                destination=self.name,
                kind=self.kind,
                message_id=result.message_id,
                transport_message_id=result.transport_message_id,
                message_type=message_type,
                size=result.size,
                offloaded=result.offloaded is not None,
                duration=round(duration, 6),
            )
        client._drain_core_events()
        return result

    def _group_of(self, message: OutgoingMessage) -> str | None:
        """The FIFO group of a message that failed, maybe before it was given its declared one."""
        declared = self._group_id
        if message.group_id is not None:
            return message.group_id
        if not callable(declared):
            return declared
        try:
            return declared(message)
        except Exception:  # noqa: BLE001 - reported already: it is what failed
            return None

    async def _publish_batch(
        self, messages: Iterable[Any], raise_on_failure: bool, defaults: Mapping[str, Any]
    ) -> BatchPublishResult:
        outgoing = [m if isinstance(m, OutgoingMessage) else self._message(m, defaults) for m in messages]
        if not outgoing:
            return BatchPublishResult(())
        client = self._client
        info = await self._resolve()
        if self._pending_subscriptions:
            await self._resolve_pending_subscriptions()
        core = await client._core()
        transport = await self._transport_for()
        started = monotonic()
        results: list[PublishResult | BatchFailure | None] = [None] * len(outgoing)
        with client._telemetry.publish_span(self.name, self.kind, None, batch_size=len(outgoing)) as span:
            entries: list[tuple[int, PreparedMessage]] = []
            prepare_now = not client.publish_middleware
            # As in the core, which does not see what fails here: a FIFO group's messages after one that failed are
            # not sent, so that sending it again does not put it after them.
            failed_groups: dict[str, Exception] = {}
            for index, message in enumerate(outgoing):
                failed: list[OutgoingMessage] | None = [] if self.fifo else None
                try:
                    if prepare_now:
                        prepared = self._encode_now(message, info)
                    else:
                        prepared = await self._prepare_message(message, info, failed)
                    group = prepared.group_id
                except Exception as error:  # noqa: BLE001 - deliberate catch-all; the error is reported, never swallowed silently
                    results[index] = BatchFailure(index, message, error)
                    if self.fifo and isinstance(group := self._group_of(failed[0] if failed else message), str):
                        failed_groups.setdefault(group, error)
                else:
                    if isinstance(group, str) and group in failed_groups:
                        results[index] = BatchFailure(index, message, failed_groups[group])
                    else:
                        entries.append((index, prepared))
            if entries:
                try:
                    receipts = await core.publish_batch(
                        self._native_destination(core, self._destination_for(info)),
                        [prepared.core_entry() for _, prepared in entries],
                        transport=transport,
                    )
                except Exception as error:  # noqa: BLE001 - deliberate catch-all; the error is reported, never swallowed silently
                    receipts = [error] * len(entries)
                for (index, prepared), receipt in zip(entries, receipts, strict=True):
                    if isinstance(receipt, BaseException):
                        results[index] = BatchFailure(index, outgoing[index], receipt)
                    else:
                        if receipt["trace_left_out"]:
                            client._warn_of_trace_size(
                                prepared.destination, self.name, prepared.wire, receipt, prepared.trace_header
                            )
                        results[index] = PublishResult.from_core(receipt, self.name)
            errors = [result.error for result in results if isinstance(result, BatchFailure)]
            client._telemetry.mark_failed_entries(span, errors, len(outgoing))
        batch = BatchPublishResult(tuple(r for r in results if r is not None))
        duration = monotonic() - started
        if batch.successful:
            client._telemetry.record_publish(self.name, self.kind, duration, len(batch.successful), None)
            if client.events.is_enabled(EventKind.PUBLISH_SUCCEEDED):
                client.events.emit(
                    EventKind.PUBLISH_SUCCEEDED,
                    f"published {len(batch.successful)} messages to {self.kind} {self.name}",
                    destination=self.name,
                    kind=self.kind,
                    count=len(batch.successful),
                    duration=round(duration, 6),
                )
        for failure in batch.failed:
            client._telemetry.record_publish(self.name, self.kind, duration, 1, failure.error)
            client.events.emit(
                EventKind.PUBLISH_FAILED,
                f"failed to publish batch entry {failure.index} to {self.kind} {self.name}",
                exception=failure.error,
                destination=self.name,
                kind=self.kind,
                index=failure.index,
                message_id=getattr(failure.message, "id", None),
            )
        client._drain_core_events()
        if raise_on_failure:
            batch.raise_for_failures()
        return batch


class Topic(_Destination):
    """An SNS topic. Its ``name`` is the AWS name, including the client's ``topic_prefix``."""

    @property
    def kind(self) -> Literal["topic"]:
        """``"topic"``."""
        return "topic"

    def __init__(
        self,
        client: Client,
        name: str,
        *,
        arn: str | None = None,
        attributes: TopicAttributes | Mapping[str, str] | None = None,
        tags: Mapping[str, str] | None = None,
        provisioning: Provisioning | None = None,
        envelope: Envelope | None = None,
        large_payloads: LargePayloads | _Unset | None = _UNSET,
        group_id: GroupId | None = None,
        codec: Codec | str | None = None,
    ) -> None:
        super().__init__(
            client,
            name,
            provisioning,
            envelope=envelope,
            large_payloads=large_payloads,
            group_id=group_id,
            codec=codec,
        )
        self._arn = arn
        self.attributes: dict[str, str] = attributes_to_aws(attributes)
        self.tags: dict[str, str] = dict(tags or {})

    def _spec(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "arn": self._arn,
            "attributes": self.attributes,
            "tags": self.tags,
            "policy": self.provisioning.to_core(),
        }

    def _settings(self) -> dict[str, Any]:
        """What the declaration set (compared when the topic is declared again)."""
        return {
            "arn": self._arn,
            "attributes": self.attributes,
            "tags": self.tags,
            "provisioning": self._provisioning,
            "envelope": self._envelope,
            "group_id": self._group_id,
            "codec": self._codec,
            "large_payloads": self._large_payloads,
        }

    async def _provision(self) -> TopicInfo | None:
        report = await self._client._ensure("topic", self._spec())
        self._record(report)
        return await self._client._settle_report(report, self.provisioning)  # type: ignore[return-value]

    async def resolve(self, *, force: bool = False) -> TopicInfo:
        """Resolves the topic per its provisioning policy (cached)."""
        return await self._resolve(force=force)

    @property
    def arn(self) -> str:
        """The topic ARN (requires the topic to be resolved)."""
        if self._info is None:
            if self._arn:
                return self._arn
            raise ResourceUnavailableError(f"topic {self.name!r} has not been resolved yet; await topic.resolve()")
        return self._info.arn

    def _destination(self, info: TopicInfo) -> dict[str, Any]:
        return {
            "kind": "topic",
            "arn": info.arn,
            "fifo": info.fifo,
            "content_based_deduplication": info.content_based_deduplication,
            "max_message_size": info.max_message_size,
        }

    async def publish(self, body: Any, /, **options: Unpack[TopicPublishOptions]) -> PublishResult:
        """Publishes one message.

        Args:
            body: The application object (pydantic model, dataclass, protobuf message, dict, str,
                bytes...) or a fully specified :class:`fanferro.OutgoingMessage`.
            **options: :class:`fanferro.OutgoingMessage` fields (:class:`fanferro.TopicPublishOptions`):
                ``type``, ``attributes``, ``headers``, ``id``, ``time``, ``subject``, ``source``,
                ``data_schema``, ``content_type``, ``group_id``, ``deduplication_id``, ``codec``,
                ``envelope``, ``trace_header``, ``sns_subject`` (shown in email notifications).
                Not with an :class:`~fanferro.OutgoingMessage`, which holds them itself.

        Returns:
            The message ids and, for offloaded payloads, where the payload was stored.

        Raises:
            TypeError: An option is unknown, or options were given with an ``OutgoingMessage``.
        """
        return await self._publish(body, options)

    async def prepare(self, body: Any, /, **options: Unpack[TopicPublishOptions]) -> PreparedMessage:
        """Encodes a message without sending it (e.g. to store it in a transactional outbox).

        Accepts the same options as :meth:`publish`. Send it later with ``client.publish_prepared``.
        What :meth:`publish` refuses before it calls AWS is refused here, so that a message that this client
        could never send fails before it is stored: for its size, attributes, group id, deduplication id or
        delay. The size limit is the destination's, and only a client with ``large_payloads`` takes messages
        over it. The payload is uploaded when the message is published, so the client that does that (the
        one of an outbox relay) needs the same ``large_payloads``.

        What this client does not know passes, and shows only when the message is published: what AWS
        refuses (a permission, a destination or bucket that is gone), a destination's lower size limit that was not
        looked up (``Provisioning.assume()``, which takes the ``max_message_size`` you declare, or else 256 KiB
        for a topic and 1 MiB for a queue, as a publish does), and a presigned URL that makes the pointer to a
        payload too long (``LargePayloads(reference="url")``).

        Raises:
            MessageTooLargeError: The message is over the size limit and this client does not offload it, or its
                payload is over ``LargePayloads.max_bytes``.
            EncodeError: No codec could encode the body.
            ProvisioningError: The destination does not exist, or could not be looked up.
            ResourceUnavailableError: The same in the failure modes ``"log"`` and ``"ignore"``, or soon after a
                failed lookup.
            ValidationError: The message could not be published for another reason.
        """
        return await self._prepare(body, options)

    async def publish_batch(
        self,
        messages: Iterable[Any],
        /,
        *,
        raise_on_failure: bool = True,
        **defaults: Unpack[TopicPublishOptions],
    ) -> BatchPublishResult:
        """Publishes many messages with batch API calls (10 per call), retrying failed entries.

        Args:
            messages: Bodies or :class:`fanferro.OutgoingMessage` objects.
            raise_on_failure: Raise :class:`fanferro.errors.BatchPublishError` if any entry failed
                (the others were still published). With ``False``, inspect ``result.failed``.
                (``client.publish_prepared_batch`` defaults to ``False``.)
            **defaults: Options applied to the plain bodies (as for :meth:`publish`); an
                ``OutgoingMessage`` keeps its own.
        """
        return await self._publish_batch(messages, raise_on_failure, defaults)

    def subscribe(self, queue: Queue | str, **options: Unpack[SubscriptionOptions]) -> Subscription:
        """Declares a subscription of ``queue`` to this topic (see :meth:`fanferro.Client.subscription`)."""
        return self._client.subscription(self, queue, **options)

    async def get_attributes(self) -> dict[str, str]:
        """Reads the topic attributes from SNS."""
        info = await self.resolve()
        core = await self._client._core()
        return await core.topic_attributes(info.arn)

    async def delete(self) -> None:
        """Deletes the topic (teardown/tests)."""
        info = await self.resolve()
        core = await self._client._core()
        await core.delete_topic(info.arn)
        self._reset()
        self._client._drain_core_events()

    def __repr__(self) -> str:
        return f"Topic({self.name!r})"


def queue_of_url(url: str) -> tuple[str, str]:
    """The account id and queue name that end a queue URL (the account is ``""`` when there is none)."""
    *_, account, name = ("", *url.split("?", 1)[0].rstrip("/").split("/"))
    return account, name


class Queue(_Destination):
    """An SQS queue. Its ``name`` is the AWS name, including the client's ``queue_prefix``."""

    @property
    def kind(self) -> Literal["queue"]:
        """``"queue"``."""
        return "queue"

    @property
    def fifo(self) -> bool:
        """Whether the queue is FIFO (``.fifo`` suffix, in the URL when it was declared with one)."""
        name = self.name if self._url is None else queue_of_url(self._url)[1]
        return name.endswith(".fifo")

    def __init__(
        self,
        client: Client,
        name: str,
        *,
        url: str | None = None,
        owner_account_id: str | None = None,
        attributes: QueueAttributes | Mapping[str, str] | None = None,
        tags: Mapping[str, str] | None = None,
        dead_letter: DeadLetterQueue | None = None,
        provisioning: Provisioning | None = None,
        envelope: Envelope | None = None,
        large_payloads: LargePayloads | _Unset | None = _UNSET,
        group_id: GroupId | None = None,
        codec: Codec | str | None = None,
    ) -> None:
        super().__init__(
            client,
            name,
            provisioning,
            envelope=envelope,
            large_payloads=large_payloads,
            group_id=group_id,
            codec=codec,
        )
        self._url = url
        self.owner_account_id = owner_account_id
        self.attributes: dict[str, str] = attributes_to_aws(attributes)
        self.tags: dict[str, str] = dict(tags or {})
        self.dead_letter = dead_letter
        self._dead_letter_queue: Queue | None = None
        if dead_letter is not None:
            declared = client._declared_queue(dead_letter.name, prefixed=dead_letter.prefixed)
            if (dead_letter.name.endswith(".fifo") if declared is None else declared.fifo) != self.fifo:
                raise ConfigurationError(
                    f"the dead-letter queue of {name!r} must be {'FIFO' if self.fifo else 'standard'}"
                )
            if declared is not None:
                # Shared with another queue, or declared on its own: that declaration stands, and only
                # what this one sets explicitly has to agree with it.
                self._dead_letter_queue = client.queue(
                    dead_letter.name,
                    prefixed=dead_letter.prefixed,
                    attributes=None
                    if dead_letter.attributes is DEFAULT_DEAD_LETTER_ATTRIBUTES
                    else dead_letter.attributes,
                    tags=dead_letter.tags or None,
                    provisioning=dead_letter.provisioning,
                )
            else:
                self._dead_letter_queue = client.queue(
                    dead_letter.name,
                    prefixed=dead_letter.prefixed,
                    attributes=dead_letter.attributes,
                    tags=dead_letter.tags,
                    provisioning=dead_letter.provisioning or provisioning,
                )

    @property
    def dead_letter_queue(self) -> Queue | None:
        """The declared dead-letter queue (look into it with :meth:`peek`, move messages back with :meth:`redrive`)."""
        return self._dead_letter_queue

    def _settings(self) -> dict[str, Any]:
        """What the declaration set (compared when the queue is declared again)."""
        return {
            "url": self._url,
            "owner_account_id": self.owner_account_id,
            "attributes": self.attributes,
            "tags": self.tags,
            "dead_letter": self.dead_letter,
            "provisioning": self._provisioning,
            "envelope": self._envelope,
            "group_id": self._group_id,
            "codec": self._codec,
            "large_payloads": self._large_payloads,
        }

    def _spec(self) -> dict[str, Any]:
        spec: dict[str, Any] = {
            "name": self.name,
            "url": self._url,
            "owner_account_id": self.owner_account_id,
            "attributes": self.attributes,
            "tags": self.tags,
            "policy": self.provisioning.to_core(),
        }
        if self.dead_letter is not None and self._dead_letter_queue is not None:
            spec["dead_letter"] = {
                "queue": self._dead_letter_queue._spec(),
                "max_receive_count": self.dead_letter._max_receive_count(fifo=self.fifo),
            }
        return spec

    async def _provision(self) -> QueueInfo | None:
        report = await self._client._ensure("queue", self._spec())
        self._record(report)
        if report.dead_letter is not None and self._dead_letter_queue is not None:
            await self._dead_letter_queue._adopt(report.dead_letter)
        return await self._client._settle_report(report, self.provisioning, queue_url=self._url)  # type: ignore[return-value]

    async def _adopt(self, report: ProvisioningReport) -> None:
        """Settles the report of this queue that the queue it is the dead-letter queue of got.

        The outcome is what a forced resolution of this queue would have given: the report, a
        :class:`ResourceUnavailableError` when the failure mode let it pass, or the error raised.
        """
        self._record(report)
        if report.dead_letter is not None and self._dead_letter_queue is not None:
            await self._dead_letter_queue._adopt(report.dead_letter)
        # A failure leaves this queue's own retry back-off alone: the next use of it looks it up again.
        try:
            info = await self._client._settle_report(report, self.provisioning, queue_url=self._url)
        except Exception as error:
            self._adopted = error
            raise
        if info is None:
            self._adopted = ResourceUnavailableError(f"{self.kind} {self.name!r} is not available")
            return
        self._info = info
        self._failures = 0
        self._retry_at = 0.0
        self._adopted = report

    async def resolve(self, *, force: bool = False) -> QueueInfo:
        """Resolves the queue per its provisioning policy (cached)."""
        return await self._resolve(force=force)

    @property
    def url(self) -> str:
        """The queue URL (requires the queue to be resolved)."""
        if self._info is None:
            if self._url:
                return self._url
            raise ResourceUnavailableError(f"queue {self.name!r} has not been resolved yet; await queue.resolve()")
        return self._info.url

    @property
    def arn(self) -> str:
        """The queue ARN (requires the queue to be resolved)."""
        if self._info is None:
            raise ResourceUnavailableError(f"queue {self.name!r} has not been resolved yet; await queue.resolve()")
        return self._info.arn

    def _destination(self, info: QueueInfo) -> dict[str, Any]:
        return {
            "kind": "queue",
            "url": info.url,
            "fifo": info.fifo,
            "content_based_deduplication": info.content_based_deduplication,
            "max_message_size": info.max_message_size,
        }

    async def publish(self, body: Any, /, **options: Unpack[QueuePublishOptions]) -> PublishResult:
        """Publishes one message.

        Args:
            body: The application object (pydantic model, dataclass, protobuf message, dict, str,
                bytes...) or a fully specified :class:`fanferro.OutgoingMessage`.
            **options: :class:`fanferro.OutgoingMessage` fields (:class:`fanferro.QueuePublishOptions`):
                ``type``, ``attributes``, ``headers``, ``id``, ``time``, ``subject``, ``source``,
                ``data_schema``, ``content_type``, ``group_id``, ``deduplication_id``, ``codec``,
                ``envelope``, ``trace_header``, ``delay`` (standard queues, at most 900 seconds).
                Not with an :class:`~fanferro.OutgoingMessage`, which holds them itself.

        Returns:
            The message ids and, for offloaded payloads, where the payload was stored.

        Raises:
            TypeError: An option is unknown, or options were given with an ``OutgoingMessage``.
        """
        return await self._publish(body, options)

    async def prepare(self, body: Any, /, **options: Unpack[QueuePublishOptions]) -> PreparedMessage:
        """Encodes a message without sending it (e.g. to store it in a transactional outbox).

        Accepts the same options as :meth:`publish`. Send it later with ``client.publish_prepared``.
        What :meth:`publish` refuses before it calls AWS is refused here, so that a message that this client
        could never send fails before it is stored: for its size, attributes, group id, deduplication id or
        delay. The size limit is the destination's, and only a client with ``large_payloads`` takes messages
        over it. The payload is uploaded when the message is published, so the client that does that (the
        one of an outbox relay) needs the same ``large_payloads``.

        What this client does not know passes, and shows only when the message is published: what AWS
        refuses (a permission, a destination or bucket that is gone), a destination's lower size limit that was not
        looked up (``Provisioning.assume()``, which takes the ``max_message_size`` you declare, or else 256 KiB
        for a topic and 1 MiB for a queue, as a publish does), and a presigned URL that makes the pointer to a
        payload too long (``LargePayloads(reference="url")``).

        Raises:
            MessageTooLargeError: The message is over the size limit and this client does not offload it, or its
                payload is over ``LargePayloads.max_bytes``.
            EncodeError: No codec could encode the body.
            ProvisioningError: The destination does not exist, or could not be looked up.
            ResourceUnavailableError: The same in the failure modes ``"log"`` and ``"ignore"``, or soon after a
                failed lookup.
            ValidationError: The message could not be published for another reason.
        """
        return await self._prepare(body, options)

    async def publish_batch(
        self,
        messages: Iterable[Any],
        /,
        *,
        raise_on_failure: bool = True,
        **defaults: Unpack[QueuePublishOptions],
    ) -> BatchPublishResult:
        """Publishes many messages with batch API calls (10 per call), retrying failed entries.

        Args:
            messages: Bodies or :class:`fanferro.OutgoingMessage` objects.
            raise_on_failure: Raise :class:`fanferro.errors.BatchPublishError` if any entry failed
                (the others were still published). With ``False``, inspect ``result.failed``.
                (``client.publish_prepared_batch`` defaults to ``False``.)
            **defaults: Options applied to the plain bodies (as for :meth:`publish`); an
                ``OutgoingMessage`` keeps its own.
        """
        return await self._publish_batch(messages, raise_on_failure, defaults)

    async def send(self, body: Any, /, **options: Unpack[QueuePublishOptions]) -> PublishResult:
        """Sends one message (alias of :meth:`publish`, in SQS terminology)."""
        return await self._publish(body, options)

    async def send_batch(
        self, messages: Iterable[Any], /, *, raise_on_failure: bool = True, **options: Unpack[QueuePublishOptions]
    ) -> BatchPublishResult:
        """Sends many messages (alias of :meth:`publish_batch`)."""
        return await self._publish_batch(messages, raise_on_failure, options)

    def consumer(self, handler: AnyHandler | Router | None = None, /, **options: Unpack[ConsumerOptions]) -> Consumer:
        """Creates a consumer for this queue (see :meth:`fanferro.Client.consumer`)."""
        return self._client.consumer(self, handler, **options)

    def subscribe_to(self, topic: Topic | str, **options: Unpack[SubscriptionOptions]) -> Subscription:
        """Declares a subscription of this queue to ``topic``."""
        return self._client.subscription(topic, self, **options)

    async def get_attributes(self) -> dict[str, str]:
        """Reads the queue attributes from SQS."""
        info = await self.resolve()
        core = await self._client._core()
        return await core.queue_attributes(info.url)

    async def approximate_count(self) -> QueueCounts:
        """Approximate visible, in-flight and delayed message counts (``counts.visible``)."""
        return QueueCounts.from_attributes(await self.get_attributes())

    async def peek(
        self,
        limit: int = 10,
        *,
        visibility_timeout: Duration = 30,
        wait_time: Duration = 1,
    ) -> list[PeekedMessage]:
        """Returns up to ``limit`` messages of the queue without settling them.

        Meant for dead-letter queues: each :class:`~fanferro.PeekedMessage` has its raw body and
        attributes and ``dead_letter_info`` (why fanferro dead-lettered it). The messages are
        received, kept hidden until ``limit`` are collected or the queue has no more visible
        messages, and made visible again before this returns. Receiving counts towards
        ``ApproximateReceiveCount``: do not peek a queue whose own redrive policy would move them.
        A peek that takes longer than ``visibility_timeout`` may return fewer than there are: it ends when
        it receives only messages it already has.
        On a FIFO queue SQS hands out a group's later messages only once its earlier ones are
        deleted, so a peek sees at most the first ten messages of each message group.

        Args:
            limit: How many messages to return at most.
            visibility_timeout: How long the messages stay hidden while the peek runs (if it is
                interrupted, they become visible again when this runs out).
            wait_time: Long polling wait of each receive (``0`` may miss messages on SQS).

        Raises:
            ThrottledError: When the queue has messages but hands out none, because it has as many in
                flight as SQS allows (about 120,000). A peek that reaches the limit midway returns the
                messages it got until then.
        """
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValidationError(f"limit must be a positive integer, got {limit!r}")
        visibility = seconds(visibility_timeout, "visibility_timeout")
        wait = seconds(wait_time, "wait_time")
        info = await self.resolve()
        core = await self._client._core()
        messages = await core.peek(info.url, limit=limit, visibility_timeout=visibility, wait_time=wait)
        return [PeekedMessage.from_core(message) for message in messages]

    async def redrive(
        self,
        to: Queue | str | None = None,
        *,
        types: Sequence[type | str] | None = None,
        reason: str | None = None,
        limit: int | None = None,
        max_per_second: float | None = None,
        reset_attempts: bool = True,
        visibility_timeout: Duration = 60,
        wait_time: Duration = 1,
    ) -> RedriveResult:
        """Moves the messages of this (dead-letter) queue back to their source queue, or to ``to``.

        Use this rather than SQS's own redrive (``StartMessageMoveTask``, "Start DLQ redrive" in the
        console). For messages that fanferro dead-lettered, that one fails without a destination,
        and with one it keeps ``fanferro.attempt``, so that a message that was requeued does not
        get its full ``max_attempts`` again.

        Each message's source is, for messages SQS's redrive policy moved, the queue SQS recorded
        (``DeadLetterQueueSourceArn``), else the queue fanferro dead-lettered it from
        (``fanferro.dead-letter``), which is used only when that queue's ``RedrivePolicy`` names
        this queue: whoever sends a message can set that attribute. The message is
        sent with its body and attributes, without ``fanferro.dead-letter`` and, unless
        ``reset_attempts=False``, without ``fanferro.attempt``, so that a message that was requeued
        (``RetryPolicy(strategy="requeue")``) gets its full ``max_attempts`` again. It is deleted
        from this queue only once it was sent. Messages that cannot be moved stay here and are
        listed in :attr:`RedriveResult.not_moved <fanferro.RedriveResult.not_moved>`.

        Each message is moved once: one that fails again and comes back while the redrive runs stays
        here and is listed in ``not_moved`` too, also when it failed for another ``reason`` this time.

        Runs until the queue has no other visible messages left or ``limit`` messages were moved. FIFO
        messages keep their message group; within a group they are moved in order.

        With ``types`` or ``reason`` only the messages they match are moved::

            await dlq.redrive(types=[OrderPlaced, "billing.invoice_paid.v1"], limit=100)

        Every message is received to look at it. Those that do not match are kept hidden until the
        redrive ends, then made visible again, and counted in
        :attr:`RedriveResult.skipped <fanferro.RedriveResult.skipped>`: the same messages, with a
        higher receive count (a queue with a redrive policy of its own is refused, since that count
        could move them out of it). On a FIFO queue, a message behind one of its group that stays is
        not moved to another FIFO queue, which would change the group's order (``not_moved``), and
        what SQS does not hand out behind it is counted in
        :attr:`RedriveResult.unreached <fanferro.RedriveResult.unreached>`.

        A redrive that is cancelled finishes the batch it is moving and makes the other messages
        visible again in the background; ``client.close()`` waits for that.

        Args:
            to: The queue to move every message to (a declared :class:`Queue` or a queue name),
                instead of each message's source.
            types: Move only messages of these types: message classes (their type name and aliases)
                or type names. A message's type is the one fanferro recorded when it dead-lettered it,
                else the one in its envelope (``fanferro.type``, a CloudEvents ``type``,
                ``aws.s3.event``...) as the client's ``accept_envelopes`` read it. A custom envelope
                is not called: a message that no built-in one before it reads matches by the
                recorded type only. Offloaded payloads are not fetched. A message without a type
                matches none.
            reason: Move only messages fanferro dead-lettered for exactly this reason
                (``dead_letter_info.reason``, such as ``"retries exhausted"``).
            limit: How many messages to move at most (default: all).
            max_per_second: The most messages to move per second (default: no limit), so that the
                consumers of the source queue are not flooded.
            reset_attempts: Remove ``fanferro.attempt`` so that the retry budget starts over.
            visibility_timeout: How long received messages stay hidden if the process dies; while
                the redrive runs, it is extended, for longer (minutes) when it holds many thousands.
            wait_time: Long polling wait of each receive.

        Raises:
            RedriveError: When receiving from this queue fails (its cause), SQS refuses every delete,
                or every send to ``to`` or to all of the sources (a missing permission, KMS key or
                queue), a filter holds 100,000 messages that stay, the queue hands out no more
                because it has as many messages in flight as SQS allows (about 120,000), or the
                client is closed meanwhile: the messages moved until then stay moved, and its
                ``result`` says what the redrive did.
            ValidationError: For invalid arguments, or a filter on a queue with a redrive policy.
        """
        filters = self._message_filter(types, reason)
        if limit is not None and (isinstance(limit, bool) or not isinstance(limit, int) or limit < 1):
            raise ValidationError(f"limit must be a positive integer or None, got {limit!r}")
        if max_per_second is not None and not (max_per_second > 0 and max_per_second != float("inf")):
            raise ValidationError(f"max_per_second must be a positive number or None, got {max_per_second!r}")
        visibility = seconds(visibility_timeout, "visibility_timeout")
        wait = seconds(wait_time, "wait_time")
        target = self._client.queue(to) if isinstance(to, str) else to
        closes = self._client._closes
        info = await self.resolve()
        target_url = (await target.resolve()).url if target is not None else None
        core = await self._client._core()
        if self._client._closes != closes:
            closed = ShutdownError("the client was closed")
            raise RedriveError(f"stopped before moving a message: {closed}", RedriveResult(moved=0)) from closed
        self._client._redrives_started = True  # client.close() stops it
        report = await core.redrive(
            info.url,
            to=target_url,
            limit=limit,
            max_per_second=None if max_per_second is None else float(max_per_second),
            reset_attempts=reset_attempts,
            visibility_timeout=visibility,
            wait_time=wait,
            **filters,
        )
        result = RedriveResult.from_core(report)
        error = report["error"]
        if error is not None:
            raise RedriveError(
                f"redrive stopped after moving {result.moved} message(s): {error}",
                result,
                retryable=bool(getattr(error, "retryable", False)),
            ) from error
        return result

    async def delete_messages(
        self,
        *,
        types: Sequence[type | str] | None = None,
        reason: str | None = None,
        limit: int | None = None,
        dry_run: bool = False,
        visibility_timeout: Duration = 60,
        wait_time: Duration = 1,
    ) -> DeleteMessagesResult:
        """Deletes the messages that ``types`` and ``reason`` match, and leaves the others.

        For known-bad messages in a dead-letter queue; look first with ``dry_run=True``::

            preview = await dlq.delete_messages(types=["billing.invoice_paid.v1"], dry_run=True)
            print(preview.matched, preview.skipped)
            await dlq.delete_messages(types=["billing.invoice_paid.v1"])

        At least one of the two is needed; :meth:`purge` deletes every message. With both, a message
        must match both. Messages are matched, held and released as :meth:`redrive` does. On a FIFO
        queue SQS does not hand out what is further behind a message that stays: see
        :attr:`DeleteMessagesResult.unreached <fanferro.DeleteMessagesResult.unreached>`.

        A deleted message is gone. The payload of an offloaded one stays in S3, as when a consumer acks
        it: copies of the message in other queues may point to it.

        Args:
            types: Delete only messages of these types (classes or type names, see :meth:`redrive`).
            reason: Delete only messages fanferro dead-lettered for exactly this reason.
            limit: How many messages to delete at most (default: all that match).
            dry_run: Only count what matches. A dry run receives the messages like a real one, but on a
                FIFO queue it sees the front of each message group only (see
                :attr:`DeleteMessagesResult.matched <fanferro.DeleteMessagesResult.matched>`).
            visibility_timeout: How long received messages stay hidden if the process dies; while
                this runs, it is extended, for longer (minutes) when it holds many thousands.
            wait_time: Long polling wait of each receive.

        Raises:
            DeleteMessagesError: For the reasons of :meth:`redrive`: the messages deleted until then
                are gone, and its ``result`` says how many.
            ValidationError: Without ``types`` or ``reason``, for invalid arguments, or on a queue
                with a redrive policy of its own.
        """
        filters = self._message_filter(types, reason)
        if not filters:
            raise ValidationError(
                "delete_messages() needs types or reason to say which messages to delete; "
                "purge() deletes every message in the queue"
            )
        if limit is not None and (isinstance(limit, bool) or not isinstance(limit, int) or limit < 1):
            raise ValidationError(f"limit must be a positive integer or None, got {limit!r}")
        visibility = seconds(visibility_timeout, "visibility_timeout")
        wait = seconds(wait_time, "wait_time")
        closes = self._client._closes
        info = await self.resolve()
        core = await self._client._core()
        if self._client._closes != closes:
            nothing = DeleteMessagesResult(deleted=0, dry_run=dry_run)
            closed = ShutdownError("the client was closed")
            raise DeleteMessagesError(f"stopped before deleting a message: {closed}", nothing) from closed
        self._client._redrives_started = True  # client.close() stops it
        report = await core.delete_messages(
            info.url, limit=limit, dry_run=dry_run, visibility_timeout=visibility, wait_time=wait, **filters
        )
        result = DeleteMessagesResult.from_core(report, dry_run=dry_run)
        error = report["error"]
        if error is not None:
            raise DeleteMessagesError(
                f"stopped after deleting {result.deleted} message(s): {error}",
                result,
                retryable=bool(getattr(error, "retryable", False)),
            ) from error
        return result

    def _message_filter(self, types: Sequence[type | str] | None, reason: str | None) -> dict[str, Any]:
        """The core's filter arguments (empty without a filter)."""
        if types is None and reason is None:
            return {}
        names: list[str] | None = None
        if types is not None:
            if isinstance(types, str | type) or not isinstance(types, Iterable):
                raise ValidationError(f"types must be a list of message classes and type names, got {types!r}")
            names = []
            for item in types:
                if isinstance(item, type):
                    names.extend(self._client.types.names_of(item))
                elif isinstance(item, str) and item:
                    names.append(item)
                else:
                    raise ValidationError(f"types must hold message classes and type names, got {item!r}")
            if not names:
                raise ValidationError("types must name at least one message type (leave it out for no filter)")
        if reason is not None and (not isinstance(reason, str) or not reason):
            raise ValidationError(f"reason must be a non-empty string, got {reason!r}")
        # A custom envelope is Python code the core cannot run, so a message that it may claim (none
        # before it does) has only the type fanferro recorded when it dead-lettered the message.
        envelopes = self._client.accept_envelopes or default_envelopes()
        return {"types": names, "reason": reason, "envelopes": envelopes}

    async def purge(self) -> None:
        """Deletes every message in the queue (:meth:`delete_messages`: those of some types)."""
        info = await self.resolve()
        core = await self._client._core()
        await core.purge_queue(info.url)

    async def prune_topic_permissions(self) -> list[str]:
        """Takes topics that no longer deliver to the queue out of the statement fanferro keeps in its policy.

        Subscribing a queue lists the topic there, which lets it send to the queue
        (``manage_queue_policy``). :meth:`Subscription.delete` takes it out; this takes out those
        left behind by subscriptions deleted otherwise (no longer declared, removed by another
        tool, or of a deleted topic). A topic stays while SNS lists a subscription of it whose
        endpoint or dead-letter queue is this queue, whoever declared it; one whose subscriptions
        cannot be listed (another account's topic) stays too, with a ``config.warning`` event.
        Statements that somebody else wrote or changed are not touched.

        Returns:
            The ARNs of the topics that were taken out.
        """
        info = await self.resolve()
        core = await self._client._core()
        async with self._client._queue_policy_turn(info.arn):
            revoked = await core.prune_topic_permissions(info.url, info.arn)
        self._client._drain_core_events()
        return revoked

    async def delete(self) -> None:
        """Deletes the queue (teardown/tests). The dead-letter queue is not deleted."""
        info = await self.resolve()
        core = await self._client._core()
        await core.delete_queue(info.url)
        self._reset()
        self._client._drain_core_events()

    def __repr__(self) -> str:
        return f"Queue({self.name!r})"


class Subscription(_Resource):
    """An SNS-to-SQS subscription.

    Attributes:
        topic: The topic.
        queue: The subscribed queue.
        raw_message_delivery: Deliver the original message and attributes (recommended) instead of
            an SNS notification document (fanferro handles both).
        filter_policy: SNS filter policy.
        filter_policy_scope: ``"MessageAttributes"`` or ``"MessageBody"``.
        dead_letter_queue: Subscription-level dead-letter queue for messages SNS cannot deliver.
        manage_queue_policy: Let the topic send messages in the queue's policy (one statement lists all
            topics of the queue).
    """

    @property
    def kind(self) -> Literal["subscription"]:
        """``"subscription"``."""
        return "subscription"

    def __init__(
        self,
        client: Client,
        topic: Topic,
        queue: Queue,
        *,
        raw_message_delivery: bool = True,
        filter_policy: Mapping[str, Any] | None = None,
        filter_policy_scope: Literal["MessageAttributes", "MessageBody"] | None = None,
        dead_letter_queue: Queue | None = None,
        manage_queue_policy: bool = True,
        provisioning: Provisioning | None = None,
    ) -> None:
        if queue.fifo and not topic.fifo:
            raise ConfigurationError(
                f"the FIFO queue {queue.name!r} cannot be subscribed to the standard topic {topic.name!r}: SNS "
                "delivers to FIFO queues from FIFO topics only (subscribe it to a FIFO topic, or use a standard queue)"
            )
        super().__init__(client, f"{topic.name} -> {queue.name}", provisioning)
        self.topic = topic
        self.queue = queue
        self.raw_message_delivery = raw_message_delivery
        self.filter_policy: dict[str, Any] | None = dict(filter_policy) if filter_policy is not None else None
        self.filter_policy_scope = filter_policy_scope
        self.dead_letter_queue = dead_letter_queue
        self.manage_queue_policy = manage_queue_policy

    def _settings(self) -> dict[str, Any]:
        """What the declaration set (compared when the subscription is declared again)."""
        return {
            "raw_message_delivery": self.raw_message_delivery,
            "filter_policy": self.filter_policy,
            "filter_policy_scope": self.filter_policy_scope,
            "dead_letter_queue": self.dead_letter_queue,
            "manage_queue_policy": self.manage_queue_policy,
            "provisioning": self._provisioning,
        }

    def _attributes(self, dead_letter_arn: str | None) -> dict[str, str]:
        import json

        attributes = {"RawMessageDelivery": "true" if self.raw_message_delivery else "false"}
        if self.filter_policy is not None:
            attributes["FilterPolicy"] = json.dumps(self.filter_policy, separators=(",", ":"), sort_keys=True)
        if self.filter_policy_scope is not None:
            attributes["FilterPolicyScope"] = self.filter_policy_scope
        if dead_letter_arn is not None:
            attributes["RedrivePolicy"] = json.dumps({"deadLetterTargetArn": dead_letter_arn}, separators=(",", ":"))
        return attributes

    async def _provision(self) -> SubscriptionInfo | None:
        topic = await self.topic.resolve()
        queue = await self.queue.resolve()
        dead_letter = await self.dead_letter_queue.resolve() if self.dead_letter_queue is not None else None
        spec = {
            "topic_arn": topic.arn,
            "queue_arn": queue.arn,
            "queue_url": queue.url,
            "attributes": self._attributes(dead_letter.arn if dead_letter else None),
            "manage_queue_policy": self.manage_queue_policy,
            "dead_letter_queue_url": dead_letter.url if dead_letter else None,
            "dead_letter_queue_arn": dead_letter.arn if dead_letter else None,
            "policy": self.provisioning.to_core(),
        }
        async with self._client._queue_policy_turn(queue.arn, dead_letter.arn if dead_letter else None):
            report = await self._client._ensure("subscription", spec)
        self._record(report)
        return await self._client._settle_report(report, self.provisioning)  # type: ignore[return-value]

    async def resolve(self, *, force: bool = False) -> SubscriptionInfo:
        """Resolves the subscription per its provisioning policy (cached)."""
        return await self._resolve(force=force)

    async def delete(self) -> None:
        """Removes the subscription (teardown/tests).

        With ``manage_queue_policy``, also takes the topic out of the statement that lists the
        queue's topics in its policy, and out of that of the subscription's dead-letter queue, for
        each queue that no other subscription of the topic still delivers to.

        Raises:
            ConfigurationError: The subscription is assumed (``Provisioning.assume()``), so its ARN
                is unknown, or it waits for its confirmation (SNS removes it after two days).
        """
        info = await self.resolve()
        if not info.arn and info.attributes.get("PendingConfirmation") == "true":
            raise ConfigurationError(
                f"{self!r} waits for the confirmation of the queue's owner, and SNS does not delete such a "
                "subscription: it removes it two days after it was made"
            )
        if not info.arn:
            raise ConfigurationError(
                f"{self!r} is assumed (Provisioning.assume()), so its ARN is unknown: delete it through a "
                "subscription declared with a provisioning policy that looks it up, such as Provisioning.existing()"
            )
        core = await self._client._core()
        dead_letter = _redrive_target(info.attributes)
        # What the subscription had, should SNS no longer know it: a retry after its permissions
        # could not be removed (the cached info is kept until they are) revokes them still.
        targets = {"topic_arn": info.topic_arn, "queue_arns": [arn for arn in (info.queue_arn, dead_letter) if arn]}
        async with self._client._queue_policy_turn(info.queue_arn, dead_letter):
            await core.delete_subscription(info.arn, targets if self.manage_queue_policy else None)
        self._reset()
        self._client._drain_core_events()

    def __repr__(self) -> str:
        return f"Subscription({self.topic.name!r} -> {self.queue.name!r})"


def _redrive_target(attributes: Mapping[str, str]) -> str | None:
    """The dead-letter queue ARN of a subscription's ``RedrivePolicy``, if it has one."""
    import json

    try:
        target = json.loads(attributes.get("RedrivePolicy") or "{}").get("deadLetterTargetArn")
    except (ValueError, AttributeError):
        return None
    return target if isinstance(target, str) else None


_TEXT_FIELDS = (
    "type",
    "id",
    "subject",
    "source",
    "data_schema",
    "content_type",
    "group_id",
    "deduplication_id",
    "sns_subject",
    "trace_header",
)
"""The string fields of an outgoing message (besides attributes and headers)."""


def _refuse_unencodable_text(message: OutgoingMessage) -> None:
    """Raises ValidationError for a string UTF-8 cannot encode (a lone surrogate), naming where it is.

    TypeError for a field that is no string at all: an outbox would store it, and never send it. The
    native layer would raise UnicodeEncodeError, quoting the character, from wherever it meets it.
    The value is not quoted: it is the sender's.
    """
    problem = " is not valid text: it has a lone surrogate, which UTF-8 cannot encode"
    for field in _TEXT_FIELDS:
        value = getattr(message, field)
        if value is None and field != "id":
            continue
        if not isinstance(value, str):
            raise TypeError(f"the message's {field} must be a string, not {type(value).__name__}")
        if not encodable(value):
            raise ValidationError(f"the message's {field}{problem}")
    for kind, article, items in (("attribute", "an", message.attributes), ("header", "a", message.headers)):
        for name, value in items.items():
            if isinstance(name, str) and not encodable(name):
                raise ValidationError(f"the name of {article} {kind}{problem}")
            if isinstance(value, str) and not encodable(value):
                raise ValidationError(f"{kind} {name!r}{problem}")
