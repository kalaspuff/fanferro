"""OpenTelemetry integration: tracing, context propagation and metrics.

Install ``fanferro[otel]`` (``opentelemetry-api``) and configure an OpenTelemetry SDK as usual;
fanferro then creates producer spans when publishing and consumer spans around handlers (so spans
your handler creates are nested under them), propagates trace context through messages and records
messaging metrics. Without OpenTelemetry installed, telemetry is a no-op.

Trace context can travel through three carriers (configure them with :class:`Propagation`):

* ``MESSAGE_ATTRIBUTES``: W3C ``traceparent``/``tracestate`` message attributes. The convention
  used by OpenTelemetry instrumentations of the AWS SDKs; costs 1-2 of a message's 100 attributes.
* ``ENVELOPE``: CloudEvents distributed-tracing extension inside the envelope (no attribute slots;
  only for CloudEvents envelopes).
* ``AWS_TRACE_HEADER``: AWS X-Ray format in the ``AWSTraceHeader`` system attribute (SQS) or the
  ``X-Amzn-Trace-Id`` header (SNS, with active tracing). Understood by AWS Lambda and X-Ray.

Consumers extract from the first carrier that has a context (default order: message attributes,
envelope, AWS trace header).

Metrics follow the OpenTelemetry messaging semantic conventions
(``messaging.client.sent.messages``, ``messaging.client.operation.duration``,
``messaging.client.consumed.messages``, ``messaging.process.duration``) plus observable
``fanferro.*`` instruments fed from the Rust core's counters (leases, retries, dead letters...).
The same counters are available on demand from ``client.metrics()`` and ``consumer.stats()``.
"""

from __future__ import annotations

import contextlib
import importlib
import os
import time
import weakref
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Literal

from fanferro._checks import check_fields
from fanferro._core import traceparent_from_xray, xray_from_traceparent
from fanferro._fork import ForkSafeLock

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
    from contextlib import AbstractContextManager

    # opentelemetry-api is optional (the otel extra): without it, these read as unknown types.
    from opentelemetry.metrics import MeterProvider
    from opentelemetry.propagators.textmap import TextMapPropagator
    from opentelemetry.trace import TracerProvider

    from fanferro.envelopes import Envelope
    from fanferro.messages import Message, OutgoingMessage
    from fanferro.outbox import OutboxRelay

__all__ = ["Carrier", "Propagation", "Telemetry", "TelemetryRuntime"]

INSTRUMENTATION_NAME = "fanferro"

# Returned instead of a span context when tracing is off: no generator or span per message.
_NO_SPAN: AbstractContextManager[None] = contextlib.nullcontext()


class Carrier(StrEnum):
    """Where trace context is written to / read from."""

    MESSAGE_ATTRIBUTES = "message_attributes"
    ENVELOPE = "envelope"
    AWS_TRACE_HEADER = "aws_trace_header"


@dataclass(frozen=True, slots=True)
class Propagation:
    """Trace context propagation settings.

    Attributes:
        inject: Carriers written when publishing.
        extract: Carriers read when consuming, in priority order.
        attribute_keys: Propagator fields allowed into message attributes (``baggage`` is excluded by
            default to save attribute slots; add it if you rely on baggage).
        propagator: A ``TextMapPropagator``; defaults to OpenTelemetry's global propagator.
    """

    inject: tuple[Carrier, ...] = (Carrier.MESSAGE_ATTRIBUTES, Carrier.AWS_TRACE_HEADER)
    extract: tuple[Carrier, ...] = (Carrier.MESSAGE_ATTRIBUTES, Carrier.ENVELOPE, Carrier.AWS_TRACE_HEADER)
    attribute_keys: tuple[str, ...] = ("traceparent", "tracestate")
    propagator: TextMapPropagator | None = None

    def __post_init__(self) -> None:
        check_fields(self, Propagation)


@dataclass(frozen=True, slots=True)
class Telemetry:
    """OpenTelemetry settings.

    Attributes:
        tracing: Create producer and consumer spans. ``False`` also keeps handlers from going on with the trace
            that a message carries.
        metrics: Record messaging metrics.
        propagation: How trace context travels with messages.
        consumer_span_parent: ``"child"`` makes the processing span a child of the producer's span;
            ``"link"`` starts a new trace linked to it (preferable for very long-lived workflows).
        tracer_provider: Explicit tracer provider (default: the global one).
        meter_provider: Explicit meter provider (default: the global one).
    """

    tracing: bool = True
    metrics: bool = True
    propagation: Propagation = field(default_factory=Propagation)
    consumer_span_parent: Literal["child", "link"] = "child"
    tracer_provider: TracerProvider | None = None
    meter_provider: MeterProvider | None = None

    def __post_init__(self) -> None:
        check_fields(self, Telemetry)

    @classmethod
    def disabled(cls) -> Telemetry:
        """No spans, metrics or propagation."""
        return cls(tracing=False, metrics=False, propagation=Propagation(inject=(), extract=()))


def _import_otel() -> dict[str, Any] | None:
    try:
        return {
            "trace": importlib.import_module("opentelemetry.trace"),
            "propagate": importlib.import_module("opentelemetry.propagate"),
            "metrics": importlib.import_module("opentelemetry.metrics"),
            "metrics_internal": importlib.import_module("opentelemetry.metrics._internal"),
            "context": importlib.import_module("opentelemetry.context"),
        }
    except ImportError:
        return None


_UNKNOWN = object()


class _GlobalProvider:
    """Tells cheaply whether OpenTelemetry's global tracer or meter provider is still the API's proxy.

    The public ``get_tracer_provider()``/``get_meter_provider()`` read ``os.environ`` on every call
    while no provider is set (about 2 µs, on every message). The API keeps the provider it set in
    a module global and sets it once, so this reads that global, and calls the public function only
    while it is unset and an environment variable named a provider to load when the client was
    created (the public function then loads and sets it), or when the global is missing from the
    installed version.
    """

    __slots__ = ("_from_environment", "_get", "_module", "_name", "_proxy")

    def __init__(self, module: Any, name: str, environment: str, get: Callable[[], Any], proxy: type | None) -> None:
        self._module = module
        self._name = name
        self._from_environment = environment in os.environ
        self._get = get
        self._proxy = proxy

    def is_proxy(self) -> bool:
        """Whether the global provider is the API's proxy (no SDK configured yet)."""
        if self._proxy is None:
            return False
        provider = getattr(self._module, self._name, _UNKNOWN)
        if provider is None and not self._from_environment:
            return True
        if provider is None or provider is _UNKNOWN:
            provider = self._get()
        return isinstance(provider, self._proxy)


def _system(kind: str) -> str:
    return "aws.sns" if kind == "topic" else "aws_sqs"


def _error_type(error: BaseException | None) -> str | None:
    return None if error is None else f"{type(error).__module__}.{type(error).__qualname__}"


# The observable instruments of each consumer's engine statistics (fanferro.stats.EngineStats):
# (field, "counter" or "gauge" (an up-down counter), unit, description). Every numeric field of
# EngineStats has one (tests/integration/test_telemetry.py checks it).
_ENGINE_INSTRUMENTS: tuple[tuple[str, str, str, str], ...] = (
    ("leases", "gauge", "{message}", "Messages whose lease the consumer holds."),
    ("available_permits", "gauge", "{message}", "Free in-flight slots (of max_in_flight)."),
    ("receive_requests", "counter", "{request}", "ReceiveMessage calls."),
    ("empty_receives", "counter", "{request}", "ReceiveMessage calls that returned nothing."),
    ("receive_errors", "counter", "{request}", "ReceiveMessage calls that failed."),
    ("delete_requests", "counter", "{request}", "DeleteMessageBatch calls made to settle messages."),
    ("visibility_requests", "counter", "{request}", "ChangeMessageVisibilityBatch calls made to settle messages."),
    ("messages_received", "counter", "{message}", "Messages received."),
    ("messages_acked", "counter", "{message}", "Messages deleted after processing."),
    ("ack_failures", "counter", "{message}", "Deletes that failed (the message may be redelivered)."),
    ("messages_retried", "counter", "{message}", "Messages scheduled for retry."),
    ("retry_failures", "counter", "{message}", "Retries whose visibility change failed."),
    ("messages_requeued", "counter", "{message}", "Messages re-enqueued."),
    ("requeue_failures", "counter", "{message}", "Requeues that failed."),
    ("messages_dead_lettered", "counter", "{message}", "Messages forwarded to a dead-letter queue."),
    ("dead_letter_failures", "counter", "{message}", "Dead-letter forwards that failed."),
    ("messages_released", "counter", "{message}", "Messages released without processing."),
    ("release_failures", "counter", "{message}", "Releases that failed."),
    ("decode_failures", "counter", "{message}", "Messages that could not be decoded."),
    ("payloads_fetched", "counter", "{message}", "Offloaded payloads downloaded."),
    ("lease_extensions", "counter", "{message}", "Visibility extensions."),
    ("lease_extension_failures", "counter", "{message}", "Failed visibility extensions."),
    ("leases_lost", "counter", "{message}", "Leases whose receipt handle became invalid."),
    ("leases_lapsed", "counter", "{message}", "Leases whose visibility ran out while they were held."),
    ("leases_expired", "counter", "{message}", "Leases that reached the maximum lease duration."),
    ("in_flight", "gauge", "{message}", "Messages leased (buffered, processing or settling)."),
    ("settling", "gauge", "{message}", "Messages whose settlement (delete, retry, dead-letter) is in progress."),
    ("buffered", "gauge", "{message}", "Messages waiting for a free handler slot."),
    ("pollers", "gauge", "{poller}", "Receive loops running."),
)

# The observable instruments of the counters and gauges the Python consumer keeps itself
# (fanferro.stats.ConsumerStats): (field, instrument name after "fanferro.consumer.", "counter" or
# "gauge", unit, description). decode_failures is exported as message_decode_failures, since it
# counts envelope and codec failures besides the engine's transport ones (decode_failures).
_CONSUMER_INSTRUMENTS: tuple[tuple[str, str, str, str, str], ...] = (
    ("active", "active", "gauge", "{message}", "Handler calls running (that of a batch counts once)."),
    ("duplicates", "duplicates", "counter", "{message}", "Messages skipped as duplicates by the idempotency store."),
    ("unroutable", "unroutable", "counter", "{message}", "Messages no route matched."),
    ("retried", "retried", "counter", "{message}", "Messages settled to be processed again (retried or requeued)."),
    ("discarded", "discarded", "counter", "{message}", "Messages deleted without being processed successfully."),
    (
        "decode_failures",
        "message_decode_failures",
        "counter",
        "{message}",
        "Messages whose envelope, transport or codec could not decode them.",
    ),
)

# The numeric fields of ConsumerStats that have no instrument of their own: messaging.process.duration
# records each message's processing (with error.type when the handler raised, or a stop cut it off).
_CONSUMER_STATS_RECORDED: tuple[str, ...] = ("processed", "failed", "handler_seconds")

# The observable instruments of the client's counters (fanferro.stats.ClientCounters): (field, unit,
# description).
_CLIENT_INSTRUMENTS: tuple[tuple[str, str, str], ...] = (
    ("payloads_offloaded", "{payload}", "Payloads offloaded to external storage."),
    ("publish_retries", "{message}", "Batch entries sent again after they, or their call, failed."),
    ("bytes_published", "By", "Encoded bytes published (body plus attributes)."),
    ("bytes_offloaded", "By", "Bytes offloaded to external storage."),
)


# The instruments of the outbox relays of the clients (fanferro.stats.RelayHealth): (name after "fanferro.outbox.",
# "counter" or "gauge", unit, description).
_RELAY_INSTRUMENTS: tuple[tuple[str, str, str, str], ...] = (
    (
        "oldest_pending_age",
        "gauge",
        "s",
        "Seconds since the oldest record that the relay could not publish was prepared; 0 when there is none.",
    ),
    ("refusing", "gauge", "{destination}", "Destinations that refuse every message of the relay."),
    ("store_failures", "gauge", "{round}", "Rounds in a row in which a call of the relay's store failed."),
    ("abandoned", "counter", "{message}", "Records given up because they were refused for what they are."),
)


# The observable instruments of a meter provider, by provider (see _shared_metrics). Explicit
# providers are held weakly; one that takes no weak references (or no hash) is held for good, by id.
_SHARED_METRICS: weakref.WeakKeyDictionary[Any, _SharedMetrics] = weakref.WeakKeyDictionary()
_SHARED_METRICS_HELD: dict[int, tuple[Any, _SharedMetrics]] = {}
_SHARED_METRICS_LOCK = ForkSafeLock()


def _registered(provider: Any) -> _SharedMetrics | None:
    try:
        return _SHARED_METRICS.get(provider)
    except TypeError:
        held = _SHARED_METRICS_HELD.get(id(provider))
        return held[1] if held is not None and held[0] is provider else None


def _shared_metrics(otel: dict[str, Any], version: str, explicit: Any) -> _SharedMetrics:
    """The instruments of ``explicit`` or of the global meter provider, created on first use.

    OpenTelemetry cannot unregister an instrument, and an SDK meter hands back the instrument it
    already has for a name (dropping the new callbacks), so every client of a meter provider reports
    through one set of instruments (#397).
    """
    metrics = otel["metrics"]
    provider = explicit if explicit is not None else metrics.get_meter_provider()
    with _SHARED_METRICS_LOCK:
        # set_meter_provider() makes the API's proxy forward the instruments created on it to the SDK's
        # provider: clients created before and after it share those.
        proxy = getattr(otel["metrics_internal"], "_PROXY_METER_PROVIDER", None)
        if proxy is not None and provider is not proxy and getattr(proxy, "_real_meter_provider", None) is provider:
            shared = _registered(proxy)
            if shared is not None:
                return shared
        shared = _registered(provider)
        if shared is None:
            meter = metrics.get_meter(INSTRUMENTATION_NAME, version, meter_provider=provider)
            shared = _SharedMetrics(meter, metrics.Observation)
            try:
                _SHARED_METRICS[provider] = shared
            except TypeError:
                _SHARED_METRICS_HELD[id(provider)] = (provider, shared)
        return shared


@dataclass(slots=True)
class _Source:
    """The counters last observed from a consumer or a client (its telemetry runtime)."""

    ref: weakref.ref[Any]
    queue: str | None
    values: dict[str, int] = field(default_factory=dict)
    engine: int | None = None  # id() of the consumer's engine the values came from


class _SharedMetrics:
    """The instruments of one meter provider, which every client using it reports through.

    The observable instruments' callbacks read the consumers and client counters of the live
    runtimes of the provider (held weakly, so that a closed client is freed: #388), and make one
    observation per attribute set: consumers of the same queue name, in one client or in several,
    are summed, and so are the counters of every client (they carry no attributes).

    Observable counters report totals, which must never fall. A consumer or client that is gone
    (freed) would take its counts out of the sum, and so would a consumer started again (its new
    engine counts from zero). So the last value of each counter is kept by source, and moved into a
    retired total of its attribute set when the source goes, or when a consumer's engine is
    replaced. Stopping a consumer and closing a client record their final values (they may be freed
    before the next collection). A source whose statistics cannot be read (or that has not started)
    counts with its last values. Gauges are current values: they sum the live sources only.

    Collections may run on an exporter's thread while the event loop registers consumers and
    records final values, so both take a lock.
    """

    __slots__ = (
        "_consumer_counters",
        "_engine_counters",
        "_observation",
        "_retired",
        "_runtimes",
        "_sources",
        "instruments",
        "lock",
    )

    def __init__(self, meter: Any, observation: Any) -> None:
        self.lock = ForkSafeLock()
        self._observation = observation
        self._runtimes: weakref.WeakSet[TelemetryRuntime] = weakref.WeakSet()
        self._sources: dict[int, _Source] = {}
        self._retired: dict[str, dict[str | None, int]] = {}
        self.instruments: dict[str, Any] = {
            "sent": meter.create_counter(
                "messaging.client.sent.messages", unit="{message}", description="Messages sent or published."
            ),
            "operation_duration": meter.create_histogram(
                "messaging.client.operation.duration", unit="s", description="Duration of publish operations."
            ),
            "consumed": meter.create_counter(
                "messaging.client.consumed.messages", unit="{message}", description="Messages received."
            ),
            "process_duration": meter.create_histogram(
                "messaging.process.duration", unit="s", description="Duration of message processing."
            ),
        }
        consumer_instruments = [
            (metric, metric, kind, unit, description, True) for metric, kind, unit, description in _ENGINE_INSTRUMENTS
        ] + [(*instrument, False) for instrument in _CONSUMER_INSTRUMENTS]
        # (instrument, field, whether of the engine's statistics) of each consumer counter.
        self._consumer_counters: list[tuple[str, str, bool]] = []
        for stat, metric, kind, unit, description, engine in consumer_instruments:
            name = f"fanferro.consumer.{metric}"
            if kind == "counter":
                self._consumer_counters.append((name, stat, engine))
            create = meter.create_observable_counter if kind == "counter" else meter.create_observable_up_down_counter
            create(
                name,
                callbacks=[self._consumer_callback(name, stat, engine=engine, counter=kind == "counter")],
                unit=unit,
                description=description,
            )
        self._engine_counters = frozenset(name for name, _, engine in self._consumer_counters if engine)
        for metric, unit, description in _CLIENT_INSTRUMENTS:
            meter.create_observable_counter(
                f"fanferro.client.{metric}",
                callbacks=[self._client_callback(f"fanferro.client.{metric}", metric)],
                unit=unit,
                description=description,
            )

        for metric, kind, unit, description in _RELAY_INSTRUMENTS:
            name = f"fanferro.outbox.{metric}"
            if kind == "counter":
                self.instruments[metric] = meter.create_counter(name, unit=unit, description=description)
            else:
                callbacks = [self._relay_callback(metric)]
                meter.create_observable_gauge(name, callbacks=callbacks, unit=unit, description=description)

    def _relay_callback(self, metric: str) -> Callable[[Any], list[Any]]:
        """Observes the running relays: the worst of those of one name."""

        def callback(_options: Any) -> list[Any]:
            values: dict[str, float] = {}
            with self.lock:
                runtimes = list(self._runtimes)
            for runtime in runtimes:
                for name, value in runtime.relay_values(metric):
                    values[name] = max(value, values.get(name, value))
            return [self._observation(value, {"fanferro.relay": name}) for name, value in values.items()]

        return callback

    def add(self, runtime: TelemetryRuntime) -> None:
        """Reports the consumers and client counters of ``runtime`` from now on."""
        with self.lock:
            self._runtimes.add(runtime)

    def observe_consumer(self, consumer: Any) -> None:
        """Records the final counters of a consumer that stopped, as a collection would."""
        with self.lock:
            self._retire_gone()
            entry, stats = self._read_consumer(consumer)
            if entry is not None and stats is not None:
                for name, stat, engine in self._consumer_counters:
                    self._track(entry, name, getattr(stats.engine if engine else stats, stat))

    def observe_client(self, runtime: TelemetryRuntime) -> None:
        """Records the final counters of a client that closed, as a collection would."""
        if runtime._client_metrics is None:
            return
        try:
            counters = runtime._client_metrics()
        except Exception:  # noqa: BLE001 - never break a close for metrics
            return
        with self.lock:
            self._retire_gone()
            entry = self._entry(runtime, None)
            for metric, _, _ in _CLIENT_INSTRUMENTS:
                self._track(entry, f"fanferro.client.{metric}", counters[metric])

    def _consumer_callback(self, name: str, stat: str, *, engine: bool, counter: bool) -> Callable[[Any], list[Any]]:
        def callback(_options: Any) -> list[Any]:
            totals: dict[str | None, int] = {}
            with self.lock:
                self._retire_gone()
                for runtime in list(self._runtimes):
                    for consumer in list(runtime._consumers):
                        entry, stats = self._read_consumer(consumer)
                        if entry is None:
                            continue
                        value = None if stats is None else getattr(stats.engine if engine else stats, stat)
                        if counter:
                            self._track(entry, name, value)
                        elif value is not None:
                            totals[entry.queue] = totals.get(entry.queue, 0) + value
                if counter:
                    totals = self._counted(name)
            observation = self._observation
            return [
                observation(value, {"messaging.destination.name": queue, "messaging.system": "aws_sqs"})
                for queue, value in totals.items()
            ]

        return callback

    def _client_callback(self, name: str, metric: str) -> Callable[[Any], list[Any]]:
        def callback(_options: Any) -> list[Any]:
            with self.lock:
                self._retire_gone()
                for runtime in list(self._runtimes):
                    if runtime._client_metrics is None:
                        continue  # not connected yet
                    try:
                        value: int | None = runtime._client_metrics()[metric]
                    except Exception:  # noqa: BLE001 - never break metric collection
                        value = None
                    self._track(self._entry(runtime, None), name, value)
                total = self._counted(name).get(None)
            return [] if total is None else [self._observation(total, {})]

        return callback

    def _read_consumer(self, consumer: Any) -> tuple[_Source | None, Any]:
        """The entry of ``consumer`` and its statistics (``None``: not started, or unreadable)."""
        try:
            entry = self._entry(consumer, consumer.queue_name)
        except Exception:  # noqa: BLE001 - never break metric collection
            return None, None
        try:
            engine = consumer._engine
            stats = consumer.stats()
        except Exception:  # noqa: BLE001 - never break metric collection
            return entry, None
        if engine is None or consumer._engine is not engine or stats.engine.state == "created":
            return entry, None  # not started yet (or starting again just now): nothing new to report
        if entry.engine != id(engine):
            if entry.engine is not None:
                # Started again: the new engine counts from zero, so keep what the last one counted.
                for name in self._engine_counters & entry.values.keys():
                    self._retire_value(name, entry.queue, entry.values.pop(name))
            entry.engine = id(engine)
        return entry, stats

    def _entry(self, source: Any, queue: str | None) -> _Source:
        entry = self._sources.get(id(source))
        if entry is None or entry.ref() is not source:
            if entry is not None:
                self._retire(entry)  # another source had this id and is gone
            entry = self._sources[id(source)] = _Source(weakref.ref(source), queue)
        return entry

    def _track(self, entry: _Source, name: str, value: int | None) -> None:
        """Records the value of counter ``name``; ``None`` (unreadable) leaves the last one."""
        if value is None:
            return
        last = entry.values.get(name)
        if last is not None and value < last:
            self._retire_value(name, entry.queue, last)  # counts from zero again (not expected)
        entry.values[name] = value

    def _counted(self, name: str) -> dict[str | None, int]:
        """The totals of counter ``name`` by queue: retired ones and the last value of every source.

        Also of a source that another thread frees during the collection, which is not among the live
        ones any more and retired only by the next: leaving it out would make the counter fall.
        """
        totals = dict(self._retired.get(name, {}))
        for entry in self._sources.values():
            if name in entry.values:
                totals[entry.queue] = totals.get(entry.queue, 0) + entry.values[name]
        return totals

    def _retire_gone(self) -> None:
        gone = [key for key, entry in self._sources.items() if entry.ref() is None]
        for key in gone:
            self._retire(self._sources.pop(key))

    def _retire(self, entry: _Source) -> None:
        for name, value in entry.values.items():
            self._retire_value(name, entry.queue, value)

    def _retire_value(self, name: str, queue: str | None, value: int) -> None:
        retired = self._retired.setdefault(name, {})
        retired[queue] = retired.get(queue, 0) + value


class TelemetryRuntime:
    """The live telemetry objects of a client (internal)."""

    def __init__(self, config: Telemetry | None, version: str) -> None:
        self.config: Telemetry = config or Telemetry()
        self._otel = _import_otel()
        self._version = version
        self._tracer: Any = None
        self._metrics: _SharedMetrics | None = None
        self._instruments: dict[str, Any] = {}
        # Metric attributes of successful operations, by destination (built once, never mutated).
        self._attributes: dict[tuple[str, str], dict[str, str]] = {}
        self._consumers: weakref.WeakSet[Any] = weakref.WeakSet()
        self._client_metrics: Callable[[], Mapping[str, int]] | None = None
        self._relays: Callable[[], Iterable[OutboxRelay]] | None = None
        self._tracer_provider: _GlobalProvider | None = None
        self._meter_provider: _GlobalProvider | None = None
        if self._otel is None:
            return
        trace = self._otel["trace"]
        # The API's providers until an SDK is configured: their spans and instruments record
        # nothing (see _noop_tracing and _noop_metrics).
        if self.config.tracer_provider is None:
            self._tracer_provider = _GlobalProvider(
                trace,
                "_TRACER_PROVIDER",
                "OTEL_PYTHON_TRACER_PROVIDER",
                trace.get_tracer_provider,
                getattr(trace, "ProxyTracerProvider", None),
            )
        if self.config.meter_provider is None:
            metrics = self._otel["metrics"]
            self._meter_provider = _GlobalProvider(
                self._otel["metrics_internal"],
                "_METER_PROVIDER",
                "OTEL_PYTHON_METER_PROVIDER",
                metrics.get_meter_provider,
                getattr(self._otel["metrics_internal"], "_ProxyMeterProvider", None),
            )
        if self.config.tracing:
            self._tracer = trace.get_tracer(INSTRUMENTATION_NAME, version, tracer_provider=self.config.tracer_provider)
        if self.config.metrics:
            self._setup_metrics()

    @property
    def available(self) -> bool:
        """Whether OpenTelemetry is installed."""
        return self._otel is not None

    def _noop_tracing(self) -> bool:
        """Whether spans record nothing: no OpenTelemetry SDK is configured (yet).

        The API then creates non-recording spans that only re-activate the span of their parent
        context, which :meth:`process_span` and :meth:`publish_span` do directly.
        """
        provider = self._tracer_provider
        return provider is not None and provider.is_proxy()

    def _noop_metrics(self) -> bool:
        """Whether instruments record nothing: no meter provider was given and no SDK is configured (yet).

        Instruments created from the API's proxy meter forward to the SDK's once one is configured,
        so they are kept and only not called meanwhile.
        """
        provider = self._meter_provider
        return provider is not None and provider.is_proxy()

    def _propagator(self) -> Any:
        if self.config.propagation.propagator is not None:
            return self.config.propagation.propagator
        assert self._otel is not None
        return self._otel["propagate"].get_global_textmap()

    # -- metrics ---------------------------------------------------------------------------

    def _setup_metrics(self) -> None:
        assert self._otel is not None
        self._metrics = _shared_metrics(self._otel, self._version, self.config.meter_provider)
        self._instruments = dict(self._metrics.instruments)
        self._metrics.add(self)

    def watch_consumer(self, consumer: Any) -> None:
        """Exposes a consumer's statistics through observable instruments."""
        if self._metrics is None:
            self._consumers.add(consumer)
            return
        with self._metrics.lock:  # a collection may be reading them on another thread
            self._consumers.add(consumer)

    def watch_client(self, metrics: Callable[[], Mapping[str, int]]) -> None:
        """Exposes client statistics through observable instruments."""
        self._client_metrics = metrics

    def watch_relays(self, relays: Callable[[], Iterable[OutboxRelay]]) -> None:
        """Exposes the health of the client's outbox relays through observable instruments."""
        self._relays = relays

    def relay_values(self, metric: str) -> list[tuple[str, float]]:
        """The value of a gauge for each running relay, with the relay's name."""
        found: list[tuple[str, float]] = []
        try:
            for relay in self._relays() if self._relays is not None else ():
                health = relay.health()
                if health.state not in ("running", "stopping"):
                    continue
                if metric == "refusing":
                    value: float = len(health.refusing)
                elif metric == "store_failures":
                    value = health.consecutive_store_failures
                else:
                    oldest = health.oldest_pending_at
                    value = max(0.0, (datetime.now(UTC) - oldest).total_seconds()) if oldest is not None else 0.0
                found.append((health.name, value))
        except Exception:  # noqa: BLE001 - never break metric collection
            return []
        return found

    def record_abandoned(self, relay: str, destination: str) -> None:
        """Records an outbox record that a relay gave up."""
        if self._instruments and not self._noop_metrics():
            self._instruments["abandoned"].add(1, {"fanferro.relay": relay, "messaging.destination.name": destination})

    def consumer_stopped(self, consumer: Any) -> None:
        """Keeps the final counters of a stopped consumer in the instruments' totals."""
        if self._metrics is not None and not self._noop_metrics():
            self._metrics.observe_consumer(consumer)

    def client_closed(self) -> None:
        """Keeps the final counters of a closed client in the instruments' totals."""
        if self._metrics is not None and not self._noop_metrics():
            self._metrics.observe_client(self)

    def record_publish(
        self, destination: str, kind: str, duration: float, count: int, error: BaseException | None
    ) -> None:
        """Records a publish operation."""
        if not self._instruments or self._noop_metrics():
            return
        attributes = self._attributes.get((kind, destination)) if error is None else None
        if attributes is None:
            attributes = {
                "messaging.system": _system(kind),
                "messaging.destination.name": destination,
                "messaging.operation.name": "publish" if kind == "topic" else "send",
            }
            if error is None:
                self._attributes[kind, destination] = attributes
            else:
                attributes["error.type"] = _error_type(error) or ""
        self._instruments["sent"].add(count, attributes)
        self._instruments["operation_duration"].record(duration, attributes)

    def record_consumed(self, queue: str, count: int) -> None:
        """Records received messages."""
        if self._instruments and not self._noop_metrics():
            attributes = self._attributes.get(("consumed", queue))
            if attributes is None:
                attributes = {"messaging.system": "aws_sqs", "messaging.destination.name": queue}
                self._attributes["consumed", queue] = attributes
            self._instruments["consumed"].add(count, attributes)

    def record_process(self, queue: str, duration: float, error: BaseException | None) -> None:
        """Records message processing."""
        if not self._instruments or self._noop_metrics():
            return
        attributes = self._attributes.get(("process", queue)) if error is None else None
        if attributes is None:
            attributes = {
                "messaging.system": "aws_sqs",
                "messaging.destination.name": queue,
                "messaging.operation.name": "process",
            }
            if error is None:
                self._attributes["process", queue] = attributes
            else:
                attributes["error.type"] = _error_type(error) or ""
        self._instruments["process_duration"].record(duration, attributes)

    # -- tracing ---------------------------------------------------------------------------

    def publish_span(
        self, destination: str, kind: str, message_id: str | None, batch_size: int | None = None
    ) -> AbstractContextManager[Any]:
        """A producer span (no-op without tracing)."""
        if self._tracer is None or self._otel is None or self._noop_tracing():
            # Without an SDK the span would only re-activate the current span: nothing to do.
            return _NO_SPAN
        return self._publish_span(destination, kind, message_id, batch_size)

    @contextlib.contextmanager
    def _publish_span(
        self, destination: str, kind: str, message_id: str | None, batch_size: int | None
    ) -> Generator[Any]:
        assert self._tracer is not None
        assert self._otel is not None
        trace = self._otel["trace"]
        attributes: dict[str, Any] = {
            "messaging.system": _system(kind),
            "messaging.destination.name": destination,
            "messaging.operation.name": "publish" if kind == "topic" else "send",
            "messaging.operation.type": "send",
        }
        if message_id is not None:
            attributes["messaging.message.id"] = message_id
        if batch_size is not None:
            attributes["messaging.batch.message_count"] = batch_size
        operation = "publish" if kind == "topic" else "send"
        with self._tracer.start_as_current_span(
            f"{operation} {destination}",
            kind=trace.SpanKind.PRODUCER,
            attributes=attributes,
            # mark_error() records the exception on failure paths: the SDK must not add a
            # second exception event (as consumer spans, _process_span already leaves it out).
            record_exception=False,
            set_status_on_exception=False,
        ) as span:
            yield span

    def inject(self, message: OutgoingMessage, envelope: Envelope) -> dict[str, str] | None:
        """Writes the current trace context into ``message`` according to the propagation settings.

        Envelope headers and the AWS trace header are written into ``message``; the message
        attributes are returned instead (``traceparent`` first, then the other keys in the order of
        ``attribute_keys``), for the caller to add as far as the attribute limit allows.
        """
        if self._otel is None or not self.config.propagation.inject:
            return None
        if not self._otel["trace"].get_current_span().get_span_context().is_valid:
            # Nothing to propagate: every carrier needs a traceparent, written only for a valid
            # span context (baggage alone is never propagated).
            return None
        carrier: dict[str, str] = {}
        self._propagator().inject(carrier)
        traceparent = carrier.get("traceparent")
        if not traceparent:
            return None
        from fanferro.envelopes import supports_headers

        attributes: dict[str, str] | None = None
        for target in self.config.propagation.inject:
            if target is Carrier.MESSAGE_ATTRIBUTES:
                keys = self.config.propagation.attribute_keys
                attributes = {
                    key: carrier[key]
                    for key in sorted(keys, key=lambda key: key != "traceparent")
                    if carrier.get(key) and key not in message.attributes
                }
            elif target is Carrier.ENVELOPE and supports_headers(envelope):
                for key, value in carrier.items():
                    if value and key.isalnum() and key.islower():
                        message.headers.setdefault(key, value)
            elif target is Carrier.AWS_TRACE_HEADER and message.trace_header is None:
                message.trace_header = xray_from_traceparent(traceparent)
        return attributes

    def extract(self, message: Message[Any]) -> Any:
        """The trace context carried by ``message`` (``None`` if absent)."""
        if self._otel is None:
            return None
        for source in self.config.propagation.extract:
            carrier: dict[str, str] = {}
            if source is Carrier.MESSAGE_ATTRIBUTES:
                for key in ("traceparent", "tracestate", "baggage"):
                    value = message.raw_attributes.get(key)
                    if value is not None and isinstance(value.value, str):
                        carrier[key] = value.value
            elif source is Carrier.ENVELOPE:
                for key in ("traceparent", "tracestate", "baggage"):
                    value = message.headers.get(key)
                    if isinstance(value, str):
                        carrier[key] = value
            elif source is Carrier.AWS_TRACE_HEADER and message.trace_header:
                traceparent = traceparent_from_xray(message.trace_header)
                if traceparent:
                    carrier["traceparent"] = traceparent
            if "traceparent" in carrier:
                context = self._propagator().extract(carrier)
                span_context = self._otel["trace"].get_current_span(context).get_span_context()
                if span_context.is_valid:
                    return context
        return None

    def process_span(self, message: Message[Any], queue: str) -> AbstractContextManager[Any]:
        """A consumer span around processing ``message`` (no-op without tracing)."""
        if self._tracer is None or self._otel is None:
            return _NO_SPAN
        if self._noop_tracing():
            # Without an SDK the span records nothing and only makes the span of the extracted
            # producer context the current one (propagation continues through the handler).
            if self.config.consumer_span_parent == "child" and (parent := self.extract(message)) is not None:
                trace = self._otel["trace"]
                return trace.use_span(trace.get_current_span(parent))
            return _NO_SPAN
        return self._process_span(message, queue)

    @contextlib.contextmanager
    def _process_span(self, message: Message[Any], queue: str) -> Generator[Any]:
        assert self._tracer is not None
        assert self._otel is not None
        trace = self._otel["trace"]
        parent = self.extract(message)
        attributes: dict[str, Any] = {
            "messaging.system": "aws_sqs",
            "messaging.destination.name": queue,
            "messaging.operation.name": "process",
            "messaging.operation.type": "process",
            "messaging.message.id": message.id,
            "messaging.message.body.size": len(message.data),
            "fanferro.receive_count": message.receive_count,
        }
        if message.type:
            attributes["fanferro.message_type"] = message.type
        if message.group_id:
            attributes["messaging.message.group.id"] = message.group_id
        links = []
        context = parent
        if parent is not None and self.config.consumer_span_parent == "link":
            links = [trace.Link(trace.get_current_span(parent).get_span_context())]
            context = None
        with self._tracer.start_as_current_span(
            f"process {queue}",
            context=context,
            kind=trace.SpanKind.CONSUMER,
            attributes=attributes,
            links=links,
            record_exception=False,
            set_status_on_exception=False,
        ) as span:
            yield span

    def mark_error(self, span: Any, error: BaseException, text: str | None = None) -> None:
        """Records ``error`` on ``span``, whose status says ``text`` (default: the error's)."""
        if span is None or self._otel is None:
            return
        trace = self._otel["trace"]
        span.record_exception(error)
        span.set_status(trace.Status(trace.StatusCode.ERROR, text or str(error) or type(error).__name__))
        span.set_attribute("error.type", _error_type(error) or "")

    def mark_failed_entries(self, span: Any, errors: Sequence[BaseException], total: int) -> None:
        """Records on a batch's ``span`` that ``errors`` of its ``total`` messages were not sent, if any."""
        if errors:
            error = errors[0]
            text = f"{len(errors)} of {total} messages failed: {str(error) or type(error).__name__}"
            self.mark_error(span, error, text)


monotonic: Callable[[], float] = time.perf_counter
"""Monotonic clock used for durations."""
