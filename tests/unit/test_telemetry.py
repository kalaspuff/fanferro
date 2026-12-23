"""Telemetry without an OpenTelemetry SDK costs little per message, and notices an SDK configured later (#201)."""

from __future__ import annotations

import asyncio
import gc
import json
import subprocess
import sys
import textwrap
import weakref
from typing import Any

import pytest
from opentelemetry import trace
from opentelemetry.metrics import _internal as metrics_internal
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags

import fanferro
from fanferro.envelopes import Raw
from fanferro.messages import OutgoingMessage
from fanferro.telemetry import (
    _CLIENT_INSTRUMENTS,
    _CONSUMER_INSTRUMENTS,
    _ENGINE_INSTRUMENTS,
    _NO_SPAN,
    _RELAY_INSTRUMENTS,
    TelemetryRuntime,
)
from fanferro.testing import memory_client


class Recorder:
    """Stands in for a metric instrument."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, float]] = []

    def add(self, value: float, attributes: Any = None) -> None:
        self.calls.append(("add", value))

    def record(self, value: float, attributes: Any = None) -> None:
        self.calls.append(("record", value))


def recording(runtime: TelemetryRuntime) -> Recorder:
    recorder = Recorder()
    runtime._instruments = dict.fromkeys(runtime._instruments, recorder)
    return recorder


@pytest.fixture
def no_sdk() -> None:
    # No test leaves a global provider behind (tests/conftest.py checks it).
    assert trace._TRACER_PROVIDER is None
    assert metrics_internal._METER_PROVIDER is None


@pytest.mark.usefixtures("no_sdk")
def test_without_an_sdk_spans_and_metrics_are_skipped() -> None:
    runtime = TelemetryRuntime(fanferro.Telemetry(), "0")
    recorder = recording(runtime)
    assert runtime.publish_span("orders", "queue", "id") is _NO_SPAN
    runtime.record_publish("orders", "queue", 0.1, 1, None)
    runtime.record_consumed("orders", 1)
    runtime.record_process("orders", 0.1, None)
    assert recorder.calls == []


@pytest.mark.usefixtures("no_sdk")
def test_an_sdk_configured_after_the_client_is_used(monkeypatch: pytest.MonkeyPatch) -> None:
    runtime = TelemetryRuntime(fanferro.Telemetry(), "0")
    recorder = recording(runtime)
    tracer_provider, meter_provider = TracerProvider(), MeterProvider()
    # What trace.set_tracer_provider() and metrics.set_meter_provider() set (undone by monkeypatch).
    monkeypatch.setattr(trace, "_TRACER_PROVIDER", tracer_provider)
    monkeypatch.setattr(metrics_internal, "_METER_PROVIDER", meter_provider)
    assert not runtime._noop_tracing()
    assert runtime.publish_span("orders", "queue", "id") is not _NO_SPAN
    runtime.record_publish("orders", "queue", 0.1, 1, None)
    runtime.record_consumed("orders", 1)
    runtime.record_process("orders", 0.1, None)
    assert recorder.calls == [("add", 1), ("record", 0.1), ("add", 1), ("record", 0.1)]
    tracer_provider.shutdown()
    meter_provider.shutdown()


@pytest.mark.usefixtures("no_sdk")
def test_explicit_providers_are_always_used() -> None:
    tracer_provider, meter_provider = TracerProvider(), MeterProvider()
    runtime = TelemetryRuntime(fanferro.Telemetry(tracer_provider=tracer_provider, meter_provider=meter_provider), "0")
    recorder = recording(runtime)
    assert not runtime._noop_tracing()
    runtime.record_publish("orders", "queue", 0.1, 1, None)
    assert recorder.calls == [("add", 1), ("record", 0.1)]
    tracer_provider.shutdown()
    meter_provider.shutdown()


@pytest.mark.usefixtures("no_sdk")
def test_a_provider_named_by_the_environment_is_looked_up(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OTEL_PYTHON_TRACER_PROVIDER", "configured")
    looked_up: list[bool] = []

    def get_tracer_provider() -> Any:
        looked_up.append(True)
        return trace.ProxyTracerProvider()

    monkeypatch.setattr(trace, "get_tracer_provider", get_tracer_provider)
    runtime = TelemetryRuntime(fanferro.Telemetry(), "0")
    looked_up.clear()
    assert runtime._noop_tracing()
    assert looked_up == [True], "the public function loads the provider the environment names"


@pytest.mark.usefixtures("no_sdk")
def test_inject_needs_an_active_span_but_no_sdk() -> None:
    runtime = TelemetryRuntime(fanferro.Telemetry(), "0")
    message = OutgoingMessage(body={})
    assert runtime.inject(message, Raw()) is None
    assert message.trace_header is None
    context = SpanContext(
        trace_id=0x5759E988BD862E3FE1BE46A994272793,
        span_id=0x53995C3F42CD8AD8,
        is_remote=True,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
    )
    with trace.use_span(NonRecordingSpan(context)):
        attributes = runtime.inject(message, Raw())
    assert attributes == {"traceparent": "00-5759e988bd862e3fe1be46a994272793-53995c3f42cd8ad8-01"}
    assert message.trace_header is not None


@pytest.mark.parametrize("provider", ["global", "explicit"])
async def test_closed_clients_are_freed_although_their_instruments_stay_registered(provider: str) -> None:
    # Regression: the observable instruments' callbacks (registered with the meter for good) held the
    # telemetry runtime, and with it the client's core: its SDK clients and connection pool.
    meter_provider = MeterProvider() if provider == "explicit" else None
    telemetry = fanferro.Telemetry(meter_provider=meter_provider)
    client = memory_client(telemetry=telemetry)
    queue = client.queue("q")
    consumer = client.consumer(queue, wait_time=1)

    @consumer.default
    async def handle(message: fanferro.Message[bytes]) -> None: ...

    async with client:
        await queue.send(b"x", type="x")
        await consumer.start()
        await asyncio.sleep(0.05)
    runtime = weakref.ref(client._telemetry)  # it holds the core (the core takes no weak references)
    freed = weakref.ref(client)
    del client, queue, consumer, handle
    gc.collect()
    assert freed() is None
    assert runtime() is None
    if meter_provider is not None:
        meter_provider.shutdown()


GLOBAL_PROVIDER_CLIENTS = """
import asyncio, gc, json, logging
from opentelemetry import metrics
from opentelemetry.metrics import _internal as metrics_internal
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from fanferro.testing import memory_client

logging.basicConfig(level=logging.WARNING)
proxy = metrics_internal._PROXY_METER_PROVIDER

def instruments():
    return [len(meter._instruments) for meter in proxy._meters]

async def client():
    client = memory_client()
    async with client:
        await client.queue("q").send(b"x", type="x")
    return client

async def main():
    for _ in range(20):  # a client per job, closed and freed, before an SDK is configured
        await client()
    gc.collect()
    before_sdk = instruments()
    early = await client()
    reader = InMemoryMetricReader()
    metrics.set_meter_provider(MeterProvider(metric_readers=[reader]))
    late = await client()
    [point] = [
        point
        for resource_metrics in reader.get_metrics_data().resource_metrics
        for scope in resource_metrics.scope_metrics
        for metric in scope.metrics
        if metric.name == "fanferro.client.bytes_published"
        for point in metric.data.data_points
    ]
    print(json.dumps({
        "before_sdk": before_sdk,
        "after_sdk": instruments(),
        "bytes_published": point.value,
        "expected": early.metrics().client.bytes_published + late.metrics().client.bytes_published,
    }))

asyncio.run(main())
"""


def test_clients_of_the_global_provider_share_one_set_of_instruments() -> None:
    # Regression (#397): each client added a meter with its ~40 instruments to the API's proxy
    # provider, never removed. A fresh interpreter, since the proxy forwards to the SDK set for good.
    result = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(GLOBAL_PROVIDER_CLIENTS)],
        capture_output=True,
        encoding="utf-8",
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stderr == ""  # no warning (of a duplicate instrument, say)
    found = json.loads(result.stdout)
    one_set = 4 + sum(
        len(instruments)
        for instruments in (_ENGINE_INSTRUMENTS, _CONSUMER_INSTRUMENTS, _CLIENT_INSTRUMENTS, _RELAY_INSTRUMENTS)
    )
    assert found["before_sdk"] == found["after_sdk"] == [one_set]
    # The clients created before and after the SDK report through the instruments the proxy forwards.
    assert found["bytes_published"] == found["expected"] > 0


async def test_counters_do_not_fall_while_a_client_is_freed_during_a_collection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Regression: a client that another thread freed in the middle of a collection was neither among the
    # live ones nor among those gone, and its counts missed that collection (which reads as a reset).
    provider = MeterProvider()
    held = [memory_client(telemetry=fanferro.Telemetry(meter_provider=provider))]
    async with held[0]:
        await held[0].queue("q").send(b"x", type="t")
    shared = held[0]._telemetry._metrics
    assert shared is not None
    collect = shared._client_callback("fanferro.client.bytes_published", "bytes_published")
    [before] = collect(None)
    assert before.value > 0
    retire_gone = shared._retire_gone

    def freed_after_the_check(metrics: object) -> None:
        retire_gone()
        held.clear()
        gc.collect()

    monkeypatch.setattr(type(shared), "_retire_gone", freed_after_the_check)
    assert [observation.value for observation in collect(None)] == [before.value]
    assert not held
    assert [observation.value for observation in collect(None)] == [before.value]
    provider.shutdown()
