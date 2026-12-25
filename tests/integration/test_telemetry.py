from __future__ import annotations

import asyncio
import dataclasses
import datetime
import gc
import itertools
import logging
import time
import weakref
from collections.abc import Iterator
from typing import Any

import pytest
from opentelemetry import context as otel_context
from opentelemetry import trace
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode

import fanferro
from fanferro import testing
from fanferro.envelopes import CloudEventsEnvelope
from fanferro.idempotency import InMemoryIdempotencyStore, idempotent
from fanferro.stats import EngineStats
from fanferro.telemetry import Carrier, Propagation
from fanferro.testing import consume_until, drain
from tests.global_state import restored_global_state
from tests.helpers import OrderCreated


@pytest.fixture
def otel() -> Iterator[tuple[TracerProvider, InMemorySpanExporter, MeterProvider, InMemoryMetricReader]]:
    exporter = InMemorySpanExporter()
    tracer_provider = TracerProvider()
    tracer_provider.add_span_processor(SimpleSpanProcessor(exporter))
    reader = InMemoryMetricReader()
    meter_provider = MeterProvider(metric_readers=[reader])
    yield tracer_provider, exporter, meter_provider, reader
    tracer_provider.shutdown()
    meter_provider.shutdown()


def metric_names(reader: InMemoryMetricReader) -> set[str]:
    data = reader.get_metrics_data()
    names: set[str] = set()
    if data is None:
        return names
    for resource_metrics in data.resource_metrics:
        for scope in resource_metrics.scope_metrics:
            names.update(metric.name for metric in scope.metrics)
    return names


@pytest.mark.parametrize(
    "carrier",
    [Carrier.MESSAGE_ATTRIBUTES, Carrier.ENVELOPE, Carrier.AWS_TRACE_HEADER],
)
async def test_trace_propagation(otel: Any, carrier: Carrier, name: Any) -> None:
    tracer_provider, exporter, meter_provider, reader = otel
    telemetry = fanferro.Telemetry(
        tracer_provider=tracer_provider,
        meter_provider=meter_provider,
        propagation=Propagation(inject=(carrier,), extract=(carrier,)),
    )
    # The envelope carrier is the CloudEvents distributed tracing extension.
    envelope = fanferro.envelopes.CloudEvents() if carrier is Carrier.ENVELOPE else None
    client = testing.memory_client(telemetry=telemetry, envelope=envelope)
    queue = client.queue(name("traced"))
    handler_spans: list[Any] = []
    consumer = client.consumer(queue, wait_time=1)
    tracer = tracer_provider.get_tracer("test")

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        with tracer.start_as_current_span("handler work") as span:
            handler_spans.append(span)

    async with client:
        with tracer.start_as_current_span("request"):
            await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: len(handler_spans) == 1)
    spans = {span.name: span for span in exporter.get_finished_spans()}
    producer = spans[f"send {queue.name}"]
    process = spans[f"process {queue.name}"]
    work = spans["handler work"]
    assert producer.kind is SpanKind.PRODUCER
    assert process.kind is SpanKind.CONSUMER
    assert process.context.trace_id == producer.context.trace_id
    assert process.parent is not None
    assert process.parent.span_id == producer.context.span_id
    assert work.parent is not None
    assert work.parent.span_id == process.context.span_id
    assert producer.attributes["messaging.system"] == "aws_sqs"
    assert process.attributes["messaging.message.id"]
    names = metric_names(reader)
    assert {
        "messaging.client.sent.messages",
        "messaging.process.duration",
        "messaging.client.consumed.messages",
    } <= names
    assert "fanferro.consumer.messages_acked" in names
    await client.close()


async def test_aws_notifications_are_sent_without_trace_context(otel: Any, name: Any) -> None:
    # The AwsNotifications envelope sends a body as an AWS service does (tests put S3 and
    # EventBridge events on queues with it): no attributes, so no trace context either, and the
    # consumer's span starts a trace of its own rather than joining the test's.
    tracer_provider, exporter, meter_provider, _ = otel
    telemetry = fanferro.Telemetry(tracer_provider=tracer_provider, meter_provider=meter_provider)
    client = testing.memory_client(telemetry=telemetry)
    queue = client.queue(name("notified"))
    seen: list[fanferro.aws.S3Event] = []
    consumer = client.consumer(queue, wait_time=1)

    @consumer.route(fanferro.aws.S3Event)
    async def handle(event: fanferro.aws.S3Event) -> None:
        seen.append(event)

    notification = {"Service": "Amazon S3", "Event": "s3:TestEvent", "Bucket": "uploads"}
    async with client:
        with tracer_provider.get_tracer("test").start_as_current_span("test"):
            await queue.send(notification, envelope=fanferro.envelopes.AwsNotifications())
        [stored] = await testing.peek(queue)
        assert stored.raw_attributes == {}
        await consume_until(consumer, lambda: len(seen) == 1)
    spans = {span.name: span for span in exporter.get_finished_spans()}
    producer, process = spans[f"send {queue.name}"], spans[f"process {queue.name}"]
    assert process.parent is None
    assert process.context.trace_id != producer.context.trace_id


async def test_every_consumer_statistic_is_exported(otel: Any, name: Any) -> None:
    """Each number of consumer.stats() and its engine is an observable fanferro.consumer.* instrument."""
    _, _, meter_provider, reader = otel
    client = testing.memory_client(telemetry=fanferro.Telemetry(meter_provider=meter_provider, tracing=False))
    queue = client.queue(name("exported"))
    consumer = client.consumer(
        queue,
        wait_time=1,
        middleware=[idempotent(InMemoryIdempotencyStore())],
        dead_letter=fanferro.DeadLetterPolicy(on_unroutable="discard", on_decode_error="discard"),
    )
    handled: list[OrderCreated] = []

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        handled.append(order)

    async with client:
        await queue.send(OrderCreated(order_id=1), id="order-1")
        await queue.send(OrderCreated(order_id=1), id="order-1")  # a duplicate
        await queue.send({"order_id": 2}, type="orders.unknown")  # no route takes it
        await queue.send(b"{oops", type=client.types.name_of(OrderCreated), content_type="application/json")
        await consume_until(
            consumer,
            lambda: (
                len(handled) == 1
                and consumer.stats().duplicates == 1
                and consumer.stats().unroutable == 1
                and consumer.stats().decode_failures == 1
            ),
        )
        data = reader.get_metrics_data()
        stats = consumer.stats()
    assert data is not None
    exported = {
        metric.name: metric
        for resource_metrics in data.resource_metrics
        for scope in resource_metrics.scope_metrics
        for metric in scope.metrics
        if metric.name.startswith("fanferro.consumer.")
    }
    gauges = {"leases", "available_permits", "in_flight", "settling", "buffered", "pollers", "active"}
    fields = [field.name for field in dataclasses.fields(EngineStats) if field.name not in ("state", "paused")]
    own = {"active": "active", "duplicates": "duplicates", "unroutable": "unroutable"}
    own |= {"retried": "retried", "discarded": "discarded"}
    own["decode_failures"] = "message_decode_failures"  # the engine's decode_failures counts transport failures
    assert sorted(exported) == sorted(f"fanferro.consumer.{metric}" for metric in [*fields, *own.values()])
    attributes = {"messaging.destination.name": consumer.queue_name, "messaging.system": "aws_sqs"}
    for metric in [*fields, *own.values()]:
        instrument = exported[f"fanferro.consumer.{metric}"]
        assert instrument.data.is_monotonic is (metric not in gauges), metric
        assert instrument.unit == (
            "{request}"
            if metric.endswith(("_requests", "_receives", "receive_errors"))
            else "{poller}"
            if metric == "pollers"
            else "{message}"
        ), metric
        [point] = instrument.data.data_points
        assert dict(point.attributes or {}) == attributes
    received = exported["fanferro.consumer.messages_received"].data.data_points[0]
    assert received.value == stats.engine.messages_received == 4
    for field, metric in own.items():
        [point] = exported[f"fanferro.consumer.{metric}"].data.data_points
        expected = {"active": 0, "retried": 0, "discarded": 2}.get(field, 1)  # unroutable, undecodable: discarded
        assert point.value == getattr(stats, field) == expected, field
    await client.close()


def readings(reader: InMemoryMetricReader) -> dict[str, dict[str | None, float]]:
    """The data points of each instrument, by queue (``None``: no attributes): one per queue."""
    data = reader.get_metrics_data()
    assert data is not None
    found: dict[str, dict[str | None, float]] = {}
    for resource_metrics in data.resource_metrics:
        for scope in resource_metrics.scope_metrics:
            for metric in scope.metrics:
                points = found.setdefault(metric.name, {})
                for point in metric.data.data_points:
                    queue = dict(point.attributes or {}).get("messaging.destination.name")
                    assert queue is None or isinstance(queue, str)
                    assert queue not in points, f"{metric.name} has two data points for {queue}"
                    points[queue] = getattr(point, "value", 0)
    return found


async def test_clients_of_a_meter_provider_report_through_one_set_of_instruments(
    otel: Any, name: Any, caplog: pytest.LogCaptureFixture
) -> None:
    # Regression (#397): each client registered its own observable instruments, which an SDK meter
    # answers with the instruments it already has, dropping the new callbacks: only the first client
    # of a meter provider was reported, and nothing once it was freed.
    caplog.set_level(logging.WARNING, logger="opentelemetry")
    _, _, meter_provider, reader = otel
    telemetry = fanferro.Telemetry(meter_provider=meter_provider, tracing=False)
    queue_name = name("shared")
    closed_bytes = 0
    for order_id in range(3):  # a client per job, closed and freed
        async with testing.memory_client(telemetry=telemetry) as client:
            await client.queue(queue_name).send(OrderCreated(order_id=order_id))
            closed_bytes += client.metrics().client.bytes_published
    del client
    gc.collect()
    assert closed_bytes > 0
    assert readings(reader)["fanferro.client.bytes_published"] == {None: closed_bytes}

    async def consuming(count: int) -> tuple[fanferro.Client, fanferro.Consumer]:
        # Two live clients consume queues of the same name (one broker each).
        client = testing.memory_client(telemetry=telemetry)
        await client.__aenter__()
        queue = client.queue(queue_name)
        consumer = client.consumer(queue, wait_time=1)
        consumer.route(OrderCreated)(_ignore)
        for order_id in range(count):
            await queue.send(OrderCreated(order_id=order_id))
        await consumer.start()
        await testing.wait_for(lambda: consumer.stats().processed == count)
        return client, consumer

    first, first_consumer = await consuming(2)
    second, second_consumer = await consuming(3)
    try:
        live_bytes = first.metrics().client.bytes_published + second.metrics().client.bytes_published
        observed = readings(reader)
        assert observed["fanferro.consumer.messages_received"] == {queue_name: 5}
        assert observed["fanferro.consumer.available_permits"] == {
            queue_name: first_consumer.stats().engine.available_permits
            + second_consumer.stats().engine.available_permits
        }
        assert observed["fanferro.client.bytes_published"] == {None: closed_bytes + live_bytes}

        # A closed client is freed; its counters keep counting in the totals, its gauges no longer.
        await first.close()
        runtime = weakref.ref(first._telemetry)
        del first, first_consumer
        gc.collect()
        assert runtime() is None
        observed = readings(reader)
        assert observed["fanferro.consumer.messages_received"] == {queue_name: 5}
        assert observed["fanferro.consumer.available_permits"] == {
            queue_name: second_consumer.stats().engine.available_permits
        }
        assert observed["fanferro.client.bytes_published"] == {None: closed_bytes + live_bytes}

        # A consumer started again counts from zero: the total keeps what it counted before.
        await second_consumer.stop()
        await second.queue(queue_name).send(OrderCreated(order_id=9))
        await second_consumer.start()
        await testing.wait_for(lambda: readings(reader)["fanferro.consumer.messages_acked"] == {queue_name: 6})
        assert second_consumer.stats().engine.messages_acked == 1
        assert readings(reader)["fanferro.consumer.messages_received"] == {queue_name: 6}
    finally:
        await second.close()
    assert [record.getMessage() for record in caplog.records if record.name.startswith("opentelemetry")] == []


async def _ignore(order: OrderCreated) -> None:
    pass


async def test_each_publish_carries_its_own_trace_context(otel: Any, name: Any) -> None:
    """A shared attributes dict must not keep the trace context of the first publish."""
    tracer_provider, exporter, meter_provider, _ = otel
    telemetry = fanferro.Telemetry(tracer_provider=tracer_provider, meter_provider=meter_provider)
    client = testing.memory_client(telemetry=telemetry)
    queue = client.queue(name("shared-attributes"))
    tracer = tracer_provider.get_tracer("test")
    common = {"tenant": "acme"}
    async with client:
        for request in ("first", "second"):
            with tracer.start_as_current_span(request):
                await queue.send(OrderCreated(order_id=1), attributes=common)
        received = await drain(queue)
    assert common == {"tenant": "acme"}
    requests = {span.name: span for span in exporter.get_finished_spans() if span.name in ("first", "second")}
    trace_ids = {str(message.attribute("traceparent")).split("-")[1] for message in received}
    assert trace_ids == {f"{span.context.trace_id:032x}" for span in requests.values()}


_NOON = datetime.datetime(2026, 12, 24, 12, tzinfo=datetime.UTC)
"""A time for messages whose size counts: that of now is shorter when its microseconds end in zeros."""


def _request_context_with_tracestate() -> Any:
    """A remote parent context whose trace state a vendor filled (as in incoming request headers)."""
    parent = trace.SpanContext(
        trace_id=0x5759E988BD862E3FE1BE46A994272793,
        span_id=0x53995C3F42CD8AD8,
        is_remote=True,
        trace_flags=trace.TraceFlags(trace.TraceFlags.SAMPLED),
        trace_state=trace.TraceState([("vendor", "abc")]),
    )
    return trace.set_span_in_context(trace.NonRecordingSpan(parent))


async def test_trace_context_never_pushes_a_message_over_the_attribute_limit(otel: Any, name: Any) -> None:
    tracer_provider, exporter, meter_provider, _ = otel
    telemetry = fanferro.Telemetry(tracer_provider=tracer_provider, meter_provider=meter_provider)
    client = testing.memory_client(telemetry=telemetry)
    queue = client.queue(name("attribute-budget"))
    other = client.queue(name("attribute-budget-other"))
    warnings: list[fanferro.Event] = []
    client.on("config.warning", warnings.append)
    handled: list[fanferro.Message[Any]] = []
    consumer = client.consumer(queue, wait_time=1)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        handled.append(message)

    def attributes(count: int) -> dict[str, str]:
        return {f"a{i}": "x" for i in range(count)}

    async with client:
        # What the envelope adds by itself (no active span: no trace context).
        own = len((await queue.prepare({"n": 0})).wire.attributes)
        own_binary = len((await queue.prepare(b"\xff")).wire.attributes)
        token = otel_context.attach(_request_context_with_tracestate())
        try:
            await queue.send({"n": 0}, attributes=attributes(98 - own))  # room for both
            await queue.send({"n": 1}, attributes=attributes(99 - own))  # room for traceparent
            await queue.send({"n": 2}, attributes=attributes(99 - own))  # warned once only
            await queue.send({"n": 3}, attributes=attributes(100 - own))  # no room at all
            await queue.send(b"\xff", attributes=attributes(99 - own_binary))  # the base64 encoding needs one
            await other.send({"n": 4}, attributes=attributes(100 - own))  # another destination warns again
        finally:
            otel_context.detach(token)
        await consume_until(consumer, lambda: len(handled) == 5)
        assert len(await drain(other)) == 1
    by_body = {repr(message.body): message for message in handled}
    keys = {
        body: [key for key in ("traceparent", "tracestate") if key in message.raw_attributes]
        for body, message in by_body.items()
    }
    assert keys == {
        repr({"n": 0}): ["traceparent", "tracestate"],
        repr({"n": 1}): ["traceparent"],
        repr({"n": 2}): ["traceparent"],
        repr({"n": 3}): [],
        repr(b"\xff"): [],
    }
    assert all(message.trace_header for message in handled), "the AWS trace header still carries the trace"
    processes = [span for span in exporter.get_finished_spans() if span.name == f"process {queue.name}"]
    assert {span.context.trace_id for span in processes} == {0x5759E988BD862E3FE1BE46A994272793}
    trace_warnings = [event for event in warnings if "trace context" in event.message]
    assert [(event.fields["destination"], event.fields["attributes"]) for event in trace_warnings] == [
        (queue.name, ["tracestate"]),
        (other.name, ["traceparent", "tracestate"]),
    ]
    assert "AWS trace header" in trace_warnings[0].message


@pytest.mark.parametrize("how", ["send", "send_batch", "prepare", "middleware", "offloaded"])
async def test_trace_context_never_pushes_a_message_over_the_size_limit(how: str, otel: Any, name: Any) -> None:
    # A message within some hundred bytes of the limit was refused inside a span and sent outside of one (#522).
    tracer_provider, _, meter_provider, _ = otel

    async def unchanged(context: Any, call_next: Any) -> Any:
        return await call_next(context)

    def new_client(traced: bool) -> fanferro.Client:
        return testing.memory_client(
            telemetry=fanferro.Telemetry(tracer_provider=tracer_provider, meter_provider=meter_provider)
            if traced
            else fanferro.Telemetry.disabled(),
            publish_middleware=[unchanged] if how == "middleware" else [],
        )

    async def outcomes(client: fanferro.Client) -> tuple[list[bool], list[list[str]]]:
        """Which sizes the queue takes, and the trace attributes of each message that it took."""
        payloads = fanferro.LargePayloads(bucket="payloads") if how == "offloaded" else None
        if payloads is not None:
            assert client.broker is not None
            client.broker.create_bucket("payloads")
        attributes = fanferro.QueueAttributes(max_message_size=1024)
        queue = client.queue(name("size-budget"), attributes=attributes, large_payloads=payloads)
        taken: list[bool] = []
        for size in range(450, 1025, 3):
            # The payload, or the attributes beside the pointer to one, take up the room.
            body: Any = b"x" * 2000 if payloads is not None else b"x" * size
            options: dict[str, Any] = {"id": "1", "time": _NOON}
            if payloads is not None:
                options["attributes"] = {"filler": "x" * size}
            try:
                if how == "send_batch":
                    await queue.send_batch([fanferro.OutgoingMessage(body, **options)])
                elif how == "prepare":
                    await client.publish_prepared(await queue.prepare(body, **options))
                else:
                    await queue.send(body, **options)
            except (fanferro.MessageTooLargeError, fanferro.BatchPublishError):
                taken.append(False)
            else:
                taken.append(True)
        received = await testing.peek(queue)
        keys = [[key for key in ("traceparent", "tracestate") if key in m.raw_attributes] for m in received]
        return taken, keys

    async with new_client(traced=False) as plain:
        expected, _ = await outcomes(plain)
    assert True in expected
    assert False in expected
    async with new_client(traced=True) as client:
        warnings: list[fanferro.Event] = []
        client.on("config.warning", warnings.append)
        token = otel_context.attach(_request_context_with_tracestate())
        try:
            taken, keys = await outcomes(client)
        finally:
            otel_context.detach(token)
    assert taken == expected
    # As much of it as fits: all, then without the tracestate, then none.
    assert [list(group) for group, _ in itertools.groupby(keys)] == [["traceparent", "tracestate"], ["traceparent"], []]
    [warning] = [event for event in warnings if "trace context" in event.message]
    assert warning.fields["attributes"] == ["tracestate"]
    assert "1024 bytes" in warning.message


def _presigning(bucket: str, **options: Any) -> fanferro.LargePayloads:
    return fanferro.LargePayloads(bucket, reference="url", create_bucket=True, **options)


@pytest.mark.parametrize("how", ["send", "send_batch", "prepare", "prepare_batch", "middleware"])
@pytest.mark.parametrize("kind", ["queue", "topic"])
async def test_trace_context_makes_room_for_a_presigned_pointer(
    how: str, kind: str, client_factory: Any, otel: Any, name: Any
) -> None:
    # How long the URL is, is known once the payload is uploaded: the trace context was still in it then (#592).
    tracer_provider, _, meter_provider, _ = otel

    async def unchanged(context: Any, call_next: Any) -> Any:
        return await call_next(context)

    destination, payloads = name("room"), _presigning(name("room-payloads"), always=True)
    middleware = [unchanged] if how == "middleware" else []
    telemetry = fanferro.Telemetry(tracer_provider=tracer_provider, meter_provider=meter_provider)
    clients = [
        client_factory(telemetry=telemetry, publish_middleware=middleware, large_payloads=payloads)
        for telemetry in (fanferro.Telemetry.disabled(), telemetry)
    ]
    limit = 4096 if kind == "queue" else 256 * 1024

    async def send(client: fanferro.Client, filler: int) -> fanferro.PublishResult:
        options: dict[str, Any] = {"id": "1", "time": _NOON, "attributes": {"filler": "x" * filler}}
        target: fanferro.Queue | fanferro.Topic
        if kind == "queue":
            settings = fanferro.QueueAttributes(max_message_size=limit)
            target = client.queue(destination, attributes=settings)
        else:
            target = client.topic(destination)
        if how == "send_batch":
            message = fanferro.OutgoingMessage(b"x" * 5000, **options)
            return (await target.publish_batch([message], raise_on_failure=True)).successful[0]
        if how.startswith("prepare"):
            prepared = await target.prepare(b"x" * 5000, **options)
            prepared = fanferro.PreparedMessage.from_json(prepared.to_json())
            if how == "prepare":
                return await client.publish_prepared(prepared)
            return (await client.publish_prepared_batch([prepared], raise_on_failure=True)).successful[0]
        return await target.publish(b"x" * 5000, **options)

    plain, client = clients
    await plain.provision()  # creates the bucket
    warnings: list[fanferro.Event] = []
    client.on("config.warning", warnings.append)
    fits = limit - (await send(plain, 1)).size + 1
    refused = (fanferro.MessageTooLargeError, fanferro.BatchPublishError)
    assert (await send(plain, fits)).size == limit
    with pytest.raises(refused):
        await send(plain, fits + 1)
    traceparent, tracestate = 11 + 6 + 55, 10 + 6 + 10
    token = otel_context.attach(_request_context_with_tracestate())
    try:
        # Both fit, to the byte; without the tracestate; without either.
        assert (await send(client, fits - traceparent - tracestate)).size == limit
        assert not [event for event in warnings if "trace context" in event.message]
        assert (await send(client, fits - traceparent - tracestate + 1)).size == limit - tracestate + 1
        assert (await send(client, fits - traceparent)).size == limit
        assert (await send(client, fits - traceparent + 1)).size == limit - traceparent + 1
        assert (await send(client, fits)).size == limit
        with pytest.raises(refused):
            await send(client, fits + 1)
    finally:
        otel_context.detach(token)
    [warning] = [event for event in warnings if "trace context" in event.message]
    assert warning.fields["attributes"] == ["tracestate"]
    assert f"{limit} bytes" in warning.message
    assert warning.fields["destination"] == destination


@pytest.mark.parametrize("carriers", ["envelope", "both"])
@pytest.mark.parametrize("why", ["one more digit", "offloaded for it"])
async def test_a_trace_in_the_envelope_makes_room_for_a_presigned_pointer(
    why: str, carriers: str, otel: Any, name: Any
) -> None:
    # In S3 the trace context of an envelope takes no room, but it makes the payload larger: its size may take one more
    # digit in the pointer, or it may be what takes the message over the threshold.
    tracer_provider, _, meter_provider, _ = otel
    inject = (Carrier.ENVELOPE,) if carriers == "envelope" else (Carrier.MESSAGE_ATTRIBUTES, Carrier.ENVELOPE)
    traced = fanferro.Telemetry(
        tracer_provider=tracer_provider, meter_provider=meter_provider, propagation=Propagation(inject=inject)
    )

    cases: list[tuple[int, int]] = []  # of the body and of an attribute, around what fits without a trace

    async def sizes(telemetry: fanferro.Telemetry) -> tuple[list[int | None], list[bool], list[bool]]:
        """The size of each message or ``None`` if it is refused, whether it is offloaded, and whether traced."""
        async with testing.memory_client(telemetry=telemetry) as client:
            assert client.broker is not None
            client.broker.create_bucket("payloads")
            digit = why == "one more digit"
            queue = client.queue(
                name("room"),
                attributes=fanferro.QueueAttributes(max_message_size=2048),
                large_payloads=_presigning("payloads", always=digit, **({} if digit else {"threshold": 2000})),
                envelope=CloudEventsEnvelope(),
            )

            async def send(body: int, filler: int) -> fanferro.PublishResult:
                return await queue.send("x" * body, id="1", time=_NOON, attributes={"filler": "x" * filler})

            taken: list[int | None] = []
            offloaded = []
            if not cases:
                first = await send(5000 if digit else 1, 1)
                room = (2048 if digit else 2000) - first.size + 1
                if digit:
                    assert first.offloaded is not None
                    assert first.offloaded.size is not None
                    overhead = first.offloaded.size - 5000
                    cases.extend((9999 - overhead - less, room + more) for less in (0, 60, 300) for more in (-1, 0, 1))
                else:
                    cases.extend((1, room - less) for less in (0, 1, 60, 120, 300))
                await testing.drain(queue)
            for case in cases:
                try:
                    result = await send(*case)
                except fanferro.MessageTooLargeError:
                    taken.append(None)
                else:
                    taken.append(result.size)
                    offloaded.append(result.offloaded is not None)
            received = await testing.drain(queue)
            return taken, offloaded, ["traceparent" in message.headers for message in received]

    expected, offloaded, _ = await sizes(fanferro.Telemetry.disabled())
    assert set(offloaded) == {why == "one more digit"}
    token = otel_context.attach(_request_context_with_tracestate())
    try:
        taken, _, headers = await sizes(traced)
    finally:
        otel_context.detach(token)
    assert [size is None for size in taken] == [size is None for size in expected]
    assert set(headers) == {True, False}, "left out only where it takes room"


async def test_a_trace_in_the_envelope_stays_where_a_presigned_pointer_has_room(otel: Any, name: Any) -> None:
    tracer_provider, _, meter_provider, _ = otel
    inject = (Carrier.ENVELOPE,)
    telemetry = fanferro.Telemetry(
        tracer_provider=tracer_provider, meter_provider=meter_provider, propagation=Propagation(inject=inject)
    )
    async with testing.memory_client(telemetry=telemetry) as client:
        assert client.broker is not None
        client.broker.create_bucket("payloads")
        warnings: list[fanferro.Event] = []
        client.on("config.warning", warnings.append)
        # Payloads that may be too large to be offloaded are looked at, however much room there is.
        payloads = _presigning("payloads", threshold=9000, max_bytes=12_000)
        queue = client.queue(name("roomy"), large_payloads=payloads, envelope=CloudEventsEnvelope())
        token = otel_context.attach(_request_context_with_tracestate())
        try:
            # With the trace over the threshold of 9,000 bytes, or with five digits in its size, and not without.
            sent = [await queue.send("x" * size, time=_NOON) for size in range(8600, 10_000, 40)]
        finally:
            otel_context.detach(token)
        assert {result.offloaded is None for result in sent} == {True, False}
        received = await testing.drain(queue)
        assert len(received) == len(sent)
        assert all("traceparent" in message.headers for message in received)
        assert not [event for event in warnings if "trace context" in event.message]


@pytest.mark.parametrize("batch", [False, True])
async def test_a_trace_that_the_envelope_carries_too_is_not_reported_as_left_out(
    batch: bool, otel: Any, name: Any
) -> None:
    tracer_provider, _, meter_provider, _ = otel
    telemetry = fanferro.Telemetry(
        tracer_provider=tracer_provider,
        meter_provider=meter_provider,
        propagation=Propagation(inject=(Carrier.MESSAGE_ATTRIBUTES, Carrier.ENVELOPE)),
    )
    async with testing.memory_client(telemetry=telemetry) as client:
        assert client.broker is not None
        client.broker.create_bucket("payloads")
        warnings: list[fanferro.Event] = []
        client.on("config.warning", warnings.append)
        queue = client.queue(
            name("twice"),
            attributes=fanferro.QueueAttributes(max_message_size=2048),
            large_payloads=_presigning("payloads", always=True),
            envelope=CloudEventsEnvelope(),
        )

        async def send(filler: int) -> fanferro.PublishResult:
            message = fanferro.OutgoingMessage("x" * 5000, id="1", time=_NOON, attributes={"filler": "x" * filler})
            if batch:
                return (await queue.publish_batch([message], raise_on_failure=True)).successful[0]
            return await queue.publish(message)

        token = otel_context.attach(_request_context_with_tracestate())
        try:
            room = 2048 - (await send(1)).size + 1
            assert (await send(room + 40)).size < 2048
        finally:
            otel_context.detach(token)
        [_, received] = await testing.drain(queue)
        assert "traceparent" not in received.raw_attributes
        assert "traceparent" in received.headers
        assert not [event for event in warnings if "trace context" in event.message]


@pytest.mark.parametrize("how", ["envelope", "envelope alone", "custom types", "not to be offloaded"])
async def test_a_message_that_is_sent_without_a_trace_is_sent_with_one(how: str, otel: Any, name: Any) -> None:
    # The trace context in a CloudEvents envelope counts too, as do the names of types, and what makes a message one
    # that has to be offloaded but may not be.
    tracer_provider, _, meter_provider, _ = otel
    inject: tuple[Carrier, ...] = (Carrier.MESSAGE_ATTRIBUTES,)
    if how.startswith("envelope"):
        inject = (Carrier.ENVELOPE,) if how.endswith("alone") else (Carrier.MESSAGE_ATTRIBUTES, Carrier.ENVELOPE)
    telemetry = fanferro.Telemetry(
        tracer_provider=tracer_provider,
        meter_provider=meter_provider,
        propagation=Propagation(inject=inject),
    )
    payloads: fanferro.LargePayloads | None = None
    attributes: dict[str, Any] = {}
    if how == "not to be offloaded":
        payloads = fanferro.LargePayloads(bucket="payloads", max_bytes=100)
    elif how == "custom types":
        attributes = {f"a{n}": fanferro.AttributeValue("String." + "t" * 200, "v") for n in range(7)}

    async def taken(client: fanferro.Client) -> tuple[list[bool], list[list[str]]]:
        """Which sizes the queue takes, and what the messages that it took carry of the trace."""
        assert client.broker is not None
        client.broker.create_bucket("payloads")
        limit = {"custom types": 2048, "not to be offloaded": 8192}.get(how, 1024)
        queue = client.queue(
            name("size-fits"),
            attributes=fanferro.QueueAttributes(max_message_size=limit),
            large_payloads=payloads,
            envelope=CloudEventsEnvelope() if how.startswith("envelope") else None,
        )
        sizes = []
        for size in range(300, 1100, 7) if limit < 8192 else range(7400, 8200, 7):
            message = fanferro.OutgoingMessage(b"x" * size, id="1", time=_NOON, attributes=attributes)
            for again in (False, True):  # sending it does not change it
                try:
                    await queue.send(message)
                except fanferro.MessageTooLargeError:
                    sizes.append(False)
                else:
                    sizes.append(True)
                assert not again or sizes[-1] == sizes[-2]
            assert not message.headers
        keys = ("traceparent", "tracestate")
        traced = [
            [key for key in keys if f'"{key}"' in m.body or key in m.raw_attributes] for m in await testing.peek(queue)
        ]
        return sizes, traced

    async with testing.memory_client(telemetry=fanferro.Telemetry.disabled()) as plain:
        expected, _ = await taken(plain)
    assert True in expected
    assert False in expected
    async with testing.memory_client(telemetry=telemetry) as client:
        token = otel_context.attach(_request_context_with_tracestate())
        try:
            sizes, traced = await taken(client)
        finally:
            otel_context.detach(token)
    assert sizes == expected
    assert [carried for carried, _ in itertools.groupby(traced)] == [["traceparent", "tracestate"], ["traceparent"], []]


@pytest.mark.parametrize("middleware", [False, True])
async def test_a_message_sent_again_has_the_trace_of_each_send(middleware: bool, otel: Any, name: Any) -> None:
    tracer_provider, _, meter_provider, _ = otel
    everywhere = (Carrier.MESSAGE_ATTRIBUTES, Carrier.ENVELOPE, Carrier.AWS_TRACE_HEADER)
    telemetry = fanferro.Telemetry(
        tracer_provider=tracer_provider, meter_provider=meter_provider, propagation=Propagation(inject=everywhere)
    )
    tracer = tracer_provider.get_tracer("test")
    async with testing.memory_client(telemetry=telemetry) as client:
        if middleware:
            client.publish_middleware.append(lambda context, call_next: call_next(context))
        queue = client.queue(name("sent-again"), envelope=CloudEventsEnvelope())
        message = fanferro.OutgoingMessage({"n": 1})
        for _ in range(2):
            with tracer.start_as_current_span("request"):
                await queue.send(message)
            assert (message.trace_header, message.headers) == (None, {})
        traces = []
        for received in await testing.drain(queue):
            assert received.trace_header is not None
            attribute, header = received.raw_attributes["traceparent"].value, received.headers["traceparent"]
            trace = str(attribute).split("-")[1]
            assert str(header).split("-")[1] == trace
            assert f"1-{trace[:8]}-{trace[8:]}" in received.trace_header
            traces.append(trace)
        assert len(set(traces)) == 2


async def test_a_message_that_could_not_be_encoded_keeps_no_trace(otel: Any, name: Any) -> None:
    # Else its headers count as the application's when it is sent again: with the trace of the first try.
    tracer_provider, _, meter_provider, _ = otel
    telemetry = fanferro.Telemetry(
        tracer_provider=tracer_provider,
        meter_provider=meter_provider,
        propagation=Propagation(inject=(Carrier.ENVELOPE,)),
    )
    async with testing.memory_client(telemetry=telemetry) as client:
        queue = client.queue(name("refused"), envelope=CloudEventsEnvelope())
        refused_by_codec = fanferro.OutgoingMessage({"n": object()}, headers={"tenant": "a"})
        refused_later = fanferro.OutgoingMessage({"n": 1}, headers={"tenant": "a"}, attributes={"fanferro.mine": "1"})
        for message in (refused_by_codec, refused_later):
            with pytest.raises(fanferro.FanferroError):
                await queue.send(message)
            assert message.headers == {"tenant": "a"}


async def test_link_mode_and_errors(otel: Any, name: Any) -> None:
    tracer_provider, exporter, meter_provider, _ = otel
    client = testing.memory_client(
        telemetry=fanferro.Telemetry(
            tracer_provider=tracer_provider, meter_provider=meter_provider, consumer_span_parent="link"
        )
    )
    queue = client.queue(name("linked"))
    consumer = client.consumer(queue, wait_time=1, retry=fanferro.RetryPolicy(max_attempts=1))

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        raise RuntimeError("traced failure")

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: consumer.stats().failed == 1)
    spans = {span.name: span for span in exporter.get_finished_spans()}
    process = spans[f"process {queue.name}"]
    producer = spans[f"send {queue.name}"]
    assert process.context.trace_id != producer.context.trace_id
    assert process.links[0].context.span_id == producer.context.span_id
    assert process.status.status_code is StatusCode.ERROR
    assert any(event.name == "exception" for event in process.events)


async def test_failed_publish_records_the_exception_once(otel: Any, name: Any) -> None:
    tracer_provider, exporter, meter_provider, _ = otel
    telemetry = fanferro.Telemetry(tracer_provider=tracer_provider, meter_provider=meter_provider)
    client = testing.memory_client(telemetry=telemetry)
    queue = client.queue(name("failed-publish"))
    with pytest.raises(fanferro.EncodeError):
        await queue.send(object())  # no codec can encode a plain object
    producers = [span for span in exporter.get_finished_spans() if span.kind is SpanKind.PRODUCER]
    assert len(producers) == 1
    # mark_error() owns error recording on producer spans: the SDK must not add a second event.
    assert [event.name for event in producers[0].events] == ["exception"]
    assert producers[0].status.status_code is StatusCode.ERROR
    await client.close()


async def test_propagation_without_tracing(name: Any) -> None:
    provider = TracerProvider()
    tracer = provider.get_tracer("test")
    client = testing.memory_client(telemetry=fanferro.Telemetry(tracing=False, metrics=False))
    queue = client.queue(name("propagate"))
    async with client:
        with tracer.start_as_current_span("outer") as span, trace.use_span(span):
            await queue.send({"x": 1})
        prepared = await queue.prepare({"x": 1})
        assert "traceparent" not in prepared.wire.attributes, "no active span: nothing to propagate"
    messages = await testing.peek(queue)
    traceparent = str(messages[0].raw_attributes["traceparent"].value)
    assert traceparent.split("-")[1] == format(span.get_span_context().trace_id, "032x")
    provider.shutdown()


async def test_disabled_telemetry(name: Any) -> None:
    client = testing.memory_client(telemetry=fanferro.Telemetry.disabled())
    queue = client.queue(name("quiet"))
    async with client:
        provider = TracerProvider()
        with provider.get_tracer("t").start_as_current_span("outer"):
            prepared = await queue.prepare({"x": 1})
        provider.shutdown()
    assert "traceparent" not in prepared.wire.attributes
    assert prepared.trace_header is None


async def test_trace_context_passes_through_without_an_sdk(name: Any) -> None:
    # Without an SDK, spans record nothing, but a handler still runs in the producer's trace
    # context, so messages it publishes carry that context on.
    # No test leaves a global tracer provider behind (tests/conftest.py checks it).
    assert isinstance(trace.get_tracer_provider(), trace.ProxyTracerProvider)
    client = testing.memory_client()
    queue = client.queue(name("no-sdk"))
    forward = client.queue(name("no-sdk-forward"))
    contexts: list[trace.SpanContext] = []
    consumer = client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        contexts.append(trace.get_current_span().get_span_context())
        await forward.send(message.body)

    traceparent = "00-5759e988bd862e3fe1be46a994272793-53995c3f42cd8ad8-01"
    async with client:
        await queue.send(OrderCreated(order_id=1), attributes={"traceparent": traceparent})
        await consume_until(consumer, lambda: len(contexts) == 1)
        forwarded = await drain(forward)
    assert trace.format_trace_id(contexts[0].trace_id) == "5759e988bd862e3fe1be46a994272793"
    assert trace.format_span_id(contexts[0].span_id) == "53995c3f42cd8ad8"
    assert [message.raw_attributes["traceparent"].value for message in forwarded] == [traceparent]


async def test_a_global_sdk_configured_after_the_client_traces_its_messages(name: Any) -> None:
    # Telemetry looks the global provider up cheaply on each message, so an SDK configured after
    # the client was created (here after its first message) is used from then on.
    assert isinstance(trace.get_tracer_provider(), trace.ProxyTracerProvider)
    client = testing.memory_client()
    queue = client.queue(name("late-sdk"))
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    async with client:
        await queue.send({"x": 1})
        with restored_global_state():
            trace.set_tracer_provider(provider)
            await queue.send({"x": 2})
        await queue.send({"x": 3})
        messages = await drain(queue)
    provider.shutdown()
    assert [span.name for span in exporter.get_finished_spans()] == [f"send {queue.name}"]
    assert ["traceparent" in message.raw_attributes for message in messages] == [False, True, False]


async def test_records_released_at_an_invocations_deadline_are_no_errors(otel: Any) -> None:
    # Their handler never started: a full event with little concurrency raised the error rate.
    tracer_provider, exporter, meter_provider, reader = otel
    telemetry = fanferro.Telemetry(tracer_provider=tracer_provider, meter_provider=meter_provider)
    client = testing.memory_client(telemetry=telemetry)
    queue = client.queue("orders")

    class NoTimeLeft:
        def get_remaining_time_in_millis(self) -> int:
            return 500  # less than the margin of 1 s

    async def handle(body: dict[str, int]) -> None:
        raise AssertionError("no time left")

    released: list[fanferro.Event] = []
    client.on("message.released", released.append)
    handler = fanferro.aws_lambda.sqs_handler(client, handle)
    async with client:
        await queue.send({"n": 1})
        await handler.handle(await testing.receive_sqs_event(queue), NoTimeLeft())
    assert len(released) == 1
    (span,) = [span for span in exporter.get_finished_spans() if span.kind is SpanKind.CONSUMER]
    assert span.status.status_code is not StatusCode.ERROR
    assert not span.events
    points = [
        point
        for resource_metrics in reader.get_metrics_data().resource_metrics
        for scope in resource_metrics.scope_metrics
        for metric in scope.metrics
        if metric.name == "messaging.process.duration"
        for point in metric.data.data_points
    ]
    assert points
    assert all("error.type" not in point.attributes for point in points)


@pytest.mark.parametrize("claimed", [False, True], ids=["duplicate", "claimed elsewhere"])
async def test_a_message_skipped_or_put_off_is_no_error(otel: Any, claimed: bool) -> None:
    # Nothing failed, but each one raised the error rate.
    tracer_provider, exporter, meter_provider, reader = otel
    telemetry = fanferro.Telemetry(tracer_provider=tracer_provider, meter_provider=meter_provider)
    client = testing.memory_client(telemetry=telemetry)
    queue = client.queue("orders")
    store = InMemoryIdempotencyStore()
    consumer = client.consumer(queue, wait_time=1, concurrency=1, middleware=[idempotent(store)])

    @consumer.default
    async def handle(body: dict[str, int]) -> None:
        pass

    async with client:
        if claimed:
            await store.claim("orders:order-1", lock_ttl=60)
        else:
            await queue.send({"n": 1}, id="order-1")
        await queue.send({"n": 1}, id="order-1")
        await consume_until(
            consumer, lambda: consumer.stats().duplicates + consumer.stats().engine.messages_requeued == 1
        )
    spans = [span for span in exporter.get_finished_spans() if span.kind is SpanKind.CONSUMER]
    assert len(spans) == 1 + (not claimed)
    assert all(span.status.status_code is not StatusCode.ERROR and not span.events for span in spans)
    points = [
        point
        for resource_metrics in reader.get_metrics_data().resource_metrics
        for scope in resource_metrics.scope_metrics
        for metric in scope.metrics
        if metric.name == "messaging.process.duration"
        for point in metric.data.data_points
    ]
    assert [(point.count, "error.type" in point.attributes) for point in points] == [(len(spans), False)]


@pytest.mark.parametrize(("fails", "prepared"), [("all", False), ("one", False), ("encoding", False), ("all", True)])
async def test_the_span_of_a_batch_tells_that_messages_failed(otel: Any, fails: str, prepared: bool) -> None:
    # SQS answers a batch for each message, so nothing was raised, and the span looked like a success.
    tracer_provider, exporter, meter_provider, _reader = otel
    broker = testing.MemoryBroker()
    telemetry = fanferro.Telemetry(tracer_provider=tracer_provider, meter_provider=meter_provider)
    client = testing.memory_client(broker=broker, telemetry=telemetry)
    queue = client.queue("orders", attributes=fanferro.QueueAttributes(max_message_size=1024))
    bodies: list[Any] = [{"n": 1}, {"n": 2}, {"n": 3}]
    if fails == "one":
        bodies[1] = "x" * 2_000
    elif fails == "encoding":
        bodies[1] = object()
    async with client:
        await client.provision()
        messages: list[Any] = [await queue.prepare(body) for body in bodies] if prepared else bodies
        exporter.clear()
        if fails == "all":
            broker.fail("sqs:SendMessage", code="AccessDenied")
        send = client.publish_prepared_batch if prepared else queue.send_batch
        result = await send(messages, raise_on_failure=False)
    count = 3 if fails == "all" else 1
    assert len(result.failed) == count
    (span,) = [span for span in exporter.get_finished_spans() if span.kind is SpanKind.PRODUCER]
    assert span.status.status_code is StatusCode.ERROR
    assert span.status.description.startswith(f"{count} of 3 messages failed: ")
    assert span.attributes["error.type"]
    assert len(span.events) == 1  # one exception, not one for each message


def metric_points(reader: InMemoryMetricReader, name: str) -> list[Any]:
    data = reader.get_metrics_data()
    return [
        point
        for resource_metrics in (data.resource_metrics if data is not None else ())
        for scope in resource_metrics.scope_metrics
        for metric in scope.metrics
        if metric.name == name
        for point in metric.data.data_points
    ]


@pytest.mark.parametrize("release", [True, False], ids=["released", "left"])
async def test_a_handler_that_a_stop_cut_off_did_not_succeed(otel: Any, release: bool) -> None:
    # Its span and its duration looked like those of a message that was handled.
    tracer_provider, exporter, meter_provider, reader = otel
    telemetry = fanferro.Telemetry(tracer_provider=tracer_provider, meter_provider=meter_provider)
    client = testing.memory_client(telemetry=telemetry)
    queue = client.queue("orders")
    shutdown = fanferro.ShutdownPolicy(drain_timeout=0.1, release_unfinished=release)
    consumer = client.consumer(queue, wait_time=1, shutdown=shutdown)
    begun = asyncio.Event()

    @consumer.default
    async def handle(body: dict[str, int]) -> None:
        begun.set()
        await asyncio.Event().wait()

    async with client:
        await queue.send({"n": 1})
        async with consumer:
            await asyncio.wait_for(begun.wait(), 20)
    (span,) = [span for span in exporter.get_finished_spans() if span.kind is SpanKind.CONSUMER]
    assert span.status.status_code is StatusCode.ERROR
    assert span.status.description == "cancelled before the message was handled"
    (point,) = metric_points(reader, "messaging.process.duration")
    assert (point.count, point.attributes["error.type"]) == (1, "asyncio.exceptions.CancelledError")


@pytest.mark.parametrize("prefetched", [True, False], ids=["released", "handled"])
async def test_messages_prefetched_at_a_stop_are_consumed_messages_too(otel: Any, prefetched: bool) -> None:
    # messaging.client.consumed.messages fell behind messages_received with each stop under load.
    tracer_provider, _exporter, meter_provider, reader = otel
    telemetry = fanferro.Telemetry(tracer_provider=tracer_provider, meter_provider=meter_provider)
    client = testing.memory_client(telemetry=telemetry)
    queue = client.queue("orders")
    shutdown = fanferro.ShutdownPolicy(release_prefetched=prefetched)
    consumer = client.consumer(queue, wait_time=1, concurrency=1, prefetch=20, shutdown=shutdown)

    @consumer.default
    async def handle(body: dict[str, int]) -> None:
        pass

    async with client:
        await consumer.start()
        await queue.send_batch([{"n": n} for n in range(20)])
        # The engine receives meanwhile, and the consumer's tasks take nothing from it.
        time.sleep(0.5)  # noqa: ASYNC251 - deliberately blocks the event loop
        await consumer.stop()
    received = consumer.stats().engine.messages_received
    assert received > 10
    (point,) = metric_points(reader, "messaging.client.consumed.messages")
    assert point.value == received
