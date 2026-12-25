from __future__ import annotations

import asyncio
import dataclasses
import datetime
import decimal
import gc
import json
import logging
import sys
import time
from typing import Any, Literal

import pytest
from google.protobuf import timestamp_pb2

import fanferro
from fanferro import matchers as m
from fanferro.envelopes import CloudEvents, MetadataProtobufEnvelope, Raw, TomodachiJSONEnvelope
from fanferro.outbox import InMemoryOutbox, OutboxRelay
from fanferro.testing import consume_until, drain, wait_for
from tests.conftest import ClientFactory
from tests.helpers import OrderCancelled, OrderCreated, with_size_limit


async def test_queue_roundtrip_with_metadata(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory(source="urn:service:test", envelope=fanferro.envelopes.CloudEvents())
    queue = client.queue(name("roundtrip"))
    received: list[fanferro.Message[OrderCreated]] = []
    consumer = client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        received.append(message)

    async with client:
        result = await queue.send(
            OrderCreated(order_id=1, total=9.5),
            attributes={"tenant": "acme", "priority": 3},
            headers={"version": 2},
            subject="order/1",
        )
        assert result.transport_message_id
        await consume_until(consumer, lambda: len(received) == 1)
    message = received[0]
    assert message.body == OrderCreated(order_id=1, total=9.5)
    assert message.id == result.message_id
    assert message.type == "test.order_created.v1"
    assert message.source == "urn:service:test"
    assert message.subject == "order/1"
    assert message.headers == {"version": 2}
    assert message.attribute("tenant") == "acme"
    assert message.attribute("priority") == 3
    assert message.receive_count == 1
    assert message.envelope == "cloudevents"
    assert isinstance(message.time, datetime.datetime)
    assert message.outcome == "acked"
    assert (await queue.approximate_count()).visible == 0


async def test_default_raw_envelope(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("lean"))
    typed: list[fanferro.Message[OrderCreated]] = []
    untyped: list[fanferro.Message[Any]] = []
    consumer = client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        typed.append(message)

    @consumer.default
    async def other(message: fanferro.Message) -> None:
        untyped.append(message)

    async with client:
        result = await queue.send(OrderCreated(order_id=1, total=9.5), attributes={"tenant": "acme"}, headers={"v": 2})
        for body in ({"plain": True}, [1, 2], 42, None, "text", b"\x00\x01"):
            await queue.send(body)
        await consume_until(consumer, lambda: len(typed) == 1 and len(untyped) == 6)
    message = typed[0]
    assert message.envelope == "raw"
    assert message.body == OrderCreated(order_id=1, total=9.5)
    assert message.id == result.message_id
    assert message.type == "test.order_created.v1"
    assert message.content_type == "application/json"
    assert message.attribute("tenant") == "acme"
    assert message.attribute("v") == 2, "without an envelope, headers travel as attributes"
    assert {"fanferro.id", "fanferro.type", "tenant", "v"} <= set(message.raw_attributes)
    assert "content-type" not in message.raw_attributes, "JSON is implied"
    bodies = {repr(m.body): m.content_type for m in untyped}
    assert bodies == {
        "{'plain': True}": "application/json",
        "[1, 2]": "application/json",
        "42": "application/json",
        "None": "application/json",
        "'text'": "text/plain; charset=utf-8",
        "b'\\x00\\x01'": "application/octet-stream",
    }
    assert all(m.envelope == "raw" and m.id for m in untyped)


async def test_raw_messages_whose_body_is_a_cloudevent(client_factory: ClientFactory, name: Any) -> None:
    # A relayed CloudEvent published with the default raw envelope: default consumers tried the
    # CloudEvents envelope first and unwrapped the relayed event (its id, type and data).
    client = client_factory()
    queue = client.queue(name("relay"))
    received: list[fanferro.Message[Any]] = []
    consumer = client.consumer(queue, wait_time=1)

    @consumer.route("relay.v1")
    async def handle(message: fanferro.Message[dict]) -> None:
        received.append(message)

    event = {"specversion": "1.0", "id": "evt-1", "source": "upstream", "type": "relayed", "data": {"x": 1}}
    async with client:
        result = await queue.send(event, type="relay.v1")
        await consume_until(consumer, lambda: len(received) == 1)
    message = received[0]
    assert (message.envelope, message.id, message.type, message.body) == ("raw", result.message_id, "relay.v1", event)


async def test_null_payloads_in_cloudevents(client_factory: ClientFactory, name: Any) -> None:
    # The CloudEvents JSON envelope read its own `"data": null` as no data: handlers got an empty
    # body, which a typed route failed to decode (and dead-lettered).
    client = client_factory()
    queue = client.queue(name("nulls"), envelope=CloudEvents())
    received: list[fanferro.Message[Any]] = []
    consumer = client.consumer(queue, wait_time=1)

    @consumer.route("pings.v1")
    async def handle(message: fanferro.Message[dict[str, int] | None]) -> None:
        received.append(message)

    async with client:
        await queue.send(None, type="pings.v1")
        await queue.send({"n": 1}, type="pings.v1")
        await consume_until(consumer, lambda: len(received) == 2)
    assert sorted((message.data, message.body is None) for message in received) == [
        (b"null", True),
        (b'{"n":1}', False),
    ]
    assert {message.envelope for message in received} == {"cloudevents"}


async def test_topic_fanout_raw_and_wrapped(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    topic = client.topic(name("events"))
    raw_queue = client.queue(name("raw"))
    wrapped_queue = client.queue(name("wrapped"))
    client.subscription(topic, raw_queue, raw_message_delivery=True)
    client.subscription(topic, wrapped_queue, raw_message_delivery=False)
    async with client:
        await topic.publish(
            OrderCancelled(order_id=7, reason="customer"), attributes={"region": "eu"}, sns_subject="hi"
        )
        for queue in (raw_queue, wrapped_queue):
            messages = await drain(queue)
            assert len(messages) == 1
            message = messages[0]
            assert message.json() == {"order_id": 7, "reason": "customer"}
            assert message.type == "test.order_cancelled.v1"
            assert message.attribute("region") == "eu"
            if queue is raw_queue:
                assert message.topic_arn is None, "raw delivery carries no SNS metadata"
            else:
                assert message.topic_arn is not None
                assert message.topic_arn.endswith(topic.name)


async def test_wrapped_notifications_of_fifo_topics(client_factory: ClientFactory, name: Any) -> None:
    # SNS does not sign them, and consumers refused every one: "SNS message is not signed".
    client = client_factory()
    topic = client.topic(name("orders") + ".fifo")
    queue = client.queue(name("wrapped") + ".fifo")
    standard = client.queue(name("standard"))
    for subscriber in (queue, standard):  # a FIFO topic delivers to standard queues too
        client.subscription(topic, subscriber, raw_message_delivery=False)
    seen: list[tuple[int, str | None, bool | None]] = []

    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        seen.append((message.body.order_id, message.topic_arn, message.topic_verified))

    async with client:
        for n in range(3):
            await topic.publish(OrderCreated(order_id=n), group_id="g")
        arn = (await topic.resolve()).arn
        for subscriber in (queue, standard):
            seen.clear()
            await client.consumer(subscriber, handle, wait_time=1).run_until_idle()
            assert sorted(seen) == [(n, arn, False) for n in range(3)]


@pytest.mark.parametrize(("suffix", "verified"), [("", True), (".fifo", False)])
async def test_copies_of_wrapped_notifications_say_whether_their_topic_is_verified(suffix: str, verified: bool) -> None:
    # Requeued, dead-lettered and redriven: the notification is sent on as it was received.
    client = fanferro.testing.memory_client()
    topic = client.topic("copied" + suffix)
    queue = client.queue("copies" + suffix, dead_letter=fanferro.DeadLetterQueue("copies-dlq" + suffix))
    assert queue.dead_letter_queue is not None
    client.subscription(topic, queue, raw_message_delivery=False)
    seen: list[tuple[int, bool | None]] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        assert message.topic_arn == arn
        seen.append((message.attempt, message.topic_verified))
        if len(seen) < 3:
            raise ValueError("broken")

    retry = fanferro.RetryPolicy(max_attempts=2, strategy="requeue", backoff=fanferro.Backoff.constant(0))
    async with client:
        arn = (await topic.resolve()).arn
        await topic.publish({"n": 1}, group_id="g" if suffix else None)
        await client.consumer(queue, handle, wait_time=1, retry=retry).run_until_idle(pending=True)
        assert (await queue.dead_letter_queue.redrive()).moved == 1
        await client.consumer(queue, handle, wait_time=1, retry=retry).run_until_idle(pending=True)
    assert seen == [(1, verified), (2, verified), (1, verified)]


@pytest.mark.parametrize("suffix", ["", ".fifo"])
async def test_attempts_inside_a_wrapped_notification_do_not_count(suffix: str) -> None:
    # The attributes in a notification are its publisher's: an attempt of 0 there replaced the one of each
    # requeued copy, so that a message whose handler fails was tried again forever.
    client = fanferro.testing.memory_client()
    queue = client.queue("attempts", dead_letter=fanferro.DeadLetterQueue("attempts-dlq"))
    assert queue.dead_letter_queue is not None
    document = json.dumps(
        {
            "Type": "Notification",
            "MessageId": "1",
            "TopicArn": "arn:aws:sns:us-east-1:000000000000:orders" + suffix,
            "Message": "{}",
            "Timestamp": "2026-12-23T00:00:00.000Z",
            "MessageAttributes": {
                "fanferro.attempt": {"Type": "Number", "Value": "0"},
                "fanferro.dead-letter": {"Type": "String", "Value": "{}"},
                "tenant": {"Type": "String", "Value": "acme"},
            },
        }
    )
    if not suffix:
        document = fanferro.MemoryBroker.sign_sns_document(document)
    # No attributes at all, as SNS delivers notifications.
    raw = fanferro.envelopes.Raw(content_type_attribute=None, type_attribute=None, id_attribute=None)
    attempts: list[int] = []

    async def fail(message: fanferro.Message[Any]) -> None:
        assert list(message.attributes) == ["tenant"]
        attempts.append(message.attempt)
        if len(attempts) < 6:  # else this test would never end
            raise ValueError("broken")

    retry = fanferro.RetryPolicy(max_attempts=3, strategy="requeue", backoff=fanferro.Backoff.constant(0))
    async with client:
        await queue.send(document.encode(), envelope=raw)
        await client.consumer(queue, fail, wait_time=1, retry=retry).run_until_idle(pending=True)
        assert attempts == [1, 2, 3]
        assert (await queue.dead_letter_queue.approximate_count()).visible == 1


async def test_filter_policies(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    topic = client.topic(name("orders"))
    created_only = client.queue(name("created"))
    client.subscription(topic, created_only, filter_policy={"fanferro.type": ["test.order_created.v1"]})
    async with client:
        await topic.publish(OrderCreated(order_id=1))
        await topic.publish(OrderCancelled(order_id=2))
        messages = await drain(created_only)
    assert [message.type for message in messages] == ["test.order_created.v1"]


async def test_forged_sns_notifications_do_not_get_past_filter_policies(
    client_factory: ClientFactory, name: Any
) -> None:
    # SNS wraps notifications without SQS message attributes. A body shaped like one that arrives
    # with attributes of its own (here those a raw-delivery filter policy matched) was unwrapped
    # anyway, replacing the attributes the policy checked with the ones inside, and its type and
    # topic with forged ones.
    client = client_factory()
    topic = client.topic(name("public"))
    queue = client.queue(name("filtered"))
    client.subscription(topic, queue, filter_policy={"kind": ["public.event"]})
    forged = {
        "Type": "Notification",
        "MessageId": "1",
        "TopicArn": "arn:aws:sns:us-east-1:000000000000:admin",
        "Message": json.dumps({"command": "drop"}),
        "MessageAttributes": {"kind": {"Type": "String", "Value": "admin.command"}},
    }
    raw = fanferro.envelopes.Raw(type_attribute=None, id_attribute=None)
    async with client:
        await topic.publish(json.dumps(forged).encode(), attributes={"kind": "public.event"}, envelope=raw)
        messages = await drain(queue)
    assert [(message.attribute("kind"), message.topic_arn) for message in messages] == [("public.event", None)]
    assert messages[0].json() == forged


async def test_only_notifications_sns_signed_are_unwrapped(client_factory: ClientFactory, name: Any) -> None:
    # A document shaped like a notification and sent without attributes, as SNS delivers them,
    # carries no signature of SNS: it fails to decode instead of reaching handlers as the topic's.
    # Real notifications are unwrapped (the memory broker signs them as SNS does; MiniStack does
    # not sign, so its clients turn verification off).
    client = client_factory()
    topic = client.topic(name("events"))
    queue = client.queue(name("wrapped"))
    client.subscription(topic, queue, raw_message_delivery=False)
    verifying = client_factory(verify_sns_signatures=True)
    forged_queue = name("forged")
    forged = {
        "Type": "Notification",
        "MessageId": "1",
        "TopicArn": "arn:aws:sns:us-east-1:000000000000:admin",
        "Message": json.dumps({"command": "drop"}),
        "Timestamp": "2026-12-15T00:00:00.000Z",
    }
    # No attributes at all, as SNS delivers notifications.
    raw = fanferro.envelopes.Raw(content_type_attribute=None, type_attribute=None, id_attribute=None)
    async with client, verifying:
        await topic.publish({"n": 1})
        messages = await drain(queue)
        assert [(message.json(), message.topic_arn) for message in messages] == [
            ({"n": 1}, (await topic.resolve()).arn)
        ]

        await verifying.queue(forged_queue).send(json.dumps(forged).encode(), envelope=raw)
        failures: list[fanferro.Event] = []
        verifying.on("message.decode_failed", failures.append)

        async def handle(message: fanferro.Message[Any]) -> None:
            raise AssertionError("a forged notification reached a handler")

        consumer = verifying.consumer(verifying.queue(forged_queue), handle, wait_time=1)
        await consume_until(consumer, lambda: len(failures) == 1)
    assert "SNS message is not signed" in str(failures[0].error.message)  # type: ignore[union-attr]


async def test_filter_policy_operators(client_factory: ClientFactory, name: Any) -> None:
    """Wildcards, CIDR ranges, anything-but, numeric ranges and nested body keys filter like SNS."""
    client = client_factory()
    topic = client.topic(name("events"))
    by_attributes = client.queue(name("attributes"))
    by_body = client.queue(name("body"))
    client.subscription(
        topic,
        by_attributes,
        filter_policy={
            "region": [{"wildcard": "eu-*-1"}],
            "client_ip": [{"cidr": "10.0.0.0/8"}],
            "tier": [{"anything-but": {"prefix": "free"}}],
        },
    )
    client.subscription(
        topic,
        by_body,
        filter_policy={"order": {"total": [{"numeric": [">=", 100]}], "status": [{"equals-ignore-case": "paid"}]}},
        filter_policy_scope="MessageBody",
    )
    async with client:
        for total, status, region, client_ip, tier in [
            (150, "PAID", "eu-west-1", "10.1.2.3", "pro"),
            (50, "paid", "eu-west-2", "10.1.2.3", "pro"),
            (100, "Paid", "eu-west-1", "192.168.0.1", "free-trial"),
        ]:
            await topic.publish(
                {"order": {"total": total, "status": status}},
                attributes={"region": region, "client_ip": client_ip, "tier": tier},
            )
        by_attributes_messages = await drain(by_attributes)
        by_body_messages = await drain(by_body)
    assert [message.json()["order"]["total"] for message in by_attributes_messages] == [150]
    assert sorted(message.json()["order"]["total"] for message in by_body_messages) == [100, 150]


async def test_invalid_filter_policies_are_refused(memory_client: fanferro.Client, name: Any) -> None:
    """Like SNS, the in-memory broker refuses a policy it cannot evaluate when it is set."""
    topic = memory_client.topic(name("events"))
    queue = memory_client.queue(name("events"))
    memory_client.subscription(topic, queue, filter_policy={"region": [{"glob": "eu-*"}]})
    with pytest.raises(fanferro.ProvisioningError, match="Unrecognized match type glob"):
        async with memory_client:
            pass


async def test_batches(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("batch"))
    async with client:
        result = await queue.send_batch([OrderCreated(order_id=i) for i in range(25)], attributes={"batch": "yes"})
        assert result.ok
        assert len(result.successful) == 25
        messages = await drain(queue)
    assert sorted(message.json()["order_id"] for message in messages) == list(range(25))
    assert all(message.attribute("batch") == "yes" for message in messages)


async def test_batch_with_invalid_entry(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("partial"))
    async with client:
        messages = [
            fanferro.OutgoingMessage(body={"n": 1}),
            fanferro.OutgoingMessage(body={"n": 2}, attributes={"bad name": "x"}),
        ]
        with pytest.raises(fanferro.BatchPublishError) as raised:
            await queue.send_batch(messages)
        result = raised.value.result
        assert len(result.successful) == 1
        assert result.failed[0].index == 1
        assert isinstance(result.failed[0].error, fanferro.ValidationError)
        partial = await queue.send_batch(messages, raise_on_failure=False)
        assert not partial.ok


async def test_fifo_order_and_deduplication(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(f"{name('fifo')}.fifo")
    seen: list[tuple[str, int]] = []
    consumer = client.consumer(queue, concurrency=4, wait_time=1)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        await asyncio.sleep(0.01 * (message.body.order_id % 3))
        seen.append((message.group_id or "", message.body.order_id))

    async with client:
        for i in range(12):
            group = f"g{i % 3}"
            outgoing = fanferro.OutgoingMessage(body=OrderCreated(order_id=i), group_id=group, id=f"id-{i}")
            await queue.send(outgoing)
        await queue.send(fanferro.OutgoingMessage(body=OrderCreated(order_id=0), group_id="g0", id="id-0"))
        with pytest.raises(fanferro.ValidationError, match="group_id"):
            await queue.send(OrderCreated(order_id=99))
        await consume_until(consumer, lambda: len(seen) >= 12)
    for group in ("g0", "g1", "g2"):
        ids = [order for g, order in seen if g == group]
        assert ids == sorted(ids), f"group {group} out of order: {ids}"
    assert len(seen) == 12, "the duplicate send was deduplicated"


async def test_fifo_ids_are_validated_before_sending(client_factory: ClientFactory, name: Any) -> None:
    # docs/parity M8: SQS refuses group and deduplication ids that are not 1-128 ASCII letters,
    # digits and punctuation; the message id is the deduplication id unless one is given.
    client = client_factory()
    queue = client.queue(f"{name('fifo-ids')}.fifo")
    invalid: list[tuple[fanferro.QueuePublishOptions, str]] = [
        ({"group_id": "tenant a"}, "group_id"),
        ({"group_id": "g" * 129}, "group_id"),
        ({"group_id": "g", "deduplication_id": "order 1"}, "deduplication_id"),
        ({"group_id": "g", "id": "order 1"}, "message id"),
    ]
    async with client:
        for options, field in invalid:
            with pytest.raises(fanferro.ValidationError, match=field):
                await queue.send({"x": 1}, **options)
        await queue.send({"x": 1}, group_id="tenant-a/eu:1", id="order#1")
        assert [m.group_id for m in await drain(queue)] == ["tenant-a/eu:1"]


@pytest.mark.parametrize(("scope", "delivered"), [("messageGroup", ["a", "b"]), ("queue", ["a"])])
async def test_fifo_deduplication_scope(
    client_factory: ClientFactory, name: Any, scope: Literal["queue", "messageGroup"], delivered: list[str]
) -> None:
    # The memory broker deduplicated by the deduplication id alone, also with the messageGroup scope.
    client = client_factory()
    queue = client.queue(
        f"{name('dedup-scope')}.fifo",
        attributes=fanferro.QueueAttributes(deduplication_scope=scope, fifo_throughput_limit="perQueue"),
    )
    async with client:
        for group in ("a", "a", "b"):
            await queue.send({"group": group}, group_id=group, deduplication_id="same")
        messages = await drain(queue)
    assert sorted(message.json()["group"] for message in messages) == delivered


@pytest.mark.parametrize(("strict", "acked_before"), [(True, [0, 1, 2]), (False, [0, 0, 0])])
async def test_fifo_groups_wait_for_each_ack(
    client_factory: ClientFactory, name: Any, strict: bool, acked_before: list[int]
) -> None:
    """A group's next message starts once the previous delete is confirmed (strict_ordering)."""
    client = client_factory()
    queue = client.queue(f"{name('strict')}.fifo")
    # Background acks wait for this long linger; an awaited delete goes out at once when nothing
    # else could join its batch.
    consumer = client.consumer(queue, wait_time=1, settle_linger=0.5, strict_ordering=strict)
    started: list[tuple[float, int]] = []

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        started.append((time.monotonic(), consumer.stats().engine.messages_acked))

    async with client:
        await queue.send_batch(
            [fanferro.OutgoingMessage(body=OrderCreated(order_id=i), group_id="g") for i in range(3)]
        )
        await consume_until(consumer, lambda: len(started) == 3)
    assert [acked for _, acked in started] == acked_before
    assert started[-1][0] - started[0][0] < 0.5, "the confirmed deletes waited for settle_linger"


async def test_protobuf_envelope_and_codec(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("proto"), envelope=fanferro.envelopes.CloudEventsProtobuf())
    async with client:
        await queue.send(timestamp_pb2.Timestamp(seconds=42, nanos=7))
        received: list[timestamp_pb2.Timestamp] = []
        consumer = client.consumer(queue, wait_time=1)

        @consumer.route(timestamp_pb2.Timestamp)
        async def handle(stamp: timestamp_pb2.Timestamp) -> None:
            received.append(stamp)

        await consume_until(consumer, lambda: len(received) == 1)
    assert received[0] == timestamp_pb2.Timestamp(seconds=42, nanos=7)


async def test_raw_envelope_interop(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("raw"), envelope=fanferro.envelopes.Raw(type_attribute=None, id_attribute=None))
    async with client:
        await queue.send({"order_id": 5, "total": 1.0}, attributes={"source": "legacy"})
        received: list[OrderCreated] = []
        consumer = client.consumer(queue, wait_time=1)

        @consumer.default
        async def handle(message: fanferro.Message[OrderCreated]) -> None:
            received.append(message.body)
            assert message.envelope in {"raw", "cloudevents"}

        await consume_until(consumer, lambda: len(received) == 1)
    assert received == [OrderCreated(order_id=5, total=1.0)]


async def test_routing_by_version(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("versions"))
    calls: list[str] = []
    consumer = client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated, when=m.header("version") >= 2)
    async def v2(order: OrderCreated) -> None:
        calls.append(f"v2:{order.order_id}")

    @consumer.route(OrderCreated)
    async def v1(order: OrderCreated) -> None:
        calls.append(f"v1:{order.order_id}")

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await queue.send(OrderCreated(order_id=2), headers={"version": 2})
        await consume_until(consumer, lambda: len(calls) == 2)
    assert sorted(calls) == ["v1:1", "v2:2"]


async def test_a_route_without_a_type_for_a_whole_message_handler_receives_every_message(
    client_factory: ClientFactory, name: Any
) -> None:
    # Regression test for #176: such a route took typing.Any as its type and dead-lettered everything.
    client = client_factory()
    queue = client.queue(name("untyped-route"))
    received: list[Any] = []
    consumer = client.consumer(queue, wait_time=1)

    @consumer.route
    async def handle(message: fanferro.Message[Any]) -> None:
        received.append(message.body)

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await queue.send({"plain": True}, type="something.else")
        await consume_until(consumer, lambda: len(received) == 2)
    assert sorted(received, key=str) == sorted([{"order_id": 1, "total": 0.0}, {"plain": True}], key=str)
    assert consumer.stats().unroutable == 0


async def test_large_payloads(client_factory: ClientFactory, name: Any) -> None:
    bucket = name("payloads")
    client = client_factory(
        large_payloads=fanferro.LargePayloads(bucket, threshold=2048, reference="both", create_bucket=True)
    )
    topic = client.topic(name("big"))
    queue = client.queue(name("big-worker"))
    client.subscription(topic, queue)
    big = {"blob": "x" * 50_000}
    async with client:
        result = await topic.publish(big)
        assert result.offloaded is not None
        assert result.offloaded.bucket == bucket
        assert result.offloaded.url is not None
        small = await topic.publish({"blob": "tiny"})
        assert small.offloaded is None
        messages = await drain(queue)
    bodies = sorted((message.json() for message in messages), key=lambda body: len(body["blob"]))
    assert bodies == [{"blob": "tiny"}, big]
    offloaded = [message for message in messages if message.pointer is not None]
    assert len(offloaded) == 1


async def test_payloads_over_max_bytes_are_refused_before_upload(client_factory: ClientFactory, name: Any) -> None:
    # Producers offloaded payloads of any size, which consumers then refused (PayloadFetch.max_bytes).
    client = client_factory(
        large_payloads=fanferro.LargePayloads(name("payloads"), threshold=2048, max_bytes=10_000, create_bucket=True)
    )
    queue = client.queue(name("capped"))
    too_big, fits = b"x" * 10_001, b"y" * 10_000
    async with client:
        with pytest.raises(fanferro.MessageTooLargeError, match=r"LargePayloads\.max_bytes") as raised:
            await queue.send(too_big)
        assert (raised.value.size, raised.value.limit) == (10_001, 10_000)
        assert client.metrics().client.payloads_offloaded == 0, "nothing was uploaded"
        result = await queue.send_batch([too_big, fits], raise_on_failure=False)
        assert [failure.index for failure in result.failed] == [0]
        assert isinstance(result.failed[0].error, fanferro.MessageTooLargeError)
        assert client.metrics().client.payloads_offloaded == 1
        received = await drain(queue)
    assert [message.body for message in received] == [fits]


async def test_published_bodies_are_released_once_sent(client_factory: ClientFactory, name: Any) -> None:
    # Bodies given as bytes are shared with the native message, not copied; a publish holds them
    # until it is done (and releases them on the event loop's thread).
    client = client_factory(large_payloads=fanferro.LargePayloads(name("payloads"), threshold=2048, create_bucket=True))
    queue = client.queue(name("shared"))
    large, small = ("x" * 50_000).encode(), b"small"
    before = sys.getrefcount(large), sys.getrefcount(small)
    async with client:
        assert (await queue.send(large)).offloaded is not None
        assert (await queue.send(small)).offloaded is None
        results = await queue.send_batch([large, small])
        assert [result.offloaded is not None for result in results.successful] == [True, False]
        del results
        gc.collect()
        await wait_for(lambda: (sys.getrefcount(large), sys.getrefcount(small)) == before)
        received = await drain(queue)
    assert sorted(message.body for message in received) == sorted([large, small, large, small])


async def test_a_message_published_again_keeps_its_offloaded_payload(client_factory: ClientFactory, name: Any) -> None:
    # Sending a message again with the same id (an application retry): the FIFO queue deduplicates
    # it, but its CloudEvent has a new time, and its payload replaced the first one's, which then
    # failed its integrity check, so the only stored copy was dead-lettered.
    client = client_factory(large_payloads=fanferro.LargePayloads(name("payloads"), threshold=1024, create_bucket=True))
    queue = client.queue(f"{name('resent')}.fifo", envelope=CloudEvents())
    message = fanferro.OutgoingMessage(body={"blob": "x" * 5000}, id="order-1", group_id="g")
    async with client:
        first = await queue.send(message)
        second = await queue.send(message)
        assert first.message_id == second.message_id == "order-1"
        assert first.offloaded is not None
        assert second.offloaded is not None
        assert first.offloaded.key != second.offloaded.key
        received = await drain(queue)
    assert [(m.id, m.json()) for m in received] == [("order-1", {"blob": "x" * 5000})]


async def test_a_copy_whose_offloaded_payload_was_deleted_is_skipped_as_a_duplicate(
    client_factory: ClientFactory, name: Any
) -> None:
    # Two copies of a message (a publisher retry) share their payload object; with
    # delete_offloaded_payloads, the ack of one deletes it. The other copy was dead-lettered as
    # undecodable (NoSuchKey) instead of skipped as already processed.
    bucket = name("payloads")
    client = client_factory(
        large_payloads=fanferro.LargePayloads(bucket, threshold=1024, reference="both", create_bucket=True)
    )
    queue = client.queue(name("deleted-payload"))
    processed: list[str] = []
    duplicates: list[fanferro.Event] = []
    decode_failures: list[fanferro.Event] = []
    missing: list[fanferro.Event] = []
    client.on("message.duplicate", duplicates.append)
    client.on("message.decode_failed", decode_failures.append)
    client.on("payload.missing", missing.append)

    async def handle(message: fanferro.Message[bytes]) -> None:
        processed.append(message.id)

    consumer = client.consumer(queue, handle, wait_time=1, delete_offloaded_payloads=True)
    message = fanferro.OutgoingMessage(body={"blob": "x" * 5000}, id="order-1")
    async with client:
        first = await queue.send(message)
        second = await queue.send(message)
        assert first.offloaded is not None
        assert first.offloaded.key is not None
        assert second.offloaded is not None
        assert second.offloaded.key == first.offloaded.key
        # What the ack of a copy processed elsewhere does.
        core = await client._core()
        await core.delete_payload(bucket, first.offloaded.key)
        await consume_until(consumer, lambda: len(duplicates) == 2)
        counts = await queue.approximate_count()
    assert counts.visible == counts.in_flight == 0
    assert processed == []
    assert decode_failures == []
    assert consumer.stats().duplicates == 2
    assert consumer.stats().decode_failures == 0
    assert duplicates[0].fields["reason"] == "payload_deleted"
    # It may as well be lost (a lifecycle rule expired the object). Only "duplicate message skipped" said so, at INFO,
    # and nothing said which message it was: its id is in the key.
    assert [(event.level, event.fields["sqs_message_id"]) for event in missing] == [
        (logging.WARNING, duplicate.fields["sqs_message_id"]) for duplicate in duplicates
    ]
    assert missing[0].fields["message_id"] == duplicates[0].fields["message_id"]
    assert first.offloaded.key in missing[0].fields["error"]


async def test_consumers_read_payloads_only_from_their_own_bucket_by_default(
    client_factory: ClientFactory, name: Any
) -> None:
    # A pointer is part of the message: consumers read the bucket and key it names with their own
    # credentials, and without allowed_buckets any bucket they could read, or with
    # delete_offloaded_payloads delete in. Now only their own large_payloads bucket is allowed.
    bucket = name("payloads")
    publisher = client_factory(
        large_payloads=fanferro.LargePayloads(bucket, threshold=1024, reference="s3", create_bucket=True)
    )
    unconfigured = client_factory()
    other_bucket = client_factory(large_payloads=fanferro.LargePayloads(name("other-payloads"), threshold=1024))
    allowed = client_factory(payload_fetch=fanferro.PayloadFetch(allowed_buckets=[bucket]))
    any_bucket = client_factory(payload_fetch=fanferro.PayloadFetch(allowed_buckets=["*"]))
    same_bucket = client_factory(large_payloads=fanferro.LargePayloads(bucket, threshold=1024))
    big = {"blob": "x" * 5000}
    async with publisher, unconfigured, other_bucket, allowed, any_bucket, same_bucket:
        for index, client in enumerate([unconfigured, other_bucket]):
            queue_name = name(f"refused-{index}")
            await publisher.queue(queue_name).send(big)
            failures: list[fanferro.Event] = []
            client.on("message.decode_failed", failures.append)
            processed: list[Any] = []

            async def handle(message: fanferro.Message[Any], processed: list[Any] = processed) -> None:
                processed.append(message.json())

            consumer = client.consumer(client.queue(queue_name), handle, wait_time=1)
            await consume_until(consumer, lambda failures=failures: len(failures) == 1)
            assert processed == []
            message = str(failures[0].error.message)  # type: ignore[union-attr]
            assert f'refusing to read a payload from bucket "{bucket}"' in message, message
        for index, client in enumerate([allowed, any_bucket, same_bucket]):
            queue_name = name(f"allowed-{index}")
            await publisher.queue(queue_name).send(big)
            received = await drain(client.queue(queue_name))
            assert [message.json() for message in received] == [big]


async def test_payload_buckets_must_belong_to_the_expected_account(client_factory: ClientFactory, name: Any) -> None:
    # Every S3 call for a payload sends ExpectedBucketOwner: the client's own account by default,
    # so a bucket name another account registered fails rather than receiving the bodies. The
    # bucket here belongs to the client's account; told it belongs to another, clients refuse it.
    bucket = name("payloads")
    other_account = "111111111111"
    publisher = client_factory(large_payloads=fanferro.LargePayloads(bucket, threshold=1024, create_bucket=True))
    misconfigured = client_factory(
        large_payloads=fanferro.LargePayloads(bucket, threshold=1024, bucket_owner=other_account),
        provisioning=fanferro.Provisioning.existing(),
    )
    wrong_owner = client_factory(
        payload_fetch=fanferro.PayloadFetch(allowed_buckets=[bucket], bucket_owners={bucket: other_account})
    )
    big = {"blob": "x" * 5000}
    refused = name("refused")
    async with publisher, misconfigured, wrong_owner:
        await publisher.provision(publisher.queue(refused))
        with pytest.raises(fanferro.AccessDeniedError) as raised:
            await misconfigured.queue(refused).send(big)
        assert f"to be owned by account {other_account}" in str(raised.value), raised.value
        creating = fanferro.LargePayloads(bucket, bucket_owner=other_account, create_bucket=True)
        with pytest.raises(fanferro.ProvisioningError, match="to be owned by account"):
            await misconfigured.provision(misconfigured.queue(name("declared"), large_payloads=creating))

        queue_name = name("jobs")
        await publisher.queue(queue_name).send(big)
        failures: list[fanferro.Event] = []
        wrong_owner.on("payload.unavailable", failures.append)

        async def handle(message: fanferro.Message[Any]) -> None:
            raise AssertionError("the payload was read")

        consumer = wrong_owner.consumer(wrong_owner.queue(queue_name), handle, wait_time=1)
        await consume_until(consumer, lambda: len(failures) == 1)
        message = str(failures[0].error.message)  # type: ignore[union-attr]
        assert "PayloadFetch.bucket_owners" in message, message
        # The publisher's own account owns it: its consumers read it.
        readable = publisher.queue(name("read"))
        await readable.send(big)
        received = await drain(readable)
        assert [message.json() for message in received] == [big]


async def test_consumers_read_payloads_from_the_buckets_of_their_destinations(
    client_factory: ClientFactory, name: Any
) -> None:
    # A worker that only consumes a queue declared with a bucket of its own reads its payloads,
    # also when it declares the queue after connecting.
    payloads = fanferro.LargePayloads(name("queue-payloads"), always=True, create_bucket=True)
    queue_name = name("jobs")
    publisher = client_factory()
    before, after = client_factory(), client_factory()
    before_queue = before.queue(queue_name, large_payloads=payloads)
    async with publisher, before, after:
        queue = publisher.queue(queue_name, large_payloads=payloads)
        await publisher.provision(queue)
        await after.connect()
        after_queue = after.queue(queue_name, large_payloads=payloads)
        for consumer_queue in [before_queue, after_queue]:
            assert (await queue.send({"n": 1})).offloaded is not None
            assert [message.json() for message in await drain(consumer_queue)] == [{"n": 1}]


async def test_payloads_outside_the_allowed_buckets_are_not_deleted(client_factory: ClientFactory, name: Any) -> None:
    # With delete_offloaded_payloads, the consumer deleted the bucket and key a pointer names even
    # when allowed_buckets refused to read from it and the payload came from the pointer's URL: a
    # crafted pointer could have it delete any object it may delete.
    bucket = name("payloads")
    publisher = client_factory(
        large_payloads=fanferro.LargePayloads(bucket, threshold=1024, reference="both", create_bucket=True)
    )
    topic = publisher.topic(name("shared-payload"))
    restricted_name = name("restricted")
    other_queue = publisher.queue(name("other"))
    publisher.subscription(topic, publisher.queue(restricted_name))
    publisher.subscription(topic, other_queue)
    restricted = client_factory(payload_fetch=fanferro.PayloadFetch(allowed_buckets=[name("elsewhere")]))
    restricted_queue = restricted.queue(restricted_name)
    processed: list[Any] = []
    errors: list[fanferro.Event] = []
    deleted: list[fanferro.Event] = []
    restricted.on("consumer.error", errors.append)
    restricted.on("payload.deleted", deleted.append)

    async def handle(message: fanferro.Message[Any]) -> None:
        processed.append(message.json())

    consumer = restricted.consumer(restricted_queue, handle, wait_time=1, delete_offloaded_payloads=True)
    big = {"blob": "x" * 5000}
    async with publisher, restricted:
        result = await topic.publish(big)
        assert result.offloaded is not None
        await consume_until(consumer, lambda: len(errors) + len(deleted) == 1)
        # The other subscriber still finds the payload both queues point to.
        received = await drain(other_queue)
    assert processed == [big], "read through the URL"
    assert deleted == []
    assert "refusing to delete a payload from bucket" in str(errors[0].error.message)  # type: ignore[union-attr]
    assert [message.json() for message in received] == [big]


async def test_messages_over_the_queue_limit_are_offloaded_below_the_threshold(
    client_factory: ClientFactory, name: Any
) -> None:
    # The queue takes at most 2 KiB, less than the offload threshold: offloading is enabled, so the
    # message is offloaded instead of refused with MessageTooLargeError.
    bucket = name("payloads")
    client = client_factory(large_payloads=fanferro.LargePayloads(bucket, create_bucket=True))
    queue = client.queue(name("small-limit"), attributes=fanferro.QueueAttributes(max_message_size=2048))
    body = {"blob": "x" * 5000}
    async with client:
        result = await queue.send(body)
        assert result.offloaded is not None
        messages = await drain(queue)
    assert [message.json() for message in messages] == [body]


async def test_a_message_too_large_with_its_payload_offloaded_says_what_to_change(
    client_factory: ClientFactory, name: Any
) -> None:
    # With offloading on, the error told the sender to enable offloading or send a smaller body,
    # though the body was already offloaded and only its attributes were too large.
    client = client_factory(large_payloads=fanferro.LargePayloads(name("payloads"), create_bucket=True))
    queue = client.queue(name("small-limit"), attributes=fanferro.QueueAttributes(max_message_size=1024))
    attributes = {f"a{i}": "x" * 200 for i in range(5)}
    async with client:
        with pytest.raises(fanferro.MessageTooLargeError) as raised:
            await queue.send({"blob": "x" * 5000}, attributes=attributes)
    message = str(raised.value)
    assert "even with its payload offloaded" in message
    assert "fewer or smaller attributes" in message
    assert "enable" not in message
    assert raised.value.limit == 1024


async def test_outbox_prepare_and_relay(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    topic = client.topic(name("outbox"))
    queue = client.queue(name("outbox-worker"))
    fifo_queue = client.queue(f"{name('outbox-fifo')}.fifo")
    client.subscription(topic, queue)
    outbox = InMemoryOutbox()
    async with client:
        for i in range(3):
            prepared = await topic.prepare(OrderCreated(order_id=i))
            outbox.add(fanferro.PreparedMessage.from_json(prepared.to_json()))
        for i in range(2):
            outbox.add(await fifo_queue.prepare(OrderCreated(order_id=i), group_id="g"))
        relay = OutboxRelay(client, outbox, batch_size=10)
        assert await relay.run_once() == 5
        assert await relay.run_once() == 0
        assert outbox.pending == []
        messages = await drain(queue)
        fifo_messages = await drain(fifo_queue)
    assert sorted(message.json()["order_id"] for message in messages) == [0, 1, 2]
    assert [message.json()["order_id"] for message in fifo_messages] == [0, 1]


async def test_prepare_refuses_attributes_a_publish_refuses(memory_client: fanferro.Client, name: Any) -> None:
    # An outbox row with attributes SQS refuses was committed, and the relay gave it up later.
    queue = memory_client.queue(name("prepare-attributes"))
    own = len((await queue.prepare({"x": 1})).wire.attributes)
    own_binary = len((await queue.prepare(b"\xff")).wire.attributes)
    many = {f"a{i}": "x" for i in range(100 - own)}
    await queue.prepare({"x": 1}, attributes=many)  # exactly at the limit
    refused: list[tuple[Any, dict[str, Any]]] = [
        ({"x": 1}, {**many, "one-more": "x"}),
        (b"\xff", {f"a{i}": "x" for i in range(100 - own_binary)}),  # the base64 encoding needs one
        ({"x": 1}, {"empty": ""}),
        ({"x": 1}, {"AWS.trace": "x"}),
        ({"x": 1}, {"with space": "x"}),
        ({"x": 1}, {"fanferro.encoding": "base64"}),
    ]
    for body, attributes in refused:
        with pytest.raises(fanferro.ValidationError):
            await queue.prepare(body, attributes=attributes)
        with pytest.raises(fanferro.ValidationError):
            await queue.send(body, attributes=attributes)


async def test_prepare_refuses_a_message_too_large_to_be_sent(client_factory: ClientFactory, name: Any) -> None:
    # An order of 300 kB was committed to the outbox of a service without a bucket, and never announced.
    client = client_factory()
    topic, queue = client.topic(name("prepare-topic")), client.queue(name("prepare-queue"))
    small = client.queue(name("prepare-small"), attributes=fanferro.QueueAttributes(max_message_size=1024))
    async with client:
        for destination, limit in ((topic, 256 * 1024), (queue, 1024 * 1024), (small, 1024)):
            assert isinstance(destination, fanferro.Topic | fanferro.Queue)
            overhead = (await destination.publish("x", id="1")).size - 1
            fits = await destination.prepare("x" * (limit - overhead), id="1")
            assert (await client.publish_prepared(fits)).size == limit
            for send in (destination.prepare, destination.publish):
                with pytest.raises(fanferro.MessageTooLargeError, match=r"large_payloads=.* relay's client") as raised:
                    await send("x" * (limit - overhead + 1), id="1")
                assert (raised.value.size, raised.value.limit) == (limit + 1, limit)


async def test_prepare_counts_the_limit_declared_with_assume(memory_client: fanferro.Client) -> None:
    # Without a lookup, a client knows what was declared, or else the defaults: what a publish goes by.
    declared = memory_client.queue(
        "assumed-declared",
        provisioning=fanferro.Provisioning.assume(),
        attributes=fanferro.QueueAttributes(max_message_size=1024),
    )
    unknown = memory_client.topic("assumed", provisioning=fanferro.Provisioning.assume())
    with pytest.raises(fanferro.MessageTooLargeError):
        await declared.prepare("x" * 1024)
    await unknown.prepare("x" * 200_000)
    with pytest.raises(fanferro.MessageTooLargeError):
        await unknown.prepare("x" * 300_000)


async def test_prepare_refuses_what_only_large_payloads_refuse(memory_client: fanferro.Client) -> None:
    settings = fanferro.LargePayloads("payloads", threshold=1000, max_bytes=5000)
    queue = memory_client.queue("prepare-offloaded", large_payloads=settings)
    async with memory_client:
        await queue.prepare("x" * 4000)
        with pytest.raises(fanferro.MessageTooLargeError, match="max_bytes"):
            await queue.prepare("x" * 5001)
        own = len((await queue.prepare("x")).wire.attributes)
        with pytest.raises(fanferro.ValidationError, match="payload is offloaded can carry at most 99"):
            await queue.prepare("x" * 4000, attributes={f"a{n}": "x" for n in range(100 - own)})
        always = memory_client.queue("prepare-always", large_payloads=fanferro.LargePayloads("payloads", always=True))
        assert (await client_sends(memory_client, await always.prepare(b""))).offloaded is not None


async def client_sends(client: fanferro.Client, prepared: fanferro.PreparedMessage) -> fanferro.PublishResult:
    return await client.publish_prepared(fanferro.PreparedMessage.from_json(prepared.to_json()))


async def test_prepare_refuses_a_delay_an_id_or_a_subject_that_a_publish_refuses(
    memory_client: fanferro.Client,
) -> None:
    queue, fifo = memory_client.queue("prepare-options"), memory_client.queue("prepare-options.fifo")
    refused: list[tuple[fanferro.Queue | fanferro.Topic, dict[str, Any]]] = [
        (queue, {"delay": 901}),
        (queue, {"id": ""}),
        (queue, {"group_id": "a b"}),
        (queue, {"deduplication_id": "d"}),
        (queue, {"trace_header": "\n"}),
        (queue, {"sns_subject": "s"}),
        (fifo, {"group_id": "g", "delay": 1}),
        (fifo, {"group_id": "g", "id": "a b"}),
        (fifo, {"group_id": "g", "deduplication_id": "a b"}),
        (fifo, {}),
        (memory_client.topic("prepare-options"), {"delay": 1}),
    ]
    async with memory_client:
        for destination, options in refused:
            errors: list[str] = []
            for send in (destination.prepare, destination.publish):
                with pytest.raises(fanferro.ValidationError) as raised:
                    await send(fanferro.OutgoingMessage({"n": 1}, **options))
                errors.append(str(raised.value))
            assert errors[0] == errors[1]


async def test_prepared_messages_use_the_large_payload_settings_of_their_destination(
    client_factory: ClientFactory, name: Any
) -> None:
    # A topic and its subscriber queue share a name: prepared messages for the queue were sent with
    # the topic's settings (no offloading here), and refused as too large.
    client = client_factory(large_payloads=fanferro.LargePayloads(name("payloads"), threshold=1024, create_bucket=True))
    shared = name("orders")
    topic = client.topic(shared, large_payloads=None)
    queue = client.queue(shared)
    big = {"blob": "x" * 300_000}
    async with client:
        single = await client.publish_prepared(await queue.prepare(big))
        assert single.offloaded is not None
        batch = await client.publish_prepared_batch([await queue.prepare(big)], raise_on_failure=True)
        assert batch.successful[0].offloaded is not None
        with pytest.raises(fanferro.MessageTooLargeError):
            await topic.prepare(big)
        assert [message.json() for message in await drain(queue)] == [big, big]


async def test_the_outbox_relay_looks_past_a_destination_that_is_gone(client_factory: ClientFactory, name: Any) -> None:
    # Records for a deleted queue at the head of the outbox must not keep the relay from the records
    # behind them, nor be given up: the queue may be created again.
    client = client_factory()
    gone = client.queue(name("outbox-gone"))
    worker = client.queue(name("outbox-worker"))
    outbox = InMemoryOutbox()
    async with client:
        waiting = [outbox.add(await gone.prepare({"n": i})) for i in range(3)]
        kept = outbox.add(await worker.prepare({"n": 3}))
        await gone.delete()
        relay = OutboxRelay(client, outbox, batch_size=2, max_attempts=3)
        for _ in range(6):
            await relay.run_once()
        assert outbox.published == [kept]
        assert outbox.abandoned == []
        assert [record.id for record in outbox.pending] == waiting
        assert outbox.claimed == []
        assert [message.json() for message in await drain(worker)] == [{"n": 3}]


async def test_the_outbox_relay_keeps_held_back_fifo_records(client_factory: ClientFactory, name: Any) -> None:
    # A FIFO record held back behind a failing earlier one of its group did not fail itself.
    client = client_factory()
    queue = client.queue(f"{name('outbox-fifo')}.fifo")
    outbox = InMemoryOutbox()
    async with client:
        too_large = outbox.add(with_size_limit(await queue.prepare({"blob": "x" * 2000}, group_id="g"), 1024))
        later = outbox.add(await queue.prepare({"n": 1}, group_id="g"))
        relay = OutboxRelay(client, outbox, max_attempts=2)
        for _ in range(5):
            await relay.run_once()
        assert outbox.published == [later]
        assert [record.id for record in outbox.abandoned] == [too_large]
        assert [message.json() for message in await drain(queue)] == [{"n": 1}]


async def test_publish_middleware(client_factory: ClientFactory, name: Any) -> None:
    async def tenant(context: fanferro.PublishContext, call_next: fanferro.PrepareNext) -> fanferro.PreparedMessage:
        context.message.attributes.setdefault("tenant", "acme")
        prepared = await call_next(context)
        assert prepared.destination_name == context.destination
        return prepared

    client = client_factory(publish_middleware=[tenant])
    queue = client.queue(name("middleware"))
    async with client:
        await queue.send({"x": 1})
        messages = await drain(queue)
    assert messages[0].attribute("tenant") == "acme"


async def test_publish_options_are_not_mutated(client_factory: ClientFactory, name: Any) -> None:
    tenant = {"current": "acme"}

    async def add_tenant(context: fanferro.PublishContext, call_next: fanferro.PrepareNext) -> fanferro.PreparedMessage:
        context.message.attributes.setdefault("tenant", tenant["current"])
        context.message.headers.setdefault("tenant", tenant["current"])
        return await call_next(context)

    client = client_factory(publish_middleware=[add_tenant])
    queue = client.queue(name("shared-options"))
    common_attributes = {"source": "importer"}
    common_headers: dict[str, fanferro.messages.HeaderValue] = {}
    async with client:
        await queue.send({"n": 1}, attributes=common_attributes, headers=common_headers)
        tenant["current"] = "globex"
        await queue.send({"n": 2}, attributes=common_attributes, headers=common_headers)
        tenant["current"] = "initech"
        await queue.send_batch([{"n": 3}, {"n": 4}], attributes=common_attributes)
        messages = await drain(queue)
    assert common_attributes == {"source": "importer"}
    assert common_headers == {}
    tenants = {message.json()["n"]: message.attribute("tenant") for message in messages}
    assert tenants == {1: "acme", 2: "globex", 3: "initech", 4: "initech"}
    # Optional arguments passed through as None still mean "none".
    message = fanferro.OutgoingMessage({"n": 5}, attributes=None, headers=None)  # type: ignore[arg-type]
    assert (message.attributes, message.headers) == ({}, {})


async def test_out_of_range_options_are_validation_errors(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("invalid-options"))
    topic = client.topic(name("invalid-options"))
    async with client:
        with pytest.raises(fanferro.ValidationError, match="out of range"):
            await queue.send({"n": 1}, delay=1e30)
        for destination in (queue, topic):
            with pytest.raises(fanferro.ValidationError, match="trace_header"):
                await destination.publish({"n": 1}, trace_header="Root=1-5759e988-bd862e3fe1be46a994272793\nX=1")
        assert (await queue.approximate_count()).visible == 0


async def test_reserved_attributes_are_rejected(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("reserved"))
    async with client:
        with pytest.raises(fanferro.ValidationError, match="reserved"):
            await queue.send({"x": 1}, attributes={"fanferro.type": "spoof"})
        with pytest.raises(fanferro.ValidationError, match="at most 100 attributes"):
            await queue.send({"x": 1}, attributes={f"a{i}": "v" for i in range(100)})


@pytest.mark.parametrize(
    "envelope",
    [
        Raw(),
        TomodachiJSONEnvelope(service_name="billing"),
        MetadataProtobufEnvelope("acme"),
    ],
    ids=lambda envelope: type(envelope).__name__,
)
async def test_headers_cannot_take_the_names_of_fanferros_attributes(
    client_factory: ClientFactory, name: Any, envelope: fanferro.Envelope
) -> None:
    # Headers become attributes there: fanferro.attempt=4 made the first receive the fifth attempt, the last by default.
    client = client_factory(envelope=envelope)
    queue = client.queue(name("reserved"))
    async with client:
        for header in ("fanferro.attempt", "fanferro.dead-letter", "fanferro.anything"):
            with pytest.raises(fanferro.ValidationError, match=header):
                await queue.send({"a": 1}, headers={header: "4"})
        await queue.send({"a": 1}, headers={"tenant": "acme"})
        assert (await queue.approximate_count()).visible == 1


async def test_messages_carry_up_to_a_hundred_attributes(client_factory: ClientFactory, name: Any) -> None:
    # docs/parity M13: SQS and SNS took ten until 2026. fanferro adds one of its own (`fanferro.id`), and
    # a requeue and dead-lettering add one each, for which 99 leave room.
    client = client_factory(verify_md5=True)
    topic = client.topic(name("hundred-topic"))
    queue = client.queue(name("hundred"), dead_letter=fanferro.DeadLetterQueue(name("hundred-dlq")))
    client.subscription(topic, queue, raw_message_delivery=True)
    attributes = {f"a{i}": str(i) for i in range(98)}
    retry = fanferro.RetryPolicy(max_attempts=2, strategy="requeue", backoff=fanferro.Backoff.immediate())
    consumer = client.consumer(queue, wait_time=1, retry=retry)
    attempts: list[int | None] = []

    @consumer.default
    async def fail(message: fanferro.Message[Any]) -> None:
        assert dict(message.attributes) == {k: fanferro.AttributeValue.string(v) for k, v in attributes.items()}
        attempts.append(message.attempt)
        raise RuntimeError("no luck")

    async with client:
        await topic.publish({"x": 1}, attributes=attributes)
        await queue.send({"x": 2}, attributes=attributes)
        await consume_until(consumer, lambda: consumer.stats().engine.messages_dead_lettered == 2)
        assert queue.dead_letter_queue is not None
        dead = await drain(queue.dead_letter_queue)
    assert sorted(attempts, key=str) == [1, 1, 2, 2]
    # fanferro.id and fanferro.attempt fill the hundred: no room for fanferro.dead-letter.
    assert [len(message.raw_attributes) for message in dead] == [100, 100]
    assert [message.dead_letter_info for message in dead] == [None, None]


async def test_numbers_of_more_than_38_digits_are_refused_before_sending(
    client_factory: ClientFactory, name: Any
) -> None:
    # docs/parity M11: SQS refuses Number values of more than 38 significant digits.
    client = client_factory()
    queue = client.queue(name("digits"))
    async with client:
        with pytest.raises(fanferro.ValidationError, match="39 significant digits"):
            await queue.send({"x": 1}, attributes={"n": int("1" * 39)})
        await queue.send({"x": 1}, attributes={"n": int("1" * 38)})
        messages = await drain(queue)
    assert [message.attribute("n") for message in messages] == [int("1" * 38)]


@pytest.mark.parametrize(
    "value",
    [decimal.Decimal("1E+126"), 10**126, 1e300, decimal.Decimal("-1E-129"), decimal.Decimal("9.9E-129"), 1e-300],
)
async def test_numbers_out_of_range_are_refused_before_sending(
    client_factory: ClientFactory, name: Any, value: float | decimal.Decimal
) -> None:
    # docs/parity M12: AWS refuses 10^126 and beyond, and what is closer to zero than 10^-128.
    client = client_factory()
    queue = client.queue(name("range"))
    topic = client.topic(name("range-topic"))
    async with client:
        with pytest.raises(fanferro.ValidationError, match="send it as a String attribute"):
            await queue.send({"x": 1}, attributes={"n": value})
        with pytest.raises(fanferro.ValidationError, match="send it as a String attribute"):
            await topic.publish({"x": 1}, attributes={"n": value})
        with pytest.raises(fanferro.ValidationError, match="send it as a String attribute"):
            await queue.prepare({"x": 1}, attributes={"n": value})
        await queue.send({"x": 1}, attributes={"n": str(value)})
        messages = await drain(queue)
    assert [message.attribute("n") for message in messages] == [str(value)]


async def test_numbers_are_sent_in_a_form_that_aws_takes(client_factory: ClientFactory, name: Any) -> None:
    # docs/parity M11, M12: AWS counts trailing zeros as digits (at most 38) and refuses a zero with a
    # large exponent, so 10**40 and Decimal("0E-200") were refused after the network. The memory
    # broker refuses them like AWS; MiniStack takes everything.
    values: dict[str, Any] = {
        "power": 10**40,
        "largest": decimal.Decimal("9.9E+125"),
        "smallest": decimal.Decimal("-1E-128"),
        "small": decimal.Decimal("1.5E-128"),
        "zero": decimal.Decimal("0E-200"),
        "padded": decimal.Decimal("1.5" + "0" * 40),
        "float": 1e40,
    }
    client = client_factory()
    topic = client.topic(name("forms-topic"))
    queues = [client.queue(name("forms-raw")), client.queue(name("forms-wrapped"))]
    client.subscription(topic, queues[0], raw_message_delivery=True)
    client.subscription(topic, queues[1], raw_message_delivery=False)
    async with client:
        await client.provision()
        await topic.publish({"x": 1}, attributes=values)
        await topic.publish_batch([fanferro.OutgoingMessage({"x": 2}, attributes=values)])
        await queues[0].send({"x": 3}, attributes=values)
        prepared = await queues[0].prepare({"x": 4}, attributes=values)
        await client.publish_prepared(prepared)
        received = [await drain(queue) for queue in queues]
    assert [len(messages) for messages in received] == [4, 2]
    for message in received[0] + received[1]:
        numbers = {key: decimal.Decimal(str(message.attribute(key))) for key in values}
        assert numbers == {key: decimal.Decimal(str(value)) for key, value in values.items()}


class LegacyEnvelope:
    """A custom (Python) envelope: consumers unwrap it in Python, built-in ones in the engine."""

    name = "legacy"

    def wrap(self, payload: fanferro.Payload) -> fanferro.WireMessage:
        document = {"kind": payload.message_type, "data": payload.data.decode()}
        return fanferro.WireMessage(json.dumps(document), {"legacy": "1"})

    def unwrap(self, wire: fanferro.WireMessage) -> fanferro.Payload | None:
        if "legacy" not in wire.attributes:
            return None
        document = json.loads(wire.body)
        return fanferro.Payload(document["data"], message_type=document["kind"], content_type="application/json")


async def test_custom_and_builtin_envelopes(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("envelopes"))
    received: list[tuple[str, int, dict[str, str]]] = []

    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        attributes = {key: str(value.value) for key, value in message.attributes.items()}
        received.append((message.envelope, message.body.order_id, attributes))

    custom = client.consumer(
        queue,
        handle,
        wait_time=1,
        envelopes=[LegacyEnvelope(), fanferro.envelopes.CloudEvents(), fanferro.envelopes.Raw()],
    )
    async with client:
        await queue.send(OrderCreated(order_id=1), envelope=LegacyEnvelope())
        await queue.send(OrderCreated(order_id=2), envelope=fanferro.envelopes.CloudEvents(), attributes={"a": "1"})
        await queue.send(OrderCreated(order_id=3), attributes={"b": "2"})
        await consume_until(custom, lambda: len(received) == 3)
        # Built-in envelopes only: the engine unwraps the messages while decoding them.
        builtin = client.consumer(queue, handle, wait_time=1, name="builtin")
        await queue.send(OrderCreated(order_id=4), envelope=fanferro.envelopes.CloudEvents(), attributes={"c": "3"})
        await queue.send(OrderCreated(order_id=5))
        await consume_until(builtin, lambda: len(received) == 5)
    assert sorted(received, key=lambda item: item[1]) == [
        ("legacy", 1, {"legacy": "1"}),
        ("cloudevents", 2, {"a": "1", "content-type": "application/cloudevents+json"}),
        ("raw", 3, {"b": "2"}),
        ("cloudevents", 4, {"c": "3", "content-type": "application/cloudevents+json"}),
        ("raw", 5, {}),
    ]


@pytest.mark.parametrize("split", [False, True])
async def test_batch_publishes_to_topics_split_by_trace_header(split: bool, name: Any) -> None:
    # SNS takes one X-Ray trace header per PublishBatch call: entries with different ones keep
    # theirs only when the client splits such batches.
    from fanferro.testing import memory_client

    client = memory_client(split_batches_by_trace_header=split)
    topic = client.topic(name("traced"))
    queue = client.queue(name("traced-worker"))
    client.subscription(topic, queue)
    headers = [
        "Root=1-5759e988-bd862e3fe1be46a994272793;Parent=53995c3f42cd8ad8;Sampled=1",
        "Root=1-5759e988-bd862e3fe1be46a994272794;Parent=53995c3f42cd8ad9;Sampled=1",
    ]
    async with client:
        await topic.publish_batch(
            [fanferro.OutgoingMessage({"n": i}, trace_header=header) for i, header in enumerate(headers)]
        )
        messages = await drain(queue)
    received = {message.json()["n"]: message.trace_header for message in messages}
    assert received == ({0: headers[0], 1: headers[1]} if split else {0: None, 1: None})


async def test_settling_in_a_thread_without_an_event_loop_fails_and_leaves_the_message_unsettled(
    memory_client: fanferro.Client, name: Any
) -> None:
    # Regression: message.ack() in a thread of asyncio.to_thread returned, the message counted as
    # acked, but no delete was ever sent: the lease stayed held (heartbeats) until the consumer stopped.
    queue = memory_client.queue(name("thread-ack"))
    errors: list[BaseException] = []
    consumer = memory_client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        for settle in (message.ack, message.release, lambda: message.extend(5)):
            try:
                await asyncio.to_thread(settle)
            except RuntimeError as error:
                errors.append(error)
        assert not message.settled  # returning acks it

    async with memory_client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: consumer.stats().engine.messages_acked == 1)
        assert (await queue.approximate_count()).total == 0
    assert len(errors) == 3
    assert all("outside an event loop" in str(error) for error in errors)
    assert consumer.stats().engine.leases == 0


@pytest.mark.parametrize("kind", ["queue", "topic"])
@pytest.mark.parametrize("fault", ["codec", "attribute", "middleware"])
async def test_a_fifo_group_stops_at_a_message_that_cannot_be_encoded(
    client_factory: ClientFactory, name: Any, fault: str, kind: str
) -> None:
    # Those after it went out, and sending "from the first that failed" again put it behind them.
    async def refuse(context: fanferro.PublishContext, call_next: Any) -> Any:
        if context.message.body == {"n": 1}:
            raise RuntimeError("refused")
        return await call_next(context)

    client = client_factory(publish_middleware=[refuse] if fault == "middleware" else [])
    queue = client.queue(name("orders") + ".fifo")
    destination: fanferro.Queue | fanferro.Topic = queue
    # The group is the declared one, which a message gets only as it is encoded.
    if kind == "topic":
        destination = client.topic(name("events") + ".fifo", group_id=lambda message: message.source or "g")
        client.subscription(destination, queue)
    else:
        queue = destination = client.queue(name("grouped") + ".fifo", group_id=lambda message: message.source or "g")
    bad = {
        "codec": fanferro.OutgoingMessage(object()),
        "attribute": fanferro.OutgoingMessage({"n": 1}, attributes={"fanferro.x": "1"}),
        "middleware": fanferro.OutgoingMessage({"n": 1}),
    }[fault]
    messages = [{"n": 0}, bad, {"n": 2}, fanferro.OutgoingMessage({"n": 3}, source="other"), {"n": 4}]
    async with client:
        result = await destination.publish_batch(messages, raise_on_failure=False)
        assert [failure.index for failure in result.failed] == [1, 2, 4]
        assert len({id(failure.error) for failure in result.failed}) == 1
        assert sorted(message.json()["n"] for message in await drain(queue)) == [0, 3]


@pytest.mark.parametrize(
    ("way", "fault"),
    [
        ("message", "codec"),
        ("message", "same middleware"),
        ("message", "next middleware"),
        ("context", "codec"),
        ("context", "next middleware"),
        ("context", "after encoding"),
        ("context", "nothing returned"),
        ("restored", "codec"),
        ("restored", "next middleware"),
    ],
)
async def test_a_fifo_group_that_middleware_gave_stops_at_a_message_that_fails(way: str, fault: str) -> None:
    # The middleware replaces the message, so the one that was passed in never has the group.
    async def grouped(context: fanferro.PublishContext, call_next: Any) -> Any:
        original = context.message
        message = dataclasses.replace(original, group_id=original.source or "g")
        if way == "context":
            prepared = await call_next(dataclasses.replace(context, message=message))
            if fault == "after encoding" and message.body == {"n": 1}:
                raise RuntimeError("refused")
            return None if fault == "nothing returned" and message.body == {"n": 1} else prepared
        context.message = message
        if fault == "same middleware" and message.body == {"n": 1}:
            raise RuntimeError("refused")
        try:
            return await call_next(context)
        finally:
            if way == "restored":
                context.message = original

    async def refuse(context: fanferro.PublishContext, call_next: Any) -> Any:
        if fault == "next middleware" and context.message.body == {"n": 1}:
            raise RuntimeError("refused")
        return await call_next(context)

    client = fanferro.testing.memory_client(publish_middleware=[grouped, refuse])
    queue = client.queue("orders.fifo")
    bad: Any = object() if fault == "codec" else {"n": 1}
    messages = [{"n": 0}, bad, {"n": 2}, fanferro.OutgoingMessage({"n": 3}, source="other")]
    async with client:
        result = await queue.send_batch(messages, raise_on_failure=False)
        assert [failure.index for failure in result.failed] == [1, 2]
        assert sorted(message.json()["n"] for message in await drain(queue)) == [0, 3]


@pytest.mark.parametrize("queue_name", ["orders", "orders.fifo"])
@pytest.mark.parametrize("wrong", ["context", "message"])
async def test_middleware_that_passes_on_something_else_fails_its_message_only(queue_name: str, wrong: str) -> None:
    async def faulty(context: fanferro.PublishContext, call_next: Any) -> Any:
        if context.message.body == {"n": 1}:
            if wrong == "context":
                return await call_next(None)
            context.message = None  # type: ignore[assignment]
        return await call_next(context)

    client = fanferro.testing.memory_client(publish_middleware=[faulty])
    queue = client.queue(queue_name)
    messages = [fanferro.OutgoingMessage({"n": n}, group_id=f"g{n}" if queue.fifo else None) for n in range(3)]
    async with client:
        result = await queue.send_batch(messages, raise_on_failure=False)
        assert [failure.index for failure in result.failed] == [1]
        assert sorted(message.json()["n"] for message in await drain(queue)) == [0, 2]


async def test_middleware_that_returns_nothing_fails_its_message_only() -> None:
    async def forgets(context: fanferro.PublishContext, call_next: Any) -> Any:
        prepared = await call_next(context)
        return None if context.message.body == {"n": 1} else prepared

    client = fanferro.testing.memory_client(publish_middleware=[forgets])
    async with client:
        result = await client.queue("orders").send_batch([{"n": n} for n in range(3)], raise_on_failure=False)
    assert [failure.index for failure in result.failed] == [1]


async def test_a_group_id_of_a_wrong_type_fails_its_message_only(memory_client: fanferro.Client) -> None:
    queue = memory_client.queue("orders.fifo")
    wrong: Any = ["g"]
    messages = [fanferro.OutgoingMessage({"n": n}, group_id=group) for n, group in enumerate([wrong, "g", wrong])]
    async with memory_client:
        result = await queue.send_batch(messages, raise_on_failure=False)
    assert [failure.index for failure in result.failed] == [0, 2]
