"""fanferro.testing flow helpers: wait_for, consume_until, drain, record_published, peek, pending run_until_idle."""

from __future__ import annotations

import asyncio
import dataclasses
import re
import time
from typing import Any

import pytest

import fanferro
from fanferro import AttributeValue
from fanferro.messages import PreparedMessage
from fanferro.middleware import PrepareNext, PublishContext
from fanferro.testing import (
    PublishedMessage,
    consume_until,
    drain,
    memory_client,
    peek,
    receive_sqs_event,
    record_published,
    wait_for,
)


@fanferro.message_type("tests.flows.order.v1")
@dataclasses.dataclass
class Order:
    id: int


# -- wait_for and consume_until -------------------------------------------------------------------


async def test_wait_for_returns_once_the_condition_holds() -> None:
    calls = 0

    def third_time() -> bool:
        nonlocal calls
        calls += 1
        return calls == 3

    await wait_for(third_time, interval=0)
    assert calls == 3


async def test_wait_for_awaits_async_conditions() -> None:
    client = memory_client()
    queue = client.queue("waited")

    async def has_messages() -> bool:
        return (await queue.approximate_count()).visible > 0

    async with client:
        waiting = asyncio.ensure_future(wait_for(has_messages, timeout=5))
        await asyncio.sleep(0.1)
        assert not waiting.done()
        await queue.send(Order(1))
        await waiting


async def test_wait_for_times_out() -> None:
    started = time.monotonic()
    with pytest.raises(TimeoutError, match=r"within 0\.2 seconds"):
        await wait_for(lambda: False, timeout=0.2, interval=0.01)
    assert time.monotonic() - started >= 0.2


async def test_consume_until_stops_the_consumer_also_when_it_times_out() -> None:
    client = memory_client()
    queue = client.queue("until")
    seen: list[Order] = []

    async def handle(order: Order) -> None:
        seen.append(order)

    consumer = client.consumer(queue, handle, wait_time=1)
    async with client:
        await queue.send_batch([Order(1), Order(2)])
        await consume_until(consumer, lambda: len(seen) == 2, timeout=10)
        assert consumer.state == "stopped"
        assert sorted(order.id for order in seen) == [1, 2]

        with pytest.raises(TimeoutError):
            await consume_until(consumer, lambda: len(seen) == 3, timeout=0.3)
        assert consumer.state == "stopped"


# -- drain -------------------------------------------------------------------------------------


async def test_drain_returns_and_acks_everything_in_a_queue() -> None:
    client = memory_client()
    queue = client.queue("drained")
    async with client:
        await queue.send_batch([Order(1), Order(2), Order(3)], attributes={"tenant": "acme"})
        messages = await drain(queue)
        assert sorted(message.json()["id"] for message in messages) == [1, 2, 3]
        assert {message.type for message in messages} == {"tests.flows.order.v1"}
        assert all(message.attribute("tenant") == "acme" for message in messages)
        assert all(message.outcome == "acked" for message in messages)
        assert (await queue.approximate_count()).total == 0
        assert await drain(queue) == []


async def test_drain_leaves_no_long_poll_behind() -> None:
    # On SQS a long poll goes on after the client aborted it: a drain that stopped that way could
    # leave its last poll to take the next message sent and hide it for its visibility timeout.
    client = memory_client(broker=fanferro.MemoryBroker(orphaned_polls=True))
    queue = client.queue("drained")
    async with client:
        await queue.send(Order(1))
        assert [message.json()["id"] for message in await drain(queue)] == [1]
        await queue.send(Order(2))
        assert [message.json()["id"] for message in await drain(queue)] == [2]


async def test_drain_leaves_no_consumer_or_warning_behind() -> None:
    client = memory_client()
    worker = client.queue("worker", dead_letter=fanferro.DeadLetterQueue("worker-dlq"))

    async def handle(order: Order) -> None: ...

    consumer = client.consumer(worker, handle)
    warnings: list[fanferro.Event] = []
    client.on("config.warning", warnings.append)
    async with client:
        await worker.send(Order(1))
        assert [message.json() for message in await drain(worker)] == [{"id": 1}]
        assert worker.dead_letter_queue is not None
        assert await drain(worker.dead_letter_queue) == []  # a queue without a dead-letter queue
        assert client.consumers == [consumer]  # client.run() would run a drain's consumer too
        assert list(client.metrics().consumers) == [consumer.name]
    assert warnings == []


async def test_drain_returns_messages_received_more_often_than_retries_allow() -> None:
    client = memory_client()
    queue = client.queue("redriven", dead_letter=fanferro.DeadLetterQueue("redriven-dlq", max_receive_count=6))

    async def handle(order: Order) -> None:
        raise RuntimeError("down")

    retry = fanferro.RetryPolicy(max_attempts=10, backoff=fanferro.Backoff.immediate())
    consumer = client.consumer(queue, handle, retry=retry, wait_time=1)
    async with client:
        await queue.send(Order(3))
        await consumer.run_until_idle(pending=True)  # SQS's redrive moves it after six receives
        assert queue.dead_letter_queue is not None
        [moved] = await drain(queue.dead_letter_queue)
    assert moved.json() == {"id": 3}
    assert moved.receive_count == 7


async def test_drain_of_a_dead_letter_queue() -> None:
    client = memory_client()
    queue = client.queue("failing", dead_letter=fanferro.DeadLetterQueue("failing-dlq"))

    async def handle(order: Order) -> None:
        raise fanferro.Reject("invalid order")

    consumer = client.consumer(queue, handle, wait_time=1)
    async with client:
        await queue.send(Order(7))
        await consumer.run_until_idle()
        assert queue.dead_letter_queue is not None
        [dead] = await drain(queue.dead_letter_queue)
    assert dead.json() == {"id": 7}
    assert dead.dead_letter_info is not None
    assert dead.dead_letter_info.reason == "invalid order"


async def test_drain_with_pending_waits_for_delayed_messages() -> None:
    client = memory_client()
    queue = client.queue("drained-later")
    async with client:
        await queue.send(Order(1), delay=1)
        assert await drain(queue) == []
        [message] = await drain(queue, pending=True, timeout=10)
    assert message.json() == {"id": 1}


# -- run_until_idle(pending=True) ---------------------------------------------------------------


async def test_run_until_idle_with_pending_waits_for_retries() -> None:
    client = memory_client()
    queue = client.queue("retried", dead_letter=fanferro.DeadLetterQueue("retried-dlq"))
    attempts: list[int] = []

    async def handle(message: fanferro.Message[Order]) -> None:
        attempts.append(message.attempt)
        if message.attempt < 3:
            raise ConnectionError("downstream unavailable")

    retry = fanferro.RetryPolicy(backoff=fanferro.Backoff.constant(0.5))
    async with client:
        await queue.send(Order(1))
        # Without pending, it returns while the message waits for its retry.
        await client.consumer(queue, handle, wait_time=1, retry=retry).run_until_idle()
        assert attempts == [1]
        [waiting] = await peek(queue)
        assert waiting.in_flight
        assert waiting.receive_count == 1

        await client.consumer(queue, handle, wait_time=1, retry=retry).run_until_idle(pending=True, timeout=15)
        assert attempts == [1, 2, 3]
        assert await peek(queue) == []


async def test_run_until_idle_with_pending_ends_with_dead_lettered_messages() -> None:
    client = memory_client()
    queue = client.queue("exhausted", dead_letter=fanferro.DeadLetterQueue("exhausted-dlq"))

    async def handle(order: Order) -> None:
        raise ConnectionError("downstream unavailable")

    retry = fanferro.RetryPolicy(max_attempts=2, backoff=fanferro.Backoff.constant(0))
    consumer = client.consumer(queue, handle, wait_time=1, retry=retry)
    async with client:
        await queue.send(Order(1))
        await consumer.run_until_idle(pending=True, timeout=15)
        assert consumer.stats().failed == 2
        assert queue.dead_letter_queue is not None
        [dead] = await peek(queue.dead_letter_queue)
    assert dead.dead_letter_info is not None
    assert dead.dead_letter_info.attempt == 2


async def test_run_until_idle_with_pending_times_out_on_messages_held_elsewhere() -> None:
    client = memory_client()
    queue = client.queue("held")
    seen: list[Order] = []

    async def handle(order: Order) -> None:
        seen.append(order)

    async with client:
        await queue.send(Order(1))
        held = await receive_sqs_event(queue, visibility_timeout=30)
        assert len(held["Records"]) == 1
        consumer = client.consumer(queue, handle, wait_time=1)
        # The error says what is left: here a message another receiver holds.
        expected = "the queue holds 0 visible message(s), 1 in flight and 0 delayed"
        with pytest.raises(TimeoutError, match=re.escape(expected)):
            await consumer.run_until_idle(pending=True, idle_for=0.1, timeout=0.5)
        assert consumer.state == "stopped"
    assert seen == []


def _arrives_beside_the_count(queue: fanferro.Queue, monkeypatch: pytest.MonkeyPatch, *, noticed: bool) -> None:
    """Has the consumer of ``queue`` receive a message between its look at itself and SQS's first count.

    With ``noticed`` the consumer has it when the count returns, else the answer to its receive is still on the way.
    """
    count, client = queue.approximate_count, queue._client
    calls = 0

    async def approximate_count() -> fanferro.QueueCounts:
        nonlocal calls
        calls += 1
        if calls > 1:
            return await count()
        received = asyncio.Event()
        client.on("message.received", lambda _: received.set())
        if noticed:
            await queue.send({"n": 1})
            await received.wait()
            return await count()
        asyncio.get_running_loop().call_later(0.06, lambda: sending.append(asyncio.create_task(queue.send({"n": 1}))))
        return dataclasses.replace(await count(), in_flight=1)

    sending: list[asyncio.Task[Any]] = []
    monkeypatch.setattr(queue, "approximate_count", approximate_count)
    monkeypatch.setattr("fanferro.consumer._ANSWER_ON_ITS_WAY", 0.5)  # a busy machine sends late


@pytest.mark.parametrize("noticed", [True, False])
async def test_run_until_idle_handles_a_message_received_as_the_queue_is_counted(
    monkeypatch: pytest.MonkeyPatch, noticed: bool
) -> None:
    # Not in flight when the consumer looked, not visible when SQS counted: the consumer stopped and handed it back.
    client = memory_client()
    queue = client.queue("orders")
    handled: list[Any] = []

    async def handler(message: fanferro.Message[Any]) -> None:
        await asyncio.sleep(0.1)  # still at it when the count returns
        handled.append(message.json())

    async with client:
        await queue.resolve()
        _arrives_beside_the_count(queue, monkeypatch, noticed=noticed)
        shutdown = fanferro.ShutdownPolicy(drain_timeout=0)
        await client.consumer(queue, handler, wait_time=1, shutdown=shutdown).run_until_idle(idle_for=0.1, timeout=10)
        assert (handled, (await queue.approximate_count()).total) == ([{"n": 1}], 0)


async def test_run_until_idle_ends_with_a_stop_at_its_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    # A message and the stop came while SQS counted, and the time was up: it raised, though it was told to stop.
    client = memory_client()
    queue = client.queue("orders")
    handled = asyncio.Event()

    async def handler(message: fanferro.Message[Any]) -> None:
        handled.set()

    async with client:
        await queue.resolve()
        consumer, count = client.consumer(queue, handler, wait_time=1), queue.approximate_count

        async def approximate_count() -> fanferro.QueueCounts:
            await queue.send({"n": 1})
            await handled.wait()
            consumer.request_stop()
            return await count()

        monkeypatch.setattr(queue, "approximate_count", approximate_count)
        await consumer.run_until_idle(idle_for=0.1, timeout=0.1)
        assert consumer.state == "stopped"


async def test_drain_returns_a_message_received_as_the_queue_is_counted(monkeypatch: pytest.MonkeyPatch) -> None:
    client = memory_client()
    queue = client.queue("orders")
    async with client:
        await queue.resolve()
        _arrives_beside_the_count(queue, monkeypatch, noticed=False)
        assert [message.json() for message in await drain(queue, idle_for=0.1)] == [{"n": 1}]


async def test_run_until_idle_times_out_naming_running_handlers() -> None:
    client = memory_client()
    queue = client.queue("slow")
    release = asyncio.Event()

    async def handle(order: Order) -> None:
        await release.wait()

    async with client:
        await queue.send(Order(1))
        consumer = client.consumer(queue, handle, wait_time=1, shutdown=fanferro.ShutdownPolicy(drain_timeout=0))
        with pytest.raises(TimeoutError, match=re.escape("1 handler call(s) running")):
            await consumer.run_until_idle(idle_for=0.1, timeout=0.5)


# -- record_published ----------------------------------------------------------------------------


async def test_record_published_records_every_way_of_publishing() -> None:
    client = memory_client()
    orders = client.topic("orders")
    jobs = client.queue("jobs")
    async with client:
        with record_published(client) as published:
            await orders.publish(Order(1), attributes={"tenant": "acme"}, headers={"region": "eu"})
            await jobs.send(Order(2), delay=1)
            await jobs.send_batch([Order(3), {"raw": True}])
            prepared = await orders.prepare(Order(4), subject="order-4")
            await client.publish_prepared(prepared)
        await orders.publish(Order(5))

    assert len(published) == 5
    assert published.bodies() == [Order(1), Order(2), Order(3), {"raw": True}, Order(4)]
    assert published.bodies(orders) == [Order(1), Order(4)]
    assert published.bodies("jobs") == [Order(2), Order(3), {"raw": True}]
    first = published[0]
    assert isinstance(first, PublishedMessage)
    assert (first.destination, first.kind, first.type) == ("orders", "topic", "tests.flows.order.v1")
    assert first.attributes == {"tenant": "acme"}
    assert first.headers == {"region": "eu"}
    assert first.id == first.prepared.message_id
    assert "tenant" in first.prepared.wire.attributes
    assert published[1].delay == 1.0
    assert published[3].type is None
    assert [message.id for message in published.to(orders)][1] == prepared.message_id
    assert not published.recording
    assert client.publish_middleware == []


async def test_record_published_sees_what_other_middleware_did() -> None:
    async def add_tenant(context: PublishContext, call_next: PrepareNext) -> PreparedMessage:
        context.message.attributes["tenant"] = "acme"
        return await call_next(context)

    client = memory_client(publish_middleware=[add_tenant], topic_prefix="staging-", queue_prefix="staging-")
    orders = client.topic("orders.fifo")
    jobs = client.queue("orders")
    published = record_published(client)
    async with client:
        await orders.publish(Order(1), group_id="customer-1", deduplication_id="d-1")
        await jobs.send(Order(2))
    published.stop()
    assert published.recording is False
    assert client.publish_middleware == [add_tenant]

    [fifo] = published.to(orders)
    assert fifo.destination == "staging-orders.fifo"
    assert (fifo.group_id, fifo.deduplication_id) == ("customer-1", "d-1")
    assert fifo.attributes == {"tenant": "acme"}
    # Names match with or without the prefix; a topic and a queue of the same name are told apart.
    assert published.bodies("orders.fifo") == published.bodies("staging-orders.fifo") == [Order(1)]
    assert published.bodies(jobs) == [Order(2)]

    published.clear()
    assert len(published) == 0
    published.start()
    published.start()
    assert client.publish_middleware.count(published._record) == 1
    async with client:
        await jobs.send(Order(3))
    assert [message.body for message in published] == [Order(3)]
    assert repr(published) == "PublishRecorder(messages=1, recording=True)"


async def test_record_published_keeps_messages_whose_encoding_failed_out() -> None:
    client = memory_client()
    jobs = client.queue("strict")
    async with client:
        with record_published(client) as published, pytest.raises(fanferro.ValidationError):
            await jobs.send(Order(1), attributes={"fanferro.secret": "x"})
    assert len(published) == 0


# -- peek --------------------------------------------------------------------------------------


async def test_peek_shows_messages_without_receiving_them() -> None:
    client = memory_client()
    queue = client.queue("peeked.fifo")
    async with client:
        await queue.send(Order(1), group_id="a", attributes={"tenant": "acme"})
        await queue.send(Order(2), group_id="b")
        first, second = await peek(queue)
        assert await peek(queue) == [first, second]

    assert first.body == '{"id":1}'
    assert first.type == "tests.flows.order.v1"
    assert first.attributes == {"tenant": AttributeValue.string("acme")}
    assert "fanferro.type" in first.raw_attributes
    assert (first.group_id, second.group_id) == ("a", "b")
    assert first.receive_count == 0
    assert first.visible
    assert not first.in_flight
    assert not first.delayed
    assert first.dead_letter_info is None
    assert first.id is not None
    assert first.data == b'{"id":1}'


async def test_peek_shows_the_fanferro_id_and_the_bytes_of_a_binary_body() -> None:
    client = memory_client()
    queue = client.queue("peeked-bytes")
    async with client:
        sent = await queue.send(b"\x00\xffbinary", type="blob")
        await queue.send(b"text bytes", type="blob")
        binary, text = await peek(queue)
    assert binary.id == sent.message_id
    assert binary.body != "\x00\xffbinary"  # stored base64-encoded
    assert binary.data == b"\x00\xffbinary"
    assert text.data == b"text bytes"


async def test_peek_needs_the_memory_broker() -> None:
    client = fanferro.Client(endpoint_url="http://localhost:1", region="us-east-1")
    with pytest.raises(TypeError, match="memory_client"):
        await peek(client.queue("elsewhere"))


async def test_memory_clients_create_the_buckets_of_large_payloads() -> None:
    """Large messages of a memory client are offloaded without creating the bucket by hand."""
    client = memory_client(large_payloads=fanferro.LargePayloads(bucket="payloads"))
    documents = client.topic("documents", large_payloads=fanferro.LargePayloads(bucket="documents"))
    queue = client.queue("indexer")
    client.subscription(documents, queue)
    async with client:
        offloaded = await documents.publish({"text": "x" * 300_000})
        assert offloaded.offloaded is not None
        assert (await queue.send({"text": "y" * 300_000})).offloaded is not None
        bodies = [message.json() for message in await drain(queue)]
    assert sorted(len(body["text"]) for body in bodies) == [300_000, 300_000]


async def test_memory_clients_that_create_nothing_leave_buckets_alone() -> None:
    broker = fanferro.testing.MemoryBroker()
    owner = memory_client(broker=broker)
    owner.queue("jobs")
    async with owner:
        pass
    client = memory_client(
        broker=broker,
        provisioning=fanferro.Provisioning.existing(),
        large_payloads=fanferro.LargePayloads(bucket="payloads"),
    )
    jobs = client.queue("jobs")
    async with client:
        with pytest.raises(fanferro.FanferroError, match="NoSuchBucket"):
            await jobs.send({"text": "y" * 300_000})


# -- the memory broker's S3 -----------------------------------------------------------------------


async def test_memory_broker_buckets_and_objects_for_tests() -> None:
    # A claim check offloaded by another account's service: the bucket belongs to that account,
    # and the publisher (their client) and the consumer (ours) each name it as the owner.
    broker = fanferro.MemoryBroker()
    theirs = "111122223333"
    broker.create_bucket("their-payloads", owner=theirs)
    broker.create_bucket("their-payloads", owner=theirs)  # already there: nothing to do
    with pytest.raises(fanferro.AwsError, match="BucketAlreadyExists"):
        broker.create_bucket("their-payloads")
    publisher = memory_client(
        broker=broker,
        large_payloads=fanferro.LargePayloads("their-payloads", threshold=1024, bucket_owner=theirs),
    )
    consumer_client = memory_client(
        broker=broker,
        payload_fetch=fanferro.PayloadFetch(
            allowed_buckets=["their-payloads"], bucket_owners={"their-payloads": theirs}
        ),
    )
    big = {"lines": "x" * 5000}
    async with publisher, consumer_client:
        await publisher.queue("jobs").send(big)
        [key] = broker.object_keys("their-payloads")
        assert broker.object_keys("their-payloads", prefix="nothing/") == []
        stored = broker.get_object("their-payloads", key)
        assert stored is not None
        assert b"xxxx" in stored
        received = await drain(consumer_client.queue("jobs"))
        assert [message.json() for message in received] == [big]

    # Objects an application reads itself (an uploaded file an S3 notification announces).
    broker.create_bucket("uploads")
    broker.put_object("uploads", "incoming/a.jpg", b"\xff\xd8")
    assert broker.get_object("uploads", "incoming/a.jpg") == b"\xff\xd8"
    assert broker.get_object("uploads", "incoming/missing.jpg") is None
    with pytest.raises(fanferro.ResourceNotFoundError, match="NoSuchBucket"):
        broker.put_object("missing", "k", b"")
    with pytest.raises(fanferro.ResourceNotFoundError, match="NoSuchBucket"):
        broker.get_object("missing", "k")


@pytest.mark.parametrize("pending", [False, True])
async def test_run_until_idle_says_what_the_messages_of_a_fifo_group_wait_for(pending: bool) -> None:
    # They stay visible to SQS's count behind one that is due for a retry: the queue is not idle, and they are not lost.
    client = memory_client()
    handled: list[tuple[int, int]] = []

    async def handler(message: fanferro.Message[Any]) -> None:
        handled.append((message.json()["n"], message.attempt))
        if handled == [(1, 1)]:
            raise RuntimeError("not yet")

    async with client:
        queue = client.queue("orders.fifo")
        for n in (1, 2):
            await queue.send({"n": n}, group_id="g")
        retry = fanferro.RetryPolicy(backoff=fanferro.Backoff.constant(2))
        consumer = client.consumer(queue, handler, wait_time=1, retry=retry)
        with pytest.raises(
            TimeoutError, match=r"holds 1 visible message.* behind one of their message group .*timeout="
        ):
            await consumer.run_until_idle(timeout=0.5, pending=pending)
        assert handled == [(1, 1)]
        await consumer.run_until_idle(timeout=10, pending=pending)
        assert handled == [(1, 1), (1, 2), (2, 1)]
