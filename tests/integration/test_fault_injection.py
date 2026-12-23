"""Faults injected into the memory broker (MemoryBroker.fail): AWS failing partway, without patching fanferro."""

from __future__ import annotations

import asyncio
import pickle
from typing import Any

import pytest

import fanferro
from fanferro.outbox import InMemoryOutbox, OutboxRelay
from fanferro.testing import consume_until, memory_client, wait_for
from tests.helpers import OrderCreated


@pytest.fixture
async def broker() -> fanferro.MemoryBroker:
    return fanferro.MemoryBroker()


async def test_a_send_fails_with_the_error_aws_would_answer(broker: fanferro.MemoryBroker, name: Any) -> None:
    async with memory_client(broker=broker) as client:
        queue = client.queue(name("orders"))
        await queue.resolve()
        with broker.fail("sqs:SendMessage", code="ThrottlingException", times=1) as fault:
            with pytest.raises(fanferro.ThrottledError) as caught:
                await queue.send(OrderCreated(order_id=1))
            await queue.send(OrderCreated(order_id=2))  # times=1: the next send goes through
        error = caught.value
        assert (error.service, error.operation, error.code, error.status) == (
            "sqs",
            "SendMessage",
            "ThrottlingException",
            400,
        )
        assert error.retryable
        assert error.request_id
        assert (fault.calls, fault.failures, fault.active) == (1, 1, False)  # used up: no longer counts
        assert pickle.loads(pickle.dumps(error)).code == "ThrottlingException"
        # A missing queue is permanent, as on AWS.
        missing_queue = broker.fail("sqs:SendMessage", code="AWS.SimpleQueueService.NonExistentQueue")
        with missing_queue, pytest.raises(fanferro.BatchPublishError) as failed:
            await queue.send_batch([OrderCreated(order_id=3)])
        missing = failed.value.result.failed[0].error
        assert isinstance(missing, fanferro.ResourceNotFoundError)
        assert not missing.retryable
        assert missing.operation == "SendMessageBatch"  # sqs:SendMessage covers batches
        assert [message.body for message in await fanferro.testing.peek(queue)] == ['{"order_id":2,"total":0.0}']


async def test_after_and_resource_choose_the_calls_that_fail(broker: fanferro.MemoryBroker, name: Any) -> None:
    async with memory_client(broker=broker) as client:
        a, b = client.queue(name("a")), client.queue(name("b"))
        fault = broker.fail("sqs:SendMessage", code="InternalError", resource=b.name, after=2)
        await a.send(b"1", type="x")
        await b.send(b"1", type="x")
        await b.send(b"2", type="x")
        with pytest.raises(fanferro.AwsError) as caught:
            await b.send(b"3", type="x")
        await a.send(b"2", type="x")  # another queue
        assert caught.value.retryable
        assert caught.value.status == 500
        assert (fault.calls, fault.failures, fault.active) == (3, 1, True)
        fault.clear()
        await b.send(b"3", type="x")
        assert not fault.active


async def test_the_outbox_relay_survives_a_throttled_publish(broker: fanferro.MemoryBroker, name: Any) -> None:
    async with memory_client(broker=broker) as client:
        topic = client.topic(name("orders"))
        queue = client.queue(name("orders-queue"))
        client.subscription(topic, queue)
        await client.provision()
        store = InMemoryOutbox()
        relay = OutboxRelay(client, store, max_attempts=1)
        store.add(await topic.prepare(OrderCreated(order_id=1)))
        with broker.fail("sns:Publish", code="Throttling", times=2) as fault:
            assert await relay.run_once() == 0  # throttled: kept for the next round
            assert await relay.run_once() == 0
            assert await relay.run_once() == 1
        assert fault.failures == 2
        assert store.abandoned == []  # throttling does not count towards max_attempts
        assert len(store.published) == 1
        assert len(await fanferro.testing.peek(queue)) == 1


async def test_a_consumer_keeps_receiving_after_failed_receives(broker: fanferro.MemoryBroker, name: Any) -> None:
    async with memory_client(broker=broker) as client:
        queue = client.queue(name("work"))
        consumer = client.consumer(queue, wait_time=1)
        seen: list[int] = []

        @consumer.route(OrderCreated)
        async def handle(order: OrderCreated) -> None:
            seen.append(order.order_id)

        await queue.send(OrderCreated(order_id=1))
        with broker.fail("sqs:ReceiveMessage", code="ServiceUnavailable", resource=queue.name, times=2) as fault:
            await consume_until(consumer, lambda: seen == [1], timeout=30)
        assert fault.failures == 2
        assert consumer.stats().engine.receive_errors == 2


async def test_a_redrive_stops_partway_when_a_receive_fails(broker: fanferro.MemoryBroker, name: Any) -> None:
    async with memory_client(broker=broker) as client:
        source = client.queue(name("source"))
        dlq = client.queue(name("source-dlq"))
        await source.resolve()
        for order_id in range(15):
            await dlq.send(OrderCreated(order_id=order_id))
        denied = broker.fail("sqs:ReceiveMessage", code="AccessDenied", resource=dlq.name, after=1)
        with denied, pytest.raises(fanferro.RedriveError) as caught:
            await dlq.redrive(to=source, wait_time=0)
        stopped = caught.value
        assert 0 < stopped.result.moved < 15
        assert not stopped.retryable
        assert isinstance(stopped.__cause__, fanferro.AccessDeniedError)
        rest = await dlq.redrive(to=source, wait_time=0)  # run it again: it moves the rest
        assert stopped.result.moved + rest.moved == 15
        assert (await source.approximate_count()).visible == 15


async def test_a_redrive_leaves_messages_it_could_not_send(broker: fanferro.MemoryBroker, name: Any) -> None:
    async with memory_client(broker=broker) as client:
        source = client.queue(name("source"))
        dlq = client.queue(name("source-dlq"))
        await source.resolve()
        await dlq.send(OrderCreated(order_id=1))
        with broker.fail("sqs:SendMessage", code="KMS.ThrottlingException", resource=source.name):
            result = await dlq.redrive(to=source, wait_time=0, limit=1)
        assert result.moved == 0
        assert len(result.not_moved) >= 1
        assert (await dlq.redrive(to=source, wait_time=0)).moved == 1


async def test_claim_check_uploads_and_downloads_fail_like_s3(broker: fanferro.MemoryBroker, name: Any) -> None:
    bucket = name("payloads")
    payloads = fanferro.LargePayloads(bucket, always=True, create_bucket=True)
    async with memory_client(broker=broker, large_payloads=payloads) as client:
        queue = client.queue(name("large"), dead_letter=fanferro.DeadLetterQueue(name("large-dlq")))
        slow_down = broker.fail("s3:PutObject", code="SlowDown", resource=bucket, times=1)
        with slow_down, pytest.raises(fanferro.ThrottledError) as caught:
            await queue.send(OrderCreated(order_id=1))
        assert (caught.value.service, caught.value.status) == ("s3", 503)
        await queue.send(OrderCreated(order_id=1))
        assert len(broker.object_keys(bucket)) == 1

        consumer = client.consumer(queue, wait_time=1, retry=fanferro.RetryPolicy(backoff=fanferro.Backoff.constant(0)))
        attempts: list[int] = []

        @consumer.route(OrderCreated)
        async def handle(message: fanferro.Message[OrderCreated]) -> None:
            attempts.append(message.attempt)

        with broker.fail("s3:GetObject", code="InternalError", resource=bucket, times=1) as fault:
            await consume_until(consumer, lambda: bool(attempts), timeout=30)
        assert fault.failures == 1
        assert attempts == [2]  # the first download failed: retried, then handled
        await wait_for(lambda: consumer.stats().engine.messages_acked == 1)


def test_faults_are_validated_before_any_call() -> None:
    broker = fanferro.MemoryBroker()
    with pytest.raises(fanferro.ValidationError, match='unknown fault action "sqs:Send"'):
        broker.fail("sqs:Send", code="ThrottlingException")
    with pytest.raises(fanferro.ValidationError, match="times must be at least 1"):
        broker.fail("sqs:SendMessage", code="ThrottlingException", times=0)
    fault = broker.fail("s3:*", code="AccessDenied", resource="bucket")
    assert (fault.action, fault.code, fault.resource, fault.times, fault.after) == (
        "s3:*",
        "AccessDenied",
        "bucket",
        None,
        0,
    )
    assert repr(fault).startswith("InjectedFault('s3:*', code='AccessDenied', resource='bucket'")
    broker.clear_faults()
    assert not fault.active


async def test_a_client_that_is_throttled_while_it_starts_waits_instead_of_raising(
    broker: fanferro.MemoryBroker, name: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A worker that raised was restarted with every other one, which kept AWS throttling them all.
    monkeypatch.setattr("fanferro.client._STARTUP_BACKOFF", (0.01, 0.02))
    orders = name("orders")
    async with memory_client(broker=broker) as owner:
        await owner.queue(orders).resolve()
    client = memory_client(broker=broker, provisioning=fanferro.Provisioning.existing())
    client.queue(orders)
    retried: list[fanferro.Event] = []
    client.on("resource.retried", retried.append)
    probes = fanferro.health.serve(client, port=0)
    async with probes:
        with broker.fail("sqs:GetQueueUrl", code="ThrottlingException", times=6):  # one more than a round tries
            entering = asyncio.create_task(client.__aenter__())
            await asyncio.sleep(0.1)
            assert (client.health().healthy(), client.health().ready()) == (True, False)
            async with asyncio.timeout(30):
                await entering
        assert client.health().ready()
        await client.close()
    assert any("AWS throttles provisioning" in event.message for event in retried)


async def test_startup_patience_ends_and_is_for_throttling_only(
    broker: fanferro.MemoryBroker, name: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    rounds = 0

    def failing_with(error: Exception) -> Any:
        async def provision(*_: object) -> None:
            nonlocal rounds
            rounds += 1
            report = fanferro.ProvisioningReport(
                kind="queue", name="orders", status="failed", resource=None, error=error
            )
            raise fanferro.ProvisioningError("failed", report)

        return provision

    monkeypatch.setattr("fanferro.client._STARTUP_BACKOFF", (0.02, 0.02))
    client = memory_client(broker=broker, startup_patience=0.2)
    monkeypatch.setattr(client, "provision", failing_with(fanferro.ThrottledError("Rate exceeded")))
    with pytest.raises(fanferro.ProvisioningError):
        await client.__aenter__()
    assert 2 <= rounds <= 21
    for patience, error in ((0, fanferro.ThrottledError("Rate exceeded")), (60, fanferro.TransportError("refused"))):
        rounds = 0
        client = memory_client(broker=broker, startup_patience=patience)
        monkeypatch.setattr(client, "provision", failing_with(error))
        with pytest.raises(fanferro.ProvisioningError):
            await client.__aenter__()
        assert rounds == 1
