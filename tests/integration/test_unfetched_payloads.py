"""Messages whose payload, or the certificate of whose SNS signature, cannot be fetched for now (ADR 0028)."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import time
from typing import Any

import pytest

import fanferro
import fanferro.consumer
from fanferro.aws_lambda import sqs_handler
from fanferro.envelopes import Raw
from fanferro.errors import BatchItemFailuresError
from fanferro.idempotency import Claim, InMemoryIdempotencyStore, idempotent
from fanferro.testing import invoke_sqs_handler, memory_client, peek, receive_sqs_event, wait_for

DENIED = "AccessDenied"
KMS = "KMS.DisabledException"
SERVER = "InternalError"
_DELAYS = fanferro.consumer._UNFETCHED_BACKOFF


@pytest.fixture
def broker() -> fanferro.MemoryBroker:
    return fanferro.MemoryBroker()


@pytest.fixture
def delays(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Messages come back after a second; what the delays would have been is noted."""
    noted: list[float] = []

    class Soon:
        def delay(self, attempt: int) -> float:
            noted.append(_DELAYS.delay(attempt))
            return 1.0

    monkeypatch.setattr(fanferro.consumer, "_UNFETCHED_BACKOFF", Soon())
    return noted


def _payloads(bucket: str) -> fanferro.LargePayloads:
    return fanferro.LargePayloads(bucket, threshold=1000, create_bucket=True)


def _notification(number: int, region: str = "us-east-1") -> bytes:
    """A notification whose certificate the memory broker cannot fetch, as if the endpoint did not answer."""
    return json.dumps(
        {
            "Type": "Notification",
            "MessageId": str(number),
            "TopicArn": f"arn:aws:sns:{region}:000000000000:orders",
            "Message": "{}",
            "Timestamp": "2026-12-15T00:00:00.000Z",
            "SignatureVersion": "2",
            "Signature": "AAAA",
            "SigningCertURL": f"https://sns.{region}.amazonaws.com/SimpleNotificationService-out.pem",
        }
    ).encode()


@pytest.mark.parametrize(
    ("code", "heartbeat", "fifo", "strategy"),
    [
        (DENIED, True, False, "visibility"),
        (KMS, False, False, "visibility"),
        (SERVER, True, False, "requeue"),
        (SERVER, True, True, "requeue"),
        (DENIED, False, True, "visibility"),
    ],
)
async def test_a_message_goes_back_for_an_hour_until_its_payload_can_be_fetched(
    broker: fanferro.MemoryBroker, name: Any, delays: list[float], code: str, heartbeat: bool, fifo: bool, strategy: Any
) -> None:
    bucket, suffix = name("payloads"), ".fifo" if fifo else ""
    async with memory_client(broker=broker, large_payloads=_payloads(bucket)) as client:
        queue = client.queue(name("large") + suffix, dead_letter=fanferro.DeadLetterQueue(name("dlq") + suffix))
        await queue.send({"text": "x" * 2000}, group_id="g" if fifo else None)
        handled: list[fanferro.Message[Any]] = []
        failed: list[fanferro.Event] = []
        unavailable: list[fanferro.Event] = []
        client.on("message.decode_failed", failed.append)
        client.on("payload.unavailable", unavailable.append)

        async def handle(message: fanferro.Message[Any]) -> None:
            handled.append(message)

        broker.fail("s3:GetObject", code=code, resource=bucket, times=4)
        consumer = client.consumer(queue, handle, heartbeat=heartbeat, retry=fanferro.RetryPolicy(strategy=strategy))
        async with consumer:
            await wait_for(lambda: bool(handled), timeout=30)
            await wait_for(lambda: consumer.stats().engine.messages_acked == 1)
        assert [message.receive_count for message in handled] == [5]
        assert delays == [10, 80, 640, 2700], "about an hour in all"
        assert (failed, consumer.stats().decode_failures) == ([], 0)
        assert [event.fields["queue"] for event in unavailable] == [queue.name], "once a minute at most"
        health = consumer.health()
        assert (health.payload_failures, health.payload_failing_since) == (0, None)
        assert health.last_payload_error is not None
        assert health.last_payload_error.code == code


@pytest.mark.parametrize("what", [DENIED, SERVER, "certificate"])
async def test_the_dead_letter_queue_gets_it_after_that_with_the_reason(
    broker: fanferro.MemoryBroker, name: Any, delays: list[float], what: str
) -> None:
    bucket = name("payloads")
    async with memory_client(broker=broker, large_payloads=_payloads(bucket)) as client:
        dead = client.queue(name("large-dlq"))
        queue = client.queue(name("large"), dead_letter=fanferro.DeadLetterQueue(dead.name))
        await queue.resolve()
        if what == "certificate":
            await queue.send(
                _notification(1), envelope=Raw(content_type_attribute=None, type_attribute=None, id_attribute=None)
            )
        else:
            await queue.send({"text": "x" * 2000})
            broker.fail("s3:GetObject", code=what, resource=bucket)
        # What cannot be decoded, or failed too often, is dropped here, but not what nobody has read.
        policy = fanferro.DeadLetterPolicy(on_decode_error="discard", on_exhausted="discard")
        consumer = client.consumer(queue, dead_letter=policy)
        consumer.default(_never)
        async with consumer:
            await wait_for(lambda: consumer.stats().engine.messages_dead_lettered == 1, timeout=30)
            health = consumer.health()
        assert len(delays) == 4
        (letter,) = await peek(dead)
        assert letter.dead_letter_info is not None
        assert letter.dead_letter_info.reason == "maximum attempts exceeded"
        assert letter.dead_letter_info.queue == queue.name
        assert (what if what != "certificate" else "certificate") in (letter.dead_letter_info.error_message or "")
        failures = health.sns_certificate_failures if what == "certificate" else health.payload_failures
        assert failures == 5
        assert consumer.stats().decode_failures == 1


@pytest.mark.parametrize(("region", "ready"), [("xx-nowhere-1", True), ("us-east-1", False)])
async def test_only_the_endpoint_of_the_queues_region_counts_for_readiness(
    broker: fanferro.MemoryBroker, name: Any, delays: list[float], region: str, ready: bool
) -> None:
    async with memory_client(broker=broker) as client:
        queue = client.queue(name("crafted"))
        await queue.resolve()
        await queue.send(
            _notification(1, region), envelope=Raw(content_type_attribute=None, type_attribute=None, id_attribute=None)
        )
        async with client.consumer(queue, _never) as consumer:
            await wait_for(lambda: bool(delays))
            await asyncio.sleep(0.3)
            # Without the gap of the long poll that is still open.
            health = dataclasses.replace(consumer.health(), receive_gap=0.0)
            assert health.sns_certificate_failures + health.foreign_certificate_failures > 0
            error = health.last_foreign_certificate_error if ready else health.last_sns_certificate_error
            assert error is not None
            assert error.retryable
            assert health.ready(max_receive_gap=0.2) is ready, health.not_ready(max_receive_gap=0.2)


async def _never(message: fanferro.Message[Any]) -> None:
    raise AssertionError(f"handled {message.id}")


async def test_attempts_without_end_do_not_come_faster_than_the_first(
    broker: fanferro.MemoryBroker, name: Any, delays: list[float]
) -> None:
    bucket = name("payloads")
    async with memory_client(broker=broker, large_payloads=_payloads(bucket)) as client:
        queue = client.queue(name("large"))
        await queue.send({"text": "x" * 2000})
        broker.fail("s3:GetObject", code=DENIED, resource=bucket, times=3)
        handled: list[fanferro.Message[Any]] = []

        async def handle(message: fanferro.Message[Any]) -> None:
            handled.append(message)

        policy = fanferro.DeadLetterPolicy(on_exhausted="retry")
        retry = fanferro.RetryPolicy(max_attempts=2)
        async with client.consumer(queue, handle, dead_letter=policy, retry=retry):
            await wait_for(lambda: bool(handled), timeout=30)
    assert delays == [10, 80, 640]


async def test_the_group_of_a_message_that_goes_back_keeps_its_order(
    broker: fanferro.MemoryBroker, name: Any, delays: list[float]
) -> None:
    bucket = name("payloads")
    async with memory_client(broker=broker, large_payloads=_payloads(bucket)) as client:
        dead = fanferro.DeadLetterQueue(name("dlq") + ".fifo")
        queue = client.queue(name("large") + ".fifo", dead_letter=dead)
        for number in range(6):
            await queue.send({"n": number, "text": "x" * (2000 if number % 3 == 0 else 0)}, group_id="g")
        await queue.send({"n": 100}, group_id="other")
        handled: list[tuple[int, int]] = []

        async def handle(message: fanferro.Message[Any]) -> None:
            handled.append((message.body["n"], message.attempt))

        broker.fail("s3:GetObject", code=DENIED, resource=bucket, times=3)
        async with client.consumer(queue, handle):
            await wait_for(lambda: len(handled) == 7, timeout=30)
        group = [entry for entry in handled if entry[0] != 100]
        assert [number for number, _ in group] == list(range(6))
        assert handled[0] == (100, 1), "the other group went on"
        assert all(attempt == 1 for number, attempt in group if number % 3), "to wait behind it is no attempt"
        assert delays[:2] == [10, 80]


async def test_nothing_a_sender_does_with_a_payload_makes_a_consumer_unready(
    broker: fanferro.MemoryBroker, name: Any
) -> None:
    bucket = name("payloads")
    async with memory_client(broker=broker, large_payloads=_payloads(bucket)) as client:
        queue = client.queue(name("large"), dead_letter=fanferro.DeadLetterQueue(name("large-dlq")))
        for _ in range(20):
            await queue.send({"text": "x" * 2000})
        await queue.send({"text": "small"})
        handled: list[Any] = []

        async def handle(message: fanferro.Message[Any]) -> None:
            handled.append(message.body)

        broker.fail("s3:GetObject", code=DENIED, resource=bucket)
        consumer = client.consumer(queue, handle)
        async with consumer:
            await wait_for(lambda: consumer.health().payload_failures == 20, timeout=30)
            await wait_for(lambda: bool(handled))
            health = consumer.health()
            assert health.payload_failing_since is not None
            assert "payload" not in " ".join(health.not_ready(max_receive_gap=0.001))
            assert health.healthy()
        assert handled == [{"text": "small"}]


async def test_a_function_reports_the_record_until_its_payload_can_be_fetched(
    broker: fanferro.MemoryBroker, name: Any, delays: list[float]
) -> None:
    bucket = name("payloads")
    async with memory_client(broker=broker, large_payloads=_payloads(bucket)) as client:
        queue = client.queue(name("large"), dead_letter=fanferro.DeadLetterQueue(name("large-dlq")))
        await queue.send({"text": "x" * 2000})
        handled: list[int] = []

        async def handle(message: fanferro.Message[Any]) -> None:
            handled.append(message.receive_count)

        broker.fail("s3:GetObject", code=KMS, resource=bucket, times=4)
        handler = sqs_handler(client, handle)
        for _ in range(4):
            response = await invoke_sqs_handler(handler, queue, wait_time=2)
            assert len(response["batchItemFailures"]) == 1
        assert delays == [10, 80, 640, 2700]
        assert await invoke_sqs_handler(handler, queue, wait_time=2) == {"batchItemFailures": []}
        assert handled == [5]


async def test_the_redrive_policy_does_not_cut_the_attempts_short_where_copies_are_sent(
    broker: fanferro.MemoryBroker, name: Any, delays: list[float]
) -> None:
    # As for a store that is out: SQS moved it after two receives, without a reason.
    bucket = name("payloads")
    async with memory_client(broker=broker, large_payloads=_payloads(bucket)) as client:
        queue = client.queue(
            name("large"), dead_letter=fanferro.DeadLetterQueue(name("large-dlq"), max_receive_count=2)
        )
        handled: list[int] = []

        async def handle(message: fanferro.Message[Any]) -> None:
            handled.append(message.attempt)

        broker.fail("s3:GetObject", code=DENIED, resource=bucket, times=4)
        retry = fanferro.RetryPolicy(strategy="requeue")
        async with client.consumer(queue, handle, wait_time=1, retry=retry):
            await queue.send({"text": "x" * 2000})
            await wait_for(lambda: handled == [5], timeout=20)
        assert delays == [10, 80, 640, 2700]


@pytest.mark.parametrize("free", [1, 2])
async def test_a_message_keeps_its_id_while_its_payload_cannot_be_fetched(
    broker: fanferro.MemoryBroker, name: Any, delays: list[float], free: int
) -> None:
    # A copy names the first SQS id of a message without a publisher's; without room for that it goes back itself.
    bucket = name("payloads")
    async with memory_client(broker=broker, large_payloads=_payloads(bucket)) as client:
        queue = client.queue(
            name("large"), dead_letter=fanferro.DeadLetterQueue(name("large-dlq"), max_receive_count=4)
        )
        handled: list[tuple[str, bool]] = []

        async def handle(message: fanferro.Message[Any]) -> None:
            handled.append((message.id, message.sqs_message_id == message.id))

        broker.fail("s3:GetObject", code=DENIED, resource=bucket, times=2)
        foreign = Raw(content_type_attribute=None, type_attribute=None, id_attribute=None)
        attributes = {f"a{n}": "x" for n in range(99 - free)}  # and that of the pointer
        async with client.consumer(queue, handle, wait_time=1, retry=fanferro.RetryPolicy(strategy="requeue")):
            sent = await queue.send({"text": "x" * 2000}, envelope=foreign, attributes=attributes)
            await wait_for(lambda: bool(handled), timeout=20)
        assert handled == [(sent.transport_message_id, free == 1)]


@pytest.mark.parametrize("strategy", ["visibility", "requeue"])
async def test_a_function_that_returns_whole_batches_sends_no_copies(
    broker: fanferro.MemoryBroker, name: Any, delays: list[float], strategy: Any
) -> None:
    # The original comes back beside its copy when another record of the batch fails.
    async with memory_client(broker=broker) as client:
        queue = client.queue(name("orders"))
        store = InMemoryIdempotencyStore()
        await store.claim("claimed", lock_ttl=60)

        class Out(InMemoryIdempotencyStore):
            async def claim(self, key: str, *, lock_ttl: float) -> Claim:
                if key == "out":
                    raise ConnectionError("the store does not answer")
                return await store.claim(key, lock_ttl=lock_ttl)

        async def handle(message: fanferro.Message[Any]) -> None:
            raise AssertionError(message)

        handler = sqs_handler(
            client,
            handle,
            queue=queue,
            report_batch_item_failures=False,
            retry=fanferro.RetryPolicy(strategy=strategy),
            middleware=[idempotent(Out(), key=lambda message: message.json()["key"], retry_delay=1)],
        )
        for key in ("claimed", "out"):
            await queue.send({"key": key})
        for _ in range(3):
            event = await receive_sqs_event(queue, wait_time=5)
            with pytest.raises(BatchItemFailuresError):
                await handler.handle(event)
        assert (await queue.approximate_count()).total == 2


async def test_a_consumer_that_may_not_send_to_its_queue_hands_messages_back_themselves(
    broker: fanferro.MemoryBroker, name: Any
) -> None:
    # Before, each waited for its visibility timeout, and was received again and again.
    async with memory_client(broker=broker) as client:
        queue = client.queue(name("orders"))
        store = InMemoryIdempotencyStore()
        warnings: list[str] = []
        errors: list[fanferro.Event] = []
        requeued: list[fanferro.Event] = []
        scheduled: list[Any] = []
        client.on("config.warning", lambda event: warnings.append(event.message))
        client.on("message.requeued", requeued.append)
        client.on("consumer.error", errors.append)
        client.on("message.retry_scheduled", lambda event: scheduled.append(event.fields["delay_seconds"]))
        handled: list[object] = []

        async def handle(message: fanferro.Message[Any]) -> None:
            handled.append(message.body)

        claimed = idempotent(store, key=lambda message: "claimed", retry_delay=600)
        await store.claim("claimed", lock_ttl=600)
        for number in range(2):
            await queue.send({"n": number})
        broker.fail("sqs:SendMessage", code=DENIED)
        async with client.consumer(
            queue, handle, wait_time=1, concurrency=1, middleware=[claimed], visibility_timeout=2
        ) as consumer:
            await wait_for(lambda: len(scheduled) == 2, timeout=20)
            # The permission may be granted meanwhile: copies are tried again after ten minutes.
            broker.clear_faults()
            assert 500 < consumer._no_copies_until - time.monotonic() <= 600
            consumer._no_copies_until = 0.0
            await queue.send({"n": 2})
            await wait_for(lambda: bool(requeued), timeout=20)
        assert min(scheduled) >= 600
        assert len([text for text in warnings if "sqs:SendMessage" in text]) == 1
        assert (handled, errors) == ([], [])


async def test_refused_credentials_do_not_keep_messages_from_going_back_as_copies(
    broker: fanferro.MemoryBroker, name: Any
) -> None:
    # They are access errors as well, but pass, and say nothing about sqs:SendMessage.
    async with memory_client(broker=broker) as client:
        queue = client.queue(name("orders"))
        store = InMemoryIdempotencyStore()
        await store.claim("claimed", lock_ttl=600)
        seen: list[str] = []
        client.on(["consumer.error", "message.requeued"], lambda event: seen.append(str(event.kind)))
        client.on("config.warning", lambda event: seen.append(event.message))
        await queue.send({"n": 0})
        broker.fail("sqs:SendMessage", code="ExpiredToken", status=403, times=1)

        async def handle(message: fanferro.Message[Any]) -> None:
            raise AssertionError(message)

        claimed = idempotent(store, key=lambda message: "claimed", retry_delay=600)
        async with client.consumer(queue, handle, wait_time=1, middleware=[claimed], visibility_timeout=2):
            await wait_for(lambda: "message.requeued" in seen, timeout=20)
        assert [text for text in seen if "dead-letter queue" not in text] == ["consumer.error", "message.requeued"]
