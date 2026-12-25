"""fanferro.aws_lambda with SQS events in the layout Lambda hands a function (recorded records)."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import datetime
import json
import time
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

import fanferro
import fanferro.idempotency
from fanferro.testing import memory_client, peek

ARN = "arn:aws:sqs:us-east-1:000000000000:orders"


def record(
    body: str,
    *,
    message_id: str,
    attributes: dict[str, dict[str, Any]] | None = None,
    system: dict[str, str] | None = None,
    arn: str = ARN,
) -> dict[str, Any]:
    """A record as an SQS event source mapping hands it to a function (receipt handles are fake)."""
    return {
        "messageId": message_id,
        "receiptHandle": f"AQEB{message_id}==",
        "body": body,
        "attributes": {
            "ApproximateReceiveCount": "1",
            "SentTimestamp": "1793500000000",
            "SenderId": "AIDAIENQZJOLO23YVJ4VO",
            "ApproximateFirstReceiveTimestamp": "1793500000005",
            **(system or {}),
        },
        "messageAttributes": {
            name: {"stringListValues": [], "binaryListValues": [], **value}
            for name, value in (attributes or {}).items()
        },
        "md5OfBody": "ignored",
        "md5OfMessageAttributes": None,
        "eventSource": "aws:sqs",
        "eventSourceARN": arn,
        "awsRegion": "us-east-1",
    }


RAW = record('{"order_id": 1}', message_id="raw-1")
"""A plain JSON body sent by another application (no fanferro attributes)."""

SNS = record(
    fanferro.MemoryBroker.sign_sns_document(
        json.dumps(
            {
                "Type": "Notification",
                "MessageId": "22b80b92-fdea-4c2c-8f9d-bdfb0c7bf324",
                "TopicArn": "arn:aws:sns:us-east-1:000000000000:orders",
                "Message": json.dumps({"order_id": 2}),
                "Timestamp": "2026-11-01T10:00:00.000Z",
                "UnsubscribeURL": "https://sns.us-east-1.amazonaws.com/?Action=Unsubscribe",
                "MessageAttributes": {
                    "fanferro.type": {"Type": "String", "Value": "orders.placed.v1"},
                    "fanferro.id": {"Type": "String", "Value": "order-2"},
                },
            }
        )
    ),
    message_id="sns-2",
)
"""An SNS notification (without raw delivery) of a fanferro raw message, signed as the memory broker signs."""

CLOUDEVENT = record(
    json.dumps(
        {
            "specversion": "1.0",
            "type": "orders.placed.v1",
            "source": "urn:service:shop",
            "id": "order-3",
            "time": "2026-11-01T10:00:00Z",
            "datacontenttype": "application/json",
            "data": {"order_id": 3},
        }
    ),
    message_id="ce-3",
    attributes={"content-type": {"dataType": "String", "stringValue": "application/cloudevents+json"}},
)
"""A structured CloudEvent."""

BASE64 = record(
    base64.b64encode(b"\x00\x01binary").decode(),
    message_id="b64-4",
    attributes={
        "fanferro.encoding": {"dataType": "String", "stringValue": "base64"},
        "fanferro.content-type": {"dataType": "String", "stringValue": "application/octet-stream"},
        "tag": {"dataType": "Binary", "binaryValue": base64.b64encode(b"\xff").decode()},
    },
)
"""A binary body fanferro sent in base64."""


@fanferro.message_type("orders.placed.v1")
class OrderPlaced:
    def __init__(self, order_id: int) -> None:
        self.order_id = order_id


async def test_recorded_records_are_unwrapped_and_routed() -> None:
    client = memory_client()
    client.queue("orders")
    seen: dict[str, Any] = {}

    async def handle(message: fanferro.Message[Any]) -> None:
        seen[str(message.sqs_message_id)] = (message.body, message.type, message.id, message.envelope)
        if message.sqs_message_id == "b64-4":
            assert message.attributes == {"tag": fanferro.AttributeValue.binary(b"\xff")}
        if message.sqs_message_id == "sns-2":
            assert message.topic_arn == "arn:aws:sns:us-east-1:000000000000:orders"

    handler = fanferro.aws_lambda.sqs_handler(client, handle)
    response = await handler.handle({"Records": [RAW, SNS, CLOUDEVENT, BASE64]})
    assert response == {"batchItemFailures": []}
    assert seen == {
        "raw-1": ({"order_id": 1}, None, "raw-1", "raw"),
        "sns-2": ({"order_id": 2}, "orders.placed.v1", "order-2", "raw"),
        "ce-3": ({"order_id": 3}, "orders.placed.v1", "order-3", "cloudevents"),
        "b64-4": (b"\x00\x01binary", None, "b64-4", "raw"),
    }
    await client.close()


@pytest.mark.parametrize("time", ["0000-06-01T00:00:00Z", "9999-12-31T23:59:59-01:00"])
async def test_times_python_cannot_hold_read_as_none(time: str) -> None:
    # Such times are valid in RFC 3339 but no datetime in UTC, before year 1 or after year 9999: message.time and
    # message.topic_arn raised ValueError, or PanicException, for messages that anyone who can send to the queue
    # could craft.
    client = memory_client()
    client.queue("orders")
    seen: list[tuple[Any, ...]] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        seen.append((message.time, message.topic_arn))

    sns = json.loads(SNS["body"])
    sns["Timestamp"] = time
    cloudevent = json.loads(CLOUDEVENT["body"])
    cloudevent["time"] = time
    records = [
        {**SNS, "messageId": "sns-0", "body": fanferro.MemoryBroker.sign_sns_document(json.dumps(sns))},
        {**CLOUDEVENT, "messageId": "ce-0", "body": json.dumps(cloudevent)},
    ]
    response = await fanferro.aws_lambda.sqs_handler(client, handle).handle({"Records": records})
    assert response == {"batchItemFailures": []}
    sent = datetime.datetime.fromtimestamp(1793500000, tz=datetime.UTC)  # message.time falls back to it
    assert sorted(seen, key=repr) == [(sent, "arn:aws:sns:us-east-1:000000000000:orders"), (sent, None)]
    await client.close()


async def test_sns_documents_that_sns_did_not_sign_are_not_unwrapped() -> None:
    # Whoever can send to the queue can write a notification of any topic: unsigned, or signed
    # for another message, it fails to decode rather than reach a handler as the topic's.
    client = memory_client()
    client.queue("orders")
    failures: list[fanferro.Event] = []
    client.on("message.decode_failed", failures.append)
    seen: list[Any] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        seen.append(message.topic_arn)

    unsigned = json.loads(SNS["body"])
    for name in ("Signature", "SignatureVersion", "SigningCertURL"):
        del unsigned[name]
    altered = json.loads(SNS["body"])
    altered["TopicArn"] = "arn:aws:sns:us-east-1:000000000000:admin"
    records = [
        {**SNS, "messageId": "unsigned", "body": json.dumps(unsigned)},
        {**SNS, "messageId": "altered", "body": json.dumps(altered)},
    ]
    handler = fanferro.aws_lambda.sqs_handler(client, handle)
    response = await handler.handle({"Records": records})
    assert sorted(item["itemIdentifier"] for item in response["batchItemFailures"]) == ["altered", "unsigned"]
    assert seen == []
    messages = sorted(str(event.error.message) for event in failures)  # type: ignore[union-attr]
    assert "not signed" in messages[0], messages
    assert "does not verify" in messages[1], messages
    await client.close()

    # SNS does not sign the notifications of FIFO topics; one with a part of a signature must verify.
    fifo = {**unsigned, "TopicArn": "arn:aws:sns:us-east-1:000000000000:orders.fifo"}
    bodies = {
        "unsigned": fifo,
        "empty": {**fifo, "Signature": ""},
        "version": {**fifo, "SignatureVersion": "1"},
        "certificate": {**fifo, "SigningCertURL": "https://example.com/x.pem"},
        "number": {**fifo, "Signature": 1},
    }
    verified: list[tuple[str | None, bool | None]] = []

    async def note(message: fanferro.Message[Any]) -> None:
        verified.append((message.topic_arn, message.topic_verified))

    client = memory_client()
    client.queue("orders")
    records_of = [
        {**SNS, "messageId": name, "receiptHandle": f"AQEB{name}==", "body": json.dumps(body)}
        for name, body in bodies.items()
    ]
    response = await fanferro.aws_lambda.sqs_handler(client, note).handle({"Records": [*records_of, SNS]})
    failed = sorted(item["itemIdentifier"] for item in response["batchItemFailures"])
    assert failed == ["certificate", "empty", "version"]
    assert sorted(verified, key=repr) == [
        ("arn:aws:sns:us-east-1:000000000000:orders", True),
        ("arn:aws:sns:us-east-1:000000000000:orders.fifo", False),
        (None, None),  # "number": no notification that SNS writes, passed on as it is
    ]
    await client.close()

    # Off, as for emulators that do not sign: unwrapped as SNS's.
    client = memory_client(verify_sns_signatures=False)
    client.queue("orders")
    response = await fanferro.aws_lambda.sqs_handler(client, handle).handle({"Records": records[:1]})
    assert response == {"batchItemFailures": []}
    assert seen == ["arn:aws:sns:us-east-1:000000000000:orders"]
    await client.close()


async def test_only_subscriptions_the_client_made_are_confirmed() -> None:
    # The owner of another topic can subscribe the queue to it: auto_confirm_subscriptions confirms
    # only the topics the client subscribes the queue to.
    policy = {
        "Version": "2012-10-17",
        "Statement": {
            "Effect": "Allow",
            "Principal": {"Service": "sns.amazonaws.com"},
            "Action": "sqs:SendMessage",
            "Resource": "*",
        },
    }
    client = memory_client()
    queue = client.queue("orders", attributes=fanferro.QueueAttributes(policy=policy))
    partner = memory_client(broker=client.broker, account_id="222222222222")
    topics = [f"arn:aws:sns:us-east-1:222222222222:{name}" for name in ("orders-events", "others")]
    # The partner subscribes the queue to both topics; the client declares one of the subscriptions.
    assumed = fanferro.Provisioning.assume()
    client.subscription(client.topic(arn=topics[0], provisioning=assumed), queue, provisioning=assumed)
    events: list[fanferro.Event] = []
    client.on("sns.subscription_confirmed", events.append)
    client.on("config.warning", events.append)

    async def handle(message: fanferro.Message[Any]) -> None:
        raise AssertionError("confirmations never reach handlers")

    async with client, partner:
        info = await queue.resolve()
        core = await partner._core()
        for arn in topics:
            await partner.topic(arn.rpartition(":")[2]).resolve()
            await core.ensure_subscription(
                {
                    "topic_arn": arn,
                    "queue_arn": info.arn,
                    "queue_url": info.url,
                    "manage_queue_policy": False,
                    "policy": fanferro.Provisioning.ensure().to_core(),
                }
            )
        requests = [message.body for message in await peek(queue)]
        handler = fanferro.aws_lambda.sqs_handler(client, handle, auto_confirm_subscriptions=True)
        records = [record(body, message_id=f"m{index}") for index, body in enumerate(requests)]
        await handler.handle({"Records": records})
        first = list(events)

        # Nor does a batch wait for one, in this invocation or the next.
        router = fanferro.Router()
        handled: list[int] = []

        @router.route(batch=fanferro.Batch(max_wait=60))
        async def handle_batch(messages: list[fanferro.Message[Any]]) -> None:
            handled.append(len(messages))

        handler = fanferro.aws_lambda.sqs_handler(client, router, auto_confirm_subscriptions=True)
        for _ in range(2):
            async with asyncio.timeout(10):
                await handler.handle({"Records": [RAW, *records]})
        assert handled == [1, 1]
    events = first
    confirmed = [event.fields["topic_arn"] for event in events if event.kind == "sns.subscription_confirmed"]
    assert confirmed == topics[:1]
    refused = [event for event in events if "does not subscribe the queue" in event.message]
    assert [event.fields["topic_arn"] for event in refused] == topics[1:]


async def test_retries_set_the_visibility_and_list_the_record_even_when_that_fails() -> None:
    client = memory_client()
    client.queue("orders")
    failures: list[fanferro.Event] = []
    client.on("consumer.error", failures.append)

    async def handle(order: dict[str, int]) -> None:
        raise ConnectionError("downstream unavailable")

    handler = fanferro.aws_lambda.sqs_handler(client, handle)
    # The fake receipt handle is refused by ChangeMessageVisibility: the record is listed anyway.
    response = await handler.handle({"Records": [RAW]})
    assert response == {"batchItemFailures": [{"itemIdentifier": "raw-1"}]}
    assert any("failed to settle message (retry)" in event.message for event in failures)
    await client.close()


async def test_fifo_records_of_a_group_after_a_failure_are_listed(monkeypatch: pytest.MonkeyPatch) -> None:
    client = memory_client()
    consumed: list[int] = []
    monkeypatch.setattr(client._telemetry, "record_consumed", lambda queue, count: consumed.append(count))
    client.queue("orders.fifo")
    arn = ARN + ".fifo"
    records = [
        record(json.dumps({"n": n}), message_id=n, system={"MessageGroupId": n[0], "SequenceNumber": str(i)}, arn=arn)
        for i, n in enumerate(["a1", "a2", "a3", "b1"])
    ]
    handled: list[str] = []

    async def handle(body: dict[str, str]) -> None:
        handled.append(body["n"])
        if body["n"] == "a2":
            raise fanferro.Retry(delay=0)

    handler = fanferro.aws_lambda.sqs_handler(client, handle)
    response = await handler.handle({"Records": records})
    assert [item["itemIdentifier"] for item in response["batchItemFailures"]] == ["a2", "a3"]
    assert sorted(handled) == ["a1", "a2", "b1"]
    assert sum(consumed) == 4, "the one handed back was received too"
    await client.close()


async def test_auto_ack_off_lists_records_the_handler_did_not_settle() -> None:
    client = memory_client()
    client.queue("orders")

    async def handle(message: fanferro.Message[Any]) -> None:
        if message.sqs_message_id == "ce-3":
            await message.ack()

    handler = fanferro.aws_lambda.sqs_handler(client, handle, auto_ack=False)
    response = await handler.handle({"Records": [RAW, CLOUDEVENT]})
    assert response == {"batchItemFailures": [{"itemIdentifier": "raw-1"}]}
    await client.close()


@pytest.mark.parametrize("batched", [False, True], ids=["single", "batch"])
@pytest.mark.parametrize("settles", ["never", "later"])
async def test_a_record_that_its_handler_left_frees_its_key_with_the_invocation(settles: str, batched: bool) -> None:
    # Listed as failed, it was acked as a duplicate when it came back: its key was marked completed (#613).
    client = memory_client()
    queue = client.queue("orders")
    handled: list[int] = []
    duplicates: list[fanferro.Event] = []
    client.on("message.duplicate", duplicates.append)
    tasks: list[asyncio.Task[None]] = []
    router = fanferro.Router()

    async def acks(message: fanferro.Message[Any]) -> None:
        await message.ack()

    async def handle(message: fanferro.Message[Any]) -> None:
        handled.append(message.attempt)
        if settles == "later" or len(handled) == 2:
            tasks.append(asyncio.create_task(acks(message)))

    async def handle_batch(messages: list[fanferro.Message[Any]]) -> None:
        await handle(messages[0])

    if batched:
        router.route(batch=fanferro.Batch())(handle_batch)
    else:
        router.default(handle)
    store = fanferro.idempotency.idempotent()
    handler = fanferro.aws_lambda.sqs_handler(client, router, queue=queue, auto_ack=False, middleware=[store])
    async with client:
        await queue.send({"n": "1"})
        event = await fanferro.testing.receive_sqs_event(queue)
        first = await handler.handle(event, _Context(remaining=30))
        second = await handler.handle(event, _Context(remaining=30))  # as if it came back, or the delete was lost
    assert len(first["batchItemFailures"]) == (settles == "never")
    assert second["batchItemFailures"] == []
    assert (len(handled), len(duplicates)) == ((2, 0) if settles == "never" else (1, 1))


@pytest.mark.parametrize("remaining", [1.5, None])
async def test_a_silent_store_delays_the_records_that_were_left_no_longer_than_the_invocation(
    remaining: float | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("fanferro.idempotency._STORE_TIMEOUT", 60 if remaining is not None else 0.5)

    class Store(fanferro.idempotency.InMemoryIdempotencyStore):
        async def release(self, key: str) -> None:
            await asyncio.sleep(3600)

    async def handle(message: fanferro.Message[Any]) -> None:
        pass

    client = memory_client()
    queue = client.queue("orders")
    errors: list[fanferro.Event] = []
    client.on("consumer.error", errors.append)
    middleware = [fanferro.idempotency.idempotent(Store())]
    handler = fanferro.aws_lambda.sqs_handler(client, handle, queue=queue, auto_ack=False, middleware=middleware)
    async with client:
        await queue.send_batch([{"n": "1"}, {"n": "2"}])
        event = await fanferro.testing.receive_sqs_event(queue)
        started = time.monotonic()
        response = await handler.handle(event, None if remaining is None else _Context(remaining=remaining))
        assert time.monotonic() - started < 1.5
    assert len(response["batchItemFailures"]) == 2
    assert ["could not release the claim" in error.message for error in errors] == [True, True]


async def test_records_of_another_queue_are_refused() -> None:
    client = memory_client()
    queue = client.queue("payments")

    async def handle(body: Any) -> None:
        pass

    handler = fanferro.aws_lambda.sqs_handler(client, handle, queue=queue)
    with pytest.raises(fanferro.ConfigurationError, match="this handler consumes 'payments'"):
        await handler.handle({"Records": [RAW]})
    nameless = fanferro.aws_lambda.sqs_handler(client, handle)
    for arn in ("", "arn:aws:sqs", "urn:aws:sqs:us-east-1:000000000000:orders", "arn:aws:sns:us-east-1:0:orders"):
        with pytest.raises(fanferro.ConfigurationError, match="names no queue"):
            await nameless.handle({"Records": [{**RAW, "eventSourceARN": arn}]})
    await client.close()


def _of(name: str, *, account: str = "000000000000") -> dict[str, Any]:
    return {"Records": [{**RAW, "eventSourceARN": f"arn:aws:sqs:us-east-1:{account}:{name}"}]}


async def _accept(body: Any) -> None:
    """A handler every record succeeds with."""


@pytest.mark.parametrize("given", [True, False], ids=["queue", "no queue"])
async def test_a_queue_declared_with_a_url_and_another_name_is_the_one_of_the_url(given: bool) -> None:
    broker = fanferro.MemoryBroker()
    async with memory_client(broker=broker) as owner:
        url = (await owner.queue("prod-orders").resolve()).url
    client = memory_client(broker=broker)
    queue = client.queue("orders", url=url)
    handler = fanferro.aws_lambda.sqs_handler(client, _accept, queue=queue if given else None)
    assert await handler.handle(_of("prod-orders")) == {"batchItemFailures": []}
    # The declared queue, with its options, rather than one the handler made up.
    assert [consumer.queue for consumer in handler.consumers.values()] == [queue]
    assert list(client.queues) == ["orders"]
    await client.close()


async def test_a_queue_declared_with_a_url_does_not_take_the_records_of_its_declared_name() -> None:
    broker = fanferro.MemoryBroker()
    async with memory_client(broker=broker) as owner:
        url = (await owner.queue("prod-orders").resolve()).url
        await owner.queue("orders").resolve()
    client = memory_client(broker=broker)
    queue = client.queue("orders", url=url)
    refusing = fanferro.aws_lambda.sqs_handler(client, _accept, queue=queue)
    with pytest.raises(fanferro.ConfigurationError, match=r"received records of queue 'orders'.*/prod-orders\)"):
        await refusing.handle(_of("orders"))
    # Without queue=, the record's queue is used as is: its name is taken by the declared one.
    handler = fanferro.aws_lambda.sqs_handler(client, _accept)
    assert await handler.handle(_of("orders")) == {"batchItemFailures": []}
    (consumer,) = handler.consumers.values()
    assert consumer.queue is not queue
    assert consumer.queue.arn.endswith(":orders")
    assert client.queues["orders"] is queue
    await client.close()


@pytest.mark.parametrize("given", [True, False], ids=["queue", "no queue"])
async def test_a_fifo_queue_declared_with_a_url_and_a_name_without_the_suffix_keeps_its_order(given: bool) -> None:
    broker = fanferro.MemoryBroker()
    async with memory_client(broker=broker) as owner:
        url = (await owner.queue("prod-orders.fifo").resolve()).url
    client = memory_client(broker=broker)
    queue = client.queue("orders", url=url)
    assert queue.fifo
    seen: list[str] = []

    async def fail_first(message: fanferro.Message[Any]) -> None:
        seen.append(str(message.sqs_message_id))
        if message.sqs_message_id == "one":
            raise ConnectionError("downstream unavailable")

    handler = fanferro.aws_lambda.sqs_handler(client, fail_first, queue=queue if given else None)
    arn = "arn:aws:sqs:us-east-1:000000000000:prod-orders.fifo"
    records = [
        record("{}", message_id=message_id, system={"MessageGroupId": "g", "SequenceNumber": str(number)}, arn=arn)
        for number, message_id in enumerate(("one", "two"), 1)
    ]
    response = await handler.handle({"Records": records})
    assert [item["itemIdentifier"] for item in response["batchItemFailures"]] == ["one", "two"]
    assert seen == ["one"]
    info = await queue.resolve()
    assert info.fifo
    assert queue.last_report is not None
    assert not queue.last_report.drift
    await client.close()


async def test_queues_of_two_accounts_with_one_name_are_told_apart_by_their_urls() -> None:
    client = memory_client(provisioning=fanferro.Provisioning.assume())
    base = "https://sqs.us-east-1.amazonaws.com"
    ours = client.queue("ours", url=f"{base}/111111111111/orders")
    theirs = client.queue("theirs", url=f"{base}/222222222222/orders/")
    handler = fanferro.aws_lambda.sqs_handler(client, _accept)
    await handler.handle(_of("orders", account="222222222222"))
    await handler.handle(_of("orders", account="111111111111"))
    assert [consumer.queue for consumer in handler.consumers.values()] == [theirs, ours]
    refusing = fanferro.aws_lambda.sqs_handler(client, _accept, queue=ours)
    with pytest.raises(fanferro.ConfigurationError, match="222222222222"):
        await refusing.handle(_of("orders", account="222222222222"))
    await client.close()


async def test_invalid_records_fail_the_invocation() -> None:
    client = memory_client()
    client.queue("orders")

    async def handle(body: Any) -> None:
        pass

    handler = fanferro.aws_lambda.sqs_handler(client, handle)
    broken = {**RAW, "messageAttributes": {"tag": {"dataType": "Binary", "binaryValue": "not base64!"}}}
    with pytest.raises(fanferro.ValidationError, match="base64"):
        await handler.handle({"Records": [broken]})
    assert await handler.handle({"Records": []}) == {"batchItemFailures": []}
    await client.close()


async def test_an_event_without_records_needs_no_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable in ("AWS_REGION", "AWS_DEFAULT_REGION", "AWS_PROFILE", "AWS_CONFIG_FILE"):
        monkeypatch.delenv(variable, raising=False)
    monkeypatch.setenv("AWS_CONFIG_FILE", "/nonexistent")
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    client = fanferro.Client(provisioning=fanferro.Provisioning.existing())

    async def handle(body: Any) -> None:
        pass

    handler = fanferro.aws_lambda.sqs_handler(client, handle, queue="orders")
    assert await handler.handle({"Records": []}) == {"batchItemFailures": []}
    assert client._core_client is None
    await client.close()


async def test_a_failed_connection_leaves_no_event_pump_error_behind(monkeypatch: pytest.MonkeyPatch) -> None:
    """The invocation raises the connection error; the event pump's task does not fail with it too
    (asyncio would log "Task exception was never retrieved")."""
    for variable in ("AWS_REGION", "AWS_DEFAULT_REGION", "AWS_PROFILE"):
        monkeypatch.delenv(variable, raising=False)
    monkeypatch.setenv("AWS_CONFIG_FILE", "/nonexistent")
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    client = fanferro.Client(provisioning=fanferro.Provisioning.existing())

    async def handle(body: Any) -> None:
        pass

    handler = fanferro.aws_lambda.sqs_handler(client, handle, queue="orders")
    with pytest.raises(fanferro.ConfigurationError, match="region"):
        await handler.handle({"Records": [RAW]})
    pump = client._pump_task
    assert pump is not None
    await asyncio.wait({pump}, timeout=10)
    assert pump.done()
    assert pump.exception() is None
    await client.close()


def test_options_are_validated_when_the_handler_is_created() -> None:
    client = memory_client()
    with pytest.raises(ValueError, match="concurrency"):
        fanferro.aws_lambda.sqs_handler(client, concurrency=0)
    with pytest.raises(ValueError, match="timeout_margin"):
        fanferro.aws_lambda.sqs_handler(client, timeout_margin=61)
    assert client.queues == {}, "validating declares no queue"


def test_the_handler_is_a_synchronous_function_that_keeps_its_loop() -> None:
    client = memory_client()
    client.queue("orders")
    loops: list[asyncio.AbstractEventLoop] = []

    async def handle(body: Any) -> None:
        loops.append(asyncio.get_running_loop())

    handler = fanferro.aws_lambda.sqs_handler(client, handle)
    assert handler({"Records": [RAW]}, None) == {"batchItemFailures": []}
    assert handler({"Records": [CLOUDEVENT]}, None) == {"batchItemFailures": []}
    assert len(loops) == 2
    assert loops[0] is loops[1]
    loop = handler._loop
    assert loop is not None
    loop.run_until_complete(client.close())
    loop.close()


class _Context:
    """A Lambda context with ``remaining`` seconds left."""

    def __init__(self, remaining: float) -> None:
        self.remaining = remaining

    def get_remaining_time_in_millis(self) -> int:
        return int(self.remaining * 1000)


async def test_handlers_get_the_invocation_time_left_less_the_margin() -> None:
    client = memory_client()
    client.queue("orders")
    seconds = {"quick": 0.2, "slow": 30.0}

    async def handle(body: dict[str, str]) -> None:
        await asyncio.sleep(seconds[body["n"]])

    handler = fanferro.aws_lambda.sqs_handler(client, handle, timeout_margin=1.0)
    records = [record(json.dumps({"n": n}), message_id=n) for n in seconds]
    # 3 s left, 1 s of margin: the quick handler finishes within its 2 s, the slow one is cancelled.
    response = await handler.handle({"Records": records}, _Context(remaining=3.0))
    assert response == {"batchItemFailures": [{"itemIdentifier": "slow"}]}
    # Less time left than the margin: no handler has time to finish.
    response = await handler.handle({"Records": records[:1]}, _Context(remaining=0.5))
    assert response == {"batchItemFailures": [{"itemIdentifier": "quick"}]}
    await client.close()


@pytest.mark.parametrize("clean_up", [0, 0.6], ids=["ends at once", "ends late"])
@pytest.mark.parametrize("batched", [False, True], ids=["single", "batch"])
async def test_a_handler_cut_off_by_the_invocations_deadline_is_retried_with_backoff(
    batched: bool, clean_up: float
) -> None:
    # It was released: visible again at once, so that a slow database got the message back immediately. So it was
    # with a handler that takes longer to end than the invocation has, and its last attempt was not the last one.
    broker = fanferro.MemoryBroker()
    client = memory_client(broker=broker)
    queue = client.queue("orders", dead_letter=fanferro.DeadLetterQueue("orders-dlq"))
    router = fanferro.Router()
    started: list[str] = []

    async def wait() -> None:
        try:
            await asyncio.sleep(30)
        finally:
            await asyncio.sleep(clean_up)

    async def handle(message: fanferro.Message[dict[str, str]]) -> None:
        started.append(message.body["n"])
        await wait()

    async def handle_batch(messages: list[fanferro.Message[dict[str, str]]]) -> None:
        started.extend(message.body["n"] for message in messages)
        await wait()

    if batched:
        router.route(batch=fanferro.Batch(max_size=1))(handle_batch)
    else:
        router.default(handle)
    handler = fanferro.aws_lambda.sqs_handler(
        client,
        router,
        queue=queue,
        concurrency=1,
        retry=fanferro.RetryPolicy(max_attempts=2, backoff=fanferro.Backoff.constant(60)),
    )
    events: list[fanferro.Event] = []
    client.on(["message.retry_scheduled", "message.failed", "message.released", "message.dead_lettered"], events.append)
    async with client:
        await queue.send_batch([{"n": "1"}, {"n": "2"}])
        event = await fanferro.testing.receive_sqs_event(queue)
        response = await handler.handle(event, _Context(remaining=1.5))
        assert len(response["batchItemFailures"]) == 2
        assert len(started) == 1, "the other record never got its turn"
        # The other one never had a slot: it goes back at once.
        assert sorted(e.kind for e in events) == ["message.failed", "message.released", "message.retry_scheduled"]
        failed, scheduled = (
            next(e for e in events if e.kind == kind) for kind in ("message.failed", "message.retry_scheduled")
        )
        assert isinstance(failed.exception, fanferro.errors.HandlerTimeoutError)
        assert "still running when the invocation's time ran out" in str(failed.exception)
        assert scheduled.fields["delay_seconds"] == 60
        (consumer,) = handler.consumers.values()
        assert (consumer.stats().failed, consumer.stats().retried) == (1, 1)
        counts = await queue.approximate_count()
        assert (counts.visible, counts.in_flight) == (1, 1)
        # Its last attempt ends in the dead-letter queue, with the reason, as for any other failure.
        last = {
            **event["Records"][0],
            "attributes": {**event["Records"][0]["attributes"], "ApproximateReceiveCount": "2"},
        }
        response = await handler.handle({"Records": [last]}, _Context(remaining=1.5))
        assert response == {"batchItemFailures": []}
        assert queue.dead_letter_queue is not None
        (dead,) = await queue.dead_letter_queue.peek()
        assert dead.dead_letter_info is not None
        assert (dead.dead_letter_info.reason, dead.dead_letter_info.error_type) == (
            "retries exhausted",
            "fanferro.errors.HandlerTimeoutError",
        )


async def test_a_batch_that_was_handled_does_not_fail_as_its_middleware_is_cut_off() -> None:
    client = memory_client()
    queue = client.queue("orders", dead_letter=fanferro.DeadLetterQueue("orders-dlq"))
    router = fanferro.Router()
    handled: list[int] = []

    @router.route(batch=fanferro.Batch(max_size=1))
    async def handle(messages: list[fanferro.Message[Any]]) -> None:
        handled.append(len(messages))

    async def slow(message: fanferro.Message[Any], call_next: Any) -> None:
        await call_next(message)
        await asyncio.sleep(30)

    events: list[fanferro.Event] = []
    client.on(["message.failed", "message.dead_lettered"], events.append)
    handler = fanferro.aws_lambda.sqs_handler(
        client, router, queue=queue, middleware=[slow], retry=fanferro.RetryPolicy(max_attempts=1)
    )
    async with client:
        await queue.send({"n": "1"})
        response = await handler.handle(await fanferro.testing.receive_sqs_event(queue), _Context(remaining=1.3))
        assert (len(response["batchItemFailures"]), handled, events) == (1, [1], [])
        assert (await queue.approximate_count()).visible == 1


async def test_what_is_behind_a_handler_that_ends_late_goes_back_with_its_group() -> None:
    # It stayed hidden for its visibility timeout, which is to be a multiple of the function's timeout.
    client = memory_client()
    queue = client.queue("orders.fifo")
    started: list[str] = []

    async def handle(message: fanferro.Message[dict[str, str]]) -> None:
        started.append(message.body["n"])
        try:
            await asyncio.sleep(30)
        finally:
            await asyncio.sleep(0.6)

    handler = fanferro.aws_lambda.sqs_handler(
        client, handle, queue=queue, retry=fanferro.RetryPolicy(backoff=fanferro.Backoff.constant(0))
    )
    async with client:
        for n in ("1", "2", "3"):
            await queue.send({"n": n}, group_id="a")
        event = await fanferro.testing.receive_sqs_event(queue)
        response = await handler.handle(event, _Context(remaining=1.3))
        assert (len(response["batchItemFailures"]), started) == (3, ["1"])
        assert (await queue.approximate_count()).visible == 3


async def test_a_shorter_handler_timeout_still_ends_a_handler_first() -> None:
    client = memory_client()
    client.queue("orders")

    async def handle(body: dict[str, str]) -> None:
        await asyncio.sleep(30)

    failures: list[fanferro.Event] = []
    client.on("message.failed", failures.append)
    handler = fanferro.aws_lambda.sqs_handler(client, handle, handler_timeout=0.1)
    await handler.handle({"Records": [record("{}", message_id="1")]}, _Context(remaining=20))
    assert "exceeded 0.1 seconds" in str(failures[0].exception)
    await client.close()


@pytest.mark.parametrize("fails", [False, True])
async def test_a_record_cancelled_as_its_batch_ends_is_the_last_of_its_group_in_the_invocation(fails: bool) -> None:
    client = memory_client()
    queue = client.queue("orders.fifo")
    router = fanferro.Router()
    handled: list[str] = []

    @router.route(batch=fanferro.Batch(max_size=1))
    async def handle(messages: list[fanferro.Message[dict[str, str]]]) -> None:
        handled.extend(message.body["n"] for message in messages)
        for task in asyncio.all_tasks():
            if getattr(task.get_coro(), "__name__", "") == "_run_records":
                asyncio.get_running_loop().call_soon(task.cancel)
        if fails:
            raise ValueError("card declined")

    handler = fanferro.aws_lambda.sqs_handler(client, router, queue=queue, strict_ordering=False)
    async with client:
        for n in ("1", "2", "3"):
            await queue.send({"n": n}, group_id="a")
        event = await fanferro.testing.receive_sqs_event(queue)
        response = await handler.handle(event, _Context(remaining=30))
        assert (await queue.approximate_count()).visible == 2, "the others are handed back"
    assert handled == ["1"]
    assert [failure["itemIdentifier"] for failure in response["batchItemFailures"]] == [
        record["messageId"] for record in event["Records"][0 if fails else 1 :]
    ]


@pytest.mark.parametrize("batched", [False, True], ids=["single", "batch"])
async def test_a_handlers_own_timeout_error_is_not_the_deadlines(batched: bool) -> None:
    # Any TimeoutError was reported as the invocation's time running out, with 20 s of it left.
    client = memory_client()
    router = fanferro.Router()

    async def handle(message: fanferro.Message[dict[str, str]]) -> None:
        raise TimeoutError("the payment provider did not answer")

    async def handle_batch(messages: list[fanferro.Message[dict[str, str]]]) -> None:
        raise TimeoutError("the payment provider did not answer")

    if batched:
        router.route(batch=fanferro.Batch(max_size=1))(handle_batch)
    else:
        router.default(handle)
    failures: list[fanferro.Event] = []
    client.on("message.failed", failures.append)
    handler = fanferro.aws_lambda.sqs_handler(client, router, queue=client.queue("orders"), handler_timeout=10)
    await handler.handle({"Records": [record("{}", message_id="1")]}, _Context(remaining=20))
    assert type(failures[0].exception) is TimeoutError
    assert str(failures[0].exception) == "the payment provider did not answer"
    await client.close()


async def test_no_handler_starts_without_invocation_time_left() -> None:
    client = memory_client()
    queue = client.queue("orders")
    started: list[Any] = []

    async def handle(body: dict[str, str]) -> None:
        started.append(body)
        await asyncio.sleep(30)

    released: list[fanferro.Event] = []
    client.on("message.released", released.append)
    handler = fanferro.aws_lambda.sqs_handler(client, handle)
    async with client:
        await queue.send({"n": "1"})
        event = await fanferro.testing.receive_sqs_event(queue)
        # Less than the margin of 1 s is left.
        response = await handler.handle(event, _Context(remaining=0.5))
        assert len(response["batchItemFailures"]) == 1
        assert not started
        assert len(released) == 1
        assert (await queue.approximate_count()).visible == 1


def test_handler_defaults_match_the_documentation() -> None:
    async def handle(body: Any) -> None:
        pass

    handler = fanferro.aws_lambda.sqs_handler(memory_client(), handle)
    assert handler.timeout_margin == 1.0
    assert handler.report_batch_item_failures is True
    options = handler._options
    assert (options["concurrency"], options["strict_ordering"]) == (10, True)
    assert (options["auto_confirm_subscriptions"], options["delete_offloaded_payloads"]) == (False, False)


class _SilentFor:
    """An idempotency store that does not answer for the message ``key``, and claims any other."""

    def __init__(self, key: str) -> None:
        self.key = key

    async def claim(self, key: str, *, lock_ttl: float) -> str:
        if key == self.key:
            await asyncio.sleep(3600)
        return "acquired"

    async def complete(self, key: str, *, ttl: float) -> None: ...

    async def release(self, key: str) -> None: ...


@pytest.mark.parametrize("batched", [False, True], ids=["single", "batch"])
async def test_a_message_whose_store_is_silent_goes_back_for_longer_and_says_why(batched: bool) -> None:
    # One of a batch route was released, visible again at once: SQS dead-lettered it after five receives in a few
    # seconds, without a reason.
    client = memory_client()
    queue = client.queue("orders")
    router = fanferro.Router()
    handled: list[str] = []

    async def handle(message: fanferro.Message[dict[str, str]]) -> None:
        handled.append(message.body["n"])

    async def handle_batch(messages: list[fanferro.Message[dict[str, str]]]) -> None:
        handled.extend(message.body["n"] for message in messages)

    if batched:
        router.route(batch=fanferro.Batch(max_wait=60))(handle_batch)
    else:
        router.default(handle)
    store = fanferro.idempotency.idempotent(_SilentFor("1"), key=lambda message: message.json()["n"])
    handler = fanferro.aws_lambda.sqs_handler(client, router, queue=queue, middleware=[store])
    events: list[fanferro.Event] = []
    client.on(["message.retry_scheduled", "message.failed", "message.released"], events.append)
    async with client:
        await queue.send_batch([{"n": "1"}, {"n": "2"}])
        response = await handler.handle(await fanferro.testing.receive_sqs_event(queue), _Context(remaining=2))
        assert len(response["batchItemFailures"]) == 1
        assert handled == ["2"]
        assert sorted(event.kind for event in events) == ["message.failed", "message.retry_scheduled"]
        failed, scheduled = sorted(events, key=lambda event: event.kind)
        assert "invocation's time ran out" in str(failed.exception)
        assert scheduled.fields["delay_seconds"] == 10


@pytest.mark.parametrize("batched", [False, True], ids=["single", "batch"])
@pytest.mark.parametrize("call", ["complete", "release"])
@pytest.mark.parametrize(
    ("stores", "clean_up"), [(1, 0), (2, 0), (1, 0.6), (1, 0.93)], ids=["one", "two", "slow", "slower"]
)
async def test_a_silent_store_changes_nothing_of_what_became_of_a_record(
    monkeypatch: pytest.MonkeyPatch, call: str, batched: bool, stores: int, clean_up: float
) -> None:
    # The time of the invocation ends while it is asked: a record whose handler was done came back and ran again, and
    # one whose handler was cut off came back at once. So it was when a second store, or the handler's clean-up, took
    # of the little time there is after the deadline.
    async def invoke(grace: float, events: list[fanferro.Event]) -> Any:
        client = memory_client()
        queue = client.queue("orders")
        router = fanferro.Router()

        class Store(fanferro.idempotency.InMemoryIdempotencyStore):
            async def complete(self, key: str, *, ttl: float) -> None:
                await asyncio.sleep(3600)

            async def release(self, key: str) -> None:
                await asyncio.sleep(3600)

        async def handle(message: fanferro.Message[Any]) -> None:
            if call == "complete" and not clean_up:
                return
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                await asyncio.sleep(clean_up * grace)
                if call == "release":
                    raise

        async def handle_batch(messages: list[fanferro.Message[Any]]) -> None:
            await handle(messages[0])

        if batched:
            router.route(batch=fanferro.Batch())(handle_batch)
        else:
            router.default(handle)
        handler = fanferro.aws_lambda.sqs_handler(
            client,
            router,
            queue=queue,
            middleware=[
                fanferro.idempotency.idempotent(Store(), key=lambda message, n=n: f"{n}:{message.id}")
                for n in range(stores)
            ],
            retry=fanferro.RetryPolicy(backoff=fanferro.Backoff.constant(60)),
        )
        client.on(["message.retry_scheduled", "message.released", "message.processed", "consumer.error"], events.append)
        async with client:
            await queue.send({"n": "1"})
            return await handler.handle(await fanferro.testing.receive_sqs_event(queue), _Context(remaining=1.5))

    # On a busy machine the clean-up ends after the message was cut off, which is rightly reported as another error.
    response, events = await _on_a_fast_enough_machine(monkeypatch, invoke)
    # The store's error may be reported after what became of the record, which does not wait for the store any more.
    outcome, *errors = sorted(events, key=lambda event: event.kind == "consumer.error")
    assert ["did not answer" in str(error.exception) for error in errors] == [True] * stores
    if call == "complete":
        assert (outcome.kind, response["batchItemFailures"]) == ("message.processed", [])
    else:
        assert (outcome.kind, outcome.fields["delay_seconds"]) == ("message.retry_scheduled", 60)
        assert len(response["batchItemFailures"]) == 1


@pytest.mark.parametrize("call", ["complete", "release"])
async def test_a_store_that_answers_is_asked_also_after_a_clean_up_that_outlasts_the_invocation(call: str) -> None:
    # It had no time left, not even for a quick answer: the claim stayed, and the next delivery was postponed.
    client = memory_client()
    queue = client.queue("orders")
    asked: list[str] = []

    class Store(fanferro.idempotency.InMemoryIdempotencyStore):
        async def complete(self, key: str, *, ttl: float) -> None:
            await asyncio.sleep(0.01)
            asked.append("complete")

        async def release(self, key: str) -> None:
            await asyncio.sleep(0.01)
            asked.append("release")

    async def handle(message: fanferro.Message[Any]) -> None:
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.sleep(3600)  # until the task is cancelled, too
            if call == "release":
                raise

    middleware = [fanferro.idempotency.idempotent(Store())]
    handler = fanferro.aws_lambda.sqs_handler(client, handle, queue=queue, middleware=middleware)
    async with client:
        await queue.send({"n": "1"})
        response = await handler.handle(await fanferro.testing.receive_sqs_event(queue), _Context(remaining=1.3))
    assert (len(response["batchItemFailures"]), asked) == (int(call == "release"), [call])


@pytest.mark.parametrize("auto_ack", [True, False])
async def test_a_store_that_ignores_its_cancellation_does_not_hold_up_the_next_invocation(
    monkeypatch: pytest.MonkeyPatch, auto_ack: bool
) -> None:
    # The next invocation waited for the call that the one before had given up, up to all of its time.
    monkeypatch.setattr("fanferro.consumer._DEADLINE_GRACE", 1.0)
    client = memory_client()
    queue = client.queue("orders")
    let_go = asyncio.Event()

    class Store(fanferro.idempotency.InMemoryIdempotencyStore):
        async def release(self, key: str) -> None:
            while not let_go.is_set():
                with contextlib.suppress(asyncio.CancelledError):
                    await let_go.wait()
            await super().release(key)

    async def handle(message: fanferro.Message[Any]) -> None:
        if message.body["n"] == 2:
            await message.ack()
        elif auto_ack:
            try:
                await asyncio.sleep(3600)
            finally:  # which leaves the store little time: the message does not wait for its answer
                await asyncio.sleep(0.6)

    middleware = [fanferro.idempotency.idempotent(Store())]
    handler = fanferro.aws_lambda.sqs_handler(client, handle, queue=queue, middleware=middleware, auto_ack=auto_ack)
    async with client:
        await queue.send({"n": 1})
        async with asyncio.timeout(10):
            response = await handler.handle(await fanferro.testing.receive_sqs_event(queue), _Context(remaining=1.5))
        assert len(response["batchItemFailures"]) == 1
        await queue.send({"n": 2})
        try:
            async with asyncio.timeout(10):
                response = await handler.handle(await fanferro.testing.receive_sqs_event(queue), _Context(remaining=60))
        finally:
            let_go.set()
        assert response["batchItemFailures"] == []


async def test_an_invocation_waits_for_an_earlier_message_that_is_settled_as_it_begins() -> None:
    client = memory_client()
    queue = client.queue("orders")
    go_on, completed = asyncio.Event(), asyncio.Event()
    tasks: list[asyncio.Task[None]] = []

    class Store(fanferro.idempotency.InMemoryIdempotencyStore):
        async def complete(self, key: str, *, ttl: float) -> None:
            await asyncio.sleep(0.3)
            await super().complete(key, ttl=ttl)
            completed.set()

    async def handle(message: fanferro.Message[Any]) -> None:
        async def later() -> None:
            await go_on.wait()
            await message.ack()

        if message.body["n"] == 1:
            tasks.append(asyncio.create_task(later()))

    middleware = [fanferro.idempotency.idempotent(Store())]
    handler = fanferro.aws_lambda.sqs_handler(client, handle, queue=queue, middleware=middleware, auto_ack=False)
    async with client:
        for n in (1, 2):
            await queue.send({"n": n})
            event = await fanferro.testing.receive_sqs_event(queue)
            if n == 2:
                go_on.set()  # the task goes on once the invocation waits for something
            await handler.handle(event, _Context(remaining=60))
        assert completed.is_set()
        await asyncio.gather(*tasks)


async def _on_a_fast_enough_machine[T](
    monkeypatch: pytest.MonkeyPatch, invoke: Callable[[float, list[fanferro.Event]], Awaitable[T]]
) -> tuple[T, list[fanferro.Event]]:
    """What ``invoke`` returns, and its events, once no pauses kept its handler from starting or ending in time.

    It gets the seconds of grace after an invocation's deadline: longer ones after each try that pauses of the event
    loop spoiled, which add up. A message that was cut off without any is the test's to judge.
    """
    paused = 0.0

    async def watch() -> None:
        nonlocal paused
        while True:
            before = time.monotonic()
            await asyncio.sleep(0.005)
            late = time.monotonic() - before - 0.005
            paused += late if late > 0.002 else 0.0  # less is what a timer always takes

    for grace in (1.0, 3.0, 10.0):
        monkeypatch.setattr("fanferro.consumer._DEADLINE_GRACE", grace)
        events: list[fanferro.Event] = []
        paused = 0.0
        watching = asyncio.create_task(watch())
        try:
            async with asyncio.timeout(3 * grace + 5):
                result = await invoke(grace, events)
        finally:
            watching.cancel()
        released = any(event.kind == "message.released" for event in events)  # before its handler started
        cut_off = released or any("unfinished message tasks" in event.message for event in events)
        if not cut_off or paused < 0.02 * grace:
            return result, events
    raise AssertionError(f"pauses of the event loop ({paused:.1f} s in all) cut the message off each time")


@pytest.mark.parametrize("batched", [False, True], ids=["single", "batch"])
@pytest.mark.parametrize("answers", [True, False], ids=["answers", "silent"])
@pytest.mark.parametrize("call", ["complete", "release"])
async def test_a_store_has_time_after_a_clean_up_that_ends_just_before_the_message_is_cut_off(
    monkeypatch: pytest.MonkeyPatch, call: str, answers: bool, batched: bool
) -> None:
    # It had half of what was left: the claim stayed until its lock_ttl, and postponed the next delivery.
    async def invoke(grace: float, events: list[fanferro.Event]) -> tuple[list[str], Any]:
        client = memory_client()
        queue = client.queue("orders")
        router = fanferro.Router()
        asked: list[str] = []

        async def answer(name: str) -> None:
            await asyncio.sleep(0.15 * grace if answers else 3600)  # more than half of what is left
            asked.append(name)

        class Store(fanferro.idempotency.InMemoryIdempotencyStore):
            async def complete(self, key: str, *, ttl: float) -> None:
                await answer("complete")

            async def release(self, key: str) -> None:
                await answer("release")

        async def handle(message: fanferro.Message[Any]) -> None:
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                await asyncio.sleep(0.8 * grace)
                if call == "release":
                    raise

        async def handle_batch(messages: list[fanferro.Message[Any]]) -> None:
            await handle(messages[0])

        if batched:
            router.route(batch=fanferro.Batch())(handle_batch)
        else:
            router.default(handle)
        middleware = [fanferro.idempotency.idempotent(Store())]
        retry = fanferro.RetryPolicy(backoff=fanferro.Backoff.constant(60))
        handler = fanferro.aws_lambda.sqs_handler(client, router, queue=queue, middleware=middleware, retry=retry)
        client.on(["message.retry_scheduled", "message.released", "message.processed", "consumer.error"], events.append)
        async with client:
            await queue.send({"n": "1"})
            event = await fanferro.testing.receive_sqs_event(queue)
            return asked, await handler.handle(event, _Context(remaining=1 + 0.3 * grace))

    (asked, response), events = await _on_a_fast_enough_machine(monkeypatch, invoke)
    assert asked == ([call] if answers else [])
    outcome, *errors = sorted(events, key=lambda event: event.kind == "consumer.error")
    assert ["did not answer" in str(error.exception) for error in errors] == ([] if answers else [True])
    if call == "complete":
        assert (outcome.kind, response["batchItemFailures"]) == ("message.processed", [])
    else:
        assert (outcome.kind, outcome.fields["delay_seconds"]) == ("message.retry_scheduled", 60)
        assert len(response["batchItemFailures"]) == 1


async def test_a_store_has_time_for_a_record_left_unsettled_just_before_the_cut_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # With auto_ack=False the claim is released at the end of the invocation, with half of what was left.
    async def invoke(grace: float, events: list[fanferro.Event]) -> tuple[list[str], Any]:
        client = memory_client()
        queue = client.queue("orders")
        released: list[str] = []

        class Store(fanferro.idempotency.InMemoryIdempotencyStore):
            async def release(self, key: str) -> None:
                await asyncio.sleep(0.15 * grace)
                released.append(key)

        async def handle(message: fanferro.Message[Any]) -> None:
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.sleep(3600)
            await asyncio.sleep(0.8 * grace)

        middleware = [fanferro.idempotency.idempotent(Store())]
        handler = fanferro.aws_lambda.sqs_handler(client, handle, queue=queue, middleware=middleware, auto_ack=False)
        client.on(["message.released", "consumer.error"], events.append)
        async with client:
            await queue.send({"n": "1"})
            event = await fanferro.testing.receive_sqs_event(queue)
            return released, await handler.handle(event, _Context(remaining=1 + 0.3 * grace))

    (released, response), _events = await _on_a_fast_enough_machine(monkeypatch, invoke)
    assert (len(released), len(response["batchItemFailures"])) == (1, 1)


@pytest.mark.parametrize("batched", [False, True], ids=["single", "batch"])
async def test_records_that_need_nothing_fetched_are_handled_in_the_order_of_the_event(
    monkeypatch: pytest.MonkeyPatch, batched: bool
) -> None:
    monkeypatch.setattr("fanferro.consumer._DECODED_TOGETHER", 10)  # a busy machine may take longer
    client = memory_client()
    client.queue("orders")
    router = fanferro.Router()
    handled: list[list[int]] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        handled[-1].append(message.body["n"])

    async def handle_batch(messages: list[fanferro.Message[Any]]) -> None:
        assert len(messages) == 10
        handled[-1].extend(message.body["n"] for message in messages)

    if batched:
        router.route(batch=fanferro.Batch(max_wait=0))(handle_batch)
    else:
        router.default(handle)
    handler = fanferro.aws_lambda.sqs_handler(client, router, concurrency=1)
    records = [record(json.dumps({"n": n}), message_id=str(n)) for n in range(10)]
    for _ in range(20):
        handled.append([])
        await handler.handle({"Records": records}, _Context(remaining=30))
    assert handled == [list(range(10))] * 20
    await client.close()


async def test_a_batch_waits_for_records_whose_middleware_takes_longer() -> None:
    client = memory_client()
    queue = client.queue("orders")
    router = fanferro.Router()
    batches: list[list[int]] = []

    @router.route(batch=fanferro.Batch(max_wait=60))
    async def handle(messages: list[fanferro.Message[dict[str, int]]]) -> None:
        batches.append(sorted(message.body["n"] for message in messages))

    async def slow(message: fanferro.Message[Any], call_next: Any) -> None:
        await asyncio.sleep(0.2 * message.json()["n"])
        await call_next(message)

    handler = fanferro.aws_lambda.sqs_handler(client, router, queue=queue, middleware=[slow])
    async with client:
        await queue.send_batch([{"n": 0}, {"n": 1}])
        await handler.handle(await fanferro.testing.receive_sqs_event(queue), _Context(remaining=30))
    assert batches == [[0, 1]]


async def test_records_of_a_fair_queue_with_one_group_do_not_wait_for_each_other() -> None:
    # A standard queue takes group ids too: they say whose messages they are, not in which order to handle them.
    client = memory_client()
    queue = client.queue("orders")
    second = asyncio.Event()

    async def handle(message: fanferro.Message[dict[str, int]]) -> None:
        if message.body["n"] == 1:
            second.set()
            return
        async with asyncio.timeout(5):
            await second.wait()
        raise ValueError("card declined")

    handler = fanferro.aws_lambda.sqs_handler(client, handle, queue=queue)
    async with client:
        for n in range(2):
            await queue.send({"n": n}, group_id="tenant")
        event = await fanferro.testing.receive_sqs_event(queue)
        response = await handler.handle(event, _Context(remaining=30))
    failed = [record["messageId"] for record in event["Records"] if json.loads(record["body"])["n"] == 0]
    assert [failure["itemIdentifier"] for failure in response["batchItemFailures"]] == failed


async def test_receives_behind_a_failing_record_of_a_group_stay_no_attempts_once_the_record_fails_itself() -> None:
    client = memory_client()
    queue = client.queue("orders.fifo")
    attempts: list[tuple[str, int]] = []

    async def handle(message: fanferro.Message[dict[str, str]]) -> None:
        attempts.append((message.body["n"], message.attempt))
        if message.attempt < 3:
            raise ValueError("card declined")

    retry = fanferro.RetryPolicy(max_attempts=3, backoff=fanferro.Backoff.constant(0))
    handler = fanferro.aws_lambda.sqs_handler(client, handle, queue=queue, retry=retry)
    async with client:
        for n in ("1", "2"):
            await queue.send({"n": n}, group_id="a")
        for _ in range(6):
            await fanferro.testing.invoke_sqs_handler(handler, queue)
        assert (await queue.approximate_count()).total == 0
    assert attempts == [(n, attempt) for n in ("1", "2") for attempt in (1, 2, 3)]
