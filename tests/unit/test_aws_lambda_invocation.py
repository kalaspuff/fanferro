"""fanferro.aws_lambda: the queue a record's ARN resolves to, and what an invocation leaves running."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from typing import Any

import pytest

import fanferro
from fanferro.testing import memory_client, wait_for

ACCOUNT = "111122223333"
ARN = f"arn:aws:sqs:us-east-1:{ACCOUNT}:shared-orders"


def _record(message_id: str, arn: str = ARN) -> dict[str, Any]:
    """An SQS event record of the queue ``arn`` (receipt handle fake)."""
    return {
        "messageId": message_id,
        "receiptHandle": f"AQEB{message_id}==",
        "body": json.dumps({"order_id": 1}),
        "attributes": {"ApproximateReceiveCount": "1", "SentTimestamp": "1793500000000"},
        "messageAttributes": {},
        "md5OfBody": "ignored",
        "eventSource": "aws:sqs",
        "eventSourceARN": arn,
        "awsRegion": "us-east-1",
    }


async def test_an_undeclared_queue_is_resolved_by_its_arn_without_the_prefix() -> None:
    # The queue is named in the ARN as it is in AWS: the client's queue_prefix must not be prepended
    # to it, and it is looked up in the account the ARN names (the broker answers only for its own).
    broker = fanferro.MemoryBroker(account_id=ACCOUNT)
    owner = memory_client(broker=broker)
    owner.queue("shared-orders")
    client = memory_client(broker=broker, queue_prefix="dev-", provisioning=fanferro.Provisioning.existing())
    bodies: list[Any] = []

    async def handle(body: Any) -> None:
        bodies.append(body)

    async with owner:
        handler = fanferro.aws_lambda.sqs_handler(client, handle)
        assert await handler.handle({"Records": [_record("m-1")]}) == {"batchItemFailures": []}
        assert bodies == [{"order_id": 1}]
        queue = handler.consumers[ARN].queue
        assert (queue.name, queue.owner_account_id) == ("shared-orders", ACCOUNT)
        await client.close()


def test_an_invocation_returns_with_no_task_left_running_on_its_loop() -> None:
    # Lambda freezes the environment as soon as the function returns: the event pump must have
    # dispatched its events and ended by then, not wait on the frozen loop for the next invocation.
    client = memory_client()
    client.queue("orders")

    async def handle(body: Any) -> None:
        pass

    handler = fanferro.aws_lambda.sqs_handler(client, handle)
    arn = "arn:aws:sqs:us-east-1:000000000000:orders"
    for n in range(3):
        assert handler({"Records": [_record(f"m-{n}", arn)]}, None) == {"batchItemFailures": []}
        loop = handler._loop
        assert loop is not None
        assert [task.get_name() for task in asyncio.all_tasks(loop)] == []
    loop.run_until_complete(client.close())
    loop.close()


@pytest.mark.parametrize("entered", [False, True], ids=["handler alone", "entered client"])
async def test_an_invocation_returns_once_its_events_were_dispatched(entered: bool) -> None:
    # Lambda freezes the environment then, so later events are logged with the next invocation, or
    # never. While `async with client` kept the event pump running too, nobody waited for it; and of a
    # large batch, whose last events come at once, only the first 1024 left in the buffer were taken.
    client = memory_client()
    queue = client.queue("orders")
    acked: list[object] = []
    client.on("message.acked", lambda event: acked.append(event.fields["sqs_message_id"]))

    async def handle(_body: Any) -> None:
        pass

    handler = fanferro.aws_lambda.sqs_handler(client, handle, queue=queue)
    arn = "arn:aws:sqs:us-east-1:000000000000:orders"
    async with client if entered else contextlib.nullcontext():
        for size in (1, 5000, 1):
            records = [_record(f"m-{n}", arn) for n in range(size)]
            acked.clear()
            assert await handler.handle({"Records": records}) == {"batchItemFailures": []}
            assert len(acked) == size
    await client.close()


async def test_a_cancelled_invocation_leaves_the_events_of_the_client_running() -> None:
    client = memory_client()
    queue = client.queue("orders")
    never = asyncio.Event()

    async def handle(_body: Any) -> None:
        await never.wait()

    handler = fanferro.aws_lambda.sqs_handler(client, handle, queue=queue)
    async with client:
        for steps in range(12):
            invocation = asyncio.ensure_future(
                handler.handle({"Records": [_record("m", "arn:aws:sqs:us-east-1:000000000000:orders")]})
            )
            await asyncio.sleep(0.01)
            invocation.cancel()
            for _ in range(steps):
                await asyncio.sleep(0)
            invocation.cancel()  # while it waits for the last events
            with contextlib.suppress(asyncio.CancelledError):
                await invocation
            pump = client._pump_task
            assert pump is not None
            assert not pump.done()


async def test_an_invocation_logs_events_whose_log_level_was_lowered_since(caplog: pytest.LogCaptureFixture) -> None:
    # Each invocation starts a new event pump, whose timer for looking at the log levels never ran out.
    client = memory_client()
    queue = client.queue("orders")

    async def handle(_body: Any) -> None:
        pass

    handler = fanferro.aws_lambda.sqs_handler(client, handle, queue=queue)
    records = [_record("m", "arn:aws:sqs:us-east-1:000000000000:orders")]
    async with client:
        with caplog.at_level(logging.INFO, "fanferro"):
            await handler.handle({"Records": records})
            assert "message acked" not in caplog.text
        with caplog.at_level(logging.DEBUG, "fanferro"):
            await handler.handle({"Records": records})
            assert "message acked" in caplog.text


async def test_the_smallest_event_buffer_still_delivers_an_event() -> None:
    client = memory_client(event_buffer=0)  # the core buffers one all the same
    created: list[fanferro.Event] = []
    client.on("resource.created", created.append)
    await client.queue("orders").resolve()
    assert [event.kind for event in created] == ["resource.created"]
    await client.close()


class _Context:
    def __init__(self, remaining: float) -> None:
        self.remaining = remaining

    def get_remaining_time_in_millis(self) -> int:
        return int(self.remaining * 1000)


async def test_a_batch_handler_that_ends_late_does_not_slow_the_batches_after_it() -> None:
    # Its slot counted as free before it was: from then on every batch waited for its max_wait.
    client = memory_client()
    client.queue("orders")
    handled: list[int] = []

    async def handle(messages: list[fanferro.Message[Any]]) -> None:
        handled.append(len(messages))
        if len(handled) == 1:
            try:
                await asyncio.sleep(30)
            finally:
                await asyncio.sleep(0.6)  # past the grace: it closes a connection

    router = fanferro.Router()
    router.route(batch=fanferro.Batch(max_wait=60))(handle)
    handler = fanferro.aws_lambda.sqs_handler(client, router, timeout_margin=0)
    arn = "arn:aws:sqs:us-east-1:000000000000:orders"
    response = await handler.handle({"Records": [_record("m-1", arn)]}, _Context(0.3))
    assert len(response["batchItemFailures"]) == 1
    consumer = handler.consumers[arn]
    await wait_for(lambda: not consumer._tasks)
    assert (consumer._active, consumer._waiting, consumer._blocked, consumer._group_waits) == (0, 0, 0, 0)
    async with asyncio.timeout(5):
        response = await handler.handle({"Records": [_record("m-2", arn), _record("m-3", arn)]}, _Context(30))
    assert (response["batchItemFailures"], handled) == ([], [1, 2])
    await client.close()


async def test_an_eager_task_factory_does_not_split_the_batches_of_an_invocation() -> None:
    # Each record was a batch of its own: none of those behind it seemed to be on its way.
    client = memory_client()
    client.queue("orders")
    router = fanferro.Router()
    handled: list[int] = []

    @router.route(batch=fanferro.Batch(max_wait=60))
    async def handle(messages: list[fanferro.Message[Any]]) -> None:
        handled.append(len(messages))

    handler = fanferro.aws_lambda.sqs_handler(client, router)
    arn = "arn:aws:sqs:us-east-1:000000000000:orders"
    records = [_record(f"m-{n}", arn) for n in range(5)]
    loop = asyncio.get_running_loop()
    loop.set_task_factory(asyncio.eager_task_factory)
    try:
        async with asyncio.timeout(10):
            assert await handler.handle({"Records": records}, _Context(30)) == {"batchItemFailures": []}
    finally:
        loop.set_task_factory(None)
    assert handled == [5]
    await client.close()


async def test_a_batch_that_waits_for_a_slot_is_not_handled_after_its_invocation() -> None:
    # Its messages were reported as failed, and it ran in the next invocation, once the slot came free.
    client = memory_client()
    client.queue("orders")
    handled: list[str] = []
    router = fanferro.Router()

    @router.route(batch=fanferro.Batch(max_wait=0), when=lambda message: message.json()["order_id"] == 1)
    async def slow(messages: list[fanferro.Message[Any]]) -> None:
        handled.append("slow")
        try:
            await asyncio.sleep(30)
        finally:
            await asyncio.sleep(0.6)

    @router.route(batch=fanferro.Batch(max_wait=0), when=lambda message: message.json()["order_id"] == 2)
    async def waits(messages: list[fanferro.Message[Any]]) -> None:
        handled.append("waits")

    @router.default
    async def next_one(message: fanferro.Message[Any]) -> None:
        handled.append("next")
        await asyncio.sleep(1)

    handler = fanferro.aws_lambda.sqs_handler(client, router, timeout_margin=0, concurrency=1)
    arn = "arn:aws:sqs:us-east-1:000000000000:orders"
    second, third = ({**_record(f"m-{n}", arn), "body": json.dumps({"order_id": n})} for n in (2, 3))
    response = await handler.handle({"Records": [_record("m-1", arn), second]}, _Context(0.3))
    assert len(response["batchItemFailures"]) == 2
    assert await handler.handle({"Records": [third]}, _Context(30)) == {"batchItemFailures": []}
    assert handled == ["slow", "next"]
    await client.close()


@pytest.mark.parametrize("time_left", [30, 0.5])
async def test_a_batch_handler_that_still_ends_does_not_hold_up_the_next_invocation(time_left: float) -> None:
    # Lambda freezes the function between invocations, so what is slow to end does so during the next one. That one
    # waited for it, its batches too, and cancelled its clean-up when its own time was over.
    client = memory_client()
    client.queue("orders")
    handled: list[int] = []

    async def handle(messages: list[fanferro.Message[Any]]) -> None:
        handled.append(len(messages))
        if len(handled) == 1:
            try:
                await asyncio.sleep(30)
            finally:
                await asyncio.sleep(3)

    router = fanferro.Router()
    router.route(batch=fanferro.Batch(max_wait=60))(handle)
    handler = fanferro.aws_lambda.sqs_handler(client, router, timeout_margin=0)
    arn = "arn:aws:sqs:us-east-1:000000000000:orders"
    await handler.handle({"Records": [_record("m-1", arn)]}, _Context(0.3))
    consumer = handler.consumers[arn]
    async with asyncio.timeout(2):
        response = await handler.handle({"Records": [_record("m-2", arn), _record("m-3", arn)]}, _Context(time_left))
    assert (response["batchItemFailures"], handled) == ([], [1, 2])
    assert len(consumer._tasks) == 1  # the first one is still at it
    await wait_for(lambda: not consumer._tasks)
    assert (consumer._active, consumer._waiting, consumer._blocked, consumer._group_waits) == (0, 0, 0, 0)
    await client.close()


async def test_a_handler_that_ignores_its_cancellation_does_not_hold_the_invocation() -> None:
    # The invocation waited for it until its own time limit, and what it had handled came again.
    client = memory_client()
    client.queue("orders")
    ends = asyncio.Event()

    async def handle(message: fanferro.Message[Any]) -> None:
        while message.sqs_message_id == "m-1" and not ends.is_set():
            with contextlib.suppress(asyncio.CancelledError):
                await ends.wait()

    handler = fanferro.aws_lambda.sqs_handler(client, handle)
    arn = "arn:aws:sqs:us-east-1:000000000000:orders"
    async with asyncio.timeout(10):
        response = await handler.handle({"Records": [_record(f"m-{n}", arn) for n in (1, 2)]}, _Context(1.3))
        assert response == {"batchItemFailures": [{"itemIdentifier": "m-1"}]}
        assert await handler.handle({"Records": [_record("m-3", arn)]}, _Context(30)) == {"batchItemFailures": []}
    consumer = handler.consumers[arn]
    ends.set()
    await wait_for(lambda: not consumer._left_running)
    assert (consumer._active, consumer._waiting, consumer._blocked, consumer._group_waits) == (0, 0, 0, 0)
    await client.close()


async def test_a_handler_that_outlives_its_consumers_stop_is_not_counted_after_a_restart() -> None:
    # Its end counted for the message handled then: the consumer seemed idle.
    client = memory_client()
    queue = client.queue("orders")
    first, release_second = asyncio.Event(), asyncio.Event()
    started: list[int] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        started.append(len(started))
        if len(started) > 1:
            await release_second.wait()
            return
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            await first.wait()

    shutdown = fanferro.ShutdownPolicy(drain_timeout=0.1, cancel_timeout=0.1)
    async with client:
        consumer = client.consumer(queue, handle, wait_time=1, shutdown=shutdown)
        await consumer.start()
        await queue.send({"n": 1})
        await wait_for(lambda: len(started) == 1)
        await consumer.stop()
        old = set(consumer._tasks)
        assert len(old) == 1
        await consumer.start()  # the message was released: it comes again
        await wait_for(lambda: len(started) == 2)
        first.set()
        await asyncio.wait(old)
        assert consumer.stats().active == 1
        release_second.set()
        await wait_for(lambda: consumer.stats().active == 0)
