"""fanferro.aws_lambda: the queue a record's ARN resolves to, and what an invocation leaves running."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import fanferro
from fanferro.testing import memory_client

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
