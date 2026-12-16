"""How a consumer processes what it receives: when receive failures stop it, how bodies decode."""

from __future__ import annotations

from typing import Any

import fanferro
from fanferro.testing import memory_client, peek, wait_for


class _ReportedHealth:
    """Delegates to an engine but reports the given receive health."""

    def __init__(self, engine: Any, failures: int, error: object) -> None:
        self._engine = engine
        self._health = {"consecutive_failures": failures, "last_error": error}

    def receive_health(self) -> dict[str, Any]:
        return {**self._engine.receive_health(), **self._health}

    def __getattr__(self, attribute: str) -> Any:
        return getattr(self._engine, attribute)


class _UnexplainedError(Exception):
    """An error that says nothing about retrying."""


def _plain(number: int, body: str) -> dict[str, Any]:
    """A record of a plain SQS message (no attributes), as Lambda hands it to a function."""
    return {
        "messageId": f"plain-{number}",
        "receiptHandle": f"AQEBplain{number}==",
        "body": body,
        "attributes": {"ApproximateReceiveCount": "1", "SentTimestamp": "1793500000000"},
        "messageAttributes": {},
        "eventSource": "aws:sqs",
        "eventSourceARN": "arn:aws:sqs:us-east-1:000000000000:orders",
    }


async def ignore(message: fanferro.Message[Any]) -> None: ...


async def test_a_consumer_stops_after_max_receive_failures_that_are_not_retryable() -> None:
    client = memory_client()
    errors: list[fanferro.Event] = []
    client.on("consumer.error", errors.append)
    consumer = client.consumer(client.queue("gone"), ignore, wait_time=1, max_receive_failures=3)
    gone = fanferro.ResourceNotFoundError("sqs:ReceiveMessage failed (queue does not exist)")
    gone.retryable = False  # type: ignore[misc]
    async with client:
        await consumer.start()
        engine = consumer._engine
        # Fewer failures than the limit, no error, or one that does not say it is not retryable.
        for failures, error in ((2, gone), (5, None), (5, _UnexplainedError("receive failed"))):
            assert not consumer._stop_after_receive_failures(_ReportedHealth(engine, failures, error))
        assert consumer.state == "running"
        assert errors == []
        assert consumer._stop_after_receive_failures(_ReportedHealth(engine, 3, gone))
        await wait_for(lambda: consumer.state == "stopped")
    [error] = errors
    assert error.fields["consecutive_failures"] == 3
    assert error.exception is gone


async def test_bodies_without_a_content_type_that_start_like_json_are_decoded_as_json() -> None:
    # Plain SQS messages of other producers carry no content type: a body that starts like a JSON
    # object or array is JSON, anything else stays bytes.
    client = memory_client()
    client.queue("orders")
    bodies: dict[str, object] = {}

    async def record(message: fanferro.Message[Any]) -> None:
        bodies[str(message.sqs_message_id)] = message.body

    records = [_plain(n, body) for n, body in enumerate(['{"id": 1}', "[1, 2]", "plain text"])]
    response = await fanferro.aws_lambda.sqs_handler(client, record).handle({"Records": records})
    assert response == {"batchItemFailures": []}
    assert bodies == {"plain-0": {"id": 1}, "plain-1": [1, 2], "plain-2": b"plain text"}
    await client.close()


async def test_undecodable_messages_are_counted_and_dead_lettered_with_their_attempt() -> None:
    # A raw message reaching a consumer of CloudEvents only cannot be decoded; an envelope error
    # is not retryable, so it is dead-lettered at once, with its receive count as the attempt.
    client = memory_client()
    client.queue("orders", dead_letter=fanferro.DeadLetterQueue("orders-dlq"))
    failures: list[fanferro.Event] = []
    client.on("message.decode_failed", failures.append)

    async def never(message: fanferro.Message[Any]) -> None:
        raise AssertionError("must not be called")

    handler = fanferro.aws_lambda.sqs_handler(client, never, envelopes=[fanferro.envelopes.CloudEvents()])
    record = _plain(0, '{"id": 1}') | {"attributes": {"ApproximateReceiveCount": "3", "SentTimestamp": "1793500000000"}}
    response = await handler.handle({"Records": [record]})
    assert response == {"batchItemFailures": []}
    [failure] = failures
    assert failure.fields["retryable"] is False
    [consumer] = handler.consumers.values()
    assert consumer.stats().decode_failures == 1
    [dead] = await peek(client.queue("orders-dlq"))
    info = dead.dead_letter_info
    assert info is not None
    assert (info.reason, info.attempt, info.receive_count) == ("decode failed", 3, 3)
    await client.close()
