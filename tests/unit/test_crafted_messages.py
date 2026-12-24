"""Messages crafted by whoever can send to a queue: what fanferro's Python side makes of them."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import datetime
from typing import Any

import pytest

import fanferro
from fanferro.codecs import CodecRegistry
from fanferro.idempotency import InMemoryIdempotencyStore, idempotent
from fanferro.messages import DeadLetterInfo
from fanferro.testing import build_message, memory_client

DEEP = b"[" * 100_000 + b"]" * 100_000


@dataclasses.dataclass
class Item:
    payload: Any = None
    span: datetime.timedelta | None = None
    ratio: float | None = None
    blob: bytes | None = None


@pytest.mark.parametrize(
    ("data", "target"),
    [
        (DEEP, list[Any]),
        (DEEP, Item),
        (DEEP, fanferro.aws.S3Event),
        (b'{"span": 1e400}', Item),
        (b'{"span": "1e400"}', Item),
        (b'{"span": 1' + b"0" * 400 + b"}", Item),
        (b'{"ratio": 1' + b"0" * 400 + b"}", Item),
        (b'{"Threshold": 1' + b"0" * 400 + b"}", fanferro.aws.CloudWatchAlarmTrigger),
        (b'{"blob": [256]}', Item),
        (b'{"blob": [-1]}', Item),
        (b'{"blob": ["x"]}', Item),
        (b'{"key": "k", "size": "' + b"9" * 5000 + b'"}', fanferro.aws.S3Object),
    ],
)
def test_codecs_raise_decode_errors_for_anything_a_body_holds(data: bytes, target: Any) -> None:
    # RecursionError, OverflowError, ValueError and TypeError escaped some codecs: the consumer
    # treated them as decode failures anyway, but a union of the dataclass codec stopped at them,
    # and code that catches DecodeError (message.json(), matchers) did not.
    with pytest.raises(fanferro.DecodeError):
        CodecRegistry().decode(data, target, "application/json")


def test_deep_bodies_decode_or_raise_decode_errors() -> None:
    # Python before 3.14 stops at RecursionError parsing JSON this deep; 3.14 checks the C stack
    # instead and parses it. Either way, nothing but DecodeError may escape.
    message = build_message(DEEP, content_type="application/json")
    for decode in (lambda: CodecRegistry().decode(DEEP, Any, "application/json"), message.json):
        with contextlib.suppress(fanferro.DecodeError):
            decode()
    assert fanferro.matchers.body("a").exists()(message) is False


def test_decoders_cached_by_content_type_are_bounded() -> None:
    # Content types are the sender's to choose, and every distinct one was cached for good.
    registry = CodecRegistry()
    for index in range(5000):
        registry.decode(b"x", bytes, f"application/x-{index}-{'y' * 1000}")
    assert len(registry._decoders) <= 1024


def test_dead_letter_info_of_any_document_is_parsed_or_none() -> None:
    assert DeadLetterInfo.from_json('{"reason": "x", "attempt": Infinity}') is not None
    assert DeadLetterInfo.from_json('{"reason": "x", "attempt": Infinity}').attempt is None  # type: ignore[union-attr]
    assert DeadLetterInfo.from_json("[" * 100_000) is None


def test_negative_attempt_attributes_do_not_reset_the_attempts() -> None:
    # fanferro.attempt is the sender's to set: a negative count kept a failing message at attempt 1,
    # so fanferro never dead-lettered it.
    message = build_message({}, attributes={"fanferro.attempt": -1_000_000}, receive_count=3)
    assert message.attempt == 3


async def test_idempotency_keys_are_bounded() -> None:
    # The default key holds the message id, which is the sender's to choose (and as long as the
    # message allows): the in-memory store counted keys, not their size.
    store = InMemoryIdempotencyStore()

    async def handler(message: fanferro.Message[object]) -> None:
        pass

    await idempotent(store)(build_message({}, id="x" * 100_000), handler)
    [key] = list(store._completed)
    assert len(key) <= 256
    await idempotent(store)(build_message({}, id="short"), handler)
    assert ":short" in "".join(store._completed)


HUGE_ATTEMPTS = ["9" * 4300, str(2**64)]


async def _fail_once(attempt: str, **options: Any) -> tuple[int, list[fanferro.PeekedMessage], list[str]]:
    """How often the handler ran for a message with ``attempt``, what was dead-lettered, and the consumer's errors."""
    client = memory_client()
    queue = client.queue("work", dead_letter=fanferro.DeadLetterQueue("dead"))
    assert queue.dead_letter_queue is not None
    calls = 0
    errors: list[str] = []
    client.events.subscribe("consumer.error", lambda event: errors.append(event.message))

    async def fail(message: fanferro.Message[Any]) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ValueError("fails once")

    async with client:
        await queue.send("x", envelope=_AsWritten({"fanferro.attempt": attempt}))
        consumer = client.consumer(queue, fail, wait_time=1, **options)
        async with asyncio.timeout(5):
            await consumer.run_until_idle(pending=True)
        return calls, await queue.dead_letter_queue.peek(), errors


@pytest.mark.parametrize("attempt", HUGE_ATTEMPTS)
async def test_messages_with_huge_attempts_are_dead_lettered_with_their_reason(attempt: str) -> None:
    # fanferro.attempt is the sender's to set. One more than 4,300 nines has more digits than Python writes: the
    # consumer could not dead-letter the message, which came back at once until SQS moved it, without a reason.
    calls, [dead], errors = await _fail_once(attempt)
    assert (calls, errors) == (0, [])
    assert dead.receive_count <= 2  # the consumer's and the peek
    assert dead.dead_letter_info is not None
    assert dead.dead_letter_info.reason == "maximum attempts exceeded"


@pytest.mark.parametrize("attempt", HUGE_ATTEMPTS)
async def test_messages_with_huge_attempts_are_requeued(attempt: str) -> None:
    # The copy's count did not fit the 32 bits it is passed in: every settlement failed.
    retry = fanferro.RetryPolicy(max_attempts=None, strategy="requeue", backoff=fanferro.Backoff.constant(0))
    calls, dead, errors = await _fail_once(attempt, retry=retry)
    assert (calls, dead, errors) == (2, [], [])


@pytest.mark.parametrize(("attempt", "counted"), [("9" * 4300, 1_000_000_000), ("-" + "9" * 4300, 0), ("x", 0)])
async def test_peeked_messages_count_attempts_as_consumers_do(attempt: str, counted: int) -> None:
    client = memory_client()
    queue = client.queue("work")
    async with client:
        await queue.send("x", envelope=_AsWritten({"fanferro.attempt": attempt}))
        [peeked] = await queue.peek()
        assert peeked.requeued_attempts == counted


class _AsWritten:
    """Puts attributes on the wire that ``send()`` refuses, as a producer without fanferro can."""

    name = "as-written"

    def __init__(self, attributes: dict[str, str]) -> None:
        self.attributes = attributes

    def wrap(self, payload: fanferro.envelopes.Payload) -> fanferro.envelopes.WireMessage:
        attributes = {name: fanferro.AttributeValue.string(value) for name, value in self.attributes.items()}
        return fanferro.envelopes.WireMessage(payload.data, attributes)

    def unwrap(self, wire: fanferro.envelopes.WireMessage) -> None:
        return None


class _Panic(BaseException):
    """Stands in for PyO3's PanicException, which is no Exception either."""


class _Panicking:
    name = "panicking"

    def wrap(self, payload: fanferro.Payload) -> fanferro.WireMessage:
        return fanferro.WireMessage(payload.data, {})

    def unwrap(self, wire: fanferro.WireMessage) -> fanferro.Payload | None:
        if wire.body == b"panic":
            raise _Panic("a fault in decoding")
        return fanferro.Payload(wire.body)


async def test_messages_whose_decoding_panics_are_dead_lettered() -> None:
    # Their task ended without a word, and they came back at once: 400 times a second, until SQS moved them.
    client = memory_client(envelope=_Panicking(), accept_envelopes=[_Panicking()])
    queue = client.queue("work", dead_letter=fanferro.DeadLetterQueue("dead"))
    assert queue.dead_letter_queue is not None
    handled = []

    async def handle(message: fanferro.Message[bytes]) -> None:
        handled.append(message.data)

    async with client:
        for body in (b"one", b"panic", b"two"):
            await queue.send(body)
        consumer = client.consumer(queue, handle, wait_time=1)
        async with asyncio.timeout(5):
            await consumer.run_until_idle(pending=True)
        [dead] = await queue.dead_letter_queue.peek()
    assert sorted(handled) == [b"one", b"two"]
    assert consumer.stats().decode_failures == 1
    assert dead.dead_letter_info is not None
    assert dead.dead_letter_info.error_message == "a fault in decoding"
