"""Messages crafted by whoever can send to a queue: what fanferro's Python side makes of them."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import datetime
import gc
import json
import logging
import time
import weakref
from typing import Annotated, Any, ClassVar

import pydantic
import pydantic.dataclasses
import pytest

import fanferro
from fanferro.codecs import CodecRegistry
from fanferro.codecs._base import iso_duration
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


type Positive = Annotated[int, pydantic.Field(gt=0)]


class Line(pydantic.BaseModel):
    quantity: int


class Basket(pydantic.BaseModel):
    lines: list[Line] = []
    counts: dict[str, list[Positive]] = {}


@pydantic.dataclasses.dataclass
class Crate:
    counts: dict[str, list[Positive]]


@dataclasses.dataclass
class Truck:
    crates: list[Crate]


@dataclasses.dataclass
class Span:
    span: datetime.timedelta


def _decode_error(data: bytes, target: Any) -> str:
    with pytest.raises(fanferro.DecodeError) as caught:
        CodecRegistry().decode(data, target, "application/json")
    return str(caught.value)


def test_errors_of_many_wrong_items_stay_short() -> None:
    # A message of 1 MiB made an error of 27 MB, which was logged with every receive.
    few = _decode_error(b'{"lines": [' + b",".join([b"{}"] * 3) + b"]}", Basket)
    assert few.count("Field required") == 3
    assert "more errors" not in few
    some = _decode_error(b'{"lines": [' + b",".join([b"{}"] * 100) + b"]}", Basket)
    assert some.count("Field required") == 20
    assert some.endswith("and 80 more errors")
    many = _decode_error(b'{"lines": [' + b",".join([b"{}"] * 20_000) + b"]}", Basket)
    assert "20000 errors" in many
    assert len(many) < 200


@pytest.mark.parametrize("target", [Basket, Crate])
def test_errors_of_pydantic_show_no_values(target: Any) -> None:
    # Those of its dataclasses, which the dataclass codec creates, escaped as they were: with values, and megabytes.
    text = _decode_error(b'{"counts": {"a": [' + b",".join([b"-424242"] * 1000) + b"]}}", target)
    assert f"validation failed for {target.__name__}: counts.a.0: Input should be" in text
    assert text.endswith("and 980 more errors")
    assert "424242" not in text


@pytest.mark.parametrize("target", [dict[str, dict[str, Item]], Basket])
def test_errors_do_not_repeat_long_keys(target: Any) -> None:
    text = _decode_error(b'{"counts": {"' + b"k" * 100_000 + b'": 1}}', target)
    assert len(text) <= 4000


def test_durations_with_many_digits_are_refused_at_once() -> None:
    # Their conversion takes time that grows with the square of the digits: 3 s for 320 kB. The limit only
    # tells the two apart: it takes about a millisecond now.
    before = time.perf_counter()
    for text in ("P" + "9" * 400_000 + "D", "-PT" + "9" * 400_000 + "S", "P" + "9" * 1_000_000 + "Y"):
        _decode_error(json.dumps({"span": text}).encode(), Span)
    assert time.perf_counter() - before < 1
    for longest in (datetime.timedelta.max, datetime.timedelta.min):
        body = json.dumps({"span": iso_duration(longest)}).encode()
        assert CodecRegistry().decode(body, Span, "application/json").span == longest
    zeros = json.dumps({"span": "PT" + "0" * 1000 + "1,5S"}).encode()
    assert CodecRegistry().decode(zeros, Span, "application/json").span == datetime.timedelta(seconds=1.5)


def test_errors_of_pydantic_dataclasses_say_where_they_are() -> None:
    text = _decode_error(b'{"crates": [{"counts": {}}, {"counts": {"a": [0]}}]}', Truck)
    assert text.startswith("$.crates[1]: validation failed for Crate: counts.a.0: ")


def test_a_payload_replaced_after_its_body_was_no_json_is_parsed() -> None:
    # As a decrypting middleware does, after a matcher looked at the encrypted body.
    message = build_message(b"encrypted", content_type="application/json")
    assert fanferro.matchers.body("a").exists()(message) is False
    message.payload = message.payload.replace(data=b'{"a": 1}')
    assert message.json() == {"a": 1}


def test_a_body_that_is_no_json_is_parsed_once(monkeypatch: pytest.MonkeyPatch) -> None:
    # The matchers of every route parsed it again: 50 routes took 0.9 s for 1 MB.
    parsed = []

    def loads(data: Any) -> Any:
        parsed.append(data)
        raise ValueError("no JSON")

    monkeypatch.setattr("fanferro.messages.loads_json", loads)
    message = build_message(b"[1,", content_type="application/json")
    for _ in range(3):
        assert fanferro.matchers.body("a").exists()(message) is False
        with pytest.raises(fanferro.DecodeError, match="no JSON") as caught:
            message.json()
        assert isinstance(caught.value.__cause__, ValueError)
    assert len(parsed) == 1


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


class PanicException(BaseException):
    """Stands in for ``pyo3_runtime.PanicException``, which cannot be imported and is no Exception either."""


class _Panicking:
    name = "panicking"

    def wrap(self, payload: fanferro.Payload) -> fanferro.WireMessage:
        return fanferro.WireMessage(payload.data, {})

    def unwrap(self, wire: fanferro.WireMessage) -> fanferro.Payload | None:
        if wire.body == b"panic":
            raise PanicException("index 7 is not a char boundary of `hidden`")
        return fanferro.Payload(wire.body)


async def test_messages_whose_decoding_panics_are_dead_lettered(caplog: pytest.LogCaptureFixture) -> None:
    # Their task ended without a word, and they came back at once: 400 times a second, until SQS moved them.
    client = memory_client(envelope=_Panicking(), accept_envelopes=[_Panicking()])
    queue = client.queue("work", dead_letter=fanferro.DeadLetterQueue("dead"))
    assert queue.dead_letter_queue is not None
    handled = []

    async def handle(message: fanferro.Message[bytes]) -> None:
        handled.append(message.data)

    def broken_hook(event: fanferro.Event) -> None:
        raise ValueError("a broken hook")  # logged with its context

    client.events.subscribe("message.decode_failed", broken_hook)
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
    # The panic's own text may quote the message.
    assert dead.dead_letter_info.error_type == "fanferro.errors.EnvelopeError"
    assert "panicked" in (dead.dead_letter_info.error_message or "")
    assert "hidden" not in f"{dead.dead_letter_info} {caplog.text}"
    assert "cannot decode message" in caplog.text
    assert "a broken hook" in caplog.text


class _RefusalError(Exception):
    raised: ClassVar[list[weakref.ref[_RefusalError]]] = []

    def __init__(self) -> None:
        self.raised.append(weakref.ref(self))


class _Refusing(_Panicking):
    def unwrap(self, wire: fanferro.WireMessage) -> fanferro.Payload | None:
        raise _RefusalError


async def test_what_cannot_be_decoded_is_freed_without_the_garbage_collector() -> None:
    # The error refers to the frame that held the delivery, with up to 1 MiB of body.
    client = memory_client(envelope=_Panicking(), accept_envelopes=[_Refusing()])
    queue = client.queue("work", dead_letter=fanferro.DeadLetterQueue("dead"))

    async def handle(message: fanferro.Message[bytes]) -> None:
        raise AssertionError(message)

    logging.disable()  # pytest keeps the records, with their errors
    gc.disable()
    try:
        async with client:
            await queue.send(b"one")
            async with asyncio.timeout(5):
                await client.consumer(queue, handle, wait_time=1).run_until_idle(pending=True)
            assert [error() for error in _RefusalError.raised] == [None]
    finally:
        gc.enable()
        logging.disable(logging.NOTSET)
