"""Messages crafted by whoever can send to a queue: what fanferro's Python side makes of them."""

from __future__ import annotations

import contextlib
import dataclasses
import datetime
import json
import time
from typing import Any

import pydantic
import pytest

import fanferro
from fanferro.codecs import CodecRegistry
from fanferro.codecs._base import iso_duration
from fanferro.idempotency import InMemoryIdempotencyStore, idempotent
from fanferro.messages import DeadLetterInfo
from fanferro.testing import build_message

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


class Line(pydantic.BaseModel):
    quantity: int


class Basket(pydantic.BaseModel):
    lines: list[Line] = []
    counts: dict[str, list[int]] = {}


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
    many = _decode_error(b'{"lines": [' + b",".join([b"{}"] * 5000) + b"]}", Basket)
    assert "5000 errors" in many
    assert len(many) < 200


def test_long_keys_before_many_wrong_items_are_refused_before_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    # Pydantic copies the keys on the way to every error: 200 kB took 1.5 GB, 1 MB ended the process.
    def validate(*args: Any, **kwargs: Any) -> None:
        pytest.fail("validated a document whose errors may fill the memory")

    monkeypatch.setattr(Basket, "model_validate_json", validate)
    wrong = b'": [' + b",".join([b'"x"'] * 5000) + b"]}}"
    for key in (b"k" * 50_000, b'\\"' * 25_000, b"\\\\" * 25_000):
        assert "a key of 50000 bytes" in _decode_error(b'{"counts": {"' + key + wrong, Basket)


def test_large_documents_without_long_keys_are_validated() -> None:
    # Neither a long value nor many short keys is what makes errors large.
    long_value = {"lines": [{"quantity": 1, "note": 'say "hi" ' * 20_000}] + [{"quantity": 1}] * 20_000}
    assert len(CodecRegistry().decode(json.dumps(long_value).encode(), Basket, "application/json").lines) == 20_001
    many_keys = {"counts": {f"key-{index}": [index] for index in range(50_000)}}
    assert len(CodecRegistry().decode(json.dumps(many_keys).encode(), Basket, "application/json").counts) == 50_000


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
        with pytest.raises(fanferro.DecodeError, match="no JSON"):
            message.json()
    assert len(parsed) == 1
