"""Messages crafted by whoever can send to a queue: what fanferro's Python side makes of them."""

from __future__ import annotations

import contextlib
import dataclasses
import datetime
from typing import Any

import pytest

import fanferro
from fanferro.codecs import CodecRegistry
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
