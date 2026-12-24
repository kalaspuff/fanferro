"""Property-based test of what ``prepare()`` refuses: what ``publish()`` on the same client refuses.

Messages are padded to a few bytes around the size limit of their destination, for every envelope, for text and
binary bodies and compressed ones, with attributes and headers, for standard and FIFO queues and topics, with and
without large payloads. An outbox stores what ``prepare()`` returns: what it lets through must be sent, and what
it refuses must be what nobody could send.
"""

from __future__ import annotations

import asyncio
import random
import zlib
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import pytest
from hypothesis import HealthCheck, event, given, settings
from hypothesis import strategies as st

import fanferro
from fanferro.codecs import EncodedBody, default_codecs
from fanferro.envelopes import CloudEvents, CloudEventsProtobuf, Raw
from fanferro.envelopes.compat import MetadataProtobuf, TomodachiJSON
from fanferro.testing import memory_client
from tests.helpers import examples

type Destination = fanferro.Queue | fanferro.Topic

ENVELOPES = [Raw(), CloudEvents(), CloudEventsProtobuf(), TomodachiJSON(), MetadataProtobuf("padded")]
LIMITS = [1024, 5000]
TIME = datetime(2026, 12, 24, tzinfo=UTC)
OFFLOADS: dict[str, fanferro.LargePayloads | None] = {
    "none": None,
    "by size": fanferro.LargePayloads("payloads"),
    "low threshold": fanferro.LargePayloads("payloads", threshold=600, max_bytes=2000),
    "presigned": fanferro.LargePayloads("payloads", threshold=600, reference="both"),
    "always": fanferro.LargePayloads("payloads", always=True, format="aws_extended", max_bytes=1500),
}


class ZlibCodec:
    """A codec whose bodies are compressed: how large they get is known once they are encoded."""

    name = "zlib"

    def encode(self, value: Any) -> EncodedBody:
        return EncodedBody(zlib.compress(value.encode()), "application/zlib")

    def can_encode(self, value: object) -> bool:
        return False

    def can_decode(self, target: Any, content_type: str | None) -> bool:
        return False

    def decode(self, data: bytes, target: Any, content_type: str | None) -> Any:
        return zlib.decompress(data).decode()

    def type_name(self, target: Any) -> str | None:
        return None


class _Sender:
    """One client on one event loop, with a destination for each kind, limit and large payload setting."""

    def __init__(self) -> None:
        self.runner = asyncio.Runner()
        self.client = memory_client(codecs=fanferro.CodecRegistry([ZlibCodec(), *default_codecs()]))
        self.destinations: list[tuple[int, Destination]] = []
        for number, (limit, offload) in enumerate(
            (limit, offload) for limit in LIMITS for offload in OFFLOADS.values()
        ):
            for suffix in ("", ".fifo"):
                self.destinations += [
                    (
                        limit,
                        self.client.queue(
                            f"prepare-{number}{suffix}",
                            attributes=fanferro.QueueAttributes(max_message_size=limit),
                            large_payloads=offload,
                        ),
                    ),
                    (
                        limit,
                        self.client.topic(
                            f"prepare-{number}{suffix}",
                            attributes=fanferro.TopicAttributes(max_message_size=limit),
                            large_payloads=offload,
                        ),
                    ),
                ]
        self.wide: dict[tuple[str, bool], Destination] = {}
        """Of each kind, with room for every message, to measure them."""
        for suffix in ("", ".fifo"):
            self.wide["queue", bool(suffix)] = self.client.queue(f"prepare-w{suffix}")
            self.wide["topic", bool(suffix)] = self.client.topic(f"prepare-w{suffix}")
        self.runner.run(self.client.__aenter__())

    def close(self) -> None:
        self.runner.run(self.client.__aexit__(None, None, None))
        self.runner.close()


@pytest.fixture(scope="module")
def sender() -> Iterator[_Sender]:
    sender = _Sender()
    yield sender
    sender.close()


async def _outcome(send: Any, body: Any, options: dict[str, Any]) -> tuple[Any, Any]:
    """What ``send`` returned, or the error."""
    try:
        return await send(body, **options), None
    except fanferro.FanferroError as error:
        return None, (type(error), str(error))


@settings(max_examples=examples(300), suppress_health_check=[HealthCheck.function_scoped_fixture], deadline=None)
@given(
    index=st.integers(0, 2 * 2 * len(LIMITS) * len(OFFLOADS) - 1),
    envelope=st.sampled_from(ENVELOPES),
    codec=st.sampled_from([None, None, "zlib"]),
    binary=st.booleans(),
    seed=st.integers(0, 3),
    off_by=st.integers(-3, 3),
    share=st.sampled_from([0.0, 0.0, 0.3, 0.7, 0.95, 1.1]),
    attributes=st.dictionaries(
        st.from_regex(r"[a-z]{1,12}", fullmatch=True),
        st.integers() | st.binary(min_size=1, max_size=20) | st.text("aé€", min_size=1, max_size=9),
        max_size=4,
    ),
    many=st.sampled_from([0, 0, 0, 0, 97, 99, 100]),
    headers=st.dictionaries(st.from_regex(r"[a-z]{1,8}", fullmatch=True), st.text("ab", max_size=9), max_size=3),
)
def test_prepare_refuses_what_publish_refuses(
    index: int,
    envelope: fanferro.Envelope,
    codec: str | None,
    binary: bool,
    seed: int,
    off_by: int,
    share: float,
    attributes: dict[str, Any],
    many: int,
    headers: dict[str, str],
    sender: _Sender,
) -> None:
    limit, destination = sender.destinations[index]
    if share:  # attributes that take most of the message, so that not even a pointer may fit
        attributes = {**attributes, "PAD": "p" * int(limit * share)}
    if many:
        attributes = {**attributes, **{f"n{n}": 1 for n in range(many)}}
    options: dict[str, Any] = {
        "id": f"id-{seed}",
        "time": TIME,
        "type": "padded",
        "envelope": envelope,
        "attributes": attributes,
        "headers": headers if fanferro.envelopes.supports_headers(envelope) else {},
        "codec": None if binary else codec,
        "group_id": "g" if destination.fifo else None,
    }
    noise = random.Random(seed).randbytes(8000)

    def body(length: int) -> Any:
        return noise[:length] if binary else noise.hex()[:length]

    async def check() -> None:
        wide = sender.wide[destination.kind, destination.fifo]

        async def size(length: int) -> int:
            try:
                return (await wide.publish(body(length), **options)).size
            except fanferro.FanferroError:  # for its attributes or its body, whatever the size
                return 0

        low, high = 1, 8000
        while low < high:  # the first length that takes the message to the limit, or nearly
            middle = (low + high) // 2
            low, high = (low, middle) if await size(middle) >= limit + off_by else (middle + 1, high)
        prepared, refused = await _outcome(destination.prepare, body(low), options)
        published, failed = await _outcome(destination.publish, body(low), options)
        if failed is not None and refused is None:
            # A presigned URL is as long as it is once it is signed: the one thing that prepare() cannot know here.
            assert destination.large_payloads is OFFLOADS["presigned"]
            assert "even with its payload offloaded" in failed[1]
            event("refused for its presigned URL")
            return
        assert refused == failed
        event(f"{failed[0].__name__ if failed else 'sent'}, offloaded: {bool(published and published.offloaded)}")
        if published is not None:
            assert published.size <= limit
            stored = fanferro.PreparedMessage.from_json(prepared.to_json())
            again = await sender.client.publish_prepared(stored)
            assert again.size == published.size
            assert (again.offloaded is None) == (published.offloaded is None)

    sender.runner.run(check())
