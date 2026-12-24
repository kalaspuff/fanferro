"""Property-based tests of what is sent and what is received, through every envelope.

Messages with generated bodies, ids, types, subjects, sources, times, headers and attributes are
sent to a queue of the memory broker, directly or through a topic (with raw message delivery or
wrapped in SNS notifications), and received by a consumer: a send either refuses the message
before the network, or the consumer receives the message as it was sent. Prepared messages read
back from the JSON an outbox stores.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

import fanferro
from fanferro.envelopes import CloudEvents, CloudEventsProtobuf, Raw
from fanferro.messages import PreparedMessage
from fanferro.testing import memory_client
from tests.helpers import examples

ENVELOPES = {"raw": Raw(), "cloudevents": CloudEvents(), "cloudevents-protobuf": CloudEventsProtobuf()}

_TEXT = st.text(max_size=12)
json_values = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats(allow_nan=False, allow_infinity=False) | st.text(max_size=8),
    lambda children: st.lists(children, max_size=4) | st.dictionaries(st.text(max_size=6), children, max_size=4),
    max_leaves=12,
)
bodies = st.dictionaries(st.text(max_size=6), json_values, max_size=4) | st.binary(max_size=24) | st.text(max_size=24)
header_names = st.from_regex(r"[a-z0-9]{1,12}", fullmatch=True) | _TEXT
header_values = st.text(max_size=12) | st.integers() | st.booleans()
attribute_names = st.from_regex(r"[A-Za-z0-9_\-.]{1,16}", fullmatch=True) | _TEXT
attribute_values = (
    st.text(max_size=12)
    | st.integers()
    | st.decimals(allow_nan=False, allow_infinity=False)
    | st.floats(allow_nan=False, allow_infinity=False)
    | st.binary(max_size=12)
)


class _Receiver:
    """A consumer of one queue that hands what it receives to the property, on one event loop."""

    def __init__(self) -> None:
        self.runner = asyncio.Runner()
        self.client = memory_client()
        self.queue = self.client.queue("roundtrip")
        self.topics = {
            "topic": self.client.topic("roundtrip-raw"),
            "topic-wrapped": self.client.topic("roundtrip-wrapped"),
        }
        self.client.subscription(self.topics["topic"], self.queue, raw_message_delivery=True)
        self.client.subscription(self.topics["topic-wrapped"], self.queue, raw_message_delivery=False)
        self.received: asyncio.Queue[fanferro.Message[Any]] = asyncio.Queue()

        async def keep(message: fanferro.Message[Any]) -> None:
            self.received.put_nowait(message)

        self.consumer = self.client.consumer(self.queue, keep, wait_time=1, concurrency=1)

    def start(self) -> None:
        async def start() -> None:
            await self.client.__aenter__()
            await self.consumer.start()

        self.runner.run(start())

    def close(self) -> None:
        async def close() -> None:
            await self.consumer.stop()
            await self.client.__aexit__(None, None, None)

        try:
            self.runner.run(close())
        finally:
            self.runner.close()


@pytest.fixture(scope="module")
def receiver() -> Iterator[_Receiver]:
    receiver = _Receiver()
    receiver.start()
    try:
        yield receiver
    finally:
        receiver.close()


@pytest.mark.parametrize("envelope", ENVELOPES)
@settings(
    max_examples=examples(100),
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow],
)
@given(
    via=st.sampled_from(["queue", "topic", "topic-wrapped"]),
    body=bodies,
    message_id=st.none() | st.text(max_size=16),
    message_type=st.none() | _TEXT,
    subject=st.none() | _TEXT,
    source=st.none() | _TEXT,
    time=st.none() | st.datetimes(timezones=st.just(UTC)),
    headers=st.dictionaries(header_names, header_values, max_size=3),
    attributes=st.dictionaries(attribute_names, attribute_values, max_size=3),
)
def test_what_is_sent_is_received(
    receiver: _Receiver,
    envelope: str,
    via: str,
    body: Any,
    message_id: str | None,
    message_type: str | None,
    subject: str | None,
    source: str | None,
    time: datetime | None,
    headers: dict[str, Any],
    attributes: dict[str, Any],
) -> None:
    options: dict[str, Any] = {
        "envelope": ENVELOPES[envelope],
        "type": message_type,
        "subject": subject,
        "source": source,
        "time": time,
        "headers": headers,
        "attributes": attributes,
    }
    if message_id is not None:
        options["id"] = message_id

    async def roundtrip() -> fanferro.Message[Any] | BaseException:
        try:
            if via == "queue":
                await receiver.queue.send(body, **options)
            else:
                await receiver.topics[via].publish(body, **options)
        except fanferro.errors.FanferroError as error:
            return error
        return await asyncio.wait_for(receiver.received.get(), 10)

    outcome = receiver.runner.run(roundtrip())
    if isinstance(outcome, BaseException):
        return  # refused before the network
    message = outcome
    if isinstance(body, bytes):
        assert message.data == body
    elif isinstance(body, str):
        assert message.data.decode() == body
    else:
        assert message.json() == body
    if message_id is not None:
        assert message.id == message_id
    if envelope == "raw":
        # The type travels in an attribute (none for an empty one); headers become attributes;
        # source, subject and time are not carried (docs/guides/message-formats.md).
        assert message.type == (message_type or None)
        assert message.headers == {}
        carried = {**{name: _header_attribute(value) for name, value in headers.items()}, **attributes}
    else:
        # CloudEvents requires a type and a source: fanferro's defaults stand in for missing ones.
        if message_type:
            assert message.type == message_type
        assert message.subject == subject
        if source:
            assert message.source == source
        if time is not None:
            assert message.time == time
        assert message.headers == {name: _header(envelope, value) for name, value in headers.items()}
        carried = attributes
    for name, value in carried.items():
        received = message.attribute(name)
        if isinstance(value, float):
            # Number attributes are decimal text: an integral float may come back as an int.
            assert isinstance(received, (int, float, Decimal)), (name, received)
            assert float(received) == value, (name, received)
        else:
            assert received == value, (name, message.raw_attributes.get(name))


def _header(envelope: str, value: object) -> object:
    """The header value received: CloudEvents protobuf integers are 32-bit, larger ones are text."""
    if envelope == "cloudevents-protobuf" and isinstance(value, int) and not isinstance(value, bool):
        return value if -(2**31) <= value < 2**31 else str(value)
    return value


def _header_attribute(value: object) -> object:
    """The attribute value a header becomes on the raw envelope."""
    if isinstance(value, bool):
        return str(value).lower()
    return value


async def test_an_empty_body_is_refused_before_the_network() -> None:
    # Found by the property above: SQS refused it (MissingParameter), after the request was made.
    client = memory_client()
    queue = client.queue("empty")
    topic = client.topic("empty")
    async with client:
        for send in (queue.send(b""), queue.send(""), topic.publish(b"")):
            with pytest.raises(fanferro.errors.ValidationError, match="body is empty"):
                await send
        with pytest.raises(fanferro.errors.ValidationError, match="body is empty"):
            await queue.prepare(b"")
        batch = await queue.send_batch([b"", b"x"], raise_on_failure=False)
        assert [type(result).__name__ for result in batch.results] == ["BatchFailure", "PublishResult"]


async def test_a_header_beyond_64_bits_is_a_validation_error() -> None:
    # Found by the property above: pyo3's OverflowError came through instead.
    client = memory_client()
    queue = client.queue("huge-header")
    async with client:
        with pytest.raises(fanferro.errors.ValidationError, match="between -2\\*\\*63 and 2\\*\\*63 - 1"):
            await queue.send({}, headers={"big": 2**63}, envelope=CloudEvents())


@pytest.fixture(scope="module")
def runner() -> Iterator[asyncio.Runner]:
    """One event loop for all examples: on Windows each takes TCP ports, which stay taken for a while."""
    with asyncio.Runner() as runner:
        yield runner


@pytest.mark.parametrize("destination", ["queue", "fifo", "topic"])
@settings(max_examples=examples(100), deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    body=bodies,
    envelope=st.sampled_from(sorted(ENVELOPES)),
    message_id=st.none() | st.text(max_size=16),
    message_type=st.none() | _TEXT,
    headers=st.dictionaries(header_names, header_values, max_size=3),
    attributes=st.dictionaries(attribute_names, attribute_values, max_size=3),
    group=_TEXT,
    deduplication_id=st.none() | _TEXT,
    delay=st.none() | st.floats(min_value=0, max_value=900),
)
def test_a_prepared_message_reads_back_from_json(
    runner: asyncio.Runner,
    destination: str,
    body: Any,
    envelope: str,
    message_id: str | None,
    message_type: str | None,
    headers: dict[str, Any],
    attributes: dict[str, Any],
    group: str,
    deduplication_id: str | None,
    delay: float | None,
) -> None:
    """What an outbox stores (``to_json()``) reads back as the message that was prepared."""
    client = memory_client()
    options: dict[str, Any] = {
        "envelope": ENVELOPES[envelope],
        "type": message_type,
        "headers": headers,
        "attributes": attributes,
    }
    if message_id is not None:
        options["id"] = message_id
    if destination == "fifo":
        options.update(group_id=group, deduplication_id=deduplication_id)
    elif destination == "queue":
        options["delay"] = delay

    async def prepare() -> PreparedMessage | None:
        target = (
            client.topic("prepared")
            if destination == "topic"
            else client.queue("prepared.fifo" if destination == "fifo" else "prepared")
        )
        try:
            return await target.prepare(body, **options)
        except fanferro.errors.FanferroError:
            return None

    prepared = runner.run(prepare())
    if prepared is None:
        return
    stored = prepared.to_json()
    json.loads(stored)  # plain JSON, for any store
    assert PreparedMessage.from_json(stored) == prepared
    assert PreparedMessage.from_json(stored.encode()) == prepared
