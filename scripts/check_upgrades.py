#!/usr/bin/env python3
"""Checks that this checkout and released versions of fanferro work side by side, as during a deployment.

A rolling deployment runs two versions at once, and a rollback leaves the old one with what the new one wrote::

    uv run python scripts/check_upgrades.py run                     # the releases in RELEASES (about a minute)
    uv run python scripts/check_upgrades.py run 0.12.0 --keep /tmp/upgrades
    uv run python scripts/check_upgrades.py sample 0.13.0           # record a release's formats for the unit tests

``run`` installs the releases from PyPI, each in an environment of its own, starts one MiniStack and lets every
version (the checkout too) read what every other wrote: messages in each envelope and codec, compressed and offloaded
ones, through queues and topics; retries, dead letters and their history, redrives and filtered deletes; idempotency
keys; copies of messages without a publisher's id, sent back by one and then by the other; prepared messages and the
rows of ``SqliteOutbox``, also with relays of both versions on one table; and queue policies. What a version reads is
compared with what the version that wrote it reads itself. A version may refuse what a
newer one wrote only where ``KNOWN`` says so, and then the message has to be in the dead-letter queue.

``sample`` writes ``tests/samples/wire/<version>.json``: what that version puts on the wire and how it reads it.
``tests/unit/test_wire_samples.py`` reads the samples of all versions, without PyPI.

The code from here to ``STEPS`` also runs on the old versions, so it uses only what the oldest of them has.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import concurrent.futures
import contextlib
import dataclasses
import datetime
import decimal
import enum
import json
import os
import random
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.request
import uuid
from collections import Counter
from pathlib import Path
from typing import TYPE_CHECKING, Any

import msgspec
import pydantic
from google.protobuf import json_format, struct_pb2

import fanferro
from fanferro.codecs import ProtobufCodec
from fanferro.envelopes import AwsNotifications, CloudEvents, CloudEventsProtobuf, Raw, default_envelopes
from fanferro.envelopes.compat import MetadataProtobuf, TomodachiJSON, TomodachiProtobuf
from fanferro.idempotency import Claim, idempotent
from fanferro.outbox import OutboxRelay

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine, Iterator, Mapping, Sequence

ROOT = Path(__file__).resolve().parents[1]
SAMPLES = ROOT / "tests" / "samples" / "wire"
RELEASES = ("0.10.1", "0.11.0", "0.12.0", "0.13.0", "0.14.0")
MAIN = "main"

type Json = dict[str, Any]

SINCE_0_11 = r"(?!0\.10\.).*"  # later releases too, and this checkout
BEFORE_0_15 = r"0\.1[0-4]\..*"
SINCE_0_16 = r"(?!0\.1[0-5]\.).*"

KNOWN = (
    # (writers, readers, difference, why): what these readers refuse of what these writers wrote, and why that is right.
    (
        SINCE_0_11,
        r"0\.10\..*",
        r"(messages|raw|wrapped|outbox): .*dataclass-duration: expected read, found refused .* to timedelta.*",
        "timedeltas are ISO 8601 durations since 0.11.0 (ADR 0018): upgrade consumers before producers",
    ),
    (
        SINCE_0_11,
        r"0\.10\..*",
        r"outbox: every prepared message is accepted: .*\[\"raw 30 attributes: ValidationError: .* at most 10 .*",
        "relays of 0.10.1 take ten attributes and give a row with more up, which stays in the table: upgrade first",
    ),
    (
        r"0\.10\..*",
        SINCE_0_11,
        r"idempotency: long id .*",
        "ids over 200 characters are keyed by their hash since 0.11.0: such a message may be processed once more",
    ),
    (
        SINCE_0_11,
        r"0\.10\..*",
        r"idempotency: long id .*",
        "ids over 200 characters are keyed by their hash since 0.11.0: such a message may be processed once more",
    ),
    (
        r"0\.10\..*",
        SINCE_0_11,
        r"messages: dict \{'clusterArn'.*: written alike: .*",
        "AwsNotifications writes the whole EventBridge event since 0.11.0, its detail alone before: both are read",
    ),
    (
        SINCE_0_16,
        BEFORE_0_15,
        r"copies: wrapped: receive 2: .*",
        "a copy of what SNS wrapped names its first SQS id since 0.16.0, and releases before 0.15.0 do not unwrap it "
        "then (ADR 0028): upgrade to 0.15.0 first",
    ),
    (
        BEFORE_0_15,
        SINCE_0_16,
        r"copies: wrapped: receive 3: .*",
        "a copy of what SNS wrapped names its first SQS id since 0.16.0, and releases before 0.15.0 do not unwrap it "
        "then (ADR 0028): upgrade to 0.15.0 first",
    ),
)

# ---------------------------------------------------------------------------- what is written


class Colour(enum.Enum):
    RED = "red"
    GREEN = "green"


class Line(pydantic.BaseModel):
    sku: str
    quantity: int = 1


@fanferro.message_type("upgrades.order.v1")
class Order(pydantic.BaseModel):
    order_id: uuid.UUID
    total: decimal.Decimal
    placed: datetime.datetime
    lines: list[Line]
    colour: Colour = Colour.RED
    note: str | None = None


@fanferro.message_type("upgrades.shipment.v1")
@dataclasses.dataclass
class Shipment:
    shipment_id: uuid.UUID
    weight: decimal.Decimal
    sent: datetime.datetime
    day: datetime.date
    colour: Colour
    stops: list[str]
    sizes: dict[int, float]
    note: str | None = None


@fanferro.message_type("upgrades.trip.v1")
@dataclasses.dataclass
class Trip:
    takes: datetime.timedelta


@fanferro.message_type("upgrades.reading.v1")
class Reading(msgspec.Struct):
    sensor: str
    values: list[float]
    at: datetime.datetime


AT = datetime.datetime(2026, 12, 1, 8, 30, 15, 250_000, tzinfo=datetime.UTC)
ORDER = Order(
    order_id=uuid.UUID(int=7),
    total=decimal.Decimal("19.90"),
    placed=AT,
    lines=[Line(sku="a"), Line(sku="ü☃", quantity=3)],
)
SHIPMENT = Shipment(
    uuid.UUID(int=8), decimal.Decimal("1.250"), AT, AT.date(), Colour.GREEN, ["Malmö", "東京"], {1: 0.5, 20: 1e-9}
)
READING = Reading("s1", [1.5, -2.25], AT)
TRIP = Trip(datetime.timedelta(days=1, hours=2, microseconds=5))
STRUCT = json_format.ParseDict({"name": "Zoë", "n": 1.5, "list": [True, None]}, struct_pb2.Struct())
BINARY = bytes(range(256))
SERVICE = str(uuid.UUID(int=9))
ECS_EVENT = {"clusterArn": "arn:aws:ecs:eu-west-1:1:cluster/c", "lastStatus": "STOPPED"}
METADATA = MetadataProtobuf("upgrades", version="1.0.0", service_name="check")
FULL: Json = {
    "headers": {"tenant": "acme", "tries": 3, "test": True},
    "attributes": {"region": "eu", "count": 3, "price": decimal.Decimal("1.50"), "key": b"\x00\xff"},
    "subject": "orders/7",
    "source": "shop",
    "time": AT,
    "data_schema": "https://example.com/order.json",
    "trace_header": "Root=1-5759e988-bd862e3fe1be46a994272793;Sampled=1",
}


@dataclasses.dataclass(frozen=True)
class Case:
    """A message, and the ``large_payloads`` options of the client that sends it."""

    name: str
    body: Any
    options: Json = dataclasses.field(default_factory=dict)
    offload: Json | None = None

    @property
    def through_topic(self) -> bool:
        """Whether it is published to a topic too."""
        return self.name.split()[0] in ("raw", "cloudevents") and "300" not in self.name

    @property
    def prepared(self) -> bool:
        """Whether it is stored in an outbox too."""
        return self.name.startswith(("raw", "tomo", "bare")) and not self.offload


def cases() -> list[Case]:
    found: list[Case] = []
    bodies: Json = {
        "pydantic": ORDER, "dataclass": SHIPMENT, "msgspec": READING, "protobuf": STRUCT, "text": "hej ☃\n",
        "bytes": BINARY, "dict": {"a": [1, 2.5, None], "å": "\u2028"}, "list": [1, "two"],
    }  # fmt: skip
    envelopes: Json = {"raw": Raw(), "cloudevents": CloudEvents(), "cloudevents-protobuf": CloudEventsProtobuf()}
    for envelope, wraps in envelopes.items():
        found += [Case(f"{envelope} {name}", body, {"envelope": wraps}) for name, body in bodies.items()]
        found.append(Case(f"{envelope} full", ORDER, {"envelope": wraps, **FULL}))
        found.append(Case(f"{envelope} dataclass-duration", TRIP, {"envelope": wraps}))
        found.append(Case(f"{envelope} offloaded", ORDER, {"envelope": wraps, **FULL}, {}))
        found.append(Case(f"{envelope} offloaded bytes", BINARY, {"envelope": wraps}, {}))
        found.append(
            Case(f"{envelope} offloaded like the AWS clients", ORDER, {"envelope": wraps}, {"format": "aws_extended"})
        )
        found.append(Case(f"{envelope} offloaded with a URL", ORDER, {"envelope": wraps}, {"reference": "url"}))
        found.append(Case(f"{envelope} offloaded with both", ORDER, {"envelope": wraps}, {"reference": "both"}))
    tomodachi: Json = {"service_name": "check", "service_uuid": SERVICE}
    bare = Raw(content_type_attribute=None, type_attribute=None, id_attribute=None)
    explicit = Raw(implicit_content_type=None)
    long = {"text": "0123456789" * 50}
    found += [
        Case("raw explicit json", {"a": 1}, {"envelope": explicit}),
        Case("raw protobuf json", STRUCT, {"envelope": Raw(), "codec": ProtobufCodec(json=True)}),
        Case("raw 300 KiB", {"text": "x" * 300 * 1024}, {"envelope": Raw()}),
        Case("tomodachi json", {"a": 1}, {"envelope": TomodachiJSON(**tomodachi), "type": "upgrades.a"}),
        Case(
            "tomodachi json compressed",
            long,
            {"envelope": TomodachiJSON(service_uuid=SERVICE, compress_threshold=100), "type": "upgrades.a"},
        ),
        Case("tomodachi protobuf", STRUCT, {"envelope": TomodachiProtobuf(**tomodachi)}),
        Case(
            "tomodachi protobuf compressed",
            STRUCT,
            {"envelope": TomodachiProtobuf(service_uuid=SERVICE, compress_threshold=1)},
        ),
        Case("metadata protobuf", STRUCT, {"envelope": METADATA, "headers": {"correlationid": "c-1"}}),
        Case(
            "aws eventbridge",
            ECS_EVENT,
            {
                "envelope": AwsNotifications(),
                "headers": {"detail-type": "Task"},
                "source": "shop.tasks",
                "type": "Task",
            },
        ),
        Case("bare", {"only": "a body"}, {"envelope": bare}),
    ]  # fmt: skip
    if fanferro.__version__ not in ("0.10.0", "0.10.1"):  # which took ten, SQS's limit then
        many = {f"attribute-{number}": str(number) for number in range(30)}
        found.append(Case("raw 30 attributes", ORDER, {"envelope": Raw(), "attributes": many}))
    return [dataclasses.replace(case, options={"time": AT, **case.options}) for case in found]


def slug(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", name)


def cut(value: Any) -> Any:
    """A long text by its length and end: reports and samples stay readable."""
    return (
        f"<{len(value)} characters ending in {value[-20:]!r}>"
        if isinstance(value, str) and len(value) > 5000
        else value
    )


def readable(body: Any) -> str:
    """What was decoded, with its type."""
    if isinstance(body, struct_pb2.Struct):
        return f"Struct {json_format.MessageToJson(body, indent=None, sort_keys=True)}"
    if isinstance(body, bytes):
        return f"bytes {body.hex()}"
    return cut(f"{type(body).__name__} {body!r}")


def view(message: fanferro.Message[Any]) -> Json:
    """All that an application sees of a message and that its sender or an earlier consumer decided."""
    info = message.dead_letter_info
    return {
        "body": readable(message.body),
        **{name: getattr(message, name) for name in ("id", "type", "source", "subject", "content_type", "envelope")},
        "time": message.time.isoformat() if message.time is not None else None,
        "data_schema": message.payload.data_schema if message.payload is not None else None,
        "headers": {name: repr(value) for name, value in sorted(message.headers.items())},
        "attributes": {name: repr(value) for name, value in sorted(message.attributes.items())},
        "trace_header": message.trace_header,
        "group_id": message.group_id,
        "attempt": message.attempt,
        "dead_letter": history(info) if info is not None else None,
    }


def history(info: fanferro.DeadLetterInfo) -> Json:
    """Why a message was dead-lettered, without what differs with each run."""
    left_out = {"sqs_message_id", "time", "document"}
    seen = {field.name: getattr(info, field.name) for field in dataclasses.fields(info) if field.name not in left_out}
    return seen | {"time": info.time is not None, "sqs_message_id": info.sqs_message_id is not None}


class Reader:
    """Routes for every type, and what they got by message id."""

    def __init__(self, fail: bool = False) -> None:
        self.seen: dict[str, Json] = {}
        self.order: list[str] = []
        self.router = fanferro.Router()
        self.fail = fail

        # Not one handler for them all: each type is decoded into its class.
        async def order(message: fanferro.Message[Order]) -> None:
            self.note(message)

        async def shipment(message: fanferro.Message[Shipment]) -> None:
            self.note(message)

        async def trip(message: fanferro.Message[Trip]) -> None:
            self.note(message)

        async def reading(message: fanferro.Message[Reading]) -> None:
            self.note(message)

        async def struct(message: fanferro.Message[struct_pb2.Struct]) -> None:
            self.note(message)

        async def other(message: fanferro.Message[Any]) -> None:
            self.note(message)

        for body, handler in ((Order, order), (Shipment, shipment), (Trip, trip), (Reading, reading)):
            self.router.add(handler, body)
        self.router.add(struct, struct_pb2.Struct)
        self.router.default(other)

    def note(self, message: fanferro.Message[Any]) -> None:
        seen = view(message)
        name = message.id
        if seen["envelope"] == "raw" and name == message.sqs_message_id:
            name = seen["body"]  # its id is SQS's, another one for each copy
            seen["id"] = None
        if seen["envelope"] == "raw" and message.payload is not None and message.payload.time is None:
            seen["time"] = None  # when SQS accepted it
        self.order.append(name)
        if name in self.seen:
            name = f"{name} (again)"
        self.seen[name] = seen
        if self.fail:
            raise RuntimeError("the handler fails")


# ---------------------------------------------------------------------------- the steps of `run`, on every version


@dataclasses.dataclass
class Setup:
    """What a step works with: its version, all versions, and where to keep files."""

    version: str
    versions: list[str]
    endpoint: str
    folder: Path

    def client(self, **options: Any) -> fanferro.Client:
        if "verify_sns_signatures" in fanferro.ClientOptions.__annotations__:  # since 0.11.0
            options.setdefault("verify_sns_signatures", False)  # MiniStack does not sign
        options.setdefault("provisioning", fanferro.Provisioning.ensure())
        return fanferro.Client(
            region="us-east-1",
            endpoint_url=self.endpoint,
            credentials=fanferro.Credentials("test", "test"),
            account_id="000000000000",
            accept_envelopes=[TomodachiJSON(), TomodachiProtobuf(), METADATA, *default_envelopes()],
            payload_fetch=fanferro.PayloadFetch(
                allowed_buckets=[self.bucket], allowed_url_hosts=["127.0.0.1"], allow_http=True
            ),
            **options,
        )

    bucket = "upgrades-payloads"

    def payloads(self, **options: Any) -> fanferro.LargePayloads:
        return fanferro.LargePayloads(self.bucket, always=True, create_bucket=True, **options)

    def name(self, what: str, writer: str, reader: str) -> str:
        return f"{what}-{slug(writer)}-{slug(reader)}"

    def pairs(self, *, written: bool) -> Iterator[tuple[str, Callable[[str], str]]]:
        """The other version of each pair this one writes or reads for, and how its resources are named."""
        for other in self.versions:
            writer, reader = (self.version, other) if written else (other, self.version)
            yield other, lambda what, writer=writer, reader=reader: self.name(what, writer, reader)


async def send_cases(setup: Setup, name: Callable[[str], str]) -> None:
    """Every case to a queue, some of them to a topic and a FIFO queue too."""
    every = cases()
    offloads = {json.dumps(case.offload): case.offload for case in every}
    for key, offload in offloads.items():
        payloads = None if offload is None else setup.payloads(**offload)
        async with setup.client(large_payloads=payloads, source="upgrades") as client:
            queue, topic = client.queue(name("messages")), client.topic(name("topic"))
            client.queue(name("wrapped"))
            client.subscription(topic, queue.name.replace("messages", "raw"), raw_message_delivery=True)
            client.subscription(topic, name("wrapped"), raw_message_delivery=False)
            mine = [case for case in every if json.dumps(case.offload) == key]
            await client.provision()
            await asyncio.gather(*(queue.send(case.body, id=case.name, **case.options) for case in mine))
            through = [case for case in mine if case.through_topic]
            await asyncio.gather(*(topic.publish(case.body, id=case.name, **case.options) for case in through))
    async with setup.client() as client:
        fifo, topic = client.queue(name("messages") + ".fifo"), client.topic(name("topic") + ".fifo")
        for what in ("raw", "wrapped"):
            client.subscription(topic, name(what) + ".fifo", raw_message_delivery=what == "raw")
        await client.provision()
        for number in range(10):
            await fifo.send({"n": number}, id=f"fifo-{number}", group_id=f"g{number % 2}")
            await topic.publish({"n": number}, id=f"fifo-{number}", group_id=f"g{number % 2}")


async def read_all(setup: Setup, queue: str, **options: Any) -> Json:
    """What a consumer sees of a queue, and what it refused (which has to be in the dead-letter queue)."""
    reader, refused = Reader(), []
    async with setup.client() as client:
        client.on("message.decode_failed", lambda event: refused.append(str(event.error or event.message)))
        dead = f"{queue.removesuffix('.fifo')}-dlq{'.fifo' if queue.endswith('.fifo') else ''}"
        source = client.queue(queue, dead_letter=fanferro.DeadLetterQueue(dead))
        await source.resolve()
        await client.consumer(source, reader.router, wait_time=1, **options).run_until_idle(idle_for=1.0, timeout=60)
        letters = await client.queue(dead).peek(100)
    return {"seen": reader.seen, "order": reader.order, "refused": refused, "dead": len(letters)}


async def fail_once(setup: Setup, name: Callable[[str], str]) -> None:
    """A first attempt that fails, with either strategy; the second is up to the other version."""

    async def fail(case: str, strategy: str) -> None:
        store = NoKeys(setup.folder / f"{name('no-keys')}.db")
        async with setup.client(consume_middleware=[idempotent(store)] if case.startswith("store") else []) as client:
            queue = client.queue(name(f"retry-{case}"), dead_letter=fanferro.DeadLetterQueue(name(f"retry-{case}-dlq")))
            await queue.send(ORDER, id=case, headers={"tenant": "acme"})
            waits = asyncio.Event()
            retry = fanferro.RetryPolicy(strategy=strategy, backoff=fanferro.Backoff.constant(4))  # type: ignore[arg-type]
            consumer = client.consumer(queue, Reader(fail=True).router, wait_time=1, retry=retry)
            for kind in ("message.requeued", "message.retry_scheduled"):
                client.on(kind, lambda _event: waits.set())
            await consumer.start()
            await asyncio.wait_for(waits.wait(), 20)
            await consumer.stop()

    await asyncio.gather(*(fail(case, strategy) for case, strategy in STRATEGIES.items()))


async def fail_again(setup: Setup, name: Callable[[str], str]) -> Json:
    """The second and last attempt, on another version than the first."""
    found = {}

    async def fail(case: str, strategy: str) -> None:
        async with setup.client() as client:
            reader = Reader(fail=True)
            dead = client.queue(name(f"retry-{case}-dlq"))
            queue = client.queue(name(f"retry-{case}"), dead_letter=fanferro.DeadLetterQueue(dead.name))
            retry = fanferro.RetryPolicy(max_attempts=2, strategy=strategy)  # type: ignore[arg-type]
            consumer = client.consumer(queue, reader.router, wait_time=1, retry=retry)
            with contextlib.suppress(TimeoutError):  # when it is tried again and again
                await consumer.run_until_idle(idle_for=1.0, pending=True, timeout=15)
            letters = [history(info) for letter in await dead.peek() if (info := letter.dead_letter_info) is not None]
            found[case] = {"seen": reader.seen, "letters": letters}

    await asyncio.gather(*(fail(case, strategy) for case, strategy in STRATEGIES.items()))
    return found


async def bury(setup: Setup, name: Callable[[str], str]) -> list[Json]:
    """Messages in a dead-letter queue, each for another reason."""

    async def refuse(message: fanferro.Message[Order]) -> None:
        if message.id == "rejected":
            raise fanferro.Reject("no such customer")
        raise ValueError("the handler's error, with ☃")

    async def unread(message: fanferro.Message[Shipment]) -> None:
        raise AssertionError("it cannot be decoded")

    async with setup.client() as client:
        dead = client.queue(name("dead-dlq"))
        queue = client.queue(name("dead"), dead_letter=fanferro.DeadLetterQueue(dead.name))
        router = fanferro.Router()
        router.add(refuse, Order)
        router.add(unread, Shipment)
        await queue.send(ORDER, id="failed", **FULL)
        await queue.send(ORDER, id="rejected", envelope=CloudEvents())
        await queue.send({"not": "a shipment"}, id="undecodable", type="upgrades.shipment.v1")
        await queue.send({"a": 1}, id="unroutable", type="upgrades.unknown.v1")
        consumer = client.consumer(queue, router, wait_time=1, retry=fanferro.RetryPolicy(max_attempts=1))
        await consumer.run_until_idle(idle_for=1.0)
        return await letters_of(dead)


async def letters_of(dead: fanferro.Queue) -> list[Json]:
    letters = await dead.peek(100)
    seen = [
        {"source": letter.source, "info": history(info), "attributes": sorted(letter.attributes)}
        for letter in letters
        if (info := letter.dead_letter_info) is not None
    ]
    return sorted(seen, key=lambda letter: str(letter["info"]["message_id"]))


async def dig_out(setup: Setup, name: Callable[[str], str]) -> Json:
    """Looks at another version's dead letters, deletes some by type and brings the others back."""
    async with setup.client() as client:
        dead = client.queue(name("dead-dlq"))
        found: Json = {"letters": await letters_of(dead), "deleted": 1}
        if hasattr(dead, "delete_messages"):  # since 0.11.0
            found["deleted"] = (await dead.delete_messages(types=["upgrades.unknown.v1"])).deleted
            by_type = await dead.redrive(types=[Order], reason="no such customer")
            found["by type"] = by_type.moved
        moved = await dead.redrive()
        found |= {"left": len(moved.not_moved), "moved": moved.moved + found.get("by type", 0)}
    return found


async def prepare_rows(setup: Setup, name: Callable[[str], str], *, rows: int = 0) -> None:
    """Prepared messages as JSON, and in a ``SqliteOutbox`` where the version has one."""
    file = setup.folder / f"{name('outbox')}.json"
    async with setup.client(large_payloads=setup.payloads(), source="upgrades") as offloading, setup.client() as client:
        prepared = []
        for case in cases():
            queue = (client if case.offload is None else offloading).queue(name("outbox"))
            if case.prepared:
                prepared.append(await queue.prepare(case.body, id=case.name, delay=0, **case.options))
        fifo, topic = client.queue(name("outbox") + ".fifo"), client.topic(name("outbox-topic"))
        client.subscription(topic, name("outbox"))
        await client.provision()
        prepared.append(await topic.prepare(ORDER, id="topic", sns_subject="Hi", **FULL))
        prepared += [await fifo.prepare({"n": n}, id=f"fifo-{n}", group_id=f"g{n % 2}") for n in range(10)]
        file.write_text(json.dumps([message.to_json() for message in prepared]), encoding="utf-8")
        if not hasattr(fanferro.outbox, "SqliteOutbox"):  # since 0.11.0
            return
        outbox = fanferro.outbox.SqliteOutbox(setup.folder / f"{name('outbox')}.db", lease=3.0)
        await outbox.create_table()
        with contextlib.closing(sqlite3.connect(outbox.path)) as connection, connection:
            for message in prepared:
                outbox.add(connection, message)
        held = {record.id: record for record in await outbox.claim_batch(100)}
        await outbox.mark_failed(held.pop("raw dict"), RuntimeError("out for a moment"))
        await outbox.mark_abandoned(held.pop("raw list"), RuntimeError("given up"))
        # The rest stays claimed, as by a relay that was killed: the lease ends it.


async def relay_rows(setup: Setup, name: Callable[[str], str]) -> Json:
    """Sends another version's prepared messages: from their JSON to one queue, by a relay to the same later."""
    texts = json.loads((setup.folder / f"{name('outbox')}.json").read_text(encoding="utf-8"))
    refused = []
    async with setup.client(large_payloads=setup.payloads()) as offloading, setup.client() as client:
        for text in texts:
            identifier = json.loads(text)["message_id"]
            try:
                message = fanferro.PreparedMessage.from_json(text)
                await (offloading if "offloaded" in identifier else client).publish_prepared(message)
            except Exception as error:  # noqa: BLE001 - reported
                refused.append(f"{identifier}: {type(error).__name__}: {error}")
    found: Json = {"refused": refused, "json": await read_all(setup, name("outbox"))}
    found["json fifo"] = (await read_all(setup, name("outbox") + ".fifo"))["order"]
    database = setup.folder / f"{name('outbox')}.db"
    if not database.exists() or not hasattr(fanferro.outbox, "SqliteOutbox"):
        return found
    outbox = fanferro.outbox.SqliteOutbox(database)
    async with setup.client(large_payloads=setup.payloads()) as client:
        relay = OutboxRelay(client, outbox, batch_size=20)
        until = time.monotonic() + 20
        while left(database) and time.monotonic() < until:
            if not await relay.run_once():
                await asyncio.sleep(0.2)
    found["left"] = left(database)
    found["relay"] = await read_all(setup, name("outbox"))
    return found


def left(database: Path) -> int:
    with contextlib.closing(sqlite3.connect(database, timeout=30)) as connection:
        return connection.execute("SELECT count(*) FROM outbox WHERE abandoned = 0").fetchone()[0]


class SqliteKeys:
    """An idempotency store in a file, as two versions of a service share one."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._do("CREATE TABLE IF NOT EXISTS keys (key TEXT PRIMARY KEY, state TEXT, until REAL)")

    def _do(self, statement: str, *values: Any) -> list[Any]:
        with contextlib.closing(sqlite3.connect(self.path, timeout=30)) as connection, connection:
            return connection.execute(statement, values).fetchall()

    async def claim(self, key: str, *, lock_ttl: float) -> Claim:
        rows = self._do("SELECT state FROM keys WHERE key = ? AND until > ?", key, time.time())
        if rows:
            return Claim(rows[0][0])
        self._do("REPLACE INTO keys VALUES (?, 'in_progress', ?)", key, time.time() + lock_ttl)
        return Claim.ACQUIRED

    async def complete(self, key: str, *, ttl: float) -> None:
        self._do("REPLACE INTO keys VALUES (?, 'completed', ?)", key, time.time() + ttl)

    async def release(self, key: str) -> None:
        self._do("DELETE FROM keys WHERE key = ?", key)


class NoKeys(SqliteKeys):
    """An idempotency store that is out."""

    async def claim(self, key: str, *, lock_ttl: float) -> Claim:
        raise ConnectionError("the store is out")


FOREIGN = Raw(content_type_attribute=None, type_attribute=None, id_attribute=None)  # as from boto3 or an AWS service
WAYS = ("plain", "wrapped")


async def send_back(client: fanferro.Client, queue: fanferro.Queue) -> Json:
    """Receives the one message of a queue and sends a copy of it back: what a handler that takes any type sees."""
    seen: list[Json] = []
    copied = asyncio.Event()
    client.on("message.requeued", lambda _event: copied.set())

    async def fail(message: fanferro.Message[Any]) -> None:
        seen.append(copy_view(message))
        raise RuntimeError("the handler fails")

    # Long enough for the consumer to stop before the copy arrives.
    retry = fanferro.RetryPolicy(max_attempts=5, strategy="requeue", backoff=fanferro.Backoff.constant(4))
    consumer = client.consumer(queue, fail, wait_time=1, retry=retry)
    await consumer.start()
    with contextlib.suppress(TimeoutError):  # reported by what is missing
        await asyncio.wait_for(copied.wait(), 20)
    await consumer.stop()
    return seen[0] if len(seen) == 1 else {"received": seen}


def copy_view(message: fanferro.Message[Any]) -> Json:
    topic = (message.topic_arn or "").rpartition(":")[2]
    return {"body": readable(message.data), "topic": topic, "attempt": message.attempt, "id": message.id}


async def pass_on(setup: Setup, name: Callable[[str], str], *, send: bool) -> Json:
    """A message without a publisher's id, sent by the version that writes if ``send``: received and sent back."""

    async def one(way: str) -> Json:
        async with setup.client() as client:
            queue, topic = client.queue(name(f"copies-{way}")), client.topic(name("copies-topic"))
            if way == "wrapped":
                client.subscription(topic, queue, raw_message_delivery=False)
            await client.provision()
            if send:
                await (topic.publish if way == "wrapped" else queue.send)({"n": 1}, envelope=FOREIGN)
            return await send_back(client, queue)

    return dict(zip(WAYS, await asyncio.gather(*(one(way) for way in WAYS)), strict=True))


async def last_copies(setup: Setup, name: Callable[[str], str]) -> Json:
    """What the version that wrote them sees of the copies that the other one sent back."""

    async def one(way: str) -> list[Json]:
        seen: list[Json] = []

        async def handle(message: fanferro.Message[Any]) -> None:
            seen.append(copy_view(message))

        async with setup.client() as client:
            queue = client.queue(name(f"copies-{way}"))
            await client.consumer(queue, handle, wait_time=1).run_until_idle(idle_for=1.0, pending=True, timeout=30)
        return seen

    return dict(zip(WAYS, await asyncio.gather(*(one(way) for way in WAYS)), strict=True))


STRATEGIES = {"visibility": "visibility", "requeue": "requeue", "store-out": "visibility", "store-out-copy": "requeue"}


IDS = {"short id": "o-1", "text id": "å☃ 1", "long id": "long-" + "x" * 300}


async def process(setup: Setup, name: Callable[[str], str]) -> list[str]:
    """Sends the same messages and processes those that no version has: which ones."""
    store = SqliteKeys(setup.folder / f"{name('keys')}.db")
    reader = Reader()
    async with setup.client(consume_middleware=[idempotent(store)]) as client:
        queue = client.queue(name("idempotent"))
        for identifier in IDS.values():
            await queue.send({"a": 1}, id=identifier)
        await client.consumer(queue, reader.router, wait_time=1).run_until_idle(idle_for=1.0)
    return [what for what, identifier in IDS.items() if identifier in reader.seen]


async def subscribe(
    setup: Setup, name: Callable[[str], str], topics: Sequence[str], *, prune: bool = False
) -> list[Any]:
    """Subscribes a queue to topics, as each version does at its start. Returns what it found or changed."""
    async with setup.client(auto_provision=False) as client:
        queue = client.queue(name("policy"))
        for topic in topics:
            client.subscription(client.topic(name(f"policy-{topic}")), queue)
        reports = await client.provision()
        if prune and hasattr(queue, "prune_topic_permissions"):  # since 0.11.0
            await queue.prune_topic_permissions()
        return [
            [report.name, report.status, [str(drift) for drift in report.drift], list(report.actions)]
            for report in reports
            if isinstance(report, fanferro.ProvisioningReport)
        ]


async def unsubscribe(setup: Setup, name: Callable[[str], str], topic: str) -> None:
    async with setup.client(auto_provision=False) as client:
        subscription = client.subscription(client.topic(name(f"policy-{topic}")), client.queue(name("policy")))
        await subscription.resolve()
        await subscription.delete()


async def delivered(setup: Setup, name: Callable[[str], str], topics: Sequence[str], when: str) -> list[str]:
    """From which topics a message arrives in the queue."""
    async with setup.client(auto_provision=False, provisioning=fanferro.Provisioning.existing()) as client:
        for topic in topics:
            await client.topic(name(f"policy-{topic}")).publish({"from": topic}, id=f"{when} {topic}")
        reader = Reader()
        queue = client.queue(name("policy"))
        await client.consumer(queue, reader.router, wait_time=1).run_until_idle(idle_for=1.0)
    return sorted(reader.order)


async def step_write(setup: Setup) -> Json:
    found: Json = {}
    for other, name in setup.pairs(written=True):
        await send_cases(setup, name)
        await prepare_rows(setup, name)
        letters, processed, copies, _, _ = await asyncio.gather(
            bury(setup, name), process(setup, name), pass_on(setup, name, send=True),
            subscribe(setup, name, ["a", "b"]), fail_once(setup, name),
        )  # fmt: skip
        found[other] = {"letters": letters, "processed": processed, "copies": copies}
    return found


async def step_read(setup: Setup) -> Json:
    found: Json = {}

    async def read(other: str, name: Callable[[str], str]) -> None:
        queues = [name(what) for what in ("messages", "raw", "wrapped")]
        reads = asyncio.gather(*(read_all(setup, queue) for queue in [*queues, *(f"{queue}.fifo" for queue in queues)]))
        rest = asyncio.gather(
            fail_again(setup, name), dig_out(setup, name), relay_rows(setup, name), process(setup, name),
            subscribe(setup, name, ["a", "b"]), pass_on(setup, name, send=False),
        )  # fmt: skip
        messages, raw, wrapped, *fifo = await reads
        retries, dead, outbox, processed, reports, copies = await rest
        await subscribe(setup, name, ["a", "b", "c"])
        found[other] = {
            "messages": messages, "raw": raw, "wrapped": wrapped, "retries": retries,
            "fifo": dict(zip(("messages", "raw", "wrapped"), (queue["order"] for queue in fifo), strict=True)),
            "dead": dead, "outbox": outbox, "processed": processed, "reports": reports,
            "copies": copies,
        }  # fmt: skip

    await asyncio.gather(*(read(other, name) for other, name in setup.pairs(written=False)))
    return found


async def step_return(setup: Setup) -> Json:
    """The version that wrote again: a rollback, or the pods that are not replaced yet."""
    found: Json = {}

    async def come_back(other: str, name: Callable[[str], str]) -> None:
        redriven, both, copies = await asyncio.gather(
            read_all(setup, name("dead"), retry=fanferro.RetryPolicy(max_attempts=1)),
            delivered(setup, name, ["a", "b", "c"], "both"),
            last_copies(setup, name),
        )
        await subscribe(setup, name, ["a", "b"])
        await unsubscribe(setup, name, "b")
        await subscribe(setup, name, ["a"], prune=True)
        found[other] = {
            "redriven": redriven,
            "copies": copies,
            "both": both,
            "after": await delivered(setup, name, ["a", "b", "c"], "after"),
        }

    await asyncio.gather(*(come_back(other, name) for other, name in setup.pairs(written=True)))
    return found


ROWS = 150


async def step_fill(setup: Setup) -> Json:
    """Many rows for each pair of relays that share a table."""
    for _, name in setup.pairs(written=True):
        if not hasattr(fanferro.outbox, "SqliteOutbox"):
            continue
        outbox = fanferro.outbox.SqliteOutbox(setup.folder / f"{name('shared')}.db")
        await outbox.create_table()
        async with setup.client() as client:
            queue, fifo = client.queue(name("shared")), client.queue(name("shared") + ".fifo")
            rows = []
            for n in range(ROWS):
                rows.append(await queue.prepare({"n": n}, id=f"s{n}"))
                rows.append(await fifo.prepare({"n": n}, id=f"f{n}", group_id=f"g{n % 2}"))
        with contextlib.closing(sqlite3.connect(outbox.path)) as connection, connection:
            for row in rows:
                outbox.add(connection, row)
    return {}


async def step_share(setup: Setup) -> Json:
    """Runs a relay on every table this version shares with another, at the same time as the other does."""
    published: dict[str, int] = {}

    async def relay(name: Callable[[str], str]) -> None:
        database = setup.folder / f"{name('shared')}.db"
        if not database.exists() or not hasattr(fanferro.outbox, "SqliteOutbox"):
            return
        async with setup.client() as client:
            send = client.publish_prepared

            async def slowly(message: fanferro.PreparedMessage) -> Any:
                # A record of a FIFO group overtakes the one before it only when a relay takes its time.
                await asyncio.sleep(random.uniform(0, 0.03))
                return await send(message)

            client.publish_prepared = slowly  # type: ignore[method-assign]
            worker = OutboxRelay(client, fanferro.outbox.SqliteOutbox(database), batch_size=5, poll_interval=0.05)
            until = time.monotonic() + 40
            while left(database) and time.monotonic() < until:
                published[name("shared")] = published.get(name("shared"), 0) + await worker.run_once()
                await asyncio.sleep(0.02)

    names = [name for written in (True, False) for _, name in setup.pairs(written=written)]
    (setup.folder / f"{setup.version}.ready").touch()  # one that starts sooner would find the others nothing to do
    while len(list(setup.folder.glob("*.ready"))) < len(setup.versions):  # noqa: ASYNC110 (other processes)
        await asyncio.sleep(0.01)
    await asyncio.gather(*(relay(name) for name in names))
    return published


async def step_count(setup: Setup) -> Json:
    """What the relays that shared a table published."""
    found: Json = {}

    async def count(other: str, name: Callable[[str], str]) -> None:
        database = setup.folder / f"{name('shared')}.db"
        if database.exists():
            standard, fifo = await asyncio.gather(
                read_all(setup, name("shared")), read_all(setup, name("shared") + ".fifo", ordering="fifo")
            )
            found[other] = {"standard": standard["order"], "fifo": fifo["order"], "left": left(database)}

    await asyncio.gather(*(count(other, name) for other, name in setup.pairs(written=False)))
    return found


PREPARED = ("raw dict", "raw bytes", "raw full", "cloudevents full", "tomodachi json")


async def step_sample(setup: Setup) -> Json:
    """What this version writes on the memory broker, and how it reads that."""
    broker = fanferro.MemoryBroker()

    def client(**options: Any) -> fanferro.Client:
        fetch = fanferro.PayloadFetch(allowed_buckets=[setup.bucket])
        accept = [TomodachiJSON(), TomodachiProtobuf(), METADATA, *default_envelopes()]
        return fanferro.testing.memory_client(
            broker=broker, accept_envelopes=accept, payload_fetch=fetch, source="upgrades", **options
        )

    async def stored(queue: fanferro.Queue) -> Json:
        (message,) = await fanferro.testing.peek(queue)
        return {
            "body": message.body,
            "attributes": {
                name: [value.data_type, plain(value.value)] for name, value in message.raw_attributes.items()
            },
        }

    found: Json = {"version": fanferro.__version__, "messages": {}, "prepared": {}}

    async def record(number: int, case: Case) -> None:
        plainly, offloading = client(), client(large_payloads=setup.payloads(**(case.offload or {})))
        async with plainly, offloading:
            sample: Json = {}
            queue = plainly.queue(f"plain-{number}")
            if case.offload is not None:
                queue = offloading.queue(f"offloaded-{number}")
            row = await queue.prepare(case.body, id=case.name, **case.options)
            if case.offload is not None:
                body = row.wire.body  # what goes to S3
                sample["object"] = plain(body) if row.wire.body_text is None else body.decode()
            elif case.name in PREPARED:
                found["prepared"][case.name] = row.to_json()
            await (plainly if case.offload is None else offloading).publish_prepared(row)
            sample |= await stored(queue)
            reader = Reader()
            await queue.consumer(reader.router).run_until_idle()
            (sample["reads"],) = reader.seen.values()
            found["messages"][case.name] = sample

    # A URL ends with its signature, which differs with each run.
    recorded = [case for case in cases() if not any(word in case.name for word in ("URL", "both", "300"))]
    await asyncio.gather(*(record(number, case) for number, case in enumerate(recorded)))
    async with client() as buried:
        dead = buried.queue("dead-dlq")
        queue = buried.queue("dead", dead_letter=fanferro.DeadLetterQueue(dead.name))
        await queue.send(ORDER, id="failed")
        retry = fanferro.RetryPolicy(max_attempts=2, strategy="requeue", backoff=fanferro.Backoff.immediate())
        await queue.consumer(Reader(fail=True).router, retry=retry).run_until_idle(pending=True)
        (letter,) = await dead.peek()
        assert letter.dead_letter_info is not None
        found["dead letter"] = {**await stored(dead), "reads": history(letter.dead_letter_info)}
    if hasattr(fanferro.outbox, "SqliteOutbox"):
        outbox = fanferro.outbox.SqliteOutbox(setup.folder / f"sample-{setup.version}.db")
        await outbox.create_table()
        with contextlib.closing(sqlite3.connect(outbox.path)) as connection:
            for name in ("raw dict", "raw bytes"):
                outbox.add(connection, fanferro.PreparedMessage.from_json(found["prepared"][name]))
            connection.commit()
            found["outbox"] = [line for line in connection.iterdump() if "sqlite_sequence" not in line]
    return found


def plain(value: Any) -> Any:
    return {"base64": base64.b64encode(value).decode()} if isinstance(value, bytes) else str(value)


STEPS: Mapping[str, Callable[[Setup], Coroutine[Any, Any, Json]]] = {
    "write": step_write, "read": step_read, "return": step_return, "fill": step_fill, "share": step_share,
    "count": step_count, "sample": step_sample,
}  # fmt: skip

# ---------------------------------------------------------------------------- `run`: only on the checkout


@dataclasses.dataclass
class Findings:
    """What differs, and how many comparisons there were."""

    compared: Counter[str] = dataclasses.field(default_factory=Counter)
    unknown: list[str] = dataclasses.field(default_factory=list)
    known: Counter[str] = dataclasses.field(default_factory=Counter)

    def check(self, writer: str, reader: str, what: str, expected: object, found: object) -> None:
        """Notes a difference between what ``reader`` made of what ``writer`` wrote and what it should."""
        self.compared[what.split(":")[0]] += 1
        if expected != found:
            self.differs(writer, reader, what, f"expected {short(expected)}, found {short(found)}")

    def differs(self, writer: str, reader: str, what: str, details: str) -> None:
        for writers, readers, known, why in KNOWN:
            versions = re.fullmatch(writers, writer) and re.fullmatch(readers, reader)
            if versions and re.fullmatch(known, f"{what}: {details}"):
                self.known[f"{writer} -> {reader}: {why}"] += 1
                return
        self.unknown.append(f"{writer} -> {reader}: {what}: {details}")


def short(value: object) -> str:
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, sort_keys=True)
    return text if len(text) < 400 else f"{text[:300]} … {text[-80:]}"


def compare_reads(findings: Findings, writer: str, reader: str, what: str, reference: Json, found: Json) -> None:
    """``found``, what ``reader`` saw of a queue, against what the writer's own version saw of the same messages."""
    missing = 0
    for case, expected in reference["seen"].items():
        seen = found["seen"].get(case)
        missing += seen is None
        for field, value in expected.items() if seen is not None else ():
            if seen[field] != value:
                findings.differs(
                    writer, reader, f"{what}: {case}", f"{field}: {short(value)} became {short(seen[field])}"
                )
        findings.check(
            writer, reader, f"{what}: {case}", "read", "read" if seen is not None else f"refused {found['refused']}"
        )
    for case in found["seen"].keys() - reference["seen"].keys():
        findings.differs(writer, reader, f"{what}: {case}", "nobody expected it")
    # What cannot be read is not lost, and somebody is told.
    lost = [len(found["refused"]) - len(reference["refused"]), found["dead"] - reference["dead"]]
    findings.check(
        writer, reader, f"{what}: refused messages are dead-lettered, with an event", [missing, missing], lost
    )


def judge(versions: Sequence[str], results: Mapping[str, Mapping[str, Json]]) -> Findings:
    findings = Findings()
    check = findings.check
    for writer in versions:
        own, written = results["read"][writer][writer], results["write"][writer]
        for case in ("messages", "raw", "wrapped"):
            check(writer, writer, f"{case}: every case is read by its own version", [], own[case]["refused"])
        # Each version is compared with what the writer's own reads: that has to be all of it, or nothing is compared.
        sent = [case for case in cases() if not (writer.startswith("0.10.") and case.name == "raw 30 attributes")]
        through = sum(case.through_topic for case in sent)
        for case, count in (("messages", len(sent)), ("raw", through), ("wrapped", through)):
            check(writer, writer, f"{case}: every case arrives", count, len(own[case]["seen"]))
        prepared = sum(case.prepared for case in sent) + 1  # and one to a topic
        check(writer, writer, "outbox: every case arrives", prepared, len(own["outbox"]["json"]["seen"]))
        for before in versions[: versions.index(writer)][-1:]:  # a version may write more, but nothing less
            earlier = results["read"][before][before]
            for of, now, then in (*((case, own[case], earlier[case]) for case in ("messages", "raw", "wrapped")),
                                  ("outbox", own["outbox"]["json"], earlier["outbox"]["json"])):  # fmt: skip
                for case, expected in then["seen"].items():
                    check(before, writer, f"{of}: {case}: written alike", expected, now["seen"].get(case))
        for reader in versions:
            seen, back = results["read"][reader][writer], results["return"][writer][reader]
            for case in ("messages", "raw", "wrapped"):
                compare_reads(findings, writer, reader, case, own[case], seen[case])
            for group in (0, 1):
                order = [f"fifo-{n}" for n in range(10) if n % 2 == group]
                for what, names in [*seen["fifo"].items(), ("outbox", seen["outbox"]["json fifo"])]:
                    check(writer, reader, f"{what}: order in a FIFO group", order, [n for n in names if n in order])
            for strategy in STRATEGIES:
                again = seen["retries"][strategy]
                check(writer, reader, f"retries: {strategy}: what the second attempt sees",
                      own["retries"][strategy]["seen"], again["seen"])  # fmt: skip
                check(
                    writer, reader, f"retries: {strategy}: attempt", [2], [v["attempt"] for v in again["seen"].values()]
                )
                queue = f"retry-{strategy}-{slug(writer)}-{slug(reader)}"
                names = {"queue": queue, "source": f"arn:aws:sqs:us-east-1:000000000000:{queue}"}
                expected = [letter | names for letter in own["retries"][strategy]["letters"]]
                check(writer, reader, f"retries: {strategy}: history", expected, again["letters"])
                check(writer, reader, f"retries: {strategy}: one dead letter", 1, len(again["letters"]))
            check(writer, reader, "dead letters: history", written[reader]["letters"], seen["dead"]["letters"])
            check(writer, reader, "dead letters: four are there", 4, len(seen["dead"]["letters"]))
            deletes = "deleted" in seen["dead"] and "by type" in seen["dead"]
            check(writer, reader, "dead letters: redriven, or deleted by type", [3 if deletes else 4, 0, 1],
                  [seen["dead"][key] for key in ("moved", "left", "deleted")])  # fmt: skip
            redriven = back["redriven"]
            check(writer, reader, "dead letters: read after the redrive", ["failed", "rejected"],
                  sorted(set(redriven["seen"]) - {"unroutable"}))  # fmt: skip
            check(writer, reader, "dead letters: a redriven message begins again", {1},
                  {v["attempt"] for v in redriven["seen"].values()})  # fmt: skip
            check(writer, reader, "dead letters: the undecodable one comes back to it", 1, redriven["dead"])
            compare_copies(findings, writer, reader, written[reader]["copies"], seen["copies"], back["copies"])
            compare_outbox(findings, writer, reader, own["outbox"], seen["outbox"])
            for what in IDS:
                check(writer, reader, f"idempotency: {what} is processed", True, what in written[reader]["processed"])
                check(writer, reader, f"idempotency: {what} is not processed twice", False, what in seen["processed"])
            changes = [report for report in seen["reports"] if report[2] or report[1] in ("created", "updated")]
            check(writer, reader, "policies: nothing to change", [], changes)
            check(writer, reader, "policies: every topic delivers", ["both a", "both b", "both c"], back["both"])
            # A version from before the list of topics (#507) leaves the permission of a topic it unsubscribes.
            check(writer, reader, "policies: the topics that stay still deliver", ["after a", "after c"], back["after"])
            shared = results["count"][reader].get(writer)
            if shared is not None and results["share"][reader]:  # 0.10.1 has no SqliteOutbox
                check(writer, reader, "shared table: no row is left", 0, shared["left"])
                parts = [
                    results["share"][version].get(f"shared-{slug(writer)}-{slug(reader)}", 0)
                    for version in (writer, reader)
                ]
                check(writer, reader, "shared table: both relays publish", True, min(parts) >= ROWS // 10)
                check(writer, reader, "shared table: each row is published once", {f"s{n}": 1 for n in range(ROWS)},
                      dict(sorted(Counter(shared["standard"]).items(), key=lambda item: int(item[0][1:]))))  # fmt: skip
                for group in range(2):
                    order = [f"f{n}" for n in range(ROWS) if n % 2 == group]
                    check(writer, reader, "shared table: order in a FIFO group", order,
                          [n for n in shared["fifo"] if n in order])  # fmt: skip
    return findings


def reads_first_id(version: str) -> bool:
    return not re.fullmatch(BEFORE_0_15, version)


def names_first_id(version: str, way: str) -> bool:
    """Whether a version's copies name the first SQS id: in 0.15 not beside a notification of SNS."""
    return bool(re.fullmatch(SINCE_0_16, version)) or (reads_first_id(version) and way == "plain")


def compare_copies(findings: Findings, writer: str, reader: str, first: Json, second: Json, last: Json) -> None:
    """A message without a publisher's id that went back as a copy twice: by ``writer``, by ``reader``."""
    for way in WAYS:
        topic = f"copies-topic-{slug(writer)}-{slug(reader)}" if way == "wrapped" else ""
        expected = {"body": readable(b'{"n":1}'), "topic": topic}
        seen = [first[way], second[way], *last[way]]
        for attempt, message in enumerate(seen, 1):
            message = dict(message)
            message.pop("id", None)  # each version reads what it knows of
            findings.check(
                writer, reader, f"copies: {way}: receive {attempt}", expected | {"attempt": attempt}, message
            )
        findings.check(writer, reader, f"copies: {way}: how often it is received", 3, len(seen))
        ids = [message.get("id") for message in seen]
        if len(ids) == 3 and reads_first_id(writer):
            # The writer's copy names the id, and a reader that does not know it passes it on. Else the reader's copy
            # names the id of the one that it received.
            known = ids if names_first_id(writer, way) else ids[1:] if names_first_id(reader, way) else []
            if not reads_first_id(reader):
                known = [ids[0], ids[2]] if known else []
            findings.check(writer, reader, f"copies: {way}: message.id stays", min(len(known), 1), len(set(known)))


def compare_outbox(findings: Findings, writer: str, reader: str, own: Json, seen: Json) -> None:
    for refusal in [[text] for text in seen["refused"]] or [[]]:  # one by one: KNOWN excuses one, not the rest
        findings.check(writer, reader, "outbox: every prepared message is accepted", [], refusal)
    refused = [text.partition(":")[0] for text in seen["refused"]]
    sent = {case: value for case, value in own["json"]["seen"].items() if case not in refused}
    compare_reads(findings, writer, reader, "outbox", own["json"] | {"seen": sent}, seen["json"])
    if "relay" not in seen:
        return
    findings.check(writer, reader, "outbox: no row is left", 0, seen["left"])
    # The same messages as from their JSON, but for the row that was given up. MiniStack 1.6.4 loses the trace header of
    # a message in a batch, and binary attributes in PublishBatch.
    expected = {
        case: value | {"trace_header": None} for case, value in own["json"]["seen"].items() if case != "raw list"
    }
    kept = {name: value for name, value in expected["topic"]["attributes"].items() if "Binary" not in value}
    expected["topic"] = expected["topic"] | {"attributes": kept}
    relayed = {**seen["relay"], "refused": [], "dead": 0}
    compare_reads(findings, writer, reader, "outbox relay", {"seen": expected, "refused": [], "dead": 0}, relayed)


def release(version: str) -> str:
    """The number of a release, as the unit tests sort the samples by it (and none of a checkout)."""
    if not re.fullmatch(r"\d+\.\d+\.\d+", version):
        raise argparse.ArgumentTypeError(f"{version!r} is no release such as 0.12.0")
    return version


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").partition("\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="let releases and this checkout read what each other writes")
    run.add_argument(
        "versions", nargs="*", type=release, default=list(RELEASES), metavar="VERSION", help="releases on PyPI"
    )
    sample = commands.add_parser("sample", help="record what a version writes for the unit tests")
    sample.add_argument("versions", nargs="+", metavar="VERSION", type=release, help="a release on PyPI")
    for command in (run, sample):
        command.add_argument(
            "--keep", type=Path, metavar="DIR", help="keep environments and results here, and reuse them"
        )
    step = commands.add_parser("step")  # what a version runs in its own environment
    step.add_argument("name", choices=STEPS)
    step.add_argument("setup")
    options = parser.parse_args(argv)
    if options.command == "step":
        given = json.loads(options.setup)
        setup = Setup(given["version"], given["versions"], given["endpoint"], Path(given["folder"]))
        found = asyncio.run(STEPS[options.name](setup))
        (setup.folder / f"{options.name}-{setup.version}.json").write_text(json.dumps(found), encoding="utf-8")
        return 0
    with contextlib.ExitStack() as stack:
        folder = options.keep or Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="fanferro-upgrades-")))
        folder.mkdir(parents=True, exist_ok=True)
        for stale in [*folder.glob("*.db*"), *folder.glob("*.ready")]:
            stale.unlink()
        ordered = sorted(set(options.versions), key=lambda version: [int(part) for part in version.split(".")])
        pythons = {version: environment(folder / f"env-{version}", version) for version in ordered}
        if options.command == "sample":
            samples = steps(pythons, "sample", folder, "")
            SAMPLES.mkdir(parents=True, exist_ok=True)
            for version, found in samples.items():
                text = json.dumps(found, indent=1, ensure_ascii=False, sort_keys=True)
                (SAMPLES / f"{version}.json").write_text(text + "\n", encoding="utf-8")
                print(f"wrote {(SAMPLES / f'{version}.json').relative_to(ROOT)}")
            return 0
        pythons[MAIN] = Path(sys.executable)
        endpoint = stack.enter_context(ministack(folder))
        results = {name: steps(pythons, name, folder, endpoint) for name in STEPS if name != "sample"}
    findings = judge(list(pythons), results)
    print(f"{findings.compared.total()} comparisons between {', '.join(pythons)}: {dict(findings.compared)}")
    for why, count in sorted(findings.known.items()):
        print(f"known  {why} ({count})")
    for text in findings.unknown:
        print(f"FAULT  {text}")
    return 1 if findings.unknown else 0


def environment(folder: Path, version: str) -> Path:
    """An environment with a release from PyPI and the libraries of this one: its Python."""
    python = folder / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    if not python.exists():
        libraries = [f"fanferro=={version}", "pydantic", "msgspec", "protobuf"]
        subprocess.run(["uv", "venv", "-q", "--python", "3.13", str(folder)], check=True)
        subprocess.run(["uv", "pip", "install", "-q", "--python", str(python), *libraries], check=True)
    return python


def steps(pythons: Mapping[str, Path], name: str, folder: Path, endpoint: str) -> dict[str, Json]:
    """Runs a step on every version at the same time."""

    def one(version: str) -> Json:
        setup = {"version": version, "versions": list(pythons), "endpoint": endpoint, "folder": str(folder)}
        # Isolated, so that the release is imported rather than this checkout.
        command = [str(pythons[version]), "-I", __file__, "step", name, json.dumps(setup)]
        log = folder / f"{name}-{version}.log"
        with log.open("wb") as output:
            done = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT, timeout=300, check=False)
        if done.returncode:
            raise SystemExit(
                f"{name} failed on {version}:\n{log.read_text(encoding='utf-8', errors='replace')[-5000:]}"
            )
        return json.loads((folder / f"{name}-{version}.json").read_text(encoding="utf-8"))

    started = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor() as pool:
        found = dict(zip(pythons, pool.map(one, pythons), strict=True))
    print(f"{name}: {time.monotonic() - started:.1f} s", file=sys.stderr)
    return found


@contextlib.contextmanager
def ministack(folder: Path) -> Iterator[str]:
    """A MiniStack that evaluates queue policies, as AWS does."""
    executable = shutil.which("ministack") or str(Path(sys.executable).with_name("ministack"))
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    settings = {"GATEWAY_PORT": str(port), "MINISTACK_REGION": "us-east-1", "AUTH": "true"}
    with (folder / "ministack.log").open("wb") as output:
        process = subprocess.Popen([executable], env={**os.environ, **settings}, stdout=output, stderr=output)
    url = f"http://127.0.0.1:{port}"
    try:
        for _ in range(300):
            with contextlib.suppress(OSError), urllib.request.urlopen(f"{url}/_ministack/health", timeout=2):
                break
            time.sleep(0.1)
        yield url
    finally:
        process.kill()  # its state is not needed any more
        process.wait()


if __name__ == "__main__":
    sys.exit(main())
