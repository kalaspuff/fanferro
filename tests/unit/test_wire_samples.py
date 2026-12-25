"""What released versions of fanferro put on the wire is still read, and still written.

``scripts/check_upgrades.py sample VERSION`` recorded each file of ``tests/samples/wire`` with that version: messages in
every envelope and codec, offloaded payloads, a dead letter, prepared messages and the rows of a ``SqliteOutbox``.
A sample is never edited: a version that is out there goes on writing it. ``check_upgrades.py run`` lets the versions
themselves read each other's messages, before a release.
"""

from __future__ import annotations

import base64
import contextlib
import json
import re
import sqlite3
from pathlib import Path
from typing import Any

import pytest

import fanferro
from fanferro.aws_lambda import sqs_handler
from fanferro.envelopes import default_envelopes
from fanferro.envelopes.compat import TomodachiJSON, TomodachiProtobuf
from fanferro.testing import peek
from tests.unit.test_scripts import load

upgrades = load("check_upgrades")
SAMPLES = {path.stem: json.loads(path.read_text(encoding="utf-8")) for path in sorted(upgrades.SAMPLES.glob("*.json"))}
VERSIONS = sorted(SAMPLES, key=lambda version: [int(part) for part in version.split(".")])
LATEST = VERSIONS[-1]
CHANGED: dict[str, str] = {}
"""Cases that are written in another way than by the latest release, and why."""
BUCKET = "upgrades-payloads"


def _attributes(sample: dict[str, Any]) -> dict[str, fanferro.AttributeValue]:
    return {
        name: fanferro.AttributeValue(kind, base64.b64decode(value["base64"]) if isinstance(value, dict) else value)
        for name, (kind, value) in sample["attributes"].items()
    }


def _record(sample: dict[str, Any]) -> dict[str, Any]:
    """The message as SQS hands it to a Lambda function: no fanferro wrote this one."""
    attributes = {
        name: {
            "dataType": kind,
            **({"binaryValue": value["base64"]} if isinstance(value, dict) else {"stringValue": value}),
        }
        for name, (kind, value) in sample["attributes"].items()
    }
    system = {"ApproximateReceiveCount": "1", "SentTimestamp": "1796113815250"}
    return {
        "messageId": "11111111-2222-3333-4444-555555555555",
        "receiptHandle": "receipt",
        "body": sample["body"],
        "attributes": system,
        "messageAttributes": attributes,
        "eventSource": "aws:sqs",
        "eventSourceARN": "arn:aws:sqs:us-east-1:000000000000:samples",
        "awsRegion": "us-east-1",
    }


def _client(broker: fanferro.MemoryBroker) -> fanferro.Client:
    return fanferro.testing.memory_client(
        broker=broker,
        accept_envelopes=[TomodachiJSON(), TomodachiProtobuf(), upgrades.METADATA, *default_envelopes()],
        payload_fetch=fanferro.PayloadFetch(allowed_buckets=[BUCKET]),
    )


def _store(broker: fanferro.MemoryBroker, sample: dict[str, Any]) -> None:
    """Puts the payload where the pointer of an offloaded message says."""
    pointer = json.loads(sample["body"])
    key = pointer[1]["s3Key"] if isinstance(pointer, list) else pointer["key"]
    stored = sample["object"]
    broker.put_object(BUCKET, key, base64.b64decode(stored["base64"]) if isinstance(stored, dict) else stored.encode())


@pytest.mark.parametrize("version", VERSIONS)
async def test_messages_of_a_released_version_are_read(version: str) -> None:
    broker = fanferro.MemoryBroker()
    broker.create_bucket(BUCKET)
    messages = SAMPLES[version]["messages"]
    assert len(messages) > 40

    async with _client(broker) as client:
        await client.queue("samples").resolve()
        for case, sample in messages.items():
            if "object" in sample:
                _store(broker, sample)
            reader = upgrades.Reader()
            answer = await sqs_handler(client, reader.router).handle({"Records": [_record(sample)]})
            assert answer == {"batchItemFailures": []}, case
            (found,) = reader.seen.values()
            # The trace header is SQS's, not part of what was recorded.
            assert found | {"trace_header": None} == sample["reads"] | {"trace_header": None}, case


@pytest.mark.parametrize("version", VERSIONS)
async def test_prepared_messages_of_a_released_version_are_sent(version: str) -> None:
    broker = fanferro.MemoryBroker()
    prepared = SAMPLES[version]["prepared"]
    async with _client(broker) as client:
        for number, (case, text) in enumerate(prepared.items()):
            message = fanferro.PreparedMessage.from_json(text)
            queue = client.queue(f"prepared-{number}")
            await queue.resolve()
            destination = {**message.destination, "url": queue.url}
            await client.publish_prepared(
                fanferro.PreparedMessage.from_dict(message.to_dict() | {"destination": destination})
            )
            (stored,) = await peek(queue)
            sample = SAMPLES[version]["messages"][case]
            assert stored.body == sample["body"], case
            assert stored.raw_attributes == _attributes(sample), case


@pytest.mark.parametrize("version", VERSIONS)
def test_dead_letters_of_a_released_version_say_why(version: str) -> None:
    letter = SAMPLES[version]["dead letter"]
    info = fanferro.DeadLetterInfo.from_json(letter["attributes"]["fanferro.dead-letter"][1])
    assert info is not None
    assert upgrades.history(info) == letter["reads"]
    assert (info.reason, info.attempt, info.queue) == ("retries exhausted", 2, "dead")


@pytest.mark.parametrize("version", [version for version in VERSIONS if "outbox" in SAMPLES[version]])
async def test_the_outbox_of_a_released_version_is_relayed_and_filled(version: str, tmp_path: Path) -> None:
    outbox = fanferro.outbox.SqliteOutbox(tmp_path / "outbox.db")
    with contextlib.closing(sqlite3.connect(outbox.path)) as connection:
        connection.executescript("\n".join(SAMPLES[version]["outbox"]))
        await outbox.create_table()
        outbox.add(connection, fanferro.PreparedMessage.from_json(SAMPLES[version]["prepared"]["raw full"]))
        connection.commit()
    records = await outbox.claim_batch(10)
    assert [record.id for record in records] == ["raw dict", "raw bytes", "raw full"]
    await outbox.mark_failed(records[0], RuntimeError("out for a moment"))
    await outbox.mark_published([record.id for record in records[1:]])
    assert [(record.id, record.attempts) for record in await outbox.claim_batch(10)] == [("raw dict", 1)]


def _timeless(text: str) -> str:
    """Without the time of the SNS document that the tomodachi envelopes write for a queue."""
    return re.sub(r'(Timestamp[\\"]+:[\\"]+)[^\\"]+', r"\1", text)


def _unordered(body: str) -> list[int]:
    """The bytes of a protobuf message, in the order of their values: the entries of a map come in any.

    So does the hash of an offloaded payload.
    """
    data = b""
    text = re.sub("[0-9a-f]{64}", "", body)
    if body.startswith('{"Type":'):
        text = json.loads(body)["Message"]
    elif '"data_base64":' in body:
        document = json.loads(body)
        data, text = base64.b64decode(document.pop("data_base64")), json.dumps(document)
    with contextlib.suppress(ValueError):
        return sorted(base64.b64decode(text, validate=True))
    return sorted(text.encode() + data)


async def test_the_wire_format_is_that_of_the_latest_release(tmp_path: Path) -> None:
    """What this version writes is what the latest release did: versions run side by side during a deployment.

    When this fails, the wire format changed. That is a breaking change (AGENTS.md): old versions have to read what is
    written now or refuse it loudly, which ``scripts/check_upgrades.py run`` tells. Name the case in ``CHANGED`` then,
    with the reason, until the next release is recorded.
    """
    found = await upgrades.step_sample(upgrades.Setup("main", ["main"], "", tmp_path))
    latest = SAMPLES[LATEST]
    assert found["messages"].keys() >= latest["messages"].keys()
    for case in latest["messages"].keys() - CHANGED.keys():
        before, now = latest["messages"][case], found["messages"][case]
        assert now["reads"] == before["reads"], case
        assert now["attributes"] == before["attributes"], case
        if case != "tomodachi protobuf compressed":  # which depends on the order, too
            same = _unordered if "protobuf" in case else _timeless
            assert same(now["body"]) == same(before["body"]), case
    for case in latest["prepared"].keys() - CHANGED.keys():
        assert json.loads(_timeless(found["prepared"][case])) == json.loads(_timeless(latest["prepared"][case])), case
    # Copies name the first SQS id in later releases (#670), which earlier versions ignore.
    assert found["dead letter"]["attributes"].keys() == latest["dead letter"]["attributes"].keys() | {"fanferro.sqs-id"}
    then, now = (json.loads(of["dead letter"]["attributes"]["fanferro.dead-letter"][1]) for of in (latest, found))
    assert now.keys() == then.keys()
    tables = [[line for line in of["outbox"] if line.startswith("CREATE")] for of in (latest, found)]
    assert tables[0] == tables[1] != []
