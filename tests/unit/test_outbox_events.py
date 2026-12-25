"""What an OutboxRelay reports: events for hooks and logs, and OpenTelemetry instruments."""

from __future__ import annotations

import asyncio
import contextlib
import sqlite3
from collections.abc import Coroutine, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

import fanferro
from fanferro import outbox as outbox_module
from fanferro.outbox import InMemoryOutbox, OutboxRecord, OutboxRelay, SqliteOutbox
from fanferro.testing import memory_client, wait_for
from tests.helpers import with_size_limit


def _events(client: fanferro.Client) -> list[fanferro.Event]:
    seen: list[fanferro.Event] = []
    client.on("outbox.*", seen.append)
    return seen


class _Failing(InMemoryOutbox):
    """Fails the methods named in ``failing``."""

    def __init__(self) -> None:
        super().__init__()
        self.failing: set[str] = set()

    def _check(self, method: str) -> None:
        if method in self.failing:
            raise sqlite3.OperationalError("database is locked")

    async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
        self._check("claim_batch")
        return await super().claim_batch(limit)

    async def mark_published(self, ids: Sequence[str]) -> None:
        self._check("mark_published")
        await super().mark_published(ids)

    async def mark_abandoned(self, record: OutboxRecord, error: BaseException) -> None:
        self._check("mark_abandoned")
        await super().mark_abandoned(record, error)


async def test_a_refusing_destination_is_reported_once_and_its_recovery_too() -> None:
    client = memory_client()
    seen = _events(client)
    outbox = InMemoryOutbox()
    queue = client.queue("events-refused")
    assert client.broker is not None
    async with client:
        outbox.add(await queue.prepare({"n": 1}))
        relay = OutboxRelay(client, outbox, name="orders")
        with client.broker.fail("sqs:SendMessage", code="AccessDenied", status=403):
            for _ in range(3):
                await relay.run_once()
        assert await relay.run_once() == 1
    refused, recovered = seen
    assert refused.kind is fanferro.EventKind.OUTBOX_DESTINATION_REFUSED
    assert isinstance(refused.exception, fanferro.AccessDeniedError)
    assert dict(refused.fields) == {"relay": "orders", "destination": "events-refused", "kind": "queue"}
    assert recovered.kind is fanferro.EventKind.OUTBOX_DESTINATION_RECOVERED
    assert dict(recovered.fields) == {
        "relay": "orders",
        "destination": "events-refused",
        "kind": "queue",
        "reason": "published",
    }


async def test_a_refusal_that_nothing_waits_for_any_more_is_over(monkeypatch: pytest.MonkeyPatch) -> None:
    client = memory_client()
    seen = _events(client)
    outbox = InMemoryOutbox()
    assert client.broker is not None
    async with client:
        outbox.add(await client.queue("events-forgotten").prepare({"n": 1}))
        relay = OutboxRelay(client, outbox)
        with client.broker.fail("sqs:SendMessage", code="AccessDenied", status=403):
            await relay.run_once()
        outbox._pending.clear()  # an operator gave it up
        monkeypatch.setattr(outbox_module, "_FORGOTTEN_AFTER", -1.0)
        for _ in range(2):
            await relay.run_once()
    assert [event.fields.get("reason") for event in seen] == [None, "nothing waits"]


async def test_a_record_given_up_is_reported_when_the_store_has_it() -> None:
    client = memory_client()
    seen = _events(client)
    outbox = _Failing()
    outbox.failing.add("mark_abandoned")
    queue = client.queue("events-given-up")
    assert client.broker is not None
    async with client:
        prepared = await queue.prepare({"n": 1}, type="orders.placed.v1")
        record = outbox.add(prepared)
        relay = OutboxRelay(client, outbox, max_attempts=2)
        with client.broker.fail("sqs:SendMessage", code="InvalidMessageContents", status=400):
            for _ in range(3):
                await relay.run_once()
            assert [event.kind.value for event in seen] == ["outbox.store_failed"]
            assert seen[0].fields["method"] == "mark_abandoned"
            assert seen[0].fields["record_id"] == record
            outbox.failing.clear()
            await relay.run_once()  # not after as many attempts again
    assert [given_up.id for given_up in outbox.abandoned] == [record]
    abandoned = seen[-1]
    assert abandoned.kind is fanferro.EventKind.OUTBOX_RECORD_ABANDONED
    assert abandoned.exception is not None
    fields = dict(abandoned.fields)
    assert fields.pop("attempt") >= 2
    assert fields == {
        "relay": "outbox",
        "record_id": record,
        "destination": "events-given-up",
        "kind": "queue",
        "message_id": prepared.message_id,
        "message_type": "orders.placed.v1",
    }


async def test_a_failing_store_is_reported_once_a_minute_for_each_method(monkeypatch: pytest.MonkeyPatch) -> None:
    client = memory_client()
    seen = _events(client)
    outbox = _Failing()
    queue = client.queue("events-store")
    async with client:
        outbox.add(await queue.prepare({"n": 1}))
        relay = OutboxRelay(client, outbox)
        outbox.failing.add("claim_batch")
        for _ in range(5):
            with pytest.raises(sqlite3.OperationalError):
                await relay.run_once()
        outbox.failing = {"mark_published"}
        assert await relay.run_once() == 1
        assert await relay.run_once() == 0  # marking again fails too: said once
        assert [(e.fields["method"], e.fields["consecutive_failures"]) for e in seen] == [
            ("claim_batch", 1),
            ("mark_published", 6),
        ]
        assert seen[0].message == "outbox store failed to claim records"
        assert seen[0].fields["store"] == "_Failing"
        assert isinstance(seen[0].exception, sqlite3.OperationalError)
        monkeypatch.setattr(outbox_module, "_REPORTED_EVERY", 0.0)
        outbox.failing = {"claim_batch"}
        with pytest.raises(sqlite3.OperationalError):
            await relay.run_once()
        assert len(seen) == 3


async def test_a_failing_destination_is_reported_once_a_minute(monkeypatch: pytest.MonkeyPatch) -> None:
    now = [1000.0]
    monkeypatch.setattr(outbox_module, "time", SimpleNamespace(monotonic=lambda: now[0]))
    client = memory_client()
    assert client.broker is not None
    failed: list[fanferro.Event] = []
    client.on("publish.failed", failed.append)
    outbox = InMemoryOutbox()

    def told() -> list[str]:
        destinations = sorted(str(event.fields["destination"]) for event in failed)
        failed.clear()
        return destinations

    async with client:
        for name in ("events-down", "events-denied", "events-down.fifo"):
            for n in range(3):
                group = str(n) if name.endswith(".fifo") else None
                outbox.add(await client.queue(name).prepare({"n": n}, group_id=group))
        relay = OutboxRelay(client, outbox, max_attempts=None)
        with (
            client.broker.fail("sqs:SendMessage", code="ServiceUnavailable", status=503, resource="events-down"),
            client.broker.fail("sqs:SendMessage", code="ServiceUnavailable", status=503, resource="events-down.fifo"),
            client.broker.fail("sqs:SendMessage", code="AccessDenied", status=403, resource="events-denied"),
        ):
            for _ in range(11):  # 110 seconds
                await relay.run_once()
                now[0] += 10.0
            assert told() == sorted(["events-down", "events-denied", "events-down.fifo"] * 2)
        with client.broker.fail("sqs:SendMessage", code="InternalError", status=500, resource="events-down"):
            await relay.run_once()
            assert told() == ["events-down"], "another error is news"
            for _ in range(2):  # what the application publishes itself is reported each time
                with pytest.raises(fanferro.FanferroError):
                    await client.publish_prepared(await client.queue("events-down").prepare({"n": 4}))
            assert told() == ["events-down"] * 2


def _failure(service: str = "sqs", category: str = "network") -> fanferro.AwsError:
    error = fanferro.AwsError("no answer")
    vars(error).update(service=service, category=category, kind=category, retryable=True)
    return error


async def test_failures_without_a_code_differ_by_their_category_and_service() -> None:
    client = memory_client()
    async with client:
        prepared = await client.queue("events-q").prepare({"n": 1})
        relay = OutboxRelay(client, InMemoryOutbox())
        failures = [
            (_failure(), True),
            (_failure(), False),
            (_failure(category="timeout"), True),
            (_failure(service="s3"), True),
            (_failure(category="timeout"), False),
            (_failure(service="s3"), False),
        ]
        assert [relay._failure_is_due(prepared, error) for error, _ in failures] == [due for _, due in failures]


async def test_a_relay_remembers_a_bounded_number_of_reports(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(outbox_module, "_MAX_REPORTED", 2)
    client = memory_client()
    async with client:
        prepared = await client.queue("events-q").prepare({"n": 1})
        relay = OutboxRelay(client, InMemoryOutbox())
        for category in ("a", "b", "c"):
            assert relay._failure_is_due(prepared, _failure(category=category))
        assert len(relay._publish_reported) == 2
        assert not relay._failure_is_due(prepared, _failure(category="c")), "the oldest is forgotten first"


@pytest.mark.parametrize("starts_a_task", [False, True], ids=["async-hook", "sync-hook"])
async def test_what_an_event_hook_publishes_is_not_the_relays(starts_a_task: bool) -> None:
    """Its task inherits the relay's context, but the application's failures are reported each time."""
    client = memory_client()
    assert client.broker is not None
    outbox = InMemoryOutbox()
    failed: list[str] = []
    alarms: list[asyncio.Task[None]] = []

    async with client:
        alarm = await client.queue("events-alarm").prepare({"n": 1})
        outbox.add(await client.queue("events-out").prepare({"n": 1}))

        async def raise_alarms(event: fanferro.Event) -> None:
            if event.fields["destination"] == "events-out":
                for _ in range(3):
                    with pytest.raises(fanferro.FanferroError):
                        await client.publish_prepared(alarm)

        client.on("publish.failed", lambda event: failed.append(str(event.fields["destination"])))
        if starts_a_task:
            client.on("publish.failed", lambda event: alarms.append(asyncio.create_task(raise_alarms(event))))
        else:
            client.on("publish.failed", raise_alarms)
        with client.broker.fail("sqs:SendMessage", code="ServiceUnavailable", status=503):
            await OutboxRelay(client, outbox).run_once()
            await wait_for(lambda: failed == ["events-out", *["events-alarm"] * 3], timeout=30)
        await asyncio.gather(*alarms)


async def test_each_record_that_is_refused_for_what_it_is_gets_reported() -> None:
    client = memory_client()
    failed: list[fanferro.Event] = []
    client.on("publish.failed", failed.append)
    outbox = InMemoryOutbox()
    async with client:
        for n in range(2):
            prepared = await client.queue("events-large").prepare({"n": n, "text": "x" * 2000})
            outbox.add(with_size_limit(prepared, 1024))
        relay = OutboxRelay(client, outbox)
        for _ in range(3):
            await relay.run_once()
    assert len(failed) == len({event.fields["message_id"] for event in failed}) == 2


async def test_a_relay_that_ends_for_good_says_so() -> None:
    client = memory_client()
    seen = _events(client)
    outbox = _Failing()
    outbox.failing.add("claim_batch")
    async with client:
        OutboxRelay(client, outbox, poll_interval=0.01, max_store_failures=2)
        with pytest.raises(sqlite3.OperationalError):
            await asyncio.wait_for(client.run(install_signal_handlers=False), 10)
    assert "stops" in seen[-1].message
    assert seen[-1].fields["consecutive_failures"] == 2


async def test_a_relay_that_works_reports_nothing() -> None:
    client = memory_client()
    seen = _events(client)
    outbox = InMemoryOutbox()
    queue = client.queue("events-quiet")
    async with client:
        for n in range(30):
            outbox.add(await queue.prepare({"n": n}))
        assert await OutboxRelay(client, outbox).run_once() == 30
    assert seen == []


def _outbox_metrics(reader: InMemoryMetricReader) -> dict[str, dict[str, Any]]:
    data = reader.get_metrics_data()
    found: dict[str, dict[str, Any]] = {}
    for resource in data.resource_metrics if data is not None else ():
        for scope in resource.scope_metrics:
            for metric in scope.metrics:
                if metric.name.startswith("fanferro.outbox."):
                    points = {str((p.attributes or {})["fanferro.relay"]): p.value for p in metric.data.data_points}  # type: ignore[union-attr]
                    found[metric.name.removeprefix("fanferro.outbox.")] = points
    return found


async def test_opentelemetry_gets_what_waits_and_what_was_given_up() -> None:
    reader = InMemoryMetricReader()
    client = memory_client(telemetry=fanferro.Telemetry(meter_provider=MeterProvider(metric_readers=[reader])))
    outbox = _Failing()
    refused, invalid = client.queue("metrics-refused"), client.queue("metrics-invalid")
    assert client.broker is not None
    async with client:
        outbox.add(await refused.prepare({"n": 1}))
        outbox.add(await invalid.prepare({"n": 1}))
        relay = OutboxRelay(client, outbox, name="orders", poll_interval=0.01, max_attempts=1)
        assert "refusing" not in _outbox_metrics(reader)  # it does not run
        with (
            client.broker.fail("sqs:SendMessage", code="AccessDenied", status=403, resource="metrics-refused"),
            client.broker.fail(
                "sqs:SendMessage", code="InvalidMessageContents", status=400, resource="metrics-invalid"
            ),
        ):
            run = asyncio.create_task(relay.run())
            await wait_for(lambda: bool(relay.health().refusing and outbox.abandoned))
            metrics = _outbox_metrics(reader)
            assert metrics["refusing"] == {"orders": 1}
            assert metrics["abandoned"] == {"orders": 1}
            assert 0 < metrics["oldest_pending_age"]["orders"] < 60
        await wait_for(lambda: not outbox.pending and not relay.health().refusing)
        await wait_for(lambda: relay.health().oldest_pending_at is None)
        assert _outbox_metrics(reader)["oldest_pending_age"] == {"orders": 0}
        outbox.failing.add("claim_batch")
        await wait_for(lambda: _outbox_metrics(reader)["store_failures"]["orders"] >= 1)
        relay.stop()
        await run


async def test_a_store_that_raises_when_called_does_not_end_the_round() -> None:
    class Outbox(InMemoryOutbox):
        def mark_failed(self, record: OutboxRecord, error: BaseException) -> Coroutine[Any, Any, None]:
            raise ConnectionError("the pool is closed")  # no coroutine that raises when awaited

    client = memory_client()
    seen = _events(client)
    outbox = Outbox()
    invalid, good = client.queue("events-invalid"), client.queue("events-good")
    assert client.broker is not None
    async with client:
        outbox.add(await invalid.prepare({"n": 1}))
        for n in range(10):
            outbox.add(await good.prepare({"n": n}))
        relay = OutboxRelay(client, outbox)
        with client.broker.fail(
            "sqs:SendMessage", code="InvalidMessageContents", status=400, resource="events-invalid"
        ):
            assert await relay.run_once() == 10
        assert outbox.claimed == []
    assert [event.fields["method"] for event in seen] == ["mark_failed"]


async def test_a_record_given_up_in_a_round_that_is_cut_off_is_reported(monkeypatch: pytest.MonkeyPatch) -> None:
    class Outbox(InMemoryOutbox):
        async def mark_abandoned(self, record: OutboxRecord, error: BaseException) -> None:
            await super().mark_abandoned(record, error)
            await asyncio.sleep(60)  # it is done, and the relay does not hear of it

    client = memory_client()
    seen = _events(client)
    outbox = Outbox()
    queue = client.queue("events-cut-off")
    assert client.broker is not None
    async with client:
        record = outbox.add(await queue.prepare({"n": 1}))
        relay = OutboxRelay(client, outbox, max_attempts=1, round_timeout=0.2)
        with client.broker.fail("sqs:SendMessage", code="InvalidMessageContents", status=400):
            await relay.run_once()
            assert await relay.run_once() == 0
            assert [event.fields["record_id"] for event in seen] == [record]
            # Somebody relays it again later: that it fails again is news.
            outbox.add(outbox.abandoned.pop().message, record)
            monkeypatch.setattr(outbox_module, "_FORGOTTEN_AFTER", 0.0)
            await relay.run_once()
        assert len(seen) == 2


async def test_a_store_that_cancels_itself_fails_like_any_other() -> None:
    # As a driver does whose pool closes. The round ended there: what it had published was not marked again soon, and
    # went out twice once the claims ran out.
    class Outbox(InMemoryOutbox):
        cancelled = 1

        async def mark_published(self, ids: Sequence[str]) -> None:
            if self.cancelled:
                self.cancelled -= 1
                raise asyncio.CancelledError
            await super().mark_published(ids)

    client = memory_client()
    seen = _events(client)
    outbox = Outbox()
    async with client:
        outbox.add(await client.queue("events-cancelled").prepare({"n": 1}))
        relay = OutboxRelay(client, outbox)
        assert await relay.run_once() == 1
        assert relay.health().consecutive_store_failures == 1
        assert len(outbox.pending) == 1
        assert await relay.run_once() == 0
        assert outbox.pending == []
    (event,) = seen
    assert event.fields["method"] == "mark_published"
    assert "failed to mark 1 published records" in event.message
    assert "CancelledError" in str(event.exception)


async def test_a_bucket_that_recovers_is_not_a_destination_that_does() -> None:
    client = memory_client(large_payloads=fanferro.LargePayloads(bucket="events-payloads", threshold=1000))
    seen = _events(client)
    outbox = InMemoryOutbox()
    queue = client.queue("events-large")
    assert client.broker is not None
    async with client:
        outbox.add(await queue.prepare({"text": "x" * 5000}))
        relay = OutboxRelay(client, outbox, poll_interval=0.01)
        with client.broker.fail("s3:PutObject", code="AccessDenied", status=403):
            await relay.run_once()
            assert list(relay.health().refusing) == ["events-large (large payloads)"]
        with client.broker.fail("sqs:SendMessage", code="AccessDenied", status=403):
            await wait_for(lambda: _round(relay, len(seen) >= 3))
        assert len(outbox.pending) == 1
    assert [event.fields.get("reason", event.kind.value) for event in seen] == [
        "outbox.destination_refused",
        "uploaded",
        "outbox.destination_refused",
    ]


async def test_a_bucket_is_not_blamed_for_a_message_that_sqs_refuses_for_what_it_is() -> None:
    client = memory_client(large_payloads=fanferro.LargePayloads(bucket="events-payloads", threshold=1000))
    seen = _events(client)
    outbox = InMemoryOutbox()
    queue = client.queue("events-uploaded")
    assert client.broker is not None
    async with client:
        outbox.add(await queue.prepare({"text": "x" * 5000}))
        relay = OutboxRelay(client, outbox, poll_interval=0.01, max_attempts=None)
        with client.broker.fail("s3:PutObject", code="AccessDenied", status=403):
            await relay.run_once()
            assert list(relay.health().refusing) == ["events-uploaded (large payloads)"]
        with client.broker.fail("sqs:SendMessage", code="InvalidMessageContents", status=400):
            await wait_for(lambda: _round(relay, not relay.health().refusing))
        assert len(outbox.pending) == 1
        assert relay.health().failing == {}
    assert [event.fields.get("reason", event.kind.value) for event in seen] == [
        "outbox.destination_refused",
        "uploaded",
    ]


async def _round(relay: OutboxRelay, done: bool) -> bool:
    if not done:
        await relay.run_once()
    return done


async def test_a_claim_that_fails_after_marking_failed_is_reported_too() -> None:
    client = memory_client()
    seen = _events(client)
    outbox = _Failing()
    async with client:
        outbox.add(await client.queue("events-both").prepare({"n": 1}))
        relay = OutboxRelay(client, outbox)
        outbox.failing.add("mark_published")
        assert await relay.run_once() == 1
        assert "published again when their claims run out" in seen[0].message
        outbox.failing.add("claim_batch")
        with pytest.raises(sqlite3.OperationalError):
            await relay.run_once()
    assert [event.fields["method"] for event in seen] == ["mark_published", "claim_batch"]


@pytest.mark.parametrize("then", ["holds it", "gives it up", "publishes it"])
@pytest.mark.parametrize("store", ["memory", "sqlite"])
async def test_a_record_that_another_relay_took_over_is_not_reported_as_given_up(
    store: str, then: str, tmp_path: Path
) -> None:
    client = memory_client()
    seen = _events(client)
    assert client.broker is not None
    outbox = InMemoryOutbox(lease=0.05) if store == "memory" else SqliteOutbox(tmp_path / "outbox.db", lease=0.05)
    give_up = outbox.mark_abandoned
    async with client:
        prepared = await client.queue("events-late").prepare({"n": 1})
        if isinstance(outbox, SqliteOutbox):
            await outbox.create_table()
            with contextlib.closing(sqlite3.connect(outbox.path)) as db, db:
                outbox.add(db, prepared)
        else:
            outbox.add(prepared)
        late, other = (OutboxRelay(client, outbox, name=name, max_attempts=1) for name in ("late", "other"))

        async def after_the_claim_ran_out(record: OutboxRecord, error: BaseException) -> bool | None:
            setattr(outbox, "mark_abandoned", give_up)  # noqa: B010 - the other relay's call goes through
            await asyncio.sleep(0.1)
            outbox.lease = 60
            if then == "holds it":
                assert len(await outbox.claim_batch(10)) == 1
            elif then == "gives it up":
                await other.run_once()
            else:
                refusing.__exit__(None, None, None)
                assert await other.run_once() == 1
            return await give_up(record, error)

        setattr(outbox, "mark_abandoned", after_the_claim_ran_out)  # noqa: B010
        with client.broker.fail("sqs:SendMessage", code="InvalidMessageContents", status=400) as refusing:
            await late.run_once()
    reported = [event.fields["relay"] for event in seen if event.kind is fanferro.EventKind.OUTBOX_RECORD_ABANDONED]
    assert reported == (["other"] if then == "gives it up" else [])


async def test_a_store_that_hangs_giving_a_record_up_reports_it_once() -> None:
    class Outbox(InMemoryOutbox):
        async def mark_abandoned(self, record: OutboxRecord, error: BaseException) -> None:
            if hanging:
                await asyncio.sleep(60)
            await super().mark_abandoned(record, error)

    hanging = True
    client = memory_client()
    seen = _events(client)
    outbox = Outbox()
    queue = client.queue("events-hanging")
    assert client.broker is not None
    async with client:
        outbox.add(await queue.prepare({"n": 1}))
        relay = OutboxRelay(client, outbox, max_attempts=2, round_timeout=0.5)
        with client.broker.fail("sqs:SendMessage", code="InvalidMessageContents", status=400):
            for _ in range(4):
                await relay.run_once()
            hanging = False
            for _ in range(2):  # the round after one that waited long leaves the record out
                await relay.run_once()
            assert len(outbox.abandoned) == 1
            assert [event.kind.value for event in seen] == ["outbox.record_abandoned"]


async def test_a_topic_and_a_queue_of_one_name_are_told_apart() -> None:
    # Both refused, and health() and its gauge knew of one; that the topic works again read as if both did.
    client = memory_client()
    seen = _events(client)
    outbox = InMemoryOutbox()
    assert client.broker is not None
    async with client:
        outbox.add(await client.topic("orders").prepare({"n": 1}))
        outbox.add(await client.queue("orders").prepare({"n": 2}))
        relay = OutboxRelay(client, outbox, poll_interval=0.01)
        with client.broker.fail("sqs:SendMessage", code="AccessDenied", status=403):
            with client.broker.fail("sns:Publish", code="AccessDenied", status=403):
                await relay.run_once()
                health = relay.health()
                assert {name: failure.code for name, failure in health.refusing.items()} == {
                    "orders (topic)": "AccessDenied",
                    "orders (queue)": "AccessDenied",
                }
            await wait_for(lambda: _round(relay, len(seen) >= 3))
            assert list(relay.health().refusing) == ["orders"]
    told = [(event.kind.value, event.fields["destination"], event.fields["kind"]) for event in seen]
    assert set(told[:2]) == {  # in any order: both are published at once
        ("outbox.destination_refused", "orders", "topic"),
        ("outbox.destination_refused", "orders", "queue"),
    }
    assert told[2:] == [("outbox.destination_recovered", "orders", "topic")]


async def test_two_topics_of_one_name_are_told_apart_by_their_arns() -> None:
    broker = fanferro.MemoryBroker(account_id="111111111111")
    client = memory_client(broker=broker)
    partner = memory_client(broker=broker, account_id="222222222222")
    outbox = InMemoryOutbox()
    async with client, partner:
        for owner in (client, partner):
            outbox.add(await owner.topic("orders").prepare({"n": 1}))
        relay = OutboxRelay(client, outbox)
        with broker.fail("sns:Publish", code="AccessDenied", status=403):
            await relay.run_once()
        assert set(relay.health().refusing) == {
            "orders (arn:aws:sns:us-east-1:111111111111:orders)",
            "orders (arn:aws:sns:us-east-1:222222222222:orders)",
        }
