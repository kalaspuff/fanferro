"""OutboxRelay.health(): what is live, what is ready, and the probes and client.health() that include relays."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import gc
import json
import time
from collections.abc import AsyncGenerator, Callable, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest

import fanferro
from fanferro import outbox as outbox_module
from fanferro.outbox import InMemoryOutbox, OutboxRecord, OutboxRelay
from fanferro.testing import wait_for


@asynccontextmanager
async def _running(relay: OutboxRelay) -> AsyncGenerator[None]:
    task = asyncio.create_task(relay.run())
    try:
        yield
    finally:
        if isinstance(relay.store, _Store):
            relay.store.hanging.clear()
        task.cancel()
        await asyncio.wait([task])


class _Store(InMemoryOutbox):
    """Fails or hangs in the methods named."""

    def __init__(self) -> None:
        super().__init__()
        self.failing: set[str] = set()
        self.hanging: set[str] = set()

    async def _go(self, method: str) -> None:
        while method in self.hanging:  # noqa: ASYNC110 - a test's store
            await asyncio.sleep(0.01)
        if method in self.failing:
            raise ConnectionError(f"{method}: the database is down")

    async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
        await self._go("claim_batch")
        return await super().claim_batch(limit)

    async def mark_published(self, ids: Sequence[str]) -> None:
        await self._go("mark_published")
        await super().mark_published(ids)

    async def mark_failed(self, record: OutboxRecord, error: BaseException) -> None:
        await self._go("mark_failed")
        await super().mark_failed(record, error)


async def test_a_relay_is_live_but_not_ready_before_and_after_it_runs(memory_client: fanferro.Client) -> None:
    relay = OutboxRelay(memory_client, InMemoryOutbox(), name="invoices")
    async with memory_client:
        assert relay.health().state == relay.state == "created"
        assert relay.health().healthy()
        assert relay.health().not_ready() == ("outbox relay invoices has not started",)
        async with _running(relay):
            await wait_for(lambda: relay.health().last_round_at is not None)
            assert relay.health().ready()
            await wait_for(lambda: relay._waiting_since is None)  # between two rounds
            assert (relay.health().round_gap, relay.health().publish_gap) == (0.0, 0.0)
            relay.stop()
            assert relay.health().not_ready() == ("outbox relay invoices is stopping",)
        assert relay.health().not_ready() == ("outbox relay invoices is stopped",)
        assert relay.health().healthy()


async def test_a_relay_runs_once_at_a_time(memory_client: fanferro.Client) -> None:
    relay = OutboxRelay(memory_client, InMemoryOutbox())
    async with memory_client, _running(relay):
        await asyncio.sleep(0)
        with pytest.raises(RuntimeError, match="already running"):
            await relay.run()
        assert relay.state == "running"


async def test_a_stuck_round_is_not_live(memory_client: fanferro.Client) -> None:
    store = _Store()
    queue = memory_client.queue("health-stuck")
    async with memory_client:
        store.add(await queue.prepare({"n": 1}))
        relay = OutboxRelay(memory_client, store, round_timeout=0.02, poll_interval=0.01)
        store.hanging.add("mark_published")  # which the round_timeout does not cover
        async with _running(relay):
            await wait_for(lambda: relay.health().round_gap > 0.1)
            health = relay.health()
            assert health.healthy()  # with the limit of 60 seconds
            (problem,) = health.problems(max_relay_gap=0.1)
            assert problem.startswith("outbox relay outbox has waited for an answer of _Store or AWS for ")
            assert not health.ready(max_relay_gap=timedelta(milliseconds=100))


def _health(**changes: object) -> fanferro.RelayHealth:
    healthy = fanferro.RelayHealth(
        name="outbox",
        store="SqliteOutbox",
        state="running",
        last_round_at=datetime.now(UTC),
        round_gap=0.0,
        round_timeout=30.0,
        failing={},
        publish_gap=0.0,
        consecutive_store_failures=0,
        last_store_error=None,
        refusing={},
        waiting=0,
        oldest_pending_at=None,
    )
    return dataclasses.replace(healthy, **changes)  # type: ignore[arg-type]


def test_a_call_that_the_relay_gives_up_by_itself_is_not_stuck() -> None:
    assert _health(round_gap=60).healthy()
    assert not _health(round_gap=61).healthy()
    assert _health(round_gap=590, round_timeout=None).healthy()  # the AWS SDK may take minutes to give up
    assert not _health(round_gap=601, round_timeout=None).healthy()
    assert _health(round_gap=61, round_timeout=45).healthy()  # the limit is at least twice the round_timeout
    assert _health(round_gap=61).healthy(max_relay_gap=70)
    assert _health(round_gap=100, store_timeout=30).healthy()  # SqliteOutbox waits as long, up to four times
    assert not _health(round_gap=121, store_timeout=30).healthy()


def test_a_long_outage_of_aws_is_not_ready_but_live() -> None:
    error = fanferro.ThrottledError("Rate exceeded")
    failure = fanferro.RelayFailure._from_error(error, datetime.now(UTC))
    assert _health(publish_gap=60, failing={"orders": failure}).ready()
    health = _health(publish_gap=61, failing={"orders": failure, "billing": failure})
    assert health.healthy()
    assert health.not_ready() == (
        "outbox relay outbox could publish nothing to orders for 61 s (last: ThrottledError)",
    )
    assert health.ready(max_relay_gap=70)


async def test_an_outage_begins_with_the_first_round_that_could_publish_nothing(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = InMemoryOutbox()
    queue = memory_client.queue("health-outage")
    throttled = fanferro.ThrottledError("Rate exceeded")
    throttled.retryable = True  # as raised by the core

    async def fail(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
        raise throttled

    async with memory_client:
        relay = OutboxRelay(memory_client, store)
        store.add(await queue.prepare({"n": 1}))
        with monkeypatch.context() as patched:
            patched.setattr(memory_client, "publish_prepared_batch", fail)
            await relay.run_once()
            await asyncio.sleep(0.05)
            await relay.run_once()
            # Another relay claims the record: an outage is not over because this one finds nothing.
            (held,) = await store.claim_batch(1)
            await relay.run_once()
            assert relay.health().oldest_pending_at is not None
            await store.release([held])
        health = relay.health()
        assert health.publish_gap >= 0.04
        assert health.failing["health-outage"].error_type == "fanferro.errors.ThrottledError"
        await relay.run_once()
        assert relay.health().publish_gap == 0
        assert relay.health().failing == {}


async def test_a_destination_without_records_hides_no_later_outage(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Another relay published what waited for the first: its outage grows no more, the second's does.
    now = time.monotonic()
    monkeypatch.setattr(outbox_module, "time", SimpleNamespace(monotonic=lambda: now, time=time.time, sleep=time.sleep))
    store = InMemoryOutbox()
    first, second = memory_client.queue("health-first"), memory_client.queue("health-second")
    assert memory_client.broker is not None
    async with memory_client:
        relay = OutboxRelay(memory_client, store)
        gone = store.add(await first.prepare({"n": 1}))
        with memory_client.broker.fail("sqs:SendMessage", code="ThrottlingException", status=400):
            await relay.run_once()
            now += 5
            store.add(await second.prepare({"n": 1}))
            await relay.run_once()
            await store.mark_published([gone])
            now += 70
            await relay.run_once()
        health = relay.health()
        assert list(health.failing) == ["health-second", "health-first"]
        assert health.publish_gap == pytest.approx(70, abs=1)


async def test_an_outage_is_seen_also_when_the_claim_is_slow(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _Store()
    vars(store)["table"] = {"name": "outbox"}  # a store may have any attribute
    claim = store.claim_batch

    async def slow_claim(limit: int) -> Sequence[OutboxRecord]:
        await asyncio.sleep(0.12)
        return await claim(limit)

    async def hang(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
        await asyncio.Event().wait()
        raise AssertionError

    monkeypatch.setattr(store, "claim_batch", slow_claim)
    monkeypatch.setattr(memory_client, "publish_prepared_batch", hang)
    async with memory_client:
        store.add(await memory_client.queue("health-slow-claim").prepare({"n": 1}))
        relay = OutboxRelay(memory_client, store, round_timeout=0.2, poll_interval=0.01)
        async with _running(relay):
            await wait_for(lambda: relay.health().publish_gap > 0.3, timeout=5)
            assert relay.health().failing["health-slow-claim"].error_type == "builtins.TimeoutError"


async def test_an_outage_of_the_bucket_is_named() -> None:
    client = fanferro.testing.memory_client(large_payloads=fanferro.LargePayloads(bucket="payloads", threshold=2000))
    store = InMemoryOutbox()
    queue = client.queue("health-bucket")
    assert client.broker is not None
    async with client:
        relay = OutboxRelay(client, store)
        store.add(await queue.prepare({"text": "x" * 5000}))
        store.add(await queue.prepare({"text": ""}))
        with client.broker.fail("s3:PutObject", code="SlowDown", status=503):
            await relay.run_once()
            assert len(store.published) == 1
            assert list(relay.health().failing) == ["health-bucket (large payloads)"]
        await relay.run_once()
        assert relay.health().failing == {}


@pytest.mark.parametrize("options", [{"poll_interval": 200}, {"round_timeout": 200}, {"round_timeout": None}])
async def test_an_outage_is_not_forgotten_between_rounds_that_are_far_apart(
    options: dict[str, Any], memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = time.monotonic()
    clock = SimpleNamespace(monotonic=lambda: now, time=time.time, sleep=time.sleep)
    monkeypatch.setattr(outbox_module, "time", clock)
    store = InMemoryOutbox()
    queue = memory_client.queue("health-seldom")
    throttled = fanferro.ThrottledError("Rate exceeded")
    throttled.retryable = True  # as raised by the core
    async with memory_client:
        relay = OutboxRelay(memory_client, store, **options)
        store.add(await queue.prepare({"n": 1}))
        monkeypatch.setattr(memory_client, "publish_prepared_batch", AsyncMock(side_effect=throttled))
        for _ in range(3):
            await relay.run_once()
            now += 200
        assert relay.health().publish_gap == pytest.approx(400, abs=1)


@pytest.mark.parametrize("method", ["claim_batch", "mark_published"])
async def test_a_failing_store_is_not_ready_but_live(method: str, memory_client: fanferro.Client) -> None:
    store = _Store()
    queue = memory_client.queue("health-store")
    async with memory_client:
        store.add(await queue.prepare({"n": 1}))
        relay = OutboxRelay(memory_client, store)
        store.failing.add(method)
        for _ in range(2):
            with contextlib.suppress(ConnectionError):
                await relay.run_once()
        health = dataclasses.replace(relay.health(), state="running")
        assert health.healthy()
        assert health.not_ready() == ("_Store of outbox relay outbox failed in 2 rounds (last: ConnectionError)",)
        assert health.last_store_error is not None
        assert health.last_store_error.error_type == "builtins.ConnectionError"
        store.failing.clear()
        if method == "mark_published":
            await relay.run_once()  # nothing to do: the record that could not be marked stays claimed
            assert not dataclasses.replace(relay.health(), state="running").ready()
            store._claimed.clear()  # its lease ends
        await relay.run_once()
        health = dataclasses.replace(relay.health(), state="running")
        assert health.ready()
        assert health.last_store_error is not None


async def test_a_refusing_destination_is_not_ready_but_live(memory_client: fanferro.Client) -> None:
    store = InMemoryOutbox()
    queue = memory_client.queue("health-refusing")
    assert memory_client.broker is not None
    async with memory_client:
        relay = OutboxRelay(memory_client, store, poll_interval=0.01)
        for n in range(3):
            store.add(await queue.prepare({"n": n}))
        async with _running(relay):
            with memory_client.broker.fail("sqs:SendMessage", code="AccessDenied", status=403):
                await wait_for(lambda: bool(relay.health().refusing))
                health = relay.health()
                assert health.healthy()
                assert health.not_ready() == (
                    "outbox relay outbox cannot publish to health-refusing: AccessDeniedError AccessDenied",
                )
                assert health.waiting == 3
                assert health.refusing["health-refusing"].category == "access_denied"
            await wait_for(lambda: relay.health().ready() and not store.pending)


async def test_a_refusing_destination_without_records_is_forgotten(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Another relay published its records, or they were given up by hand: it must not stay unready for good.
    store = InMemoryOutbox()
    queue = memory_client.queue("health-forgotten")
    assert memory_client.broker is not None
    async with memory_client:
        relay = OutboxRelay(memory_client, store)
        record = store.add(await queue.prepare({"n": 1}))
        with memory_client.broker.fail("sqs:SendMessage", code="AccessDenied", status=403):
            await relay.run_once()
        await store.mark_published([record])
        now = time.monotonic()
        clock = SimpleNamespace(monotonic=lambda: now, time=time.time, sleep=time.sleep)
        monkeypatch.setattr(outbox_module, "time", clock)
        await relay.run_once()
        now += 119
        await relay.run_once()
        assert list(relay.health().refusing) == ["health-forgotten"]
        now += 2
        await relay.run_once()
        assert relay.health().refusing == {}


async def test_rounds_minutes_apart_take_turns_with_the_records_of_a_destination(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A cron job that runs rounds: the oldest record was tried every time, however often it had failed by itself.
    now = time.monotonic()
    clock = SimpleNamespace(monotonic=lambda: now, time=time.time, sleep=time.sleep)
    monkeypatch.setattr(outbox_module, "time", clock)
    store = InMemoryOutbox()
    queue = memory_client.queue("health-cron")
    async with memory_client:
        publish = memory_client.publish_prepared_batch
        first = await queue.prepare({"n": 0})

        async def batch(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
            if outage or first in messages:
                raise throttled
            return await publish(messages)

        throttled = fanferro.ThrottledError("Rate exceeded")
        throttled.retryable = True  # as raised by the core
        monkeypatch.setattr(memory_client, "publish_prepared_batch", batch)
        stuck, *others = [store.add(message) for message in (first, *[await queue.prepare({"n": n}) for n in (1, 2)])]
        relay = OutboxRelay(memory_client, store)
        outage = True
        await relay.run_once()
        outage = False
        for _ in range(6):
            now += 300
            await relay.run_once()
        assert store.published == others
        assert [record.id for record in store.pending] == [stuck]


async def test_the_oldest_pending_record_is_known_without_the_store(memory_client: fanferro.Client) -> None:
    # SqliteOutbox and the guide's store say no created_at: the id fanferro gives tells when it was prepared.
    store = InMemoryOutbox()
    queue = memory_client.queue("health-oldest")
    assert memory_client.broker is not None
    async with memory_client:
        relay = OutboxRelay(memory_client, store)
        assert relay.health().oldest_pending_at is None
        before = datetime.now(UTC)
        prepared = await queue.prepare({"n": 1})
        after = datetime.now(UTC)
        await asyncio.sleep(0.05)
        store.add(prepared)
        store.add(await queue.prepare({"n": 2}))
        with memory_client.broker.fail("sqs:SendMessage", code="ThrottlingException", status=400):
            await relay.run_once()
            oldest = relay.health().oldest_pending_at
            assert oldest is not None
            tolerance = timedelta(milliseconds=30)  # Python's clock has steps of 16 ms on Windows, the core's has not
            assert before - tolerance <= oldest <= after + tolerance
        for _ in range(2):  # one record first, then the other
            await relay.run_once()
        assert store.pending == []
        assert relay.health().oldest_pending_at is None


@pytest.mark.parametrize("message_id", ["order-1", "0b0e5e0e-6c4b-4f0a-9d5c-1c1f0f3a2b1d"])
async def test_the_age_of_a_record_with_an_id_of_its_own_is_what_the_store_says(
    message_id: str, memory_client: fanferro.Client
) -> None:
    queue = memory_client.queue("health-own-id")
    created = datetime(2026, 1, 2, tzinfo=UTC)
    async with memory_client:
        prepared = dataclasses.replace(await queue.prepare({"n": 1}), message_id=message_id)
    assert outbox_module._prepared_at(OutboxRecord("1", prepared, created_at=created)) == created
    naive = OutboxRecord("1", prepared, created_at=datetime(2026, 1, 2))
    assert outbox_module._prepared_at(naive) == created
    wrong = OutboxRecord("1", prepared, created_at=cast("datetime", None))
    assert outbox_module._prepared_at(wrong) > created


async def _probe(port: int, path: str) -> tuple[int, dict[str, object]]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(f"GET {path} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
    answer = await reader.read()
    writer.close()
    await writer.wait_closed()
    head, _, body = answer.partition(b"\r\n\r\n")
    return int(head.split()[1]), json.loads(body)


async def test_a_client_and_its_probes_include_its_relays(memory_client: fanferro.Client) -> None:
    store = _Store()
    relays = [OutboxRelay(memory_client, store) for _ in range(2)]
    assert memory_client.relays == relays
    async with (
        fanferro.health.serve(memory_client, relays[0], port=0, host="127.0.0.1", details=True) as server,
        memory_client,
    ):
        health = memory_client.health()
        assert list(health.relays) == ["outbox", "outbox#2"]
        assert health.healthy()
        assert json.loads(json.dumps(health.as_dict()))["relays"]["outbox"]["state"] == "created"
        async with _running(relays[0]), _running(relays[1]):
            await wait_for(lambda: memory_client.health().ready())
            assert await _probe(server.port, "/readyz") == (200, {"status": "ok"})
            store.failing.add("claim_batch")
            await wait_for(lambda: not relays[0].health().ready(), timeout=5)
            status, answer = await _probe(server.port, "/readyz")
            assert status == 503
            assert any("relay outbox failed" in str(reason) for reason in answer["reasons"])  # type: ignore[attr-defined]
            assert (await _probe(server.port, "/livez"))[0] == 200


async def test_a_reason_is_given_once_when_a_client_and_its_relay_are_probed(memory_client: fanferro.Client) -> None:
    relay = OutboxRelay(memory_client, InMemoryOutbox())
    probes = fanferro.health._Probes((memory_client, relay), 60, 30, 60)
    assert probes.not_ready() == ("outbox relay outbox has not started",)


async def test_a_stuck_relay_lets_the_health_file_grow_old(memory_client: fanferro.Client, tmp_path: object) -> None:
    store = _Store()
    store.hanging.add("mark_published")
    store.add(await memory_client.queue("health-file").prepare({"n": 1}))
    relay = OutboxRelay(memory_client, store, round_timeout=0.02)
    path = f"{tmp_path}/live"
    async with (
        memory_client,
        _running(relay),
        fanferro.health.touch_file(relay, path=path, interval=0.05, max_relay_gap=0.2) as file,
    ):
        await wait_for(lambda: relay.health().round_gap > 0.4)
        touched = file.path.stat().st_mtime_ns
        await asyncio.sleep(0.2)
        assert file.path.stat().st_mtime_ns == touched


async def test_relays_the_application_drives_itself_are_no_part_of_the_clients_health(
    memory_client: fanferro.Client,
) -> None:
    async with memory_client:
        kept = OutboxRelay(memory_client, InMemoryOutbox(), name="kept")
        await kept.run_once()
        for _ in range(3):
            await OutboxRelay(memory_client, InMemoryOutbox()).run_once()
        gc.collect()
        assert memory_client.relays == [kept]
        assert len(memory_client._relays) <= 2  # one per job must not add up
        assert memory_client.health().relays == {}
        assert memory_client.health().ready()
        async with _running(kept):  # it runs after all
            await wait_for(lambda: list(memory_client.health().relays) == ["kept"])


async def test_a_relay_takes_the_place_of_one_of_its_name_that_ended(memory_client: fanferro.Client) -> None:
    async with memory_client:
        first = OutboxRelay(memory_client, InMemoryOutbox())
        async with _running(first):
            await wait_for(lambda: first.health().ready())
            second = OutboxRelay(memory_client, InMemoryOutbox())
            assert memory_client.relays == [first, second]
        third = OutboxRelay(memory_client, InMemoryOutbox())
        assert memory_client.relays == [first, second, third]  # third may be for single rounds
        async with _running(third):
            await wait_for(lambda: memory_client.relays == [second, third])


async def test_a_helper_relay_does_not_hide_one_that_stopped(memory_client: fanferro.Client) -> None:
    async with memory_client:
        ended = OutboxRelay(memory_client, InMemoryOutbox(), poll_interval=0.01)
        run = asyncio.create_task(ended.run())
        await wait_for(lambda: ended.health().ready())
        ended.stop()
        await run
        helper = OutboxRelay(memory_client, InMemoryOutbox())
        await helper.run_once()
        assert list(memory_client.relays) == [ended, helper]
        assert not memory_client.health().ready()
        assert list(memory_client.health().relays) == ["outbox"]

        run = asyncio.create_task(helper.run())  # takes its place
        await wait_for(lambda: memory_client.health().ready())
        assert list(memory_client.relays) == [helper]
        helper.stop()
        await run


@pytest.mark.parametrize("cancelled", [False, True])
async def test_a_relay_replaced_while_it_ends_leaves_the_client_ready(
    cancelled: bool, memory_client: fanferro.Client
) -> None:
    store = _Store()
    async with memory_client:
        store.add(await memory_client.queue("health-replaced").prepare({"n": 1}))
        old = OutboxRelay(memory_client, store, poll_interval=0.01)
        store.hanging.add("mark_published")
        ending = asyncio.create_task(old.run())
        await wait_for(lambda: old.health().round_gap > 0.05)
        if cancelled:
            ending.cancel()
        else:
            old.stop()
        new = OutboxRelay(memory_client, _Store(), poll_interval=0.01)
        async with _running(new):
            await wait_for(lambda: new.health().ready())
            assert memory_client.relays == [old, new]  # the old one still ends its round
            store.hanging.clear()
            await asyncio.wait([ending])
            assert memory_client.relays == [new]
            assert memory_client.health().ready()


@pytest.mark.parametrize("path", [str, Path])  # SqliteOutbox has a text; one of the application may have a Path
async def test_a_relay_of_another_database_takes_no_place(
    path: Callable[[Path], str | Path], memory_client: fanferro.Client, tmp_path: Path
) -> None:
    stores = [fanferro.outbox.SqliteOutbox(tmp_path / f"{name}.db") for name in ("orders", "billing")]
    for store in stores:
        vars(store)["path"] = path(Path(store.path))
    async with memory_client:
        for store in stores:
            await store.create_table()
        orders, billing = (OutboxRelay(memory_client, store, poll_interval=0.01) for store in stores)
        async with _running(orders):
            await wait_for(lambda: orders.health().ready())
        async with _running(billing):
            await wait_for(lambda: billing.health().ready())
            assert memory_client.health().not_ready() == ("outbox relay outbox is stopped",)
            async with _running(OutboxRelay(memory_client, stores[0], poll_interval=0.01)):
                await wait_for(lambda: memory_client.health().ready())


async def _ignore(message: fanferro.Message[Any]) -> None:
    pass


async def test_a_relay_that_was_removed_counts_no_more(memory_client: fanferro.Client) -> None:
    # Stopped for good, it kept the client from being ready until another of its store and name ran.
    async with memory_client, fanferro.health.serve(memory_client, host="127.0.0.1", port=0) as server:
        consumer = memory_client.consumer("stays", _ignore, wait_time=1)
        stays, goes = (OutboxRelay(memory_client, InMemoryOutbox(), poll_interval=0.05, name=n) for n in ("a", "b"))
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await wait_for(lambda: memory_client.health().ready())
        with pytest.raises(RuntimeError, match=r"outbox relay 'b' is running; stop it .*relay\.stop\(\)"):
            memory_client.remove(goes)
        goes.stop()
        await wait_for(lambda: goes.state == "stopped")
        assert not memory_client.health().ready()  # it may be about to run again
        memory_client.remove(goes)
        memory_client.remove(goes)
        assert memory_client.relays == [stays]
        assert memory_client.health().ready()
        assert (await _probe(server.port, "/readyz"))[0] == 200
        memory_client.stop()
        await run
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))  # not the one that was removed
        await wait_for(lambda: memory_client.health().ready())
        assert (consumer.state, stays.state, goes.state) == ("running", "running", "stopped")
        again = asyncio.create_task(goes.run())  # it counts again
        await wait_for(lambda: goes.state == "running")
        assert memory_client.relays == [stays, goes]
        goes.stop()
        await again
        assert not memory_client.health().ready()
        memory_client.stop()
        await run


async def test_a_relay_that_is_stopping_leaves_once_its_round_has_ended(memory_client: fanferro.Client) -> None:
    store = _Store()
    store.hanging.add("claim_batch")
    async with memory_client:
        relay = OutboxRelay(memory_client, store)
        running = asyncio.create_task(relay.run())
        await wait_for(lambda: relay.state == "running")
        relay.stop()
        memory_client.remove(relay)
        assert memory_client.relays == [relay]  # close() still waits for it
        assert not memory_client.health().ready()
        consumer = memory_client.consumer("stays", _ignore, wait_time=1)
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))  # without the relay
        await wait_for(lambda: consumer.state == "running" or run.done())
        memory_client.stop()
        await run
        memory_client.remove(consumer)
        store.hanging.clear()
        await running
        assert memory_client.relays == []
        assert memory_client.health().ready()
        async with _running(relay):  # it counts again, also once it has ended
            await wait_for(lambda: relay.state == "running")
            relay.stop()
            await wait_for(lambda: relay.state == "stopped")
        assert memory_client.relays == [relay]


@pytest.mark.parametrize("removed_first", [False, True])
async def test_a_close_reaches_a_removed_relay_whose_run_has_not_begun(
    memory_client: fanferro.Client, removed_first: bool
) -> None:
    async with memory_client:
        relay = OutboxRelay(memory_client, InMemoryOutbox())
        if removed_first:
            memory_client.remove(relay)
        running = asyncio.create_task(relay.run())
        if not removed_first:
            memory_client.remove(relay)
        await memory_client.close()
        await asyncio.wait([running], timeout=0.5)
        assert (running.done(), relay.state) == (True, "created")


async def test_a_relay_that_failed_never_ran_or_is_driven_can_be_removed(memory_client: fanferro.Client) -> None:
    broken = _Store()
    broken.failing.add("claim_batch")
    async with memory_client:
        never = OutboxRelay(memory_client, InMemoryOutbox(), name="never")
        driven = OutboxRelay(memory_client, InMemoryOutbox(), name="driven")
        failed = OutboxRelay(memory_client, broken, max_store_failures=1, name="failed")
        await driven.run_once()
        with pytest.raises(ConnectionError, match="the database is down"):
            await failed.run()
        assert not memory_client.health().healthy()
        memory_client.remove(failed)
        assert memory_client.health().healthy()
        assert not memory_client.health().ready()
        memory_client.remove(never)
        memory_client.remove(driven)
        assert memory_client.health().ready()
        assert memory_client.relays == []
        with pytest.raises(fanferro.ConfigurationError, match="no consumers or outbox relays"):
            await memory_client.run()
        other = OutboxRelay(fanferro.testing.memory_client(), InMemoryOutbox())
        with pytest.raises(fanferro.ConfigurationError, match="'outbox' belongs to another client"):
            memory_client.remove(other)


async def test_a_run_does_not_start_a_relay_that_was_removed_before_its_turn(memory_client: fanferro.Client) -> None:
    async with memory_client:
        consumer = memory_client.consumer("stays", _ignore, wait_time=1)
        relay = OutboxRelay(memory_client, InMemoryOutbox())
        run = asyncio.create_task(memory_client.run(consumer, relay, install_signal_handlers=False))
        memory_client.remove(relay)
        await wait_for(lambda: consumer.state == "running")
        await asyncio.sleep(0.05)
        assert (relay.state, memory_client.relays) == ("created", [])
        memory_client.stop()
        await run
