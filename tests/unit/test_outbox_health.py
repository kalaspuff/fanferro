"""OutboxRelay.health(): what is live, what is ready, and the probes and client.health() that include relays."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import time
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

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
        task.cancel()
        await asyncio.wait([task])


class _Store(InMemoryOutbox):
    """Fails or hangs in the methods named."""

    def __init__(self) -> None:
        super().__init__()
        self.failing: set[str] = set()
        self.hanging: set[str] = set()

    async def _go(self, method: str) -> None:
        if method in self.hanging:
            await asyncio.sleep(3600)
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


@pytest.mark.parametrize("method", ["claim_batch", "mark_published"])
async def test_a_stuck_round_is_not_live(method: str, memory_client: fanferro.Client) -> None:
    store = _Store()
    queue = memory_client.queue("health-stuck")
    async with memory_client:
        store.add(await queue.prepare({"n": 1}))
        relay = OutboxRelay(memory_client, store, round_timeout=None, poll_interval=0.01)
        store.hanging.add(method)
        async with _running(relay):
            await wait_for(lambda: relay.health().round_gap > 0.1)
            health = relay.health()
            assert health.healthy()  # with the limit of 60 seconds
            assert health.problems(max_relay_gap=0.1) == (
                "outbox relay outbox has waited for an answer of _Store or AWS for 0 s",
            )
            assert not health.ready(max_relay_gap=timedelta(milliseconds=100))
            store.hanging.clear()


def _health(**changes: object) -> fanferro.RelayHealth:
    healthy = fanferro.RelayHealth(
        name="outbox",
        store="SqliteOutbox",
        state="running",
        last_round_at=datetime.now(UTC),
        round_gap=0.0,
        round_timeout=30.0,
        publish_gap=0.0,
        last_publish_error=None,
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
    assert not _health(round_gap=61, round_timeout=None).healthy()
    assert _health(round_gap=61, round_timeout=45).healthy()  # the limit is at least twice the round_timeout
    assert _health(round_gap=61).healthy(max_relay_gap=70)


def test_a_long_outage_of_aws_is_not_ready_but_live() -> None:
    error = fanferro.ThrottledError("Rate exceeded")
    failure = fanferro.RelayFailure._from_error(error, datetime.now(UTC))
    assert _health(publish_gap=60, last_publish_error=failure).ready()
    health = _health(publish_gap=61, last_publish_error=failure)
    assert health.healthy()
    assert health.not_ready() == ("outbox relay outbox could publish nothing for 61 s (last: ThrottledError)",)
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
        health = relay.health()
        assert health.publish_gap >= 0.04
        assert health.last_publish_error is not None
        assert health.last_publish_error.error_type == "fanferro.errors.ThrottledError"
        await relay.run_once()
        assert relay.health().publish_gap == 0
        assert relay.health().last_publish_error is not None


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
        now += 119
        await relay.run_once()
        assert list(relay.health().refusing) == ["health-forgotten"]
        now += 2
        await relay.run_once()
        assert relay.health().refusing == {}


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
            assert before - timedelta(milliseconds=1) <= oldest <= after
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
    assert outbox_module._prepared_at(naive).tzinfo is not None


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
    store.hanging.add("claim_batch")
    relay = OutboxRelay(memory_client, store, round_timeout=None)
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
