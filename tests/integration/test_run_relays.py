"""client.run() with outbox relays: beside consumers or alone, how they stop, and what ends the run."""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import sqlite3
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import pytest

import fanferro
from fanferro.outbox import InMemoryOutbox, OutboxRecord, OutboxRelay, SqliteOutbox
from fanferro.testing import drain, wait_for

type ClientFactory = Callable[..., fanferro.Client]


async def test_a_relay_runs_beside_the_consumers(client_factory: ClientFactory, name: Any, tmp_path: Path) -> None:
    client = client_factory()
    queue = client.queue(name("run-relay"))
    outbox = SqliteOutbox(tmp_path / "app.db")
    await outbox.create_table()
    relay = OutboxRelay(client, outbox, poll_interval=0.05)
    consumer = client.consumer(queue, wait_time=1)
    received: list[int] = []

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        received.append(message.json()["n"])

    async with client:
        run = asyncio.create_task(client.run(install_signal_handlers=False))
        await wait_for(lambda: client.health().ready())
        prepared = await queue.prepare({"n": 1})
        with contextlib.closing(sqlite3.connect(outbox.path)) as db, db:
            outbox.add(db, prepared)
        await wait_for(lambda: received == [1])
        client.stop()
        await wait_for(lambda: not client.health().ready())
        await asyncio.wait_for(run, 30)
        assert (consumer.state, relay.state) == ("stopped", "stopped")


async def test_what_the_last_handlers_store_goes_out(memory_client: fanferro.Client) -> None:
    # The relay stops after the consumers have drained, not with them.
    outbox = InMemoryOutbox()
    queue, answers = memory_client.queue("run-orders"), memory_client.queue("run-answers")
    relay = OutboxRelay(memory_client, outbox, poll_interval=0.01)
    consumer = memory_client.consumer(queue, wait_time=1)
    handling = asyncio.Event()

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        handling.set()
        await wait_for(lambda: consumer.state == "stopping")
        outbox.add(await answers.prepare({"n": 1}))
        await wait_for(lambda: bool(outbox.published))
        assert relay.state == "running"

    async with memory_client:
        await queue.send({"n": 0})
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await asyncio.wait_for(handling.wait(), 10)
        memory_client.stop()
        await asyncio.wait_for(run, 10)
        assert consumer.stats().processed == 1
        assert len(await drain(answers)) == 1


@pytest.mark.skipif(os.name == "nt", reason="POSIX signals")
async def test_a_signal_ends_a_relay_alone_and_its_last_round_is_marked(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = InMemoryOutbox()
    queue = memory_client.queue("run-alone")
    OutboxRelay(memory_client, outbox)
    publish = memory_client.publish_prepared_batch
    sending = asyncio.Event()

    async def slow(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
        sending.set()
        await asyncio.sleep(0.2)
        return await publish(messages)

    monkeypatch.setattr(memory_client, "publish_prepared_batch", slow)
    async with memory_client:
        outbox.add(await queue.prepare({"n": 1}))
        run = asyncio.create_task(memory_client.run())
        await asyncio.wait_for(sending.wait(), 10)
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.wait_for(run, 10)
        assert outbox.pending == []
        assert signal.getsignal(signal.SIGTERM) == signal.SIG_DFL


async def test_closing_the_client_waits_for_a_relay_in_a_task_of_its_own(memory_client: fanferro.Client) -> None:
    class Store(InMemoryOutbox):
        marking = asyncio.Event()
        closed = False

        async def mark_published(self, ids: Sequence[str]) -> None:
            self.marking.set()
            await asyncio.sleep(0.2)
            assert not self.closed
            await super().mark_published(ids)

    outbox = Store()
    queue = memory_client.queue("run-close")
    relay = OutboxRelay(memory_client, outbox)
    async with memory_client:
        outbox.add(await queue.prepare({"n": 1}))
        running = asyncio.create_task(relay.run())
        await asyncio.wait_for(outbox.marking.wait(), 10)
    outbox.closed = True
    assert outbox.pending == []
    assert relay.state == "stopped"
    await running


async def test_a_second_stop_cuts_a_round_off(memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch) -> None:
    outbox = InMemoryOutbox()
    queue = memory_client.queue("run-second-stop")
    relay = OutboxRelay(memory_client, outbox, round_timeout=None)
    sending = asyncio.Event()

    async def hang(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
        sending.set()
        await asyncio.sleep(3600)
        raise AssertionError

    monkeypatch.setattr(memory_client, "publish_prepared_batch", hang)
    async with memory_client:
        outbox.add(await queue.prepare({"n": 1}))
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await asyncio.wait_for(sending.wait(), 10)
        memory_client.stop()
        await asyncio.sleep(0.05)
        assert not run.done()
        memory_client.stop()
        await asyncio.wait_for(run, 10)
        assert relay.state == "stopped"
        assert outbox.claimed == []
        assert len(outbox.pending) == 1


class _Broken(InMemoryOutbox):
    async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
        raise sqlite3.OperationalError("no such table: outbox")


async def test_a_relay_whose_store_keeps_failing_ends_the_run(memory_client: fanferro.Client) -> None:
    queue = memory_client.queue("run-broken")
    consumer = memory_client.consumer(queue, wait_time=1)
    relay = OutboxRelay(memory_client, _Broken(), poll_interval=0.001, max_store_failures=3)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None: ...

    async with memory_client:
        with pytest.raises(sqlite3.OperationalError, match="no such table"):
            await asyncio.wait_for(memory_client.run(consumer, relay, install_signal_handlers=False), 30)
        assert consumer.state == "stopped"
        health = relay.health()
        assert health.failed
        assert health.consecutive_store_failures == 3
        assert health.problems() == (
            "outbox relay outbox stopped by itself: its store kept failing (last: OperationalError)",
        )
        assert not memory_client.health().healthy()


async def test_a_failing_store_is_tried_again_by_default(memory_client: fanferro.Client) -> None:
    relay = OutboxRelay(memory_client, _Broken(), poll_interval=0.001)
    async with memory_client:
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await wait_for(lambda: relay.health().consecutive_store_failures >= 5)
        assert relay.health().healthy()
        memory_client.stop()
        await asyncio.wait_for(run, 10)
        assert not relay.health().failed


async def test_a_store_that_cancels_itself_does_not_end_the_relay(memory_client: fanferro.Client) -> None:
    class Store(InMemoryOutbox):
        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            raise asyncio.CancelledError  # as from a future of a driver whose connection went away

    relay = OutboxRelay(memory_client, Store(), poll_interval=0.001)
    async with memory_client:
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await wait_for(lambda: relay.health().consecutive_store_failures >= 2)
        assert relay.state == "running"
        memory_client.stop()
        await asyncio.wait_for(run, 10)


async def test_a_consumer_that_fails_ends_the_relays(memory_client: fanferro.Client) -> None:
    relay = OutboxRelay(memory_client, InMemoryOutbox())
    consumer = memory_client.consumer(memory_client.queue("run-no-route"))
    async with memory_client:
        with pytest.raises(fanferro.ConsumerStateError, match="no routes"):  # the start fails
            await memory_client.run(install_signal_handlers=False)
        assert relay.state in ("created", "stopped")
        assert consumer.state != "running"


async def test_stopping_the_only_relay_ends_the_run(memory_client: fanferro.Client) -> None:
    relays = [OutboxRelay(memory_client, InMemoryOutbox(), name=name) for name in ("a", "b")]
    async with memory_client:
        run = asyncio.create_task(memory_client.run(*relays, relays[0], install_signal_handlers=False))
        await wait_for(lambda: all(relay.state == "running" for relay in relays))
        relays[0].stop()
        await wait_for(lambda: relays[0].state == "stopped")
        assert relays[1].state == "running"
        relays[1].stop()
        await asyncio.wait_for(run, 10)


async def test_what_cannot_run_is_refused_before_anything_starts(memory_client: fanferro.Client) -> None:
    with pytest.raises(fanferro.ConfigurationError, match="no consumers or outbox relays"):
        await memory_client.run()
    relay = OutboxRelay(memory_client, InMemoryOutbox())
    with pytest.raises(TypeError, match="takes consumers and outbox relays, got Queue"):
        await memory_client.run(relay, memory_client.queue("run-queue"))  # type: ignore[arg-type]
    async with memory_client:
        running = asyncio.create_task(relay.run())
        await wait_for(lambda: relay.state == "running")
        with pytest.raises(RuntimeError, match="already running"):
            await memory_client.run()
        relay.stop()
        await running
        driven = OutboxRelay(memory_client, InMemoryOutbox(), name="driven")
        await driven.run_once()
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await wait_for(lambda: relay.state == "running")
        assert driven.state == "created"  # the application drives it
        memory_client.stop()
        await asyncio.wait_for(run, 10)


@pytest.mark.parametrize("turns", range(12))
async def test_a_run_cancelled_at_any_moment_leaves_no_relay_behind(turns: int, memory_client: fanferro.Client) -> None:
    outbox = InMemoryOutbox()
    queue = memory_client.queue("run-cancelled")
    relay = OutboxRelay(memory_client, outbox)
    async with memory_client:
        outbox.add(await queue.prepare({"n": 1}))
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        for _ in range(turns):
            await asyncio.sleep(0)
        run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run
        assert relay.state in ("created", "stopped")
        assert outbox.claimed == []
        assert len(await drain(queue)) + len(outbox.pending) == 1


async def test_a_relay_cancelled_before_it_began_has_ended(memory_client: fanferro.Client) -> None:
    relay = OutboxRelay(memory_client, InMemoryOutbox())
    async with memory_client:
        task = relay._start()
        task.cancel()
        await asyncio.wait([task])
        assert relay.state == "stopped"
