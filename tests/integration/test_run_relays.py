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
from fanferro.testing import memory_client as new_memory_client

type ClientFactory = Callable[..., fanferro.Client]


async def _ignore(message: fanferro.Message[Any]) -> None:
    pass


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


@pytest.mark.parametrize("stop", ["stop", "close", "close beside a consumer started alone"])
async def test_what_the_last_handlers_store_goes_out(stop: str, memory_client: fanferro.Client) -> None:
    # The relay stops after the consumers have drained, with one more round: it had just begun a long pause.
    outbox = InMemoryOutbox()
    queue, answers = memory_client.queue("run-orders"), memory_client.queue("run-answers")
    relay = OutboxRelay(memory_client, outbox, poll_interval=60)
    consumer = memory_client.consumer(queue, wait_time=1)
    handling = asyncio.Event()

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        handling.set()
        await wait_for(lambda: consumer.state == "stopping")
        outbox.add(await answers.prepare({"n": 1}))
        assert relay.state == "running"

    async with memory_client:
        await queue.send({"n": 0})
        targets = [relay] if stop == "close beside a consumer started alone" else []
        if targets:
            await consumer.start()
        run = asyncio.create_task(memory_client.run(*targets, install_signal_handlers=False))
        await asyncio.wait_for(handling.wait(), 10)
        if stop == "stop":
            memory_client.stop()
        else:
            await memory_client.close()
        await asyncio.wait_for(run, 10)
        assert consumer.stats().processed == 1
        assert len(outbox.published) == 1
        assert not outbox.pending


async def test_what_the_last_handlers_store_goes_out_although_the_read_before_it_fails(
    memory_client: fanferro.Client,
) -> None:
    # A database that was locked for a moment, just as the consumers had drained: the last round was left out, and what
    # their handlers had stored waited for the next start.
    class Store(InMemoryOutbox):
        reading: asyncio.Event | None = None

        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            if self.reading is not None and not self.reading.is_set():
                self.reading.set()
                await wait_for(lambda: relay.state == "stopping")
                raise sqlite3.OperationalError("database is locked")
            return await super().claim_batch(limit)

    store = Store()
    queue, answers = memory_client.queue("run-orders"), memory_client.queue("run-answers")
    relay = OutboxRelay(memory_client, store, poll_interval=0.01)
    consumer = memory_client.consumer(queue, wait_time=1)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        store.reading = asyncio.Event()
        await store.reading.wait()
        memory_client.stop()
        store.add(await answers.prepare({"n": 1}))

    async with memory_client:
        await queue.send({"n": 0})
        await asyncio.wait_for(memory_client.run(install_signal_handlers=False), 20)
        assert relay.health().last_store_error is not None
        assert not store.pending


@pytest.mark.parametrize("ends", ["close", "stop"])
@pytest.mark.parametrize("removed", [False, True])
async def test_what_a_consumer_stopped_before_has_stored_goes_out(
    ends: str, removed: bool, memory_client: fanferro.Client
) -> None:
    # The application stopped the consumer itself: the relay, in a long pause, ended without another round.
    outbox = InMemoryOutbox()
    queue, answers = memory_client.queue("run-orders"), memory_client.queue("run-answers")
    relay = OutboxRelay(memory_client, outbox, poll_interval=60)
    consumer = memory_client.consumer(queue, wait_time=1)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        await wait_for(lambda: consumer.state == "stopping")
        outbox.add(await answers.prepare({"n": 1}))

    async with memory_client:
        run = asyncio.create_task(memory_client.run(relay, install_signal_handlers=False))
        await wait_for(lambda: relay.health().last_round_at is not None)
        await consumer.start()
        await queue.send({"n": 0})
        await wait_for(lambda: consumer.stats().active == 1)
        await consumer.stop()
        if removed:
            memory_client.remove(consumer)
        assert len(outbox.pending) == 1
        if ends == "close":
            await memory_client.close()
        else:
            memory_client.stop()
        await asyncio.wait_for(run, 10)
        assert (len(outbox.published), outbox.pending) == (1, [])


@pytest.mark.parametrize("trouble", ["more than a batch", "AWS was away"])
async def test_a_round_that_left_records_behind_is_not_the_last_one(
    trouble: str, memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = InMemoryOutbox()
    queue, answers = memory_client.queue("run-orders"), memory_client.queue("run-answers")
    relay = OutboxRelay(memory_client, outbox, batch_size=2, poll_interval=60)
    publish, publishing, go_on = memory_client.publish_prepared_batch, asyncio.Event(), asyncio.Event()

    async def slow(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
        if trouble == "AWS was away" and not publishing.is_set():
            publishing.set()
            raise ConnectionError("AWS is away")
        publishing.set()
        await go_on.wait()
        return await publish(messages)

    async def handle(message: fanferro.Message[Any]) -> None:
        for n in range(4 if trouble == "more than a batch" else 1):
            outbox.add(await answers.prepare({"n": n}))

    monkeypatch.setattr(memory_client, "publish_prepared_batch", slow)
    async with memory_client:
        await queue.send({"n": 0})
        await memory_client.consumer(queue, handle, wait_time=1).run_until_idle()
        run = asyncio.create_task(memory_client.run(relay, install_signal_handlers=False))
        await asyncio.wait_for(publishing.wait(), 10)
        if trouble == "AWS was away":
            await wait_for(lambda: relay.health().last_round_at is not None)
        memory_client.stop()
        await wait_for(lambda: relay.state == "stopping")
        go_on.set()
        await asyncio.wait_for(run, 10)
        assert outbox.pending == []


@pytest.mark.parametrize(("foreign", "runs"), [("relay", "one run"), ("relay", "two runs"), ("consumer", "one run")])
async def test_what_the_last_handlers_store_goes_out_through_a_relay_of_another_client(
    foreign: str, runs: str, memory_client: fanferro.Client
) -> None:
    other, outbox = new_memory_client(broker=memory_client.broker), InMemoryOutbox()
    of_consumer, of_relay = (memory_client, other) if foreign == "relay" else (other, memory_client)
    queue, answers = of_consumer.queue("run-orders"), of_relay.queue("run-answers")
    relay = OutboxRelay(of_relay, outbox, poll_interval=60)
    consumer = of_consumer.consumer(queue, wait_time=1)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        await wait_for(lambda: consumer.state == "stopping")
        outbox.add(await answers.prepare({"n": 1}))

    async with other, memory_client:
        await queue.send({"n": 0})
        together = [(consumer, relay)] if runs == "one run" else [(consumer,), (relay,)]
        begun = [asyncio.create_task(memory_client.run(*those, install_signal_handlers=False)) for those in together]
        await wait_for(lambda: consumer.stats().active == 1 and relay.health().last_round_at is not None)
        memory_client.stop()
        await asyncio.wait_for(asyncio.gather(*begun), 10)
        assert outbox.pending == []


async def test_what_was_stored_goes_out_when_the_drain_is_cut_short(memory_client: fanferro.Client) -> None:
    outbox = InMemoryOutbox()
    queue, answers = memory_client.queue("run-orders"), memory_client.queue("run-answers")
    relay = OutboxRelay(memory_client, outbox, poll_interval=60)
    consumer = memory_client.consumer(queue, wait_time=1, concurrency=2)
    release, hangs = asyncio.Event(), asyncio.Event()

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        if message.json()["n"] == 0:
            outbox.add(await answers.prepare({"n": 1}))
        else:
            hangs.set()
            await release.wait()

    async with memory_client:
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await wait_for(lambda: relay.health().last_round_at is not None)
        await queue.send_batch([{"n": 0}, {"n": 1}])
        await wait_for(lambda: bool(outbox.pending) and hangs.is_set())
        memory_client.stop()
        with pytest.raises(TimeoutError):  # the consumer has not ended
            await asyncio.wait_for(run, 0.2)
        assert outbox.pending == []
        release.set()


@pytest.mark.parametrize("consumed", [False, True])
@pytest.mark.parametrize("ends", ["close", "stop", "cancel"])
async def test_a_relay_that_has_looked_since_the_last_consumer_ended_makes_no_other_round(
    ends: str, consumed: bool, memory_client: fanferro.Client
) -> None:
    # With a database that hangs by then, it would take the whole round_timeout.
    claims = 0

    class CountingOutbox(InMemoryOutbox):
        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            nonlocal claims
            claims += 1
            return await super().claim_batch(limit)

    relay = OutboxRelay(memory_client, CountingOutbox(), poll_interval=60)
    async with memory_client:
        goes_on = memory_client.consumer("goes-on", _ignore, wait_time=1)
        if consumed:
            async with memory_client.consumer("ended", _ignore, wait_time=1):
                pass
            if ends == "cancel":
                await goes_on.start()
        run = asyncio.create_task(memory_client.run(relay, install_signal_handlers=False))
        await wait_for(lambda: relay.health().last_round_at is not None)
        if ends == "cancel":
            run.cancel()
            await asyncio.wait([run], timeout=10)
        else:
            memory_client.stop() if ends == "stop" else await memory_client.close()
            await asyncio.wait_for(run, 10)
        assert (relay.state, claims) == ("stopped", 1)


async def test_a_close_during_the_last_round_gives_another_for_the_consumers_it_stops(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # client.stop() had asked the relay to stop, but not the consumer that the application started itself.
    outbox = InMemoryOutbox()
    queue, answers = memory_client.queue("run-orders"), memory_client.queue("run-answers")
    relay = OutboxRelay(memory_client, outbox, poll_interval=0.05)
    consumer = memory_client.consumer(queue, wait_time=1)
    publish, publishing, go_on = memory_client.publish_prepared_batch, asyncio.Event(), asyncio.Event()

    async def slow(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
        publishing.set()
        await go_on.wait()
        return await publish(messages)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        await wait_for(lambda: consumer.state == "stopping")
        outbox.add(await answers.prepare({"n": 2}))

    monkeypatch.setattr(memory_client, "publish_prepared_batch", slow)
    async with memory_client:
        await consumer.start()
        await queue.send({"n": 0})
        await wait_for(lambda: consumer.stats().active == 1)
        run = asyncio.create_task(memory_client.run(relay, install_signal_handlers=False))
        outbox.add(await answers.prepare({"n": 1}))
        await publishing.wait()
        memory_client.stop()
        await wait_for(lambda: relay.state == "stopping")
        closing = asyncio.create_task(memory_client.close())
        await wait_for(lambda: consumer.state == "stopped")
        await asyncio.sleep(0.05)
        go_on.set()
        await asyncio.wait_for(closing, 10)
        await asyncio.wait_for(run, 10)
        assert (len(outbox.published), outbox.pending) == (2, [])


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


async def test_closing_the_client_while_its_consumers_start_starts_no_relay(memory_client: fanferro.Client) -> None:
    consumer = memory_client.consumer(memory_client.queue("run-closed"), wait_time=1)
    consumer.default(_ignore)
    relay = OutboxRelay(memory_client, InMemoryOutbox())
    starting, go_on = asyncio.Event(), asyncio.Event()
    start = consumer.start

    async def slow() -> None:
        starting.set()
        await go_on.wait()
        await start()

    consumer.start = slow  # type: ignore[method-assign]  # pyrefly: ignore[bad-assignment]
    async with memory_client:
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await starting.wait()
    go_on.set()
    with contextlib.suppress(fanferro.FanferroError):  # the consumer finds the client closed
        await asyncio.wait_for(run, 10)
    assert relay.state != "running"


async def test_closing_the_client_ends_its_run(memory_client: fanferro.Client) -> None:
    consumer = memory_client.consumer(memory_client.queue("run-close"), wait_time=1)
    consumer.default(_ignore)
    relay = OutboxRelay(memory_client, InMemoryOutbox())
    async with memory_client:
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await wait_for(lambda: consumer.state == relay.state == "running")
    await asyncio.wait_for(run, 10)
    assert (consumer.state, relay.state) == ("stopped", "stopped")


async def test_relays_of_one_name_with_different_stores_are_refused(memory_client: fanferro.Client) -> None:
    stores = InMemoryOutbox(), InMemoryOutbox()
    relays = [OutboxRelay(memory_client, store) for store in stores]
    async with memory_client:
        with pytest.raises(fanferro.ConfigurationError, match=r"different stores are named .*name="):
            await memory_client.run(*relays, install_signal_handlers=False)
        assert {relay.state for relay in relays} == {"created"}


@pytest.mark.parametrize("cancelled_first", [False, True])
async def test_a_cancelled_run_marks_what_a_cut_off_round_published(
    cancelled_first: bool, memory_client: fanferro.Client
) -> None:
    class Outbox(InMemoryOutbox):
        async def mark_published(self, ids: Sequence[str]) -> None:
            marking.set()
            await go_on.wait()
            await super().mark_published(ids)

    marking, go_on = asyncio.Event(), asyncio.Event()
    outbox = Outbox()
    OutboxRelay(memory_client, outbox)
    async with memory_client:
        outbox.add(await memory_client.queue("run-marked").prepare({"n": 1}))
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await marking.wait()
        memory_client.stop()
        await asyncio.sleep(0)
        for cut_off in (run.cancel, memory_client.stop) if cancelled_first else (memory_client.stop, run.cancel):
            cut_off()
            for _ in range(5):
                await asyncio.sleep(0)
        go_on.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(run, 10)
        assert len(outbox.published) == 1


async def test_a_running_relay_refuses_rounds_of_the_application(memory_client: fanferro.Client) -> None:
    relay = OutboxRelay(memory_client, InMemoryOutbox())
    async with memory_client:
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await wait_for(lambda: relay.state == "running")
        with pytest.raises(RuntimeError, match="is running"):
            await relay.run_once()
        memory_client.stop()
        await asyncio.wait_for(run, 10)
        assert await relay.run_once() == 0


async def test_a_relay_that_ended_is_not_run_beside_its_successor(memory_client: fanferro.Client) -> None:
    relays: list[OutboxRelay] = []
    async with memory_client:
        for _ in range(3):
            relays.append(OutboxRelay(memory_client, InMemoryOutbox()))
            run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
            await wait_for(lambda: relays[-1].state == "running")
            assert [relay.state for relay in relays].count("running") == 1
            memory_client.stop()
            await asyncio.wait_for(run, 10)
        driven = OutboxRelay(memory_client, InMemoryOutbox())  # by the application: no successor
        await driven.run_once()
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await wait_for(lambda: relays[-1].state == "running")
        memory_client.stop()
        await asyncio.wait_for(run, 10)


async def test_a_relay_restarted_at_once_keeps_running(memory_client: fanferro.Client) -> None:
    relay = OutboxRelay(memory_client, InMemoryOutbox(), poll_interval=0.01)
    async with memory_client:
        first = asyncio.create_task(memory_client.run(relay, install_signal_handlers=False))
        await wait_for(lambda: relay.state == "running")
        relay.stop()
        while relay.state != "stopped":  # noqa: ASYNC110 - the very step after which it may run again
            await asyncio.sleep(0)
        again = asyncio.create_task(relay.run())
        await asyncio.wait_for(first, 10)
        await asyncio.sleep(0.05)
        assert relay.state == "running"
        relay.stop()
        await asyncio.wait_for(again, 10)


def test_a_relay_runs_in_one_event_loop_after_another(memory_client: fanferro.Client) -> None:
    relay = OutboxRelay(memory_client, InMemoryOutbox(), poll_interval=60)

    async def run() -> None:
        running = asyncio.create_task(relay.run())
        await wait_for(lambda: relay.state == "running")
        await asyncio.sleep(0.02)  # it waits for stop()
        relay.stop()
        await asyncio.wait_for(running, 10)

    asyncio.run(run())
    asyncio.run(run())


async def test_the_first_stop_after_a_relay_gave_up_lets_the_handlers_finish(memory_client: fanferro.Client) -> None:
    class Outbox(InMemoryOutbox):
        async def claim_batch(self, limit: int) -> list[OutboxRecord]:
            await handling.wait()
            raise OSError("the database is gone")

    queue = memory_client.queue("run-gave-up")
    consumer = memory_client.consumer(queue, wait_time=1)
    OutboxRelay(memory_client, Outbox(), poll_interval=0.01, max_store_failures=1)
    handling, go_on = asyncio.Event(), asyncio.Event()

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        handling.set()
        await go_on.wait()

    async with memory_client:
        await queue.send({"n": 0})
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await wait_for(lambda: consumer.state == "stopping")
        memory_client.stop()
        await asyncio.sleep(0.05)
        go_on.set()
        with pytest.raises(OSError, match="database"):
            await asyncio.wait_for(run, 10)
        assert consumer.stats().processed == 1


async def test_a_relay_that_no_run_starts_is_told_once(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("fanferro.client._RELAYS_START_WITHIN", 0.2)
    warnings: list[str] = []
    memory_client.on("config.warning", lambda event: warnings.append(event.message))
    consumer = memory_client.consumer(memory_client.queue("run-alone", dead_letter=fanferro.DeadLetterQueue("d")))
    consumer.default(_ignore)
    by_hand = OutboxRelay(memory_client, InMemoryOutbox(), name="by hand")
    beside = OutboxRelay(memory_client, InMemoryOutbox(), name="beside")
    OutboxRelay(memory_client, InMemoryOutbox(), name="forgotten")
    async with memory_client:
        await by_hand.run_once()
        runs = [
            asyncio.create_task(memory_client.run(target, install_signal_handlers=False))
            for target in (consumer, beside)
        ]
        await wait_for(lambda: bool(warnings))
        await asyncio.sleep(0.4)
        memory_client.stop()
        await asyncio.wait_for(asyncio.gather(*runs), 10)
    [warning] = warnings
    assert "'forgotten' does not run" in warning
    assert "run_once()" in warning  # a job that first calls it later than this is not wrong


async def test_a_second_run_of_a_relay_is_told_when_nobody_awaits_it(memory_client: fanferro.Client) -> None:
    # As applications for fanferro 0.12 ran it: in a task of its own, beside client.run().
    warnings: list[str] = []
    memory_client.on("config.warning", lambda event: warnings.append(event.message))
    relay = OutboxRelay(memory_client, InMemoryOutbox())
    async with memory_client:
        relaying = asyncio.create_task(relay.run())
        await wait_for(lambda: relay.state == "running")
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await wait_for(lambda: bool(warnings))
        assert "a second run was refused" in warnings[0]
        assert "already running" in warnings[0]
        relay.stop()
        await relaying
        with pytest.raises(RuntimeError, match="already running"):
            await run
