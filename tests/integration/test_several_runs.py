"""client.stop(), client.close() and signals reach every client.run() of a client, from its call on (#514)."""

from __future__ import annotations

import asyncio
import contextlib
import gc
import inspect
import os
import signal
import warnings
from collections.abc import Sequence
from typing import Any

import pytest

import fanferro
from fanferro.outbox import InMemoryOutbox, OutboxRecord, OutboxRelay
from fanferro.testing import memory_client as new_memory_client
from fanferro.testing import wait_for

STOPS = ["stop", "close", pytest.param("signal", marks=pytest.mark.skipif(os.name == "nt", reason="POSIX signals"))]


async def _ignore(message: fanferro.Message[Any]) -> None:
    pass


def _consumer(client: fanferro.Client, name: str) -> fanferro.Consumer:
    consumer = client.consumer(client.queue(name), wait_time=1)
    consumer.default(_ignore)
    return consumer


async def _stop(client: fanferro.Client, how: str) -> None:
    if how == "stop":
        client.stop()
    elif how == "close":
        await client.close()
    else:
        os.kill(os.getpid(), signal.SIGTERM)


@pytest.mark.parametrize("first", ["consumer", "relay"])
@pytest.mark.parametrize("how", STOPS)
async def test_a_consumer_and_a_relay_in_runs_of_their_own_end_in_order(
    how: str, first: str, memory_client: fanferro.Client
) -> None:
    # As in one run: the relay goes on until the consumer has drained, and makes one more round.
    outbox = InMemoryOutbox()
    queue, answers = memory_client.queue("runs-orders"), memory_client.queue("runs-answers")
    relay = OutboxRelay(memory_client, outbox, poll_interval=60)
    consumer = memory_client.consumer(queue, wait_time=1)
    handling = asyncio.Event()

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        handling.set()
        await wait_for(lambda: consumer.state == "stopping")
        await asyncio.sleep(0.1)
        outbox.add(await answers.prepare({"n": 1}))

    async with memory_client:
        await queue.send({"n": 0})
        targets: list[fanferro.Consumer | OutboxRelay] = [consumer, relay] if first == "consumer" else [relay, consumer]
        runs = [
            asyncio.create_task(memory_client.run(target, install_signal_handlers=how == "signal"))
            for target in targets
        ]
        await asyncio.wait_for(handling.wait(), 10)
        await wait_for(lambda: relay.state == "running")
        await _stop(memory_client, how)
        await asyncio.wait_for(asyncio.gather(*runs), 10)
        assert (consumer.state, relay.state) == ("stopped", "stopped")
        assert consumer.stats().processed == 1
        assert len(outbox.published) == 1
        if how == "signal":
            assert signal.getsignal(signal.SIGTERM) == signal.SIG_DFL


@pytest.mark.skipif(os.name == "nt", reason="POSIX signals")
async def test_a_relay_waits_for_a_consumer_that_runs_itself(memory_client: fanferro.Client) -> None:
    outbox = InMemoryOutbox()
    queue = memory_client.queue("runs-itself")
    relay = OutboxRelay(memory_client, outbox, poll_interval=60)
    consumer = memory_client.consumer(queue, wait_time=1)
    handling = asyncio.Event()

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        handling.set()
        await wait_for(lambda: consumer.state == "stopping")
        outbox.add(await queue.prepare({"n": 1}))

    async with memory_client:
        await queue.send({"n": 0})
        runs = [asyncio.create_task(memory_client.run(relay)), asyncio.create_task(consumer.run())]
        await asyncio.wait_for(handling.wait(), 10)
        await _stop(memory_client, "signal")
        await asyncio.wait_for(asyncio.gather(*runs), 10)
        assert len(outbox.published) == 1


@pytest.mark.parametrize("how", STOPS)
async def test_two_consumers_in_runs_of_their_own_both_end(how: str, memory_client: fanferro.Client) -> None:
    consumers = [_consumer(memory_client, f"runs-two-{index}") for index in range(2)]
    async with memory_client:
        runs = [asyncio.create_task(memory_client.run(c, install_signal_handlers=how == "signal")) for c in consumers]
        await wait_for(lambda: all(consumer.state == "running" for consumer in consumers))
        await _stop(memory_client, how)
        await asyncio.wait_for(asyncio.gather(*runs), 10)
        assert [consumer.state for consumer in consumers] == ["stopped", "stopped"]


@pytest.mark.parametrize("how", ["end", "cancel"])
@pytest.mark.parametrize("leaving", [0, 1])
async def test_a_run_that_ends_leaves_the_others_stoppable(
    leaving: int, how: str, memory_client: fanferro.Client
) -> None:
    consumers = [_consumer(memory_client, f"runs-leaving-{index}") for index in range(2)]
    relays = [OutboxRelay(memory_client, InMemoryOutbox(), name=f"relay-{index}") for index in range(2)]
    async with memory_client:
        runs = [
            asyncio.create_task(memory_client.run(*targets, install_signal_handlers=False))
            for targets in ([consumers[0], relays[0]], [relays[1]])
        ]
        await wait_for(lambda: all(relay.state == "running" for relay in relays))
        leaves, stays = runs[leaving], runs[1 - leaving]
        if how == "cancel" or leaving == 0:
            leaves.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(leaves, 10)
        else:
            relays[1].stop()
            await asyncio.wait_for(leaves, 10)
        assert relays[1 - leaving].state == "running"
        assert not stays.done()
        memory_client.stop()
        await asyncio.wait_for(stays, 10)


@pytest.mark.parametrize("how", ["stop", "close"])
async def test_a_run_that_still_starts_its_consumers_starts_no_more(how: str, memory_client: fanferro.Client) -> None:
    starting, next_one = _consumer(memory_client, "runs-starting"), _consumer(memory_client, "runs-next")
    other = _consumer(memory_client, "runs-other")
    resolving, go_on = asyncio.Event(), asyncio.Event()
    resolve = starting.queue.resolve

    async def slow() -> Any:
        resolving.set()
        await go_on.wait()
        return await resolve()

    starting.queue.resolve = slow  # type: ignore[method-assign]  # pyrefly: ignore[bad-assignment]
    begun: list[fanferro.Event] = []
    memory_client.on("consumer.starting", begun.append)
    async with memory_client:
        first = asyncio.create_task(memory_client.run(starting, next_one, install_signal_handlers=False))
        await resolving.wait()
        second = asyncio.create_task(memory_client.run(other, install_signal_handlers=False))
        await wait_for(lambda: other.state == "running")
        stopping = asyncio.create_task(_stop(memory_client, how))
        await asyncio.sleep(0.05)
        go_on.set()
        await asyncio.wait_for(asyncio.gather(first, second, stopping), 10)
        assert (starting.state, next_one.state, other.state) == ("stopped", "created", "stopped")
        assert len(begun) == 2


@pytest.mark.parametrize("beside", [False, True])
@pytest.mark.parametrize("how", ["stop", "close"])
async def test_a_run_whose_task_has_not_begun_is_stopped(
    how: str, beside: bool, memory_client: fanferro.Client
) -> None:
    consumer, relay = _consumer(memory_client, "runs-unbegun"), OutboxRelay(memory_client, InMemoryOutbox())
    other = _consumer(memory_client, "runs-unbegun-beside")
    async with memory_client:
        runs = [asyncio.create_task(memory_client.run(consumer, relay, install_signal_handlers=False))]
        if beside:
            runs.append(asyncio.create_task(memory_client.run(other, install_signal_handlers=False)))
        await _stop(memory_client, how)
        await asyncio.wait_for(asyncio.gather(*runs), 10)
        assert {consumer.state, relay.state, other.state} == {"created"}


async def test_a_stop_is_for_the_runs_called_before_it(memory_client: fanferro.Client) -> None:
    consumer = _consumer(memory_client, "runs-later")
    async with memory_client:
        memory_client.stop()
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await wait_for(lambda: consumer.state == "running")
        memory_client.stop()
        await asyncio.wait_for(run, 10)
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await wait_for(lambda: consumer.state == "running")
        memory_client.stop()
        await asyncio.wait_for(run, 10)


async def test_a_run_nobody_awaits_holds_nothing_up(memory_client: fanferro.Client) -> None:
    consumer, relay = _consumer(memory_client, "runs-unawaited"), OutboxRelay(memory_client, InMemoryOutbox())
    async with memory_client:
        unawaited = memory_client.run(consumer)
        run = asyncio.create_task(memory_client.run(relay, install_signal_handlers=False))
        await wait_for(lambda: relay.state == "running")
        memory_client.stop()
        await asyncio.wait_for(run, 10)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            del unawaited
            gc.collect()
        assert [str(warning.message) for warning in caught] == ["coroutine 'Client.run' was never awaited"]
        caught.clear()  # a warning holds the coroutine it is about
        assert not list(memory_client._runs)
        cancelled = asyncio.create_task(memory_client.run(consumer))
        cancelled.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled
        del cancelled
        await asyncio.sleep(0)  # the event loop holds the task until this step ends
        gc.collect()
        assert not list(memory_client._runs)


def test_run_is_still_a_coroutine_function(memory_client: fanferro.Client) -> None:
    # Frameworks ask before they call it, and asyncio.run() takes nothing but a coroutine.
    assert inspect.iscoroutinefunction(memory_client.run)
    assert inspect.iscoroutinefunction(fanferro.Client.run)
    with pytest.raises(fanferro.ConfigurationError, match="no consumers or outbox relays"):
        asyncio.run(memory_client.run())


async def test_a_second_stop_hurries_every_run(memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch) -> None:
    queue, outbox = memory_client.queue("runs-hurry"), InMemoryOutbox()
    consumer = memory_client.consumer(queue, wait_time=1, shutdown=fanferro.ShutdownPolicy(drain_timeout=None))
    relay = OutboxRelay(memory_client, outbox, round_timeout=None)
    handling, sending = asyncio.Event(), asyncio.Event()

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        handling.set()
        await asyncio.sleep(3600)

    async def hang(messages: Sequence[fanferro.PreparedMessage]) -> fanferro.BatchPublishResult:
        sending.set()
        await asyncio.sleep(3600)
        raise AssertionError

    monkeypatch.setattr(memory_client, "publish_prepared_batch", hang)
    async with memory_client:
        await queue.send({"n": 0})
        outbox.add(await queue.prepare({"n": 1}))
        runs = [
            asyncio.create_task(memory_client.run(target, install_signal_handlers=False))
            for target in (relay, consumer)
        ]
        await asyncio.wait_for(asyncio.gather(handling.wait(), sending.wait()), 10)
        memory_client.stop()
        await asyncio.sleep(0.1)
        assert not any(run.done() for run in runs)
        memory_client.stop()
        await asyncio.wait_for(asyncio.gather(*runs), 10)
        assert (consumer.state, relay.state) == ("stopped", "stopped")
        assert len(outbox.pending) == 1
        assert outbox.claimed == []


@pytest.mark.skipif(os.name == "nt", reason="POSIX signals")
async def test_a_hurried_relay_does_not_wait_for_a_consumer_of_another_run(memory_client: fanferro.Client) -> None:
    queue = memory_client.queue("runs-hurried-alone")
    consumer = memory_client.consumer(queue, wait_time=1)
    relay = OutboxRelay(memory_client, InMemoryOutbox())
    handling, go_on = asyncio.Event(), asyncio.Event()

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        handling.set()
        await go_on.wait()

    async with memory_client:
        await queue.send({"n": 0})
        consuming = asyncio.create_task(memory_client.run(consumer, install_signal_handlers=False))
        relaying = asyncio.create_task(memory_client.run(relay))
        await asyncio.wait_for(handling.wait(), 10)
        await wait_for(lambda: relay.state == "running")
        memory_client.stop()
        await asyncio.sleep(0.05)
        assert relay.state == "running"
        await _stop(memory_client, "signal")  # the second request for the relay's run, none for the other
        await asyncio.wait_for(relaying, 10)
        assert consumer.state == "stopping"
        go_on.set()
        await asyncio.wait_for(consuming, 10)
        assert consumer.stats().processed == 1


async def test_a_consumer_that_fails_ends_its_own_run_only(memory_client: fanferro.Client) -> None:
    failing, other = _consumer(memory_client, "runs-failing"), _consumer(memory_client, "runs-healthy")
    beside = _consumer(memory_client, "runs-beside")
    async with memory_client:
        first = asyncio.create_task(memory_client.run(failing, beside, install_signal_handlers=False))
        second = asyncio.create_task(memory_client.run(other, install_signal_handlers=False))
        await wait_for(lambda: all(c.state == "running" for c in (failing, beside, other)))
        failing._failure = fanferro.ResourceNotFoundError("the queue is gone")
        failing._begin_stop_now()
        memory_client._consumer_failed(failing)
        with pytest.raises(fanferro.ResourceNotFoundError):
            await asyncio.wait_for(first, 10)
        assert (beside.state, other.state) == ("stopped", "running")
        memory_client.stop()
        await asyncio.wait_for(second, 10)


@pytest.mark.parametrize("how", ["stop", "close"])
@pytest.mark.parametrize("turns", range(0, 40, 3))
async def test_a_stop_at_any_moment_ends_two_runs(turns: int, how: str, memory_client: fanferro.Client) -> None:
    outbox = InMemoryOutbox()
    queue = memory_client.queue("runs-any-moment")
    consumer, relay = _consumer(memory_client, "runs-any-moment"), OutboxRelay(memory_client, outbox)
    async with memory_client:
        outbox.add(await queue.prepare({"n": 1}))
        runs = [
            asyncio.create_task(memory_client.run(target, install_signal_handlers=False))
            for target in (relay, consumer)
        ]
        for _ in range(turns):
            await asyncio.sleep(0)
        await _stop(memory_client, how)
        await asyncio.wait_for(asyncio.gather(*runs), 10)
        assert consumer.state in ("created", "stopped")
        assert relay.state in ("created", "stopped")
        assert outbox.claimed == []


async def test_a_run_whose_task_nobody_keeps_goes_on(memory_client: fanferro.Client) -> None:
    # The event loop holds tasks weakly.
    consumer = _consumer(memory_client, "runs-unkept")
    async with memory_client:
        asyncio.create_task(memory_client.run(install_signal_handlers=False))  # noqa: RUF006
        await wait_for(lambda: consumer.state == "running")
        for _ in range(3):
            gc.collect()
            await asyncio.sleep(0.01)
        assert consumer.state == "running"


@pytest.mark.parametrize("how", ["stop", "cancel"])
async def test_a_relay_that_stops_waiting_for_other_consumers_logs_nothing(
    how: str, memory_client: fanferro.Client, caplog: pytest.LogCaptureFixture
) -> None:
    queue, relay = memory_client.queue("runs-quiet"), OutboxRelay(memory_client, InMemoryOutbox())
    consumer = memory_client.consumer(queue, wait_time=1)
    handling, go_on = asyncio.Event(), asyncio.Event()

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        handling.set()
        await go_on.wait()

    async with memory_client:
        await queue.send({"n": 0})
        consuming = asyncio.create_task(memory_client.run(consumer, install_signal_handlers=False))
        relaying = asyncio.create_task(memory_client.run(relay, install_signal_handlers=False))
        await asyncio.wait_for(handling.wait(), 10)
        await wait_for(lambda: relay.state == "running")
        memory_client.stop()
        await asyncio.sleep(0.05)
        assert not relaying.done()
        if how == "stop":
            memory_client.stop()
        else:
            relaying.cancel()
        await asyncio.wait([relaying], timeout=10)
        assert relaying.done()
        go_on.set()
        await asyncio.wait_for(consuming, 10)
        del relaying
        gc.collect()
    assert [record.getMessage() for record in caplog.records if record.name == "asyncio"] == []


async def test_a_run_stopped_and_cancelled_at_once_does_not_wait_for_other_consumers(
    memory_client: fanferro.Client,
) -> None:
    queue, relay = memory_client.queue("runs-cancelled"), OutboxRelay(memory_client, InMemoryOutbox())
    consumer = memory_client.consumer(queue, wait_time=1)
    handling, go_on = asyncio.Event(), asyncio.Event()

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        handling.set()
        await go_on.wait()

    async with memory_client:
        await queue.send({"n": 0})
        consuming = asyncio.create_task(memory_client.run(consumer, install_signal_handlers=False))
        relaying = asyncio.create_task(memory_client.run(relay, install_signal_handlers=False))
        await asyncio.wait_for(handling.wait(), 10)
        await wait_for(lambda: relay.state == "running")
        memory_client.stop()
        relaying.cancel()
        await asyncio.wait([relaying], timeout=5)
        assert relaying.cancelled()
        go_on.set()
        await asyncio.wait_for(consuming, 10)


@pytest.mark.parametrize("turns", range(5))
async def test_a_second_stop_hurries_however_soon_it_comes(turns: int, memory_client: fanferro.Client) -> None:
    # One turn after the first, the run had decided how to stop its consumers but not begun.
    queue = memory_client.queue("runs-soon")
    consumer = memory_client.consumer(queue, wait_time=1, shutdown=fanferro.ShutdownPolicy(drain_timeout=None))
    handling = asyncio.Event()

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        handling.set()
        await asyncio.sleep(3600)

    async with memory_client:
        await queue.send({"n": 0})
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await asyncio.wait_for(handling.wait(), 10)
        memory_client.stop()
        for _ in range(turns):
            await asyncio.sleep(0)
        memory_client.stop()
        done, _ = await asyncio.wait([run], timeout=5)
        await consumer.stop(drain_timeout=0)  # not to hang here if it was lost
        assert done


@pytest.mark.parametrize("how", ["stop", "cancel"])
async def test_a_relay_is_cut_off_also_while_a_timeout_of_its_own_ends(
    how: str, memory_client: fanferro.Client
) -> None:
    # asyncio.timeout() cancels the relay's task too, for a moment: a second stop() then did not, and was lost.
    class Store(InMemoryOutbox):
        hangs = False

        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            if self.hangs:
                await asyncio.sleep(3600)
            return []

    store = Store()
    relay = OutboxRelay(memory_client, store, poll_interval=0.001, round_timeout=None)
    async with memory_client:
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await wait_for(lambda: relay.state == "running")
        task = next(task for task in asyncio.all_tasks() if task.get_name() == "fanferro-outbox-outbox")
        async with asyncio.timeout(20):
            while not task.cancelling():  # noqa: ASYNC110 - the very step in which the pause ends
                await asyncio.sleep(0)
        store.hangs = True
        if how == "stop":
            memory_client.stop()
            memory_client.stop()
        else:
            run.cancel()
            await asyncio.sleep(0)
            run.cancel()
        done, _ = await asyncio.wait([run], timeout=3)
        task.cancel()  # not to hang here if it was lost
        assert done
        assert relay.state == "stopped"


@pytest.mark.parametrize("how", ["cancel", "fail", "stop"])
async def test_a_run_lets_go_of_a_consumer_that_another_one_started_again(
    how: str, memory_client: fanferro.Client
) -> None:
    moved, stays = _consumer(memory_client, "runs-moved"), _consumer(memory_client, "runs-stays")
    async with memory_client:
        first = asyncio.create_task(memory_client.run(moved, stays, install_signal_handlers=False))
        await wait_for(lambda: moved.state == stays.state == "running")
        await moved.stop()
        second = asyncio.create_task(memory_client.run(moved, install_signal_handlers=False))
        await wait_for(lambda: moved.state == "running")
        if how == "cancel":
            first.cancel()
            await asyncio.wait([first], timeout=10)
            assert (first.cancelled(), stays.state, moved.state) == (True, "stopped", "running")
        elif how == "fail":
            moved._failure = fanferro.ResourceNotFoundError("the queue is gone")
            moved._begin_stop_now()
            memory_client._consumer_failed(moved)
            with pytest.raises(fanferro.ResourceNotFoundError):
                await asyncio.wait_for(second, 10)
            assert stays.state == "running"
            assert not first.done()
        memory_client.stop()
        await asyncio.wait([first, second], timeout=10)
        if how != "cancel":
            await first
        assert {moved.state, stays.state} == {"stopped"}


@pytest.mark.parametrize("how", ["stop", "fail"])
async def test_a_consumer_that_the_application_restarts_stays_with_its_run(
    how: str, memory_client: fanferro.Client
) -> None:
    consumer, other = _consumer(memory_client, "runs-restarted"), _consumer(memory_client, "runs-restarted-beside")
    async with memory_client:
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await wait_for(lambda: consumer.state == other.state == "running")
        await consumer.stop()
        await consumer.start()
        with pytest.raises(fanferro.ConsumerStateError):  # a run that is refused does not take it over
            await memory_client.run(consumer, install_signal_handlers=False)
        if how == "stop":
            memory_client.stop()
            await asyncio.wait_for(run, 10)
        else:
            consumer._failure = fanferro.ResourceNotFoundError("the queue is gone")
            consumer._begin_stop_now()
            memory_client._consumer_failed(consumer)
            with pytest.raises(fanferro.ResourceNotFoundError):
                await asyncio.wait_for(run, 10)
        assert (consumer.state, other.state) == ("stopped", "stopped")


def test_a_run_left_behind_by_a_closed_event_loop_is_in_nobodys_way() -> None:
    client = new_memory_client()
    left, consumer = _consumer(client, "runs-left"), _consumer(client, "runs-next-loop")
    relay = OutboxRelay(client, InMemoryOutbox())
    loop = asyncio.new_event_loop()

    async def begin() -> asyncio.Task[None]:
        run = asyncio.create_task(client.run(left, relay, install_signal_handlers=False))
        await wait_for(lambda: left.state == relay.state == "running")
        return run

    abandoned = loop.run_until_complete(begin())
    loop.close()

    async def main() -> None:
        run = asyncio.create_task(client.run(consumer, install_signal_handlers=False))
        await wait_for(lambda: consumer.state == "running")
        client.stop()
        client.stop()  # hurries the run of this loop, and has nothing to cancel in the other
        await asyncio.wait_for(run, 10)

    asyncio.run(main())
    assert not abandoned.done()
    tasks = [abandoned, *(run.relaying[relay] for run in client._runs if relay in run.relaying)]
    assert len(tasks) == 2
    with warnings.catch_warnings():  # here, not in a later test: it has no loop
        warnings.simplefilter("ignore")
        for task in tasks:
            task._log_destroy_pending = False  # type: ignore[attr-defined]
            if (coroutine := task.get_coro()) is not None:
                with contextlib.suppress(RuntimeError):
                    coroutine.close()
        gc.collect()


async def test_a_run_that_ends_leaves_a_consumer_alone_that_the_application_started(
    memory_client: fanferro.Client,
) -> None:
    # Its relay waits for consumers that are being stopped, and stops none that goes on.
    consumer = memory_client.consumer("runs-alone", _ignore, wait_time=1)
    relay = OutboxRelay(memory_client, InMemoryOutbox())
    async with memory_client:
        await consumer.start()
        run = asyncio.create_task(memory_client.run(relay, install_signal_handlers=False))
        await wait_for(lambda: relay.state == "running")
        memory_client.stop()
        await asyncio.wait_for(run, 10)
        assert (relay.state, consumer.state) == ("stopped", "running")


async def test_a_run_raises_what_the_stop_of_a_consumer_raised(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # As consumer.run() and client.close() do: the run returned as if all had been handed back. The others still stop.
    consumers = [memory_client.consumer(name, _ignore, wait_time=1) for name in ("runs-broken", "runs-beside")]
    relay = OutboxRelay(memory_client, InMemoryOutbox())
    shut_down = consumers[0]._shut_down

    async def breaks() -> None:
        await shut_down()
        raise RuntimeError("the stop failed")

    monkeypatch.setattr(consumers[0], "_shut_down", breaks)
    async with memory_client:
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await wait_for(lambda: relay.state == "running")
        memory_client.stop()
        with pytest.raises(RuntimeError, match="the stop failed"):
            await asyncio.wait_for(run, 20)
        assert [target.state for target in (*consumers, relay)] == ["stopped"] * 3


async def test_a_run_that_a_relay_ended_raises_its_error_rather_than_that_of_a_stop(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Broken(InMemoryOutbox):
        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            raise ConnectionError("the database is gone")

    consumer = memory_client.consumer("runs-broken", _ignore, wait_time=1)
    OutboxRelay(memory_client, Broken(), max_store_failures=1)
    shut_down = consumer._shut_down

    async def breaks() -> None:
        await shut_down()
        raise RuntimeError("the stop failed")

    monkeypatch.setattr(consumer, "_shut_down", breaks)
    async with memory_client:
        with pytest.raises(ConnectionError, match="the database is gone"):
            await asyncio.wait_for(memory_client.run(install_signal_handlers=False), 20)
