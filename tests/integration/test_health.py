"""Consumer and client health: receive failures, gaps, readiness (consumer.health(), client.health())."""

from __future__ import annotations

import asyncio
import gc
import threading
import time
import weakref
from typing import Any

import pytest

import fanferro
from fanferro import testing
from fanferro.testing import wait_for
from tests.conftest import ClientFactory


async def test_a_running_consumer_is_healthy_and_ready(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("healthy"))
    consumer = client.consumer(queue, _ignore, wait_time=1)

    before = consumer.health()
    assert before.state == "created"
    assert before.healthy(), "a restart would not help a process that is starting"
    assert not before.ready()
    assert before.not_ready() == (f"consumer {consumer.name} has not started",)
    assert not client.health().connected
    assert (before.last_receive_at, before.last_dispatch_at, before.dispatch_gap) == (None, None, None)

    async with client:
        await consumer.start()
        await wait_for(lambda: consumer.health().last_receive_at is not None)
        health = consumer.health()
        assert health.state == "running"
        assert health.consecutive_receive_failures == 0
        assert health.last_error is None
        assert health.last_dispatch_at is not None
        assert health.dispatch_gap is not None
        assert health.dispatch_gap < 5
        assert health.receive_gap < 5
        assert health.healthy()
        assert health.ready()
        assert client.health().healthy()
        assert client.health().ready()
        assert client.health().connected

        # Paused: alive, but takes no work.
        consumer.pause()
        paused = consumer.health()
        assert paused.paused
        assert paused.healthy(max_receive_gap=0)
        assert not paused.ready()
        assert not client.health().ready()
        consumer.resume()
        await consumer.stop()

    stopped = consumer.health()
    assert stopped.state == "stopped"
    assert stopped.healthy(), "it was asked to stop"
    assert client.health().problems() == ()
    assert client.health().not_ready() == (f"consumer {consumer.name} is stopped",)
    assert not client.health().connected


async def test_a_deleted_queue_shows_in_health(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("deleted"))
    consumer = client.consumer(queue, _ignore, wait_time=1)
    async with client:
        await consumer.start()
        await wait_for(lambda: consumer.health().last_receive_at is not None)
        await queue.delete()
        await wait_for(lambda: consumer.health().consecutive_receive_failures >= 2, timeout=20)
        await wait_for(lambda: consumer.health().receive_gap > 1.5, timeout=20)
        health = consumer.health()
        assert health.state == "running", "the consumer keeps retrying by default (the queue may come back)"
        error = health.last_error
        assert error is not None
        assert error.error_type == "fanferro.errors.ResourceNotFoundError"
        assert error.category == "not_found"
        assert not error.retryable
        assert error.at >= health.last_receive_at  # type: ignore[operator]
        assert consumer.stats().engine.receive_errors >= health.consecutive_receive_failures
        assert health.receive_gap > 1
        problems = health.problems(max_receive_gap=1)
        assert len(problems) == 1
        assert f"has received nothing from queue {queue.name}" in problems[0]
        assert "receives failed (last: ResourceNotFoundError" in problems[0]
        assert not health.healthy(max_receive_gap=1)
        assert not health.ready(max_receive_gap=1)
        assert health.as_dict()["last_error"]["at"] == error.at.isoformat()
        await consumer.stop()


async def test_max_receive_failures_stops_the_consumer_and_run_raises(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("gone"))
    errors: list[fanferro.Event] = []
    client.on("consumer.error", errors.append)
    consumer = client.consumer(queue, _ignore, wait_time=1, max_receive_failures=2)
    async with client:
        run = asyncio.ensure_future(consumer.run(install_signal_handlers=False))
        await wait_for(lambda: consumer.health().last_receive_at is not None)
        await queue.delete()
        with pytest.raises(fanferro.ResourceNotFoundError):
            await asyncio.wait_for(run, 30)
    assert consumer.state == "stopped"
    assert len(errors) == 1
    assert errors[0].fields["consecutive_failures"] >= 2
    assert errors[0].error is not None
    assert errors[0].error.category == "not_found"
    (problem,) = consumer.health().problems()
    assert problem.startswith(f"consumer {consumer.name} is stopped after ")
    assert "failed receives (last: ResourceNotFoundError" in problem


async def test_retryable_receive_failures_do_not_stop_the_consumer() -> None:
    broker = fanferro.MemoryBroker()
    client = testing.memory_client(broker=broker)
    queue = client.queue("throttled")
    handled: list[int] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        handled.append(message.json()["order_id"])

    consumer = client.consumer(queue, handle, wait_time=1, max_receive_failures=2)
    async with client:
        await consumer.start()
        await wait_for(lambda: consumer.health().last_receive_at is not None)
        with broker.fail("sqs:ReceiveMessage", code="ThrottlingException", resource=queue.name) as fault:
            await wait_for(lambda: consumer.health().consecutive_receive_failures >= 2, timeout=30)
            # The dispatcher checks the rule each time it runs: let it run twice with the limit reached.
            for _ in range(2):
                await _dispatcher_ran_since(consumer, time.monotonic())
                assert consumer.state == "running"
            assert consumer.health().consecutive_receive_failures >= 2
            assert consumer.state == "running"
        assert fault.failures >= 2
        await queue.send({"order_id": 1})
        await wait_for(lambda: handled == [1], timeout=30)
        assert consumer.state == "running"
        await consumer.stop()


async def _dispatcher_ran_since(consumer: fanferro.Consumer, since: float) -> None:
    """Waits until the consumer's dispatcher ran after ``since`` (monotonic), or the consumer stopped."""

    def ran() -> bool:
        dispatched = consumer._dispatched
        return consumer.state != "running" or (dispatched is not None and dispatched[0] > since)

    await wait_for(ran)


async def _ignore(message: fanferro.Message[Any]) -> None:
    pass


def test_max_receive_failures_must_be_positive() -> None:
    client = testing.memory_client()
    with pytest.raises(ValueError, match="max_receive_failures must be at least 1"):
        client.consumer("q", _ignore, max_receive_failures=0)


async def test_a_blocked_event_loop_shows_in_the_dispatch_gap() -> None:
    client = testing.memory_client()
    queue = client.queue("blocking")
    consumer = client.consumer(queue, wait_time=1)
    handled = asyncio.Event()

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        time.sleep(1.5)  # noqa: ASYNC251 - deliberately blocks the event loop
        handled.set()

    gaps: list[float] = []
    problems: list[str] = []
    sampling = threading.Event()

    def sample() -> None:
        # From another thread, like a probe that must also catch a blocked loop.
        while not sampling.is_set():
            health = consumer.health()
            if health.dispatch_gap is not None:
                gaps.append(health.dispatch_gap)
                problems.extend(health.problems(max_dispatch_gap=1))
            time.sleep(0.05)

    async with client:
        await consumer.start()
        thread = threading.Thread(target=sample)
        thread.start()
        try:
            await queue.send({"n": 1})
            await asyncio.wait_for(handled.wait(), 15)
        finally:
            sampling.set()
            thread.join()
        await wait_for(lambda: (consumer.health().dispatch_gap or 0) < 1)
        await consumer.stop()
    assert max(gaps) > 1.2
    assert any("has not dispatched messages for" in problem for problem in problems)


async def test_client_run_stops_every_consumer_and_raises_when_one_fails() -> None:
    client = testing.memory_client()
    gone = client.queue("client-run-gone")
    other = client.queue("client-run-other")
    failing = client.consumer(gone, _ignore, wait_time=1, max_receive_failures=1)
    healthy = client.consumer(other, _ignore, wait_time=1)
    async with client:
        run = asyncio.ensure_future(client.run(install_signal_handlers=False))
        await wait_for(lambda: failing.health().last_receive_at is not None)
        await gone.delete()
        with pytest.raises(fanferro.ResourceNotFoundError):
            await asyncio.wait_for(run, 30)
    assert failing.state == healthy.state == "stopped"


async def test_consumers_failing_one_after_the_other_let_the_others_drain() -> None:
    client = testing.memory_client()
    gone = client.queue("drain-gone")
    other = client.queue("drain-other")
    failing = [client.consumer(gone, _ignore, name=f"gone-{n}", wait_time=1, max_receive_failures=1) for n in range(2)]
    started = asyncio.Event()
    finished: list[int] = []
    healthy = client.consumer(other, wait_time=1)

    @healthy.default
    async def slow(message: fanferro.Message[Any]) -> None:
        started.set()
        await asyncio.sleep(1.5)
        finished.append(message.json()["n"])

    async with client:
        run = asyncio.ensure_future(client.run(install_signal_handlers=False))
        await wait_for(lambda: all(consumer.health().last_receive_at is not None for consumer in failing))
        await other.send({"n": 1})
        await asyncio.wait_for(started.wait(), 15)
        await gone.delete()
        with pytest.raises(fanferro.ResourceNotFoundError):
            await asyncio.wait_for(run, 30)
    assert finished == [1], "the healthy consumer's handler must drain, not be cancelled"


async def test_consumers_sharing_a_name_all_count_in_client_health() -> None:
    client = testing.memory_client()
    queue = client.queue("shared")
    first = client.consumer(queue, _ignore, wait_time=1)
    second = client.consumer(queue, _ignore, wait_time=1)
    third = client.consumer(queue, _ignore, wait_time=1)
    assert first.name == second.name == third.name == "shared"
    async with client:
        await first.start()
        await third.start()
        health = client.health()
        assert list(health.consumers) == ["shared", "shared#2", "shared#3"]
        assert health.consumers["shared#2"].state == "created"
        assert not health.ready(), "a consumer that is not running must not hide behind one that is"
        await first.stop()
        await third.stop()


async def test_a_consumer_that_was_replaced_leaves_the_client_healthy(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fail() -> None:
        raise RuntimeError("no start")

    async with memory_client:
        queue = memory_client.queue("health-replaced")
        failed = memory_client.consumer(queue, _ignore)
        monkeypatch.setattr(failed, "_start", fail)
        with pytest.raises(RuntimeError, match="no start"):
            await failed.start()
        assert not memory_client.health().healthy()
        for _ in range(3):  # each starts once the one before it has stopped
            consumer = memory_client.consumer(queue, _ignore, wait_time=1)
            async with consumer:
                await wait_for(lambda: memory_client.health().ready())
                assert memory_client.health().healthy()
                assert memory_client.consumers == [consumer]
        assert not memory_client.health().ready()  # none has taken the place of the last


async def test_a_consumer_that_was_removed_counts_no_more(memory_client: fanferro.Client) -> None:
    began, end = asyncio.Event(), asyncio.Event()

    async def slow(_: object) -> None:
        began.set()
        await end.wait()

    async with memory_client:
        stays = memory_client.consumer("stays", _ignore, wait_time=1)
        goes = memory_client.consumer("goes", slow, wait_time=1)
        async with stays:
            await goes.start()
            await wait_for(lambda: memory_client.health().ready())
            with pytest.raises(fanferro.ConsumerStateError, match=r"is running; stop it .*await consumer\.stop\(\)"):
                memory_client.remove(goes)
            await goes.queue.send({"n": 1})
            await began.wait()
            stopping = asyncio.create_task(goes.stop())
            await wait_for(lambda: goes.state == "stopping")
            with pytest.raises(fanferro.ConsumerStateError, match="is stopping; remove it once it has stopped"):
                memory_client.remove(goes)
            end.set()
            await stopping
            assert not memory_client.health().ready()  # it may be about to start again
            memory_client.remove(goes)
            memory_client.remove(goes)
            assert memory_client.consumers == [stays]
            assert memory_client.health().ready()
            assert list(memory_client.health().consumers) == list(memory_client.metrics().consumers) == ["stays"]
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await wait_for(lambda: memory_client.health().ready())
        assert (stays.state, goes.state) == ("running", "stopped")
        await goes.start()  # it counts again
        assert memory_client.consumers == [stays, goes]
        await goes.stop()
        assert not memory_client.health().ready()
        memory_client.stop()
        await run


async def test_a_consumer_that_failed_or_never_ran_can_be_removed(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fail() -> None:
        raise RuntimeError("no start")

    async with memory_client:
        never = memory_client.consumer("never", _ignore)
        failed = memory_client.consumer("failed", _ignore)
        monkeypatch.setattr(failed, "_start", fail)
        with pytest.raises(RuntimeError, match="no start"):
            await failed.start()
        assert not memory_client.health().healthy()
        memory_client.remove(failed)
        assert memory_client.health().healthy()
        assert not memory_client.health().ready()
        memory_client.remove(never)
        assert memory_client.health().ready()
        with pytest.raises(fanferro.ConfigurationError, match="no consumers"):
            await memory_client.run()


@pytest.mark.parametrize("begun", [False, True])
async def test_a_run_does_not_start_a_consumer_that_was_removed_before_its_turn(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch, begun: bool
) -> None:
    starting, go_on = asyncio.Event(), asyncio.Event()
    async with memory_client:
        first, removed, last = (memory_client.consumer(name, _ignore, wait_time=1) for name in ("a", "b", "c"))
        start = first._start

        async def slow() -> None:
            starting.set()
            await go_on.wait()
            await start()

        monkeypatch.setattr(first, "_start", slow)
        run = asyncio.create_task(memory_client.run(first, removed, last, install_signal_handlers=False))
        if begun:
            await starting.wait()
        memory_client.remove(removed)
        go_on.set()
        await wait_for(lambda: last.state == "running")
        assert (removed.state, memory_client.consumers) == ("created", [first, last])
        memory_client.stop()
        await run
        run = asyncio.create_task(memory_client.run(removed, install_signal_handlers=False))  # a later one does
        await wait_for(lambda: removed.state == "running")
        memory_client.stop()
        await run


async def test_a_removed_consumer_does_not_stay_in_memory(memory_client: fanferro.Client) -> None:
    async with memory_client:
        stays = memory_client.consumer("stays", _ignore, wait_time=1)
        run = asyncio.create_task(memory_client.run(stays, install_signal_handlers=False))
        await wait_for(lambda: stays.state == "running")
        consumer = memory_client.consumer("goes", _ignore, wait_time=1)
        async with consumer:
            pass
        memory_client.remove(consumer)
        gone = weakref.ref(consumer)
        del consumer
        await wait_for(lambda: gc.collect() >= 0 and gone() is None)
        memory_client.stop()
        await run


async def test_metrics_of_another_thread_miss_no_consumer_while_others_are_removed(
    memory_client: fanferro.Client,
) -> None:
    # The list became shorter while it was read, and the one after was left out.
    going = [memory_client.consumer(f"goes-{n}", _ignore) for n in range(5)]
    stays = memory_client.consumer("stays", _ignore)
    stats = type(stays).stats

    def stats_as_others_go(consumer: fanferro.Consumer) -> Any:
        if going and consumer is not stays:
            memory_client.remove(going.pop(0))
        return stats(consumer)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(type(stays), "stats", stats_as_others_go)
        assert "stays" in memory_client.metrics().consumers


async def test_only_a_consumer_of_the_client_can_be_removed(memory_client: fanferro.Client) -> None:
    consumer = testing.memory_client().consumer("orders", _ignore)
    with pytest.raises(fanferro.ConfigurationError, match="'orders' belongs to another client"):
        memory_client.remove(consumer)
    with pytest.raises(TypeError, match="takes a consumer or an outbox relay, got str"):
        memory_client.remove("orders")  # type: ignore[arg-type]


async def test_a_consumer_replaced_while_it_stops_leaves_once_it_has(memory_client: fanferro.Client) -> None:
    began, end = asyncio.Event(), asyncio.Event()

    async def slow(_: object) -> None:
        began.set()
        await end.wait()

    async with memory_client:
        queue = memory_client.queue("health-handover")
        old = memory_client.consumer(queue, slow, wait_time=1)
        await old.start()
        await queue.send({"n": 1})
        await began.wait()
        stopping = asyncio.create_task(old.stop())
        await wait_for(lambda: old.state == "stopping")
        new, other = (
            memory_client.consumer(queue, slow, wait_time=1),
            memory_client.consumer(queue, _ignore, name="other"),
        )
        await asyncio.gather(new.start(), other.start())
        assert memory_client.consumers == [old, new, other]  # it still drains
        end.set()
        await stopping
        assert memory_client.consumers == [new, other]
        await wait_for(lambda: memory_client.health().ready())
        await old.start()  # it may come back
        assert memory_client.consumers == [new, other, old]
        await old.stop()
        assert not memory_client.health().ready()


@pytest.mark.parametrize("starting", [False, True])
async def test_a_consumer_replaced_as_soon_as_it_was_asked_to_stop_leaves_too(
    starting: bool, memory_client: fanferro.Client
) -> None:
    async with memory_client:
        queue = memory_client.queue("health-asked")
        old = memory_client.consumer(queue, _ignore, wait_time=1)
        ending = asyncio.create_task(old.run(install_signal_handlers=False))
        await wait_for(lambda: old.state == ("starting" if starting else "running"), interval=0)
        stopping = asyncio.create_task(old.stop()) if starting else None
        if starting:
            await asyncio.sleep(0)
        else:
            old.request_stop()
        assert old.state != "stopping"
        new = memory_client.consumer(queue, _ignore, wait_time=1)
        async with new:
            await asyncio.wait_for(ending, 10)
            if stopping is not None:
                await stopping
            assert memory_client.consumers == [new]
            await wait_for(lambda: memory_client.health().ready())


async def test_a_consumer_replaced_between_its_start_and_a_stop_that_waited_for_it_leaves_too(
    memory_client: fanferro.Client,
) -> None:
    async with memory_client:
        queue = memory_client.queue("health-started")
        old = memory_client.consumer(queue, _ignore, wait_time=1)
        starting = asyncio.create_task(old.start())
        await wait_for(lambda: old.state == "starting", interval=0)
        stopping = asyncio.create_task(old.stop())
        await wait_for(lambda: old.state == "running", interval=0)
        assert not stopping.done()
        async with memory_client.consumer(queue, _ignore, wait_time=1) as new:
            await asyncio.gather(starting, stopping)
            assert old.state == "stopped"
            assert memory_client.consumers == [new]


async def test_run_starts_no_consumer_beside_its_successor(memory_client: fanferro.Client) -> None:
    async with memory_client:
        queue = memory_client.queue("health-run")
        pair: list[fanferro.Consumer] = []
        for number in range(3):
            if number < 2:
                pair = [memory_client.consumer(queue, _ignore, wait_time=1) for _ in range(2)]
            run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
            await wait_for(lambda: memory_client.health().ready())
            assert memory_client.consumers == pair
            memory_client.stop()
            await asyncio.wait_for(run, 10)
            assert memory_client.consumers == pair


async def test_consumers_made_side_by_side_replace_none_of_them(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fail() -> None:
        raise RuntimeError("no start")

    async with memory_client:
        queue = memory_client.queue("health-pair")
        first, second = (memory_client.consumer(queue, _ignore, wait_time=1) for _ in range(2))
        with monkeypatch.context() as patch:
            patch.setattr(first, "_start", fail)
            with pytest.raises(RuntimeError, match="no start"):
                await memory_client.run(install_signal_handlers=False)
        async with second:
            assert not memory_client.health().healthy()  # nothing has replaced the first
        run = asyncio.create_task(memory_client.run(install_signal_handlers=False))
        await wait_for(lambda: memory_client.health().ready())
        assert [first.state, second.state] == ["running", "running"]
        memory_client.stop()
        await asyncio.wait_for(run, 10)


async def test_the_metrics_name_every_consumer_of_a_queue_as_the_health_does() -> None:
    # The second hid the first.
    client = fanferro.testing.memory_client()
    queue = client.queue("orders")
    first, second = client.consumer(queue), client.consumer(queue)

    async def handle(message: fanferro.Message[bytes]) -> None: ...

    async with client:
        for consumer in (first, second):
            consumer.default(handle)
            await consumer.start()
        assert list(client.metrics().consumers) == list(client.health().consumers) == ["orders", "orders#2"]
