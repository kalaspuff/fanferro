from __future__ import annotations

import asyncio
import os
import signal
import time
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest

import fanferro
import fanferro.client as client_module
import fanferro.consumer as consumer_module
from fanferro.testing import consume_until, memory_client, wait_for
from tests.conftest import ClientFactory
from tests.helpers import OrderCreated


async def test_heartbeats_protect_slow_handlers(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("slow"), attributes=fanferro.QueueAttributes(visibility_timeout=2))
    receive_counts: list[int] = []
    extended: list[fanferro.Event] = []
    client.on("lease.extended", extended.append)
    consumer = client.consumer(queue, wait_time=1, concurrency=2, heartbeat=fanferro.Heartbeat(interval=0.5))

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        receive_counts.append(message.receive_count)
        await asyncio.sleep(5)

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: consumer.stats().processed == 1, timeout=30)
    assert receive_counts == [1], "the message must not be redelivered while it is being processed"
    assert len(extended) >= 3
    assert consumer.stats().engine.lease_extensions >= 3


async def test_sub_second_visibility_timeouts_round_up(client_factory: ClientFactory, name: Any) -> None:
    # SQS takes whole seconds: 0.5 s must not become 0 (the message would be redelivered at once).
    client = client_factory()
    queue = client.queue(name("sub-second"))
    receive_counts: list[int] = []
    consumer = client.consumer(queue, wait_time=1, visibility_timeout=0.5, pollers=2)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        receive_counts.append(message.receive_count)
        await asyncio.sleep(2)

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await wait_for(lambda: bool(receive_counts))
        await asyncio.sleep(2.5)
        await consumer.stop()
    assert receive_counts == [1]


async def test_graceful_shutdown_waits_for_in_flight(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("drain"))
    started = asyncio.Event()
    finished: list[int] = []
    draining: list[fanferro.Event] = []
    client.on("consumer.draining", draining.append)
    consumer = client.consumer(
        queue, wait_time=1, shutdown=fanferro.ShutdownPolicy(drain_timeout=10, progress_interval=0.2)
    )

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        started.set()
        await asyncio.sleep(1)
        finished.append(order.order_id)

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await asyncio.wait_for(started.wait(), 15)
        await consumer.stop()
        assert finished == [1]
        assert consumer.state == "stopped"
        assert draining, "progress events are emitted while draining"
        assert (await queue.approximate_count()) == fanferro.QueueCounts(visible=0, in_flight=0, delayed=0)


async def test_drain_timeout_cancels_and_releases(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("stuck"), attributes=fanferro.QueueAttributes(visibility_timeout=60))
    started = asyncio.Event()
    cancelled: list[bool] = []
    consumer = client.consumer(
        queue, wait_time=1, shutdown=fanferro.ShutdownPolicy(drain_timeout=0.3, cancel_timeout=2)
    )

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        started.set()
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.append(True)
            raise

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await asyncio.wait_for(started.wait(), 15)
        began = time.monotonic()
        await consumer.stop()
        assert time.monotonic() - began < 5
        assert cancelled == [True]
        # The unfinished message was released: another consumer gets it right away.
        second: list[int] = []
        again = client.consumer(queue, wait_time=1, name="second")

        @again.route(OrderCreated)
        async def redo(message: fanferro.Message[OrderCreated]) -> None:
            second.append(message.receive_count)

        await consume_until(again, lambda: len(second) == 1)
    assert second == [2]


async def test_unfinished_messages_are_left_when_not_released(client_factory: ClientFactory, name: Any) -> None:
    # ShutdownPolicy(release_unfinished=False): messages whose handlers were cancelled stay invisible
    # until their visibility timeout runs out (they were released as their deliveries were dropped).
    client = client_factory()
    queue = client.queue(name("leave-unfinished"), attributes=fanferro.QueueAttributes(visibility_timeout=60))
    started: list[int] = []
    policy = fanferro.ShutdownPolicy(drain_timeout=0, cancel_timeout=2, release_unfinished=False)
    consumer = client.consumer(queue, wait_time=1, concurrency=3, prefetch=0, shutdown=policy)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        started.append(order.order_id)
        await asyncio.sleep(3600)

    async with client:
        await queue.send_batch([OrderCreated(order_id=index) for index in range(3)])
        await consumer.start()
        await wait_for(lambda: len(started) == 3)
        await consumer.stop()
        counts = await queue.approximate_count()
    assert counts.visible == 0, counts
    assert counts.in_flight == 3, counts
    assert consumer.stats().engine.messages_released == 0


async def test_a_busy_consumer_releases_unfinished_messages_at_once(client_factory: ClientFactory, name: Any) -> None:
    # No long poll is in flight while every slot is busy (the poller waits for a free one), so
    # stopping has no aborted poll to guard against: the released message is visible right away
    # instead of after the long poll's wait time (on SQS).
    client = client_factory()
    queue = client.queue(name("busy-stop"), attributes=fanferro.QueueAttributes(visibility_timeout=60))
    started = asyncio.Event()
    policy = fanferro.ShutdownPolicy(drain_timeout=0, cancel_timeout=2)
    consumer = client.consumer(queue, wait_time=20, concurrency=1, prefetch=0, shutdown=policy)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        started.set()
        await asyncio.sleep(3600)

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await asyncio.wait_for(started.wait(), 15)
        await asyncio.sleep(0.5)
        await consumer.stop()
        await asyncio.sleep(2)
        counts = await queue.approximate_count()
    assert counts.visible == 1, counts


# Stopping wakes the dispatcher's and the event pump's waits and aborts the long poll in flight: it
# takes milliseconds. Bounds tight enough to notice a stop that waited for the dispatcher's 0.5 s or
# the pump's 1 s wait instead failed on loaded CI runners, so the tests lengthen both waits: a stop
# that waits for them runs into their 5 s fallbacks, far above a bound that a slow runner keeps to.
STOPPED_WITHOUT_WAITING = 3.0


@pytest.fixture
def long_waits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(consumer_module, "_DELIVERY_WAIT", 30.0)
    monkeypatch.setattr(client_module, "_EVENTS_WAIT", 30.0)


@pytest.mark.usefixtures("long_waits")
async def test_stop_returns_immediately_when_idle(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("idle-stop"))
    consumer = client.consumer(queue, wait_time=20)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None: ...

    async with client:
        await consumer.start()
        await wait_for(lambda: consumer.stats().engine.receive_requests >= 1)
        await asyncio.sleep(0.2)  # a long poll is in flight
        began = time.monotonic()
        await consumer.stop()
        elapsed = time.monotonic() - began
    assert consumer.state == "stopped"
    assert elapsed < STOPPED_WITHOUT_WAITING, f"stop() took {elapsed:.3f} s"


async def test_long_polls_outlast_a_configured_operation_timeout(client_factory: ClientFactory, name: Any) -> None:
    # An operation timeout meant for publishing must not cut long polls short.
    client = client_factory(timeouts=fanferro.Timeouts(operation=1.0))
    queue = client.queue(name("operation-timeout"))
    failures: list[fanferro.Event] = []
    client.on("receive.failed", failures.append)
    received: list[int] = []
    consumer = client.consumer(queue, wait_time=3)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        received.append(order.order_id)

    async with client:
        await consumer.start()
        await asyncio.sleep(1.5)
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: received == [1])
    assert not failures, failures[0].message


async def test_stop_waits_for_running_handlers(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("busy-stop"))
    started = asyncio.Event()
    finished: list[int] = []
    consumer = client.consumer(queue, wait_time=20)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        started.set()
        await asyncio.sleep(1)
        finished.append(order.order_id)

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await asyncio.wait_for(started.wait(), 15)
        began = time.monotonic()
        await consumer.stop()
        elapsed = time.monotonic() - began
        assert finished == [1]
        assert 0.5 < elapsed < 2.5, f"stop() took {elapsed:.3f} s"
        assert consumer.stats().engine.messages_acked == 1
        assert (await queue.approximate_count()) == fanferro.QueueCounts(visible=0, in_flight=0, delayed=0)


async def test_stop_mid_stream_loses_nothing(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("restart"), attributes=fanferro.QueueAttributes(visibility_timeout=2))
    seen: set[int] = set()
    first = client.consumer(queue, wait_time=2, concurrency=2, prefetch=4)

    @first.route(OrderCreated)
    async def slow(order: OrderCreated) -> None:
        await asyncio.sleep(0.05)
        seen.add(order.order_id)

    async with client:
        await queue.send_batch([OrderCreated(order_id=i) for i in range(30)])
        await first.start()
        await wait_for(lambda: len(seen) >= 5)
        await first.stop()
        assert len(seen) < 30
        second = client.consumer(queue, wait_time=1, name="second")

        @second.route(OrderCreated)
        async def rest(order: OrderCreated) -> None:
            seen.add(order.order_id)

        # Messages handed to the aborted long poll reappear after their visibility timeout.
        await consume_until(second, lambda: len(seen) == 30, timeout=60)
    assert seen == set(range(30))


async def test_stop_can_wait_for_the_last_long_poll(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("polite-stop"))
    first = client.consumer(queue, wait_time=1, shutdown=fanferro.ShutdownPolicy(abort_receives=False))
    done: list[int] = []

    @first.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        done.append(order.order_id)

    async with client:
        await first.start()
        await wait_for(lambda: first.stats().engine.receive_requests >= 1)
        await first.stop()  # waits up to wait_time for the long poll in flight
        # No abandoned long poll can hide this message: the next consumer gets it right away.
        await queue.send(OrderCreated(order_id=1))
        second = client.consumer(queue, wait_time=1, name="second")

        @second.route(OrderCreated)
        async def again(order: OrderCreated) -> None:
            done.append(order.order_id)

        began = time.monotonic()
        await consume_until(second, lambda: done == [1], timeout=20)
    assert time.monotonic() - began < 5


@pytest.mark.usefixtures("long_waits")
async def test_client_close_is_immediate_and_keeps_events(memory_client: fanferro.Client, name: Any) -> None:
    queue = memory_client.queue(name("close"))
    kinds: list[str] = []
    memory_client.on("consumer.*", lambda event: kinds.append(event.kind.value))
    consumer = memory_client.consumer(queue, wait_time=20)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None: ...

    await memory_client.__aenter__()
    await consumer.start()
    await asyncio.sleep(0.1)
    began = time.monotonic()
    await memory_client.close()  # stops the consumer and the event pump
    elapsed = time.monotonic() - began
    assert consumer.state == "stopped"
    assert elapsed < STOPPED_WITHOUT_WAITING, f"close() took {elapsed:.3f} s"
    assert "consumer.stopped" in kinds, "the engine's last event is dispatched before close() returns"


@pytest.mark.parametrize("call", ["consumer.stop", "client.close"])
async def test_a_handler_can_stop_its_consumer(memory_client: fanferro.Client, name: Any, call: str) -> None:
    # Regression: the stop waited for the handler that awaited it, so it hung until the drain
    # timeout (forever with drain_timeout=None), then cancelled the handler and released its message.
    queue = memory_client.queue(name("stop-inside"))
    consumer = memory_client.consumer(queue, wait_time=1, shutdown=fanferro.ShutdownPolicy(drain_timeout=None))
    returned: list[str] = []

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        await (consumer.stop() if call == "consumer.stop" else memory_client.close())
        returned.append(consumer.state)

    kinds: list[str] = []
    memory_client.on("*", lambda event: kinds.append(event.kind.value))
    await memory_client.__aenter__()
    await queue.send(OrderCreated(order_id=1))
    await asyncio.wait_for(consumer.run(install_signal_handlers=False), 10)
    assert (await queue.approximate_count()).total == 0  # acked, not released
    if call == "client.close":  # completes once the consumer stopped, without another close()
        assert memory_client._closing is not None
        await asyncio.wait_for(memory_client._closing, 10)
    else:
        await memory_client.close()
    assert kinds[-1] == "consumer.stopped"
    assert returned == ["stopping"]
    assert consumer.state == "stopped"


@pytest.mark.parametrize("state", ["running", "starting"])
async def test_a_cancelled_close_still_stops_the_consumers(
    memory_client: fanferro.Client, name: Any, monkeypatch: pytest.MonkeyPatch, state: str
) -> None:
    # Regression: close() gathered the stops, whose tasks had not started when a cancellation came
    # at once (a shutdown timeout): the consumers went on running, as did one still starting.
    queue = memory_client.queue(name("cancelled-close"))
    consumer = memory_client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None: ...

    await memory_client.__aenter__()
    resolving = asyncio.Event()  # a start that waits, like one resolving its queue on AWS
    if state == "starting":
        start = consumer._start

        async def slow_start(**options: Any) -> None:
            await resolving.wait()
            await start(**options)

        monkeypatch.setattr(consumer, "_start", slow_start)
    starting = asyncio.ensure_future(consumer.start())
    if state == "running":
        await starting
    else:
        await asyncio.sleep(0)
    assert consumer.state == state
    closing = asyncio.ensure_future(memory_client.close())
    await asyncio.sleep(0)
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing
    resolving.set()
    await starting
    await wait_for(lambda: consumer.state == "stopped", timeout=10)
    await memory_client.close()


async def test_handlers_closing_the_client_together_close_it_once(memory_client: fanferro.Client, name: Any) -> None:
    # A second close() from a handler must not replace the first one's background task (the
    # loop holds tasks weakly): the close completes once.
    queue = memory_client.queue(name("close-twice"))
    consumer = memory_client.consumer(queue, wait_time=1, concurrency=2)
    entered: list[int] = []
    closings: set[asyncio.Task[None] | None] = set()

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        entered.append(message.body.order_id)
        await wait_for(lambda: len(entered) == 2, timeout=10)
        await memory_client.close()
        closings.add(memory_client._closing)

    stopped: list[fanferro.Event] = []
    memory_client.on("consumer.stopped", stopped.append)
    await memory_client.__aenter__()
    await queue.send_batch([OrderCreated(order_id=1), OrderCreated(order_id=2)])
    await asyncio.wait_for(consumer.run(install_signal_handlers=False), 10)
    (closing,) = closings
    assert closing is not None
    await asyncio.wait_for(closing, 10)
    assert len(stopped) == 1
    assert consumer.state == "stopped"


async def test_nested_client_blocks_close_the_client_once(memory_client: fanferro.Client, name: Any) -> None:
    # Regression: the inner block's exit stopped the consumer the outer block ran, and the event
    # pump, so the outer block went on with no messages handled and no hooks called.
    queue = memory_client.queue(name("nested"))
    acked: list[fanferro.Event] = []
    memory_client.on("message.acked", acked.append)
    seen: list[int] = []
    consumer = memory_client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        seen.append(message.body.order_id)

    async with memory_client:
        await consumer.start()
        async with memory_client:  # e.g. a component entering the application's client
            await queue.send(OrderCreated(order_id=1))
            await wait_for(lambda: len(acked) == 1)
        assert consumer.state == "running"
        await queue.send(OrderCreated(order_id=2))
        await wait_for(lambda: len(acked) == 2)
    assert consumer.state == "stopped"
    assert seen == [1, 2]


async def test_overlapping_client_blocks_each_provision(name: Any) -> None:
    # The second block must not go on before the resources are provisioned, while the first
    # block's provisioning is still in flight.
    client = memory_client(provisioning=fanferro.Provisioning.ensure())
    queue = client.queue(name("overlap"))
    provisioned: list[bool] = []

    async def enter() -> None:
        async with client:
            provisioned.append(queue.resolved)

    await asyncio.gather(enter(), enter())
    assert provisioned == [True, True]


async def test_handlers_that_ignore_cancellation_are_reported(memory_client: fanferro.Client, name: Any) -> None:
    queue = memory_client.queue(name("stubborn"))
    errors: list[fanferro.Event] = []
    memory_client.on("consumer.error", errors.append)
    started = asyncio.Event()
    release = asyncio.Event()
    consumer = memory_client.consumer(
        queue, wait_time=1, shutdown=fanferro.ShutdownPolicy(drain_timeout=0, cancel_timeout=0.2)
    )

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        started.set()
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                continue  # swallows the cancellation

    async with memory_client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await asyncio.wait_for(started.wait(), 10)
        await consumer.stop()
        assert [event.fields["in_flight"] for event in errors] == [1]
        assert "still running" in errors[0].message
        release.set()


async def test_acks_are_batched(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("batched-acks"))
    done: list[int] = []
    consumer = client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        done.append(order.order_id)

    async with client:
        await queue.send_batch([OrderCreated(order_id=i) for i in range(50)])
        await consume_until(consumer, lambda: consumer.stats().engine.messages_acked == 50, timeout=30)
    engine = consumer.stats().engine
    assert sorted(done) == list(range(50))
    assert engine.delete_requests <= 10, engine


async def test_handlers_do_not_wait_for_automatic_acks(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("auto-acks"))
    done: list[int] = []
    consumer = client.consumer(queue, wait_time=1, concurrency=1, settle_linger=1.0)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        done.append(order.order_id)

    async with client:
        await queue.send_batch([OrderCreated(order_id=i) for i in range(10)])
        await consumer.start()
        began = time.monotonic()
        await wait_for(lambda: len(done) == 10)
        handled = time.monotonic() - began
        await wait_for(lambda: consumer.stats().engine.messages_acked == 10)
        await consumer.stop()
    assert handled < 0.9, f"handlers waited for lingering acks ({handled:.2f} s)"
    assert consumer.stats().engine.delete_requests == 1


async def test_stop_completes_automatic_acks(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("pending-acks"))
    done: list[int] = []
    consumer = client.consumer(queue, wait_time=1, settle_linger=1.0)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        done.append(order.order_id)

    async with client:
        await queue.send_batch([OrderCreated(order_id=i) for i in range(3)])
        await consumer.start()
        await wait_for(lambda: len(done) == 3)
        assert consumer.stats().engine.messages_acked == 0, "the deletes linger"
        await consumer.stop()  # waits for the deletes handlers no longer wait for
        assert consumer.stats().engine.messages_acked == 3
        assert (await queue.approximate_count()) == fanferro.QueueCounts(visible=0, in_flight=0, delayed=0)


async def test_explicit_acks_are_not_delayed_by_the_linger(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("explicit-acks"))
    done: list[int] = []
    consumer = client.consumer(queue, wait_time=1, concurrency=1, settle_linger=1.0)

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        await message.ack()  # the only running handler waits for this delete: it is sent at once
        done.append(message.body.order_id)

    async with client:
        await queue.send_batch([OrderCreated(order_id=i) for i in range(10)])
        began = time.monotonic()
        await consume_until(consumer, lambda: len(done) == 10, timeout=30)
        elapsed = time.monotonic() - began
    assert sorted(done) == list(range(10))
    assert elapsed < 5, f"explicit acks lingered ({elapsed:.1f} s for 10 messages)"


async def test_receives_are_full_batches(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("full-receives"))
    handled = 0
    consumer = client.consumer(queue, wait_time=1)

    @consumer.default
    async def handle(message: fanferro.Message[bytes]) -> None:
        nonlocal handled
        handled += 1

    async with client:
        await queue.send_batch([{"n": i} for i in range(2000)])
        await consume_until(consumer, lambda: consumer.stats().engine.messages_acked == 2000, timeout=120)
    engine = consumer.stats().engine
    assert handled == 2000
    per_receive = engine.messages_received / (engine.receive_requests - engine.empty_receives)
    assert per_receive >= 9.5, engine
    assert engine.delete_requests <= 240, engine


async def test_a_backlog_is_received_by_extra_receive_loops(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("extra-pollers"))
    handled = 0
    pollers: list[int] = []
    consumer = client.consumer(queue, wait_time=1, concurrency=100)

    @consumer.default
    async def handle(message: fanferro.Message[bytes]) -> None:
        nonlocal handled
        pollers.append(consumer.stats().engine.pollers)
        await asyncio.sleep(0.05)
        handled += 1

    async with client:
        await queue.send_batch([{"n": i} for i in range(1000)])
        await consumer.start()
        await wait_for(lambda: handled == 1000, timeout=120)
        assert max(pollers) > 1, "a single receive loop drained the backlog"
        # Extra loops end at their first receive that is not full: one long poll is left.
        await wait_for(lambda: consumer.stats().engine.pollers == 1, timeout=10)
        before = consumer.stats().engine.receive_requests
        await asyncio.sleep(2)
        assert consumer.stats().engine.receive_requests - before <= 3
        await consumer.stop()


async def test_a_slow_handler_does_not_hold_back_free_slots(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("slow-one"))
    done: list[int] = []
    release = asyncio.Event()
    consumer = client.consumer(queue, wait_time=1, prefetch=0)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        if order.order_id == 0:
            await release.wait()
        done.append(order.order_id)

    async with client:
        await queue.send(OrderCreated(order_id=0))
        await consumer.start()
        await wait_for(lambda: consumer.in_flight == 1)
        await queue.send_batch([OrderCreated(order_id=i) for i in range(1, 31)])
        began = time.monotonic()
        # Nine slots are free: they are refilled after `receive_batch_wait` instead of waiting
        # for the slow handler to complete a full batch.
        await wait_for(lambda: len(done) == 30, timeout=10)
        elapsed = time.monotonic() - began
        release.set()
        await wait_for(lambda: len(done) == 31)
        await consumer.stop()
    assert elapsed < 5, f"{elapsed:.2f} s"


async def test_concurrency_limit(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("concurrency"))
    active = 0
    peak = 0
    done: list[int] = []
    consumer = client.consumer(queue, wait_time=1, concurrency=3, prefetch=2)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0.2)
        active -= 1
        done.append(order.order_id)

    async with client:
        await queue.send_batch([OrderCreated(order_id=i) for i in range(12)])
        await consume_until(consumer, lambda: len(done) == 12, timeout=30)
    assert peak == 3


async def test_rate_limit(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("rate"))
    done: list[float] = []
    consumer = client.consumer(queue, wait_time=1, concurrency=10, rate_limit=fanferro.RateLimit(per_second=4, burst=2))

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        done.append(time.monotonic())

    async with client:
        await queue.send_batch([OrderCreated(order_id=i) for i in range(8)])
        began = time.monotonic()
        await consume_until(consumer, lambda: len(done) == 8, timeout=30)
    assert time.monotonic() - began >= 1.2


async def test_pause_and_resume(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("pause"))
    done: list[int] = []
    consumer = client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        done.append(order.order_id)

    async with client:
        await consumer.start()
        consumer.pause()
        await asyncio.sleep(1.5)
        await queue.send(OrderCreated(order_id=1))
        await asyncio.sleep(1.5)
        assert done == []
        consumer.resume()
        await wait_for(lambda: done == [1])
        await consumer.stop()


async def test_run_until_request_stop_and_client_run(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("run"))
    done: list[int] = []
    # The queue is used again right after this consumer stops: let its last long poll finish.
    consumer = client.consumer(queue, wait_time=1, shutdown=fanferro.ShutdownPolicy(abort_receives=False))

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        done.append(order.order_id)
        if order.order_id == 1:
            consumer.request_stop()

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await asyncio.wait_for(consumer.run(install_signal_handlers=False), 30)
        assert done == [1]
        assert consumer.state == "stopped"

        other = client.consumer(queue, wait_time=1, name="other")

        @other.route(OrderCreated)
        async def again(order: OrderCreated) -> None:
            done.append(order.order_id)
            client.stop()

        await queue.send(OrderCreated(order_id=2))
        await asyncio.wait_for(client.run(other, install_signal_handlers=False), 30)
    assert done == [1, 2]


@pytest.mark.skipif(not hasattr(signal, "SIGTERM") or os.name == "nt", reason="POSIX signals")
async def test_signals_stop_run(memory_client: fanferro.Client, name: Any) -> None:
    queue = memory_client.queue(name("signals"))
    consumer = memory_client.consumer(queue, wait_time=1)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None: ...

    async with memory_client:
        task = asyncio.create_task(consumer.run())
        await wait_for(lambda: consumer.state == "running")
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.wait_for(task, 15)
    assert consumer.state == "stopped"


@pytest.mark.skipif(not hasattr(signal, "SIGTERM") or os.name == "nt", reason="POSIX signals")
async def test_a_signal_stops_every_run_on_the_loop(memory_client: fanferro.Client, name: Any) -> None:
    # Regression: each run() replaced the loop's SIGTERM handler, so a signal stopped only the last
    # one started, and the first run() to end removed the handler of the others (the next signal
    # killed the process without a drain). Runs of another client on the loop share it too.
    other = fanferro.testing.memory_client()
    consumers = [
        client.consumer(client.queue(name(f"signals-{index}")), wait_time=1)
        for index, client in enumerate([memory_client, memory_client, memory_client, other])
    ]
    for consumer in consumers:

        @consumer.default
        async def handle(message: fanferro.Message[Any]) -> None: ...

    async with memory_client, other:
        runs = [asyncio.create_task(consumer.run()) for consumer in consumers[:2]]
        runs.append(asyncio.create_task(memory_client.run(consumers[2])))
        runs.append(asyncio.create_task(other.run(consumers[3])))
        await wait_for(lambda: all(consumer.state == "running" for consumer in consumers))
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.wait_for(asyncio.gather(*runs), 15)
        assert [consumer.state for consumer in consumers] == ["stopped"] * 4
        # The handlers are gone with the last run: the signal's default disposition is back.
        assert signal.getsignal(signal.SIGTERM) == signal.SIG_DFL


async def test_a_second_stop_request_skips_the_drain(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("second-request"))
    started = asyncio.Event()
    cancelled: list[bool] = []
    policy = fanferro.ShutdownPolicy(drain_timeout=60, cancel_timeout=2)
    consumer = client.consumer(queue, wait_time=1, shutdown=policy)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        started.set()
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            cancelled.append(True)
            raise

    async with client:
        await queue.send(OrderCreated(order_id=1))
        run = asyncio.create_task(consumer.run(install_signal_handlers=False))
        await asyncio.wait_for(started.wait(), 15)
        consumer.request_stop()
        await wait_for(lambda: consumer.state == "stopping")
        await asyncio.sleep(0.2)
        began = time.monotonic()
        consumer.request_stop()  # e.g. a second Ctrl-C
        await asyncio.wait_for(run, 10)
        assert time.monotonic() - began < 5
        assert cancelled == [True]
        assert consumer.state == "stopped"


async def test_a_second_client_stop_skips_the_drain(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("client-second-stop"))
    started = asyncio.Event()
    policy = fanferro.ShutdownPolicy(drain_timeout=60, cancel_timeout=2)
    consumer = client.consumer(queue, wait_time=1, shutdown=policy)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        started.set()
        await asyncio.sleep(3600)

    async with client:
        await queue.send(OrderCreated(order_id=1))
        run = asyncio.create_task(client.run(install_signal_handlers=False))
        await asyncio.wait_for(started.wait(), 15)
        client.stop()
        await wait_for(lambda: consumer.state == "stopping")
        await asyncio.sleep(0.2)
        began = time.monotonic()
        client.stop()
        await asyncio.wait_for(run, 10)
        assert time.monotonic() - began < 5
        assert consumer.state == "stopped"


async def test_concurrent_stops_wait_for_the_stop_in_progress(memory_client: fanferro.Client, name: Any) -> None:
    queue = memory_client.queue(name("concurrent-stops"))
    started = asyncio.Event()
    finish = asyncio.Event()
    consumer = memory_client.consumer(queue, wait_time=1, shutdown=fanferro.ShutdownPolicy(drain_timeout=60))

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        started.set()
        await finish.wait()

    async with memory_client:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await asyncio.wait_for(started.wait(), 15)
        first = asyncio.create_task(consumer.stop())
        await asyncio.sleep(0.1)
        second = asyncio.create_task(consumer.stop())
        await asyncio.sleep(0.3)
        assert not second.done(), "a second stop() must wait until the consumer stopped"
        finish.set()
        await asyncio.wait_for(asyncio.gather(first, second), 10)
        assert consumer.state == "stopped"
        assert consumer.stats().processed == 1

        # A shorter drain timeout cuts a stop in progress short.
        finish.clear()
        started.clear()
        await queue.send(OrderCreated(order_id=2))
        await consumer.start()
        await asyncio.wait_for(started.wait(), 15)
        graceful = asyncio.create_task(consumer.stop())
        await asyncio.sleep(0.2)
        began = time.monotonic()
        await asyncio.wait_for(consumer.stop(drain_timeout=0), 15)
        assert time.monotonic() - began < 5
        assert graceful.done()
        assert consumer.state == "stopped"


async def test_stop_while_starting(memory_client: fanferro.Client, name: Any) -> None:
    async with memory_client:
        # Declared after entering the client: start() has to resolve the queue first.
        queue = memory_client.queue(name("starting"))
        consumer = memory_client.consumer(queue, wait_time=1)

        @consumer.default
        async def handle(message: fanferro.Message[Any]) -> None: ...

        starting = asyncio.create_task(consumer.start())
        await asyncio.sleep(0)
        assert consumer.state == "starting"
        await asyncio.wait_for(consumer.stop(), 10)
        await starting
        assert consumer.state == "stopped"

        # Closing the client stops a consumer that is still starting, too.
        other = memory_client.consumer(memory_client.queue(name("starting-close")), handle, wait_time=1)
        starting = asyncio.create_task(other.start())
        await asyncio.sleep(0)
        assert other.state == "starting"
        await memory_client.close()
        await starting
        assert other.state == "stopped"


async def test_prefetched_messages_are_released_when_stopping(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("release-prefetched"))
    started = asyncio.Event()
    policy = fanferro.ShutdownPolicy(drain_timeout=5, cancel_timeout=1, abort_receives=False)
    consumer = client.consumer(queue, wait_time=1, concurrency=1, prefetch=5, shutdown=policy)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        started.set()
        await asyncio.sleep(3600)

    async with client:
        await queue.send_batch([OrderCreated(order_id=index) for index in range(6)])
        await consumer.start()
        await asyncio.wait_for(started.wait(), 15)
        await wait_for(lambda: consumer.stats().engine.in_flight == 6)
        stopping = asyncio.create_task(consumer.stop())
        # The slow handler drains for 5 s; the prefetched messages must not wait for it.
        await asyncio.sleep(2)
        counts = await queue.approximate_count()
        assert not stopping.done()
        assert counts.visible == 5, counts
        await stopping


@pytest.mark.skipif(not hasattr(signal, "SIGTERM") or os.name == "nt", reason="POSIX signals")
async def test_a_second_signal_skips_the_drain(memory_client: fanferro.Client, name: Any) -> None:
    queue = memory_client.queue(name("second-signal"))
    started = asyncio.Event()
    consumer = memory_client.consumer(
        queue, wait_time=1, shutdown=fanferro.ShutdownPolicy(drain_timeout=60, cancel_timeout=2)
    )

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        started.set()
        await asyncio.sleep(3600)

    async with memory_client:
        await queue.send(OrderCreated(order_id=1))
        task = asyncio.create_task(consumer.run())
        await asyncio.wait_for(started.wait(), 15)
        os.kill(os.getpid(), signal.SIGTERM)
        await wait_for(lambda: consumer.state == "stopping")
        await asyncio.sleep(0.2)
        began = time.monotonic()
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.wait_for(task, 10)
        assert time.monotonic() - began < 5
    assert consumer.state == "stopped"


async def test_events_and_metrics(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("observed"))
    kinds: list[str] = []
    client.on("*", lambda event: kinds.append(event.kind.value))
    consumer = client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None: ...

    async with client:
        await queue.send(OrderCreated(order_id=1))
        await consume_until(consumer, lambda: consumer.stats().processed == 1)
        await asyncio.sleep(1.2)
    for expected in (
        "resource.created",
        "publish.succeeded",
        "consumer.starting",
        "consumer.started",
        "message.received",
        "message.processed",
        "message.acked",
        "consumer.stopping",
        "consumer.stopped",
    ):
        assert expected in kinds, expected
    metrics = client.metrics()
    assert metrics.client.messages_published == 1
    stats = metrics.consumers[consumer.name]
    assert stats.processed == 1
    assert stats.engine.messages_acked == 1
    assert stats.engine.in_flight == 0


async def test_consumer_state_errors(memory_client: fanferro.Client, name: Any) -> None:
    queue = memory_client.queue(name("state"))
    empty = memory_client.consumer(queue, wait_time=1)
    with pytest.raises(fanferro.ConsumerStateError, match="no routes"):
        await empty.start()

    @empty.default
    async def handle(message: fanferro.Message[Any]) -> None: ...

    async with memory_client:
        await empty.start()
        with pytest.raises(fanferro.ConsumerStateError):
            await empty.start()
        await empty.stop()
        await empty.stop()
        await empty.start()
        await empty.stop()


async def test_tasks_cancelled_before_they_ran_are_forgotten(memory_client: fanferro.Client, name: Any) -> None:
    # Message tasks forget themselves when they end; a task cancelled before it ever ran (prefetched
    # messages scheduled at shutdown, or cancelled from outside) never does, so stopping and
    # run_until_idle must forget finished tasks themselves.
    queue = memory_client.queue(name("forget-tasks"))
    seen: list[int] = []
    policy = fanferro.ShutdownPolicy(drain_timeout=0.2, cancel_timeout=1)
    consumer = memory_client.consumer(queue, wait_time=1, shutdown=policy)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        seen.append(order.order_id)

    async with memory_client:
        await consumer.start()
        consumer._spawn(asyncio.Event().wait())  # stands in for a task that never runs
        began = time.monotonic()
        await consumer.stop()
        assert time.monotonic() - began < 2
        assert consumer.stats().active == 0
        await queue.send(OrderCreated(order_id=1))
        await consumer.run_until_idle(idle_for=0.2, timeout=15)
        # Cancelled from outside before it ran: still forgotten.
        await consumer.start()
        consumer._spawn(asyncio.Event().wait())
        for task in list(consumer._tasks):
            task.cancel()
        await queue.send(OrderCreated(order_id=2))
        await consumer.run_until_idle(idle_for=0.2, timeout=15)
    assert seen == [1, 2]


class _WithholdingEngine:
    """Delegates to a consumer's engine, but keeps the deliveries of one message group from the
    dispatcher, so that stopping finds them buffered (received, not dispatched yet)."""

    def __init__(self, engine: Any, group: str) -> None:
        self._engine = engine
        self._group = group
        self.withheld: list[Any] = []

    def __getattr__(self, attribute: str) -> Any:
        return getattr(self._engine, attribute)

    async def next_batch(self, limit: int, wait: float) -> list[Any]:
        batch = await self._engine.next_batch(limit, wait)
        self.withheld += [delivery for delivery in batch if delivery.group_id == self._group]
        return [delivery for delivery in batch if delivery.group_id != self._group]

    def drain_buffered(self) -> list[Any]:
        withheld, self.withheld = self.withheld, []
        return withheld + list(self._engine.drain_buffered())


@pytest.mark.usefixtures("long_waits")
async def test_buffered_fifo_messages_are_released_past_the_drain_deadline(
    memory_client: fanferro.Client, name: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Without release_prefetched, stopping scheduled buffered deliveries even past the drain
    # deadline, and cancelled their tasks before they ran: their group stayed in the sequencer, so
    # after a restart the group's messages were queued behind it and never processed.
    queue = memory_client.queue(f"{name('buffered')}.fifo")
    seen: list[str] = []
    blocked = asyncio.Event()
    policy = fanferro.ShutdownPolicy(drain_timeout=0.3, cancel_timeout=1, release_prefetched=False)
    consumer = memory_client.consumer(queue, wait_time=1, shutdown=policy)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        body = message.json()["id"]
        if body == "a1" and not blocked.is_set():
            blocked.set()
            await asyncio.Event().wait()  # outlasts the drain deadline: cancelled and released
        seen.append(body)

    async with memory_client:
        engines: list[_WithholdingEngine] = []

        async def dispatch() -> None:
            if not engines:  # the first run's: its dispatcher and its stop find the one that withholds
                engines.append(_WithholdingEngine(consumer._engine, "b"))
                consumer._engine = engines[0]
            await dispatch_loop()

        dispatch_loop = consumer._dispatch_loop
        monkeypatch.setattr(consumer, "_dispatch_loop", dispatch)
        await consumer.start()
        engine = engines[0]
        await queue.send({"id": "a1"}, group_id="a", deduplication_id="a1")
        await queue.send({"id": "b1"}, group_id="b", deduplication_id="b1")
        await asyncio.wait_for(blocked.wait(), 10)
        await wait_for(lambda: len(engine.withheld) == 1)
        await consumer.stop()
        assert not consumer._sequencer._pending, "released, not scheduled for a task that never runs"
        assert seen == []
        await queue.send({"id": "b2"}, group_id="b", deduplication_id="b2")
        await consume_until(consumer, lambda: len(seen) == 3, timeout=15)
    assert [body for body in seen if body.startswith("b")] == ["b1", "b2"]


@pytest.mark.usefixtures("long_waits")
async def test_a_fifo_group_whose_task_never_ran_works_after_a_restart(
    memory_client: fanferro.Client, name: Any
) -> None:
    # A group's task removes its entry from the sequencer when it ends; one cancelled before it ever
    # ran never does, and the sequencer outlived the stop: the group's next messages were queued
    # behind the stale entry without a task to process them.
    queue = memory_client.queue(f"{name('stale-group')}.fifo")
    seen: list[str] = []
    consumer = memory_client.consumer(queue, wait_time=1)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        seen.append(message.json()["id"])

    async with memory_client:
        await consumer.start()
        waiting = SimpleNamespace(sqs_message_id="1", release=AsyncMock())
        consumer._sequencer.submit("g", cast(Any, waiting))
        for task in list(consumer._tasks):
            task.cancel()  # before it ran
        await consumer.stop()
        waiting.release.assert_awaited_once()
        await queue.send({"id": "g1"}, group_id="g", deduplication_id="g1")
        await consumer.run_until_idle(idle_for=0.5, timeout=15)
    assert seen == ["g1"]


async def test_a_message_sent_after_an_aborted_poll_waits_for_its_visibility_timeout(name: Any) -> None:
    # docs/parity M10: SQS goes on serving a long poll a stopping consumer aborted, and a message
    # sent meanwhile stays invisible for its visibility timeout. MemoryBroker(orphaned_polls=True)
    # models that (MiniStack does not).
    client = fanferro.testing.memory_client(broker=fanferro.MemoryBroker(orphaned_polls=True))
    queue = client.queue(name("orphans"), attributes=fanferro.QueueAttributes(visibility_timeout=2))
    received: list[fanferro.Message[Any]] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        received.append(message)

    async with client:
        first = client.consumer(queue, handle, wait_time=3, name="first")
        await first.start()
        await asyncio.sleep(0.5)  # its long poll is in flight
        await first.stop()  # aborts the poll
        started = time.monotonic()
        await queue.send({"n": 1})
        second = client.consumer(queue, handle, wait_time=1, name="second")
        await consume_until(second, lambda: len(received) == 1, timeout=15)
    assert time.monotonic() - started >= 1.5, "taken by the aborted poll, then visible again"
    assert received[0].receive_count == 2


class _SlowDecodingEngine:
    """Delegates to a consumer's engine, but a stop that does not abort receiving hangs (a payload
    download that takes minutes) until a stop that aborts comes."""

    def __init__(self, engine: Any) -> None:
        self._engine = engine
        self.calls: list[bool] = []
        self._aborted = asyncio.Event()

    def __getattr__(self, attribute: str) -> Any:
        return getattr(self._engine, attribute)

    async def stop_receiving(self, abort: bool) -> None:
        self.calls.append(abort)
        if abort:
            self._aborted.set()
        else:
            await self._aborted.wait()
        await self._engine.stop_receiving(abort)


async def test_the_drain_deadline_cuts_short_a_stop_waiting_for_downloads(
    memory_client: fanferro.Client, name: Any
) -> None:
    # #188: a stop without abort_receives waited for claim-check downloads without a bound.
    queue = memory_client.queue(name("slow-downloads"))
    consumer = memory_client.consumer(queue, wait_time=1, shutdown=fanferro.ShutdownPolicy(abort_receives=False))

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None: ...

    async with memory_client:
        await consumer.start()
        engine = consumer._engine = _SlowDecodingEngine(consumer._engine)
        try:
            await asyncio.wait_for(asyncio.shield(consumer.stop(drain_timeout=0.2)), timeout=5)
        finally:
            engine._aborted.set()  # lets a stop that waits forever end, so that the test fails
    assert engine.calls == [False, True], "the drain deadline aborted receiving"


async def test_a_later_stop_request_cuts_short_a_stop_waiting_for_downloads(
    memory_client: fanferro.Client, name: Any
) -> None:
    queue = memory_client.queue(name("slow-downloads-later"))
    consumer = memory_client.consumer(queue, wait_time=1, shutdown=fanferro.ShutdownPolicy(abort_receives=False))

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None: ...

    async with memory_client:
        await consumer.start()
        engine = consumer._engine = _SlowDecodingEngine(consumer._engine)
        try:
            first = asyncio.ensure_future(consumer.stop(drain_timeout=None))  # waits forever
            await wait_for(lambda: engine.calls == [False])
            await asyncio.sleep(0.5)  # the first stop is waiting for receiving to stop by now
            await asyncio.wait_for(consumer.stop(drain_timeout=0), timeout=5)
            await asyncio.wait_for(first, timeout=5)
        finally:
            engine._aborted.set()
    assert engine.calls == [False, True], "the later deadline aborted receiving"


@pytest.mark.parametrize("release", [True, False], ids=["released", "left"])
def test_a_consumer_left_running_stops_when_its_event_loop_ends(name: Any, release: bool) -> None:
    # Regression: when asyncio.run() ended with a consumer still running (main raised outside
    # `async with client`, a notebook cell, a job per asyncio.run), its engine kept receiving into
    # its buffer and extending the leases of what it held, until the process exited; and a later
    # stop() on another loop raised CancelledError.
    client = fanferro.testing.memory_client()
    queue = client.queue(name("orphaned"), attributes=fanferro.QueueAttributes(visibility_timeout=2))
    shutdown = fanferro.ShutdownPolicy(release_unfinished=release)
    consumer = client.consumer(queue, wait_time=1, concurrency=2, shutdown=shutdown)
    started = asyncio.Event()

    @consumer.route(OrderCreated)
    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        started.set()
        await asyncio.sleep(3600)

    async def leave_running() -> None:
        await queue.send(OrderCreated(order_id=1))
        await consumer.start()
        await asyncio.wait_for(started.wait(), 10)

    asyncio.run(leave_running())
    assert consumer.state == "stopped"

    async def later() -> None:
        assert consumer.stats().engine.state == "stopped"
        await queue.send(OrderCreated(order_id=2))
        await asyncio.sleep(0.5)
        counts = await queue.approximate_count()
        # Released (or left to time out, as the policy says), and nothing received since.
        assert (counts.visible, counts.in_flight) == ((2, 0) if release else (1, 1))
        await consumer.stop()
        await client.close()

    asyncio.run(later())


class _GraceRecorder:
    """Stands in for a consumer's engine and notes when the last seconds of its settlements begin."""

    def __init__(self, consumer: fanferro.Consumer) -> None:
        self._engine = consumer._engine
        self._consumer = consumer
        self.active: list[int] = []
        self.at: list[float] = []
        consumer._engine = self

    def __getattr__(self, name: str) -> Any:
        return getattr(self._engine, name)

    def begin_grace(self) -> None:
        self.active.append(self._consumer._active)
        self.at.append(time.monotonic())
        self._engine.begin_grace()


async def test_the_last_seconds_of_settlements_begin_after_the_last_handler(
    memory_client: fanferro.Client, name: Any
) -> None:
    """Also when the drain deadline passed, and the handler takes long to unwind."""
    queue = memory_client.queue(name("unwinding"))
    began = asyncio.Event()

    async def handle(message: fanferro.Message[Any]) -> None:
        began.set()
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            await asyncio.sleep(0.5)
            raise

    async with memory_client:
        await queue.send({"n": 1})
        consumer = memory_client.consumer(queue, handle, wait_time=1)
        await consumer.start()
        await asyncio.wait_for(began.wait(), 10)
        recorder = _GraceRecorder(consumer)
        stopping = time.monotonic()
        await consumer.stop(drain_timeout=0.1)
        assert recorder.active == [0]
        assert recorder.at[0] - stopping > 0.55


async def test_the_last_seconds_of_settlements_begin_after_the_last_long_poll(
    memory_client: fanferro.Client, name: Any
) -> None:
    queue = memory_client.queue(name("polling"))

    async def handle(message: fanferro.Message[Any]) -> None:
        raise AssertionError("not reached")

    async with memory_client:
        consumer = memory_client.consumer(
            queue, handle, wait_time=1, shutdown=fanferro.ShutdownPolicy(abort_receives=False)
        )
        await consumer.start()
        await wait_for(lambda: consumer.stats().engine.receive_requests >= 1)
        recorder = _GraceRecorder(consumer)
        stopping = time.monotonic()
        await consumer.stop()
        assert recorder.active == [0]
        assert recorder.at[0] - stopping > 0.5


async def test_the_last_seconds_of_settlements_begin_after_the_middleware_of_a_batch(
    memory_client: fanferro.Client, name: Any
) -> None:
    """The batch gives its slot back as its handler ends; the middleware of its messages may take longer."""
    queue = memory_client.queue(name("batched"))
    handled = asyncio.Event()

    async def audit(message: fanferro.Message[Any], call_next: Any) -> None:
        await call_next(message)
        handled.set()
        await asyncio.sleep(0.5)

    async with memory_client:
        consumer = memory_client.consumer(queue, wait_time=1, middleware=[audit])

        @consumer.route(batch=fanferro.Batch(max_size=1))
        async def handle(messages: list[fanferro.Message[Any]]) -> None: ...

        await queue.send({"n": 1})
        await consumer.start()
        await asyncio.wait_for(handled.wait(), 10)
        recorder = _GraceRecorder(consumer)
        stopping = time.monotonic()
        await consumer.stop()
        assert recorder.at[0] - stopping > 0.4
        assert (await queue.approximate_count()).total == 0
