"""Stops that come early, late or are cancelled themselves: every one of them ends what it is for.

``tests/unit/test_properties_lifecycle.py`` looks for such orders of calls at random; these are those that it found.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import itertools
import threading
import time
from typing import TYPE_CHECKING, Any

import pytest

import fanferro
from fanferro.outbox import InMemoryOutbox, OutboxRecord, OutboxRelay
from fanferro.testing import memory_client as new_memory_client
from fanferro.testing import wait_for
from tests.helpers import OrderCreated

if TYPE_CHECKING:
    from collections.abc import Coroutine, Sequence


async def _ignore(message: fanferro.Message[Any]) -> None:
    pass


async def _turns(count: int) -> None:
    for _ in range(count):
        await asyncio.sleep(0)


async def _stop(client: fanferro.Client, target: fanferro.Consumer | OutboxRelay, how: str) -> None:
    if how == "close":
        await client.close()
    elif how == "request_stop":
        assert isinstance(target, fanferro.Consumer)
        target.request_stop()
    elif isinstance(target, OutboxRelay):
        target.stop()
    else:
        await target.stop()


def _slow_start(consumer: fanferro.Consumer, monkeypatch: pytest.MonkeyPatch) -> asyncio.Event:
    """Holds up the start of ``consumer`` until the event is set, as a slow AWS does."""
    ready, resolve = asyncio.Event(), consumer.queue.resolve

    async def slowly() -> Any:
        await ready.wait()
        return await resolve()

    monkeypatch.setattr(consumer.queue, "resolve", slowly)
    return ready


@pytest.mark.parametrize("how", ["request_stop", "stop", "close"])
async def test_a_stop_reaches_a_run_whose_task_has_not_begun(how: str, memory_client: fanferro.Client) -> None:
    consumer = memory_client.consumer("stops-early", _ignore, wait_time=1)
    async with memory_client:
        run = asyncio.create_task(consumer.run(install_signal_handlers=False))
        await _stop(memory_client, consumer, how)
        await asyncio.wait_for(run, 5)
        assert consumer.state == "created"
        # Only the runs called before it: the next one runs.
        run = asyncio.create_task(consumer.run(install_signal_handlers=False))
        await wait_for(lambda: consumer.state == "running")
        consumer.request_stop()
        await asyncio.wait_for(run, 5)


@pytest.mark.parametrize("how", ["stop", "close"])
async def test_a_stop_reaches_a_relay_whose_task_has_not_begun(how: str, memory_client: fanferro.Client) -> None:
    relay = OutboxRelay(memory_client, InMemoryOutbox(), poll_interval=0.05)
    async with memory_client:
        run = asyncio.create_task(relay.run())
        await _stop(memory_client, relay, how)
        await asyncio.wait_for(run, 5)
        assert relay.state == "created"


def test_runs_are_still_coroutine_functions() -> None:
    assert inspect.iscoroutinefunction(fanferro.Consumer.run)
    assert inspect.iscoroutinefunction(OutboxRelay.run)


@pytest.mark.parametrize("requests", [1, 2])
async def test_a_stop_requested_while_the_consumer_starts(
    requests: int, memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    consumer = memory_client.consumer("stops-starting", _ignore, wait_time=1)
    ready = _slow_start(consumer, monkeypatch)
    run = asyncio.create_task(consumer.run(install_signal_handlers=False))
    await wait_for(lambda: consumer.state == "starting")
    for _ in range(requests):
        consumer.request_stop()
    assert consumer._asked_to_stop()
    ready.set()
    await asyncio.wait_for(run, 5)
    assert consumer.state == "stopped"
    assert consumer._force_stop is (requests == 2)


async def test_a_stop_cancelled_while_the_consumer_starts_still_stops_it(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # As one cancelled later, whose shutdown goes on: a time limit around stop() left the consumer running.
    consumer = memory_client.consumer("stops-cancelled", _ignore, wait_time=1)
    ready = _slow_start(consumer, monkeypatch)
    start = asyncio.create_task(consumer.start())
    await wait_for(lambda: consumer.state == "starting")
    stop = asyncio.create_task(consumer.stop(drain_timeout=7, abort_receives=False))
    await _turns(2)
    stop.cancel()
    await asyncio.wait([stop])
    ready.set()
    await start
    assert consumer.state == "stopping"
    assert consumer._drain_deadline is not None
    assert 0 < consumer._drain_deadline - time.monotonic() <= 7
    assert not consumer._aborting
    await asyncio.wait_for(consumer.stop(), 5)
    assert consumer.state == "stopped"


@pytest.mark.parametrize("how", ["request_stop", "stop", "close"])
async def test_a_stop_ends_run_until_idle(how: str, memory_client: fanferro.Client) -> None:
    # It went on looking at the queue, which nobody read any more, until its timeout.
    queue = memory_client.queue("stops-idle")
    handled: list[int] = []

    async def handler(message: fanferro.Message[Any]) -> None:
        handled.append(message.json()["n"])
        await _stop(memory_client, consumer, how)

    consumer = memory_client.consumer(queue, handler, concurrency=1, prefetch=0, batch_size=1, wait_time=1)
    for n in range(3):
        await queue.send({"n": n})
    await asyncio.wait_for(consumer.run_until_idle(idle_for=30, timeout=60), 5)
    assert consumer.state == "stopped"
    if how != "request_stop":  # seen at the next look, up to 50 ms later
        assert handled == [0]


@pytest.mark.parametrize("how", ["run", "run_until_idle"])
async def test_a_second_request_before_the_first_is_seen_skips_the_drain(
    how: str, memory_client: fanferro.Client
) -> None:
    queue, handling = memory_client.queue("stops-twice"), asyncio.Event()

    async def handler(message: fanferro.Message[Any]) -> None:
        handling.set()
        await asyncio.sleep(3600)

    consumer = memory_client.consumer(queue, handler, wait_time=1)  # it drains for 30 s
    await queue.send({"n": 1})
    running = consumer.run(install_signal_handlers=False) if how == "run" else consumer.run_until_idle(timeout=60)
    task = asyncio.create_task(running)
    await asyncio.wait_for(handling.wait(), 5)
    consumer.request_stop()
    consumer.request_stop()
    await asyncio.wait_for(task, 10)
    assert consumer.state == "stopped"


async def test_the_most_urgent_of_the_stops_cancelled_during_a_start_counts(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    consumer = memory_client.consumer("stops-urgent", _ignore, wait_time=1)
    ready = _slow_start(consumer, monkeypatch)
    start = asyncio.create_task(consumer.start())
    await wait_for(lambda: consumer.state == "starting")
    for calling in (consumer.stop(drain_timeout=0, abort_receives=True), consumer.stop(abort_receives=False)):
        stop = asyncio.create_task(calling)
        await _turns(2)
        stop.cancel()
        await asyncio.wait([stop])
    ready.set()
    await start
    assert consumer._drain_deadline is not None
    assert consumer._drain_deadline <= time.monotonic()
    assert consumer._aborting
    await asyncio.wait_for(consumer.stop(), 5)


async def test_run_until_idle_is_not_ended_by_a_request_before_it(memory_client: fanferro.Client) -> None:
    # request_stop() says nothing to a consumer that start() started: it goes on, and did nothing here.
    queue, handled = memory_client.queue("stops-earlier"), []

    async def handler(message: fanferro.Message[Any]) -> None:
        handled.append(message.id)

    consumer = memory_client.consumer(queue, handler, wait_time=1)
    async with memory_client:
        await consumer.start()
        consumer.request_stop()
        consumer.request_stop()
        await queue.send_batch([{"n": n} for n in range(5)])
        await asyncio.wait_for(consumer.run_until_idle(), 20)
    assert len(handled) == 5


@pytest.mark.parametrize("restart", [False, True])
@pytest.mark.parametrize("prefetched", [False, True])
async def test_a_group_ends_with_the_run_of_its_handler(
    prefetched: bool, restart: bool, memory_client: fanferro.Client
) -> None:
    # A handler that ignored its cancellation, and ended after the stop, went on with the group's next message: that
    # one was back in the queue by then.
    queue, handled, let_go = memory_client.queue("stops-group.fifo"), [], asyncio.Event()

    async def handler(message: fanferro.Message[Any]) -> None:
        handled.append(message.json()["n"])
        await message.ack()
        while not let_go.is_set():
            with contextlib.suppress(asyncio.CancelledError):
                await let_go.wait()

    policy = fanferro.ShutdownPolicy(drain_timeout=0, cancel_timeout=0.05, release_prefetched=prefetched)
    consumer = memory_client.consumer(queue, handler, wait_time=1, shutdown=policy)
    async with memory_client:
        await queue.send_batch([fanferro.OutgoingMessage(body={"n": n}, group_id="g") for n in range(2)])
        await consumer.start()
        await wait_for(lambda: bool(handled) and not consumer.stats().engine.buffered)
        await consumer.stop()
        [stuck] = consumer._tasks
        if restart:
            consumer.pause()
            await consumer.start()
        let_go.set()
        await asyncio.wait([stuck], timeout=5)
        assert handled == [0]
        assert (await queue.approximate_count()).visible == 1


@pytest.mark.parametrize("swallows", [True, False])
@pytest.mark.parametrize(
    ("release_prefetched", "release_unfinished", "visible"),
    [(True, True, 2), (True, False, 2), (False, True, 2), (False, False, 0)],
)
async def test_a_group_begins_no_message_after_the_drain_deadline(
    release_prefetched: bool, release_unfinished: bool, visible: int, swallows: bool, memory_client: fanferro.Client
) -> None:
    # It did once a cancelled handler returned as if nothing was, and the stop released the message meanwhile.
    # And with a handler that is cancelled, only its group knew the messages that waited, and they stayed hidden.
    queue, handled = memory_client.queue("stops-late.fifo"), []

    async def handler(message: fanferro.Message[Any]) -> None:
        handled.append(message.json()["n"])
        with contextlib.suppress(*([asyncio.CancelledError] if swallows else [])):
            await asyncio.sleep(3600)

    policy = fanferro.ShutdownPolicy(
        drain_timeout=0, release_prefetched=release_prefetched, release_unfinished=release_unfinished
    )
    consumer = memory_client.consumer(queue, handler, wait_time=1, visibility_timeout=60, shutdown=policy)
    async with memory_client:
        await queue.send_batch([fanferro.OutgoingMessage(body={"n": n}, group_id="g") for n in range(3)])
        await consumer.start()
        await wait_for(lambda: bool(handled) and not consumer.stats().engine.buffered)
        await consumer.stop()
        assert handled == [0]
        # What the handler had is unfinished, unless it returned: then it is acked.
        assert (await queue.approximate_count()).visible == visible + (release_unfinished and not swallows)


@pytest.mark.parametrize("release_unfinished", [True, False])
@pytest.mark.parametrize("ending", ["requeue", "dead_letter", "raise"])
async def test_a_handler_that_outlives_the_stop_adds_no_copy(
    ending: str, release_unfinished: bool, memory_client: fanferro.Client
) -> None:
    # The consumer is closed and can no longer delete the message: a copy would be handled beside it.
    queue = memory_client.queue("outlived", dead_letter=fanferro.DeadLetterQueue("outlived-dlq"))
    let_go, results = asyncio.Event(), list[type[BaseException]]()

    async def handler(message: fanferro.Message[Any]) -> None:
        while not let_go.is_set():
            with contextlib.suppress(asyncio.CancelledError):
                await let_go.wait()
        if ending == "raise":
            raise ValueError
        try:
            await (message.requeue() if ending == "requeue" else message.dead_letter("too late"))
        except fanferro.FanferroError as error:
            results.append(type(error))

    consumer = memory_client.consumer(
        queue,
        handler,
        wait_time=1,
        retry=fanferro.RetryPolicy(strategy="requeue"),
        shutdown=fanferro.ShutdownPolicy(drain_timeout=0, cancel_timeout=0.05, release_unfinished=release_unfinished),
    )
    async with memory_client:
        await queue.send({"n": 1})
        await consumer.start()
        await wait_for(lambda: bool(consumer._tasks))
        await consumer.stop()
        [stuck] = consumer._tasks
        let_go.set()
        await asyncio.wait([stuck], timeout=5)
        assert results == ([] if ending == "raise" else [fanferro.ShutdownError])
        assert (await queue.approximate_count()).total == 1
        dead_letters = queue.dead_letter_queue
        assert dead_letters is not None
        assert (await dead_letters.approximate_count()).total == 0


@pytest.mark.parametrize("batch", [False, True])
@pytest.mark.parametrize("ends", ["stop", "close"])
async def test_a_handler_stops_its_consumer_with_an_eager_task_factory(
    ends: str, batch: bool, memory_client: fanferro.Client
) -> None:
    # Its task began before the consumer knew it, and the stop waited for the handler that waited for the stop.
    asyncio.get_running_loop().set_task_factory(asyncio.eager_task_factory)
    queue, returned = memory_client.queue("stops-eager"), []
    consumer = memory_client.consumer(queue, wait_time=1, shutdown=fanferro.ShutdownPolicy(drain_timeout=20))

    async def end() -> None:
        await (consumer.stop() if ends == "stop" else memory_client.close())
        returned.append(consumer.state)

    if batch:

        @consumer.route(OrderCreated, batch=fanferro.Batch(max_size=1))
        async def handle_batch(messages: list[fanferro.Message[OrderCreated]]) -> None:
            await end()
    else:

        @consumer.default
        async def handle(message: fanferro.Message[Any]) -> None:
            await end()

    async with memory_client:
        await queue.send(OrderCreated(order_id=1))
        run = asyncio.create_task(consumer.run(install_signal_handlers=False))
        await asyncio.wait_for(run, 5)
    assert returned == ["stopping"]
    assert _visible(memory_client, queue) == 0


async def test_the_task_factory_of_the_application_makes_the_handlers_tasks(memory_client: fanferro.Client) -> None:
    # Tools that trace or watch tasks install one.
    made: list[str] = []

    def factory(loop: asyncio.AbstractEventLoop, coroutine: Any, **options: Any) -> asyncio.Task[Any]:
        made.append(coroutine.__qualname__)
        return asyncio.Task(coroutine, loop=loop, **options)

    queue, handled = memory_client.queue("stops-factory"), []
    consumer = memory_client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated, batch=fanferro.Batch(max_size=1))
    async def handle_batch(messages: list[fanferro.Message[OrderCreated]]) -> None:
        handled.extend(messages)

    async with memory_client:
        asyncio.get_running_loop().set_task_factory(factory)
        await queue.send(OrderCreated(order_id=1))
        await consumer.run_until_idle(idle_for=0.1, timeout=5)
    assert len(handled) == 1
    assert {"Consumer._run", "Consumer._run_batch"} <= set(made)


@pytest.mark.parametrize("release_unfinished", [True, False])
async def test_a_group_goes_on_after_a_handler_that_cancels_itself(
    release_unfinished: bool, memory_client: fanferro.Client
) -> None:
    queue, handled = memory_client.queue("stops-itself.fifo"), []

    async def handler(message: fanferro.Message[Any]) -> None:
        handled.append(message.json()["n"])
        if len(handled) == 1:
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
            await asyncio.sleep(0)

    policy = fanferro.ShutdownPolicy(release_unfinished=release_unfinished)  # which says nothing before a stop
    consumer = memory_client.consumer(queue, handler, wait_time=1, visibility_timeout=60, shutdown=policy)
    async with memory_client:
        await queue.send_batch([fanferro.OutgoingMessage(body={"n": n}, group_id="g") for n in range(3)])
        await consumer.start()
        await wait_for(lambda: len(handled) == 4, timeout=10)
        await consumer.stop()
    assert handled == [0, 0, 1, 2]


@pytest.mark.parametrize("eager", [False, True])
@pytest.mark.parametrize("runs", ["consumer", "client"])
@pytest.mark.parametrize("handler_first", [True, False])
async def test_an_application_that_cancels_every_task_leaves_unfinished_messages(
    handler_first: bool, runs: str, eager: bool, memory_client: fanferro.Client
) -> None:
    if eager:
        asyncio.get_running_loop().set_task_factory(asyncio.eager_task_factory)
    queue, handling = memory_client.queue("stops-all-left.fifo"), asyncio.Event()

    async def handler(message: fanferro.Message[Any]) -> None:
        handling.set()
        await asyncio.sleep(60)

    policy = fanferro.ShutdownPolicy(release_unfinished=False, release_prefetched=False)
    consumer = memory_client.consumer(queue, handler, wait_time=1, visibility_timeout=60, shutdown=policy)
    async with memory_client:
        await queue.send_batch([fanferro.OutgoingMessage(body={"n": n}, group_id="g") for n in range(3)])
        run = asyncio.create_task(
            (consumer if runs == "consumer" else memory_client).run(install_signal_handlers=False)
        )
        await asyncio.wait_for(handling.wait(), 5)
        tasks = asyncio.all_tasks() - {asyncio.current_task(), run}
        others = sorted(tasks, key=lambda task: task.get_name().startswith("fanferro-"))  # the handler's before those
        for task in [*others, run] if handler_first else [run, *others]:
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.wait_for(run, 5)
        await wait_for(lambda: consumer.state == "stopped")
        assert _visible(memory_client, queue) == 0


async def test_run_until_idle_raises_what_stopped_the_consumer(memory_client: fanferro.Client) -> None:
    assert memory_client.broker is not None
    consumer = memory_client.consumer("stops-lost", _ignore, wait_time=1, max_receive_failures=1)
    await consumer.queue.resolve()
    memory_client.broker.fail("sqs:ReceiveMessage", code="AccessDenied", status=403)
    with pytest.raises(fanferro.AccessDeniedError):
        await asyncio.wait_for(consumer.run_until_idle(idle_for=30, timeout=60), 10)


@pytest.mark.parametrize("first", ["dispatcher", "run"])
async def test_an_application_that_cancels_every_task_stops_its_consumer(
    first: str, memory_client: fanferro.Client
) -> None:
    # The usual end of an application that runs its event loop itself. Which task is cancelled first is chance:
    # with the dispatcher first, run() ended with an AssertionError and did not wait for the consumer's end.
    queue, handling = memory_client.queue("stops-all"), asyncio.Event()
    cleaned: list[bool] = []

    async def handler(message: fanferro.Message[Any]) -> None:
        handling.set()
        try:
            await asyncio.sleep(60)
        finally:
            await asyncio.sleep(0.05)  # a second cancellation would cut this short
            cleaned.append(True)

    consumer = memory_client.consumer(queue, handler, wait_time=1)
    async with memory_client:
        await queue.send({"n": 1})
        run = asyncio.create_task(consumer.run(install_signal_handlers=False))
        await asyncio.wait_for(handling.wait(), 5)
        assert consumer._dispatcher is not None
        chosen = [consumer._dispatcher, run] if first == "dispatcher" else [run, consumer._dispatcher]
        for task in (*chosen, *consumer._tasks):
            task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(run, 5)
        await wait_for(lambda: consumer.state == "stopped")
        assert cleaned == [True]
        await wait_for(lambda: _visible(memory_client, queue) == 1)


def _visible(client: fanferro.Client, queue: fanferro.Queue) -> int:
    assert client.broker is not None
    return sum(not message["in_flight"] for message in client.broker.queue_messages(queue.url))


async def test_a_run_ends_with_a_dispatcher_that_was_cancelled(memory_client: fanferro.Client) -> None:
    consumer = memory_client.consumer("stops-dispatcher", _ignore, wait_time=1)
    run = asyncio.create_task(consumer.run(install_signal_handlers=False))
    await wait_for(lambda: consumer.state == "running")
    assert consumer._dispatcher is not None
    consumer._dispatcher.cancel()
    await _turns(1)
    await asyncio.wait_for(consumer.stop(), 5)
    await asyncio.wait_for(run, 5)
    assert consumer.state == "stopped"


@pytest.mark.parametrize("turns", [0, 1, 3])
async def test_a_stop_that_is_cancelled_with_every_task_ends_for_those_who_wait(
    turns: int, memory_client: fanferro.Client
) -> None:
    # Every later stop() and close(), also that of leaving `async with client`, raised its CancelledError.
    queue, handling = memory_client.queue("stops-twice"), asyncio.Event()

    async def handler(message: fanferro.Message[Any]) -> None:
        handling.set()
        await asyncio.sleep(60)

    consumer = memory_client.consumer(queue, handler, wait_time=1)
    async with memory_client:
        await queue.send({"n": 1})
        await consumer.start()
        await asyncio.wait_for(handling.wait(), 5)
        stop = asyncio.create_task(consumer.stop())
        await wait_for(lambda: consumer.state == "stopping", interval=0)
        await _turns(turns)
        for task in asyncio.all_tasks() - {asyncio.current_task(), stop}:
            task.cancel()
        await asyncio.wait_for(stop, 5)
        assert consumer.state == "stopped"
        assert _visible(memory_client, queue) == 1
        await memory_client.close()


async def test_an_application_that_cancels_every_task_does_not_wait_for_a_long_poll(
    memory_client: fanferro.Client,
) -> None:
    # As the end of asyncio.run() does: its process would stay for up to 20 more seconds.
    policy = fanferro.ShutdownPolicy(abort_receives=False)
    consumer = memory_client.consumer("stops-long-poll", _ignore, wait_time=20, shutdown=policy)
    async with memory_client:
        await consumer.start()
        await asyncio.sleep(0.2)  # its first long poll has begun
        stop = asyncio.create_task(consumer.stop())
        await wait_for(lambda: consumer.state == "stopping", interval=0)
        await _turns(3)
        for task in asyncio.all_tasks() - {asyncio.current_task(), stop}:
            task.cancel()
        await asyncio.wait_for(stop, 5)
        assert consumer.state == "stopped"


def test_a_consumer_cancelled_as_it_started_lets_go_of_its_queue() -> None:
    # Its dispatcher had not begun, and was cancelled before it ran any code: the consumer received on, without anyone
    # to handle the messages.
    client = new_memory_client()
    consumer = client.consumer("stops-at-once", _ignore, wait_time=1)

    async def start() -> None:
        await consumer.start()
        for task in asyncio.all_tasks() - {asyncio.current_task()}:
            task.cancel()

    asyncio.run(start())
    assert consumer.state == "stopped"

    async def another() -> None:
        handled = asyncio.Event()

        async def handler(message: fanferro.Message[Any]) -> None:
            handled.set()

        async with client, client.consumer("stops-at-once", handler, wait_time=1):
            await client.queue("stops-at-once").send({"n": 1})
            await asyncio.wait_for(handled.wait(), 5)

    asyncio.run(another())


async def test_the_last_step_of_a_stop_is_not_cut_off(memory_client: fanferro.Client) -> None:
    # The engine sends the last releases in it: cut off, close() returned before they were sent, and a process that
    # ended then left its messages hidden until their visibility timeouts ran out.
    class Engine:
        closed = False

        def __init__(self, engine: Any) -> None:
            self._engine = engine

        def __getattr__(self, attribute: str) -> Any:
            return getattr(self._engine, attribute)

        async def close(self, release: bool) -> None:
            closing.set()
            await asyncio.sleep(0.05)
            await self._engine.close(release)
            self.closed = True

    closing = asyncio.Event()
    consumer = memory_client.consumer("stops-last", _ignore, wait_time=1)
    await consumer.start()
    engine = consumer._engine = Engine(consumer._engine)
    stop = asyncio.create_task(consumer.stop())
    await asyncio.wait_for(closing.wait(), 5)
    assert consumer._stop_task is not None
    consumer._stop_task.cancel()
    await _turns(2)
    consumer._stop_task.cancel()
    await asyncio.wait_for(stop, 5)
    assert engine.closed


async def test_a_dispatcher_that_failed_does_not_keep_handlers_from_ending(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Its error went on into the stop, which skipped the drain: the handler ran on after stop() returned.
    queue, handling = memory_client.queue("stops-failed"), asyncio.Event()
    finished: list[bool] = []

    async def handler(message: fanferro.Message[Any]) -> None:
        handling.set()
        await asyncio.sleep(0.2)
        finished.append(True)

    def fail(*args: object) -> None:
        raise OSError("telemetry")

    consumer = memory_client.consumer(queue, handler, wait_time=1)
    async with memory_client:
        await queue.send({"n": 1})
        await consumer.start()
        await asyncio.wait_for(handling.wait(), 5)
        monkeypatch.setattr(memory_client._telemetry, "record_consumed", fail)
        await queue.send({"n": 2})
        await wait_for(lambda: consumer._dispatcher is not None and consumer._dispatcher.done())
        await asyncio.wait_for(consumer.stop(), 5)
        assert finished == [True]


async def test_a_handler_left_running_does_not_count_for_the_next_run(memory_client: fanferro.Client) -> None:
    queue, handling, let_go = memory_client.queue("stops-stuck"), asyncio.Event(), asyncio.Event()

    async def handler(message: fanferro.Message[Any]) -> None:
        handling.set()
        while not let_go.is_set():
            with contextlib.suppress(asyncio.CancelledError):
                await let_go.wait()

    policy = fanferro.ShutdownPolicy(drain_timeout=30, cancel_timeout=0.05)
    consumer = memory_client.consumer(queue, handler, wait_time=1, shutdown=policy)
    async with memory_client:
        await queue.send({"n": 1})
        await consumer.start()
        await asyncio.wait_for(handling.wait(), 5)
        await consumer.stop(drain_timeout=0)
        await queue.purge()
        await consumer.start()
        stuck = list(consumer._left_running)
        assert len(stuck) == 1
        assert consumer.in_flight == 0
        await asyncio.wait_for(consumer.stop(), 5)  # it waited for that handler again: 30 s
        await consumer.start()
        let_go.set()
        await asyncio.wait(stuck, timeout=5)
        assert consumer.in_flight == 0  # it was -1
        await _turns(2)
        assert not consumer._left_running


async def test_a_later_stop_cuts_the_long_poll_of_the_first_short(memory_client: fanferro.Client) -> None:
    policy = fanferro.ShutdownPolicy(abort_receives=False)
    consumer = memory_client.consumer("stops-poll", _ignore, wait_time=20, shutdown=policy)
    async with memory_client:
        await consumer.start()
        await wait_for(lambda: consumer.stats().engine.receive_requests == 1)
        first = asyncio.create_task(consumer.stop())
        await asyncio.sleep(0.2)
        assert not first.done()  # it waits for the poll
        await asyncio.wait_for(consumer.stop(abort_receives=True), 5)
        await asyncio.wait_for(first, 5)


async def test_a_later_stop_gives_handlers_the_time_it_names(memory_client: fanferro.Client) -> None:
    queue, handling, ended = memory_client.queue("stops-sooner"), asyncio.Event(), []

    async def handler(message: fanferro.Message[Any]) -> None:
        handling.set()
        try:
            await asyncio.sleep(0.5 if message.json()["quick"] else 3600)
        finally:
            task = asyncio.current_task()
            assert task is not None
            ended.append((message.json()["quick"], bool(task.cancelling())))

    consumer = memory_client.consumer(queue, handler, wait_time=1)
    async with memory_client:
        await queue.send_batch([{"quick": True}, {"quick": False}])
        await consumer.start()
        await asyncio.wait_for(handling.wait(), 5)
        first = asyncio.create_task(consumer.stop(drain_timeout=None))
        await _turns(5)
        await asyncio.wait_for(consumer.stop(drain_timeout=2), 10)
        await asyncio.wait_for(first, 5)
    assert ended == [(True, False), (False, True)]


async def test_what_the_last_poll_returns_is_released(memory_client: fanferro.Client) -> None:
    # Also without release_prefetched: it came after the stop.
    queue, handled = memory_client.queue("stops-last-poll"), []

    async def handler(message: fanferro.Message[Any]) -> None:
        handled.append(message.id)

    policy = fanferro.ShutdownPolicy(abort_receives=False, release_prefetched=False)
    consumer = memory_client.consumer(queue, handler, wait_time=20, visibility_timeout=60, shutdown=policy)
    async with memory_client:
        await consumer.start()
        await wait_for(lambda: consumer.stats().engine.receive_requests == 1)
        stop = asyncio.create_task(consumer.stop())
        await asyncio.sleep(0.2)
        await queue.send({"n": 1})
        await asyncio.wait_for(stop, 10)
        counts = await queue.approximate_count()
        assert (len(handled), counts.visible, counts.in_flight) == (0, 1, 0)


@pytest.mark.parametrize(
    ("prefetched", "unfinished", "in_time", "left"),
    [
        (True, True, True, "visible"),
        (True, False, True, "visible"),
        (False, True, True, "handled"),
        (False, True, False, "visible"),
        (False, False, False, "in_flight"),
    ],
)
async def test_messages_not_dispatched_when_a_stop_comes(
    prefetched: bool,
    unfinished: bool,
    in_time: bool,
    left: str,
    memory_client: fanferro.Client,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queue, handled = memory_client.queue("stops-buffered"), []

    async def handler(message: fanferro.Message[Any]) -> None:
        handled.append(message.id)

    async def busy() -> None:
        """A dispatcher that got nothing out of the engine yet, as when the event loop is busy."""

    policy = fanferro.ShutdownPolicy(release_prefetched=prefetched, release_unfinished=unfinished)
    consumer = memory_client.consumer(queue, handler, wait_time=1, visibility_timeout=60, shutdown=policy)
    monkeypatch.setattr(consumer, "_dispatch_loop", busy)
    async with memory_client:
        await queue.send_batch([{"n": n} for n in range(6)])
        await consumer.start()
        await wait_for(lambda: consumer.stats().engine.buffered == 6)
        await asyncio.wait_for(consumer.stop(drain_timeout=30 if in_time else 0), 10)
        counts = await queue.approximate_count()
    outcome = {"handled": len(handled), "visible": counts.visible, "in_flight": counts.in_flight}
    assert outcome == {"handled": 0, "visible": 0, "in_flight": 0} | {left: 6}


async def test_a_drain_deadline_cuts_the_last_poll_short(memory_client: fanferro.Client) -> None:
    policy = fanferro.ShutdownPolicy(abort_receives=False, drain_timeout=0.5)
    consumer = memory_client.consumer("stops-deadline", _ignore, wait_time=20, shutdown=policy)
    async with memory_client:
        await consumer.start()
        await wait_for(lambda: consumer.stats().engine.receive_requests == 1)
        began = time.monotonic()
        await asyncio.wait_for(consumer.stop(), 10)
        assert time.monotonic() - began >= 0.45


async def test_a_drain_reports_who_it_waits_for_at_its_interval(memory_client: fanferro.Client) -> None:
    queue, handling = memory_client.queue("stops-reports"), []
    waited: list[tuple[int, float]] = []
    memory_client.events.subscribe(
        fanferro.EventKind.CONSUMER_DRAINING,
        lambda event: waited.append((event.fields["in_flight"], event.fields["waited"])),
    )

    async def handler(message: fanferro.Message[Any]) -> None:
        handling.append(message.id)
        await asyncio.sleep(message.json()["takes"])
        if not message.json()["takes"]:  # until the drain has reported twice
            await wait_for(lambda: len(waited) >= 2)

    policy = fanferro.ShutdownPolicy(drain_timeout=20, progress_interval=0.4)
    consumer = memory_client.consumer(queue, handler, wait_time=1, shutdown=policy)
    async with memory_client:
        await queue.send_batch([{"takes": takes} for takes in (0.1, 0.2, 0.3, 0)])
        await consumer.start()
        await wait_for(lambda: len(handling) == 4)
        await consumer.stop()
        await memory_client.events.flush()
    times = [0.0, *(seconds for _, seconds in waited)]
    assert len(times) >= 3
    assert all(later - earlier >= 0.39 for earlier, later in itertools.pairwise(times)), times
    assert waited[-1][0] == 1
    assert times[-1] < 10


async def test_a_consumer_goes_on_after_a_failed_fetch(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    queue, handled, dispatch = memory_client.queue("stops-fetch"), asyncio.Event(), fanferro.Consumer._dispatch_loop

    async def handler(message: fanferro.Message[Any]) -> None:
        handled.set()

    class Engine:
        def __init__(self, engine: Any) -> None:
            self.engine, self.failed = engine, False

        def __getattr__(self, name: str) -> Any:
            return getattr(self.engine, name)

        def next_batch(self, most: int, wait: float) -> Any:
            if not self.failed:
                self.failed = True
                raise fanferro.FanferroError("planted")
            return self.engine.next_batch(most, wait)

    async def failing(consumer: fanferro.Consumer) -> None:
        consumer._engine = Engine(consumer._engine)
        await dispatch(consumer)

    monkeypatch.setattr(fanferro.Consumer, "_dispatch_loop", failing)
    consumer = memory_client.consumer(queue, handler, wait_time=1)
    async with memory_client:
        await queue.send({"n": 1})
        await consumer.start()
        await asyncio.wait_for(handled.wait(), 10)
        await consumer.stop()


@pytest.mark.parametrize("when", ["before", "starting", "restart"])
async def test_a_pause_holds_until_resume(
    when: str, memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A circuit breaker that opened before the consumer ran, or while it started, was ignored.
    queue, handled = memory_client.queue("stops-paused"), asyncio.Event()

    async def handler(message: fanferro.Message[Any]) -> None:
        handled.set()

    consumer = memory_client.consumer(queue, handler, wait_time=1)
    async with memory_client:
        await queue.resolve()
        await queue.send({"n": 1})
        if when == "starting":
            ready = _slow_start(consumer, monkeypatch)
            start = asyncio.create_task(consumer.start())
            await wait_for(lambda: consumer.state == "starting")
            consumer.pause()
            ready.set()
            await start
        else:
            consumer.pause()
            await consumer.start()
        if when == "restart":
            await consumer.stop()
            await consumer.start()
        assert consumer.health().paused
        await asyncio.sleep(0.2)
        assert not handled.is_set()
        consumer.resume()
        await asyncio.wait_for(handled.wait(), 5)
        assert not consumer.health().paused


@pytest.mark.parametrize("how", ["client.run", "relay.run"])
async def test_a_handler_cannot_run_a_relay(how: str, memory_client: fanferro.Client) -> None:
    # Relays stop after the consumers, which wait for their handlers: a shutdown took until the drain timed out.
    queue, relay = memory_client.queue("stops-relay"), OutboxRelay(memory_client, InMemoryOutbox())
    errors: list[str] = []

    async def handler(message: fanferro.Message[Any]) -> None:
        with pytest.raises(RuntimeError) as raised:
            await (memory_client.run(relay, install_signal_handlers=False) if how == "client.run" else relay.run())
        errors.append(str(raised.value))
        # In a task of its own it holds up nobody.
        tasks.append(asyncio.create_task(relay.run()))

    tasks: list[asyncio.Task[None]] = []
    async with memory_client:
        await queue.send({"n": 1})
        async with memory_client.consumer(queue, handler, wait_time=1):
            await wait_for(lambda: relay.state == "running")
        assert "run by a handler of consumer 'stops-relay'" in errors[0]
        await asyncio.wait_for(memory_client.close(), 5)
        await asyncio.wait_for(asyncio.gather(*tasks), 5)


async def test_an_event_hook_can_close_the_client(memory_client: fanferro.Client) -> None:
    # close() waits for async hooks: it waited for the one that called it, and cancelled it after 5 s.
    consumer = memory_client.consumer("stops-hook", _ignore, wait_time=1)
    closed = asyncio.Event()

    @memory_client.on("consumer.stopped")
    async def close(event: fanferro.Event) -> None:
        await memory_client.close()
        closed.set()

    async with memory_client:
        async with consumer:
            pass
        await asyncio.wait_for(closed.wait(), 3)


async def test_event_hooks_that_close_the_client_do_not_wait_for_each_other(memory_client: fanferro.Client) -> None:
    queue, closed = memory_client.queue("stops-hooks"), []
    consumer = memory_client.consumer(queue, _ignore, wait_time=1)

    @memory_client.on("message.processed")
    async def close(event: fanferro.Event) -> None:
        await memory_client.close()
        closed.append(event)

    await queue.send_batch([{"n": n} for n in range(3)])
    await consumer.start()
    await wait_for(lambda: len(closed) == 3, timeout=4)


async def test_closing_the_client_reaches_the_run_of_a_consumer_that_was_replaced(
    memory_client: fanferro.Client,
) -> None:
    first = memory_client.consumer("stops-replaced", _ignore, wait_time=1)
    async with memory_client:
        await first.start()
        await first.stop()
        run = asyncio.create_task(first.run(install_signal_handlers=False))
        memory_client.consumer("stops-replaced", _ignore, wait_time=1)
        assert first not in memory_client.consumers
        await memory_client.close()
        await asyncio.wait_for(run, 5)
        assert first.state == "stopped"


async def test_a_client_closed_within_its_block_is_closed_by_the_next_one_too(memory_client: fanferro.Client) -> None:
    consumer = memory_client.consumer("stops-again", _ignore, wait_time=1)
    async with memory_client:
        await consumer.start()
        await memory_client.close()
        assert consumer.state == "stopped"
    async with memory_client:
        await consumer.start()
    assert consumer.state == "stopped"


@pytest.mark.parametrize("begun", [False, True])
async def test_a_run_does_not_start_a_consumer_that_was_stopped_before_its_turn(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch, begun: bool
) -> None:
    # The stop found it created, and the run that was still starting the ones before it started it afterwards.
    seen: list[Any] = []

    async def handler(message: fanferro.Message[Any]) -> None:
        seen.append(message.json())

    async with memory_client:
        first, stopped, last = (memory_client.consumer(name, handler, wait_time=1) for name in ("a", "b", "c"))
        await stopped.queue.send({"n": 1})
        starting, go_on = asyncio.Event(), asyncio.Event()
        start = first._start

        async def slow_start() -> None:
            starting.set()
            await go_on.wait()
            await start()

        monkeypatch.setattr(first, "_start", slow_start)
        run = asyncio.create_task(memory_client.run(first, stopped, last, install_signal_handlers=False))
        if begun:
            await starting.wait()
        await stopped.stop()
        go_on.set()
        await wait_for(lambda: last.state == "running")
        assert (first.state, stopped.state) == ("running", "created")
        memory_client.stop()
        await run
        assert seen == []
        # One that is called after the stop starts it.
        again = asyncio.create_task(memory_client.run(stopped, install_signal_handlers=False))
        await wait_for(lambda: seen == [{"n": 1}])
        memory_client.stop()
        await again


async def test_a_run_that_ends_does_not_keep_the_next_one_from_starting_its_consumer(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with memory_client:
        first, second = (memory_client.consumer(name, _ignore, wait_time=1) for name in ("a", "b"))
        before = asyncio.create_task(memory_client.run(second, install_signal_handlers=False))
        await wait_for(lambda: second.state == "running")
        go_on = asyncio.Event()
        start = first._start

        async def slow_start() -> None:
            await go_on.wait()
            await start()

        monkeypatch.setattr(first, "_start", slow_start)
        memory_client.stop()
        after = asyncio.create_task(memory_client.run(first, second, install_signal_handlers=False))
        await before
        assert second.state == "stopped"
        go_on.set()
        await wait_for(lambda: second.state == "running")
        memory_client.stop()
        await after


async def test_a_run_called_while_the_client_closes_does_not_wait_for_ever(memory_client: fanferro.Client) -> None:
    async with memory_client:
        consumer = memory_client.consumer("a", _ignore, wait_time=1)
        await consumer.start()
        close = asyncio.create_task(memory_client.close())
        await asyncio.sleep(0)  # the stop has begun
        run = asyncio.create_task(memory_client.run(consumer, install_signal_handlers=False))
        await asyncio.wait([run], timeout=5)
        if not run.done():
            run.cancel()
        with pytest.raises(fanferro.ConsumerStateError, match="stopping"):
            await run
        await close


async def test_a_run_does_not_start_a_relay_that_was_stopped_before_its_turn(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The stop found it created, and the run started it once its consumers had started.
    async with memory_client:
        consumer = memory_client.consumer("a", _ignore, wait_time=1)
        outbox = InMemoryOutbox()
        outbox.add(await memory_client.queue("elsewhere").prepare({"n": 1}))
        stopped = OutboxRelay(memory_client, outbox, poll_interval=0.01)
        other = OutboxRelay(memory_client, InMemoryOutbox(), poll_interval=0.01, name="other")
        starting, go_on = asyncio.Event(), asyncio.Event()
        start = consumer._start

        async def slow_start() -> None:
            starting.set()
            await go_on.wait()
            await start()

        monkeypatch.setattr(consumer, "_start", slow_start)
        run = asyncio.create_task(memory_client.run(consumer, stopped, other, install_signal_handlers=False))
        await starting.wait()
        stopped.stop()
        go_on.set()
        await wait_for(lambda: other.state == "running")
        assert (stopped.state, len(outbox.pending)) == ("created", 1)
        memory_client.stop()
        await run
        again = asyncio.create_task(memory_client.run(stopped, install_signal_handlers=False))
        await wait_for(lambda: not outbox.pending)
        memory_client.stop()
        await again


async def test_a_run_of_a_relay_that_was_stopped_first_ends(memory_client: fanferro.Client) -> None:
    async with memory_client:
        relay = OutboxRelay(memory_client, InMemoryOutbox(), poll_interval=0.01)
        run = asyncio.create_task(memory_client.run(relay, install_signal_handlers=False))
        relay.stop()
        await asyncio.wait([run], timeout=5)
        ended = run.done()
        memory_client.stop()
        await run
        assert ended
        assert relay.state == "created"


async def _ends(run: Coroutine[Any, Any, None]) -> None:
    """Runs what might wait for itself, and ends it if it does."""
    task = asyncio.create_task(run)
    await asyncio.wait([task], timeout=5)
    ended = task.done()
    while not task.done():
        for other in asyncio.all_tasks() - {asyncio.current_task()}:
            other.cancel()
        await asyncio.wait([task], timeout=0.1)
    assert ended, "it waits for itself"
    await task


async def test_a_handler_that_awaits_the_close_through_another_task_ends_with_the_drain(
    memory_client: fanferro.Client,
) -> None:
    # It waits for itself: nobody can tell it from a task that a handler started and does not wait for.
    shutdown = fanferro.ShutdownPolicy(drain_timeout=0.2)
    consumer = memory_client.consumer("closes", wait_time=1, shutdown=shutdown)
    ended = asyncio.Event()

    @consumer.route("order.created")
    async def handler(message: fanferro.Message[Any]) -> None:
        try:
            await asyncio.gather(memory_client.close())
        finally:
            ended.set()

    async with memory_client:
        await consumer.queue.send({"n": 1}, type="order.created")
        await _ends(consumer.run(install_signal_handlers=False))
        assert ended.is_set()
        assert (await consumer.queue.approximate_count()).visible == 1


@pytest.mark.parametrize("how", ["group", "gather"])
async def test_a_close_beside_the_relay_waits_for_it(how: str, memory_client: fanferro.Client) -> None:
    # asyncio notes that the task which runs the relay waits for the others of its group, also while it does not.
    order: list[str] = []
    marking = asyncio.Event()

    class Store(InMemoryOutbox):
        async def mark_published(self, ids: Sequence[str]) -> None:
            marking.set()
            await asyncio.sleep(0.05)
            await super().mark_published(ids)
            order.append("marked")

    async def shut_down() -> None:
        await marking.wait()
        await memory_client.close()
        order.append("closed")

    async def run() -> None:
        relay = OutboxRelay(memory_client, outbox, poll_interval=0.01)
        if how == "gather":
            others = asyncio.gather(shut_down())
            await relay.run()
            await others
        else:
            async with asyncio.TaskGroup() as group:
                group.create_task(shut_down())
                await relay.run()

    async with memory_client:
        outbox = Store()
        outbox.add(await memory_client.queue("elsewhere").prepare({"n": 1}))
        await _ends(run())
    assert order == ["marked", "closed"]


async def test_a_close_that_a_store_only_started_waits_for_the_relay(memory_client: fanferro.Client) -> None:
    # The task that closes the client and then the database is of the store's making, but the store does not wait.
    order: list[str] = []
    tasks: list[asyncio.Task[None]] = []

    async def shut_down() -> None:
        await memory_client.close()
        order.append("closed")

    class Store(InMemoryOutbox):
        async def mark_published(self, ids: Sequence[str]) -> None:
            if not tasks:
                tasks.append(asyncio.create_task(shut_down()))
            await asyncio.sleep(0.05)
            await super().mark_published(ids)
            order.append("marked")

    async with memory_client:
        outbox = Store()
        outbox.add(await memory_client.queue("elsewhere").prepare({"n": 1}))
        await asyncio.wait_for(OutboxRelay(memory_client, outbox, poll_interval=0.01).run(), 5)
        await tasks[0]
    assert order == ["marked", "closed"]


@pytest.mark.parametrize("asked", ["by the store", "before", "meanwhile", "from another thread"])
async def test_a_store_that_does_not_answer_ends_with_the_relay(
    asked: str, memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Whether it waits for the relay's own stop, in a way that nobody can see, or the database hangs.
    monkeypatch.setattr("fanferro.outbox._STOP_PATIENCE", 0.2)
    monkeypatch.setattr("fanferro.outbox._LAST_ANSWERS", 0.1)
    failures: list[fanferro.Event] = []
    memory_client.on("outbox.store_failed", failures.append)
    marking = asyncio.Event()
    closes: list[asyncio.Task[None]] = []

    class Store(InMemoryOutbox):
        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            if asked == "before":
                relay.stop()
            return await super().claim_batch(limit)

        async def mark_published(self, ids: Sequence[str]) -> None:
            marking.set()
            closed = asyncio.Event()
            if asked == "by the store":  # asyncio does not know that this waits for the task
                closes.append(asyncio.create_task(memory_client.close()))
                closes[-1].add_done_callback(lambda _: closed.set())
            await closed.wait()

    async with memory_client:
        outbox = Store()
        for number in range(3):
            outbox.add(await memory_client.queue("elsewhere").prepare({"n": number}))
        relay = OutboxRelay(memory_client, outbox, poll_interval=0.01, batch_size=1)
        run = asyncio.create_task(relay.run())
        if asked in ("meanwhile", "from another thread"):
            await marking.wait()
            await asyncio.sleep(0.3)
            assert not run.done(), "it has all the time while nobody stops the relay"
            if asked == "meanwhile":
                relay.stop()
            else:
                await asyncio.to_thread(relay.stop)
        await _ends(relay._wait_ended())
        await run
        assert relay.state == "stopped"
        await asyncio.gather(*closes)
    [failure] = failures
    assert failure.fields["method"] == "mark_published"
    assert "await client.close() in it directly" in str(failure.exception)


@pytest.mark.parametrize(
    ("call", "while_it"),
    # A cancelled client.run() lets the round go on for its round_timeout.
    [("run", "publishes"), ("run", "marks"), ("run_once", "publishes"), ("run_once", "marks"), ("client.run", "marks")],
)
async def test_a_cancelled_relay_ends_although_its_store_does_not_answer(
    call: str, while_it: str, memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # It never ended: a task group whose other task had failed, or asyncio.run() at its end, waited for good.
    monkeypatch.setattr("fanferro.outbox._STOP_PATIENCE", 0.2)
    monkeypatch.setattr("fanferro.outbox._LAST_ANSWERS", 0.1)
    reached = asyncio.Event()
    silent = True

    class Store(InMemoryOutbox):
        async def mark_published(self, ids: Sequence[str]) -> None:
            if silent:
                reached.set()
                await asyncio.Event().wait()
            await super().mark_published(ids)

        async def release(self, records: Sequence[OutboxRecord]) -> None:
            await asyncio.Event().wait()

    publish = memory_client.publish_prepared_batch

    async def publish_prepared_batch(*args: Any, **kwargs: Any) -> Any:
        if while_it == "publishes" and silent:
            reached.set()
            await asyncio.Event().wait()
        return await publish(*args, **kwargs)

    monkeypatch.setattr(memory_client, "publish_prepared_batch", publish_prepared_batch)
    async with memory_client:
        outbox = Store(lease=0.5)
        outbox.add(await memory_client.queue("elsewhere").prepare({"n": 1}))
        relay = OutboxRelay(memory_client, outbox, poll_interval=0.01)
        running = {"run": relay.run, "run_once": relay.run_once, "client.run": memory_client.run}[call]
        task = asyncio.ensure_future(running())
        await reached.wait()
        task.cancel()
        ended, _running = await asyncio.wait([task], timeout=5)
        assert ended
        assert task.cancelled()
        silent = False
        if call == "run_once":  # the next round has all the time again
            await asyncio.sleep(0.6)
            await relay.run_once()
            assert outbox.published


async def test_a_cancelled_round_has_time_although_the_run_before_it_used_up_its_own(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The seconds left from the stop of the run counted for it: what it had published was published again.
    monkeypatch.setattr("fanferro.outbox._STOP_PATIENCE", 0.1)
    monkeypatch.setattr("fanferro.outbox._LAST_ANSWERS", 0.0)
    marking = asyncio.Event()
    silent = True

    class Store(InMemoryOutbox):
        async def mark_published(self, ids: Sequence[str]) -> None:
            marking.set()
            if silent:
                await asyncio.Event().wait()
            await asyncio.sleep(0.05)
            await super().mark_published(ids)

    async with memory_client:
        outbox = Store(lease=0.1)
        outbox.add(await memory_client.queue("elsewhere").prepare({"n": 1}))
        relay = OutboxRelay(memory_client, outbox, poll_interval=0.01)
        run = asyncio.create_task(relay.run())
        await marking.wait()
        relay.stop()
        await asyncio.wait_for(run, 5)
        silent = False
        marking.clear()
        await asyncio.sleep(0.2)  # the claim runs out
        monkeypatch.setattr("fanferro.outbox._STOP_PATIENCE", 5)
        task = asyncio.create_task(relay.run_once())
        await marking.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert outbox.published


async def test_a_stop_from_another_thread_reaches_a_call_of_the_store_that_just_begins(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("fanferro.outbox._STOP_PATIENCE", 0.1)
    monkeypatch.setattr("fanferro.outbox._LAST_ANSWERS", 0.1)

    class Store(InMemoryOutbox):
        async def claim_batch(self, limit: int) -> Sequence[OutboxRecord]:
            await asyncio.Event().wait()
            return []

    async with memory_client:
        relay = OutboxRelay(memory_client, Store(), poll_interval=0.01, round_timeout=None)
        last_answer_at = relay._last_answer_at

        def stopped_meanwhile() -> float | None:
            monkeypatch.setattr(relay, "_last_answer_at", last_answer_at)
            at = last_answer_at()
            thread = threading.Thread(target=relay.stop)
            thread.start()
            thread.join()
            return at

        monkeypatch.setattr(relay, "_last_answer_at", stopped_meanwhile)
        await _ends(relay.run())


async def test_a_call_that_a_run_left_behind_does_not_end_the_next_one(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("fanferro.outbox._STOP_PATIENCE", 0.2)
    marking, hang = asyncio.Event(), [True]

    class Store(InMemoryOutbox):
        async def mark_published(self, ids: Sequence[str]) -> None:
            if hang:
                marking.set()
                await asyncio.Event().wait()
            await super().mark_published(ids)

    async with memory_client:
        outbox = Store()
        outbox.add(await memory_client.queue("elsewhere").prepare({"n": 1}))
        relay = OutboxRelay(memory_client, outbox, poll_interval=0.01)
        first = asyncio.create_task(relay.run())
        await marking.wait()
        relay.stop()
        while not first.done():
            first.cancel()
            await asyncio.wait([first], timeout=0.01)
        hang.clear()
        second = asyncio.create_task(relay.run())
        await asyncio.sleep(0.5)
        assert not second.done(), "nobody stopped it"
        relay.stop()
        await second


async def test_a_store_that_answers_again_marks_what_the_last_round_publishes_later(
    memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Only the time spent on the store counts, not that of the round, which still publishes to another queue.
    monkeypatch.setattr("fanferro.outbox._STOP_PATIENCE", 0.1)
    monkeypatch.setattr("fanferro.outbox._LAST_ANSWERS", 0.5)
    calls: list[Sequence[str]] = []
    publish = memory_client.publish_prepared_batch

    class Store(InMemoryOutbox):
        async def mark_published(self, ids: Sequence[str]) -> None:
            calls.append(ids)
            if len(calls) == 1:
                relay.stop()
                await asyncio.Event().wait()
            await asyncio.sleep(0.01)
            await super().mark_published(ids)

    async def publish_slowly(messages: Sequence[fanferro.PreparedMessage], **options: Any) -> Any:
        if messages[0].destination == slow.destination:
            await asyncio.sleep(1.5)
        return await publish(messages, **options)

    async with memory_client:
        outbox = Store()
        outbox.add(await memory_client.queue("quick").prepare({"n": 1}))
        outbox.add(slow := await memory_client.queue("slow").prepare({"n": 2}))
        relay = OutboxRelay(memory_client, outbox, poll_interval=0.01, round_timeout=None)
        monkeypatch.setattr(memory_client, "publish_prepared_batch", publish_slowly)
        await _ends(relay.run())
    assert len(calls) > 1
    assert not outbox.pending


@pytest.mark.parametrize("own_error", [None, ConnectionError("cancelled")])
async def test_what_a_store_was_told_without_an_answer_is_reported(
    own_error: Exception | None, memory_client: fanferro.Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The store may have given the record up, and then no round sees it again.
    monkeypatch.setattr("fanferro.outbox._STOP_PATIENCE", 0.1)
    monkeypatch.setattr("fanferro.outbox._LAST_ANSWERS", 0.1)
    events: list[fanferro.Event] = []
    memory_client.on("outbox.*", events.append)

    class Store(InMemoryOutbox):
        async def mark_abandoned(self, record: OutboxRecord, error: BaseException) -> None:
            await super().mark_abandoned(record, error)
            relay.stop()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                if own_error is not None:
                    raise own_error from None
                raise

    async def refuse(*_: Any, **__: Any) -> None:
        raise fanferro.ValidationError("not a message")

    async with memory_client:
        outbox = Store()
        outbox.add(await memory_client.queue("elsewhere").prepare({"n": 1}))
        relay = OutboxRelay(memory_client, outbox, poll_interval=0.01, max_attempts=1)
        monkeypatch.setattr(memory_client, "publish_prepared_batch", refuse)
        await _ends(relay.run())
    assert not outbox.pending
    assert sorted(event.kind.value for event in events) == ["outbox.record_abandoned", "outbox.store_failed"]


@pytest.mark.parametrize("closes", [1, 2])
@pytest.mark.parametrize("cancelled", [False, True])
async def test_relays_publish_what_the_last_handlers_add_also_when_the_close_is_cancelled(
    cancelled: bool, closes: int
) -> None:
    # The relay ended at the cancellation, before the consumer had drained: the record stayed until the next start.
    client, store = new_memory_client(), InMemoryOutbox()
    began, end = asyncio.Event(), asyncio.Event()
    target = client.queue("stops-last-record")

    async def handle(message: fanferro.Message[Any]) -> None:
        began.set()
        await end.wait()
        store.add(await target.prepare({"n": 1}))

    consumer = client.consumer("stops-last", handle, wait_time=1)
    relay = OutboxRelay(client, store, poll_interval=0.05)
    await client.connect()
    await target.resolve()
    await consumer.start()
    running = asyncio.create_task(relay.run())
    await consumer.queue.send({"n": 0})
    await began.wait()
    closing = [asyncio.create_task(client.close()) for _ in range(closes)]
    await _turns(5)
    if cancelled:
        closing[0].cancel()
        await asyncio.wait([closing[0]])
        await asyncio.sleep(0.2)  # rounds of the relay, had it been told to stop
    end.set()
    await asyncio.wait([running], timeout=10)
    assert (consumer.state, relay.state, store.pending) == ("stopped", "stopped", [])
    await asyncio.wait(closing)
    await client.close()


@pytest.mark.parametrize("cancelled", [False, True])
async def test_a_later_run_of_a_relay_is_stopped_by_a_close_unless_that_was_cancelled(cancelled: bool) -> None:
    client, began, end = new_memory_client(), asyncio.Event(), asyncio.Event()

    async def handle(message: fanferro.Message[Any]) -> None:
        began.set()
        await end.wait()

    consumer = client.consumer("stops-later-run", handle, wait_time=1)
    relay = OutboxRelay(client, InMemoryOutbox(), poll_interval=0.05)
    await client.connect()
    await consumer.start()
    running = asyncio.create_task(relay.run())
    await consumer.queue.send({"n": 0})
    await began.wait()
    closing = asyncio.create_task(client.close())
    await _turns(5)
    if cancelled:
        closing.cancel()
    relay.stop()
    await running
    again = asyncio.create_task(relay.run())
    end.set()
    await wait_for(lambda: consumer.state == "stopped")
    if not cancelled:
        await asyncio.wait([closing, again], timeout=10)
        assert (closing.done(), relay.state) == (True, "stopped")
    await _turns(5)
    assert relay.state == ("running" if cancelled else "stopped")
    await client.close()
    await again
