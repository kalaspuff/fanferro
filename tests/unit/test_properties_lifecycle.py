"""A state machine of the life cycle of a client, its consumers and an outbox relay.

It calls start, run, stop, close and the like in any order and at any moment (also before a task began, or while
another call is still under way), while handlers fail, hang, ignore their cancellation or stop what runs them.
Whatever came before, everything that was asked to stop ends in time, nothing is handled after ``stop()`` returned,
no error or task is left behind, and every message is either done or back in its queue, visible.

The state after each call depends on how far the core's threads got, so the machine keeps no model of it: it checks
what must hold whichever came first. ``FANFERRO_HYPOTHESIS_SCALE=50`` searches longer.
"""

from __future__ import annotations

import asyncio
import contextlib
import gc
import json
import logging
import sys
import threading
from typing import TYPE_CHECKING, Any, ClassVar

import pytest
from hypothesis import HealthCheck, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, precondition, rule

import fanferro
from fanferro.batching import Batch
from fanferro.outbox import InMemoryOutbox, OutboxRelay
from fanferro.testing import memory_client
from tests.helpers import examples

if TYPE_CHECKING:
    from collections.abc import Coroutine, Iterator

_PROMPT = 5.0
"""Seconds that anything asked to end may take: its drains take 0.1 s, so it is far too long or for ever."""

_KINDS = ["ok", "ok", "slow", "fail", "hang", "ignore", "stop", "stop now", "request_stop", "close", "client.stop"]
_CONSUMERS = st.integers(0, 2)


@pytest.fixture(scope="module", autouse=True)
def runner() -> Iterator[asyncio.Runner]:
    logger = logging.getLogger("fanferro")
    level = logger.level
    logger.setLevel(logging.CRITICAL + 1)  # every example warns of queues without a dead-letter queue
    with asyncio.Runner() as runner:
        LifecycleMachine.runner = runner
        yield runner
    logger.setLevel(level)


class LifecycleMachine(RuleBasedStateMachine):
    runner: ClassVar[asyncio.Runner]

    def __init__(self) -> None:
        super().__init__()
        self.loop = self.runner.get_loop()
        self.problems: list[str] = []
        self.loop.set_exception_handler(lambda _loop, context: self.problems.append(f"loop: {context}"))
        self.unraisable = sys.unraisablehook
        sys.unraisablehook = lambda args: self.problems.append(f"unraisable: {args.exc_value!r} in {args.object!r}")
        self.threads = threading.active_count()
        self.client = memory_client()
        self.release = asyncio.Event()
        """Set at the end: lets go of the handlers that ignore their cancellation."""
        self.stuck: set[asyncio.Task[Any]] = set()
        self.tasks: dict[asyncio.Task[Any], tuple[str, int]] = {}
        """What the application has under way: what it called, for which consumer (-1: the client, -2: the relay)."""
        self.ending: set[asyncio.Task[Any]] = set()
        self.starts = [0, 0, 0]
        self.quiet = [True, True, True]
        """A stop() of the consumer returned, and nothing started it since."""
        self.sent: dict[int, int] = {}
        self.done: set[int] = set()
        self.closed = False
        shutdown = fanferro.ShutdownPolicy(drain_timeout=0.1, cancel_timeout=0.05)
        drains = fanferro.ShutdownPolicy(drain_timeout=0.1, cancel_timeout=0.05, release_prefetched=False)
        retry = fanferro.RetryPolicy(max_attempts=None, backoff=fanferro.Backoff.immediate())
        self.queues = [self.client.queue("plain"), self.client.queue("batches"), self.client.queue("groups.fifo")]
        self.consumers = [
            self.client.consumer(
                self.queues[0], self._handler(0), concurrency=2, wait_time=1, shutdown=shutdown, retry=retry
            ),
            self.client.consumer(self.queues[1], concurrency=2, wait_time=1, shutdown=shutdown, retry=retry),
            self.client.consumer(
                self.queues[2], self._handler(2), concurrency=2, wait_time=1, shutdown=drains, retry=retry
            ),
        ]

        @self.consumers[1].route(batch=Batch(max_size=3, max_wait=0.02))
        async def batch(messages: list[fanferro.Message[Any]]) -> None:
            await self._handle(1, [message.json() for message in messages])

        self.outbox = InMemoryOutbox()
        self.relay = OutboxRelay(self.client, self.outbox, poll_interval=0.02)

    # -- what runs -------------------------------------------------------------------------

    def _handler(self, index: int) -> Any:
        async def handler(message: fanferro.Message[Any]) -> None:
            await self._handle(index, [message.json()])

        return handler

    async def _handle(self, index: int, bodies: list[dict[str, Any]]) -> None:
        consumer = self.consumers[index]
        if self.quiet[index] or consumer.state not in ("running", "stopping"):
            self.problems.append(f"consumer {index} handled {bodies} after its stop ({consumer.state})")
        for body in bodies:
            await self._act(consumer, body["kind"])
        self.done.update(body["n"] for body in bodies)

    async def _act(self, consumer: fanferro.Consumer, kind: str) -> None:
        match kind:
            case "slow":
                await asyncio.sleep(0.03)
            case "fail":
                await asyncio.sleep(0.005)
                raise RuntimeError("the handler failed")
            case "hang":
                if not self.release.is_set():  # else what cancels it was before, and a message in its batch ignored it
                    await asyncio.sleep(3600)
            case "ignore":
                task = asyncio.current_task()
                assert task is not None
                self.stuck.add(task)
                while not self.release.is_set():
                    with contextlib.suppress(asyncio.CancelledError):
                        await self.release.wait()
            case "stop":
                await consumer.stop()
            case "stop now":
                await consumer.stop(drain_timeout=0, abort_receives=True)
            case "request_stop":
                consumer.request_stop()
            case "close":
                await self.client.close()
            case "client.stop":
                self.client.stop()

    # -- what the application calls --------------------------------------------------------

    def _in_loop(self, coroutine: Coroutine[Any, Any, None]) -> None:
        self.runner.run(coroutine)
        assert not self.problems, self.problems

    def _spawn(self, coroutine: Coroutine[Any, Any, Any], what: str, index: int, turns: int) -> None:
        """Runs ``coroutine`` in a task, ``turns`` turns of the loop further (0: it has not begun)."""

        async def spawn() -> None:
            self.tasks[asyncio.get_running_loop().create_task(coroutine)] = (what, index)
            await self._turn(turns)

        self._in_loop(spawn())

    async def _turn(self, turns: int) -> None:
        for _ in range(turns):
            await asyncio.sleep(0)

    def _starting(self, *indexes: int) -> None:
        for index in indexes:
            self.starts[index] += 1
            self.quiet[index] = False

    def _must_end(self, *kinds: tuple[str, int]) -> None:
        self.ending.update(task for task, kind in self.tasks.items() if kind in kinds)

    _TURNS = st.sampled_from([0, 0, 1, 2, 5, 20])

    @rule(index=_CONSUMERS, kinds=st.lists(st.sampled_from(_KINDS), min_size=1, max_size=5))
    def send(self, index: int, kinds: list[str]) -> None:
        async def send() -> None:
            for kind in kinds:
                number = len(self.sent)
                self.sent[number] = index
                group = f"g{number % 2}" if index == 2 else None
                await self.queues[index].send({"n": number, "kind": kind}, group_id=group)

        self._in_loop(send())

    @rule(index=_CONSUMERS, turns=_TURNS)
    def start(self, index: int, turns: int) -> None:
        self._starting(index)
        self._spawn(self.consumers[index].start(), "start", index, turns)

    @rule(index=_CONSUMERS, turns=_TURNS)
    def run_consumer(self, index: int, turns: int) -> None:
        self._starting(index)
        self._spawn(self.consumers[index].run(install_signal_handlers=False), "run", index, turns)

    @rule(index=_CONSUMERS, turns=_TURNS)
    def run_until_idle(self, index: int, turns: int) -> None:
        self._starting(index)
        self._spawn(self.consumers[index].run_until_idle(idle_for=0.02, timeout=60), "idle", index, turns)

    @rule(index=_CONSUMERS, turns=_TURNS, wait=st.sampled_from([0, 0.02]))
    def block_left_by_an_error(self, index: int, turns: int, wait: float) -> None:
        async def block() -> None:
            with contextlib.suppress(KeyError):
                async with self.consumers[index]:
                    await asyncio.sleep(wait)
                    raise KeyError("left")

        self._starting(index)
        self._spawn(block(), "block", index, turns)

    @rule(turns=_TURNS, numbers=st.sets(st.integers(0, 3)))
    def run_client(self, turns: int, numbers: set[int]) -> None:
        self._starting(*(numbers or {0, 1, 2}) - {3})
        chosen = [self.relay if number == 3 else self.consumers[number] for number in sorted(numbers)]
        self._spawn(self.client.run(*chosen, install_signal_handlers=False), "client.run", -1, turns)

    @rule(turns=_TURNS)
    def run_relay(self, turns: int) -> None:
        self._spawn(self.relay.run(), "relay.run", -2, turns)

    @rule()
    def add_to_outbox(self) -> None:
        async def add() -> None:
            number = len(self.sent)
            self.sent[number] = 0
            self.outbox.add(await self.queues[0].prepare({"n": number, "kind": "ok"}), str(number))

        self._in_loop(add())

    @rule(index=_CONSUMERS, turns=_TURNS, hurried=st.booleans())
    def stop(self, index: int, turns: int, hurried: bool) -> None:
        started = self.starts[index]

        async def stop() -> None:
            if hurried:
                await self.consumers[index].stop(drain_timeout=0, abort_receives=True)
            else:
                await self.consumers[index].stop()
            if self.starts[index] == started:
                self.quiet[index] = True

        self._spawn(stop(), "stop", index, max(turns, 1))  # stop() was called, not only made a task
        self._must_end(("run", index), ("idle", index), ("stop", index))

    @rule(index=_CONSUMERS, turns=_TURNS)
    def request_stop(self, index: int, turns: int) -> None:
        async def request() -> None:
            self.consumers[index].request_stop()
            await self._turn(turns)

        self._in_loop(request())
        self._must_end(("run", index), ("idle", index))

    @rule(turns=_TURNS)
    def stop_client(self, turns: int) -> None:
        async def stop() -> None:
            self.client.stop()
            await self._turn(turns)

        self._in_loop(stop())
        self._must_end(("client.run", -1))

    @rule(turns=_TURNS)
    def stop_relay(self, turns: int) -> None:
        async def stop() -> None:
            self.relay.stop()
            await self._turn(turns)

        self._in_loop(stop())
        self._must_end(("relay.run", -2))

    @rule(turns=_TURNS)
    def close(self, turns: int) -> None:
        self._spawn(self.client.close(), "close", -1, max(turns, 1))
        self.ending.update(self.tasks)

    @rule(index=_CONSUMERS)
    def pause_and_resume(self, index: int) -> None:
        self.consumers[index].pause()
        assert self.consumers[index].health().paused
        self.consumers[index].resume()
        assert not self.consumers[index].health().paused

    @precondition(lambda self: self.tasks)
    @rule(data=st.data(), turns=_TURNS)
    def cancel(self, data: st.DataObject, turns: int) -> None:
        tasks = list(self.tasks)
        task = tasks[data.draw(st.integers(0, len(tasks) - 1))]

        async def cancel() -> None:
            task.cancel()
            await self._turn(turns)

        self.ending.add(task)
        self._in_loop(cancel())

    @rule(turns=_TURNS)
    def cancel_everything(self, turns: int) -> None:
        """As applications do that end their loop themselves, and ``asyncio.run()`` does."""

        async def cancel() -> None:
            for task in asyncio.all_tasks() - {asyncio.current_task()} - self.stuck:
                task.cancel()
            await self._turn(turns)

        self.ending.update(self.tasks)
        self._in_loop(cancel())

    @rule(seconds=st.sampled_from([0, 0.001, 0.02, 0.06]))
    def wait(self, seconds: float) -> None:
        self._in_loop(asyncio.sleep(seconds))

    @rule()
    def what_was_asked_to_end_ends(self) -> None:
        self._in_loop(self._ended(self.ending, "asked to end"))

    async def _ended(self, tasks: set[asyncio.Task[Any]], why: str) -> None:
        if tasks:
            _done, pending = await asyncio.wait(tasks, timeout=_PROMPT)
            left = [(self.tasks[task], [consumer.state for consumer in self.consumers]) for task in pending]
            assert not left, f"{why}, and still there after {_PROMPT} s: {left}"
        for task in list(tasks):
            what = self.tasks.pop(task)
            if not task.cancelled() and (error := task.exception()) is not None:
                refused = isinstance(error, fanferro.errors.ConsumerStateError) or (
                    isinstance(error, RuntimeError) and "outbox relay" in str(error)
                )
                assert refused, f"{what} raised {error!r}"
        tasks.clear()

    def teardown(self) -> None:
        try:
            self.runner.run(self._teardown())
            assert not self.problems, self.problems
        finally:
            sys.unraisablehook = self.unraisable
            self.loop.set_exception_handler(None)

    async def _teardown(self) -> None:
        await self._ended(self.ending, "asked to end")
        async with asyncio.timeout(_PROMPT):
            await self.client.close()
        self.ending = set(self.tasks)
        await self._ended(self.ending, "the client was closed")
        if (closing := self.client._closing) is not None:  # called by a handler
            await asyncio.wait([closing], timeout=_PROMPT)
        states = [target.state for target in (*self.consumers, self.relay)]
        assert set(states) <= {"created", "stopped"}, states
        self.release.set()
        if self.stuck:
            await asyncio.wait(self.stuck, timeout=_PROMPT)
        await self._turn(3)
        assert [consumer.in_flight for consumer in self.consumers] == [0, 0, 0]
        left = asyncio.all_tasks() - {asyncio.current_task()}
        if left:
            _done, left = await asyncio.wait(left, timeout=0.5)
        assert not left, f"tasks left behind: {left}"
        assert self.client._pump_users == 0
        assert not self.client._running_consumers
        assert threading.active_count() <= max(self.threads, 1) + 1  # the core's threads are not Python's
        await self._accounted()
        gc.collect()
        await self._turn(2)

    async def _accounted(self) -> None:
        """Every message is done, or visible in its queue."""
        broker = self.client.broker
        assert broker is not None
        # A record that was published but not marked is both.
        left = {int(record.id) for record in self.outbox.pending}
        for queue in self.queues:
            if not queue.resolved:
                continue
            counts = await queue.approximate_count()
            assert (counts.in_flight, counts.delayed) == (0, 0), f"{queue.name}: {counts}"
            left |= {json.loads(message["body"])["n"] for message in broker.queue_messages(queue.url)}
        lost = set(self.sent) - self.done - left
        assert not lost, f"lost: {sorted(lost)} of {len(self.sent)}"


TestLifecycle = LifecycleMachine.TestCase
TestLifecycle.settings = settings(
    max_examples=examples(25),
    stateful_step_count=25,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large, HealthCheck.filter_too_much],
)
