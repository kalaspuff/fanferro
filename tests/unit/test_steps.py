"""A consumer that is stopped, or cancelled, at every step of its event loop leaves nothing behind.

One process of a fleet (``tests/fleet.py``: its clock never waits) handles seven messages with ``idempotent()``: some
fail, are retried, released or discarded, some are settled by a task of the handler's, or by nobody. It ends at step k,
and then no task, lease or claim of a key may be left, and the next process handles what remains without waiting for
one. ``FANFERRO_SOAK_ROUNDS=20`` tries every step (about 20,000 runs in 40 s) rather than each twentieth.
"""

from __future__ import annotations

import asyncio
import collections
import itertools
import os
import random
import time
from types import SimpleNamespace
from typing import Any

import pytest

import fanferro
from fanferro.idempotency import InMemoryIdempotencyStore, idempotent
from fanferro.testing import memory_client
from tests.fleet import Clock, Fleet, Process, Sqs

MESSAGES = 7
STRIDE = max(1, 20 // int(os.environ.get("FANFERRO_SOAK_ROUNDS", "1")))


class _Steps:
    """Calls ``act`` as the event loop is about to run its ``at``-th callback."""

    def __init__(self, at: int, act: Any, monkeypatch: pytest.MonkeyPatch) -> None:
        self.taken = 0
        run = asyncio.events.Handle._run

        def counted(handle: asyncio.events.Handle) -> None:
            self.taken += 1
            if self.taken == at:
                act()
            run(handle)

        monkeypatch.setattr(asyncio.events.Handle, "_run", counted)
        self.at = at

    @property
    def acted(self) -> bool:
        return self.taken >= self.at


async def _run_until(step: int, how: str, *, fifo: bool, auto_ack: bool, drain: float, clock: Clock) -> bool:
    """Whether the process came to ``step`` before all was done."""
    loop = asyncio.get_running_loop()
    sqs = Sqs(fifo=fifo)
    store = InMemoryIdempotencyStore(clock=clock.monotonic)
    calls: collections.Counter[int] = collections.Counter()
    effects: collections.Counter[int] = collections.Counter()
    cut_off: collections.Counter[int] = collections.Counter()
    later: set[asyncio.Task[None]] = set()

    def make_consumer(process: Process, client: fanferro.Client, queue: fanferro.Queue) -> fanferro.Consumer:
        async def settle_later(message: fanferro.Message[Any], n: int) -> None:
            await process.gate(0.05)
            try:
                await message.ack()
            except (fanferro.FanferroError, asyncio.CancelledError):
                cut_off[n] += 1

        async def handler(message: fanferro.Message[Any]) -> None:
            n = message.body["n"]
            calls[n] += 1
            first = calls[n] == 1
            try:
                await process.gate(0.02 + 0.01 * n)
                if n == 1 and first:
                    raise ValueError("fails once")
                if n == 2 and first:
                    return await message.retry(delay=1)
                if n == 3 and first:
                    return await message.release()
                effects[n] += 1
                if n == 4:
                    raise fanferro.Discard("not wanted")
                if n == 5:
                    await message.ack()
                await process.gate(0.03)
            except asyncio.CancelledError:
                cut_off[n] += 1
                raise
            if auto_ack or (n == 6 and first):  # or left to its visibility timeout, for good
                return None
            task = loop.create_task(settle_later(message, n))
            later.add(task)
            task.add_done_callback(later.discard)
            return None

        return client.consumer(
            queue,
            handler,
            concurrency=3,
            auto_ack=auto_ack,
            middleware=[idempotent(process.store(store), lock_ttl=300)],
            retry=fanferro.RetryPolicy(max_attempts=5, backoff=fanferro.Backoff.constant(1)),
            shutdown=fanferro.ShutdownPolicy(drain_timeout=drain),
        )

    fleet = Fleet(sqs, make_consumer, random.Random(1))
    envelope = memory_client().envelope
    for n in range(MESSAGES):
        payload = fanferro.Payload(f'{{"n": {n}}}'.encode(), content_type="application/json", id=f"m{n}")
        sqs.send(envelope.wrap(payload), f"g{n % 3}" if fifo else None)
    process = Process(fleet, "p1")
    consumer = process.consumer
    others = asyncio.all_tasks()
    running = loop.create_task(consumer.run(install_signal_handlers=False))
    ending = [running]

    def end() -> None:
        if how == "cancel":
            running.cancel()
            return
        stop = loop.create_task(consumer.stop())
        ending.append(stop)
        if how == "a cancelled stop":
            loop.call_later(0.04, stop.cancel)

    with pytest.MonkeyPatch.context() as monkeypatch:
        steps = _Steps(step, end, monkeypatch)
        until = clock.now + 8
        while not steps.acted and clock.now < until and (sqs.messages or later):  # noqa: ASYNC110 - as below
            await asyncio.sleep(0.1)
        acted = steps.acted
    if not acted:
        end()
    _, pending = await asyncio.wait(ending, timeout=drain + 60)
    assert not pending, "the consumer did not end"
    for task in ending:
        if not task.cancelled():
            task.result()
    await consumer.stop()
    if later:
        await asyncio.wait(later)
    await asyncio.sleep(3)
    assert asyncio.all_tasks() <= others, "tasks are left"
    assert not consumer._held
    assert consumer.stats().active == 0
    assert not process.holds()
    left = set(store._in_progress)
    # The end of a drain may cut off the release of the claim of a message that its handler gave back, which is not
    # repeated (docs/guides/patterns.md).
    given_back = {f"{consumer.queue.name}:m{n}" for n in (2, 3)}
    assert left <= (given_back if drain < 30 else set()), "a claim is left"
    for key in left:
        await store.release(key)

    successor = await fleet.start()
    began = clock.now
    while sqs.messages:
        assert clock.now - began < 200, f"left: {[message.number for message in sqs.messages]}"
        await asyncio.sleep(0.5)
    for n in range(MESSAGES):
        # What the end of a drain cuts off may be a discard, which then runs again.
        allowed = 1 + cut_off[n] + (n == 6 and not auto_ack) + (n == 4 and drain < 30)
        assert 1 <= effects[n] <= allowed, f"message {n} had its effect {effects[n]} times: {sqs.history[n]}"
    await successor.consumer.stop()
    if later:
        await asyncio.wait(later)
    return acted


@pytest.mark.parametrize("drain", [0, 0.1, 30])
@pytest.mark.parametrize("auto_ack", [True, False], ids=["auto-ack", "settled later"])
@pytest.mark.parametrize("fifo", [False, True], ids=["standard", "fifo"])
@pytest.mark.parametrize("how", ["stop", "cancel", "a cancelled stop"])
def test_a_consumer_that_ends_at_any_step_leaves_nothing_behind(
    how: str, fifo: bool, auto_ack: bool, drain: float, monkeypatch: pytest.MonkeyPatch
) -> None:
    for step in itertools.count(1, STRIDE):
        clock = Clock()
        for module in ("consumer", "idempotency"):
            monkeypatch.setattr(f"fanferro.{module}.time", SimpleNamespace(monotonic=clock.monotonic, time=time.time))
        try:
            acted = clock.run(_run_until(step, how, fifo=fifo, auto_ack=auto_ack, drain=drain, clock=clock))
        except Exception as error:
            error.add_note(f"ended at step {step}")
            raise
        if not acted:
            break
    assert step > 100, "the run is shorter than it was"
