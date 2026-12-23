"""Several event loops in threads of one process, each with a client of its own.

What fanferro promises across threads (docs/guides/deployment.md, "Threads"): a client belongs to
one event loop, and any number of them run at once. These tests look for races in what clients
share all the same: the native runtime and its bridges to the event loops, module-level caches,
the in-memory broker and stores, telemetry's instruments. They run on every build; without the GIL
(python3.14t) threads really overlap. CI runs a few rounds; search longer with
``FANFERRO_THREAD_ROUNDS=50 pytest tests/unit/test_threads.py -n 4``.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import faulthandler
import gc
import os
import random
import subprocess
import sys
import sysconfig
import tempfile
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

import fanferro
from fanferro import testing
from fanferro.idempotency import Claim, InMemoryIdempotencyStore
from fanferro.outbox import InMemoryOutbox
from tests.unit.test_interpreter_lifecycle import run_python

ROUNDS = int(os.environ.get("FANFERRO_THREAD_ROUNDS", "3"))
THREADS = 6


@pytest.fixture(autouse=True)
def _switch_threads_often() -> Iterator[None]:
    """With the GIL, threads otherwise take turns of 5 ms, which hides most races."""
    before = sys.getswitchinterval()
    sys.setswitchinterval(1e-5)
    yield
    sys.setswitchinterval(before)


def in_threads(
    work: Callable[[int], None],
    threads: int = THREADS,
    progress: Callable[[], object] = lambda: None,
    patience: float = 90.0,
) -> None:
    """Runs ``work(index)`` in ``threads`` threads that start together; raises what they raised.

    A slow machine may take as long as it needs: the threads are stuck once none has ended, and what
    ``progress()`` returns has not changed, for ``patience`` seconds. Their stacks are in the failure.
    """
    barrier = threading.Barrier(threads)
    errors: list[BaseException] = []

    def run(index: int) -> None:
        try:
            barrier.wait()
            work(index)
        except BaseException as error:  # reported by the test's own thread
            errors.append(error)

    # Daemons: a deadlock fails the test instead of hanging the session at its end.
    workers = [threading.Thread(target=run, args=(index,), daemon=True) for index in range(threads)]
    for worker in workers:
        worker.start()
    state, since = None, time.monotonic()
    while (alive := [worker for worker in workers if worker.is_alive()]) and not errors:
        alive[0].join(0.2)
        if state != (state := (len(alive), progress())):
            since = time.monotonic()
        elif time.monotonic() - since > patience:
            pytest.fail(f"{len(alive)} threads made no progress for {patience:.0f} s: {state}\n{stacks()}")
    for worker in alive:  # one failed: the others have a while to end
        worker.join(10)
    if errors:
        raise BaseExceptionGroup("threads failed", errors)


def stacks() -> str:
    """Where every thread is."""
    with tempfile.TemporaryFile("w+", encoding="utf-8") as file:
        faulthandler.dump_traceback(file)
        file.seek(0)
        return file.read()


@contextlib.contextmanager
def background(work: Callable[[], object]) -> Iterator[None]:
    """Calls ``work`` over and over in a thread of its own; raises what it raised."""
    stopped = threading.Event()
    errors: list[Exception] = []

    def run() -> None:
        while not stopped.is_set():
            try:
                work()
            except Exception as error:
                errors.append(error)
                return

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    try:
        yield
    finally:
        stopped.set()
        thread.join(30)
    assert not thread.is_alive()
    if errors:
        raise errors[0]


@pytest.mark.skipif(not sysconfig.get_config_var("Py_GIL_DISABLED"), reason="not a free-threaded build")
@pytest.mark.parametrize(
    "module",
    ["fanferro.testing", "pydantic", "msgspec", "google.protobuf.message", "opentelemetry.sdk.metrics", "uvloop"],
)
def test_the_gil_stays_off_on_free_threaded_builds(module: str) -> None:
    # An extension module that does not declare that it works without the GIL turns it back on for
    # the whole process: fanferro's, or one of a library it integrates with.
    pytest.importorskip(module)
    code = f"import sys, fanferro, {module}; print(sys._is_gil_enabled())"
    env = {name: value for name, value in os.environ.items() if name != "PYTHON_GIL"}
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, encoding="utf-8", env=env, check=False)
    assert (result.returncode, result.stdout.strip()) == (0, "False"), result.stderr


@pytest.mark.parametrize("round_", range(ROUNDS))
def test_event_loops_in_threads_publish_and_consume_at_once(round_: int) -> None:
    # Defined per round, so that every round's threads race to compile the converter and to look up
    # the type name of a class nobody used before.
    @fanferro.message_type("threads.item.v1")
    @dataclasses.dataclass
    class Item:
        thread: int
        n: int
        tags: dict[str, list[int]]

    broker = fanferro.MemoryBroker()
    messages = 120
    received: list[Counter[int]] = [Counter() for _ in range(THREADS)]
    clients: list[fanferro.Client] = []

    def work(index: int) -> None:
        async def main() -> None:
            client = testing.memory_client(broker=broker)
            clients.append(client)
            topic = client.topic(f"topic-{index}")
            queue = client.queue(f"queue-{index}", dead_letter=fanferro.DeadLetterQueue(f"dlq-{index}"))
            client.subscription(topic, queue)
            consumer = client.consumer(queue, wait_time=1, concurrency=20)
            done = asyncio.Event()

            @consumer.route(Item)
            async def handle(item: Any) -> None:
                assert (item.thread, item.tags) == (index, {"n": [item.n]})
                received[index][item.n] += 1
                if len(received[index]) == messages:
                    done.set()

            async with client, consumer:
                items = [Item(index, n, {"n": [n]}) for n in range(messages)]
                half = messages // 2
                await asyncio.gather(*(topic.publish(item) for item in items[:half]))
                await topic.publish_batch(items[half:])
                await done.wait()
            assert consumer.stats().failed == 0

        asyncio.run(main())

    gil = not sysconfig.get_config_var("Py_GIL_DISABLED")

    def observe() -> None:
        # Promised from any thread. Collecting garbage stops every thread attached to the
        # interpreter: one that waited for a lock held by another would never let it.
        for client in list(clients):
            client.health().as_dict()
            client.metrics()
        gc.collect()
        # With the GIL, collections back to back leave the other threads next to no time: a round took
        # 0.1 s of work and up to 70 s in a process with the whole suite's objects (Windows, Python 3.15).
        # Without it, they are what finds a thread that waits for a lock while attached.
        if gil:
            time.sleep(0.001)

    if gil:
        gc.freeze()  # what exists already has nothing to do with this test, and makes collections slow
    try:
        with background(observe):
            in_threads(work, progress=lambda: (len(clients), [len(counter) for counter in received]))
    finally:
        gc.unfreeze()
    assert received == [Counter(range(messages))] * THREADS


@pytest.mark.parametrize("round_", range(ROUNDS))
def test_clients_opened_and_closed_in_parallel(round_: int) -> None:
    broker = fanferro.MemoryBroker()

    async def once(index: int, turn: int, chance: random.Random) -> None:
        client = testing.memory_client(broker=broker)
        queue = client.queue(f"queue-{index}-{turn}", dead_letter=fanferro.DeadLetterQueue(f"dlq-{index}-{turn}"))
        async with client:
            sends = [asyncio.ensure_future(queue.send({"n": n}, type="t")) for n in range(20)]
            # Some are cancelled while their outcomes arrive.
            for send in chance.sample(sends, 8):
                await asyncio.sleep(0)
                send.cancel()
            outcomes = await asyncio.gather(*sends, return_exceptions=True)
            assert not [
                outcome
                for outcome in outcomes
                if not isinstance(outcome, fanferro.PublishResult | asyncio.CancelledError)
            ]
            consumer = client.consumer(queue, wait_time=1)

            @consumer.default
            async def handle(message: fanferro.Message[object]) -> None: ...

            if turn % 2:
                await consumer.start()  # closing the client stops it, whatever it is doing

    def work(index: int) -> None:
        for turn in range(6):  # an event loop, and so a bridge, of its own each time
            asyncio.run(once(index, turn, random.Random(f"{round_}-{index}-{turn}")))

    in_threads(work)


@pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="counts file descriptors with /proc")
def test_closed_event_loops_of_threads_release_their_file_descriptors() -> None:
    async def once() -> None:
        async with testing.memory_client() as client:
            await client.queue("q").send({"n": 1}, type="t")

    def work(index: int) -> None:
        for _ in range(20):
            asyncio.run(once())

    asyncio.run(once())
    before = len(os.listdir("/proc/self/fd"))
    in_threads(work)
    asyncio.run(once())  # the next loop to register drops the closed ones
    # Two of the last loop, and what other tests of this process are still letting go of.
    assert len(os.listdir("/proc/self/fd")) <= before + 4


def test_threads_race_to_be_the_first_to_use_fanferro() -> None:
    # The runtime, the classes and the cached Python objects are created on first use: once.
    code = """
        import asyncio, threading
        import fanferro
        from fanferro.testing import memory_client

        threads, barrier, results = 8, threading.Barrier(8), []

        async def main():
            async with memory_client() as client:
                return await client.queue("q").send({"n": 1}, type="t", headers={"a": 1}, delay=0)

        def run():
            barrier.wait()
            try:
                fanferro.QueueAttributes(visibility_timeout=-1)
            except fanferro.ConfigurationError:
                pass
            results.append(asyncio.run(main()))

        workers = [threading.Thread(target=run) for _ in range(threads)]
        [worker.start() for worker in workers]
        [worker.join() for worker in workers]
        print(len({result.message_id for result in results}))
    """
    for _ in range(ROUNDS):
        result = run_python(code)
        assert (result.returncode, result.stdout.strip()) == (0, "8"), result.stderr


def test_an_idempotency_store_shared_by_threads_gives_each_key_to_one() -> None:
    store = InMemoryIdempotencyStore(max_entries=100, sweep_interval=0.0)
    for round_ in range(ROUNDS * 10):
        acquired: list[str] = []
        keys = [f"{round_}-{n}" for n in range(60)]

        def work(index: int, keys: list[str] = keys, acquired: list[str] = acquired) -> None:
            async def claims() -> None:
                for key in keys:
                    if await store.claim(key, lock_ttl=60) is Claim.ACQUIRED:
                        acquired.append(key)
                        await store.complete(key, ttl=60)

            asyncio.run(claims())

        in_threads(work)
        assert sorted(acquired) == sorted(keys)


def test_an_in_memory_outbox_shared_by_threads_gives_each_record_to_one_relay() -> None:
    client = testing.memory_client()
    prepared = asyncio.run(client.queue("q").prepare({"n": 1}, type="t"))
    for _ in range(ROUNDS * 5):
        outbox = InMemoryOutbox()
        claimed: list[str] = []

        def work(index: int, outbox: InMemoryOutbox = outbox, claimed: list[str] = claimed) -> None:
            async def relay() -> None:
                for _ in range(30):
                    outbox.add(prepared)
                    records = await outbox.claim_batch(4)
                    claimed.extend(record.id for record in records)
                    await outbox.mark_published([record.id for record in records])

            asyncio.run(relay())

        in_threads(work)
        assert max(Counter(claimed).values()) == 1
        assert len(claimed) + len(outbox.pending) == 30 * THREADS


def test_a_meter_provider_collects_while_clients_of_threads_come_and_go() -> None:
    metrics = pytest.importorskip("opentelemetry.sdk.metrics")
    export = pytest.importorskip("opentelemetry.sdk.metrics.export")
    reader = export.InMemoryMetricReader()
    provider = metrics.MeterProvider(metric_readers=[reader])
    broker = fanferro.MemoryBroker()
    telemetry = fanferro.Telemetry(meter_provider=provider)
    turns, sent = 5, 4

    async def once(index: int) -> None:
        client = testing.memory_client(broker=broker, telemetry=telemetry)
        queue = client.queue(f"queue-{index}", dead_letter=fanferro.DeadLetterQueue(f"dlq-{index}"))
        consumer = client.consumer(queue, wait_time=1)

        @consumer.default
        async def handle(message: fanferro.Message[object]) -> None: ...

        async with client:
            await queue.send_batch([{"n": n} for n in range(sent)], type="t")
            await consumer.run_until_idle(timeout=30)

    def work(index: int) -> None:
        for _ in range(turns):
            asyncio.run(once(index))

    def acked() -> int:
        data = reader.get_metrics_data()
        return sum(
            point.value
            for resource in (data.resource_metrics if data else [])
            for scope in resource.scope_metrics
            for metric in scope.metrics
            if metric.name == "fanferro.consumer.messages_acked"
            for point in metric.data.data_points
        )

    seen = [0]

    def collect() -> None:
        total = acked()
        assert total >= seen[-1], "a counter fell"
        seen.append(total)

    try:
        with background(collect):
            in_threads(work)
        gc.collect()
        assert acked() == THREADS * turns * sent
    finally:
        provider.shutdown()


def test_dicts_may_change_while_messages_are_built_from_them() -> None:
    # Regression: PyO3's dict iterator panics if the dict changes meanwhile, with an exception that
    # `except Exception` does not catch. Without the GIL another thread can do that at any moment.
    values: dict[str, str] = {f"k{n}": "v" for n in range(20)}
    stop = threading.Event()

    def change() -> None:
        while not stop.is_set():
            values["more"] = "v"
            values.pop("more")

    thread = threading.Thread(target=change)
    thread.start()
    try:
        for _ in range(ROUNDS * 3000):
            assert len(fanferro.Payload(b"", headers=values).headers) in (20, 21)
            assert len(fanferro.WireMessage("", values).attributes) in (20, 21)
    finally:
        stop.set()
        thread.join()


def test_dicts_of_queue_and_topic_attributes_may_change_while_they_are_read() -> None:
    # Regression: as above, for the arguments that PyO3 itself would convert.
    broker = fanferro.MemoryBroker()
    values: dict[str, str] = {}
    stop = threading.Event()

    def change() -> None:
        while not stop.is_set():
            values["VisibilityTimeout"] = "5"
            values.pop("VisibilityTimeout")

    thread = threading.Thread(target=change)
    thread.start()
    try:
        for number in range(ROUNDS * 1000):
            broker.create_queue(f"queue-{number}", attributes=values)
            broker.create_topic(f"topic-{number}", attributes=values)
    finally:
        stop.set()
        thread.join()
