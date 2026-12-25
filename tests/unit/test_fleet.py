"""Fleets of processes that read one queue, which nothing connects but the queue (see ``tests/fleet.py``).

Each seed draws a fleet and what happens to it: how the consumers retry and give up, whether a store guards the
handlers, whether they take batches, messages that fail, processes that crash (in the middle of a handler, or once its
effects are done), stall past their leases or are replaced by a deployment, a message that crashes every process that
handles it, and an outage of what the handlers need. Whatever happens, no message may be lost, or given up by a
consumer although no handler has failed on it (SQS moves those received ``maxReceiveCount`` times all the same); no
process runs a message again that it saw fail its last attempt; a group is handled in order and one message at a time;
a message has its effect once unless a process went away with it; and all of it ends in bounded time. What each process
told (its events, ``consumer.stats()`` and ``health()``) agrees with what its handlers did, and the sum with the queue.

``FANFERRO_SOAK_ROUNDS=2000`` searches longer (about 30 a second), ``FANFERRO_SOAK_SEED`` is the first seed.
"""

from __future__ import annotations

import asyncio
import collections
import dataclasses
import logging
import os
import random
import time
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Literal

import pytest

import fanferro
from fanferro.idempotency import InMemoryIdempotencyStore, idempotent
from fanferro.testing import memory_client
from tests.fleet import Clock, Fleet, Process, Sqs, Told
from tests.reports import CONSUMER, OUTCOMES

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterator


@pytest.fixture(autouse=True)
def quiet() -> Iterator[None]:
    logger = logging.getLogger("fanferro")
    level = logger.level
    logger.setLevel(logging.CRITICAL + 1)
    yield
    logger.setLevel(level)


@dataclasses.dataclass
class Plan:
    """A run: how the consumers are set up, what is sent and what goes wrong."""

    seed: int = 1
    fifo: bool = True
    processes: int = 4
    messages: int = 60
    groups: int = 5
    max_attempts: int | None = 5
    strategy: Literal["visibility", "requeue"] = "visibility"
    on_exhausted: Literal["dead_letter", "retry", "discard", "leave"] = "dead_letter"
    max_receive_count: int = 20
    store: bool = False
    batch: fanferro.Batch | None = None
    concurrency: int = 10
    batch_size: int = 10
    failing: float = 0.2
    """How many of the messages fail at first."""
    failures: tuple[int, ...] = (1, 2, 4, 99)
    """How often those fail."""
    crashes: int = 0
    poison: int = 0
    """How many messages crash every process that handles them (for ever with ``on_exhausted="retry"``)."""
    suspensions: int = 0
    deployments: int = 0
    outage: float = 0.0
    """Seconds in which every handler fails."""
    settles: bool = False
    """Whether handlers settle some messages themselves, and fail after some of these settlements."""
    drain_timeout: float | None = 30.0
    lasts: float = 600.0
    """Seconds in which the messages are sent and all of that happens."""

    @classmethod
    def drawn(cls, seed: int) -> Plan:
        """The plan of a seed: every third one leaves the consumers at their defaults."""
        rng = random.Random(f"plan {seed}")
        fifo = rng.random() < 0.75
        plan = cls(
            seed=seed,
            fifo=fifo,
            processes=rng.choice((1, 2, 3, 5, 9)),
            messages=rng.choice((20, 60, 120)),
            groups=rng.choice((1, 3, 10, 1000)),
            max_receive_count=20 if fifo else 5,
            failing=rng.choice((0, 0.1, 0.4)),
            crashes=rng.choice((0, 0, 3, 8)),
            suspensions=rng.choice((0, 0, 0, 5)),
            deployments=rng.choice((0, 0, 2, 5)),
            outage=rng.choice((0, 0, 60, 300)),
            store=rng.random() < 0.5,
            poison=int(seed % 5 == 1),
        )
        if seed % 3 == 0:
            return plan
        max_attempts = rng.randint(1, 8)
        return dataclasses.replace(
            plan,
            max_attempts=max_attempts,
            max_receive_count=max(plan.max_receive_count, max_attempts),
            strategy=rng.choice(("visibility", "requeue")),
            on_exhausted=rng.choice(("dead_letter", "retry", "discard", "leave")),
            concurrency=rng.choice((1, 3, 10)),
            batch_size=rng.choice((1, 10)),
            batch=rng.choice((None, fanferro.Batch(max_size=5, max_wait=rng.choice((0, 1, 20))))),
            settles=rng.random() < 0.5,
            drain_timeout=rng.choice((30.0, 0.1, 1.0, None)),
        )


class Ledger:
    """What the handlers did with each message, by its number."""

    def __init__(self, plan: Plan) -> None:
        self.plan = plan
        self.began: collections.Counter[int] = collections.Counter()
        self.failed: collections.Counter[int] = collections.Counter()
        self.last_failed: collections.Counter[tuple[int, str, str | None]] = collections.Counter()
        """How often a message failed in a process at its last attempt or after it."""
        self.effects: collections.Counter[int] = collections.Counter()
        self.cut_off: collections.Counter[int] = collections.Counter()
        """How often a crash, a suspension or a stop came while a process held the message."""
        self.running: dict[int | str, set[str]] = collections.defaultdict(set)
        self.order: dict[str, list[int]] = collections.defaultdict(list)
        """For each group, the messages in the order of their effects."""
        self.overlaps: list[str] = []
        self.returned: collections.Counter[str] = collections.Counter()
        """Messages whose handler returned, by process."""
        self.raised: collections.Counter[str] = collections.Counter()


@dataclasses.dataclass
class Report:
    plan: Plan
    ledger: Ledger
    sqs: Sqs
    took: float
    groups: dict[int, str]
    told: list[Told]


def simulate(plan: Plan) -> Report:
    clock = Clock()
    rng = random.Random(plan.seed)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("fanferro.consumer.time", SimpleNamespace(monotonic=clock.monotonic, time=time.time))
        patch.setattr("fanferro.idempotency.time", SimpleNamespace(monotonic=clock.monotonic, time=time.time))
        patch.setattr("fanferro.policies.random", rng)
        return clock.run(_simulate(plan, rng, clock))


async def _simulate(plan: Plan, rng: random.Random, clock: Clock) -> Report:
    sqs = Sqs(fifo=plan.fifo, max_receive_count=plan.max_receive_count)
    ledger = Ledger(plan)
    store = InMemoryIdempotencyStore(clock=clock.monotonic)
    needs = {n: rng.choice(plan.failures) if rng.random() < plan.failing else 0 for n in range(plan.messages)}
    outage = clock.now + rng.uniform(0, plan.lasts / 2) if plan.outage else float("inf")
    dies_with = set(rng.sample(range(plan.messages), min(plan.crashes // 2, plan.messages)))
    """Messages whose first handler's process dies once their effects are done."""
    poison = set(rng.sample(range(plan.messages), plan.poison)) if plan.on_exhausted != "retry" else set()

    def failed(process: Process, messages: list[fanferro.Message[Any]]) -> None:
        for message in messages:
            n = message.json()["n"]
            ledger.failed[n] += 1
            last = message.attempt >= (plan.max_attempts or float("inf"))
            ledger.last_failed[n, process.name, message.sqs_message_id] += last

    def make_consumer(process: Process, client: fanferro.Client, queue: fanferro.Queue) -> fanferro.Consumer:
        async def handle(messages: list[fanferro.Message[Any]]) -> None:
            await process.gate()
            numbers = [message.json()["n"] for message in messages]
            for n, message in zip(numbers, messages, strict=True):
                sqs.note(n, f"{process.name} handles it, attempt {message.attempt}")
            for n in numbers:
                ledger.began[n] += 1
                alone = groups[n] if plan.fifo else n
                if others := ledger.running[alone] - {process.name}:
                    ledger.overlaps.append(f"message {n} is handled by {process.name} while {alone} is by {others}")
                ledger.running[alone].add(process.name)
            ended = False
            try:
                await process.gate(rng.choice((0.02, 0.2, 1, 5, 40)) * rng.random())
                ended = True
                if poison.intersection(numbers) and process in fleet.processes:
                    kill(process)
                    spawn(replace(rng.uniform(1, 60)))
                    await process.gate()
                if outage <= clock.now < outage + plan.outage:
                    failed(process, messages)
                    raise ConnectionError("the database is down")
                failing = [n for n in numbers if ledger.failed[n] < needs[n]]
                if failing:
                    failed(process, messages)
                    raise ValueError("a message that fails")
                for n in numbers:
                    ledger.effects[n] += 1
                    sqs.note(n, "done")
                    ledger.order[groups[n]].append(n)
                if dying := dies_with.intersection(numbers):
                    dies_with.difference_update(dying)
                    if process in fleet.processes:
                        kill(process)
                        spawn(replace(rng.uniform(1, 60)))
                    await process.gate()
            finally:
                for n in numbers:
                    ledger.running[groups[n] if plan.fifo else n].discard(process.name)
                    if not ended and not process.dead:
                        ledger.cut_off[n] += 1

        async def many(messages: list[fanferro.Message[Any]]) -> None:
            try:
                await handle(messages)
            except Exception:
                ledger.raised[process.name] += len(messages)
                raise
            ledger.returned[process.name] += len(messages)

        async def one(message: fanferro.Message[Any]) -> None:
            if not plan.settles or rng.random() < 0.3:
                await many([message])
                return
            settle: Callable[[], Awaitable[None]] = message.ack
            try:
                await handle([message])
            except (ConnectionError, ValueError):
                settle = message.retry if plan.fifo else rng.choice((message.retry, message.requeue))
            fails = rng.random() < 0.3
            try:
                await settle()
                if fails:
                    raise ConnectionError("what the handler does next fails")
            except Exception:
                ledger.raised[process.name] += 1
                raise
            ledger.returned[process.name] += 1

        options: dict[str, Any] = {}
        if plan.store:
            options["middleware"] = [idempotent(process.store(store))]
        consumer = client.consumer(
            queue,
            None if plan.batch else one,
            concurrency=plan.concurrency,
            batch_size=plan.batch_size,
            retry=fanferro.RetryPolicy(max_attempts=plan.max_attempts, strategy=plan.strategy),
            dead_letter=fanferro.DeadLetterPolicy(on_exhausted=plan.on_exhausted),
            shutdown=fanferro.ShutdownPolicy(drain_timeout=plan.drain_timeout),
            **options,
        )
        if plan.batch:
            consumer.router.route(batch=plan.batch)(many)  # type: ignore[call-overload]
        return consumer

    fleet = Fleet(sqs, make_consumer, rng)
    tasks: set[asyncio.Task[Any]] = set()
    errors: list[BaseException] = []

    def spawn(coroutine: Any) -> None:
        task = asyncio.get_running_loop().create_task(coroutine)
        tasks.add(task)
        task.add_done_callback(ended)

    def ended(task: asyncio.Task[Any]) -> None:
        tasks.discard(task)
        if not task.cancelled() and (error := task.exception()):
            errors.append(error)

    async def replace(after: float) -> None:
        await asyncio.sleep(after)
        await fleet.start()

    def kill(process: Process) -> None:
        fleet.kill(process)
        for n in process.holds():
            ledger.cut_off[n] += 1
            ledger.running[groups[n] if plan.fifo else n].discard(process.name)

    async def crash(at: float) -> None:
        await asyncio.sleep(at)
        if fleet.processes:
            kill(rng.choice(fleet.processes))
            await replace(rng.uniform(1, 60))

    async def suspend(at: float) -> None:
        await asyncio.sleep(at)
        if fleet.processes:
            process = rng.choice(fleet.processes)
            ledger.cut_off.update(process.holds())
            until = clock.now + rng.choice((5, 40, 120, 1000)) * rng.uniform(0.5, 1)
            process.suspended_until = max(process.suspended_until, until)

    async def deploy(at: float) -> None:
        await asyncio.sleep(at)
        for process in list(fleet.processes):
            if process in fleet.processes:
                await fleet.start()
            if process in fleet.processes:  # it did not crash meanwhile
                ledger.cut_off.update(process.holds())
                await fleet.stop(process)

    for _ in range(plan.processes):
        await fleet.start()
    for _ in range(plan.crashes - plan.crashes // 2):
        spawn(crash(rng.uniform(0, plan.lasts)))
    for _ in range(plan.suspensions):
        spawn(suspend(rng.uniform(0, plan.lasts)))
    for _ in range(plan.deployments):
        spawn(deploy(rng.uniform(0, plan.lasts)))

    groups = {n: f"g{rng.randrange(plan.groups)}" for n in range(plan.messages)}
    began = clock.now
    envelope = memory_client().envelope
    for n in range(plan.messages):
        # Every other one has no publisher's id: its copies keep the SQS id of the first of them.
        identified = f"m{n}" if n % 2 else None
        payload = fanferro.Payload(f'{{"n": {n}}}'.encode(), content_type="application/json", id=identified)
        wire = envelope.wrap(payload)
        sqs.send(wire, groups[n] if plan.fifo else None)
        if rng.random() < 0.5:
            await asyncio.sleep(rng.uniform(0, 4 * plan.lasts / plan.messages))
    while (sqs.messages or tasks) and clock.now - began < 96 * 3600:  # noqa: ASYNC110 - of a clock that never waits
        await asyncio.sleep(1)
    took = clock.now - began
    stalled = max((process.suspended_until for process in fleet.processes), default=0.0)
    await asyncio.sleep(max(stalled - clock.now, 0) + 60)  # what they are at is done, and the last deletes answered
    await fleet.end()
    if errors:
        raise errors[0]
    return Report(plan, ledger, sqs, took, groups, fleet.told)


def _problems(report: Report) -> list[str]:
    plan, ledger, sqs = report.plan, report.ledger, report.sqs
    problems = [f"{len(sqs.messages)} messages are left after {report.took:.0f} s"] if sqs.messages else []
    gone = {number for number, _ in sqs.dead} | {n for n in range(plan.messages) if not ledger.effects[n]}

    def problem(number: int, text: str) -> None:
        problems.append("\n    ".join([f"message {number} ({report.groups[number]}) {text}:", *sqs.history[number]]))

    # A copy is another message, also one beside its original: the process crashed before it deleted that.
    for (n, process, _id), times in ledger.last_failed.items():
        if times > 1 and plan.on_exhausted != "retry" and plan.strategy == "visibility":  # a copy is another message
            problem(n, f"was run {times} times by {process} after its last attempt")
    for n in range(plan.messages):
        dead = [why for number, why in sqs.dead if number == n]
        if not ledger.effects[n] and not dead and plan.on_exhausted != "discard" and not sqs.messages:
            problem(n, "is lost")
        if dead == ["SQS"] and (not plan.fifo or plan.crashes or plan.poison):
            continue  # it was received maxReceiveCount times, by processes that went away
        # Each attempt that a crash cut short is one, too.
        if n in gone and not sqs.messages and not ledger.failed[n] and ledger.began[n] < (plan.max_attempts or 1):
            problem(n, f"is given up ({', '.join(dead) or 'dropped'}), and no handler failed on it")
        if ledger.effects[n] > 1 + ledger.cut_off[n]:
            problem(n, f"had its effect {ledger.effects[n]} times")
    for n in sqs.needless:
        problem(n, "was handed on while another process had it")
    if not plan.suspensions:
        problems += ledger.overlaps
    if plan.fifo and not plan.suspensions and plan.strategy == "visibility":
        for group, order in ledger.order.items():
            first = list(dict.fromkeys(order))
            if first != sorted(first):
                problems.append(f"group {group} had its effects in the order {first}")
    return problems


def _wrong_reports(report: Report) -> list[str]:
    """Where what the processes told differs from what their handlers did, what they did to the queue, or itself."""
    ledger = report.ledger
    wrong: list[str] = []
    for told in report.told:
        stats, events = told.stats, told.events
        engine = {name: getattr(stats.engine, name) for name in OUTCOMES}

        def check(what: str, low: int, value: int, high: int, told: Told = told) -> None:
            if not low <= value <= high:
                wrong.append(f"{told.name} ({told.end}): {what} is {value}, not {low} to {high}: {told}")

        for kind, name in CONSUMER.items():
            check(kind, getattr(stats, name), events[kind], getattr(stats, name))
        returned, raised = ledger.returned[told.name], ledger.raised[told.name]
        unmade = told.unmade  # the store did not answer a process that was suspended
        # A stop may end while a handler that has returned still waits for its deletes: those of each running call.
        running = report.plan.concurrency * (report.plan.batch.max_size if report.plan.batch else 1)
        cut_off = {"killed": returned + raised, "stopped": running, "running": 0}[told.end]
        # Not counted when the consumer waited for the delete, as in a FIFO group, and it failed.
        check("processed", returned - engine["ack_failures"] - cut_off, stats.processed, returned)
        check("failed", raised + unmade - cut_off, stats.failed, raised + unmade)
        if told.end == "killed":
            continue
        if told.end == "stopped":
            check("active", 0, told.health.active + told.health.in_flight + stats.engine.settling, 0)
        if stats.active or stats.engine.leases or stats.engine.settling:
            continue
        retried = engine["messages_retried"] + engine["messages_requeued"]
        check("retried", retried, stats.retried, retried)
        deleted = stats.processed + stats.duplicates + stats.discarded
        acked = engine["messages_acked"] + engine["ack_failures"]
        uncounted = returned - stats.processed  # as above, or the stop did not wait for the delete either
        if not report.plan.settles:
            check("deletes", engine["messages_acked"] - uncounted, deleted, acked)
        received = stats.engine.messages_received
        check("outcomes", received, sum(engine.values()), received)
    if (received := sum(told.stats.engine.messages_received for told in report.told)) != report.sqs.receives:
        wrong.append(f"the fleet tells of {received} receives, and there were {report.sqs.receives}")
    return wrong


@pytest.mark.parametrize(
    "plan",
    [
        # Those behind a failing message are received, and handed back, with each of its retries.
        Plan(outage=300, lasts=300, messages=120),
        # Until SQS moves them: each of them is left for five minutes, twenty times.
        Plan(processes=1, on_exhausted="leave", failing=0.4, failures=(99,), messages=30, groups=3),
        # Each process sees a failing message again only after most of an hour, and must not have forgotten it.
        Plan(seed=2, processes=9, on_exhausted="leave", max_attempts=4, failing=0.4, groups=2),
        # A stop hands back what its consumer prefetched.
        Plan(fifo=False, max_receive_count=5, max_attempts=1, on_exhausted="discard", deployments=5, concurrency=1),
        # And a crash costs the message, those prefetched and those behind it a receive.
        Plan(crashes=10, store=True, max_attempts=2, failing=0),
    ],
    ids=["an outage", "left in the queue", "left in the queue of many", "deployments", "crashes"],
)
def test_receives_that_no_handler_saw_do_not_use_a_message_up(plan: Plan) -> None:
    # Only the process that handed a message back knows that its receive was no attempt: another one gave it up.
    problems = _problems(simulate(plan))
    assert not problems, "\n".join(problems[:5])


@pytest.mark.parametrize("strategy", ["visibility", "requeue"])
@pytest.mark.parametrize("store", [False, True], ids=["", "idempotent"])
def test_a_process_that_froze_hands_no_message_on_that_another_has_by_now(
    strategy: Literal["visibility", "requeue"], store: bool
) -> None:
    for seed in range(8):
        # Each process loses the messages it holds for a while, again and again, and half of the messages fail.
        plan = Plan(seed=seed, fifo=False, strategy=strategy, store=store, max_attempts=8, max_receive_count=50)
        plan = dataclasses.replace(plan, failing=0.5, failures=(1, 2, 4), suspensions=25)
        assert not (problems := _problems(simulate(plan))), "\n".join(problems[:5])


@pytest.mark.parametrize(("fifo", "max_attempts", "crashes"), [(False, 3, 8), (False, 5, 10), (True, 3, 20)])
def test_a_message_that_crashes_every_process_is_given_up(fifo: bool, max_attempts: int, crashes: int) -> None:
    plan = Plan(fifo=fifo, max_attempts=max_attempts, max_receive_count=1000, poison=1, failing=0, messages=20)
    report = simulate(plan)
    assert not _problems(report)
    assert max(report.ledger.began.values()) == crashes
    assert report.took < 3600


@pytest.mark.parametrize("hours", [1, 24], ids=["an hour", "a day"])
@pytest.mark.parametrize(
    ("attributes", "wrapped"), [(0, False), (98, False), (100, True)], ids=["few attributes", "98", "wrapped by SNS"]
)
def test_messages_that_wait_for_a_silent_source_are_known_again(
    monkeypatch: pytest.MonkeyPatch, attributes: int, wrapped: bool, hours: int
) -> None:
    """S3 is out (issue #670): half of the messages were handled before that, but their deletes failed.

    None has a publisher's id. They go back as copies, since receives would use up ``maxReceiveCount``.
    """
    clock = Clock()
    monkeypatch.setattr("fanferro.consumer.time", SimpleNamespace(monotonic=clock.monotonic, time=time.time))
    build = fanferro.Consumer._build_message
    until = clock.now + hours * 3600
    asked = 0.0
    handled: collections.Counter[int] = collections.Counter()

    def fetch(consumer: fanferro.Consumer, delivery: Any) -> fanferro.Message[Any]:
        nonlocal asked
        if clock.now < until:
            delivery.unfetched, delivery.unasked = True, clock.now - asked < 15  # as transport/silence.rs asks
            asked = asked if delivery.unasked else clock.now
            raise fanferro.FanferroError("S3 does not answer")
        return build(consumer, delivery)

    monkeypatch.setattr(fanferro.Consumer, "_build_message", fetch)

    async def run() -> Sqs:
        sqs = Sqs(fifo=False, max_receive_count=5)
        store = InMemoryIdempotencyStore(clock=clock.monotonic)

        def make_consumer(process: Process, client: fanferro.Client, queue: fanferro.Queue) -> fanferro.Consumer:
            async def handle(message: fanferro.Message[Any]) -> None:
                handled[message.json()["n"]] += 1

            return client.consumer(queue, handle, middleware=[idempotent(process.store(store))])

        fleet = Fleet(sqs, make_consumer, random.Random(1))
        for n in range(100):
            its: dict[str, Any] = {f"a{number}": "x" for number in range(attributes)}
            wire = fanferro.WireMessage(f'{{"n": {n}}}'.encode(), {} if wrapped else its)
            sqs.send(wire, None, document=its if wrapped else None)
            if n < 50:
                handled[n] = sqs.messages[-1].receives = 1
                key = f"orders:{sqs.messages[-1].id}"
                await store.claim(key, lock_ttl=900)
                await store.complete(key, ttl=7 * 24 * 3600)
        for _ in range(2):
            await fleet.start()
        while sqs.messages and clock.now < until + 7200:  # noqa: ASYNC110 - of a clock that never waits
            await asyncio.sleep(5)
        await fleet.end()
        return sqs

    sqs = clock.run(run())
    assert not sqs.messages
    assert max(handled.values()) == 1
    # Those that were asked for at each of their attempts are given up, as everywhere (ADR 0028): few in an hour. None
    # is moved for its receives, by SQS, which would say nothing of why.
    dead = {number for number, _ in sqs.dead}
    assert {by for _, by in sqs.dead} <= {"maximum attempts exceeded"}
    assert hours > 1 or len(dead) < 5
    assert {n for n in range(100) if not handled[n]} <= dead


_ROUNDS = int(os.environ.get("FANFERRO_SOAK_ROUNDS", "60"))
_FIRST = int(os.environ.get("FANFERRO_SOAK_SEED", "1"))
_PARTS = 6


@pytest.mark.parametrize("part", range(_PARTS))
def test_nothing_is_given_up_unseen_or_out_of_order_in_a_fleet(part: int) -> None:
    for seed in range(_FIRST + part, _FIRST + _ROUNDS, _PARTS):
        plan = Plan.drawn(seed)
        report = simulate(plan)
        problems = _problems(report) + _wrong_reports(report)
        assert not problems, f"{plan}\n" + "\n".join(problems[:5])
