"""Everything at once over a network that goes wrong at random (``tests/fault_proxy.py``), against MiniStack.

One process publishes to a standard queue, a FIFO queue and a topic, runs a consumer for each, an outbox relay and
a redrive loop, with payloads offloaded to S3 and credentials that expire, while a seeded script breaks calls,
connections, clocks and the source of the credentials, and consumers are stopped and started again. Then the
network heals, and:

* every message that was reported sent, or lay in the outbox, was handled with success (nothing lost),
* the groups of the FIFO queue were handled one message at a time and in order,
* no more handlers ran than allowed, and no message in two of them at once unless its lease had run out,
* every call ended in time, with an error that says whether to try again, and so did every stop,
* everything is well again within seconds: what waited is handled, ``health()`` says so,
* no task or thread is left behind, the connections stay few, and the log doesn't repeat every failed receive.

CI runs one seed for a few seconds. Search longer with ``FANFERRO_SOAK_ROUNDS`` (seeds) and
``FANFERRO_SOAK_SECONDS`` (how long the network is broken in each)::

    FANFERRO_SOAK_ROUNDS=20 FANFERRO_SOAK_SECONDS=60 uv run pytest tests/e2e/test_network_soak.py -n 3
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import gc
import logging
import os
import random
import threading
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from pathlib import Path
from typing import Any, Literal

import pytest

import fanferro
from fanferro.outbox import InMemoryOutbox, OutboxRelay
from fanferro.testing import wait_for
from tests.conftest import emulator_client
from tests.credential_sources import Environment, FakeAws
from tests.fault_proxy import Fault, FaultProxy, Kind, Plan

pytestmark = pytest.mark.e2e

FIRST = int(os.environ.get("FANFERRO_SOAK_SEED", "1"))
SEEDS = range(FIRST, FIRST + int(os.environ.get("FANFERRO_SOAK_ROUNDS", "1")))
SECONDS = float(os.environ.get("FANFERRO_SOAK_SECONDS", "12"))
VISIBILITY = 6.0
CONCURRENCY = 8
GROUPS = 4
TIMEOUTS = fanferro.Timeouts(connect=1, read=1)
RETRY = fanferro.AwsRetry(max_attempts=3, initial_backoff=0.05, max_backoff=0.5)
#: The longest a call may take: the attempts of the SDK, for each of the publisher's.
LONGEST_CALL = 30.0
#: And a stop: the drain, the cancelled handlers, and what is left to settle.
LONGEST_STOP = 20.0
#: How long after the network healed everything is well again. A message whose release was lost comes back after its
#: visibility timeout, a poll that got no answer ends 16 s after it began, and a redrive tries each three times.
RECOVERY = 60.0

#: Without an answer: a long poll waits for one for 16 seconds, so these are rare there.
SILENT: tuple[Kind, ...] = ("hang", "freeze", "length-too-long", "slow")
BROKEN: tuple[Kind, ...] = (
    "close",
    "reset",
    "reset-midway",
    "idle-close",
    "idle-reset",
    "cut-off",
    "length-too-short",
    "empty",
    "html-200",
    "html-429",
    "html-502",
    "html-503",
    "html-504",
    "bad-json",
    "status-429",
    "status-503",
    "unknown-code-400",
    "unknown-code-500",
    "batch-omits",
    "batch-twice",
    "batch-unknown",
)


OUTAGES: tuple[Literal["refused", "blackhole", "reset"], ...] = ("refused", "blackhole", "reset")


#: Those that one spell breaks while the others work: a copy that cannot be sent, a delete that never arrives.
OPERATIONS = (
    "sqs:SendMessage",
    "sqs:SendMessageBatch",
    "sqs:ReceiveMessage",
    "sqs:DeleteMessage",
    "sqs:ChangeMessageVisibility",
    "sns:Publish",
    "s3:PutObject",
    "s3:GetObject",
)


class Lines(logging.Handler):
    """What fanferro logs."""

    def __init__(self) -> None:
        super().__init__(logging.INFO)
        self.lines: collections.Counter[str] = collections.Counter()

    def emit(self, record: logging.LogRecord) -> None:
        self.lines[str(record.msg)[:60]] += 1


@pytest.fixture
def lines(monkeypatch: pytest.MonkeyPatch) -> Lines:
    lines = Lines()
    logger = logging.getLogger("fanferro")
    monkeypatch.setattr(logger, "propagate", False)
    monkeypatch.setattr(logger, "handlers", [lines])
    return lines


@pytest.fixture
def proxy(ministack_endpoint: str) -> Iterator[FaultProxy]:
    proxy = FaultProxy(ministack_endpoint)
    yield proxy
    proxy.close()


@pytest.fixture
def aws(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[FakeAws]:
    aws = FakeAws(lifetime=8)
    environment = Environment(monkeypatch.setenv, tmp_path, aws)
    environment.use_container()
    yield aws
    aws.close()


def broken_calls(rng: random.Random, share: float, only: str = "") -> Plan:
    """Breaks this share of the calls (of one operation and its batches), each in its own way."""

    def plan(operation: str, number: int) -> Fault | None:
        if not operation.startswith(only) or rng.random() >= share:
            return None
        silent = rng.random() < (0.02 if operation == "sqs:ReceiveMessage" else 0.15)
        kind = rng.choice(SILENT if silent else BROKEN)
        return Fault(kind, applied=rng.random() < 0.6, delay=rng.choice([0.1, 2]) if kind == "slow" else 0.02)

    return plan


def in_order(error: BaseException) -> bool:
    """Whether the error may be given up on only where AWS or the source of the credentials refused the call."""
    if isinstance(error, fanferro.BatchPublishError):
        return all(in_order(failure.error) for failure in error.result.failed)
    return bool(getattr(error, "retryable", False)) or "SomethingNew" in str(error) or "answered 403" in str(error)


class Work:
    """What was sent, and what the handlers made of it."""

    def __init__(self, rng: random.Random) -> None:
        self.rng = rng
        self.sent: dict[str, set[str]] = collections.defaultdict(set)
        self.handled: dict[str, set[str]] = collections.defaultdict(set)
        self.order: dict[str, list[int]] = collections.defaultdict(list)
        self.running: collections.Counter[tuple[str, str]] = collections.Counter()
        self.most: collections.Counter[str] = collections.Counter()
        self.at_once: list[str] = []
        self.lapsed = 0
        self.refused: set[str] = set()
        self.wrong: list[str] = []
        self.failures: collections.Counter[str] = collections.Counter()

    def handler(self, queue: str) -> Callable[[fanferro.Message[Any]], Awaitable[None]]:
        async def handle(message: fanferro.Message[Any]) -> None:
            key = str(message.body["key"])
            # A send whose answer was lost is stored again, as a message of its own.
            stored = (queue, message.delivery.sqs_message_id if message.delivery else "")
            if self.running[stored]:
                self.at_once.append(f"{queue}/{key}")
            self.running[stored] += 1
            self.most[queue] = max(self.most[queue], sum(n for (name, _), n in self.running.items() if name == queue))
            try:
                roll = self.rng.random()
                # Now and then for longer than the visibility timeout, which heartbeats extend.
                await asyncio.sleep(VISIBILITY + 1 if roll < 0.004 else roll * 0.05)
                if roll > 0.95 and queue != "fifo":
                    raise ValueError("the handler failed")
                if queue == "standard" and int(key) % 4 == 0 and key not in self.refused:
                    self.refused.add(key)
                    raise fanferro.Reject("to the dead-letter queue, once")
                self.handled[queue].add(key)
                if queue == "fifo":
                    group, _, number = key.partition("/")
                    self.order[group].append(int(number))
            finally:
                self.running[stored] -= 1

        return handle

    async def timed[T](self, what: str, call: Awaitable[T], longest: float = LONGEST_CALL) -> T | None:
        """The result, or ``None`` if it failed with an error in order."""
        began = time.monotonic()
        try:
            return await asyncio.wait_for(call, 90)
        except fanferro.FanferroError as error:
            self.failures[f"{what} {type(error).__name__} retryable={error.retryable}"] += 1
            if not str(error) or not in_order(error):
                self.wrong.append(f"{what}: {error!r}")
            return None
        except TimeoutError:
            self.wrong.append(f"{what} hangs")
            return None
        finally:
            if (took := time.monotonic() - began) > longest:
                self.wrong.append(f"{what} took {took:.1f} s")

    def missing(self) -> dict[str, list[str]]:
        return {
            name: sorted(sent - self.handled[name])[:10]
            for name, sent in self.sent.items()
            if sent - self.handled[name]
        }


class Weather:
    """What goes wrong with the network, one spell after another."""

    def __init__(self, seed: int, proxy: FaultProxy, aws: FakeAws) -> None:
        self.rng = random.Random(f"weather/{seed}")
        self.proxy = proxy
        self.aws = aws
        self.log: list[str] = []

    async def run(self, seconds: float) -> None:
        ends = time.monotonic() + seconds
        while (left := ends - time.monotonic()) > 0:
            for spell in self.rng.sample(
                ["calls", "operation", "outage", "clock", "credentials"], self.rng.choice([1, 1, 2])
            ):
                self.begin(spell)
            await asyncio.sleep(min(left, self.rng.uniform(1, 5)))
            if self.rng.random() < 0.6:
                await self.clear(clock=self.rng.random() < 0.5)
                await asyncio.sleep(min(max(0.0, ends - time.monotonic()), self.rng.uniform(0, 3)))
        await self.clear()

    def begin(self, spell: str) -> None:
        match spell:
            case "calls":
                share = self.rng.choice([0.05, 0.2, 0.5, 0.9])
                self.proxy.plan = broken_calls(self.rng, share)
                self.log.append(f"{share:.0%} of calls")
            case "operation":
                only = self.rng.choice(OPERATIONS)
                self.proxy.plan = broken_calls(self.rng, 1, only)
                self.log.append(f"every {only}")
            case "outage":
                kind = self.rng.choice(OUTAGES)
                self.proxy.begin_outage(kind)
                self.log.append(kind)
            case "clock":
                self.proxy.clock = self.rng.choice([-600.0, 0.0, 600.0])
                self.log.append(f"clock {self.proxy.clock:+.0f}")
            case _:
                self.aws.mode = self.rng.choice(["down", "denied", "gone", "nonsense", "expired"])
                self.log.append(f"credentials {self.aws.mode}")

    async def clear(self, *, clock: bool = True) -> None:
        self.proxy.heal()
        self.proxy.end_outage()
        self.aws.mode = "ok"
        if clock:
            self.proxy.clock = 0.0
        self.log.append("clear")


@contextlib.asynccontextmanager
async def background(*work: Callable[[], Awaitable[None]]) -> AsyncIterator[None]:
    async def forever(each: Callable[[], Awaitable[None]]) -> None:
        while True:
            await each()

    tasks = [asyncio.create_task(forever(each)) for each in work]
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        for result in await asyncio.gather(*tasks, return_exceptions=True):
            if isinstance(result, Exception):
                raise result


async def debug_missing(work, proxy, endpoint, names, healed, base):
    calls = list(proxy.calls)
    async with emulator_client(endpoint) as d:
        for q in [*names.values(), f"{base}-dlq"]:
            a = await d.queue(q).get_attributes()
            print("DEBUG", q, {k[13:]: v for k, v in a.items() if k.startswith("Approx")})
            for m in await d.queue(q).peek(200, wait_time=1, visibility_timeout=2):
                print(
                    "DEBUG   holds",
                    q[-12:],
                    m.body[:60],
                    {
                        k: v.value[:80]
                        for k, v in m.raw_attributes.items()
                        if "id" in k or "dead" in k or "attempt" in k
                    },
                )
    for queue, keys in work.missing().items():
        for key in keys[:3]:
            ids = set()
            print("DEBUG KEY", queue, key, "refused", key in work.refused)
            for c in calls:
                text = str(c.fields)
                if f'"key":"{key}"' in text or any(i in text for i in ids):
                    entries = c.fields.get("Entries") or [c.fields]
                    for e in entries:
                        if f'"key":"{key}"' in str(e) or any(i in str(e) for i in ids):
                            i = (
                                ((e.get("MessageAttributes") or {}).get("fanferro.id") or {}).get("StringValue")
                                if isinstance(e, dict)
                                else None
                            )
                            if i:
                                ids.add(i)
                            print(
                                "DEBUG  ",
                                round(c.at - healed, 2),
                                c.operation,
                                str(c.fields.get("QueueUrl"))[-14:],
                                "of",
                                len(entries),
                                "entry",
                                e.get("Id"),
                                c.fault,
                                "applied",
                                c.applied,
                                i,
                            )


@pytest.mark.parametrize("seed", SEEDS)
async def test_nothing_is_lost_or_left_behind_while_the_network_breaks(
    seed: int, proxy: FaultProxy, aws: FakeAws, ministack_endpoint: str, lines: Lines, name: Any
) -> None:
    rng = random.Random(seed)
    work = Work(rng)
    base = name("net")
    dead_letter = fanferro.DeadLetterQueue(f"{base}-dlq", max_receive_count=1000)
    queue_names = {"standard": base, "topic": f"{base}-topic", "relayed": f"{base}-relayed", "fifo": f"{base}.fifo"}
    attributes = fanferro.QueueAttributes(visibility_timeout=int(VISIBILITY))
    payloads = fanferro.LargePayloads(name("payloads"), threshold=2000, create_bucket=True)
    async with emulator_client(ministack_endpoint, large_payloads=payloads) as direct:
        for key, queue_name in queue_names.items():
            queue = direct.queue(
                queue_name, attributes=attributes, dead_letter=dead_letter if key == "standard" else None
            )
            await direct.provision(queue)
            if key == "topic":
                await direct.provision(direct.topic(base).subscribe(queue))
        await direct.queue(queue_names["relayed"]).send({"key": "first", "text": "x" * 3000})  # creates the bucket
        work.sent["relayed"].add("first")

    proxy.expires = True
    proxy.clock = 0.0
    threads, tasks = threading.active_count(), len(asyncio.all_tasks())
    client = fanferro.Client(
        region="us-east-1",
        endpoint_url=proxy.url,
        account_id="000000000000",
        verify_sns_signatures=False,
        provisioning=fanferro.Provisioning.assume(),
        large_payloads=payloads,
        timeouts=TIMEOUTS,
        aws_retry=RETRY,
    )
    queues = {
        key: client.queue(queue_name, dead_letter=dead_letter if key == "standard" else None)
        for key, queue_name in queue_names.items()
    }
    topic = client.topic(base)
    outbox = InMemoryOutbox(lease=10)
    relay = OutboxRelay(client, outbox, round_timeout=5, poll_interval=0.05)
    numbers = iter(range(10**9))

    def lapsed(event: fanferro.Event) -> None:
        work.lapsed += 1

    for kind in ("lease.lost", "lease.lapsed", "lease.expired", "lease.extension_failed"):
        client.events.subscribe(kind, lapsed)

    def body(key: str) -> dict[str, str]:
        return {"key": key, "text": "x" * rng.choice([10, 10, 10, 3000])}

    async def publish() -> None:
        key = str(next(numbers))
        await asyncio.sleep(rng.random() * 0.05)
        if rng.random() < 0.5:
            target, where = rng.choice([("standard", queues["standard"].send), ("topic", topic.publish)])
            if await work.timed(f"send to {target}", where(body(key))) is not None:
                work.sent[target].add(key)
            return
        keys = [key, *(str(next(numbers)) for _ in range(rng.randrange(12)))]
        target, many = rng.choice([("standard", queues["standard"].send_batch), ("topic", topic.publish_batch)])
        result = await work.timed(f"batch to {target}", many([body(key) for key in keys]))
        if result is not None:
            work.sent[target].update(set(keys) - {keys[failure.index] for failure in result.failed})
            for failure in result.failed:
                if not in_order(failure.error):
                    work.wrong.append(f"batch to {target}: {failure.error!r}")

    async def publish_first() -> None:
        """Before anything breaks: a source of credentials that never gave any is wrong for good."""
        key = str(next(numbers))
        await queues["standard"].send(body(key))
        work.sent["standard"].add(key)

    def one_by_one(group: str) -> Callable[[], Awaitable[None]]:
        numbers = iter(range(10**9))

        async def publish() -> None:
            key = f"{group}/{next(numbers)}"
            await asyncio.sleep(rng.random() * 0.2)
            # As an application does it: again with the same id until it went through.
            while True:
                sent = await work.timed(
                    "send to fifo", queues["fifo"].send(body(key), group_id=group, deduplication_id=key)
                )
                if sent is not None:
                    break
                await asyncio.sleep(0.05)
            work.sent["fifo"].add(key)

        return publish

    async def record() -> None:
        await asyncio.sleep(rng.random() * 0.1)
        key = str(next(numbers))
        message = await work.timed("prepare", queues["relayed"].prepare(body(key)))
        if message is not None:
            outbox.add(message)
            work.sent["relayed"].add(key)

    async def redrive() -> None:
        await asyncio.sleep(rng.random() * 2)
        source = queues["standard"].dead_letter_queue
        assert source is not None
        # Named, for the few whose copy was refused so often that it went without its metadata.
        to = queues["standard"] if rng.random() < 0.3 else None
        await work.timed("redrive", source.redrive(to, visibility_timeout=6), 90)

    def consumer(key: str) -> fanferro.Consumer:
        return client.consumer(
            queues[key],
            work.handler(key),
            name=key,
            concurrency=CONCURRENCY,
            wait_time=1,
            visibility_timeout=VISIBILITY,
            delete_offloaded_payloads=False,
            retry=fanferro.RetryPolicy(max_attempts=50, backoff=fanferro.Backoff.constant(0.1)),
            shutdown=fanferro.ShutdownPolicy(drain_timeout=1, cancel_timeout=1),
        )

    async def stop(what: str, stopping: Awaitable[Any]) -> None:
        await work.timed(f"stop of {what}", stopping, LONGEST_STOP)

    async def deploy() -> None:
        """Stops a consumer in the middle of its work and starts it again, now and then."""
        while not over.is_set():
            key = rng.choice(list(consumers))
            await stop(key, consumers[key].stop())
            await consumers[key].start()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(over.wait(), rng.uniform(2, 6))

    weather = Weather(seed, proxy, aws)
    consumers = {key: consumer(key) for key in queues}
    try:
        for each in consumers.values():
            await each.start()
        relaying = asyncio.create_task(relay.run())
        over = asyncio.Event()
        await publish_first()
        deploying = asyncio.create_task(deploy())
        async with background(redrive):
            async with background(publish, publish, record, *(one_by_one(f"g{n}") for n in range(GROUPS))):
                calls = len(proxy.calls)
                await weather.run(SECONDS)
                rate = (len(proxy.calls) - calls) / SECONDS
            healed = time.monotonic()
            over.set()
            await deploying  # not in the middle of one: a consumer would stay stopped
            with contextlib.suppress(TimeoutError):
                await wait_for(lambda: not work.missing(), timeout=RECOVERY)
            recovery = time.monotonic() - healed
            if work.missing():
                await debug_missing(work, proxy, ministack_endpoint, queue_names, healed, base)
            stuck = {key: consumers[key].stats() for key in work.missing()}
            with contextlib.suppress(TimeoutError):
                await wait_for(lambda: client.health().healthy() and client.health().ready(), timeout=20)
            health = client.health()
        relay.stop()
        await stop("relay", relaying)
        connections = len(proxy.open)
    finally:
        await stop("client", client.close())
    counts = {name: len(sent) for name, sent in work.sent.items()}
    report = (
        f"seed {seed}: {weather.log}\nsent {counts} in {rate:.0f} calls/s, "
        f"recovered in {recovery:.1f} s, {connections} connections, {work.lapsed} leases lapsed, "
        f"twice at once {work.at_once}\nmissing {work.missing()} {stuck or ''}\n"
        f"failures {dict(work.failures)}\nlog {lines.lines.most_common(12)}"
    )
    print(report)
    assert not work.missing(), report
    assert not work.wrong, (work.wrong[:10], report)
    assert health.healthy(), (health.problems(), report)
    assert health.ready(), (health.not_ready(), report)
    assert all(order == sorted(order) for order in work.order.values()), (work.order, report)
    assert max(work.most.values()) <= CONCURRENCY, (work.most, report)
    assert len(work.at_once) <= work.lapsed, report
    assert connections <= 120, report
    failed_receives = sum(count for line, count in lines.lines.items() if line.startswith("receive failed"))
    assert failed_receives <= len(queues) * (5 + SECONDS), report
    gc.collect()
    await wait_for(lambda: len(asyncio.all_tasks()) <= tasks, timeout=5)
    assert threading.active_count() <= threads + 12, report
