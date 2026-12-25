"""Soak tests: publishers and consumers run together while handlers fail, time out, are cancelled
and consumers are stopped mid-flight, checked against the invariants of docs/architecture.md.

Each scenario runs on the memory broker and on MiniStack (briefly). The defaults keep it to a few
seconds for CI; search longer with ``FANFERRO_SOAK_ROUNDS`` (rounds of publishing and consuming,
default 1; leaks are measured from the third round on) and ``FANFERRO_SOAK_MESSAGES`` (messages
per round, default 200 on the memory broker and 40 on MiniStack), e.g.::

    FANFERRO_SOAK_ROUNDS=20 FANFERRO_SOAK_MESSAGES=2000 uv run pytest tests/integration/test_soak.py -k memory
    FANFERRO_TEST_EVENT_LOOP=uvloop FANFERRO_SOAK_ROUNDS=5 uv run pytest tests/integration/test_soak.py

The consumer engine's own soak, with SQS calls failing at random, is
``crates/fanferro-core/src/consumer/soak.rs``.
"""

from __future__ import annotations

import asyncio
import contextlib
import gc
import json
import logging
import os
import random
import threading
import time
import tracemalloc
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

import pytest

import fanferro
from fanferro import testing
from fanferro.aws_lambda import sqs_handler
from tests.conftest import ClientFactory
from tests.helpers import OrderCreated
from tests.reports import Reports

ROUNDS = int(os.environ.get("FANFERRO_SOAK_ROUNDS", "1"))


def messages_per_round(backend: str) -> int:
    return int(os.environ.get("FANFERRO_SOAK_MESSAGES", "200" if backend == "memory" else "40"))


class HandlerFailedError(Exception):
    """A handler's failure (retried, then dead-lettered)."""


@dataclass
class Ledger:
    """What the handlers saw."""

    rng: random.Random
    strategy: Literal["visibility", "requeue"] = "visibility"
    """How handlers' failures are retried (``RetryPolicy.strategy``)."""
    offload: bool = False
    """Whether every payload is offloaded to S3, and deleted when its message is acked."""
    succeeded: set[int] = field(default_factory=set)
    attempts: Counter[int] = field(default_factory=Counter)
    running: Counter[int] = field(default_factory=Counter)
    active: int = 0
    max_active: int = 0
    concurrent_duplicates: list[int] = field(default_factory=list)
    outcomes: Counter[str] = field(default_factory=Counter)
    leases_lapsed: int = 0

    def next_round(self) -> None:
        """Forgets the messages of the last round (keeping the totals), so that it does not grow."""
        self.succeeded.clear()
        self.attempts.clear()
        self.running.clear()


def open_files() -> int:
    """File descriptors of this process (Linux), or 0 where they cannot be counted."""
    try:
        return len(os.listdir("/proc/self/fd"))
    except OSError:
        return 0


def rss_bytes() -> int:
    """Resident memory of this process (Linux), or 0."""
    try:
        pages = int(Path("/proc/self/statm").read_text(encoding="ascii").split()[1])
    except (OSError, IndexError, ValueError):
        return 0
    return pages * os.sysconf("SC_PAGE_SIZE")


async def soak_round(
    client: fanferro.Client, queue: fanferro.Queue, ledger: Ledger, reports: Reports, first: int, count: int
) -> None:
    """Publishes ``count`` messages from several tasks while consumers handle them, stopping and
    replacing the consumer mid-flight, until every message succeeded or was dead-lettered."""
    rng = ledger.rng
    concurrency = rng.choice([1, 4, 16])
    expected = set(range(first, first + count))

    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        order_id = message.body.order_id
        ledger.attempts[order_id] += 1
        if ledger.running[order_id]:
            ledger.concurrent_duplicates.append(order_id)
        ledger.running[order_id] += 1
        ledger.active += 1
        ledger.max_active = max(ledger.max_active, ledger.active)
        try:
            roll = rng.random()
            if roll < 0.10:
                ledger.outcomes["failed"] += 1
                raise HandlerFailedError(f"order {order_id}")
            if roll < 0.13:
                ledger.outcomes["timed out"] += 1
                await asyncio.sleep(5)  # past the handler timeout
            await asyncio.sleep(rng.random() * 0.02)
            ledger.outcomes["succeeded"] += 1
            ledger.succeeded.add(order_id)
        finally:
            ledger.running[order_id] -= 1
            ledger.active -= 1

    def consumer() -> fanferro.Consumer:
        return client.consumer(
            queue,
            handle,
            name=f"soak-{first}",
            concurrency=concurrency,
            wait_time=1,
            handler_timeout=0.5,
            delete_offloaded_payloads=ledger.offload,
            retry=fanferro.RetryPolicy(
                max_attempts=3, backoff=fanferro.Backoff.constant(0.05), strategy=ledger.strategy
            ),
            shutdown=fanferro.ShutdownPolicy(
                drain_timeout=rng.choice([0, 0.2, 2]), cancel_timeout=2, abort_receives=rng.random() < 0.7
            ),
        )

    async def publish(ids: list[int]) -> None:
        for start in range(0, len(ids), 7):
            chunk = ids[start : start + 7]
            if rng.random() < 0.5:
                results = list((await queue.send_batch([order(order_id) for order_id in chunk])).successful)
            else:
                sends = [queue.send(OrderCreated(order_id=i), attributes={ORDER_ID: i}) for i in chunk]
                results = await asyncio.gather(*sends)
            assert all((result.offloaded is not None) == ledger.offload for result in results)

    ordered = sorted(expected)
    publishers = [asyncio.create_task(publish(ordered[index::3])) for index in range(3)]
    dead_ids: set[int] = set()

    def done() -> bool:
        return expected <= ledger.succeeded | dead_ids and all(task.done() for task in publishers)

    deadline = time.monotonic() + 60 + count * 0.5
    while not done():
        if time.monotonic() > deadline:
            missing = sorted(expected - ledger.succeeded - dead_ids)[:20]
            counts = await queue.approximate_count()
            dead_counts = await queue.dead_letter_queue.approximate_count() if queue.dead_letter_queue else None
            attempts = {order_id: ledger.attempts[order_id] for order_id in missing}
            raise AssertionError(f"not done: {missing}, attempts {attempts}, queue {counts}, DLQ {dead_counts}")
        running = consumer()
        await running.start()
        # Stopped mid-flight after a while (or once everything is done).
        stop_after = rng.random() * 1.5
        stop_at = time.monotonic() + stop_after
        while time.monotonic() < stop_at and not done():  # noqa: ASYNC110 - polls the ledger
            await asyncio.sleep(0.05)
        stopping = time.monotonic()
        await running.stop()
        policy = running.shutdown_policy
        took = time.monotonic() - stopping
        limit = (policy.drain_timeout or 0) + policy.cancel_timeout + 5
        assert took < limit, f"stopping took {took:.1f} s (policy: {policy})"
        reports.add(running)
        ledger.leases_lapsed += running.stats().engine.leases_lapsed
        client._forget(running)  # the client keeps the consumers it created
        dead_ids |= set(await dead_lettered(queue))
    await asyncio.gather(*publishers)
    assert ledger.max_active <= 16


def order(order_id: int) -> fanferro.OutgoingMessage:
    """The message of an order: its id in an attribute too, which an offloaded payload leaves in SQS."""
    return fanferro.OutgoingMessage(OrderCreated(order_id=order_id), attributes={ORDER_ID: order_id})


ORDER_ID = "order-id"


async def dead_lettered(queue: fanferro.Queue) -> dict[int, int]:
    """The order ids in the queue's dead-letter queue, with the attempt they were dead-lettered at."""
    dead_letter = queue.dead_letter_queue
    assert dead_letter is not None
    peeked = await dead_letter.peek(10_000, visibility_timeout=5, wait_time=0.2)
    return {
        order_id_of(message): (message.dead_letter_info.attempt or 0) if message.dead_letter_info else 0
        for message in peeked
    }


def order_id_of(message: fanferro.PeekedMessage) -> int:
    """The order id of a peeked message: from its attribute, or its body when it has none."""
    attribute = message.raw_attributes.get(ORDER_ID)
    if attribute is not None:
        return int(attribute.value)
    return json.loads(message.body)["order_id"]


@pytest.mark.parametrize("seed", [1, 2, 3])
async def test_consumers_keep_every_message_under_faults(
    client_factory: ClientFactory, backend: str, name: Any, seed: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    # pytest keeps every log record it captures, with the frames of its traceback: memory that
    # grows with the messages handled. The handlers' failures are logged elsewhere.
    logger = logging.getLogger("fanferro")
    monkeypatch.setattr(logger, "propagate", False)
    monkeypatch.setattr(logger, "handlers", [logging.NullHandler()])
    base = name("soak")
    # Seed 2 retries by sending copies with an attempt counter, seeds 1 and 3 by changing
    # visibility; seed 3 offloads every payload and deletes it when its message is acked, so a
    # copy whose payload is gone is skipped as a duplicate: it must have been handled before.
    ledger = Ledger(rng=random.Random(seed), strategy="requeue" if seed % 2 == 0 else "visibility", offload=seed == 3)
    payloads = fanferro.LargePayloads(name("payloads"), always=True, create_bucket=True) if ledger.offload else None
    client = client_factory(large_payloads=payloads)
    reports = Reports(client)
    # A stop that aborts the long poll leaves it to SQS (and MiniStack), which may still hand it
    # messages: they come back after this visibility timeout, their receive count raised.
    queue = client.queue(
        base,
        attributes=fanferro.QueueAttributes(visibility_timeout=3),
        dead_letter=fanferro.DeadLetterQueue(f"{base}-dlq", max_receive_count=1000),
    )
    count = messages_per_round(backend)
    baseline: dict[str, int] = {}
    tasks = 0
    tracemalloc.start()
    try:
        async with client:
            for round_number in range(ROUNDS):
                await soak_round(client, queue, ledger, reports, round_number * count, count)
                # Every message succeeded or was dead-lettered after its attempts.
                published = set(range(round_number * count, (round_number + 1) * count))
                dead = await dead_lettered(queue)
                assert published <= ledger.succeeded | set(dead)
                # After its last attempt (SQS's receive count: a message released by a stop before
                # its handler ran, or taken by an aborted poll, used one too).
                early = {order_id: attempt for order_id, attempt in dead.items() if attempt < 3}
                assert not early, f"dead-lettered early: {early}"
                # Nothing is left behind: tasks, threads, file descriptors, memory.
                await asyncio.sleep(0)
                gc.collect()
                tasks = len(asyncio.all_tasks()) - 1
                usage = {
                    "tasks": tasks,
                    "threads": threading.active_count(),
                    "files": open_files(),
                    "traced": tracemalloc.get_traced_memory()[0],
                    "rss": rss_bytes(),
                }
                if round_number == min(2, ROUNDS - 1):
                    baseline = usage
                elif round_number > 2:
                    assert usage["tasks"] <= baseline["tasks"], usage
                    assert usage["threads"] <= baseline["threads"] + 1, usage
                    assert usage["files"] <= baseline["files"] + 8, usage  # the HTTP pool may grow a little
                    assert usage["traced"] <= baseline["traced"] * 1.2 + 500_000, (usage, baseline)
                print(f"round {round_number}: {usage}, outcomes {dict(ledger.outcomes)}")
                ledger.next_round()
            assert tasks <= 2, asyncio.all_tasks()
            await reports.check()
    finally:
        tracemalloc.stop()
    # Handed out twice at once only when a lease lapsed or a settlement failed (reported).
    assert len(ledger.concurrent_duplicates) <= ledger.leases_lapsed, ledger.concurrent_duplicates


@pytest.mark.parametrize("fifo", [False, True])
async def test_lambda_batches_report_exactly_their_failures(name: Any, fifo: bool) -> None:
    """The Lambda (external) mode: every record a handler failed, and only those, is reported back
    as a batch item failure, whatever the mix of outcomes and failures; on a FIFO queue, so are the
    records of a group after a failed one, which are not handled."""
    client = testing.memory_client()
    queue = client.queue(name("lambda") + (".fifo" if fifo else ""))
    rng = random.Random(7)
    rounds = max(ROUNDS * 20, 20)
    failing: set[str] = set()
    handled: list[str] = []

    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        sqs_message_id = message.delivery.sqs_message_id if message.delivery else ""
        handled.append(sqs_message_id)
        if message.body.order_id % 3 == 0 and rng.random() < 0.7:
            failing.add(sqs_message_id)
            if rng.random() < 0.5:
                raise fanferro.Retry(delay=0)
            raise HandlerFailedError("failed")
        await asyncio.sleep(rng.random() * 0.005)

    handler = sqs_handler(client, handle)
    async with client:
        for round_number in range(rounds):
            failing.clear()
            handled.clear()
            groups = rng.randint(1, 3)
            records = [
                lambda_record(queue, round_number * 100 + index, group=f"g{rng.randrange(groups)}" if fifo else None)
                for index in range(rng.randint(1, 10))
            ]
            response = await handler.handle({"Records": records})
            reported = [failure["itemIdentifier"] for failure in response["batchItemFailures"]]
            expected = set(failing)
            if fifo:  # the records of a group after a failed one: reported, never handled
                failed_groups: set[str] = set()
                for record in records:
                    group = record["attributes"]["MessageGroupId"]
                    if group in failed_groups:
                        expected.add(record["messageId"])
                        assert record["messageId"] not in handled, (round_number, record["messageId"])
                    elif record["messageId"] in failing:
                        failed_groups.add(group)
            assert set(reported) == expected, (round_number, reported, expected)
            assert len(reported) == len(set(reported)), reported


def lambda_record(queue: fanferro.Queue, order_id: int, group: str | None = None) -> dict[str, Any]:
    """An SQS event record of an ``OrderCreated``, as Lambda hands it over."""
    import uuid

    fifo = {"MessageGroupId": group, "SequenceNumber": str(order_id).zfill(20)} if group is not None else {}
    return {
        "messageId": str(uuid.uuid4()),
        "receiptHandle": f"handle-{uuid.uuid4()}",
        "body": json.dumps({"order_id": order_id}),
        "attributes": {
            "ApproximateReceiveCount": "1",
            "SentTimestamp": str(int(time.time() * 1000)),
            "SenderId": "AIDAEXAMPLE",
            "ApproximateFirstReceiveTimestamp": str(int(time.time() * 1000)),
            **fifo,
        },
        "messageAttributes": {
            "fanferro.type": {
                "stringValue": "test.order_created.v1",
                "stringListValues": [],
                "binaryListValues": [],
                "dataType": "String",
            },
        },
        "md5OfBody": "",
        "eventSource": "aws:sqs",
        "eventSourceARN": f"arn:aws:sqs:us-east-1:000000000000:{queue.name}",
        "md5OfMessageAttributes": None,
        "awsRegion": "us-east-1",
    }


@pytest.mark.parametrize("seed", [1, 2])
async def test_fifo_groups_are_handled_in_order_under_faults(
    client_factory: ClientFactory, backend: str, name: Any, seed: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On a FIFO queue, while handlers fail and time out and consumers are stopped mid-flight, a
    message is handled only once the earlier messages of its group are done (succeeded or
    dead-lettered), never two of a group at once, and every message is done in the end."""
    logger = logging.getLogger("fanferro")
    monkeypatch.setattr(logger, "propagate", False)
    monkeypatch.setattr(logger, "handlers", [logging.NullHandler()])
    client = client_factory()
    base = name("fifo")
    queue = client.queue(
        f"{base}.fifo",
        attributes=fanferro.QueueAttributes(visibility_timeout=3),
        dead_letter=fanferro.DeadLetterQueue(f"{base}-dlq.fifo", max_receive_count=1000),
    )
    rng = random.Random(seed)
    count = messages_per_round(backend) // 4
    groups = 1 + seed * 2
    group_of = {order_id: f"g{order_id % groups}" for order_id in range(count)}
    succeeded: set[int] = set()
    running: Counter[str] = Counter()
    overlaps: list[tuple[str, int]] = []
    early: list[tuple[int, int]] = []  # (message handled, earlier message of its group not done)
    attempts: Counter[int] = Counter()

    async def handle(message: fanferro.Message[OrderCreated]) -> None:
        order_id = message.body.order_id
        group = group_of[order_id]
        assert message.group_id == group
        attempts[order_id] += 1
        if running[group]:
            overlaps.append((group, order_id))
        early.extend(
            (order_id, earlier) for earlier in range(order_id % groups, order_id, groups) if earlier not in succeeded
        )
        running[group] += 1
        try:
            roll = rng.random()
            if roll < 0.10:
                raise HandlerFailedError(f"order {order_id}")
            if roll < 0.13:
                await asyncio.sleep(5)  # past the handler timeout
            await asyncio.sleep(rng.random() * 0.02)
            succeeded.add(order_id)
        finally:
            running[group] -= 1

    reports = Reports(client)
    async with client:
        for start in range(0, count, 10):
            chunk = range(start, min(start + 10, count))
            for group in sorted({group_of[order_id] for order_id in chunk}):
                mine = [OrderCreated(order_id=order_id) for order_id in chunk if group_of[order_id] == group]
                await queue.send_batch(mine, group_id=group)
        dead: dict[int, int] = {}
        deadline = time.monotonic() + 60 + count
        while set(range(count)) - succeeded - set(dead):
            if time.monotonic() > deadline:
                missing = sorted(set(range(count)) - succeeded - set(dead))[:20]
                raise AssertionError(f"not done: {missing}, queue {await queue.approximate_count()}")
            consumer = client.consumer(
                queue,
                handle,
                concurrency=rng.choice([1, 4, 16]),
                wait_time=1,
                handler_timeout=0.5,
                retry=fanferro.RetryPolicy(max_attempts=3, backoff=fanferro.Backoff.constant(0.05)),
                shutdown=fanferro.ShutdownPolicy(
                    drain_timeout=rng.choice([0, 0.2, 2]), cancel_timeout=2, abort_receives=rng.random() < 0.7
                ),
            )
            await consumer.start()
            stop_at = time.monotonic() + rng.random() * 1.5
            while time.monotonic() < stop_at and set(range(count)) - succeeded - set(dead):  # noqa: ASYNC110
                await asyncio.sleep(0.05)
            await consumer.stop()
            reports.add(consumer)
            client._forget(consumer)  # the client keeps the consumers it created
            # Drained rather than peeked: a peek of a FIFO queue sees ten messages of a group at most.
            assert queue.dead_letter_queue is not None
            for message in await testing.drain(queue.dead_letter_queue):
                info = message.dead_letter_info
                dead[message.json()["order_id"]] = info.attempt or 0 if info else 0
        await reports.check()
    assert not overlaps, f"two messages of a group handled at once: {overlaps[:10]}"
    # A message handled before an earlier one of its group was done: only when that one was
    # dead-lettered (possibly without being handled again, after receives that a stop handed back).
    out_of_order = [(order_id, earlier) for order_id, earlier in early if earlier not in dead]
    assert not out_of_order, f"handled before an earlier message of its group: {out_of_order[:10]}"
    early_dead = {order_id: attempt for order_id, attempt in dead.items() if attempt < 3}
    assert not early_dead, f"dead-lettered early: {early_dead}"
    print(f"fifo soak ({backend}, seed {seed}): {len(succeeded)} succeeded, {len(dead)} dead-lettered")


@pytest.mark.parametrize("seed", [1, 2])
async def test_batch_routes_keep_every_message_under_faults(
    client_factory: ClientFactory, backend: str, name: Any, seed: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Batch routes, while their batches raise, time out, fail in part (by message, by position,
    with Reject) and the handler retries messages itself, and consumers are stopped mid-flight: every
    message succeeds or is dead-lettered after its attempts (or at once, rejected), no message is in
    a batch twice or in two batches at once (but after a lapsed lease), and stops keep to their policy."""
    logger = logging.getLogger("fanferro")
    monkeypatch.setattr(logger, "propagate", False)
    monkeypatch.setattr(logger, "handlers", [logging.NullHandler()])
    rng = random.Random(seed)
    client = client_factory()
    base = name("batches")
    queue = client.queue(
        base,
        attributes=fanferro.QueueAttributes(visibility_timeout=3),
        dead_letter=fanferro.DeadLetterQueue(f"{base}-dlq", max_receive_count=1000),
    )
    count = messages_per_round(backend)
    expected = set(range(count))
    succeeded: set[int] = set()
    rejected: set[int] = set()
    attempts: Counter[int] = Counter()
    running: Counter[int] = Counter()
    concurrent: list[int] = []
    in_batch_twice: list[list[int]] = []
    outcomes: Counter[str] = Counter()
    leases_lapsed = 0

    async def handle(messages: list[fanferro.Message[OrderCreated]]) -> fanferro.BatchResult | None:
        ids = [message.body.order_id for message in messages]
        if len(set(ids)) != len(ids):
            in_batch_twice.append(ids)
        for order_id in ids:
            attempts[order_id] += 1
            if running[order_id]:
                concurrent.append(order_id)
            running[order_id] += 1
        try:
            roll = rng.random()
            if roll < 0.1:
                outcomes["raised"] += 1
                raise HandlerFailedError(f"batch of {len(ids)}")
            if roll < 0.13:
                outcomes["timed out"] += 1
                await asyncio.sleep(5)
            await asyncio.sleep(rng.random() * 0.02)
            result = fanferro.BatchResult()
            failed: set[int] = set()
            for position, message in enumerate(messages):
                order_id = ids[position]
                pick = rng.random()
                if pick < 0.08:
                    outcomes["failed"] += 1
                    result.fail(message if rng.random() < 0.5 else position, HandlerFailedError(str(order_id)))
                    failed.add(order_id)
                elif pick < 0.1:
                    outcomes["failed without error"] += 1
                    result.fail(position)
                    failed.add(order_id)
                elif pick < 0.11:
                    outcomes["rejected"] += 1
                    result.fail(message, fanferro.Reject("bad order"))
                    failed.add(order_id)
                    rejected.add(order_id)
                elif pick < 0.13:
                    outcomes["retried by the handler"] += 1
                    await message.retry()
                    failed.add(order_id)
            for order_id in ids:
                if order_id not in failed:
                    succeeded.add(order_id)
            outcomes["batches"] += 1
            return result
        finally:
            for order_id in ids:
                running[order_id] -= 1

    def consumer() -> fanferro.Consumer:
        made = client.consumer(
            queue,
            name=f"batches-{seed}",
            concurrency=rng.choice([1, 4, 16]),
            wait_time=1,
            handler_timeout=0.5,
            retry=fanferro.RetryPolicy(max_attempts=3, backoff=fanferro.Backoff.constant(0.05)),
            shutdown=fanferro.ShutdownPolicy(
                drain_timeout=rng.choice([0, 0.2, 2]), cancel_timeout=2, abort_receives=rng.random() < 0.7
            ),
        )
        made.route(
            OrderCreated,
            batch=fanferro.Batch(max_size=rng.choice([1, 3, 10, 25]), max_wait=rng.choice([0, 0.05, 0.3])),
        )(handle)
        return made

    dead: dict[int, int] = {}
    reports = Reports(client)
    async with client:
        for start in range(0, count, 10):
            await queue.send_batch([OrderCreated(order_id=n) for n in range(start, min(start + 10, count))])
        deadline = time.monotonic() + 60 + count * 0.5
        while not expected <= succeeded | set(dead):
            assert time.monotonic() < deadline, sorted(expected - succeeded - set(dead))[:20]
            made = consumer()
            await made.start()
            stop_at = time.monotonic() + rng.random() * 1.5
            while time.monotonic() < stop_at and not expected <= succeeded | set(dead):  # noqa: ASYNC110 - polls the ledger
                await asyncio.sleep(0.05)
            stopping = time.monotonic()
            await made.stop()
            policy = made.shutdown_policy
            took = time.monotonic() - stopping
            assert took < (policy.drain_timeout or 0) + policy.cancel_timeout + 5, (took, policy)
            reports.add(made)
            leases_lapsed += made.stats().engine.leases_lapsed
            client._forget(made)
            dead = await dead_lettered(queue)
        await reports.check()
    print(f"batch soak seed {seed}: {dict(outcomes)}, {leases_lapsed} leases lapsed")
    assert not in_batch_twice, in_batch_twice
    early = {order_id: attempt for order_id, attempt in dead.items() if attempt < 3 and order_id not in rejected}
    assert not early, f"dead-lettered early: {early}"
    assert len(concurrent) <= leases_lapsed, concurrent


async def test_lambda_batch_routes_report_exactly_their_failures(name: Any) -> None:
    """The Lambda mode with batch routes of several sizes and waits: an invocation hands its batches
    over without waiting for ``max_wait``, and reports exactly the messages a batch failed."""
    client = testing.memory_client()
    queue = client.queue(name("lambda-batches"))
    rng = random.Random(11)
    failing: set[str] = set()

    async def handle(messages: list[fanferro.Message[OrderCreated]]) -> fanferro.BatchResult | None:
        await asyncio.sleep(rng.random() * 0.003)
        ids = [message.delivery.sqs_message_id if message.delivery else "" for message in messages]
        roll = rng.random()
        if roll < 0.15:
            failing.update(ids)
            raise HandlerFailedError("batch")
        result = fanferro.BatchResult()
        for position, message in enumerate(messages):
            pick = rng.random()
            if pick < 0.15:
                result.fail(position if rng.random() < 0.5 else message, HandlerFailedError("one"))
                failing.add(ids[position])
            elif pick < 0.2:
                result.fail(position)
                failing.add(ids[position])
            elif pick < 0.25:
                failing.add(ids[position])
                # The records' receipt handles are made up: the visibility change fails (the
                # message is reported as failed all the same).
                with contextlib.suppress(fanferro.errors.AwsError):
                    await message.retry()
        return result

    for size, wait in [(1, 0), (3, 0), (4, 5.0), (10, 0.01), (25, 60.0)]:
        local = sqs_handler(client)
        local.route(OrderCreated, batch=fanferro.Batch(max_size=size, max_wait=wait))(handle)
        async with client:
            for round_number in range(max(ROUNDS * 10, 30)):
                failing.clear()
                records = [lambda_record(queue, round_number * 100 + index) for index in range(rng.randint(1, 10))]
                started = time.monotonic()
                response = await asyncio.wait_for(local.handle({"Records": records}), 10)
                assert time.monotonic() - started < 2, (size, wait, "the invocation waited for max_wait")
                reported = {failure["itemIdentifier"] for failure in response["batchItemFailures"]}
                assert reported == failing, (size, wait, round_number, reported ^ failing)
