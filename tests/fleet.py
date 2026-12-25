"""A model of a fleet: processes with nothing in common but a queue, on a clock of their own.

Each :class:`Process` runs the package's own :class:`fanferro.Consumer` with a client of its own. What is modelled is
SQS (:class:`Sqs`: receive counts, visibility, FIFO groups, receipt handles, a redrive policy) and the consumer engine
(:class:`_Engine`, in place of the Rust core, whose own soak is ``consumer/soak.rs``), so that hours pass in a second
and every run of a seed is the same. A process can be

* killed: from then on nothing it does has an effect, and nobody releases what it held;
* suspended: it does nothing for a while, and then goes on as if no time had passed (a paused container, a long
  garbage collection), also with leases that ran out;
* stopped, as a rolling deployment does.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import dataclasses
import datetime
import json
import math
import random
import selectors
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import fanferro
from fanferro.errors import LeaseError
from fanferro.messages import MAX_ATTRIBUTES
from fanferro.provisioning import QueueInfo
from fanferro.testing import memory_client

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Coroutine

    from fanferro.idempotency import IdempotencyStore

_ARN = "arn:aws:sqs:us-east-1:000000000000:"
ONE_BY_ONE = 900.0, 3600.0
"""How long a consumer receives one message at a time, at least and at most (the constants of poller.rs)."""
FAILURES = {
    "acked": "ack_failures",
    "retried": "retry_failures",
    "released": "release_failures",
    "requeued": "requeue_failures",
    "dead_lettered": "dead_letter_failures",
}
"""What the engine counts for a settlement that failed."""
_EPOCH = datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC)


class Clock(selectors.SelectSelector):
    """The time of an event loop that never waits: it is as late as what the loop waits for."""

    now = 1000.0
    _steps = 0
    _moved = 1000.0

    def monotonic(self) -> float:
        return self.now

    def select(self, timeout: float | None = None) -> list[tuple[selectors.SelectorKey, int]]:
        assert timeout is not None, "nothing left to wait for"
        # Time passes for what is ready, too: a wait of 1e-12 s would be none at all, again and again.
        self.now += max(timeout, 1e-6)
        self._steps += 1
        if self.now > self._moved + 0.1:
            self._steps, self._moved = 0, self.now
        assert self._steps < 100_000, f"something spins at {self.now - 1000:.1f} s"
        return []

    def run[T](self, coroutine: Coroutine[Any, Any, T]) -> T:
        def loop() -> asyncio.AbstractEventLoop:
            loop = asyncio.SelectorEventLoop(self)
            loop.time = self.monotonic  # type: ignore[method-assign]
            return loop

        with asyncio.Runner(loop_factory=loop) as runner:
            return runner.run(coroutine)


@dataclasses.dataclass(eq=False)
class _Stored:
    """A message in a queue."""

    sequence: int
    wire: fanferro.WireMessage
    group: str | None
    visible_at: float
    id: str = dataclasses.field(default_factory=fanferro.new_message_id)
    receives: int = 0
    handed_back: int = 0
    """The last receive whose consumer made it visible again itself."""
    held_until: float = 0.0
    """When its visibility was to end, if a receive before the last one made it visible sooner."""
    document: dict[str, Any] = dataclasses.field(default_factory=dict)
    """The attributes in the notification, if SNS wrapped the message: beside it are only fanferro's own."""
    first_receive: float = 0.0

    @property
    def number(self) -> int:
        return int(json.loads(self.wire.body)["n"])


class Sqs:
    """A queue and its dead-letter queue."""

    def __init__(self, *, fifo: bool, visibility: float = 30.0, max_receive_count: int = 1000) -> None:
        self.fifo = fifo
        self.visibility = visibility
        self.max_receive_count = max_receive_count
        self.messages: list[_Stored] = []
        self.dead: list[tuple[int, str]] = []
        """The dead-letter queue: the message's number, and who moved it there."""
        self.history: collections.defaultdict[int, list[str]] = collections.defaultdict(list)
        self.receives = 0
        self.needless: list[int] = []
        """Messages that were received, or copied, while the one who received them last still held them."""
        self._sequence = 0
        self._arrived = asyncio.Event()

    def note(self, number: int, what: str) -> None:
        self.history[number].append(f"{asyncio.get_running_loop().time() - 1000:.1f} {what}")

    def send(
        self,
        wire: fanferro.WireMessage,
        group: str | None,
        delay: float = 0.0,
        document: dict[str, Any] | None = None,
    ) -> None:
        assert len(wire.attributes) <= MAX_ATTRIBUTES
        self._sequence += 1
        visible_at = asyncio.get_running_loop().time() + math.ceil(delay)
        self.messages.append(_Stored(self._sequence, wire, group, visible_at, document=document or {}))
        self.changed()

    def changed(self) -> None:
        self._arrived.set()
        self._arrived = asyncio.Event()

    def receive(self, limit: int) -> list[tuple[_Stored, int]]:
        """What a receive call gets: the messages, each with the receipt handle (its receive count)."""
        now = asyncio.get_running_loop().time()
        for message in [m for m in self.messages if m.visible_at <= now and m.receives >= self.max_receive_count]:
            if not (self.fifo and message.group in self._blocked(now)):
                self.messages.remove(message)
                self.dead.append((message.number, "SQS"))
                self.note(message.number, "moved by SQS")
        blocked = self._blocked(now) if self.fifo else set()
        taken = [m for m in self.messages if m.visible_at <= now and m.group not in blocked][:limit]
        for message in taken:
            message.receives += 1
            message.first_receive = message.first_receive or now
            self.receives += 1
            if now < message.held_until:
                self.needless.append(message.number)
            message.held_until = 0.0
            message.visible_at = now + self.visibility
        return [(message, message.receives) for message in taken]

    def _blocked(self, now: float) -> set[str | None]:
        return {m.group for m in self.messages if m.visible_at > now and m.receives}

    def held(self, message: _Stored, handle: int) -> bool:
        """Whether SQS takes the receipt handle: on a standard queue any of a message that is still there."""
        if message not in self.messages:
            return False
        return not self.fifo or (message.receives == handle and message.visible_at > asyncio.get_running_loop().time())

    def taken(self, message: _Stored, handle: int) -> bool:
        """Whether a later receive than that of ``handle`` holds the message (not one that postponed it itself)."""
        if message.receives in (handle, message.handed_back):
            return False
        return message.visible_at > asyncio.get_running_loop().time()

    async def wait(self) -> None:
        """Until something may have become visible."""
        now = asyncio.get_running_loop().time()
        times = [m.visible_at for m in self.messages if m.visible_at > now]
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._arrived.wait(), min(times) - now if times else 3600)


class _Delivery:
    """A received message, as :class:`fanferro.Message` and the consumer see it."""

    receipt_handle = dead_letter_source_arn = sender_id = aws_trace_header = deduplication_id = None
    sns = pointer = decode_error = None
    unfetched = unasked = False

    def __init__(self, engine: _Engine, stored: _Stored, handle: int) -> None:
        self._engine = engine
        self._stored = stored
        self._handle = handle
        self.sqs_message_id = stored.id
        self.receive_count = handle
        self.group_id = stored.group
        self.sequence_number = str(stored.sequence)
        self.wire = stored.wire.replace(attributes={**stored.document, **stored.wire.attributes})
        self.raw_body = stored.wire.body
        self.raw_attributes = stored.wire.attributes
        self.lease_status = "buffered"
        self._ended = False
        self.copy_refused = False
        self.remaining_visibility = engine.sqs.visibility
        self.visible_until = asyncio.get_running_loop().time() + engine.sqs.visibility
        self.shared = False
        self.sent_at = self.received_at = self.first_received_at = _EPOCH

    @property
    def settled(self) -> bool:
        return self.lease_status == "settled"

    def parts(self) -> tuple[None, None, dict[str, Any], dict[str, Any]]:
        attributes = self.wire.attributes
        return None, None, attributes, {k: v for k, v in attributes.items() if not k.startswith("fanferro.")}

    def mark_active(self) -> None:
        self.lease_status = "active"

    def mark_awaited(self, waiting_handlers: int | None = None) -> None:
        pass

    async def _settle(self, kind: str, *calls: Callable[[], None]) -> None:
        engine, sqs = self._engine, self._engine.sqs
        if self.lease_status not in ("buffered", "active"):
            if not self._ended:
                self._ended = True
                engine.counters[FAILURES[kind]] += 1
            raise LeaseError(f"the message is {self.lease_status}")
        self._ended = True
        deletes = len(calls) == 2 or calls[0] == self._delete
        self.lease_status = "settling"
        try:
            for call in calls:
                await engine.process.gate(engine.process.latency())
                deleted = not sqs.fifo and self._stored not in sqs.messages  # again: that changes nothing
                if call == self._delete and not deleted and not sqs.held(self._stored, self._handle):
                    raise LeaseError("the receipt handle has expired")
                call()
            if deletes:
                await engine.process.gate(engine.process.latency())
            engine.counters[f"messages_{kind}"] += 1
        except LeaseError:
            engine.counters[FAILURES[kind]] += 1
            raise
        finally:
            self.lease_status = "settled"
            engine.leases.pop(self, None)
            engine.freed.set()

    def _delete(self) -> None:
        if self._stored in self._engine.sqs.messages:
            self._engine.sqs.messages.remove(self._stored)
        self._engine.sqs.changed()

    def visible(self) -> bool:
        """Whether the message is visible by itself by now, and another may hold it."""
        return asyncio.get_running_loop().time() >= self.visible_until

    def _change(self, delay: float) -> Callable[[], None]:
        def change() -> None:
            sqs, now = self._engine.sqs, asyncio.get_running_loop().time()
            if (self.visible() and not sqs.fifo) or not sqs.held(self._stored, self._handle):
                raise LeaseError("the visibility of the message has run out")
            if sqs.taken(self._stored, self._handle):
                self._stored.held_until = self._stored.visible_at
            elif self._stored.receives == self._handle:
                self._stored.handed_back = self._handle
                self._stored.held_until = 0.0
            hidden = max(delay, sqs.visibility) if self.shared else delay
            self._stored.visible_at = now + math.ceil(hidden)
            sqs.changed()

        return change

    def _begin(self, kind: str, *calls: Callable[[], None]) -> asyncio.Future[None]:
        # Like the engine's: it has begun when it is made, and goes on when its awaiter is cancelled.
        loop = asyncio.get_running_loop()
        answer: asyncio.Future[None] = loop.create_future()

        async def settle() -> None:
            try:
                await self._settle(kind, *calls)
            except LeaseError as error:
                if not answer.done():
                    answer.set_exception(error)
                    answer.exception()  # retrieved: not everything waits for it
            else:
                if not answer.done():
                    answer.set_result(None)

        task = asyncio.Task(settle(), loop=loop, eager_start=True)
        self._engine.settling[task] = None
        task.add_done_callback(lambda task: self._engine.settling.pop(task, None))
        return answer

    def leave(self) -> None:
        self.lease_status = "settled"
        self._engine.leases.pop(self, None)
        self._engine.freed.set()

    def ack_in_background(self) -> None:
        self._begin("acked", self._delete)

    def ack(self) -> Awaitable[None]:
        return self._begin("acked", self._delete)

    def nack(self, delay: float) -> Awaitable[None]:
        return self._begin("retried", self._change(delay))

    def release(self) -> Awaitable[None]:
        return self._begin("released", self._change(0))

    def extend(self, timeout: float) -> Awaitable[None]:
        raise NotImplementedError

    def dead_letter(self, reason: str, details: Any = None, *, patient: bool = True) -> Awaitable[None]:
        def copy() -> None:
            self._engine.sqs.dead.append((self._stored.number, reason))
            self._engine.sqs.note(self._stored.number, f"dead-lettered: {reason}")

        return self._begin("dead_lettered", copy, self._delete)

    def requeue(self, attempt: int, delay: float | None = None, *, otherwise: float | None = None) -> Awaitable[None]:
        stored = self._stored
        first = {} if "fanferro.id" in self.wire.attributes else {"fanferro.sqs-id": stored.id}
        attributes = {**first, **stored.wire.attributes, "fanferro.attempt": attempt}
        if len(attributes) > MAX_ATTRIBUTES:
            self.copy_refused = True
            return self._begin("retried", self._change((delay if otherwise is None else otherwise) or 0))

        def copy() -> None:
            if self.visible() or self.shared:
                raise LeaseError("the visibility of the message has run out")
            if self._engine.sqs.taken(stored, self._handle):
                self._engine.sqs.needless.append(stored.number)
            copied = stored.wire.replace(attributes=attributes)
            self._engine.sqs.send(copied, stored.group, delay or 0, stored.document)

        return self._begin("requeued", copy, self._delete)


def _one_by_one_for(received: list[tuple[_Stored, int]], one: bool, now: float) -> float:
    """How long to receive one by one if a message that keeps coming back brought others of its group (poller.rs)."""
    groups = [stored.group for stored, _ in received]
    least, most = ONE_BY_ONE
    windows = [
        min(max(now - stored.first_receive, least), most)
        for n, (stored, count) in enumerate(received)
        if count > 2 and (one or groups[n] in groups[n + 1 :])
    ]
    return max(windows, default=0.0)


class _Engine:
    """Receives, extends leases and settles, as the Rust core does for a consumer."""

    def __init__(self, process: Process, config: dict[str, Any]) -> None:
        self.process = process
        self.sqs = process.fleet.sqs
        self.config = config
        self.leases: dict[_Delivery, None] = {}  # in order, so that a seed runs alike
        self.settling: dict[asyncio.Future[None], None] = {}
        self.freed = asyncio.Event()
        self.counters: collections.Counter[str] = collections.Counter()
        self._buffered: list[_Delivery] = []
        self._ready = asyncio.Event()
        self._receiving = True
        self._leave = False
        self._one_by_one_until = 0.0
        self._tasks: list[asyncio.Task[None]] = []

    def start(self) -> None:
        loop = asyncio.get_running_loop()
        self._tasks = [loop.create_task(self._poll()), loop.create_task(self._heartbeat())]

    async def _poll(self) -> None:
        while True:
            free = self.config["max_in_flight"] - len(self.leases)
            if free < 1:
                self.freed.clear()
                await self.freed.wait()
                continue
            await self.process.gate(self.process.latency())
            now = asyncio.get_running_loop().time()
            limit = 1 if now < self._one_by_one_until else self.config["batch_size"]
            received = self.sqs.receive(min(free, limit))
            if self.sqs.fifo and (window := _one_by_one_for(received, limit == 1, now)):
                self._one_by_one_until = max(self._one_by_one_until, now + window)
            for stored, handle in received:
                self.sqs.note(stored.number, f"{self.process.name} receives it ({handle})")
                delivery = _Delivery(self, stored, handle)
                self.leases[delivery] = None
                self.counters["messages_received"] += 1
                self._buffered.append(delivery)
            if received:
                self._ready.set()
            else:
                await self.sqs.wait()

    async def _heartbeat(self) -> None:
        visibility = self.sqs.visibility
        while True:
            await asyncio.sleep(visibility / 3)
            await self.process.gate()
            now = asyncio.get_running_loop().time()
            for lease in list(self.leases):
                if self.sqs.held(lease._stored, lease._handle):
                    lease.shared = lease.shared or (lease.visible() and not self.sqs.fifo)  # EngineInner::hidden_for
                    lease._stored.visible_at = max(now + visibility, lease._stored.visible_at)
                    lease.visible_until = now + visibility
                elif lease.lease_status in ("buffered", "active"):
                    lease.lease_status = "lost"
                    self.leases.pop(lease, None)
                    self.freed.set()

    async def next_batch(self, limit: int, _timeout: float) -> list[_Delivery]:
        if not self._buffered and self._receiving:
            self._ready.clear()
            await self._ready.wait()
        await self.process.gate()
        batch, self._buffered = self._buffered[:limit], self._buffered[limit:]
        return batch

    def stats(self) -> dict[str, Any]:
        metrics = {**self.counters, "in_flight": len(self.leases), "settling": len(self.settling)}
        return {
            "state": "running",
            "paused": False,
            "leases": len(self.leases),
            "available_permits": 0,
            "metrics": metrics,
        }

    def receive_health(self) -> dict[str, Any]:
        return {}

    def drain_buffered(self) -> list[_Delivery]:
        batch, self._buffered = self._buffered, []
        return batch

    def stop_receiving(self, _abort: bool = False) -> Awaitable[None]:
        self._receiving = False
        self._tasks[0].cancel()
        self._ready.set()
        future = asyncio.get_running_loop().create_future()
        future.set_result(None)
        return future

    def leave_unsettled(self) -> None:
        self._leave = True

    def begin_grace(self) -> None:
        pass

    def close(self, release_unsettled: bool) -> Awaitable[None]:
        return asyncio.get_running_loop().create_task(self._close(release_unsettled))

    async def _close(self, release_unsettled: bool) -> None:
        if release_unsettled and not self._leave:
            for lease in list(self.leases):
                if lease.lease_status in ("buffered", "active"):
                    lease.release()
        await asyncio.gather(*self.settling, return_exceptions=True)
        self._tasks[1].cancel()


@dataclasses.dataclass
class Told:
    """What a process told of its work when it ended (or when it was killed)."""

    name: str
    end: str
    events: collections.Counter[str]
    stats: fanferro.ConsumerStats
    health: fanferro.ConsumerHealth
    unmade: int
    """Handler calls that could not be made."""


class Process:
    """One process of the fleet."""

    def __init__(self, fleet: Fleet, name: str) -> None:
        self.fleet = fleet
        self.name = name
        self.dead = False
        self.suspended_until = 0.0
        self.engine: _Engine | None = None
        self.events: collections.Counter[str] = collections.Counter()
        self.unmade = 0
        client = memory_client()
        client.on("*", self._count)
        client._core_client = SimpleNamespace(consumer=self._engine)  # type: ignore[assignment]
        client._acquire_pump = client._release_pump = lambda: None  # type: ignore[method-assign]
        queue = client.queue("orders.fifo" if fleet.sqs.fifo else "orders")
        redrive = {"maxReceiveCount": fleet.sqs.max_receive_count, "deadLetterTargetArn": _ARN + "dead"}
        attributes = {"VisibilityTimeout": f"{fleet.sqs.visibility:g}", "RedrivePolicy": json.dumps(redrive)}
        queue._info = QueueInfo(queue.name, "sqs://orders", _ARN + queue.name, fleet.sqs.fifo, attributes)
        self.consumer = fleet.make_consumer(self, client, queue)

        async def dead_letter_queue(_info: QueueInfo) -> tuple[str, str]:
            return "dead", "sqs://dead"

        self.consumer._resolve_dead_letter_queue = dead_letter_queue  # type: ignore[method-assign]

    def _engine(self, config: dict[str, Any], _envelopes: object) -> _Engine:
        self.engine = _Engine(self, config)
        return self.engine

    def _count(self, event: fanferro.Event) -> None:
        self.events[event.kind] += 1
        self.unmade += event.message.startswith(("handler could not run", "retries exhausted after"))

    def tell(self, end: str) -> None:
        stats, health = self.consumer.stats(), self.consumer.health()
        self.fleet.told.append(Told(self.name, end, self.events.copy(), stats, health, self.unmade))

    def holds(self) -> list[int]:
        """The numbers of the messages it received and has not settled yet."""
        return [] if self.engine is None else [lease._stored.number for lease in self.engine.leases]

    async def gate(self, seconds: float = 0.0) -> None:
        """Every step of the process: takes ``seconds``, waits while it is suspended, and never ends once it is dead."""
        loop = asyncio.get_running_loop()
        if seconds:
            await asyncio.sleep(seconds)
        while not self.dead and self.suspended_until > loop.time():  # noqa: ASYNC110 - it may stall for longer meanwhile
            await asyncio.sleep(self.suspended_until - loop.time())
        if self.dead:
            if self.fleet.over:
                raise asyncio.CancelledError
            await self.fleet.never.wait()

    def latency(self) -> float:
        return self.fleet.random.uniform(0.005, 0.05)

    def store(self, store: IdempotencyStore) -> IdempotencyStore:
        """The shared store as this process reaches it."""
        process = self

        class Remote:
            async def claim(self, key: str, *, lock_ttl: float) -> Any:
                await process.gate(process.latency())
                claim = await store.claim(key, lock_ttl=lock_ttl)
                await process.gate()
                return claim

            async def complete(self, key: str, *, ttl: float) -> None:
                await process.gate(process.latency())
                await store.complete(key, ttl=ttl)
                await process.gate()

            async def release(self, key: str) -> None:
                await process.gate(process.latency())
                await store.release(key)
                await process.gate()

        return Remote()


class Fleet:
    """Processes that read one queue; ``make_consumer`` makes the consumer of each."""

    def __init__(
        self,
        sqs: Sqs,
        make_consumer: Callable[[Process, fanferro.Client, fanferro.Queue], fanferro.Consumer],
        rng: random.Random,
    ) -> None:
        self.sqs = sqs
        self.make_consumer = make_consumer
        self.random = rng
        self.over = False
        self.never = asyncio.Event()
        """What the tasks of dead processes wait for: it keeps them from the garbage collector."""
        self.processes: list[Process] = []
        self.told: list[Told] = []
        """The reports of each process, in the order they ended."""
        self._started = 0

    async def start(self) -> Process:
        self._started += 1
        process = Process(self, f"p{self._started}")
        self.processes.append(process)
        await process.consumer.start()
        return process

    def kill(self, process: Process) -> None:
        process.tell("killed")
        process.dead = True
        self.processes.remove(process)

    async def stop(self, process: Process) -> None:
        self.processes.remove(process)
        await process.consumer.stop()
        if not process.dead:
            process.tell("stopped")

    async def end(self) -> None:
        """Ends what is left, with no effect on the queue."""
        self.over = True
        for process in self.processes:
            process.tell("running")
            process.dead = True
        # Some begin others as they end: a cancelled stop finishes its cleaning up.
        for _ in range(10):
            if tasks := asyncio.all_tasks() - {asyncio.current_task()}:
                for task in tasks:
                    task.cancel()
                await asyncio.wait(tasks, timeout=1)
