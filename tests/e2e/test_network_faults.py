"""fanferro's AWS client over connections and answers that go wrong (``tests/fault_proxy.py``), against MiniStack.

The table: everything that stores a message, or its payload, with every fault, once. A call goes on to succeed
when something answered in AWS's place, broke the connection or said nothing, and whatever is reported as sent
was stored.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from typing import Any, get_args

import pytest

import fanferro
import fanferro.aws_lambda
import fanferro.consumer
from fanferro.testing import wait_for
from tests.conftest import emulator_client
from tests.fault_proxy import Fault, FaultProxy, Kind

pytestmark = pytest.mark.e2e

KINDS: tuple[Kind, ...] = get_args(Kind.__value__)
#: Refused by AWS for a reason of its own: nothing to try again, or not before the clock is right.
REFUSED = {"unknown-code-400", "skewed", "skewed-ahead"}
BATCHES = [kind for kind in KINDS if kind.startswith("batch-")]
TIMEOUTS = fanferro.Timeouts(connect=1, read=0.5)
RETRY = fanferro.AwsRetry(max_attempts=3, initial_backoff=0.01, max_backoff=0.05)


@pytest.fixture
def proxy(ministack_endpoint: str) -> Iterator[FaultProxy]:
    proxy = FaultProxy(ministack_endpoint)
    yield proxy
    proxy.close()


@pytest.fixture
async def direct(ministack_endpoint: str) -> AsyncIterator[fanferro.Client]:
    """A client that the faults do not reach."""
    async with emulator_client(ministack_endpoint, large_payloads=offload()) as client:
        yield client


def connect(proxy: FaultProxy, **options: Any) -> fanferro.Client:
    return emulator_client(proxy.url, **({"aws_retry": RETRY, "timeouts": TIMEOUTS} | options))


def offload(*, always: bool = False) -> fanferro.LargePayloads:
    return fanferro.LargePayloads(bucket="network-faults", create_bucket=True, always=always)


async def received(queue: fanferro.Queue, count: int) -> list[Any]:
    """The bodies of at least ``count`` messages of ``queue``."""
    bodies: list[Any] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        bodies.append(message.body["n"])

    consumer = queue._client.consumer(queue, handle, wait_time=1)
    await consumer.start()
    try:
        await wait_for(lambda: len(set(bodies)) >= count, timeout=20)
    finally:
        await consumer.stop()
    return bodies


@pytest.mark.parametrize("applied", [True, False], ids=["answer-lost", "call-lost"])
@pytest.mark.parametrize("operation", ["sqs:SendMessage", "sqs:SendMessageBatch", "s3:PutObject"])
async def test_what_is_reported_sent_was_stored(
    operation: str, applied: bool, ministack_endpoint: str, direct: fanferro.Client, name: Any
) -> None:
    kinds = [kind for kind in KINDS if kind not in REFUSED and (applied or kind not in BATCHES)]
    queue = direct.queue(name("q"))
    await direct.provision(queue)
    payloads = offload(always=True) if operation == "s3:PutObject" else None

    async def send(kind: Kind) -> None:
        # One client for each, as they run side by side: the fault of one is not to hit another's call.
        own = FaultProxy(ministack_endpoint)
        try:
            async with connect(own, large_payloads=payloads) as client:
                target = client.queue(queue.name)
                await client.provision(target)
                own.fail(operation, Fault(kind, applied=applied, delay=0.01 if kind != "slow" else 1), times=1)
                if operation == "sqs:SendMessageBatch":
                    result = await target.send_batch([{"n": kind}, {"n": f"{kind}-2"}])
                    assert all(each.transport_message_id for each in result.successful), kind
                else:
                    assert (await target.send({"n": kind})).transport_message_id, kind
                assert any(call.fault for call in own.calls), f"{kind} did not happen"
        finally:
            await asyncio.to_thread(own.close)

    async with asyncio.TaskGroup() as group:
        for kind in kinds:
            group.create_task(send(kind))
    expected = set(kinds) | ({f"{kind}-2" for kind in kinds} if operation == "sqs:SendMessageBatch" else set())
    assert set(await received(queue, len(expected))) == expected


async def test_the_copy_of_a_dead_letter_is_stored_before_the_original_is_deleted(
    proxy: FaultProxy, direct: fanferro.Client, name: Any
) -> None:
    """Something on the way answers the forward with a blank ``200``, for as long as the SDK tries."""
    dead_letter = fanferro.DeadLetterQueue(name("dlq"), max_receive_count=50)
    source = direct.queue(name("q"), dead_letter=dead_letter)
    await direct.provision(source)
    await source.send({"n": 1})

    async def refuse(message: fanferro.Message[Any]) -> None:
        raise fanferro.Reject("no")

    async with connect(proxy) as client:
        proxy.fail("sqs:SendMessage", Fault("empty", applied=False), times=RETRY.max_attempts)
        queue = client.queue(source.name, dead_letter=dead_letter)
        consumer = client.consumer(queue, refuse, wait_time=1, visibility_timeout=2)
        await consumer.start()
        await wait_for(lambda: consumer.stats().engine.messages_dead_lettered == 1, timeout=20)
        await consumer.stop()
    assert len(proxy.of("sqs:SendMessage")) == RETRY.max_attempts + 1
    assert len(await direct.queue(dead_letter.name).peek()) == 1


async def test_messages_whose_payload_is_still_fetched_at_a_stop_count_as_consumed(
    proxy: FaultProxy, name: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``messaging.client.consumed.messages`` agrees with ``messages_received`` once the consumer stopped."""
    consumed: list[int] = []
    async with connect(proxy, large_payloads=offload(), timeouts=fanferro.Timeouts(read=20)) as client:
        monkeypatch.setattr(client._telemetry, "record_consumed", lambda _, count: consumed.append(count))
        queue = client.queue(name("q"))
        proxy.fail("s3:GetObject", Fault("hang"))

        async def handle(message: fanferro.Message[Any]) -> None:
            pass

        shutdown = fanferro.ShutdownPolicy(drain_timeout=0)
        consumer = client.consumer(queue, handle, wait_time=1, shutdown=shutdown)
        await consumer.start()
        await queue.send({"text": "small"})
        await wait_for(lambda: consumer.stats().processed == 1, timeout=10)
        await queue.send({"text": "x" * 300_000})
        await wait_for(lambda: bool(proxy.of("s3:GetObject")), timeout=10)
        await consumer.stop()
        assert consumer.stats().engine.messages_received == sum(consumed) == 2


@pytest.mark.parametrize("kind", ["empty", "html-200", "bad-json", "html-502", "html-429", "html-404", "html-403"])
async def test_errors_name_what_answered_instead_of_aws(kind: Kind, proxy: FaultProxy, name: Any) -> None:
    async with connect(proxy, aws_retry=dataclasses.replace(RETRY, max_attempts=1)) as client:
        topic = client.topic(name("t"))
        await topic.resolve()
        proxy.fail("sns:Publish", Fault(kind, applied=False))
        with pytest.raises(fanferro.AwsError) as caught:
            await topic.publish({"n": 1})
    assert caught.value.retryable
    status = kind[5:] if kind.startswith("html-") else "200"
    assert f"HTTP {status}" in str(caught.value)
    assert "AWS's" in str(caught.value)


async def test_a_consumer_says_that_its_network_is_gone_and_goes_on_when_it_is_back(
    proxy: FaultProxy, direct: fanferro.Client, name: Any
) -> None:
    """Every packet is lost: no connection breaks, and nothing answers any more."""
    queue = direct.queue(name("q"))
    await direct.provision(queue)
    handled = asyncio.Event()

    async def handle(message: fanferro.Message[Any]) -> None:
        handled.set()

    # Defaults, but for shorter long polls: they are given up 15 s after their wait time.
    async with emulator_client(proxy.url) as client:
        consumer = client.consumer(client.queue(queue.name), handle, wait_time=1)
        await consumer.start()
        await wait_for(lambda: bool(proxy.of("sqs:ReceiveMessage")), timeout=10)
        with proxy.outage("blackhole"):
            await wait_for(lambda: consumer.health().last_error is not None, timeout=25)
            health = consumer.health()
            assert health.last_error is not None
            assert health.last_error.category == "timeout"
            assert health.healthy()
        await queue.send({"n": 1})
        await asyncio.wait_for(handled.wait(), 30)
        assert consumer.health().ready()
        await consumer.stop()


async def test_a_proxy_that_says_404_does_not_end_a_consumer(
    proxy: FaultProxy, direct: fanferro.Client, name: Any
) -> None:
    """Nor does it take the queue for missing, or the consumer for one without permissions."""
    queue = direct.queue(name("q"))
    await direct.provision(queue)
    handled = asyncio.Event()

    async def handle(message: fanferro.Message[Any]) -> None:
        handled.set()

    async with connect(proxy) as client:
        consumer = client.consumer(client.queue(queue.name), handle, wait_time=1, max_receive_failures=3)
        await consumer.start()
        for kind in ("html-404", "html-403", "html-400"):
            failed = consumer.stats().engine.receive_errors
            proxy.fail("sqs:ReceiveMessage", Fault(kind, applied=False))
            await wait_for(lambda failed=failed: consumer.stats().engine.receive_errors >= failed + 2, timeout=20)  # type: ignore[misc]
        health = consumer.health()
        assert health.last_error is not None
        assert health.last_error.retryable
        assert (health.state, health.healthy()) == ("running", True)
        proxy.heal()
        await queue.send({"n": 1})
        await asyncio.wait_for(handled.wait(), 30)
        await consumer.stop()


@pytest.mark.parametrize("ahead", [600, -600], ids=["clock-behind", "clock-ahead"])
async def test_a_clock_that_jumps_loses_nothing(
    ahead: float, proxy: FaultProxy, direct: fanferro.Client, name: Any
) -> None:
    """AWS's time is ten minutes away from this host's from one moment to the next (as after a sleep)."""
    queue = direct.queue(name("q"))
    await direct.provision(queue)
    await queue.send({"n": 1})
    attempts: list[int] = []
    jumped = asyncio.Event()

    async def handle(message: fanferro.Message[Any]) -> None:
        attempts.append(message.attempt)
        await jumped.wait()
        if message.attempt == 1:
            raise ValueError("retry me")

    proxy.clock = 0
    async with connect(proxy, aws_retry=dataclasses.replace(RETRY, max_attempts=1)) as client:
        retry = fanferro.RetryPolicy(backoff=fanferro.Backoff.constant(1))
        consumer = client.consumer(client.queue(queue.name), handle, wait_time=1, visibility_timeout=60, retry=retry)
        await consumer.start()
        await wait_for(lambda: attempts == [1], timeout=10)
        proxy.clock = ahead
        jumped.set()
        # Its retry is the first call that AWS refuses, long before its visibility runs out.
        await wait_for(lambda: attempts == [1, 2], timeout=15)
        await consumer.stop()
        assert consumer.stats().engine.retry_failures == 0
        proxy.clock = -ahead
        with pytest.raises(fanferro.AwsError, match="Signature") as caught:
            await client.queue(queue.name).send({"n": 2})
        assert caught.value.retryable
        await client.queue(queue.name).send({"n": 2})


async def test_no_call_fails_when_the_clock_is_set(proxy: FaultProxy, direct: fanferro.Client, name: Any) -> None:
    """Neither when it goes wrong, nor when it is put right again."""
    queue = direct.queue(name("q"))
    await direct.provision(queue)
    proxy.clock = 0
    async with connect(proxy) as client:
        for clock in (600, 0, -600, 0):
            proxy.clock = clock
            await client.queue(queue.name).send({"clock": clock})


# MiniStack looks at the URL too, by the right clock: it must not have expired by then.
@pytest.mark.parametrize(("ahead", "ttl"), [(7200, 3600), (-7200, 10800)], ids=["clock-behind", "clock-ahead"])
async def test_a_payload_url_holds_although_the_clock_is_wrong(
    ahead: float, ttl: float, proxy: FaultProxy, direct: fanferro.Client, name: Any
) -> None:
    """S3 would not take it yet, or no more: it judges by its own clock."""
    queue = direct.queue(name("q"))
    await direct.provision(queue)
    payloads = fanferro.LargePayloads(
        bucket="network-faults", create_bucket=True, always=True, reference="url", presign_ttl=ttl
    )
    fetch = fanferro.PayloadFetch(allowed_url_hosts=["127.0.0.1"])
    proxy.clock = ahead
    async with connect(proxy, large_payloads=payloads, payload_fetch=fetch) as client:
        await client.queue(queue.name).send({"n": 1})
        assert await received(client.queue(queue.name), 1) == [1]
    assert all(call.applied for call in proxy.of("s3:GetObject"))


async def test_stopping_in_an_outage_waits_once_for_everything(
    proxy: FaultProxy, direct: fanferro.Client, name: Any
) -> None:
    """SQS falls silent while messages are handled, were received ahead, or wait for their batch to fill: the stop gives
    their acks, retries and releases the same 10 seconds, whatever it waits for first."""
    queues = {kind: direct.queue(name(kind)) for kind in ("ahead", "batch", "failing")}
    for kind, queue in queues.items():
        await direct.provision(queue)
        for n in range({"ahead": 4, "batch": 3, "failing": 2}[kind]):
            await queue.send({"n": n})
    began: list[str] = []
    finish = asyncio.Event()

    async def handle(message: fanferro.Message[Any]) -> None:
        began.append("ahead")
        await finish.wait()

    async def fail(message: fanferro.Message[Any]) -> None:
        began.append("failing")
        await finish.wait()
        if message.body["n"]:
            raise ValueError("retry me")

    batches = fanferro.Router()

    @batches.route(batch=fanferro.Batch(max_size=2, max_wait=60), when=lambda message: True)
    async def handle_batch(messages: list[fanferro.Message[Any]]) -> None:
        began.append("batch")
        await finish.wait()

    async def stop(consumer: fanferro.Consumer) -> float:
        started = time.monotonic()
        await consumer.stop()
        return time.monotonic() - started

    async with connect(proxy, timeouts=fanferro.Timeouts()) as client:
        ahead, batch, failing = (client.queue(queue.name) for queue in queues.values())
        consumers = [
            client.consumer(ahead, handle, wait_time=1, concurrency=1, prefetch=3),
            client.consumer(batch, batches, wait_time=1),
            client.consumer(failing, fail, wait_time=1),
        ]
        for consumer in consumers:
            await consumer.start()
        await wait_for(lambda: sorted(began) == ["ahead", "batch", "failing", "failing"], timeout=20)
        await wait_for(lambda: [c.stats().engine.in_flight for c in consumers] == [4, 3, 2], timeout=20)
        with proxy.outage("blackhole"):
            stops = [asyncio.ensure_future(stop(consumer)) for consumer in consumers]
            await asyncio.sleep(0.2)
            finish.set()
            took = dict(zip(queues, await asyncio.gather(*stops), strict=True))
            assert max(took.values()) < 15, took


@pytest.mark.parametrize(
    "timeouts",
    [TIMEOUTS, fanferro.Timeouts(connect=1, read=None, attempt=1.2)],
    ids=["read-timeout", "attempt-timeout"],
)
async def test_idle_connections_that_died_cost_one_timeout(
    timeouts: fanferro.Timeouts, proxy: FaultProxy, direct: fanferro.Client, name: Any
) -> None:
    """The network was away for a moment in which nobody called, and forgot the connections: a NAT gateway that failed
    over, a service that moved."""
    queue = direct.queue(name("q"))
    await direct.provision(queue)
    async with connect(proxy, timeouts=timeouts) as client:
        sending = client.queue(queue.name)
        await asyncio.gather(*[sending.send({"n": n}) for n in range(20)])
        assert proxy.connections >= 5
        with proxy.outage("blackhole"):
            await asyncio.sleep(0.1)
        arrived = len(proxy.calls)
        await sending.send({"n": 20})
        # The first attempt went to a dead connection, which the proxy doesn't list.
        assert len(proxy.calls) == arrived + 1
        # The others are given up with it.
        await wait_for(lambda: not proxy.silenced(), timeout=10)


async def test_a_payload_fetched_by_url_survives_a_fault(
    ministack_endpoint: str, direct: fanferro.Client, name: Any
) -> None:
    """Its message is handled at the first attempt, whatever broke the first download."""
    kinds: list[Kind] = ["reset", "cut-off", "freeze", "hang", "status-503"]
    payloads = fanferro.LargePayloads(bucket="network-faults", create_bucket=True, always=True, reference="url")
    fetch = fanferro.PayloadFetch(allowed_url_hosts=["127.0.0.1"])

    async def fetch_through(kind: Kind) -> None:
        queue = direct.queue(name(kind))
        await direct.provision(queue)
        own = FaultProxy(ministack_endpoint)
        attempts: list[int] = []

        async def handle(message: fanferro.Message[Any]) -> None:
            assert message.body == {"n": kind}
            attempts.append(message.attempt)

        try:
            async with connect(own, large_payloads=payloads, payload_fetch=fetch) as client:
                await client.queue(queue.name).send({"n": kind})
                own.fail("s3:GetObject", Fault(kind), times=1)
                consumer = client.consumer(queue.name, handle, wait_time=1)
                await consumer.start()
                await wait_for(lambda: bool(attempts), timeout=30)  # 10 s of silence at most, and then the next attempt
                await consumer.stop()
            assert (attempts, len(own.of("s3:GetObject"))) == ([1], 2), kind
        finally:
            await asyncio.to_thread(own.close)

    async with asyncio.TaskGroup() as group:
        for kind in kinds:
            group.create_task(fetch_through(kind))


@pytest.mark.parametrize("suffix", ["", ".fifo"])
async def test_messages_whose_silent_source_is_not_asked_pay_no_attempt(
    proxy: FaultProxy, name: Any, monkeypatch: pytest.MonkeyPatch, suffix: str
) -> None:
    """A silent S3 holds up no message that needs nothing of it, and those that do outlast it with one attempt."""
    monkeypatch.setattr(fanferro.consumer, "_UNASKED_DELAY", 1)
    monkeypatch.setattr(fanferro.consumer, "_UNFETCHED_BACKOFF", fanferro.Backoff.constant(1))
    dead = fanferro.DeadLetterQueue(name("dlq") + suffix, max_receive_count=50)
    retry = fanferro.AwsRetry(max_attempts=1)
    settings: dict[str, Any] = {
        "large_payloads": offload(),
        "aws_retry": retry,
        # What fails sooner is no silence.
        "timeouts": fanferro.Timeouts(connect=1, read=5.5),
    }
    async with connect(proxy, **settings) as client:
        queue = client.queue(name("silent") + suffix, dead_letter=dead)
        for n in range(3):
            await queue.send({"n": n, "text": "x" * 300_000}, group_id=f"{n}" if suffix else None)
        proxy.fail("s3:GetObject", Fault("hang"))
        handled: list[tuple[int, int]] = []

        async def handle(message: fanferro.Message[Any]) -> None:
            handled.append((message.body["n"], message.attempt))

        # The first three have used up one of their two attempts, the others none.
        consumer = client.consumer(queue, handle, retry=fanferro.RetryPolicy(max_attempts=2))
        async with consumer:
            await wait_for(lambda: consumer.health().payload_failures >= 3, timeout=20)
            for n in range(3, 13):
                await queue.send({"n": n, "text": "x" * 300_000}, group_id=f"{n}" if suffix else None)
            await queue.send({"n": 100}, group_id="100" if suffix else None)
            asked = len(proxy.of("s3:GetObject"))
            await wait_for(lambda: handled == [(100, 1)], timeout=5)
            await wait_for(lambda: consumer.health().payload_failures >= 25, timeout=10)
            assert len(proxy.of("s3:GetObject")) == asked, "S3 is left alone"
            proxy.heal()
            await wait_for(lambda: len(handled) == 14, timeout=30)
        late = dict(handled)
        assert [late[n] for n in range(3, 13)] == [1] * 10
        assert consumer.stats().engine.messages_dead_lettered == 0


class _Invocation:
    """Lambda's context object: an invocation that has ``seconds`` left."""

    def __init__(self, seconds: float) -> None:
        self.ends = time.monotonic() + seconds

    def get_remaining_time_in_millis(self) -> int:
        return int((self.ends - time.monotonic()) * 1000)


async def _event(queue: fanferro.Queue, count: int) -> dict[str, Any]:
    event: dict[str, Any] = {"Records": []}
    while len(event["Records"]) < count:
        event["Records"].extend((await fanferro.testing.receive_sqs_event(queue, wait_time=1))["Records"])
    return event


@pytest.mark.parametrize("kind", ["standard", "fifo", "batch"])
async def test_an_invocation_handles_what_needs_nothing_of_a_silent_s3(kind: str, proxy: FaultProxy, name: Any) -> None:
    # It waited for every payload first, for some 50 seconds: Lambda cut it off, and all records came back.
    suffix = ".fifo" if kind == "fifo" else ""
    handled: list[str] = []
    router = fanferro.Router()

    async def handle(message: fanferro.Message[Any]) -> None:
        handled.append(message.body["n"])

    async def handle_batch(messages: list[fanferro.Message[Any]]) -> None:
        handled.extend(sorted(message.body["n"] for message in messages))

    if kind == "batch":
        # Not waited for: it gets what it has after half of the time.
        router.route(batch=fanferro.Batch(max_wait=60))(handle_batch)
    else:
        router.default(handle)
    async with emulator_client(proxy.url, large_payloads=offload()) as client:
        queue = client.queue(name("fn") + suffix)
        for n in ("a1", "a2", "a3", "a4", "b1"):
            body = {"n": n, "text": "x" * (300_000 if n == "a3" else 1)}
            await queue.send(body, group_id=n[0] if suffix else None)
        event = await _event(queue, 5)
        # The body of the one in S3 is a pointer.
        ids = {json.loads(record["body"]).get("n", "a3"): record["messageId"] for record in event["Records"]}
        handler = fanferro.aws_lambda.sqs_handler(client, router, queue=queue)
        retried: list[fanferro.Event] = []
        client.on("message.retry_scheduled", retried.append)
        proxy.fail("s3:GetObject", Fault("hang"))
        invocation = _Invocation(5)
        response = await handler.handle(event, invocation)
        assert invocation.get_remaining_time_in_millis() > 0
        # On a FIFO queue, what is behind it in its group comes back with it.
        back = ["a3", "a4"] if suffix else ["a3"]
        assert sorted(handled) == [n for n in ("a1", "a2", "a3", "a4", "b1") if n not in back]
        assert {item["itemIdentifier"] for item in response["batchItemFailures"]} == {ids[n] for n in back}
        assert [event.fields["delay_seconds"] for event in retried] == [10], "as one that cannot be fetched"


async def test_a_payload_that_comes_late_does_not_overtake_its_group(proxy: FaultProxy, name: Any) -> None:
    handled: list[int] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        handled.append(message.body["n"])
        if message.body["n"] == 0:
            raise RuntimeError("no")

    async with emulator_client(proxy.url, large_payloads=offload()) as client:
        queue = client.queue(name("fn") + ".fifo")
        for n in range(3):
            await queue.send({"n": n, "text": "x" * (300_000 if n == 1 else 1)}, group_id="g")
        event = await _event(queue, 3)
        proxy.fail("s3:GetObject", Fault("slow", delay=0.5))
        response = await fanferro.aws_lambda.sqs_handler(client, handle, queue=queue).handle(event, _Invocation(10))
        assert handled == [0]
        assert len(response["batchItemFailures"]) == 3


async def test_an_invocation_reports_in_time_when_sqs_takes_no_retry(proxy: FaultProxy, name: Any) -> None:
    async def handle(message: fanferro.Message[Any]) -> None:
        if message.body["n"] == 0:
            raise RuntimeError("no")

    async with emulator_client(proxy.url) as client:
        queue = client.queue(name("fn"))
        for n in range(3):
            await queue.send({"n": n})
        event = await _event(queue, 3)
        proxy.fail("sqs:ChangeMessageVisibilityBatch", Fault("hang"))
        invocation = _Invocation(3)
        response = await fanferro.aws_lambda.sqs_handler(client, handle, queue=queue).handle(event, invocation)
        assert invocation.get_remaining_time_in_millis() > 0
        assert len(response["batchItemFailures"]) == 1
        assert proxy.of("sqs:ChangeMessageVisibilityBatch")


async def test_what_was_cut_off_while_sqs_is_slow_changes_nothing_for_the_next_invocation(
    proxy: FaultProxy, name: Any
) -> None:
    # The settlements of its groups ended after it, and counted for the next one: from then on every record that
    # the function handled was listed as failed.
    async def handle(message: fanferro.Message[Any]) -> None:
        if message.body["n"] < 3:
            await asyncio.sleep(60)

    async with emulator_client(proxy.url) as client:
        queue = client.queue(name("fn") + ".fifo")
        for n in range(4):
            await queue.send({"n": n}, group_id=f"g{n}")
        records = (await _event(queue, 4))["Records"]
        last = next(record for record in records if json.loads(record["body"])["n"] == 3)
        handler = fanferro.aws_lambda.sqs_handler(client, handle, queue=queue)
        slow = Fault("slow", delay=1)
        proxy.fail("sqs:ChangeMessageVisibilityBatch", slow)
        cut_off = {"Records": [record for record in records if record is not last]}
        response = await handler.handle(cut_off, _Invocation(1.3))
        assert len(response["batchItemFailures"]) == 3
        await asyncio.sleep(1.5)  # Lambda may thaw the environment at any time
        assert await handler.handle({"Records": [last]}, _Invocation(10)) == {"batchItemFailures": []}


@pytest.mark.parametrize("ends", ["in time", "during the next one"])
async def test_an_invocation_does_not_wait_for_the_retries_of_the_one_before_it(
    proxy: FaultProxy, name: Any, ends: str
) -> None:
    async def handle(message: fanferro.Message[Any]) -> None:
        if message.body["n"] == 0:
            if ends != "in time":
                try:
                    await asyncio.sleep(60)
                finally:
                    await asyncio.sleep(1)
            raise RuntimeError("no")
        await asyncio.sleep(1.5)

    async with emulator_client(proxy.url) as client:
        queue = client.queue(name("fn"))
        for n in range(2):
            await queue.send({"n": n})
        records = sorted((await _event(queue, 2))["Records"], key=lambda record: json.loads(record["body"])["n"])
        handler = fanferro.aws_lambda.sqs_handler(client, handle, queue=queue)
        proxy.fail("sqs:ChangeMessageVisibilityBatch", Fault("hang"))
        assert len((await handler.handle({"Records": records[:1]}, _Invocation(1.5)))["batchItemFailures"]) == 1
        async with asyncio.timeout(3.5):  # it took as long as SQS was silent, up to its own time limit
            assert await handler.handle({"Records": records[1:]}, _Invocation(10)) == {"batchItemFailures": []}


@pytest.mark.parametrize("ends", ["late", "never"])
async def test_a_batch_handler_slow_to_end_does_not_hold_the_invocation(
    proxy: FaultProxy, name: Any, ends: str
) -> None:
    # The invocation waited for its messages to go back, and SQS did not answer: it ran into its own time limit, and
    # what it had handled came again.
    router = fanferro.Router()

    @router.route(batch=fanferro.Batch(max_wait=0), when=lambda message: message.json()["n"] == 0)
    async def slow(messages: list[fanferro.Message[Any]]) -> None:
        try:
            await asyncio.sleep(60)
        finally:
            await asyncio.sleep(1 if ends == "late" else 60)

    @router.default
    async def quick(message: fanferro.Message[Any]) -> None:
        pass

    async with emulator_client(proxy.url) as client:
        queue = client.queue(name("fn"))
        for n in range(2):
            await queue.send({"n": n})
        event = await _event(queue, 2)
        proxy.fail("sqs:ChangeMessageVisibilityBatch", Fault("hang"))
        invocation = _Invocation(2.5)
        response = await fanferro.aws_lambda.sqs_handler(client, router, queue=queue).handle(event, invocation)
        assert invocation.get_remaining_time_in_millis() > 0
        assert len(response["batchItemFailures"]) == 1


async def test_the_batches_of_a_group_do_not_each_wait_for_a_silent_s3(proxy: FaultProxy, name: Any) -> None:
    # One message of a group is in a batch, and each batch waited again: the last ones were cut off.
    handled: list[int] = []
    router = fanferro.Router()

    @router.route(batch=fanferro.Batch(max_wait=60))
    async def handle(messages: list[fanferro.Message[Any]]) -> None:
        await asyncio.sleep(0.1)
        handled.extend(message.body["n"] for message in messages)

    async with emulator_client(proxy.url, large_payloads=offload()) as client:
        queue = client.queue(name("fn") + ".fifo")
        await queue.send({"n": 100, "text": "x" * 300_000}, group_id="silent")
        for n in range(8):
            await queue.send({"n": n}, group_id="g")
        event = await _event(queue, 9)
        proxy.fail("s3:GetObject", Fault("hang"))
        response = await fanferro.aws_lambda.sqs_handler(client, router, queue=queue).handle(event, _Invocation(5))
        assert handled == list(range(8))
        assert len(response["batchItemFailures"]) == 1


@pytest.mark.parametrize("how", ["redrive", "delete", "dry run"])
@pytest.mark.parametrize("kind", ["reset", "html-502"])
async def test_a_run_that_lost_the_answer_to_a_receive_does_not_say_that_it_saw_all(
    how: str, kind: Kind, proxy: FaultProxy, direct: fanferro.Client, name: Any
) -> None:
    """SQS hid ten messages for it. The SDK received again, and the run said that all was done, without them."""
    to = direct.queue(name("to"))
    dead = direct.queue(name("dead"))
    await direct.provision(to, dead)
    await dead.send_batch([{"n": n} for n in range(20)], type="a")
    async with connect(proxy) as client:
        queue = client.queue(dead.name)
        runs: dict[str, Callable[[], Awaitable[Any]]] = {
            "redrive": lambda: queue.redrive(to.name, wait_time=0),
            "delete": lambda: queue.delete_messages(types=["a"], wait_time=0),
            "dry run": lambda: queue.delete_messages(types=["a"], wait_time=0, dry_run=True),
        }
        proxy.fail("sqs:ReceiveMessage", Fault(kind), times=1)
        result = await runs[how]()
        proxy.heal()
        assert (result.moved if how == "redrive" else result.matched["a"]) == 10
        assert result.unreached is None
        assert not result.ok
