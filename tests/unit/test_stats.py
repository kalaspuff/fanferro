"""Typed statistics, metrics and queue counts (python/fanferro/stats.py)."""

from __future__ import annotations

import asyncio
import dataclasses
import gc
import json
import pickle
from decimal import Decimal
from typing import Any, assert_type

import pytest

import fanferro
from fanferro import testing
from fanferro.stats import EngineState
from fanferro.testing import consume_until


async def test_queue_counts() -> None:
    client = testing.memory_client()
    queue = client.queue("counted")
    async with client:
        await queue.send({"n": 1})
        await queue.send({"n": 2}, delay=60)
        counts = await queue.approximate_count()
    assert_type(counts, fanferro.QueueCounts)
    assert counts == fanferro.QueueCounts(visible=1, in_flight=0, delayed=1)
    assert counts.total == 2
    assert counts.as_dict() == {"visible": 1, "in_flight": 0, "delayed": 1}
    with pytest.raises(dataclasses.FrozenInstanceError):
        counts.visible = 3  # type: ignore[misc]


async def test_consumer_stats_and_client_metrics() -> None:
    client = testing.memory_client()
    queue = client.queue("stats")
    consumer = client.consumer(queue, wait_time=1)
    handled: list[int] = []

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        handled.append(message.json()["n"])

    before = consumer.stats()
    assert before.engine.state == "created", "an engine that does not exist yet counts nothing"
    assert before.engine.messages_received == before.engine.pollers == 0
    async with client:
        await queue.send({"n": 1})
        await consume_until(consumer, lambda: consumer.stats().engine.messages_acked == 1)
        metrics = client.metrics()

    stats = consumer.stats()
    assert_type(stats, fanferro.ConsumerStats)
    assert_type(stats.engine, fanferro.EngineStats)
    assert_type(stats.engine.state, EngineState)
    assert_type(stats.engine.messages_acked, int)
    assert_type(stats.handler_seconds, float)
    assert (stats.name, stats.queue, stats.state) == (consumer.name, "stats", "stopped")
    assert (stats.processed, stats.failed, stats.active) == (1, 0, 0)
    assert stats.engine.state == "stopped"
    assert stats.engine.messages_received == stats.engine.messages_acked == 1
    assert stats.engine.receive_requests >= 1
    assert stats.engine.in_flight == stats.engine.leases == 0

    assert_type(metrics, fanferro.ClientMetrics)
    assert_type(metrics.client, fanferro.ClientCounters)
    assert metrics.client.messages_published == 1
    assert metrics.client.bytes_published > 0
    assert list(metrics.consumers) == [consumer.name]
    assert metrics.consumers[consumer.name].processed == 1

    plain = metrics.as_dict()
    assert plain["client"]["messages_published"] == 1
    assert plain["consumers"][consumer.name]["engine"]["messages_acked"] == 1
    json.dumps(plain)  # plain values only
    assert pickle.loads(pickle.dumps(metrics)) == metrics


def test_metrics_of_a_client_that_did_not_connect() -> None:
    metrics = testing.memory_client().metrics()
    assert metrics == fanferro.ClientMetrics(
        client=fanferro.ClientCounters(
            messages_published=0,
            publish_failures=0,
            bytes_published=0,
            publish_retries=0,
            payloads_offloaded=0,
            bytes_offloaded=0,
        ),
        consumers={},
    )


def test_message_attribute_types() -> None:
    message = testing.build_message({}, attributes={"tenant": "acme", "priority": 3, "price": Decimal("1.5")})
    assert_type(message.attribute("tenant"), str | int | float | Decimal | bytes | None)
    assert_type(message.attribute("tenant", "none"), str | int | float | Decimal | bytes)
    assert_type(message.attribute("tenant", 0.0), str | int | float | Decimal | bytes)
    assert message.attribute("priority") == 3
    assert message.attribute("price") == Decimal("1.5")
    assert message.attribute("missing") is None
    assert message.attribute("missing", "none") == "none"
    assert_type(message.dead_letter_info, fanferro.DeadLetterInfo | None)


def _health(**changes: Any) -> fanferro.ConsumerHealth:
    values: dict[str, Any] = {
        "name": "orders",
        "queue": "orders",
        "state": "running",
        "paused": False,
        "last_receive_at": None,
        "receive_gap": 0.0,
        "consecutive_receive_failures": 0,
        "last_error": None,
        "last_dispatch_at": None,
        "dispatch_gap": 0.1,
        "active": 0,
        "in_flight": 0,
    }
    return fanferro.ConsumerHealth(**{**values, **changes})


def test_consumer_health_verdicts() -> None:
    from datetime import UTC, datetime, timedelta

    assert _health().healthy()
    assert _health().ready()
    # Consumers that do not run take no work, but a restart would not help them.
    for state, text in {
        "created": "has not started",
        "starting": "is starting",
        "stopping": "is stopping",
        "stopped": "is stopped",
    }.items():
        assert _health(state=state, receive_gap=1e6, dispatch_gap=1e6).healthy()
        assert _health(state=state).not_ready() == (f"consumer orders {text}",)
        assert not _health(state=state).ready()
    # Paused: the receive gap does not count (the engine leaves it out anyway), the dispatch gap does.
    assert _health(paused=True, receive_gap=1e6).healthy()
    assert _health(paused=True).not_ready() == ("consumer orders is paused",)
    assert not _health(paused=True).ready()
    assert not _health(paused=True, dispatch_gap=31).healthy()

    failure = fanferro.ReceiveFailure(
        error_type="fanferro.errors.AccessDeniedError",
        category="access_denied",
        code="AccessDenied",
        message="sqs:ReceiveMessage failed (access_denied)",
        retryable=False,
        at=datetime(2026, 11, 1, 12, 0, tzinfo=UTC),
    )
    failing = _health(receive_gap=61, consecutive_receive_failures=4, last_error=failure)
    assert failing.problems() == (
        "consumer orders has received nothing from queue orders for 61 s: 4 receives failed"
        " (last: AccessDeniedError AccessDenied)",
    )
    assert failing.healthy(max_receive_gap=timedelta(minutes=2))
    assert not failing.healthy(max_receive_gap=60)
    assert _health(receive_gap=61).problems() == ("consumer orders has received nothing from queue orders for 61 s",)
    assert _health(dispatch_gap=31).problems() == (
        "consumer orders has not dispatched messages for 31 s; is the event loop blocked?",
    )
    assert _health(dispatch_gap=31).healthy(max_dispatch_gap=60)
    gave_up = _health(state="stopped", failed=True, consecutive_receive_failures=3, last_error=failure)
    assert gave_up.problems() == (
        "consumer orders is stopped after 3 failed receives (last: AccessDeniedError AccessDenied)",
    )
    assert gave_up.not_ready() == gave_up.problems()
    assert dataclasses.replace(gave_up, state="stopping").healthy(), "its handlers may still drain"
    assert not dataclasses.replace(gave_up, state="stopping").ready()
    # A first receive that fails shows in readiness at once, so that a rollout does not go on.
    denied = _health(consecutive_receive_failures=1, last_error=failure)
    assert denied.healthy()
    assert denied.not_ready() == (
        "consumer orders has not received from queue orders yet: 1 receives failed"
        " (last: AccessDeniedError AccessDenied)",
    )
    assert dataclasses.replace(denied, last_receive_at=failure.at).ready()
    with pytest.raises(ValueError, match="max_receive_gap"):
        _health().healthy(max_receive_gap=-1)

    as_dict = failing.as_dict()
    assert as_dict["last_error"]["at"] == "2026-11-01T12:00:00+00:00"
    assert json.loads(json.dumps(as_dict)) == as_dict


def test_a_consumer_that_backs_off_is_healthy_but_not_ready() -> None:
    from datetime import UTC, datetime, timedelta

    now = datetime.now(UTC)
    throttled = fanferro.ReceiveFailure(
        error_type="fanferro.errors.ThrottledError",
        category="throttling",
        code="RequestThrottled",
        message="slow down",
        retryable=True,
        at=now - timedelta(seconds=30),
    )
    health = _health(receive_gap=3600, consecutive_receive_failures=99, last_error=throttled)
    assert health.healthy()
    assert health.problems() == ()
    assert health.healthy(max_receive_gap=1), "the wait between failed receives may exceed a short limit"
    assert not health.ready()
    (reason,) = health.not_ready()
    assert reason.endswith("99 receives failed (last: ThrottledError RequestThrottled)")
    # Receives that fail no more, but do not succeed either, hang.
    hanging = dataclasses.replace(health, last_error=dataclasses.replace(throttled, at=now - timedelta(seconds=90)))
    assert not hanging.healthy()
    assert hanging.healthy(max_receive_gap=4000)
    assert dataclasses.replace(hanging, receive_gap=100).healthy(max_receive_gap=95)
    # An error from before the last success says nothing about the gap.
    assert not dataclasses.replace(health, consecutive_receive_failures=0).healthy()


def test_consumer_health_reports_sns_certificates_that_cannot_be_fetched() -> None:
    from datetime import UTC, datetime, timedelta

    failure = fanferro.ReceiveFailure(
        error_type="fanferro.errors.FanferroError",
        category="network",
        code=None,
        message="cannot fetch the signing certificate of an SNS message: operation timed out",
        retryable=True,
        at=datetime.now(UTC),
    )
    since = datetime.now(UTC) - timedelta(seconds=90)
    failing = _health(
        sns_certificate_failures=3, sns_certificate_failing_since=since, last_sns_certificate_error=failure
    )
    (problem,) = failing.not_ready()
    assert problem.startswith("consumer orders has not fetched the certificate of SNS signatures for 9")
    assert "(3 messages went back to the queue, last: FanferroError)" in problem
    assert "NAT gateway or an SNS interface VPC endpoint" in problem
    assert not failing.ready()
    assert failing.healthy(), "a restart does not open the network"
    refused = dataclasses.replace(failing, last_sns_certificate_error=dataclasses.replace(failure, retryable=False))
    assert refused.problems() == (problem,)
    assert failing.ready(max_receive_gap=120), "a run shorter than the receive gap limit is no problem"
    # After a signature is checked again, only the latest failure is kept.
    assert _health(last_sns_certificate_error=failure).healthy()
    assert json.loads(json.dumps(failing.as_dict()))["sns_certificate_failures"] == 3


def test_certificates_of_another_region_do_not_keep_a_consumer_from_being_ready() -> None:
    from datetime import UTC, datetime, timedelta

    since = datetime.now(UTC) - timedelta(hours=1)
    failing = _health(foreign_certificate_failures=8, foreign_certificate_failing_since=since)
    assert failing.ready(), "whoever may send can name a region that does not exist"
    assert failing.as_dict()["foreign_certificate_failures"] == 8


def test_payloads_that_cannot_be_fetched_do_not_keep_a_consumer_from_being_ready() -> None:
    from datetime import UTC, datetime, timedelta

    since = datetime.now(UTC) - timedelta(hours=1)
    failing = _health(payload_failures=8, payload_failing_since=since)
    assert failing.ready(), "whoever may send can name an object that S3 denies"
    assert failing.healthy()


def test_client_health_aggregates_consumers() -> None:
    empty = fanferro.ClientHealth(consumers={}, connected=True)
    assert empty.healthy()
    assert empty.ready()
    unconnected = fanferro.ClientHealth(consumers={}, connected=False)
    assert unconnected.healthy()
    assert not unconnected.ready()
    assert unconnected.not_ready() == ("the client is not connected: enter it with `async with client`",)
    health = fanferro.ClientHealth(
        consumers={"a": _health(name="a"), "b": _health(name="b", paused=True)}, connected=True
    )
    assert health.healthy()
    assert not health.ready()
    assert health.not_ready() == ("consumer b is paused",)
    consumers = {"a": _health(name="a", state="stopped", failed=True), "b": _health(name="b")}
    broken = fanferro.ClientHealth(consumers=consumers, connected=True)
    assert broken.problems() == ("consumer a failed to start",)
    assert not broken.healthy()
    assert json.loads(json.dumps(broken.as_dict()))["consumers"]["a"]["state"] == "stopped"


def test_snapshots_with_read_only_mappings_convert_to_dicts() -> None:
    # The consumers fields take any Mapping, but as_dict() (dataclasses.asdict) rebuilt mappings with
    # their own type: a MappingProxyType raised TypeError.
    from types import MappingProxyType

    health = fanferro.ClientHealth(consumers=MappingProxyType({"a": _health(name="a")}), connected=True)
    assert health.as_dict() == {"consumers": {"a": _health(name="a").as_dict()}, "relays": {}, "connected": True}
    metrics = testing.memory_client().metrics()
    metrics = dataclasses.replace(metrics, consumers=MappingProxyType({}))
    assert metrics.as_dict() == {"client": metrics.client.as_dict(), "consumers": {}}
    assert type(metrics.as_dict()["consumers"]) is dict


async def test_consumer_stats_count_retried_and_discarded_messages() -> None:
    client = testing.memory_client()
    queue = client.queue("stats-outcomes")
    retry = fanferro.RetryPolicy(max_attempts=3, backoff=fanferro.Backoff.constant(0))
    consumer = client.consumer(queue, wait_time=1, retry=retry)

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        action = message.json()["action"]
        if action == "retry" and message.attempt == 1:
            raise fanferro.Retry("later", delay=0)
        if action == "requeue" and message.attempt == 1:
            raise fanferro.Requeue("again", delay=0)
        if action == "fail" and message.attempt == 1:
            raise ConnectionError("downstream unavailable")
        if action == "discard":
            raise fanferro.Discard("not needed")
        if action == "drop":
            await message.discard()

    async with client:
        for action in ("retry", "requeue", "fail", "discard", "drop", "ok"):
            await queue.send({"action": action})
        await consume_until(consumer, lambda: consumer.stats().engine.messages_acked == 6)

    stats = consumer.stats()
    assert_type(stats.retried, int)
    assert (stats.retried, stats.discarded) == (3, 2)
    assert stats.failed == 3  # Retry and Requeue count as failed handler calls, Discard does not
    assert stats.as_dict()["retried"] == 3


async def test_dispatch_counts_retried_and_discarded_messages_too() -> None:
    client = testing.memory_client()
    consumer = client.consumer(client.queue("stats-dispatch"))

    @consumer.default
    async def handle(message: fanferro.Message[Any]) -> None:
        if message.json()["action"] == "retry":
            raise fanferro.Retry("later")
        raise fanferro.Discard("not needed")

    await testing.dispatch(consumer, testing.build_message({"action": "retry"}, type="x"))
    await testing.dispatch(consumer, testing.build_message({"action": "discard"}, type="x"))
    assert (consumer.stats().retried, consumer.stats().discarded) == (1, 1)


@pytest.mark.parametrize(("settlement", "counted"), [("retry", (1, 0)), ("requeue", (1, 0)), ("discard", (0, 1))])
async def test_messages_settled_after_their_handler_returned_are_counted(
    settlement: str, counted: tuple[int, int]
) -> None:
    client = testing.memory_client()
    queue = client.queue("later")
    held: list[fanferro.Message[Any]] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        held.append(message)

    async with client, client.consumer(queue, handle, wait_time=1, auto_ack=False) as consumer:
        await queue.send({"n": 1})
        await testing.wait_for(lambda: consumer.stats().processed == 1)
        assert (consumer.stats().retried, consumer.stats().discarded) == (0, 0)
        await (held[0].discard() if settlement == "discard" else getattr(held[0], settlement)(delay=60))
        assert (consumer.stats().retried, consumer.stats().discarded) == counted


async def test_a_discard_whose_wait_is_cancelled_is_counted_and_has_its_event() -> None:
    # The engine deletes the message all the same.
    client = testing.memory_client()
    queue = client.queue("cut-off")
    held: list[fanferro.Message[Any]] = []
    dropped: list[fanferro.Event] = []
    client.on(fanferro.EventKind.MESSAGE_DROPPED, dropped.append)

    async def handle(message: fanferro.Message[Any]) -> None:
        held.append(message)

    async with client, client.consumer(queue, handle, wait_time=1, auto_ack=False) as consumer:
        await queue.send({"n": 1})
        await testing.wait_for(lambda: consumer.stats().processed == 1)
        discard = held[0].discard("not ours")
        # Its own task, as when a loop that ends cancels every task: whoever awaits it is shielded from it.
        [task] = [task for task in asyncio.all_tasks() if task.get_name() == "fanferro-discard"]
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await discard
        await testing.wait_for(lambda: consumer.stats().discarded == 1)
        await testing.wait_for(lambda: consumer.stats().engine.messages_acked == 1)
        assert [event.fields["reason"] for event in dropped] == ["not ours"]


@pytest.mark.parametrize("settlement", ["retry", "requeue", "discard"])
async def test_a_settlement_whose_wait_is_cancelled_is_not_counted_when_sqs_refuses_it(settlement: str) -> None:
    client = testing.memory_client()
    queue = client.queue("cut-off-refused")
    held: list[fanferro.Message[Any]] = []
    logged: list[dict[str, Any]] = []
    dropped: list[fanferro.Event] = []
    client.on(fanferro.EventKind.MESSAGE_DROPPED, dropped.append)
    asyncio.get_running_loop().set_exception_handler(lambda _, context: logged.append(context))

    async def handle(message: fanferro.Message[Any]) -> None:
        held.append(message)

    assert client.broker is not None
    async with client, client.consumer(queue, handle, wait_time=1, auto_ack=False) as consumer:
        await queue.send({"n": 1})
        await testing.wait_for(lambda: consumer.stats().processed == 1)
        with client.broker.fail("sqs:*", code="AccessDenied", status=403):
            waits = held[0].discard() if settlement == "discard" else getattr(held[0], settlement)(delay=60)
            [task] = [task for task in asyncio.all_tasks() if task.get_name() == f"fanferro-{settlement}"]
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waits
            await consumer.stop()
        await asyncio.sleep(0)
        gc.collect()
        assert (consumer.stats().retried, consumer.stats().discarded) == (0, 0)
    assert (logged, dropped) == ([], [])


async def test_a_message_retried_by_its_handler_at_the_last_attempt_counts_as_failed() -> None:
    client = testing.memory_client()
    queue = client.queue("last-attempt")
    failed: list[fanferro.Event] = []
    client.on(fanferro.EventKind.MESSAGE_FAILED, failed.append)

    async def handle(message: fanferro.Message[Any]) -> None:
        await message.retry(delay=0)

    retry = fanferro.RetryPolicy(max_attempts=2)
    dead_letter = fanferro.DeadLetterPolicy(on_exhausted="discard")
    async with client, client.consumer(queue, handle, wait_time=1, retry=retry, dead_letter=dead_letter) as consumer:
        await queue.send({"n": 1})
        await testing.wait_for(lambda: consumer.stats().discarded == 1)
    assert (consumer.stats().retried, consumer.stats().failed, len(failed)) == (1, 1, 1)


async def test_a_message_retried_because_its_task_failed_is_counted(monkeypatch: pytest.MonkeyPatch) -> None:
    client = testing.memory_client()
    queue = client.queue("failed-task")

    async def handle(message: fanferro.Message[Any]) -> None:
        pass

    async def fails(message: object, slot: object, started: object) -> None:
        raise RuntimeError("a fault of the consumer itself")

    retry = fanferro.RetryPolicy(backoff=fanferro.Backoff.constant(60))
    async with client, client.consumer(queue, handle, wait_time=1, retry=retry) as consumer:
        monkeypatch.setattr(consumer, "_process_message", fails)
        await queue.send({"n": 1})
        await testing.wait_for(lambda: consumer.stats().engine.messages_retried == 1)
        await testing.wait_for(lambda: consumer.stats().retried == 1)
