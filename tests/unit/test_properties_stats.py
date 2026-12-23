"""Property-based tests of the stats snapshots: plain dictionaries, pickling and health verdicts.

Snapshots are built from generated values (as the consumer and the Rust core build them) and taken
from memory clients and consumers before, while and after they run: ``as_dict()`` is JSON data
(strict JSON: no NaN), snapshots pickle and copy to equal ones, and the health verdicts agree with
each other.
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import datetime
import json
import pickle
import types
from collections.abc import Mapping
from typing import Any

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

import fanferro
from fanferro.stats import EngineStats
from fanferro.testing import consume_until, memory_client
from tests.helpers import examples

_COUNTS = st.integers(min_value=0, max_value=2**64 - 1)
_GAPS = st.floats(min_value=0, max_value=1e9, allow_nan=False)
_TIMES = st.datetimes(timezones=st.just(datetime.UTC)) | st.none()
_NAMES = st.text(max_size=8)
_ENGINE_FIELDS = [field.name for field in dataclasses.fields(EngineStats)]
_COUNTERS = [name for name in _ENGINE_FIELDS if name not in ("state", "paused", "leases", "available_permits")]

engine_stats = st.builds(
    EngineStats._from_core,
    st.none()
    | st.fixed_dictionaries(
        {
            "state": st.sampled_from(["created", "running", "stopping", "stopped"]),
            "paused": st.booleans(),
            "leases": _COUNTS,
            "available_permits": _COUNTS,
            # Counters the core does not report (yet, or any more) count 0.
            "metrics": st.dictionaries(st.sampled_from([*_COUNTERS, "retired_counter"]), _COUNTS),
        }
    ),
)

consumer_stats = st.builds(
    fanferro.ConsumerStats,
    name=_NAMES,
    queue=_NAMES,
    state=st.sampled_from(["created", "starting", "running", "stopping", "stopped"]),
    active=_COUNTS,
    processed=_COUNTS,
    failed=_COUNTS,
    retried=_COUNTS,
    discarded=_COUNTS,
    duplicates=_COUNTS,
    unroutable=_COUNTS,
    decode_failures=_COUNTS,
    handler_seconds=_GAPS,
    engine=engine_stats,
)


def _mappings[V](values: st.SearchStrategy[V]) -> st.SearchStrategy[Mapping[str, V]]:
    """Dictionaries, and the read-only views that a ``Mapping`` field also takes."""
    return st.dictionaries(_NAMES, values, max_size=3).flatmap(
        lambda items: st.sampled_from([items, types.MappingProxyType(items)])
    )


client_metrics = st.builds(
    fanferro.ClientMetrics,
    client=st.builds(
        fanferro.ClientCounters,
        messages_published=_COUNTS,
        publish_failures=_COUNTS,
        bytes_published=_COUNTS,
        publish_retries=_COUNTS,
        payloads_offloaded=_COUNTS,
        bytes_offloaded=_COUNTS,
    ),
    consumers=_mappings(consumer_stats),
)

receive_failures = st.builds(
    fanferro.ReceiveFailure,
    error_type=st.sampled_from(["fanferro.errors.AccessDeniedError", "builtins.OSError"]),
    category=st.sampled_from(["access_denied", "not_found", "throttling", "unknown"]),
    code=st.none() | st.text(max_size=12),
    message=st.text(max_size=20),
    retryable=st.booleans(),
    at=st.datetimes(timezones=st.just(datetime.UTC)),
)

consumer_health = st.builds(
    fanferro.ConsumerHealth,
    name=_NAMES,
    queue=_NAMES,
    state=st.sampled_from(["created", "starting", "running", "stopping", "stopped"]),
    paused=st.booleans(),
    last_receive_at=_TIMES,
    receive_gap=_GAPS,
    consecutive_receive_failures=st.integers(min_value=0, max_value=100),
    last_error=st.none() | receive_failures,
    last_dispatch_at=_TIMES,
    dispatch_gap=st.none() | _GAPS,
    active=st.integers(min_value=0, max_value=1000),
    in_flight=st.integers(min_value=0, max_value=1000),
    failed=st.booleans(),
)

client_health = st.builds(fanferro.ClientHealth, consumers=_mappings(consumer_health), connected=st.booleans())

_SNAPSHOTS = st.one_of(engine_stats, consumer_stats, client_metrics, receive_failures, consumer_health, client_health)


def _check_plain(snapshot: Any) -> dict[str, Any]:
    plain = snapshot.as_dict()
    assert type(plain) is dict
    text = json.dumps(plain, allow_nan=False)
    assert json.loads(text) == plain, "as_dict() holds JSON data only"
    return plain


@settings(max_examples=examples(200), deadline=None)
@given(_SNAPSHOTS)
def test_snapshots_convert_to_json_data_and_pickle(snapshot: Any) -> None:
    plain = _check_plain(snapshot)
    assert set(plain) == {field.name for field in dataclasses.fields(snapshot)}
    repr(snapshot)
    if "mappingproxy" not in repr(snapshot):  # which do not pickle or copy
        assert pickle.loads(pickle.dumps(snapshot)) == snapshot
        assert copy.deepcopy(snapshot) == snapshot


@settings(max_examples=examples(200), deadline=None)
@given(
    consumer_health,
    st.floats(min_value=0, max_value=1e9) | st.timedeltas(min_value=datetime.timedelta(0)),
    st.floats(min_value=0, max_value=1e9) | st.timedeltas(min_value=datetime.timedelta(0)),
)
def test_consumer_health_verdicts_agree(
    health: fanferro.ConsumerHealth, receive: float | datetime.timedelta, dispatch: float | datetime.timedelta
) -> None:
    limits = {"max_receive_gap": receive, "max_dispatch_gap": dispatch}
    problems = health.problems(**limits)
    assert all(isinstance(problem, str) and problem for problem in problems)
    assert health.healthy(**limits) == (not problems)
    reasons = health.not_ready(**limits)
    assert health.ready(**limits) == (not reasons)
    assert set(problems) <= set(reasons), "what is not live is not ready either"
    if health.ready(**limits):
        assert health.state == "running"
        assert not health.paused
        assert not health.failed
    if health.state != "running":
        assert health.healthy(**limits) == (not (health.failed and health.state == "stopped"))
        assert not health.ready(**limits)


@settings(max_examples=examples(100), deadline=None)
@given(client_health)
def test_client_health_is_that_of_its_consumers(health: fanferro.ClientHealth) -> None:
    consumers = list(health.consumers.values())
    assert health.problems() == tuple(problem for consumer in consumers for problem in consumer.problems())
    assert health.healthy() == all(consumer.healthy() for consumer in consumers)
    assert health.ready() == (all(consumer.ready() for consumer in consumers) if consumers else health.connected)
    assert health.ready() == (not health.not_ready())


@settings(max_examples=examples(100), deadline=None)
@given(
    st.dictionaries(
        st.sampled_from(
            [
                "ApproximateNumberOfMessages",
                "ApproximateNumberOfMessagesNotVisible",
                "ApproximateNumberOfMessagesDelayed",
                "QueueArn",
            ]
        ),
        st.integers(min_value=0, max_value=2**40).map(str),
    )
)
def test_queue_counts_read_sqs_attributes(attributes: dict[str, str]) -> None:
    counts = fanferro.QueueCounts.from_attributes(attributes)
    assert counts.visible == int(attributes.get("ApproximateNumberOfMessages", 0))
    assert counts.total == counts.visible + counts.in_flight + counts.delayed
    assert fanferro.QueueCounts(**_check_plain(counts)) == counts


@settings(max_examples=examples(10), deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(st.lists(st.dictionaries(st.text(max_size=3), st.integers()), min_size=1, max_size=4), st.booleans())
def test_stats_of_memory_clients_and_consumers_are_json_data(bodies: list[dict[str, Any]], fail: bool) -> None:
    async def run() -> None:
        client = memory_client()
        queue = client.queue("stats")
        consumer = client.consumer(queue, wait_time=1, retry=fanferro.RetryPolicy(max_attempts=1))
        handled: list[object] = []

        @consumer.default
        async def handle(message: fanferro.Message[Any]) -> None:
            handled.append(message.body)
            if fail:
                raise ValueError("failed")

        snapshots: list[Any] = [consumer.stats(), consumer.health(), client.metrics(), client.health()]
        async with client:
            for body in bodies:
                await queue.send(body)
            await consume_until(consumer, lambda: len(handled) == len(bodies))
            snapshots += [consumer.stats(), consumer.health(), client.metrics(), client.health()]
        snapshots += [consumer.stats(), consumer.health(), client.metrics(), client.health()]
        for snapshot in snapshots:
            _check_plain(snapshot)
            assert pickle.loads(pickle.dumps(snapshot)) == snapshot
        stats = consumer.stats()
        assert stats.processed + stats.failed >= len(bodies)
        assert client.metrics().client.messages_published == len(bodies)

    asyncio.run(run())
