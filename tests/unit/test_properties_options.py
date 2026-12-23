"""Property-based tests of option validation.

Options get generated values of right and wrong types and ranges. Constructing an option object
(or a consumer, or a client) either succeeds or raises ``ConfigurationError`` (a ``ValueError``)
or ``TypeError``: never an unrelated exception (``OverflowError``, ``AttributeError``, a panic of
the Rust core). What is accepted is kept as it was given (durations as float seconds), and is
accepted by what uses it later (the core's configuration, a queue's attributes) or refused there
with the same exceptions.
"""

from __future__ import annotations

import asyncio
import dataclasses
import datetime
import decimal
from collections.abc import Callable, Mapping
from typing import Any

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

import fanferro
from fanferro.testing import memory_client
from tests.helpers import examples

OK_ERRORS = (fanferro.ConfigurationError, TypeError)

_BIG = st.sampled_from([2**31, 2**32, 2**53 + 1, 2**63, 2**64, 2**70, 10**400, -(2**63), -(10**400)])
_INTEGERS = st.integers(min_value=-3, max_value=1100) | _BIG
_FLOATS = st.floats() | st.sampled_from([0.0, -0.0, 1e-300, 1e300, float("inf"), float("-inf"), float("nan")])
_DURATIONS = (
    _INTEGERS
    | _FLOATS
    | st.timedeltas()
    | st.sampled_from([datetime.timedelta.max, datetime.timedelta.min, datetime.timedelta(0)])
)
_WRONG = st.sampled_from(["1", "", b"1", decimal.Decimal(1), [1], object(), True, False, None])
NUMBERS = _INTEGERS | _FLOATS | _WRONG
DURATIONS = _DURATIONS | _WRONG


def literals(*values: Any) -> st.SearchStrategy[Any]:
    """The values of a Literal option, and others."""
    return st.sampled_from(values) | st.sampled_from([v.upper() for v in values if isinstance(v, str)]) | _WRONG


def one_of(*values: Any) -> Callable[[Any], bool]:
    return lambda value: value in values


def positive_integer(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 1


def positive_number(value: Any) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool) and 0 < value < float("inf")


def text() -> st.SearchStrategy[Any]:
    return st.text(max_size=8) | st.sampled_from(["a" * 100, "123456789012", "x.fifo"]) | _WRONG


@dataclasses.dataclass(frozen=True)
class Option:
    """A keyword option, its generated values, and how an accepted value is kept."""

    name: str
    values: st.SearchStrategy[Any]
    kept: Callable[[Any], Any] | None = None
    """What the attribute of the same name holds for an accepted value (default: the value)."""
    valid: Callable[[Any], bool] | None = None
    """Whether a value is valid: an accepted value must be (a mistyped choice must not pass)."""


def _seconds(value: Any) -> Any:
    return value.total_seconds() if isinstance(value, datetime.timedelta) else float(value)


def _optional_seconds(value: Any) -> Any:
    return None if value is None else _seconds(value)


def _kwargs(options: list[Option]) -> st.SearchStrategy[dict[str, Any]]:
    return st.fixed_dictionaries({}, optional={option.name: option.values for option in options})


def _check_kept(instance: object, options: list[Option], kwargs: Mapping[str, Any]) -> None:
    for option in options:
        if option.name not in kwargs:
            continue
        value = kwargs[option.name]
        assert option.valid is None or option.valid(value), f"{option.name}={value!r} was accepted"
        expected = option.kept(value) if option.kept is not None else value
        kept = getattr(instance, option.name)
        assert kept == expected or (kept != kept and expected != expected), (option.name, value, kept)
        assert type(kept) is type(expected), (option.name, value, kept)
    repr(instance)


_ACTIONS = ("dead_letter", "retry", "discard", "leave")

POLICIES: dict[Callable[..., Any], list[Option]] = {
    fanferro.Backoff: [
        Option("initial", DURATIONS, _seconds),
        Option("maximum", DURATIONS, _seconds),
        Option("multiplier", NUMBERS),
        Option("jitter", st.booleans()),
    ],
    fanferro.RetryPolicy: [
        Option("max_attempts", st.none() | NUMBERS, valid=lambda value: value is None or positive_integer(value)),
        Option("strategy", literals("visibility", "requeue"), valid=one_of("visibility", "requeue")),
        Option("dead_letter_unknown", st.booleans()),
    ],
    fanferro.DeadLetterPolicy: [
        Option("queue", st.none() | text()),
        Option("on_exhausted", literals(*_ACTIONS, "dead-letter"), valid=one_of(*_ACTIONS)),
        Option("on_decode_error", literals(*_ACTIONS), valid=one_of(*_ACTIONS)),
        Option("on_unroutable", literals(*_ACTIONS), valid=one_of(*_ACTIONS)),
        Option("on_missing_queue", literals(*_ACTIONS), valid=one_of("retry", "leave", "discard")),
        Option("include_error", st.booleans()),
    ],
    fanferro.ShutdownPolicy: [
        Option("drain_timeout", st.none() | DURATIONS, _optional_seconds),
        Option("cancel_timeout", DURATIONS, _seconds),
        Option("progress_interval", DURATIONS, _seconds),
        Option("release_unfinished", st.booleans()),
    ],
    fanferro.Heartbeat: [
        Option("interval", st.none() | DURATIONS),
        Option("extend_by", st.none() | DURATIONS),
        Option("max_duration", st.none() | DURATIONS),
    ],
    fanferro.RateLimit: [
        Option("per_second", NUMBERS, valid=positive_number),
        Option("burst", st.none() | NUMBERS, valid=lambda value: value is None or positive_integer(value)),
    ],
    fanferro.Batch: [Option("max_size", NUMBERS, valid=positive_integer), Option("max_wait", DURATIONS, _seconds)],
    fanferro.AwsRetry: [
        Option("max_attempts", NUMBERS),
        Option("mode", literals("standard", "adaptive"), valid=one_of("standard", "adaptive")),
        Option("initial_backoff", DURATIONS),
        Option("max_backoff", DURATIONS),
    ],
    fanferro.Timeouts: [
        Option("connect", st.none() | DURATIONS),
        Option("read", st.none() | DURATIONS),
        Option("operation", st.none() | DURATIONS),
        Option("attempt", st.none() | DURATIONS),
    ],
    fanferro.PayloadFetch: [
        Option("max_bytes", NUMBERS),
        Option("prefer", literals("s3", "url")),
        Option("allow_http", st.booleans()),
        Option("verify_checksum", st.booleans()),
    ],
    fanferro.QueueAttributes: [
        Option("visibility_timeout", st.none() | DURATIONS),
        Option("message_retention", st.none() | DURATIONS),
        Option("delay", st.none() | DURATIONS),
        Option("receive_wait_time", st.none() | DURATIONS),
        Option("max_message_size", st.none() | NUMBERS),
        Option("deduplication_scope", st.none() | literals("queue", "messageGroup")),
        Option("fifo_throughput_limit", st.none() | literals("perQueue", "perMessageGroupId")),
    ],
}

_REQUIRED: dict[Callable[..., Any], dict[str, Any]] = {fanferro.RateLimit: {"per_second": 1.0}}


def _use(instance: object) -> None:
    """What fanferro does with an accepted option object before it reaches the core or AWS."""
    if isinstance(instance, fanferro.Heartbeat | fanferro.AwsRetry | fanferro.Timeouts | fanferro.PayloadFetch):
        instance.to_core()
    elif isinstance(instance, fanferro.QueueAttributes):
        instance.to_aws()
    elif isinstance(instance, fanferro.Backoff):
        for attempt in (1, 2, 50, 10**6):
            delay = instance.delay(attempt)
            assert 0 <= delay <= instance.maximum or delay == 0, delay


@settings(max_examples=examples(300), deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(st.data())
def test_policies_accept_or_refuse_options_with_configuration_or_type_errors(data: st.DataObject) -> None:
    cls = data.draw(st.sampled_from(list(POLICIES)), label="class")
    options = POLICIES[cls]
    kwargs = {**_REQUIRED.get(cls, {}), **data.draw(_kwargs(options), label="kwargs")}
    try:
        instance = cls(**kwargs)
    except OK_ERRORS:
        return
    _check_kept(instance, options, kwargs)
    try:
        _use(instance)
    except OK_ERRORS:
        return


@settings(max_examples=examples(200), deadline=None)
@given(
    _kwargs(
        [
            Option("bucket", text()),
            Option("prefix", text()),
            Option("threshold", NUMBERS),
            Option("max_bytes", st.none() | NUMBERS),
            Option("reference", literals("s3", "url", "both")),
            Option("presign_ttl", DURATIONS),
            Option("format", literals("fanferro", "aws_extended")),
            Option("bucket_owner", st.none() | text()),
            Option("storage_class", st.none() | text()),
        ]
    ),
    st.sampled_from(["", "dev-", "a" * 60]),
)
def test_large_payloads_accept_or_refuse_options(kwargs: dict[str, Any], bucket_prefix: str) -> None:
    kwargs.setdefault("bucket", "payloads")
    try:
        options = fanferro.LargePayloads(**kwargs)
        options.to_core(bucket_prefix)
    except OK_ERRORS:
        return
    for name, value in kwargs.items():
        assert getattr(options, name) is value


async def _noop(message: fanferro.Message[Any]) -> None: ...


CONSUMER_OPTIONS = [
    Option("concurrency", NUMBERS),
    Option("prefetch", st.none() | NUMBERS),
    Option("batch_size", NUMBERS),
    Option("min_receive_batch", st.none() | NUMBERS),
    Option("receive_batch_wait", DURATIONS, _seconds),
    Option("wait_time", DURATIONS, _seconds),
    Option("pollers", NUMBERS),
    Option("max_pollers", st.none() | NUMBERS),
    Option("rate_limit", st.none() | NUMBERS),
    Option("visibility_timeout", st.none() | DURATIONS, _optional_seconds),
    Option("handler_timeout", st.none() | DURATIONS, _optional_seconds),
    Option("ordering", literals("auto", "fifo", "none"), valid=one_of("auto", "fifo", "none")),
    Option("settle_linger", DURATIONS, _seconds),
    Option("max_receive_failures", st.none() | NUMBERS),
]


@settings(max_examples=examples(150), deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(_kwargs(CONSUMER_OPTIONS))
def test_consumers_accept_or_refuse_options(kwargs: dict[str, Any]) -> None:
    client = memory_client()
    try:
        consumer = client.consumer("options", _noop, **kwargs)
    except OK_ERRORS:
        return
    for option in CONSUMER_OPTIONS:
        if option.name in kwargs and option.name not in ("rate_limit", "prefetch"):
            value = kwargs[option.name]
            assert option.valid is None or option.valid(value), f"{option.name}={value!r} was accepted"
            expected = option.kept(value) if option.kept is not None else value
            assert getattr(consumer, option.name) == expected or expected != expected, option.name

    async def start_and_stop() -> None:
        try:
            await consumer.start()
        except OK_ERRORS:
            return
        await consumer.stop()

    asyncio.run(start_and_stop())


CLIENT_OPTIONS = [
    Option("queue_prefix", text()),
    Option("topic_prefix", text()),
    Option("bucket_prefix", text()),
    Option("publish_retry_attempts", NUMBERS),
    Option("event_buffer", NUMBERS),
    Option("startup_patience", NUMBERS),
    Option("source", text()),
]


@settings(max_examples=examples(100), deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(_kwargs(CLIENT_OPTIONS))
def test_clients_accept_or_refuse_options(kwargs: dict[str, Any]) -> None:
    try:
        client = memory_client(**kwargs)
    except OK_ERRORS:
        return
    for name in ("queue_prefix", "topic_prefix", "bucket_prefix", "publish_retry_attempts", "event_buffer", "source"):
        if name in kwargs:
            assert getattr(client, name) is kwargs[name], name

    async def connect() -> None:
        try:
            await client.connect()
        except OK_ERRORS:
            return
        await client.close()

    asyncio.run(connect())


@settings(max_examples=examples(200), deadline=None)
@given(
    st.none() | DURATIONS,
    st.none() | text(),
    st.none() | text(),
    st.dictionaries(st.text(max_size=4), NUMBERS | text(), max_size=2),
)
def test_outgoing_messages_accept_or_refuse_options(
    delay: Any, group_id: Any, subject: Any, attributes: dict[str, Any]
) -> None:
    try:
        message = fanferro.OutgoingMessage({}, delay=delay, group_id=group_id, subject=subject, attributes=attributes)
    except OK_ERRORS:
        return
    assert message.delay == _optional_seconds(delay)
    assert (message.group_id, message.subject) == (group_id, subject)
