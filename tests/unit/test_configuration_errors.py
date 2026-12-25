"""Invalid options raise ``ConfigurationError``: a ``FanferroError`` that is also a ``ValueError``."""

from __future__ import annotations

import enum
import functools
import inspect
import logging
import pickle
import re
import threading
from collections.abc import Callable
from typing import Any, ClassVar, cast
from unittest.mock import Mock

import pytest

import fanferro
from fanferro import _checks, aws_lambda
from fanferro.idempotency import InMemoryIdempotencyStore, idempotent
from fanferro.outbox import InMemoryOutbox, OutboxRelay
from fanferro.testing import RecordingSettler, build_message, memory_client


async def _noop(message: fanferro.Message) -> None: ...


def _consumer(**options: Any) -> Callable[[], object]:
    return lambda: memory_client().consumer("invalid", _noop, **options)


INVALID: dict[str, Callable[[], object]] = {
    "consumer concurrency": _consumer(concurrency=0),
    "consumer prefetch": _consumer(prefetch=-1),
    "consumer batch_size": _consumer(batch_size=11),
    "consumer min_receive_batch": _consumer(min_receive_batch=0),
    "consumer wait_time": _consumer(wait_time=21),
    "consumer visibility_timeout": _consumer(visibility_timeout=-3),
    "consumer visibility_timeout of 0": _consumer(visibility_timeout=0),
    "consumer handler_timeout": _consumer(handler_timeout=0),
    "consumer pollers": _consumer(pollers=0),
    "consumer max_pollers": _consumer(pollers=2, max_pollers=1),
    "consumer settle_linger": _consumer(settle_linger=2),
    "consumer max_receive_failures": _consumer(max_receive_failures=0),
    "consumer ordering": _consumer(ordering="FIFO"),
    "Backoff": lambda: fanferro.Backoff(multiplier=0.5),
    "RetryPolicy": lambda: fanferro.RetryPolicy(max_attempts=0),
    "RetryPolicy strategy": lambda: fanferro.RetryPolicy(strategy="requeues"),  # type: ignore[arg-type]
    "DeadLetterPolicy on_exhausted": lambda: fanferro.DeadLetterPolicy(on_exhausted="dead-letter"),  # type: ignore[arg-type]
    "DeadLetterPolicy on_decode_error": lambda: fanferro.DeadLetterPolicy(on_decode_error="drop"),  # type: ignore[arg-type]
    "DeadLetterPolicy on_unroutable": lambda: fanferro.DeadLetterPolicy(on_unroutable="ignore"),  # type: ignore[arg-type]
    "DeadLetterPolicy on_missing_queue": lambda: fanferro.DeadLetterPolicy(on_missing_queue="dead_letter"),  # type: ignore[arg-type]
    "ShutdownPolicy": lambda: fanferro.ShutdownPolicy(progress_interval=0),
    "RateLimit per_second": lambda: fanferro.RateLimit(0),
    "RateLimit burst": lambda: fanferro.RateLimit(10, burst=0),
    "RateLimit NaN": lambda: fanferro.RateLimit(float("nan")),
    "RateLimit infinite": lambda: fanferro.RateLimit(float("inf")),
    "consumer rate_limit NaN": _consumer(rate_limit=float("nan")),
    "Heartbeat": lambda: fanferro.Heartbeat(interval=-1),
    "DeadLetterQueue": lambda: fanferro.DeadLetterQueue("dlq", max_receive_count=0),
    "LargePayloads bucket": lambda: fanferro.LargePayloads(""),
    "LargePayloads threshold": lambda: fanferro.LargePayloads("bucket", threshold=0),
    "LargePayloads bucket_owner": lambda: fanferro.LargePayloads("bucket", bucket_owner="me"),
    "PayloadFetch bucket_owners": lambda: fanferro.PayloadFetch(bucket_owners={"bucket": "1234"}),
    "LargePayloads max_bytes": lambda: fanferro.LargePayloads("bucket", max_bytes=0),
    "AwsRetry max_attempts": lambda: fanferro.AwsRetry(max_attempts=0),
    "AwsRetry backoff": lambda: fanferro.AwsRetry(initial_backoff=-1),
    "Timeouts": lambda: fanferro.Timeouts(read=-1),
    "Client prefix": lambda: fanferro.Client(queue_prefix="a.fifo"),
    "Client endpoint_url": lambda: fanferro.Client(endpoint_url="localhost:4566"),
    "message_type": lambda: fanferro.message_type(""),
    "event selector": lambda: memory_client().events.subscribe("no.such.*", lambda event: None),
    "sqs_handler timeout_margin": lambda: aws_lambda.sqs_handler(memory_client(), _noop, timeout_margin=61),
    "InMemoryIdempotencyStore": lambda: InMemoryIdempotencyStore(max_entries=0),
    "OutboxRelay": lambda: OutboxRelay(memory_client(), InMemoryOutbox(), max_attempts=0),
    # With -5 the relay ran, published nothing and said that it was well.
    "OutboxRelay batch_size": lambda: OutboxRelay(memory_client(), InMemoryOutbox(), batch_size=-5),
    "OutgoingMessage delay": lambda: fanferro.OutgoingMessage({}, delay=-1),
    "codec name": lambda: memory_client().queue("invalid", codec="jsn"),
}


@pytest.mark.parametrize("create", INVALID.values(), ids=INVALID.keys())
def test_invalid_options_raise_configuration_error(create: Callable[[], object]) -> None:
    with pytest.raises(fanferro.ConfigurationError) as caught:
        create()
    assert isinstance(caught.value, fanferro.FanferroError)
    assert isinstance(caught.value, ValueError), "`except ValueError` keeps catching invalid options"
    assert caught.value.retryable is False


WRONG_TYPES: dict[str, Callable[[], object]] = {
    "RetryPolicy max_attempts": lambda: fanferro.RetryPolicy(max_attempts=2.5),  # type: ignore[arg-type]
    "RetryPolicy max_attempts bool": lambda: fanferro.RetryPolicy(max_attempts=True),
    "RateLimit per_second": lambda: fanferro.RateLimit("10"),  # type: ignore[arg-type]
    "RateLimit burst": lambda: fanferro.RateLimit(10, burst=2.5),  # type: ignore[arg-type]
    "consumer rate_limit": _consumer(rate_limit="10"),  # type: ignore[arg-type]
    "consumer rate_limit bool": _consumer(rate_limit=True),
    "consumer concurrency": _consumer(concurrency=2.5),
    "consumer max_receive_failures": _consumer(max_receive_failures=float("nan")),
    "consumer prefetch": _consumer(prefetch="10"),
}


@pytest.mark.parametrize("create", WRONG_TYPES.values(), ids=WRONG_TYPES.keys())
def test_options_of_the_wrong_type_raise_type_error(create: Callable[[], object]) -> None:
    # Accepted until they were used: a rate limit of "10" failed with AttributeError when the
    # consumer started, a fractional max_attempts was compared as it was, and a consumer with
    # max_receive_failures=nan never stopped.
    with pytest.raises(TypeError):
        create()


class _Other:
    """Of no type that an option takes."""


def _callables_and_options() -> list[tuple[str, Callable[..., object], tuple[str, ...]]]:
    """What takes options, and those of them that take anything (or are checked elsewhere)."""
    client = memory_client()
    queue, topic = client.queue("options"), client.topic("options")
    return [
        ("consumer", functools.partial(fanferro.Consumer, client, queue, fanferro.Router()), ()),
        ("Client", fanferro.Client, ()),
        ("topic", functools.partial(client.topic, "other"), ()),
        ("queue", functools.partial(client.queue, "other"), ()),
        ("subscription", functools.partial(client.subscription, topic, queue), ()),
        ("route", functools.partial(fanferro.Router().add, _noop), ("message_type",)),
        ("sqs_handler", functools.partial(aws_lambda.sqs_handler, client, _noop), ()),
        ("OutboxRelay", functools.partial(OutboxRelay, client, InMemoryOutbox()), ()),
        ("idempotent", functools.partial(idempotent, InMemoryIdempotencyStore()), ()),
        ("Fallback", fanferro.Fallback, ()),
        ("Credentials", functools.partial(fanferro.Credentials, "id", "secret"), ()),
        ("Kms", functools.partial(fanferro.Kms, "key"), ()),
        ("LargePayloads", functools.partial(fanferro.LargePayloads, "bucket"), ()),
        ("DeadLetterQueue", functools.partial(fanferro.DeadLetterQueue, "dlq"), ()),
        ("RateLimit", functools.partial(fanferro.RateLimit, 1), ()),
        # OpenTelemetry's types are not looked into: the package is optional.
        ("Telemetry", fanferro.Telemetry, ("tracer_provider", "meter_provider")),
        ("Propagation", fanferro.Propagation, ("propagator",)),
        *(
            (policy.__name__, policy, ())
            for policy in (
                *(fanferro.Backoff, fanferro.RetryPolicy, fanferro.DeadLetterPolicy, fanferro.ShutdownPolicy),
                *(fanferro.Heartbeat, fanferro.Batch, fanferro.AwsRetry, fanferro.Timeouts, fanferro.PayloadFetch),
                *(fanferro.Provisioning, fanferro.SqsManagedEncryption, fanferro.QueueAttributes),
                *(fanferro.TopicAttributes, fanferro.LoggingConfig),
            )
        ),
    ]


OPTIONS = [
    pytest.param(create, option, id=f"{what} {option}")
    for what, create, anything in _callables_and_options()
    for option, parameter in inspect.signature(create).parameters.items()
    if option not in anything and parameter.kind is not inspect.Parameter.POSITIONAL_ONLY
]


def test_only_the_options_that_are_given_are_checked(monkeypatch: pytest.MonkeyPatch) -> None:
    # Those of client.queue(name), which applications call for each message, took longer than sending it.
    client, checked = memory_client(), list[str]()
    monkeypatch.setattr(_checks, "_check", lambda name, value, annotation: checked.append(name))
    client.queue("orders")
    client.topic("orders", tags={"team": "shop"})
    fanferro.Kms("key")
    assert checked == ["name", "name", "tags", "key_id"]


def test_the_defaults_are_of_the_right_type(monkeypatch: pytest.MonkeyPatch) -> None:
    # They are not checked where they are used.
    monkeypatch.setattr(_checks, "_defaults", lambda owner: {})
    for what, create, _ in _callables_and_options():
        create(*([_noop] if what == "Fallback" else []))


@pytest.mark.parametrize(("create", "option"), OPTIONS)
def test_every_option_refuses_a_value_of_another_type(create: Callable[..., object], option: str) -> None:
    # Consumer(retry=3) failed with the first message that did, and Client(verify_sns_signatures="false") verified.
    with pytest.raises((TypeError, fanferro.ConfigurationError)) as caught:
        create(**{option: _Other()})
    if option != "when":  # "expected a matcher or a callable"
        assert re.search(rf"\b{option}\b.* must be .*, got (<.*)?_Other", str(caught.value)), str(caught.value)


@pytest.mark.parametrize(
    ("create", "text"),
    [
        (_consumer(retry=3), "retry must be a RetryPolicy or None, got int"),
        (_consumer(retry=fanferro.RetryPolicy), "retry must be a RetryPolicy or None, got the class RetryPolicy"),
        (_consumer(auto_ack="false"), "auto_ack must be True or False, got str"),
        (_consumer(middleware=idempotent()), "middleware must be a list (each item a function), got IdempotencyMiddle"),
        (_consumer(middleware=[idempotent]), None),  # a function: whether it is a middleware shows when it is called
        (_consumer(ordering="FIFO"), "ordering must be 'auto' or 'fifo' or 'none', got 'FIFO'"),
        (
            lambda: fanferro.RetryPolicy(retry_on=[ValueError]),  # type: ignore[arg-type]
            "retry_on must be a tuple (each item an exception class), got list",
        ),
        (
            lambda: fanferro.Provisioning(on_missing="explode"),  # type: ignore[arg-type]
            "on_missing must be 'raise' or 'log' or 'ignore' or a Fallback, got 'explode'",
        ),
        (
            lambda: fanferro.Client(credentials=("id", "secret")),  # type: ignore[arg-type]
            "credentials must be a Credentials or None, got tuple",
        ),
        (
            lambda: memory_client().queue("orders", tags={"team": "shop", "cost-centre": 4711}),  # type: ignore[dict-item]
            "tags must be a mapping of a string to a string or None, got dict with int as the value of 'cost-centre'",
        ),
        (
            lambda: memory_client().queue("orders", tags={4711: "shop"}),  # type: ignore[dict-item]
            "tags must be a mapping of a string to a string or None, got dict with int as a key",
        ),
        (
            lambda: fanferro.RetryPolicy(retry_on=(ValueError, int)),  # type: ignore[arg-type]
            "retry_on must be a tuple (each item an exception class), got tuple with the class int as item 1",
        ),
        (
            lambda: fanferro.PayloadFetch(allowed_buckets={None}),  # type: ignore[arg-type]
            "allowed_buckets must be a list (each item a string), got set with NoneType as an item",
        ),
        (lambda: fanferro.Client(naming=str), None),
        (lambda: fanferro.LargePayloads("bucket", presign_ttl=-1), "presign_ttl must be a non-negative number"),
    ],
)
def test_the_error_says_what_to_write(create: Callable[[], object], text: str | None) -> None:
    if text is None:
        create()
        return
    with pytest.raises((TypeError, fanferro.ConfigurationError), match=re.escape(text)):
        create()


def test_the_items_of_a_list_are_not_blamed_where_a_mapping_is_wanted() -> None:
    with pytest.raises(TypeError, match=r"tags must be a mapping of .*, got list$"):
        memory_client().queue("orders", tags=[("team", "shop")])  # type: ignore[arg-type]
    with pytest.raises(TypeError, match=r"got the class EventKind$"):  # it has items
        fanferro.PayloadFetch(allowed_buckets=fanferro.EventKind)  # type: ignore[arg-type]


class _Policy(fanferro.RetryPolicy):
    """An application's own."""

    shared: ClassVar[int] = 3


def test_subclasses_are_checked_as_what_they_extend() -> None:
    assert _Policy(max_attempts=2).max_attempts == 2
    with pytest.raises(fanferro.ConfigurationError, match="strategy must be"):
        _Policy(strategy="bogus")  # type: ignore[arg-type]


class _Setting(enum.StrEnum):
    """Of an application's settings."""

    REQUEUE = "requeue"
    FIFO = "fifo"
    ADAPTIVE = "adaptive"
    BOGUS = "bogus"


class _Number(int, enum.Enum):
    TWO = 2
    KIB = 1024


def test_members_of_an_enum_whose_text_is_a_choice_are_taken() -> None:
    policy = fanferro.RetryPolicy(strategy=_Setting.REQUEUE)  # type: ignore[arg-type]
    consumer = memory_client().consumer("orders", _noop, retry=policy, ordering=_Setting.FIFO)  # type: ignore[arg-type]
    assert (consumer.retry_policy.strategy, consumer.ordering) == ("requeue", "fifo")
    fanferro.Client(aws_retry=fanferro.AwsRetry(mode=_Setting.ADAPTIVE), region="eu-west-1")  # type: ignore[arg-type]
    with pytest.raises(fanferro.ConfigurationError, match="strategy must be 'visibility' or 'requeue'"):
        fanferro.RetryPolicy(strategy=_Setting.BOGUS)  # type: ignore[arg-type]
    with pytest.raises(fanferro.ConfigurationError, match="signature_version must be 1 or 2"):
        fanferro.TopicAttributes(signature_version=True)  # type: ignore[arg-type]  # which equals 1
    # SNS and SQS get the number, not the name that such a member has as its text.
    topic = fanferro.TopicAttributes(signature_version=_Number.TWO, max_message_size=_Number.KIB)  # type: ignore[arg-type]
    assert (topic.to_aws()["SignatureVersion"], topic.to_aws()["MaximumMessageSize"]) == ("2", "1024")
    assert fanferro.QueueAttributes(max_message_size=_Number.KIB).to_aws()["MaximumMessageSize"] == "1024"


def test_mocks_and_objects_of_ones_own_are_taken() -> None:
    class OnlyWraps:
        def wrap(self, payload: Any) -> Any: ...

    class OnlyEncodes:
        name = "one-way"

        def encode(self, value: Any) -> Any: ...

    class ClassStore:
        @classmethod
        async def claim(cls, key: str, *, lock_ttl: float) -> str: ...

        @staticmethod
        async def complete(key: str, *, ttl: float) -> None: ...

        @classmethod
        async def release(cls, key: str) -> None: ...

    class Traced:
        def __init__(self, function: Any) -> None:
            self.func = function

        def __call__(self, message: Any) -> Any:
            return self.func(message)

    memory_client().queue("a", codec=cast("Any", OnlyEncodes()))
    fanferro.Router().add(Traced(_classify))
    idempotent(cast("Any", ClassStore))
    mock: Any = Mock(return_value=None)  # it has any attribute: looking for the function of a partial never ended
    assert fanferro.RetryPolicy(classify=mock).decide(ValueError()) == "retry"
    fanferro.Client(naming=mock, envelope=cast("Any", OnlyWraps()), codecs=(codec for codec in ()))
    idempotent(Mock(), key=functools.partial(lambda prefix, message: prefix + message.id, "orders:"))


@pytest.mark.parametrize(
    "create",
    [
        lambda: fanferro.Client(envelope=logging.getLogger("x")),  # type: ignore[arg-type]  # both have a name
        lambda: fanferro.Client(codecs=["json"]),  # type: ignore[list-item]  # "json".encode()
        lambda: idempotent(threading.Lock()),  # type: ignore[arg-type]  # release()
        lambda: idempotent(InMemoryIdempotencyStore),  # type: ignore[arg-type]  # without the parentheses
        lambda: fanferro.PayloadFetch(allowed_buckets=(name for name in ["a"])),  # type: ignore[arg-type]
    ],
    ids=["envelope", "codecs", "lock", "class", "generator"],
)
def test_what_is_only_a_little_like_it_is_refused(create: Callable[[], object]) -> None:
    with pytest.raises(TypeError):
        create()


async def _classify(error: BaseException) -> Any: ...


def test_hooks_whose_result_is_used_at_once_are_no_async_functions() -> None:
    # The coroutine was no decision that anyone knew: each message was retried.
    for create in (
        lambda: fanferro.RetryPolicy(classify=_classify),  # type: ignore[arg-type]
        lambda: fanferro.RetryPolicy(classify=functools.partial(_classify)),  # type: ignore[arg-type]
        lambda: idempotent(key=_classify),  # type: ignore[arg-type]
        lambda: fanferro.Client(naming=_classify),  # type: ignore[arg-type]
    ):
        with pytest.raises(TypeError, match="must be a plain function, not an async one"):
            create()


def test_configuration_error_is_a_value_error_that_pickles() -> None:
    assert issubclass(fanferro.ConfigurationError, fanferro.FanferroError)
    assert issubclass(fanferro.ConfigurationError, ValueError)
    assert fanferro.ConfigurationError.__module__ == "fanferro.errors"
    error = fanferro.ConfigurationError("bad option")
    copied = pickle.loads(pickle.dumps(error))
    assert type(copied) is fanferro.ConfigurationError
    assert copied.args == ("bad option",)


async def test_core_configuration_errors_are_value_errors() -> None:
    # Raised by the Rust core: an app name the AWS SDK refuses (checked before any network call).
    client = fanferro.Client(
        region="us-east-1",
        endpoint_url="http://127.0.0.1:9",
        credentials=fanferro.Credentials("test", "test"),
        app_name="not an app name",
    )
    with pytest.raises(ValueError, match="invalid app_name") as caught:
        await client._core()  # creates the native client
    assert type(caught.value) is fanferro.ConfigurationError


def test_unknown_codec_names_list_the_registered_codecs() -> None:
    client = memory_client()
    with pytest.raises(fanferro.ConfigurationError, match=r"no codec named 'jsn'; the registered codecs are .*'json'"):
        client.topic("orders", codec="jsn")
    assert client.queue("orders", codec="json") is not None


async def test_settling_twice_raises_lease_error() -> None:
    message = build_message({"n": 1}, settler=RecordingSettler())
    await message.ack()
    with pytest.raises(fanferro.LeaseError, match="already settled") as caught:
        await message.retry()
    assert isinstance(caught.value, RuntimeError), "`except RuntimeError` keeps catching it"
    assert issubclass(fanferro.LeaseError, fanferro.FanferroError)
    with pytest.raises(fanferro.LeaseError):
        await message.extend(30)


async def test_event_buffers_beyond_the_channel_bound_raise_configuration_error() -> None:
    # The Rust core's event channel panicked, which reached Python as pyo3's PanicException.
    client = memory_client(event_buffer=2**62)
    with pytest.raises(fanferro.ConfigurationError, match="event_buffer must be at most"):
        await client.connect()


async def test_in_flight_limits_beyond_the_engines_bound_raise_configuration_error() -> None:
    # The engine's semaphores panicked (PanicException) for concurrency + prefetch beyond them.
    client = memory_client()
    consumer = client.consumer("invalid", _noop, concurrency=2**62, wait_time=0)
    with pytest.raises(fanferro.ConfigurationError, match=r"max_in_flight \(concurrency \+ prefetch\) must be at most"):
        await consumer.start()
    await client.close()


def test_large_payloads_defaults_match_the_documentation() -> None:
    core = fanferro.LargePayloads("bucket").to_core()
    assert core["key_prefix"] == "fanferro/"
    assert core["threshold"] == 256 * 1024
    assert core["max_bytes"] == 64 * 1024 * 1024
    assert core["presign_ttl"] == 24 * 3600
    assert (core["always"], core["reference"], core["format"]) == (False, "s3", "fanferro")
    assert (core["encryption"], core["storage_class"]) == ({"mode": "bucket_default"}, None)
    kms = fanferro.LargePayloads("bucket", encryption=fanferro.Kms("alias/payloads")).to_core()["encryption"]
    assert kms["bucket_key"] is True


def test_large_payloads_bucket_names_may_have_63_characters_with_their_prefix() -> None:
    payloads = fanferro.LargePayloads("b" * 55)
    assert payloads.bucket_name("staging-") == "staging-" + "b" * 55
    with pytest.raises(fanferro.ConfigurationError, match="64 characters; S3 allows 63"):
        payloads.bucket_name("staging1-")
