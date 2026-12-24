"""The reprs of native types and of the routing and codec registries read as Python."""

from __future__ import annotations

import dataclasses
import datetime
from pathlib import Path

import pytest

import fanferro
import fanferro.testing
from fanferro import _core
from fanferro import matchers as m
from fanferro.codecs import CodecRegistry, JsonCodec
from fanferro.message_types import MessageTypes

NAMESPACE = {name: getattr(_core, name) for name in dir(_core)} | {"datetime": datetime}


@dataclasses.dataclass
class OrderCreated:
    id: int


@pytest.mark.parametrize(
    "envelope",
    [
        _core.RawEnvelope(),
        _core.RawEnvelope(content_type_attribute=None, type_attribute='it\'s "quoted"', implicit_content_type=None),
        _core.CloudEventsEnvelope(),
        _core.CloudEventsEnvelope(content_type_attribute=False, type_attribute=None, default_source="urn:svc"),
        _core.CloudEventsProtobufEnvelope(),
        _core.CloudEventsProtobufEnvelope(type_attribute=None, default_source="ünïcode\n"),
    ],
)
def test_envelope_reprs_rebuild_the_envelope(envelope: object) -> None:
    assert eval(repr(envelope), NAMESPACE) == envelope


def test_envelope_reprs_use_python_literals() -> None:
    assert repr(_core.RawEnvelope(content_type_attribute=None)) == (
        "RawEnvelope(content_type_attribute=None, type_attribute='fanferro.type', id_attribute='fanferro.id', "
        "implicit_content_type='application/json')"
    )
    assert repr(_core.CloudEventsEnvelope()) == (
        "CloudEventsEnvelope(content_type_attribute=True, type_attribute='fanferro.type', default_source='fanferro')"
    )


def test_attribute_value_repr() -> None:
    text = fanferro.AttributeValue("String", "it's")
    assert repr(text) == "AttributeValue('String', \"it's\")"
    assert eval(repr(text), NAMESPACE) == text
    assert repr(fanferro.AttributeValue("Number.int", "42")) == "AttributeValue('Number.int', '42')"
    assert repr(fanferro.AttributeValue("Binary", b"secret")) == "AttributeValue('Binary', <6 bytes>)"


def test_payload_repr_shows_metadata_but_not_the_body() -> None:
    assert repr(fanferro.Payload(b"{}", content_type="application/json")) == (
        "Payload(<2 bytes>, content_type='application/json', message_type=None, id=None)"
    )
    payload = fanferro.Payload(
        b"secret",
        message_type="orders.created",
        id="m-1",
        time=datetime.datetime(2026, 11, 1, tzinfo=datetime.UTC),
        source="urn:svc",
        subject="o-1",
        data_schema="urn:schema",
        headers={"tenant": "acme"},
    )
    assert repr(payload) == (
        "Payload(<6 bytes>, content_type=None, message_type='orders.created', id='m-1', "
        "time=datetime.datetime(2026, 11, 1, 0, 0, tzinfo=datetime.timezone.utc), source='urn:svc', "
        "subject='o-1', data_schema='urn:schema', headers=['tenant'])"
    )
    assert "secret" not in repr(payload)
    assert "acme" not in repr(payload)


def test_wire_message_repr_names_attributes_only() -> None:
    wire = fanferro.WireMessage(b"x", {"tenant": "acme", "fanferro.type": "orders.created"})
    assert repr(wire) == "WireMessage(<1 byte>, attributes=['fanferro.type', 'tenant'])"
    assert repr(fanferro.WireMessage("")) == "WireMessage(<0 bytes>, attributes=[])"


async def test_memory_broker_repr_counts_resources() -> None:
    broker = fanferro.MemoryBroker("eu-north-1", "123456789012")
    assert repr(broker) == (
        "MemoryBroker('eu-north-1', '123456789012', <0 queues, 0 topics, 0 subscriptions, 0 buckets>)"
    )
    async with fanferro.testing.memory_client(broker=broker) as client:
        topic = client.topic("orders")
        client.queue("billing").subscribe_to(topic)
        await client.provision()
    assert repr(broker) == (
        "MemoryBroker('eu-north-1', '123456789012', <1 queues, 1 topics, 1 subscriptions, 0 buckets>)"
    )
    assert repr(fanferro.MemoryBroker(orphaned_polls=True)) == (
        "MemoryBroker('us-east-1', '000000000000', <0 queues, 0 topics, 0 subscriptions, 0 buckets>, "
        "orphaned_polls=True)"
    )
    assert repr(fanferro.MemoryBroker(in_flight_limit=5)).endswith(", in_flight_limit=5)")


def test_codec_registry_repr_lists_codecs_in_lookup_order() -> None:
    assert repr(CodecRegistry()) == (
        "CodecRegistry(['protobuf', 'pydantic', 'msgspec', 'aws', 'dataclass', 'bytes', 'text', 'json'])"
    )
    assert repr(CodecRegistry([JsonCodec()])) == "CodecRegistry(['json'])"


def test_message_types_repr_lists_names_and_aliases() -> None:
    types = MessageTypes()
    assert repr(types) == "MessageTypes({})"
    types.register(OrderCreated, "orders.created", "orders.created.v1")
    assert repr(types) == "MessageTypes({'orders.created': OrderCreated, 'orders.created.v1': OrderCreated})"


def test_router_repr_lists_routes_in_evaluation_order() -> None:
    router = fanferro.Router(name="orders")
    assert repr(router) == "Router(name='orders', routes=[])"

    @router.route(OrderCreated)
    async def created(order: OrderCreated) -> None: ...

    @router.route("orders.cancelled", when=m.header("version") >= 2, priority=3, name="cancelled-v2")
    async def cancelled(message: fanferro.Message) -> None: ...  # type: ignore[type-arg]

    @router.default
    async def unknown(message: fanferro.Message) -> None: ...  # type: ignore[type-arg]

    prefix = "test_router_repr_lists_routes_in_evaluation_order.<locals>."
    assert repr(router) == (
        "Router(name='orders', routes=["
        "Route('cancelled-v2', message_type='orders.cancelled', when=header('version') >= 2, priority=3), "
        f"Route('{prefix}created', message_type=OrderCreated), "
        f"Route('{prefix}unknown', fallback=True)])"
    )
    assert repr(fanferro.Router()) == "Router(routes=[])"


def test_python_reprs_leave_out_bodies_attribute_values_and_presigned_urls() -> None:
    # Reprs end up in logs and in the text of errors (a BatchFailure holds its message).
    url = "https://b.s3.amazonaws.com/k?X-Amz-Credential=AKIA&X-Amz-Signature=secret"
    pointer = fanferro.PayloadPointer("b", "k", url, 3, "ab", "fanferro")
    assert repr(pointer) == (
        "PayloadPointer(bucket='b', key='k', url=<presigned URL of b.s3.amazonaws.com>, size=3, sha256='ab', "
        "format='fanferro')"
    )
    assert "url=None" in repr(fanferro.PayloadPointer("b", "k", None, 3, None, "aws_extended"))
    outgoing = fanferro.OutgoingMessage(
        {"card": "secret"}, type="orders.paid", attributes={"tenant": "acme"}, headers={"ssn": "secret"}, id="m-1"
    )
    assert repr(outgoing) == (
        "OutgoingMessage(<dict>, type='orders.paid', id='m-1', attributes=['tenant'], headers=['ssn'])"
    )
    assert "secret" not in repr(fanferro.BatchFailure(0, outgoing, ValueError("x")))
    peeked = fanferro.PeekedMessage(
        sqs_message_id="s-1",
        body='{"card": "secret"}',
        raw_attributes={"tenant": fanferro.AttributeValue.string("acme")},
        receive_count=1,
        sent_at=None,
        first_received_at=None,
        group_id=None,
        deduplication_id=None,
        sequence_number=None,
        trace_header=None,
        dead_letter_source_arn=None,
        source=None,
    )
    assert "secret" not in repr(peeked)
    assert "acme" not in repr(peeked)
    expected = "PeekedMessage(sqs_message_id='s-1', body=<18 characters>, raw_attributes=['tenant'], receive_count=1"
    assert repr(peeked).startswith(expected)


@pytest.mark.parametrize(
    ("endpoint", "shown"),
    [
        ("http://localhost:4566", "http://localhost:4566"),
        ("https://user:hidden@proxy.example:8443/aws?key=hidden#hidden", "https://proxy.example:8443/aws"),
        ("http://127.0.0.1:9/?token=hidden@hidden", "http://127.0.0.1:9/"),
    ],
)
def test_clients_show_no_password_of_their_endpoint(endpoint: str, shown: str) -> None:
    assert repr(fanferro.Client(endpoint_url=endpoint)) == f"Client(backend={shown!r}, region=None)"


HIDDEN_ENDPOINTS = [
    "user:hidden@127.0.0.1",
    "http://user:hidden@127.0.0.1:9\n",
    "http://user:hidden hidden@127.0.0.1:9",
    "http://user:hidden/hidden@127.0.0.1:9",
    "http://user:12/hidden@127.0.0.1:9",
    "http://user:hidden?hidden@127.0.0.1:9",
]


@pytest.mark.parametrize("endpoint", HIDDEN_ENDPOINTS)
def test_an_endpoint_the_sdk_cannot_read_is_not_quoted(endpoint: str) -> None:
    # The AWS SDK quoted it in an error that looked like one of the network, so it was tried again and logged.
    with pytest.raises(fanferro.ConfigurationError) as caught:
        fanferro.Client(endpoint_url=endpoint)
    assert "hidden" not in str(caught.value)


@pytest.mark.parametrize("variable", ["AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_SQS"])
@pytest.mark.parametrize("endpoint", HIDDEN_ENDPOINTS)
async def test_an_endpoint_of_the_environment_that_is_no_url_is_not_quoted(
    endpoint: str, variable: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv(variable, endpoint)
    monkeypatch.setenv("AWS_ENDPOINT_URL_STS", endpoint)  # not used, so no harm
    with pytest.raises(
        fanferro.FanferroError, match=r"AWS_ENDPOINT_URL_SQS or .* profile: no http:// or https:// URL"
    ) as caught:
        await _send(fanferro.Client(**_OFFLINE))
    assert "hidden" not in f"{caught.value} {caplog.text}"


async def test_an_endpoint_of_the_profile_that_is_no_url_is_not_quoted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = tmp_path / "config"
    config.write_text("[default]\nendpoint_url = user:hidden@127.0.0.1\n")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config))
    with pytest.raises(fanferro.FanferroError, match=r"endpoint_url of the AWS profile: no http://") as caught:
        await _send(fanferro.Client(**_OFFLINE))
    assert "hidden" not in str(caught.value)


@pytest.mark.parametrize("by_variable", [False, True])
async def test_the_query_of_an_endpoint_is_left_out(by_variable: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    # S3's client refused it with an error that quoted it, where SQS's left it out.
    endpoint = "http://user:hidden@127.0.0.1:9/aws?token=hidden#hidden"
    if by_variable:
        monkeypatch.setenv("AWS_ENDPOINT_URL", endpoint)
    client = fanferro.Client(
        **_OFFLINE,
        endpoint_url=None if by_variable else endpoint,
        large_payloads=fanferro.LargePayloads("payloads", threshold=1),
    )
    with pytest.raises(fanferro.FanferroError, match=r"s3:PutObject failed \(network\)") as caught:
        await _send(client)
    assert "hidden" not in str(caught.value)


async def test_assumed_queue_urls_hold_no_password() -> None:
    async with fanferro.Client(**_OFFLINE, endpoint_url="http://user:hidden@127.0.0.1:9/") as client:
        info = await client.queue("work").resolve()
    assert info.url == "http://127.0.0.1:9/123456789012/work"


_OFFLINE: fanferro.ClientOptions = {
    "region": "eu-west-1",
    "account_id": "123456789012",
    "credentials": fanferro.Credentials("key", "secret"),
    "aws_retry": fanferro.AwsRetry(max_attempts=1),
    "provisioning": fanferro.Provisioning.assume(),
}


async def _send(client: fanferro.Client) -> None:
    async with client:
        await client.queue(url="https://sqs.eu-west-1.amazonaws.com/123456789012/work").send(b"x")
