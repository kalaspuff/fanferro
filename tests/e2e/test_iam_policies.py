"""The IAM permissions that the docs name are the ones that fanferro uses.

Every activity of the table in the provisioning guide runs behind ``tests/fault_proxy.py``, which writes down each call
of AWS's API. What a role calls must be in the rows of its activities, and what a row names must be called by a role
that has it from no other row. The other places that list permissions are compared with the same calls.

MiniStack grants everything, so this compares names: which action a call needs is AWS's (the `Service Authorization
Reference <https://docs.aws.amazon.com/service-authorization/latest/reference/>`_). What AWS asks for without a call of
its own, such as the permissions for keys, is written down here (``UNCALLED``).
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import json
import re
import urllib.request
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

import fanferro
from fanferro.idempotency import InMemoryIdempotencyStore, idempotent
from fanferro.outbox import InMemoryOutbox, OutboxRelay
from fanferro.testing import invoke_sqs_handler, wait_for
from tests.conftest import emulator_client
from tests.fault_proxy import Call, FaultProxy

pytestmark = pytest.mark.e2e

ROOT = Path(__file__).parents[2]
PROVISIONING = ROOT / "docs/guides/provisioning.md"

#: Operations that another action allows (a batch is allowed by the action for one).
ACTIONS = {"s3:HeadBucket": "s3:ListBucket"}
#: Anyone may.
FREE = {"sts:GetCallerIdentity"}

EXISTING, ASSUME = fanferro.Provisioning.existing(), fanferro.Provisioning.assume()

ACTION = re.compile(r"`((?:sqs|sns|s3|kms):[A-Za-z*]+)`")


def rows() -> dict[str, set[str]]:
    """The actions of each activity in the provisioning guide's table."""
    section = PROVISIONING.read_text("utf-8").split("\n## IAM permissions\n", 1)[1]
    cells = [line.strip("| ").split(" | ", 1) for line in section.splitlines() if line.startswith("| ")]
    return {activity: set(ACTION.findall(actions)) for activity, actions in cells[2:]}


def between(path: str, start: str, end: str) -> str:
    text = (ROOT / path).read_text("utf-8")
    begin = text.index(start)
    return text[begin : text.index(end, begin)]


def actions(call: Call) -> set[str]:
    """What a caller must be allowed for ``call``."""
    if call.operation in FREE:
        return set()
    found = {ACTIONS.get(call.operation, call.operation.removesuffix("Batch"))}
    fields = " ".join(call.fields)
    if call.operation == "sqs:CreateQueue" and "tags" in fields:
        found.add("sqs:TagQueue")
    if call.operation == "sns:CreateTopic" and "Tags" in fields:
        found.add("sns:TagResource")
    return found


@dataclass
class Role:
    """A client of its own behind a proxy, and one that nothing watches."""

    endpoint: str
    proxy: FaultProxy
    client: fanferro.Client
    direct: fanferro.Client
    name: Callable[[str], str]
    parts: dict[str, set[str]] = field(default_factory=dict)

    def called(self, since: int = 0, *, by: Callable[[Call], bool] = lambda call: True) -> set[str]:
        calls = [call for call in list(self.proxy.calls)[since:] if by(call)]
        return set[str]().union(*map(actions, calls))

    def about(self, queue: str) -> set[str]:
        """What was called for one queue."""
        named = (queue, f"/{queue}")
        return self.called(
            by=lambda call: str(call.fields.get("QueueUrl", call.fields.get("QueueName", ""))).endswith(named)
        )

    @contextlib.contextmanager
    def part(self, name: str) -> Any:
        since = len(self.proxy.calls)
        yield
        self.parts[name] = self.called(since)

    def queue(self, client: fanferro.Client, **options: Any) -> fanferro.Queue:
        return client.queue(self.name("q"), dead_letter=fanferro.DeadLetterQueue(self.name("dlq")), **options)


type Scenario = Callable[[Role], Awaitable[None]]


async def _publish(role: Role) -> None:
    topic, queue = role.client.topic(role.name("t")), role.queue(role.client)
    await role.direct.provision(role.direct.topic(topic.name), role.queue(role.direct))
    async with role.client:
        await topic.publish({"n": 1})
        await topic.publish_batch([{"n": 1}, {"n": 2}])
        await queue.send({"n": 1})
        await queue.send_batch([{"n": 1}, {"n": 2}])


async def _relay(role: Role) -> None:
    topic, queue = role.client.topic(role.name("t")), role.queue(role.client)
    await role.direct.provision(role.direct.topic(topic.name), role.queue(role.direct))
    outbox = InMemoryOutbox()
    async with role.client:
        for n in range(3):
            outbox.add(await topic.prepare({"n": n}))
            outbox.add(await queue.prepare({"n": n}))
        await OutboxRelay(role.client, outbox).run_once()
    assert len(outbox.published) == 6


def _verdicts() -> tuple[collections.Counter[str], Callable[[fanferro.Message[Any]], Awaitable[None]]]:
    """A handler that does with a message what its body says, and how often it saw each."""
    seen = collections.Counter[str]()

    async def handle(message: fanferro.Message[Any]) -> None:
        verdict = message.body["do"]
        seen[verdict] += 1
        if verdict in ("retry", "requeue") and seen[verdict] == 1:
            raise fanferro.Retry(delay=0) if verdict == "retry" else fanferro.Requeue(delay=0)
        if verdict == "reject":
            raise fanferro.Reject("no")
        if verdict in ("slow", "hang"):
            await asyncio.sleep(2 if verdict == "slow" else 60)

    return seen, handle


async def _consume(role: Role) -> None:
    """Acks, retries, extends, dead-letters and hands back; then stops with work in hand."""
    direct, queue = role.queue(role.direct), role.queue(role.client)
    await role.direct.provision(direct)
    seen, handle = _verdicts()
    store = InMemoryIdempotencyStore()
    await store.claim(f"{queue.name}:claimed", lock_ttl=2)  # by another worker: this one goes back as a copy
    consumer = role.client.consumer(
        queue,
        handle,
        wait_time=1,
        visibility_timeout=5,
        concurrency=3,
        prefetch=5,
        heartbeat=fanferro.Heartbeat(interval=0.5),
        middleware=[idempotent(store, retry_delay=1)],
        shutdown=fanferro.ShutdownPolicy(drain_timeout=0.1, cancel_timeout=1),
    )
    async with role.client:
        await consumer.start()
        for verdict in ("ack", "retry", "requeue", "reject", "slow"):
            await direct.send({"do": verdict})
        await direct.send({"do": "claimed"}, id="claimed")
        await wait_for(lambda: len(seen) == 6 and seen["retry"] == seen["requeue"] == 2, timeout=30)
        await wait_for(lambda: consumer.stats().engine.in_flight == 0, timeout=30)
        await direct.send_batch([{"do": "hang"} for _ in range(8)])
        await wait_for(lambda: seen["hang"] == 3, timeout=30)
        await consumer.stop()

        async def ack(message: fanferro.Message[Any]) -> None: ...

        await role.client.consumer(queue, ack, wait_time=1).run_until_idle(timeout=30)


async def _lambda(role: Role) -> None:
    direct, queue = role.queue(role.direct), role.queue(role.client)
    await role.direct.provision(direct)
    seen, handle = _verdicts()
    store = InMemoryIdempotencyStore()
    await store.claim(f"{queue.name}:claimed", lock_ttl=2)
    router = fanferro.Router()
    router.default(handle)
    handler = fanferro.aws_lambda.sqs_handler(
        role.client, router, queue=queue, middleware=[idempotent(store, retry_delay=1)]
    )
    for verdict in ("ack", "retry", "requeue", "reject"):
        await direct.send({"do": verdict})
    await direct.send({"do": "claimed"}, id="claimed")
    async with asyncio.timeout(30):
        while len(seen) < 5 or seen["retry"] + seen["requeue"] < 4:
            await invoke_sqs_handler(handler, direct, wait_time=1)


async def _provision(role: Role) -> None:
    for tag, seconds, kind in (("a", 30, "placed"), ("b", 40, "paid")):  # creates them, then changes everything
        async with emulator_client(role.proxy.url) as client:
            topic = client.topic(
                role.name("t"), tags={"team": tag}, attributes=fanferro.TopicAttributes(display_name=tag)
            )
            attributes = fanferro.QueueAttributes(visibility_timeout=seconds)
            queue = role.queue(client, tags={"team": tag}, attributes=attributes)
            client.subscription(topic, queue, filter_policy={"kind": [kind]})
            await client.provision()


async def _verify(role: Role) -> None:
    for client in (role.direct, role.client):
        topic = client.topic(role.name("t"), tags={"team": "a"})
        client.subscription(topic, role.queue(client, tags={"team": "a"}))
        await client.provision()


async def _dead_letters(role: Role) -> None:
    source = role.queue(role.direct)
    await role.direct.provision(source)

    async def reject(message: fanferro.Message[Any]) -> None:
        raise fanferro.Reject("no")

    consumer = role.direct.consumer(source, reject, wait_time=1)
    await consumer.start()
    await source.send_batch([fanferro.OutgoingMessage({"n": n}, type="a" if n % 2 else "b") for n in range(6)])
    await wait_for(lambda: consumer.stats().engine.messages_dead_lettered == 6, timeout=30)
    await consumer.stop()
    dead = role.client.queue(role.name("dlq"))
    with role.part("peek"):
        assert await dead.peek(limit=2)
    with role.part("delete"):
        assert (await dead.delete_messages(types=["b"])).deleted == 3
    with role.part("redrive"):
        assert (await dead.redrive()).moved == 3


async def _offload(role: Role) -> None:
    """The consumer downloads by a presigned URL, which leads through the publisher's proxy and has its permissions."""
    source = role.queue(role.direct)
    await role.direct.provision(source)
    async with role.client:
        await role.queue(role.client).send({"do": "ack"})
    seen, handle = _verdicts()
    fetch = fanferro.PayloadFetch(prefer="url", allowed_url_hosts=["127.0.0.1"], allow_http=True)
    async with emulator_client(role.endpoint, provisioning=EXISTING, payload_fetch=fetch) as reader:
        consumer = reader.consumer(role.queue(reader), handle, wait_time=1)
        await consumer.start()
        await wait_for(lambda: seen["ack"] == 1, timeout=30)
        await consumer.stop()


async def _fetch(role: Role) -> None:
    source = role.queue(role.direct)
    await role.direct.provision(source)
    seen, handle = _verdicts()
    consumer = role.client.consumer(role.queue(role.client), handle, wait_time=1, delete_offloaded_payloads=True)
    await consumer.start()
    await source.send({"do": "ack"})
    await wait_for(lambda: seen["ack"] == 1 and bool(role.proxy.of("s3:DeleteObject")), timeout=30)
    await consumer.stop()


async def _bucket(role: Role) -> None:
    for owner in (None, "222222222222"):  # one that S3 denies: then S3 is asked where the bucket is
        payloads = fanferro.LargePayloads(bucket=role.name("bucket"), create_bucket=True, bucket_owner=owner)
        async with emulator_client(role.proxy.url, auto_provision=False, large_payloads=payloads) as client:
            with contextlib.suppress(fanferro.FanferroError):
                await client.provision()


async def _confirm(role: Role) -> None:
    queue = role.queue(role.client)
    await role.direct.provision(role.queue(role.direct))
    arn = f"arn:aws:sns:us-east-1:222222222222:{role.name('t')}"
    role.client.subscription(role.client.topic(arn=arn, provisioning=ASSUME), queue, provisioning=ASSUME)
    request = {
        "Type": "SubscriptionConfirmation",
        "MessageId": "165545c9-2a5c-472c-8df2-7ff2be2b3b1b",
        "Token": "token",
        "TopicArn": arn,
        "Message": "You have chosen to subscribe",
        "SubscribeURL": "https://sns.us-east-1.amazonaws.com/?Action=ConfirmSubscription",
        "Timestamp": "2026-01-01T00:00:00.000Z",
        "SignatureVersion": "1",
        "Signature": "x",
        "SigningCertURL": "https://sns.us-east-1.amazonaws.com/x.pem",
    }
    # As SNS sends it: without the attributes of a message that fanferro published.
    url = (await role.queue(role.direct).resolve()).url
    headers = {"X-Amz-Target": "AmazonSQS.SendMessage", "Content-Type": "application/x-amz-json-1.0"}
    body = json.dumps({"QueueUrl": url, "MessageBody": json.dumps(request)}).encode()
    sending = urllib.request.Request(role.endpoint, data=body, headers=headers)
    await asyncio.to_thread(urllib.request.urlopen, sending)
    _, handle = _verdicts()
    consumer = role.client.consumer(queue, handle, wait_time=1, auto_confirm_subscriptions=True)
    await consumer.start()
    await wait_for(lambda: bool(role.proxy.of("sns:ConfirmSubscription")), timeout=30)
    await consumer.stop()


async def _tear_down(role: Role) -> None:
    for client in (role.direct, role.client):
        topic, queue = client.topic(role.name("t")), role.queue(client)
        subscription = client.subscription(topic, queue, provisioning=EXISTING if client is role.client else None)
        if client is role.direct:
            await client.provision()
    await queue.purge()
    await subscription.delete()
    await queue.prune_topic_permissions()
    await queue.delete()
    await topic.delete()


LOOK_UP, PUBLISH, SEND, CONSUME = "Look up what the client declares", "Publish to a topic", "Send to a queue", "Consume"
SEND_BACK, DEAD_LETTERS, CREATE = "Dead-letter / requeue", "Peek into, redrive or delete", "Create / update"
OFFLOAD, FETCH, BUCKET = "Offload large payloads", "Fetch large payloads", "Payload bucket"
CONFIRM, TEAR_DOWN = "Confirm subscriptions", "Teardown helpers"
KEYS = "Keys of your own, on the key: to "

#: What AWS asks for without a call of its own. S3 tells a missing object from a forbidden one only to who may list the
#: bucket; for a presigned URL that is who signed it.
UNCALLED = {
    OFFLOAD: {"s3:ListBucket"},
    FETCH: {"s3:ListBucket"},
    KEYS + "publish": {"kms:GenerateDataKey", "kms:Decrypt"},
    KEYS + "receive": {"kms:Decrypt"},
    KEYS + "offload": {"kms:GenerateDataKey", "kms:Decrypt"},
}

#: What runs, with which options, and the rows of the table that its role would be given.
SCENARIOS: dict[str, tuple[Scenario, dict[str, Any], tuple[str, ...]]] = {
    "publisher": (_publish, {}, (LOOK_UP, PUBLISH, SEND)),
    "publisher that looks nothing up": (_publish, {"provisioning": ASSUME}, (PUBLISH, SEND)),
    "relay": (_relay, {}, (LOOK_UP, PUBLISH, SEND)),
    "consumer": (_consume, {}, (LOOK_UP, CONSUME, SEND_BACK)),
    "consumer that looks nothing up": (_consume, {"provisioning": ASSUME}, (CONSUME, SEND_BACK)),
    "function": (_lambda, {}, (LOOK_UP, CONSUME, SEND_BACK)),
    "verifier": (_verify, {}, (LOOK_UP,)),
    "provisioner": (_provision, {}, (LOOK_UP, CREATE)),
    "operator": (_dead_letters, {}, (LOOK_UP, DEAD_LETTERS)),
    "operator that looks nothing up": (_dead_letters, {"provisioning": ASSUME}, (DEAD_LETTERS,)),
    "offloading publisher": (_offload, {"large_payloads": True}, (LOOK_UP, SEND, OFFLOAD)),
    "fetching consumer": (_fetch, {"large_payloads": True}, (LOOK_UP, CONSUME, FETCH)),
    "bucket": (_bucket, {}, (BUCKET,)),
    "confirming consumer": (_confirm, {}, (LOOK_UP, CONSUME, CONFIRM)),
    "teardown": (_tear_down, {}, (LOOK_UP, TEAR_DOWN)),
    "teardown that looks nothing up": (_tear_down, {"provisioning": ASSUME}, (TEAR_DOWN,)),
}


async def _play(endpoint: str, name: Callable[[str], str], scenario: str) -> Role:
    """Runs a scenario with a client of its own: what its proxy saw."""
    run, options, _ = SCENARIOS[scenario]
    options = {"provisioning": EXISTING} | options
    names: dict[str, str] = {}
    async with contextlib.AsyncExitStack() as stack:
        large: dict[str, Any] = {}
        if options.pop("large_payloads", False):
            bucket = name("bucket")
            large = {"large_payloads": fanferro.LargePayloads(bucket=bucket, always=True, create_bucket=True)}
            await emulator_client(endpoint, **large).provision()
            options["large_payloads"] = fanferro.LargePayloads(bucket=bucket, always=True, reference="both")
        proxy = FaultProxy(endpoint)
        stack.push_async_callback(asyncio.to_thread, proxy.close)
        direct = await stack.enter_async_context(emulator_client(endpoint, auto_provision=False, **large))
        client = emulator_client(proxy.url, auto_provision=options["provisioning"] is not ASSUME, **options)
        stack.push_async_callback(client.close)
        role = Role(endpoint, proxy, client, direct, lambda kind: names.setdefault(kind, name(kind)))
        await run(role)
        await client.close()  # what a shutdown calls counts, too
        return role


async def test_the_docs_name_the_permissions_that_are_used(ministack_endpoint: str, name: Callable[[str], str]) -> None:
    # One test, as the scenarios take seconds, and all at once, as they mostly wait.
    done = await asyncio.gather(*(_play(ministack_endpoint, name, scenario) for scenario in SCENARIOS))
    played = dict(zip(SCENARIOS, done, strict=True))
    _check_the_table(played)
    _check_the_environment(played)
    usage = (
        "python/fanferro/AGENT_GUIDE.md",
        "besides the event source mapping's `sqs:ReceiveMessage`",
        "On a FIFO queue",
    )
    _check_the_function(played["function"], *usage)
    guide = ("docs/guides/deployment.md", "* Besides what the event source mapping needs", "\n* Test functions with")
    _check_the_function(played["function"], *guide)
    _check_the_dead_letter_tools(played["operator"])


def _check_the_table(played: dict[str, Role]) -> None:
    table = rows()

    def row(start: str) -> str:
        (activity,) = [activity for activity in table if activity.startswith(start)]
        return activity

    used: dict[str, set[str]] = {activity: set() for activity in table}
    for scenario, role in played.items():
        given = [row(start) for start in SCENARIOS[scenario][2]]
        called = role.called()
        missing = called - set[str]().union(*(table[activity] for activity in given))
        assert not missing, f"{scenario}: {sorted(missing)} is called, and none of the rows {given} names it"
        for activity in given:
            # Another role may call the same: without this, one that the proxy saw nothing of would go unnoticed.
            assert called & table[activity], f"{scenario}: it calls nothing that the row {activity!r} names"
            others = set[str]().union(*(table[other] for other in given if other != activity))
            used[activity] |= called - others
    uncalled = {row(start): actions for start, actions in UNCALLED.items()}
    for activity, granted in table.items():
        needed = uncalled.get(activity, set())
        assert needed <= granted, f"{activity}: {sorted(needed - granted)} is missing"
        idle = granted - used[activity] - needed
        assert not idle, f"{activity}: {sorted(idle)} is named, but no role that has it from this row alone calls it"


def _check_the_environment(played: dict[str, Role]) -> None:
    """The JSON of the deployment guide: a role that publishes, consumes and looks resources up."""
    text = between("docs/guides/deployment.md", '{\n  "Version": "2012-10-17"', "\n```")
    granted = {action for statement in json.loads(text)["Statement"] for action in statement["Action"]}
    called = [played[scenario].called() for scenario in ("publisher", "relay", "consumer", "verifier")]
    assert granted == set[str]().union(*called)


def _check_the_function(role: Role, path: str, start: str, end: str) -> None:
    text = between(path, start, end)
    before, dead_letter = re.split(r"(?=`sqs:SendMessage`)", text, maxsplit=1)
    on_dead_letter_queue, rest = dead_letter.split("on the dead-letter queue", 1)
    mapping = {"sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"}
    on_queue = set(ACTION.findall(before)) | set(ACTION.findall(rest.split("`s3:", 1)[0]))
    assert mapping <= on_queue
    assert role.about(role.name("q")) | mapping == on_queue
    assert role.about(role.name("dlq")) == set(ACTION.findall(on_dead_letter_queue))
    assert {"kms:Decrypt", "kms:GenerateDataKey", "s3:GetObject"} <= set(ACTION.findall(text))


def _check_the_dead_letter_tools(role: Role) -> None:
    text = between("docs/guides/failure-handling.md", "Peek, redrive and delete are built on", "\n\n")
    assert set(ACTION.findall(text)) == role.called()
    looked_up = {"sqs:GetQueueUrl", "sqs:GetQueueAttributes"}
    assert role.parts["peek"] - looked_up == {"sqs:ReceiveMessage", "sqs:ChangeMessageVisibility"}
    assert role.parts["delete"] - looked_up == role.parts["peek"] - looked_up | {"sqs:DeleteMessage"}
    # It moved every message; those that it leaves, it hands back.
    assert role.parts["redrive"] - looked_up == {"sqs:ReceiveMessage", "sqs:SendMessage", "sqs:DeleteMessage"}
