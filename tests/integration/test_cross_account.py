"""Topics and queues of two accounts: who may subscribe, what a queue's policy lets SNS deliver, and confirmations.

What AWS documents in "Sending Amazon SNS messages to an Amazon SQS queue in a different account". MiniStack
evaluates policies with ``AUTH=true`` and does not ask an SQS queue's owner to confirm a subscription, so the
tests of confirmations run on the memory broker alone (docs/parity X1-X5).
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Callable
from typing import Any

import pytest

import fanferro
from fanferro.testing import consume_until, drain, memory_client, peek

OWN, PARTNER = "111111111111", "222222222222"

type AccountClient = Callable[..., fanferro.Client]


def allowing(principal: dict[str, str], action: str | list[str], **condition: dict[str, str]) -> dict[str, Any]:
    """A policy of one statement."""
    statement = {"Effect": "Allow", "Principal": principal, "Action": action, "Resource": "*"}
    return {"Version": "2012-10-17", "Statement": [statement | ({"Condition": condition} if condition else {})]}


def letting_subscribe(*actions: str) -> fanferro.TopicAttributes:
    return fanferro.TopicAttributes(policy=allowing({"AWS": OWN}, ["sns:Subscribe", *actions]))


def from_topic(arn: str) -> fanferro.QueueAttributes:
    """What the queue's owner writes into its policy."""
    policy = allowing({"Service": "sns.amazonaws.com"}, "sqs:SendMessage", ArnEquals={"aws:SourceArn": arn})
    return fanferro.QueueAttributes(policy=policy)


@pytest.fixture(params=["memory", pytest.param("ministack", marks=pytest.mark.e2e)])
async def account_client(request: pytest.FixtureRequest) -> AsyncIterator[AccountClient]:
    """Creates clients of an account, on one broker or one MiniStack that evaluates policies."""
    broker = fanferro.MemoryBroker(account_id=OWN)
    endpoint = request.getfixturevalue("ministack_with_policies") if request.param == "ministack" else None
    clients: list[fanferro.Client] = []

    def create(account: str) -> fanferro.Client:
        if endpoint is None:
            client = memory_client(broker=broker, account_id=account)
        else:
            client = fanferro.Client(
                region="us-east-1",
                endpoint_url=endpoint,
                credentials=fanferro.Credentials(account, "test"),
                account_id=account,
                provisioning=fanferro.Provisioning.ensure(),
                verify_sns_signatures=False,
            )
        clients.append(client)
        return client

    yield create
    for client in clients:
        await client.close()


async def test_a_queues_owner_subscribes_it_to_a_partners_topic(
    account_client: AccountClient, name: Callable[[str], str]
) -> None:
    own, partner = account_client(OWN), account_client(PARTNER)
    announced = partner.topic(name("orders"), attributes=letting_subscribe())
    arn = (await announced.resolve()).arn
    queue = own.queue(name("work"))
    # sns:Subscribe is all the policy AWS documents allows: the topic cannot be looked up.
    topic = own.topic(arn=arn, provisioning=fanferro.Provisioning.assume())
    subscription = own.subscription(topic, queue)
    assert (await subscription.resolve()).arn.startswith(arn)
    await announced.publish({"id": 1})
    assert [message.json() for message in await drain(queue)] == [{"id": 1}]

    # The next start finds the subscription.
    again = account_client(OWN)
    found = again.subscription(again.topic(arn=arn, provisioning=topic.provisioning), again.queue(queue.name))
    assert (await found.resolve()).arn == (await subscription.resolve()).arn
    assert found.last_report is not None
    assert (found.last_report.status, found.last_report.actions) == ("found", ())


async def test_a_topic_that_does_not_let_an_account_subscribe_refuses_it(
    account_client: AccountClient, name: Callable[[str], str]
) -> None:
    own, partner = account_client(OWN), account_client(PARTNER)
    arn = (await partner.topic(name("orders")).resolve()).arn
    topic = own.topic(arn=arn, provisioning=fanferro.Provisioning.assume())
    with pytest.raises(fanferro.ProvisioningError, match="allow sns:Subscribe") as raised:
        await own.subscription(topic, own.queue(name("work"))).resolve()
    assert isinstance(raised.value.report.error, fanferro.AccessDeniedError)


@pytest.mark.parametrize("owner", [OWN, PARTNER])
async def test_sns_drops_what_the_queue_policy_does_not_allow(
    account_client: AccountClient, name: Callable[[str], str], owner: str
) -> None:
    # Also for a topic of the queue's own account: manage_queue_policy=False leaves it to someone else.
    own, publisher = account_client(OWN), account_client(owner)
    attributes = letting_subscribe("sns:ListSubscriptionsByTopic", "sns:GetTopicAttributes")
    topic = publisher.topic(name("orders"), attributes=attributes)
    arn = (await topic.resolve()).arn
    queue = own.queue(name("work"))
    await own.subscription(own.topic(arn=arn), queue, manage_queue_policy=False).resolve()
    await topic.publish({"id": 1})  # the publisher does not hear of it
    assert await drain(queue) == []

    # Verifying reports what is missing, and changes nothing.
    checker = account_client(OWN)
    existing = fanferro.Provisioning.existing()
    topic_there, queue_there = checker.topic(arn=arn, provisioning=existing), checker.queue(queue.name)
    checked = checker.subscription(topic_there, queue_there, provisioning=existing)
    await checked.resolve()
    assert checked.last_report is not None
    assert [drift.attribute for drift in checked.last_report.drift] == [f"QueuePolicy({(await queue.resolve()).arn})"]
    await topic.publish({"id": 2})
    assert await drain(queue) == []

    granting = account_client(OWN)
    await granting.subscription(granting.topic(arn=arn), granting.queue(queue.name)).resolve()
    await topic.publish({"id": 3})
    assert [message.json() for message in await drain(queue)] == [{"id": 3}]


async def test_a_partner_subscribes_the_queue_and_its_owner_confirms(name: Callable[[str], str]) -> None:
    broker = fanferro.MemoryBroker(account_id=OWN)
    own, partner = memory_client(broker=broker), memory_client(broker=broker, account_id=PARTNER)
    arn = f"arn:aws:sns:us-east-1:{PARTNER}:orders"
    assumed = fanferro.Provisioning.assume()
    # The queue's team lets the topic send, and expects the subscription that the topic's team makes.
    work = own.queue("work", attributes=from_topic(arn))
    own.subscription(own.topic(arn=arn, provisioning=assumed), work, provisioning=assumed)
    received: list[tuple[str | None, Any]] = []

    async def handle(message: fanferro.Message[Any]) -> None:
        received.append((message.topic_arn, message.json()))

    confirming = own.consumer(work, handle, wait_time=1, auto_confirm_subscriptions=True)
    confirmed: list[fanferro.Event] = []
    own.on("sns.subscription_confirmed", confirmed.append)

    # The topic's team, which cannot change the queue's policy.
    orders = partner.topic("orders")
    owned = partner.queue("work", owner_account_id=OWN, provisioning=assumed)
    subscription = partner.subscription(orders, owned, raw_message_delivery=False, manage_queue_policy=False)
    drifts: list[fanferro.Event] = []
    partner.on("resource.drift", drifts.append)
    async with own, partner:
        assert "PendingConfirmation" in str(drifts[0].fields["drift"])
        assert "auto_confirm_subscriptions=True" in drifts[0].message
        await orders.publish({"id": 1})  # before the confirmation: not delivered
        await consume_until(confirming, lambda: bool(confirmed))
        assert confirmed[0].fields["subscription_arn"] == (await subscription.resolve()).arn
        assert received == []
        # A notification signed as SNS signs it, which the consumer verifies.
        await orders.publish({"id": 2})
        await consume_until(confirming, lambda: bool(received))
        assert received == [(arn, {"id": 2})]

        await subscription.resolve(force=True)
        assert subscription.last_report is not None
        assert (subscription.last_report.status, subscription.last_report.drift) == ("found", ())
        await subscription.delete()
        await orders.publish({"id": 3})
        assert await peek(work) == []


async def test_a_confirmation_is_dropped_unless_the_consumer_confirms() -> None:
    broker = fanferro.MemoryBroker(account_id=OWN)
    own, partner = memory_client(broker=broker), memory_client(broker=broker, account_id=PARTNER)
    arn = f"arn:aws:sns:us-east-1:{PARTNER}:orders"
    work = own.queue("work", attributes=from_topic(arn))
    warnings: list[fanferro.Event] = []
    own.on("config.warning", warnings.append)
    existing = fanferro.Provisioning.existing()
    async with own, partner:
        await work.resolve()
        orders = partner.topic("orders")
        owned = partner.queue("work", owner_account_id=OWN, provisioning=fanferro.Provisioning.assume())
        await partner.subscription(orders, owned, manage_queue_policy=False).resolve()
        assert await drain(work) == []
        assert "enable auto_confirm_subscriptions" in warnings[0].message
        await orders.publish({"id": 1})
        assert await peek(work) == []

        # Looked up alone, SNS does not say the ARN, and does not delete it.
        other = memory_client(broker=broker, account_id=PARTNER, provisioning=existing)
        owned = other.queue("work", owner_account_id=OWN, provisioning=fanferro.Provisioning.assume())
        waiting = other.subscription(other.topic("orders"), owned, manage_queue_policy=False)
        assert (await waiting.resolve()).arn == ""
        with pytest.raises(fanferro.ConfigurationError, match="waits for the confirmation"):
            await waiting.delete()
        await other.close()


async def test_a_topics_owner_cannot_manage_the_policy_of_a_partners_queue() -> None:
    broker = fanferro.MemoryBroker(account_id=OWN)
    broker.create_queue("work")
    partner = memory_client(broker=broker, account_id=PARTNER)
    owned = partner.queue("work", owner_account_id=OWN, provisioning=fanferro.Provisioning.assume())
    with pytest.raises(fanferro.ProvisioningError, match="manage_queue_policy=False"):
        await partner.subscription(partner.topic("orders"), owned).resolve()
    await partner.close()


async def test_undeliverable_messages_go_to_the_subscriptions_dead_letter_queue() -> None:
    # MiniStack drops them.
    client = memory_client()
    topic, queue, undelivered = client.topic("orders"), client.queue("work"), client.queue("undelivered")
    client.subscription(topic, queue, dead_letter_queue=undelivered)
    async with client:
        await topic.publish({"id": 1})
        await queue.delete()
        await topic.publish({"id": 2})
        assert [json.loads(message.body) for message in await peek(undelivered)] == [{"id": 2}]


async def test_accounts_send_to_each_others_queues_as_their_policies_allow(
    account_client: AccountClient, name: Callable[[str], str]
) -> None:
    own, partner = account_client(OWN), account_client(PARTNER)
    assumed = fanferro.Provisioning.assume()
    actions = ["sqs:SendMessage", "sqs:GetQueueUrl", "sqs:GetQueueAttributes"]
    shared = fanferro.QueueAttributes(policy=allowing({"AWS": PARTNER}, actions))
    for attributes in (None, shared):
        queue = own.queue(name("work"), attributes=attributes)
        await queue.resolve()
        remote = partner.queue(queue.name, owner_account_id=OWN, provisioning=assumed)
        if attributes is None:
            with pytest.raises(fanferro.AccessDeniedError):
                await remote.send({"id": 1})
        else:
            await remote.send({"id": 1})
            assert [message.json() for message in await drain(queue)] == [{"id": 1}]


def test_the_broker_creates_resources_of_other_accounts() -> None:
    broker = fanferro.MemoryBroker(account_id=OWN)
    policy = json.dumps(allowing({"AWS": OWN}, "sns:Subscribe"))
    assert broker.create_topic("t", owner=PARTNER, attributes={"Policy": policy}).split(":")[4] == PARTNER
    assert broker.create_topic("t").split(":")[4] == OWN
    assert broker.create_queue("q", owner=PARTNER) == f"memory://us-east-1/{PARTNER}/q"
    assert broker.create_queue("q", attributes={"VisibilityTimeout": "5"}) == f"memory://us-east-1/{OWN}/q"
    with pytest.raises(fanferro.ValidationError, match="12 digits"):
        broker.create_queue("q", owner="partner")
    with pytest.raises(fanferro.AwsError, match="Policy"):
        broker.create_queue("other", attributes={"Policy": "{"})


async def test_a_memory_client_acts_as_its_account() -> None:
    client = memory_client(account_id=PARTNER)
    assert client.broker is not None
    assert (client.broker.account_id, await client.account()) == (PARTNER, PARTNER)
    assert (await client.queue("q").resolve()).arn == f"arn:aws:sqs:us-east-1:{PARTNER}:q"
    await client.close()
