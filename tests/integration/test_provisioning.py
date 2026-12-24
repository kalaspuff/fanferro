from __future__ import annotations

import asyncio
import hashlib
import json
from typing import Any

import pytest

import fanferro
from fanferro.testing import drain, wait_for
from tests.conftest import ClientFactory
from tests.helpers import OrderCreated

EXISTING = fanferro.Provisioning.existing()


async def test_missing_resources_raise_by_default(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory(provisioning=EXISTING)
    queue = client.queue(name("missing"))
    with pytest.raises(fanferro.ProvisioningError) as raised:
        await queue.send({"x": 1})
    assert raised.value.report.status == "missing"
    assert "does not exist" in str(raised.value)
    with pytest.raises(fanferro.ProvisioningError):
        async with client:
            pass


async def test_log_mode_and_lazy_recovery(client_factory: ClientFactory, name: Any) -> None:
    events: list[fanferro.Event] = []
    client = client_factory(provisioning=fanferro.Provisioning(on_missing="log"))
    client.on("resource.missing", events.append)
    queue_name = name("later")
    queue = client.queue(queue_name)
    async with client:
        assert len(events) == 1, "entering the client provisions declared resources"
        outcomes = await client.provision()
        assert isinstance(outcomes[0], fanferro.ResourceUnavailableError)
        assert len(events) == 2
        with pytest.raises(fanferro.ResourceUnavailableError):
            await queue.send({"x": 1})
        creator = client_factory()
        await creator.queue(queue_name).resolve()
        info = await queue.resolve(force=True)
        assert info.name == queue_name
        await queue.send({"x": 1})


async def test_fallback(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory(provisioning=EXISTING)
    fallback_queue = client.queue(name("fallback"), provisioning=fanferro.Provisioning.ensure())
    failures: list[fanferro.ProvisioningFailure] = []

    async def use_fallback(failure: fanferro.ProvisioningFailure) -> fanferro.QueueInfo:
        failures.append(failure)
        return await fallback_queue.resolve()

    primary = client.queue(
        name("primary"), provisioning=fanferro.Provisioning(on_missing=fanferro.Fallback(use_fallback))
    )
    async with client:
        await primary.send(OrderCreated(order_id=1))
        messages = await drain(fallback_queue)
    assert failures[0].reason == "missing"
    assert [m.json()["order_id"] for m in messages] == [1]


async def test_drift_detection_and_repair(client_factory: ClientFactory, name: Any) -> None:
    queue_name = name("drift")
    owner = client_factory()
    await owner.queue(queue_name, attributes=fanferro.QueueAttributes(visibility_timeout=30)).resolve()

    drifted: list[fanferro.Event] = []
    observer = client_factory(provisioning=fanferro.Provisioning(on_drift="log"))
    observer.on("resource.drift", drifted.append)
    info = await observer.queue(queue_name, attributes=fanferro.QueueAttributes(visibility_timeout=45)).resolve()
    assert info.visibility_timeout == 30
    assert len(drifted) == 1
    assert "VisibilityTimeout" in str(drifted[0].fields["drift"])

    strict = client_factory(provisioning=fanferro.Provisioning(on_drift="raise"))
    with pytest.raises(fanferro.ProvisioningError) as raised:
        await strict.queue(queue_name, attributes=fanferro.QueueAttributes(visibility_timeout=45)).resolve()
    assert raised.value.report.drift[0].attribute == "VisibilityTimeout"

    fixer = client_factory(provisioning=fanferro.Provisioning.ensure())
    fixed = await fixer.queue(queue_name, attributes=fanferro.QueueAttributes(visibility_timeout=45)).resolve()
    assert fixed.visibility_timeout == 45
    queue = fixer.queue(queue_name)
    assert queue.last_report is not None
    assert queue.last_report.status == "updated"


async def test_dead_letter_queue_wiring(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("work"), dead_letter=fanferro.DeadLetterQueue(f"{name('work')}-dlq", max_receive_count=4))
    async with client:
        info = await queue.resolve()
        assert queue.dead_letter_queue is not None
        dlq = await queue.dead_letter_queue.resolve()
    assert info.redrive_policy is not None
    assert info.redrive_policy["deadLetterTargetArn"] == dlq.arn
    assert int(info.redrive_policy["maxReceiveCount"]) == 4
    assert dlq.attributes["MessageRetentionPeriod"] == "1209600"


async def test_fifo_resources(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    topic = client.topic(
        f"{name('fifo-topic')}.fifo", attributes=fanferro.TopicAttributes(content_based_deduplication=True)
    )
    queue = client.queue(f"{name('fifo-queue')}.fifo")
    client.subscription(topic, queue)
    async with client:
        topic_info = await topic.resolve()
        assert topic_info.fifo
        assert topic_info.content_based_deduplication
        await topic.publish(OrderCreated(order_id=1), group_id="g")
        messages = await drain(queue)
    assert messages[0].group_id == "g"
    with pytest.raises(fanferro.ConfigurationError):
        client.queue(name("mixed"), dead_letter=fanferro.DeadLetterQueue("dlq.fifo"))


async def test_a_cancelled_resolution_is_not_a_failure(memory_client: fanferro.Client, name: Any) -> None:
    # A publish cancelled while its queue was being looked up (a request timeout, a client that went
    # away): the next publishes must look the queue up again instead of failing for a while.
    queue = memory_client.queue(name("cancelled"), provisioning=fanferro.Provisioning.create_missing())
    lookup = queue._provision
    looking_up = asyncio.Event()

    async def slow_lookup() -> Any:
        looking_up.set()
        await asyncio.sleep(0.5)
        return await lookup()

    queue._provision = slow_lookup  # type: ignore[method-assign]
    sending = asyncio.ensure_future(queue.send({"n": 1}))
    await looking_up.wait()
    sending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await sending
    await queue.send({"n": 2})
    assert (await queue.approximate_count()).visible == 1


async def test_assume_mode(client_factory: ClientFactory, name: Any, backend: str) -> None:
    queue_name = name("assumed")
    creator = client_factory()
    await creator.queue(queue_name).resolve()
    client = client_factory(provisioning=fanferro.Provisioning.assume())
    queue = client.queue(queue_name)
    info = await queue.resolve()
    assert queue.last_report is not None
    assert queue.last_report.status == "assumed"
    assert info.name == queue_name
    await queue.send({"x": 1})
    assert len(await drain(queue)) == 1


async def test_assumed_subscriptions_are_not_looked_up(client_factory: ClientFactory, name: Any) -> None:
    # assume() makes no API calls: a subscription managed elsewhere (or one the credentials may not
    # list) must not fail the consumer that declares it.
    topic_name, queue_name = name("assumed-topic"), name("assumed-sub")
    creator = client_factory()
    await creator.topic(topic_name).resolve()
    await creator.queue(queue_name).resolve()
    client = client_factory(provisioning=fanferro.Provisioning.assume())
    queue = client.queue(queue_name)
    subscription = client.subscription(client.topic(topic_name), queue)

    async def handle(message: fanferro.Message[bytes]) -> None:
        pass

    consumer = client.consumer(queue, handle, wait_time=1)
    async with client:
        await consumer.start()
        await consumer.stop()
    assert subscription.last_report is not None
    assert subscription.last_report.status == "assumed"
    assert subscription.last_report.actions == ()
    with pytest.raises(fanferro.ConfigurationError, match=r"assumed .* ARN is unknown"):
        await subscription.delete()


async def test_tags_and_attributes(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(
        name("tagged"),
        attributes=fanferro.QueueAttributes(
            visibility_timeout=60, message_retention=3600, encryption=fanferro.SqsManagedEncryption()
        ),
        tags={"team": "payments"},
    )
    topic = client.topic(
        name("tagged-topic"), attributes=fanferro.TopicAttributes(display_name="Orders"), tags={"team": "payments"}
    )
    async with client:
        attributes = await queue.get_attributes()
        topic_attributes = await topic.get_attributes()
    assert attributes["VisibilityTimeout"] == "60"
    assert attributes["MessageRetentionPeriod"] == "3600"
    assert topic_attributes["DisplayName"] == "Orders"


async def test_kms_attributes(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(
        name("kms"), attributes=fanferro.QueueAttributes(encryption=fanferro.Kms("alias/aws/sqs", data_key_reuse=300))
    )
    topic = client.topic(
        name("kms-topic"), attributes=fanferro.TopicAttributes(encryption=fanferro.Kms("alias/aws/sns"))
    )
    async with client:
        attributes = await queue.get_attributes()
        topic_attributes = await topic.get_attributes()
        await queue.send({"secret": True})
        messages = await drain(queue)
    assert attributes["KmsMasterKeyId"] == "alias/aws/sqs"
    assert attributes["KmsDataKeyReusePeriodSeconds"] == "300"
    assert topic_attributes["KmsMasterKeyId"] == "alias/aws/sns"
    assert messages[0].json() == {"secret": True}


async def test_teardown(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    topic = client.topic(name("gone"))
    queue = client.queue(name("gone-queue"))
    subscription = client.subscription(topic, queue)
    async with client:
        await subscription.delete()
        await queue.delete()
        await topic.delete()
    observer = client_factory(provisioning=fanferro.Provisioning(on_missing="ignore"))
    with pytest.raises(fanferro.ResourceUnavailableError):
        await observer.queue(queue.name).resolve()


def _topics_allowed_by_fanferro(attributes: dict[str, str]) -> set[str]:
    """The topics fanferro's statements in a queue policy list."""
    statements = json.loads(attributes.get("Policy") or "{}").get("Statement", [])
    topics: set[str] = set()
    for statement in statements:
        if statement.get("Sid", "").startswith("fanferro-sns-"):
            listed = statement["Condition"]["ArnEquals"]["aws:SourceArn"]
            topics.update([listed] if isinstance(listed, str) else listed)
    return topics


def _statement_of_an_older_fanferro(queue_arn: str, topic_arn: str) -> dict[str, Any]:
    """The statement versions up to 0.12 added for each topic."""
    return {
        "Sid": f"fanferro-sns-{hashlib.sha256(topic_arn.encode()).hexdigest()[:16]}",
        "Effect": "Allow",
        "Principal": {"Service": "sns.amazonaws.com"},
        "Action": "sqs:SendMessage",
        "Resource": queue_arn,
        "Condition": {"ArnEquals": {"aws:SourceArn": topic_arn}},
    }


async def test_a_queue_takes_more_topics_than_sqs_allows_statements(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    topics = [client.topic(name(f"topic-{index}")) for index in range(25)]
    queue = client.queue(name("listener"))
    subscriptions = [client.subscription(topic, queue) for topic in topics]
    async with client:
        arns = {topic.arn for topic in topics}
        attributes = await queue.get_attributes()
        assert _topics_allowed_by_fanferro(attributes) == arns
        assert len(json.loads(attributes["Policy"])["Statement"]) == 1
        for number, topic in enumerate(topics):
            await topic.publish({"n": number})
        await wait_for(lambda: _visible(queue, 25))
        await subscriptions[7].delete()
        assert _topics_allowed_by_fanferro(await queue.get_attributes()) == arns - {topics[7].arn}


async def _visible(queue: fanferro.Queue, count: int) -> bool:
    return (await queue.approximate_count()).visible == count


async def test_the_statements_of_an_older_fanferro_are_merged_by_the_next_write(
    client_factory: ClientFactory, name: Any
) -> None:
    client = client_factory()
    topics = [client.topic(name(f"topic-{index}")) for index in range(21)]
    for topic in topics:
        await topic.resolve()
    queue_name = name("listener")
    queue_arn = topics[0].arn.replace(":sns:", ":sqs:").rsplit(":", 1)[0] + f":{queue_name}"
    theirs = {
        "Sid": "theirs",
        "Effect": "Allow",
        "Principal": {"AWS": "arn:aws:iam::111111111111:root"},
        "Action": "sqs:GetQueueUrl",
        "Resource": queue_arn,
    }
    old = [theirs, *(_statement_of_an_older_fanferro(queue_arn, topic.arn) for topic in topics[:19])]
    owner = client_factory()
    attributes = fanferro.QueueAttributes(policy={"Version": "2012-10-17", "Statement": old})
    assert (await owner.queue(queue_name, attributes=attributes).resolve()).arn == queue_arn
    await owner.close()
    queue = client.queue(queue_name)
    reports = []
    for topic in topics:
        subscription = client.subscription(topic, queue)
        await subscription.resolve()
        assert subscription.last_report is not None
        reports.append(subscription.last_report)
    # Those the older version allowed need no write; the next one merges their statements.
    assert not any(action.startswith("allowed") for report in reports[:19] for action in report.actions)
    assert any(action.startswith("merged 19 single-topic statements") for action in reports[19].actions)
    stored = await queue.get_attributes()
    assert _topics_allowed_by_fanferro(stored) == {topic.arn for topic in topics}
    statements = json.loads(stored["Policy"])["Statement"]
    assert len(statements) == 2
    assert statements[0] == theirs
    await client.close()


async def test_deleting_a_subscription_revokes_its_queue_policy_statements(
    client_factory: ClientFactory, name: Any
) -> None:
    # Subscribing adds a statement letting the topic send to the queue (and to the subscription's
    # dead-letter queue); deleting the subscription takes it away again, so a topic the
    # application stopped listening to cannot deliver to the queue if subscribed again.
    client = client_factory()
    events, audit = client.topic(name("events")), client.topic(name("audit"))
    queue, dead_letter = client.queue(name("listener")), client.queue(name("listener-sns-dlq"))
    subscription = client.subscription(events, queue, dead_letter_queue=dead_letter)
    client.subscription(audit, queue)
    async with client:
        events_arn, audit_arn = (await events.resolve()).arn, (await audit.resolve()).arn
        assert _topics_allowed_by_fanferro(await queue.get_attributes()) == {events_arn, audit_arn}
        assert _topics_allowed_by_fanferro(await dead_letter.get_attributes()) == {events_arn}
        await subscription.delete()
        assert _topics_allowed_by_fanferro(await queue.get_attributes()) == {audit_arn}
        assert _topics_allowed_by_fanferro(await dead_letter.get_attributes()) == set()

        # Removed without revoking (manage_queue_policy=False here, another tool, a subscription
        # no longer declared): prune_topic_permissions() removes the statement left behind.
        other = client_factory()
        async with other:
            await other.subscription(
                other.topic(audit.name), other.queue(queue.name), manage_queue_policy=False
            ).delete()
        assert _topics_allowed_by_fanferro(await queue.get_attributes()) == {audit_arn}
        assert await queue.prune_topic_permissions() == [audit_arn]
        assert _topics_allowed_by_fanferro(await queue.get_attributes()) == set()
        assert await queue.prune_topic_permissions() == []


async def test_deleting_a_subscription_again_revokes_what_was_left(client_factory: ClientFactory, name: Any) -> None:
    # A subscription already gone from SNS (here deleted by a client that keeps the policy; in a
    # retry, by the delete whose policy update failed): the statements it had are removed still.
    client, other = client_factory(), client_factory()
    topic, queue = client.topic(name("events")), client.queue(name("listener"))
    subscription = client.subscription(topic, queue)
    async with client, other:
        topic_arn = (await topic.resolve()).arn
        assert _topics_allowed_by_fanferro(await queue.get_attributes()) == {topic_arn}
        await other.subscription(other.topic(topic.name), other.queue(queue.name), manage_queue_policy=False).delete()
        await subscription.delete()
        assert _topics_allowed_by_fanferro(await queue.get_attributes()) == set()


async def test_topic_by_arn_and_duplicates(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    topic = client.topic(name("by-arn"))
    info = await topic.resolve()
    other = client_factory(provisioning=EXISTING)
    by_arn = other.topic(arn=info.arn)
    assert (await by_arn.resolve()).arn == info.arn
    assert client.topic(topic.name) is topic
    with pytest.raises(fanferro.ConfigurationError, match="already declared"):
        client.topic(topic.name, tags={"x": "y"})


async def test_queues_share_a_dead_letter_queue(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    shared = name("shared-dlq")
    first = client.queue(name("first"), dead_letter=fanferro.DeadLetterQueue(shared, max_receive_count=50))
    second = client.queue(name("second"), dead_letter=fanferro.DeadLetterQueue(shared, max_receive_count=50))

    async def fail(order: OrderCreated) -> None:
        raise ValueError("poison")

    no_retries = fanferro.RetryPolicy(max_attempts=1)
    consumers = [client.consumer(queue, fail, wait_time=1, retry=no_retries) for queue in (first, second)]
    dead: list[fanferro.Event] = []
    client.on("message.dead_lettered", dead.append)
    async with client:
        assert first.dead_letter_queue is not None
        assert second.dead_letter_queue is first.dead_letter_queue
        await first.send(OrderCreated(order_id=1))
        await second.send(OrderCreated(order_id=2))
        for consumer in consumers:
            await consumer.start()
        try:
            await wait_for(lambda: len(dead) == 2)
        finally:
            await asyncio.gather(*(consumer.stop() for consumer in consumers))
        messages = await drain(first.dead_letter_queue)
    assert sorted(message.json()["order_id"] for message in messages) == [1, 2]


async def test_resources_create_their_own_payload_buckets(client_factory: ClientFactory, name: Any) -> None:
    # Only the client's LargePayloads created its bucket: a queue's own one with create_bucket=True
    # failed its first send with NoSuchBucket.
    client = client_factory()
    topic = client.topic(name("big"), large_payloads=fanferro.LargePayloads(name("topic-payloads"), create_bucket=True))
    shared = fanferro.LargePayloads(name("queue-payloads"), always=True, create_bucket=True)
    queue = client.queue(name("big-worker"), large_payloads=shared)
    other = client.queue(name("big-other"), large_payloads=shared)
    client.subscription(topic, queue)
    async with client:
        sent = await queue.send({"n": 1})
        assert sent.offloaded is not None
        assert sent.offloaded.bucket == shared.bucket
        assert (await other.send({"n": 2})).offloaded is not None
        assert (await topic.publish({"blob": "x" * 300_000})).offloaded is not None
        bodies = [message.json() for message in await drain(queue)]
    assert sorted(bodies, key=lambda body: "blob" in body) == [{"n": 1}, {"blob": "x" * 300_000}]


async def test_provisioning_a_queue_creates_its_payload_bucket(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory(auto_provision=False)
    queue = client.queue(
        name("jobs"), large_payloads=fanferro.LargePayloads(name("jobs-payloads"), always=True, create_bucket=True)
    )
    async with client:
        await client.provision(queue)
        assert (await queue.send({"n": 1})).offloaded is not None
        assert [message.json() for message in await drain(queue)] == [{"n": 1}]


async def test_queues_are_created_again_and_purged_again_only_after_a_minute(
    memory_client: fanferro.Client, name: Any
) -> None:
    # docs/parity Q7, Q8: SQS refuses both for 60 seconds, and retrying later succeeds. MiniStack
    # does neither, so this runs on the in-memory broker only.
    queue = memory_client.queue(name("phoenix"), provisioning=fanferro.Provisioning.ensure())
    await queue.purge()
    with pytest.raises(fanferro.ThrottledError) as purged:
        await queue.purge()
    assert purged.value.code == "AWS.SimpleQueueService.PurgeQueueInProgress"
    assert purged.value.status == 403
    assert purged.value.retryable
    await queue.delete()
    with pytest.raises(fanferro.ProvisioningError) as created:
        await queue.send({"n": 1})
    error = created.value.report.error
    assert isinstance(error, fanferro.ThrottledError)
    assert error.code == "AWS.SimpleQueueService.QueueDeletedRecently"
    assert created.value.retryable


async def test_subscribing_a_queue_encrypted_with_the_aws_managed_key_warns(
    memory_client: fanferro.Client, name: Any
) -> None:
    # docs/parity S8: SNS cannot use the AWS managed key of SQS and drops the messages silently.
    # MiniStack delivers them, so this runs on the in-memory broker only.
    warnings: list[fanferro.Event] = []
    memory_client.on("config.warning", warnings.append)
    topic = memory_client.topic(name("orders"))
    managed = memory_client.queue(
        name("managed"), attributes=fanferro.QueueAttributes(encryption=fanferro.Kms("alias/aws/sqs"))
    )
    plain = memory_client.queue(name("plain"))
    memory_client.subscription(topic, managed)
    memory_client.subscription(topic, plain)
    async with memory_client:
        await topic.publish({"n": 1})
        assert (await managed.approximate_count()).visible == 0
        assert (await plain.approximate_count()).visible == 1
    assert [event.fields["queue"] for event in warnings] == [managed.arn]
    assert "SNS cannot deliver" in warnings[0].message


class _SlowEnsure:
    """Wraps ``client._ensure`` so that every resolution takes a while, recording which overlapped."""

    def __init__(self, client: fanferro.Client, delay: float = 0.05) -> None:
        self._ensure = client._ensure
        self._delay = delay
        self.running: set[str] = set()
        self.max_running = 0
        self.calls: list[tuple[str, str]] = []
        self.finished: list[str] = []
        self.overlapping: list[tuple[str, frozenset[str]]] = []
        client._ensure = self  # type: ignore[method-assign]

    async def __call__(self, kind: Any, spec: Any) -> fanferro.ProvisioningReport:
        name = spec.get("name") or f"{spec['topic_arn'].rsplit(':', 1)[1]} -> {spec['queue_arn'].rsplit(':', 1)[1]}"
        self.calls.append((kind, name))
        self.overlapping.append((name, frozenset(self.running)))
        self.running.add(name)
        self.max_running = max(self.max_running, len(self.running))
        try:
            await asyncio.sleep(self._delay)
            return await self._ensure(kind, spec)
        finally:
            self.running.discard(name)
            self.finished.append(name)


async def test_provisioning_resolves_resources_concurrently(memory_client: fanferro.Client, name: Any) -> None:
    topics = [memory_client.topic(name("topic")) for _ in range(2)]
    queues = [memory_client.queue(name("queue"), dead_letter=fanferro.DeadLetterQueue(name("dlq"))) for _ in range(4)]
    for topic in topics:
        for queue in queues:
            memory_client.subscription(topic, queue)
    slow = _SlowEnsure(memory_client)
    outcomes = await memory_client.provision()

    # 6 lookups at once, then 8 subscriptions, 2 of each queue in turn, so 4 at once: not one by one. By count, as a
    # busy machine takes any time for it.
    assert slow.max_running == 6
    subscriptions = {subscription.name for subscription in memory_client.subscriptions}
    assert max(len(others) for name, others in slow.overlapping if name in subscriptions) == 3
    # Each dead-letter queue is provisioned once, by its queue, and reported in its place.
    assert [call for call in slow.calls if call[0] == "queue"] == [("queue", queue.name) for queue in queues]
    targets = [*memory_client.topics.values(), *memory_client.queues.values(), *memory_client.subscriptions]
    reports = [o for o in outcomes if isinstance(o, fanferro.ProvisioningReport)]
    assert [o.kind for o in reports] == [target.kind for target in targets]
    assert [o.name for o in reports[:-8]] == [target.name for target in targets[:-8]]
    assert all(o.status == "created" for o in outcomes if isinstance(o, fanferro.ProvisioningReport))
    for queue in queues:
        assert queue.dead_letter_queue is not None
        assert queue.dead_letter_queue.resolved
        assert queue.dead_letter_queue.last_report is outcomes[targets.index(queue.dead_letter_queue)]
    for subscription in memory_client.subscriptions:
        index = slow.calls.index(("subscription", subscription.name))
        # Its topic and queue first, and never at once with a subscription of the same queue.
        assert {subscription.topic.name, subscription.queue.name} <= set(slow.finished[:index])
        running = dict(slow.overlapping)[subscription.name]
        assert not any(other.endswith(f"-> {subscription.queue.name}") for other in running)

    # Later starts only verify, still at once, and the queues still let both topics send.
    again = await memory_client.provision()
    assert all(o.status == "found" for o in again if isinstance(o, fanferro.ProvisioningReport))
    await topics[1].publish({"n": 1})
    assert [(await queue.approximate_count()).visible for queue in queues] == [1, 1, 1, 1]


async def test_provisioning_bounds_how_many_resolutions_overlap(memory_client: fanferro.Client, name: Any) -> None:
    for _ in range(20):
        memory_client.queue(name("many"))
    slow = _SlowEnsure(memory_client, delay=0.02)
    await memory_client.provision()
    assert slow.max_running == fanferro.client._PROVISION_CONCURRENCY


async def test_a_failing_resource_raises_after_the_others_finish(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory(provisioning=EXISTING)
    owner = client_factory()
    present = [owner.queue(name("present")) for _ in range(3)]
    await owner.provision()
    missing = client.queue(name("missing"))
    found = [client.queue(queue.name) for queue in present]
    logged = client.queue(name("logged"), provisioning=fanferro.Provisioning(on_missing="log"))
    with pytest.raises(fanferro.ProvisioningError) as raised:
        await client.provision()
    assert raised.value.report.name == missing.name
    assert all(queue.resolved for queue in found)
    assert logged.last_report is not None
    assert logged.last_report.status == "missing"


async def test_a_dead_letter_queue_is_resolved_alone_when_its_queue_fails_first(
    memory_client: fanferro.Client, name: Any
) -> None:
    dlq_name = name("dlq")
    queue = memory_client.queue(name("work"), dead_letter=fanferro.DeadLetterQueue(dlq_name))
    ensure = memory_client._ensure

    async def failing(kind: Any, spec: Any) -> fanferro.ProvisioningReport:
        if spec.get("name") == queue.name:
            raise fanferro.ValidationError("refused")
        return await ensure(kind, spec)

    memory_client._ensure = failing  # type: ignore[method-assign]
    with pytest.raises(fanferro.ValidationError):
        await memory_client.provision()
    assert queue.dead_letter_queue is not None
    assert queue.dead_letter_queue.resolved


async def test_a_missing_dead_letter_queue_is_looked_up_again_on_use(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory(provisioning=fanferro.Provisioning(on_missing="log"))
    dlq_name = name("dlq")
    queue = client.queue(name("work"), dead_letter=fanferro.DeadLetterQueue(dlq_name))
    creator = client_factory()
    await creator.queue(queue.name).resolve()
    await queue.resolve()  # its dead-letter queue is missing: drift, logged
    assert queue.dead_letter_queue is not None
    assert queue.dead_letter_queue.last_report is not None
    assert queue.dead_letter_queue.last_report.status == "missing"
    await creator.queue(dlq_name).resolve()
    assert queue.dead_letter_queue is not None
    # Its queue's failed resolution put no back-off on it: it is found at once.
    assert (await queue.dead_letter_queue.resolve()).name == dlq_name


async def test_subscriptions_declared_after_entering_resolve_before_publishing(
    client_factory: ClientFactory, name: Any
) -> None:
    client = client_factory()
    topic = client.topic(name("orders"))
    async with client:
        single, batch, prepared = (client.queue(name(suffix)) for suffix in ("single", "batch", "prepared"))
        client.subscription(topic, single)
        await topic.publish({"id": 1})
        client.subscription(topic, batch)
        await topic.publish_batch([{"id": 2}, {"id": 3}])
        client.subscription(topic, prepared)
        await client.publish_prepared(await topic.prepare({"id": 4}))
        assert topic._pending_subscriptions == []
        assert [json.loads(m.body)["id"] for m in await drain(single)] == [1, 2, 3, 4]
        assert sorted(json.loads(m.body)["id"] for m in await drain(batch)) == [2, 3, 4]
        assert [json.loads(m.body)["id"] for m in await drain(prepared)] == [4]


async def test_an_unavailable_late_subscription_stays_pending(client_factory: ClientFactory, name: Any) -> None:
    events: list[fanferro.Event] = []
    client = client_factory()
    client.on("resource.missing", events.append)
    topic = client.topic(name("orders"))
    async with client:
        queue = client.queue(name("work"))
        subscription = client.subscription(topic, queue, provisioning=fanferro.Provisioning(on_missing="log"))
        await topic.publish({"id": 1})  # the subscription is missing: logged, the publish goes ahead
        assert len(events) == 1
        assert topic._pending_subscriptions == [subscription]
        await client_factory().subscription(topic.name, queue.name).resolve()
        await subscription.resolve(force=True)
        await topic.publish({"id": 2})
        assert topic._pending_subscriptions == []
        assert [json.loads(m.body)["id"] for m in await drain(queue)] == [2]


async def test_subscriptions_declared_without_provisioning_are_not_resolved_by_publishing(
    memory_client: fanferro.Client, name: Any
) -> None:
    topic = memory_client.topic(name("orders"))
    subscription = memory_client.subscription(topic, memory_client.queue(name("work")))
    await topic.publish({"id": 1})
    assert not subscription.resolved


async def test_a_late_subscription_that_raises_fails_the_publish(memory_client: fanferro.Client, name: Any) -> None:
    topic = memory_client.topic(name("orders"))
    async with memory_client:
        queue = memory_client.queue(name("work"))
        memory_client.subscription(topic, queue, provisioning=EXISTING)
        with pytest.raises(fanferro.ProvisioningError):
            await topic.publish({"id": 1})


async def test_late_subscriptions_of_one_queue_rewrite_its_policy_in_turn(
    memory_client: fanferro.Client, name: Any
) -> None:
    topics = [memory_client.topic(name("topic")) for _ in range(2)]
    dead_letter = memory_client.queue(name("dlq"))
    queue = memory_client.queue(name("queue"))
    other = memory_client.queue(name("other"))
    async with memory_client:
        # Declared after the client provisioned: each publish resolves its topic's subscriptions.
        for topic in topics:
            memory_client.subscription(topic, queue)
        # Only the shared dead-letter queue in common with the first two.
        memory_client.subscription(topics[1], other, dead_letter_queue=dead_letter)
        memory_client.subscription(topics[0], dead_letter)
        slow = _SlowEnsure(memory_client)
        await asyncio.gather(*(topic.publish({"n": n}) for n, topic in enumerate(topics)))

        assert len(slow.calls) == 4
        assert slow.max_running > 1  # subscriptions of different queues still overlap
        subscriptions = {s.name: s for s in memory_client.subscriptions}
        for subscription_name, running in slow.overlapping:
            mine = subscriptions[subscription_name]
            for other_name in running:
                theirs = subscriptions[other_name]
                shared = {q.name for q in (mine.queue, mine.dead_letter_queue) if q is not None}
                shared &= {q.name for q in (theirs.queue, theirs.dead_letter_queue) if q is not None}
                assert not shared, f"{subscription_name} and {other_name} wrote the policy of {shared} at once"
        assert (await queue.approximate_count()).visible == 2
        assert (await other.approximate_count()).visible == 1
        assert (await dead_letter.approximate_count()).visible == 1


async def test_resolving_subscriptions_of_one_queue_at_once_keeps_every_topic_allowed(
    memory_client: fanferro.Client, name: Any
) -> None:
    topics = [memory_client.topic(name("topic")) for _ in range(4)]
    queue = memory_client.queue(name("queue"))
    subscriptions = [memory_client.subscription(topic, queue) for topic in topics]
    for resource in (*topics, queue):
        await resource.resolve()
    slow = _SlowEnsure(memory_client)
    await asyncio.gather(*(subscription.resolve() for subscription in subscriptions))

    assert slow.max_running == 1
    for topic in topics:
        await topic.publish({"n": 1})
    assert (await queue.approximate_count()).visible == len(topics)


async def test_queue_policies_keep_every_topic_when_reads_lag_writes(name: Any) -> None:
    # SQS may answer GetQueueAttributes with a policy from before a recent change for up to a
    # minute: a subscription that wrote back such a policy dropped the topics granted just before
    # it, and SNS then dropped their messages. The in-memory broker plays that lag.
    broker = fanferro.MemoryBroker()
    broker.lag_queue_attributes(60)
    client = fanferro.testing.memory_client(broker=broker)
    topics = [client.topic(name("topic")) for _ in range(3)]
    queue = client.queue(name("queue"))
    dead_letter = client.queue(name("dlq"))
    for topic in topics[:2]:
        client.subscription(topic, queue, dead_letter_queue=dead_letter)
    reports = await client.provision()
    grants = [
        action
        for report in reports
        if isinstance(report, fanferro.ProvisioningReport)
        for action in report.actions
        if action.startswith("allowed")
    ]
    assert len(grants) == len(set(grants)) == 4, grants  # each topic once for each queue
    async with client:
        # A late subscription, resolved by its topic's publish.
        client.subscription(topics[2], queue)
        await topics[2].publish({"n": 2})

        broker.lag_queue_attributes(0)  # the policies as SQS stores them once the changes propagated
        assert _topics_allowed_by_fanferro(await queue.get_attributes()) == {topic.arn for topic in topics}
        assert _topics_allowed_by_fanferro(await dead_letter.get_attributes()) == {topic.arn for topic in topics[:2]}


async def test_the_order_of_a_policys_lists_is_no_reason_to_write_it(client_factory: ClientFactory, name: Any) -> None:
    # A list made from a set comes in another order in each process.
    queue_name = name("listed")

    def attributes(actions: list[str]) -> fanferro.QueueAttributes:
        statement = {"Effect": "Allow", "Principal": {"AWS": "*"}, "Action": actions, "Resource": "*"}
        return fanferro.QueueAttributes(policy={"Version": "2012-10-17", "Statement": [statement]})

    await client_factory().queue(queue_name, attributes=attributes(["sqs:SendMessage", "sqs:GetQueueUrl"])).resolve()
    again = client_factory().queue(queue_name, attributes=attributes(["sqs:GetQueueUrl", "sqs:SendMessage"]))
    await again.resolve()
    assert again.last_report is not None
    assert (again.last_report.status, again.last_report.drift, again.last_report.actions) == ("found", (), ())
    changed = client_factory().queue(queue_name, attributes=attributes(["sqs:SendMessage"]))
    await changed.resolve()
    assert changed.last_report is not None
    assert changed.last_report.status == "updated"
