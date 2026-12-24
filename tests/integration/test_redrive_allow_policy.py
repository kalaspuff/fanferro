"""Dead-letter queues whose ``RedriveAllowPolicy`` limits which queues may name them (#422)."""

from __future__ import annotations

import json
from typing import Any

import pytest

import fanferro
import fanferro.testing
from tests.conftest import ClientFactory

REFUSED = "RedriveAllowPolicy attribute prevents you from completing this request"


def _dead_letter(name: str, redrive_allow_policy: dict[str, Any]) -> fanferro.DeadLetterQueue:
    return fanferro.DeadLetterQueue(
        name, attributes=fanferro.QueueAttributes(redrive_allow_policy=redrive_allow_policy)
    )


async def test_a_dead_letter_queue_admits_the_source_queues_it_names(client_factory: ClientFactory, name: Any) -> None:
    # Provisioning creates the dead-letter queue first, naming a source queue that does not exist
    # yet; SQS lets that queue name it and refuses any other.
    client = client_factory()
    arn_prefix = (await client.queue(name("probe")).resolve()).arn.rsplit(":", 1)[0]
    source, dead_letter = name("source"), name("dlq")
    allow = {"redrivePermission": "byQueue", "sourceQueueArns": [f"{arn_prefix}:{source}"]}
    queue = client.queue(source, dead_letter=_dead_letter(dead_letter, allow))
    await queue.resolve()
    assert (await queue.get_attributes())["RedrivePolicy"]

    stranger = client.queue(name("stranger"), dead_letter=_dead_letter(dead_letter, allow))
    with pytest.raises(fanferro.ProvisioningError, match=REFUSED) as refused:
        await stranger.resolve()
    # The error says what to change.
    assert f"add {arn_prefix}:{stranger.name} to its sourceQueueArns" in str(refused.value)
    assert f"the redrive_allow_policy of {dead_letter} must allow this queue" in str(refused.value)


async def test_a_dead_letter_queue_that_denies_all_cannot_be_named(memory_client: fanferro.Client, name: Any) -> None:
    # AWS documents denyAll as "no source queues can specify this queue as the dead-letter queue";
    # MiniStack (1.6.4) does not refuse it, so this runs on the in-memory broker only.
    queue = memory_client.queue(name("source"), dead_letter=_dead_letter(name("dlq"), {"redrivePermission": "denyAll"}))
    with pytest.raises(fanferro.ProvisioningError, match=REFUSED):
        await queue.resolve()


async def test_a_queue_keeps_a_dead_letter_queue_that_was_closed_to_it(name: Any) -> None:
    # As on AWS (docs/parity Q11): the queue keeps its RedrivePolicy, which only a change of it or
    # creating the queue again runs into. MiniStack accepts both.
    broker = fanferro.MemoryBroker()
    source, dead_letter, deny = name("source"), name("dlq"), {"redrivePermission": "denyAll"}

    async def provision(max_receive_count: int) -> None:
        async with fanferro.testing.memory_client(broker=broker) as client:
            closed = fanferro.QueueAttributes(redrive_allow_policy=deny) if tightened else None
            dlq = fanferro.DeadLetterQueue(dead_letter, max_receive_count=max_receive_count, attributes=closed)
            client.queue(source, dead_letter=dlq)
            await client.provision()

    tightened = False
    await provision(3)
    tightened = True
    await provision(3)
    with pytest.raises(fanferro.ProvisioningError, match=r"or set it to allowAll"):
        await provision(5)


async def test_a_policy_that_was_not_applied_is_what_the_error_names(memory_client: fanferro.Client, name: Any) -> None:
    # The code lets both queues use the dead-letter queue, which has the policy of an earlier version.
    first, second, dead_letter = name("first"), name("second"), name("dlq")
    prefix = "arn:aws:sqs:us-east-1:000000000000:"

    def allow(*sources: str) -> fanferro.DeadLetterQueue:
        arns = [prefix + source for source in sources]
        return _dead_letter(dead_letter, {"redrivePermission": "byQueue", "sourceQueueArns": arns})

    await memory_client.queue(first, dead_letter=allow(first)).resolve()
    async with fanferro.testing.memory_client(broker=memory_client.broker) as later:
        create_only = fanferro.Provisioning.create_missing()
        queue = later.queue(second, dead_letter=allow(first, second), provisioning=create_only)
        with pytest.raises(fanferro.ProvisioningError, match=rf"{dead_letter} differs from its spec, .*update=True"):
            await queue.resolve()
        # Applying a policy that does not allow the queue either would not help.
        third = later.queue(name("third"), dead_letter=allow(first, second), provisioning=create_only)
        with pytest.raises(fanferro.ProvisioningError, match=f"add {prefix}{third.name} to its sourceQueueArns"):
            await third.resolve()


async def test_the_arn_to_add_is_that_of_the_url(memory_client: fanferro.Client, name: Any) -> None:
    source = name("source")
    url = (await memory_client.queue(source).resolve()).url
    async with fanferro.testing.memory_client(broker=memory_client.broker) as client:
        dlq = _dead_letter(name("dlq"), {"redrivePermission": "denyAll"})
        with pytest.raises(fanferro.ProvisioningError, match=rf"add arn:aws:sqs:us-east-1:000000000000:{source} to"):
            await client.queue("jobs", url=url, dead_letter=dlq, provisioning=fanferro.Provisioning.ensure()).resolve()


@pytest.mark.parametrize(("on_exhausted", "forwarded"), [("dead_letter", True), ("leave", False)])
async def test_a_closed_dead_letter_queue_gets_what_the_consumer_forwards(
    name: Any, on_exhausted: Any, forwarded: bool
) -> None:
    # SQS no longer moves messages there (docs/parity Q11), so one that is left to it comes back. The consumer
    # sends its dead letters itself, which the policy does not concern. MiniStack goes on moving them.
    async with fanferro.testing.memory_client() as client:
        dead_letter = fanferro.DeadLetterQueue(name("dlq"), max_receive_count=1)
        queue = client.queue(name("source"), dead_letter=dead_letter)
        await client.provision()
        assert queue.dead_letter_queue is not None
        deny = {"RedriveAllowPolicy": '{"redrivePermission":"denyAll"}'}
        async with fanferro.testing.memory_client(broker=client.broker) as other:
            await other.queue(dead_letter.name, attributes=deny).resolve()
        await queue.send({"n": 1})
        attempts: list[int] = []

        async def fail(message: fanferro.Message[Any]) -> None:
            attempts.append(message.attempt)
            raise RuntimeError("poison")

        consumer = client.consumer(
            queue,
            fail,
            wait_time=0,
            visibility_timeout=1,
            retry=fanferro.RetryPolicy(max_attempts=1, backoff=fanferro.Backoff.constant(1)),
            dead_letter=fanferro.DeadLetterPolicy(on_exhausted=on_exhausted),
        )
        async with consumer:
            # Left to SQS, it is received again and again, past max_receive_count.
            source, closed = queue, queue.dead_letter_queue

            async def settled() -> bool:
                if forwarded:
                    return bool(await fanferro.testing.peek(closed))
                return any(message.receive_count >= 3 for message in await fanferro.testing.peek(source))

            await fanferro.testing.wait_for(settled)
        assert attempts == [1]
        assert len(await fanferro.testing.peek(queue.dead_letter_queue)) == int(forwarded)
        assert len(await fanferro.testing.peek(queue)) == int(not forwarded)


async def test_a_consumer_warns_of_a_dead_letter_queue_that_is_closed_to_its_queue(name: Any) -> None:
    broker = fanferro.MemoryBroker()
    source, dead_letter = name("source"), name("dlq")
    prefix = "arn:aws:sqs:us-east-1:000000000000:"

    async def warnings(policy: dict[str, Any] | None, *, declared: bool) -> list[str]:
        """What a consumer says at its start, once the dead-letter queue has ``policy``."""
        async with fanferro.testing.memory_client(broker=broker) as other:
            allow = {"RedriveAllowPolicy": json.dumps(policy) if policy else ""}
            await other.queue(dead_letter, attributes=allow).resolve()
        async with fanferro.testing.memory_client(broker=broker) as client:
            events: list[fanferro.Event] = []
            client.on("config.warning", events.append)
            queue = client.queue(source, dead_letter=fanferro.DeadLetterQueue(dead_letter) if declared else None)

            async def handle(message: fanferro.Message[Any]) -> None: ...

            await client.consumer(queue, handle, wait_time=0).run_until_idle(idle_for=0.1)
            return [event.message for event in events]

    assert await warnings(None, declared=True) == []
    for declared in (True, False):  # found through the RedrivePolicy, if it is not declared
        listed = {"redrivePermission": "byQueue", "sourceQueueArns": [prefix + source]}
        assert await warnings(listed, declared=declared) == []
        other = {"redrivePermission": "byQueue", "sourceQueueArns": [prefix + "other"]}
        for policy in ({"redrivePermission": "denyAll"}, other):
            [warning] = await warnings(policy, declared=declared)
            assert f"the redrive_allow_policy of {dead_letter} does not allow {source}" in warning
            assert f"add {prefix}{source} to the sourceQueueArns" in warning


@pytest.mark.parametrize("change", ["policy", "declaration"])
async def test_a_consumer_warns_of_the_redrive_target_although_it_forwards_elsewhere(name: Any, change: str) -> None:
    broker = fanferro.MemoryBroker()
    source, target, elsewhere = name("source"), name("dlq"), name("elsewhere")
    async with fanferro.testing.memory_client(broker=broker) as other:
        await other.queue(source, dead_letter=fanferro.DeadLetterQueue(target)).resolve()
    async with fanferro.testing.memory_client(broker=broker) as other:
        attributes = {"RedriveAllowPolicy": json.dumps({"redrivePermission": "denyAll"})}
        await other.queue(target, attributes=attributes).resolve()

    provisioning = fanferro.Provisioning(create=True)  # leaves the queue's RedrivePolicy as it is
    async with fanferro.testing.memory_client(broker=broker, provisioning=provisioning) as client:
        events: list[fanferro.Event] = []
        client.on("config.warning", events.append)
        policy = None
        if change == "policy":
            queue = client.queue(source)
            policy = fanferro.DeadLetterPolicy(queue=elsewhere)
        else:  # the queue names another dead-letter queue than its declaration
            queue = client.queue(source, dead_letter=fanferro.DeadLetterQueue(elsewhere))

        async def handle(message: fanferro.Message[Any]) -> None: ...

        consumer = client.consumer(queue, handle, dead_letter=policy, wait_time=0)
        await consumer.run_until_idle(idle_for=0.1)
        said = [event.message for event in events if "redrive_allow_policy" in event.message]
    [warning] = said
    assert f"the redrive_allow_policy of {target} does not allow {source}" in warning


async def test_a_redrive_target_that_cannot_be_read_keeps_no_consumer_from_starting(
    name: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with fanferro.testing.memory_client() as client:
        looked_up: list[object] = []

        async def refuse(consumer: fanferro.Consumer, info: Any, target: object) -> None:
            looked_up.append(target)
            raise fanferro.AwsError("sqs:GetQueueAttributes failed (access_denied)")

        monkeypatch.setattr(fanferro.Consumer, "_look_up_redrive_target", refuse)
        queue = client.queue(name("source"), dead_letter=fanferro.DeadLetterQueue(name("dlq")))
        await queue.send({"id": 1})
        handled: list[str] = []

        async def handle(message: fanferro.Message[Any]) -> None:
            handled.append(message.id)

        elsewhere = fanferro.DeadLetterPolicy(queue=name("elsewhere"))
        await client.consumer(queue, handle, dead_letter=elsewhere, wait_time=0).run_until_idle(idle_for=0.1)
        assert len(looked_up) == len(handled) == 1


async def test_assumed_queues_are_not_looked_up_for_their_redrive_target(
    name: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    looked_up: list[object] = []

    async def note(consumer: fanferro.Consumer, info: Any, target: object) -> None:
        looked_up.append(target)

    monkeypatch.setattr(fanferro.Consumer, "_look_up_redrive_target", note)
    broker = fanferro.MemoryBroker()
    source, target, elsewhere = name("source"), name("dlq"), name("elsewhere")
    async with fanferro.testing.memory_client(broker=broker) as other:
        await other.queue(source, dead_letter=fanferro.DeadLetterQueue(target)).resolve()
        await other.queue(elsewhere).resolve()

    async def handle(message: fanferro.Message[Any]) -> None: ...

    for provisioning, lookups in ((fanferro.Provisioning.assume(), 0), (fanferro.Provisioning.existing(), 1)):
        looked_up.clear()
        async with fanferro.testing.memory_client(broker=broker, provisioning=provisioning) as client:
            queue = client.queue(source, dead_letter=fanferro.DeadLetterQueue(target))
            assert (await queue.resolve()).redrive_policy is not None
            forward = fanferro.DeadLetterPolicy(queue=elsewhere)
            await client.consumer(queue, handle, dead_letter=forward, wait_time=0).run_until_idle(idle_for=0.1)
        assert len(looked_up) == lookups
