"""Dead-letter queues whose ``RedriveAllowPolicy`` limits which queues may name them (#422)."""

from __future__ import annotations

from typing import Any

import pytest

import fanferro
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
    with pytest.raises(fanferro.ProvisioningError, match=REFUSED):
        await stranger.resolve()


async def test_a_dead_letter_queue_that_denies_all_cannot_be_named(memory_client: fanferro.Client, name: Any) -> None:
    # AWS documents denyAll as "no source queues can specify this queue as the dead-letter queue";
    # MiniStack (1.6.4) does not refuse it, so this runs on the in-memory broker only.
    queue = memory_client.queue(name("source"), dead_letter=_dead_letter(name("dlq"), {"redrivePermission": "denyAll"}))
    with pytest.raises(fanferro.ProvisioningError, match=REFUSED):
        await queue.resolve()
