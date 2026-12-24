"""What a round of an OutboxRelay takes on of the records it claimed: which it publishes, and which it tries again."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from fanferro.outbox import InMemoryOutbox, OutboxRecord, OutboxRelay, _Round, _Trouble

if TYPE_CHECKING:
    import fanferro


async def _records(client: fanferro.Client, *of: str) -> list[OutboxRecord]:
    """Records for destinations named ``"queue"`` or ``"queue.fifo/group"``, with the ids 0, 1, and so on."""
    records: list[OutboxRecord] = []
    for number, name in enumerate(of):
        queue, _, group = name.partition("/")
        message = await client.queue(queue).prepare({"n": number}, group_id=group or None)
        records.append(OutboxRecord(str(number), message))
    return records


def _tried(relay: OutboxRelay, records: list[OutboxRecord]) -> list[int]:
    return [int(record.id) for record in _Round(relay, records)._attempted()]


def _in_trouble(relay: OutboxRelay, record: OutboxRecord, *, until: float = 0.0) -> None:
    name = relay._destination(record)
    relay._troubles[name] = _Trouble(name, since=0.0, until=until)


async def test_a_round_publishes_a_batch_and_one_record_for_each_destination_in_trouble(
    memory_client: fanferro.Client,
) -> None:
    relay = OutboxRelay(memory_client, InMemoryOutbox(), batch_size=2)
    async with memory_client:
        records = await _records(memory_client, "dead", "works", "dead", "works", "works", "works")
        assert _tried(relay, records) == [0, 1]
        _in_trouble(relay, records[0])
        assert _tried(relay, records) == [0, 1, 3], "the one that tries a destination takes no place of the others"


async def test_a_group_goes_on_only_from_its_first_record(memory_client: fanferro.Client) -> None:
    relay = OutboxRelay(memory_client, InMemoryOutbox(), batch_size=3)
    async with memory_client:
        records = await _records(memory_client, "dead.fifo/a", "dead.fifo/a", "works.fifo/a", "works.fifo/a", "works")
        _in_trouble(relay, records[0])
        assert _tried(relay, records) == [0, 2, 3, 4]


@pytest.mark.parametrize(
    ("destinations", "refused", "expected"),
    [
        (["dead", "dead", "dead"], [], [0, 1, 2, 0]),
        (["dead", "dead", "dead"], [0], [1, 2, 1, 2]),
        (["dead.fifo/a", "dead.fifo/a", "dead.fifo/b"], [0], [2, 2, 2]),  # 1 must not go before 0
        (["dead.fifo/a", "dead.fifo/a"], [0], [0, 0]),  # there is no other
    ],
    ids=["in turns", "not the refused", "nor those behind it", "unless there is no other"],
)
async def test_what_a_destination_in_trouble_is_tried_with(
    memory_client: fanferro.Client, destinations: list[str], refused: list[int], expected: list[int]
) -> None:
    relay = OutboxRelay(memory_client, InMemoryOutbox())
    async with memory_client:
        records = await _records(memory_client, *destinations)
        _in_trouble(relay, records[0])
        relay._failures = {str(number): 1 for number in refused}
        assert [_tried(relay, records) for _ in expected] == [[number] for number in expected]


def test_a_pause_is_longer_after_a_slow_try_for_the_sake_of_others() -> None:
    def due(took: float, wait: float, *, accepted: int, others: bool) -> float:
        trouble = _Trouble("dead", since=0.0, until=100.0 + wait, wait=wait, took=took, accepted=5)
        return trouble.due(accepted, others=others) - 100.0

    assert due(20.0, 4.0, accepted=5, others=False) == 4.0, "nothing else works"
    assert due(20.0, 4.0, accepted=5, others=True) == 40.0, "twice what the try took"
    assert due(20.0, 4.0, accepted=6, others=False) == 40.0
    assert due(1.0, 4.0, accepted=6, others=True) == 4.0, "never shorter"
