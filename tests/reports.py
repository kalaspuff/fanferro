"""What an operator reads must agree: events, ``consumer.stats()`` and the engine's counters.

:class:`Reports` counts every event of a client. Give it each consumer once it has stopped, and :meth:`Reports.check`
at the end compares the totals for their queues: nothing else may consume from these with the same client. A test of
consumers that fail, stop and restart gets it for a few lines.
"""

from __future__ import annotations

from collections import Counter

import fanferro

ENGINE = {
    "message.received": "messages_received",
    "message.acked": "messages_acked",
    "message.retry_scheduled": "messages_retried",
    "message.released": "messages_released",
    "message.release_failed": "release_failures",
    "message.requeued": "messages_requeued",
    "message.dead_lettered": "messages_dead_lettered",
    "message.dead_letter_failed": "dead_letter_failures",
    "lease.lapsed": "leases_lapsed",
}
"""Events, and the counters of ``consumer.stats().engine`` that count the same."""

CONSUMER = {
    "message.processed": "processed",
    "message.failed": "failed",
    "message.duplicate": "duplicates",
    "message.unroutable": "unroutable",
    "message.decode_failed": "decode_failures",
    "message.dropped": "discarded",
}
"""Events, and the counters of ``consumer.stats()`` that count the same."""

OUTCOMES = (
    "messages_acked",
    "ack_failures",
    "messages_retried",
    "retry_failures",
    "messages_released",
    "release_failures",
    "messages_requeued",
    "requeue_failures",
    "messages_dead_lettered",
    "dead_letter_failures",
)
"""How a received message ends, by the engine's counters."""

GAUGES = ("in_flight", "settling", "buffered", "leases", "pollers")


class Reports:
    """The events of a client's consumers, and the counters of those that stopped."""

    def __init__(self, client: fanferro.Client) -> None:
        self._client = client
        self._events: Counter[tuple[object, str]] = Counter()
        self._queues: set[str] = set()
        self.counters: Counter[str] = Counter()
        client.on("*", self._count)

    def _count(self, event: fanferro.Event) -> None:
        if event.kind != "message.failed" or not event.message.startswith("retries exhausted after"):
            # else it tells of message.retry() at the last attempt: no failure of a handler
            self._events[event.fields.get("queue"), event.kind] += 1

    def add(self, consumer: fanferro.Consumer) -> None:
        """Adds the counters of a consumer that has stopped: its gauges are at rest."""
        self._queues.add(consumer.queue.name)
        stats = consumer.stats()
        assert stats.active == 0, stats
        assert not any(getattr(stats.engine, name) for name in GAUGES), stats
        health = consumer.health()
        assert (health.active, health.in_flight) == (0, 0), health
        for name in {*ENGINE.values(), *OUTCOMES}:
            self.counters[name] += getattr(stats.engine, name)
        for name in (*CONSUMER.values(), "retried"):
            self.counters[name] += getattr(stats, name)

    async def check(self) -> None:
        """Compares them, once nothing runs any more."""
        await self._client._flush_core_events()
        counters, events = self.counters, Counter[str]()
        for (queue, kind), count in self._events.items():
            assert kind != "events.dropped", "events were dropped: nothing to compare"
            if queue in self._queues:
                events[kind] += count
        wrong = {
            f"{kind} != {name}": (events[kind], counters[name])
            for kind, name in {**ENGINE, **CONSUMER}.items()
            if events[kind] != counters[name]
        }
        assert not wrong, f"events and counters differ: {wrong}"
        # The event also tells of a retry that came too late, which the engine counts as failures of these.
        assert events["message.ack_failed"] >= counters["ack_failures"], (events, counters)
        # A settlement whose wait a stop cuts off is counted as made, and may fail after that.
        retried = counters["messages_retried"] + counters["messages_requeued"]
        failed = counters["retry_failures"] + counters["requeue_failures"]
        assert retried <= counters["retried"] <= retried + failed, f"retried is {counters['retried']}: {dict(counters)}"
        outcomes = sum(counters[name] for name in OUTCOMES)
        received = counters["messages_received"]
        assert outcomes >= received, f"{received} messages received, {outcomes} outcomes: {dict(counters)}"
