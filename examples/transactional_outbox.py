"""Transactional outbox with SQLite: the business write and the message commit together.

1. In one database transaction, insert the order and the encoded message (``topic.prepare``).
2. A relay publishes pending outbox rows and marks them published (at-least-once; the message id
   is stable, so consumers deduplicate with the idempotency middleware or FIFO deduplication).

``fanferro.outbox.SqliteOutbox`` keeps the rows; docs/guides/patterns.md has a store for PostgreSQL,
and how to check one you write. Run: uv run python -m examples.transactional_outbox
"""

from __future__ import annotations

import asyncio
import dataclasses
import sqlite3
import tempfile
from pathlib import Path

import fanferro
from examples._common import make_client, unique
from fanferro.outbox import OutboxRelay, SqliteOutbox


@fanferro.message_type("shop.order_created.v1")
@dataclasses.dataclass
class OrderCreated:
    order_id: str
    total: int


async def place_order(db: sqlite3.Connection, outbox: SqliteOutbox, topic: fanferro.Topic, order_id: str) -> None:
    """The unit of work: the order row and its event are committed atomically."""
    message = await topic.prepare(OrderCreated(order_id=order_id, total=42))
    with db:  # one transaction
        db.execute("INSERT INTO orders (id) VALUES (?)", (order_id,))
        outbox.add(db, message)


async def main() -> list[str]:
    with tempfile.TemporaryDirectory() as directory:
        return await relay_orders(Path(directory) / "shop.db")


async def relay_orders(path: Path) -> list[str]:
    client = make_client()
    topic = client.topic(unique("orders"))
    queue = client.queue(unique("order-events"))
    client.subscription(topic, queue)
    outbox = SqliteOutbox(path)
    await outbox.create_table()
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE orders (id TEXT PRIMARY KEY)")
    received: list[str] = []
    consumer = client.consumer(queue, wait_time=1)

    @consumer.route(OrderCreated)
    async def handle(order: OrderCreated) -> None:
        received.append(order.order_id)

    async with client:
        for order_id in ("a-1", "a-2", "a-3"):
            await place_order(db, outbox, topic, order_id)
        relay = OutboxRelay(client, outbox)
        published = await relay.run_once()  # in production: await client.run(), which runs relays too
        print(f"relayed {published} messages")
        await consumer.run_until_idle(timeout=30)

    db.close()
    print(f"received {sorted(received)}")
    return sorted(received)


if __name__ == "__main__":
    asyncio.run(main())
