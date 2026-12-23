"""The PostgreSQL store of the patterns guide, as printed there, against a real PostgreSQL.

Skipped without a server and asyncpg (a CI job has both)::

    FANFERRO_TEST_POSTGRES_URL=postgresql://postgres@localhost/postgres \\
        uv run --with asyncpg pytest tests/integration/test_outbox_postgres.py
"""

from __future__ import annotations

import logging
import os
import re
import uuid
from collections.abc import AsyncIterator, Sequence
from pathlib import Path
from typing import Any

import pytest

from fanferro import PreparedMessage
from fanferro.outbox import OutboxRecord
from fanferro.testing import OutboxContractError, check_outbox_store, memory_client

URL = os.environ.get("FANFERRO_TEST_POSTGRES_URL")
if not URL:
    pytest.skip("FANFERRO_TEST_POSTGRES_URL is not set", allow_module_level=True)
asyncpg: Any = pytest.importorskip("asyncpg")

GUIDE = (Path(__file__).resolve().parents[2] / "docs" / "guides" / "patterns.md").read_text(encoding="utf-8")


def _block(language: str, start: str) -> str:
    found = re.search(rf"^```{language}\n({re.escape(start)}.*?)^```", GUIDE, re.DOTALL | re.MULTILINE)
    assert found, f"docs/guides/patterns.md has no {language} block that starts with {start!r}"
    return found[1]


@pytest.fixture
async def pool() -> AsyncIterator[Any]:
    """A pool on an empty schema of its own, with the guide's table."""
    schema = f"outbox_{uuid.uuid4().hex[:8]}"
    async with asyncpg.create_pool(URL, server_settings={"search_path": schema}, min_size=1, max_size=8) as pool:
        await pool.execute(f"CREATE SCHEMA {schema}")
        try:
            await pool.execute(_block("sql", "CREATE TABLE outbox"))
            yield pool
        finally:
            await pool.execute(f"DROP SCHEMA {schema} CASCADE")


def _store_class(source: str) -> Any:
    names: dict[str, Any] = {
        "asyncpg": asyncpg,
        "OutboxRecord": OutboxRecord,
        "PreparedMessage": PreparedMessage,
        "Sequence": Sequence,
        "logger": logging.getLogger("application"),
    }
    exec(source, names)  # the guide's code
    return names["MyPostgresOutbox"]


async def _check(pool: Any, store: Any, relays: int = 3) -> None:
    async def add(message: PreparedMessage) -> None:
        await pool.execute(
            "INSERT INTO outbox (id, message, fifo_group) VALUES ($1, $2, $3)",
            message.message_id,
            message.to_json(),
            message.fifo_group,
        )

    await check_outbox_store(lambda: store(pool, lease=5), add, lease=5, relays=relays)


@pytest.mark.parametrize("relays", [2, 6])
async def test_the_store_of_the_guide_keeps_the_contract(pool: Any, relays: int) -> None:
    await _check(pool, _store_class(_block("python", "class MyPostgresOutbox")), relays)
    assert await pool.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL AND abandoned_at IS NULL") == 0
    assert await pool.fetchval("SELECT count(*) FROM outbox WHERE claimed_until IS NOT NULL") == 0


async def test_rows_that_cannot_be_read_hide_no_others(pool: Any) -> None:
    store = _store_class(_block("python", "class MyPostgresOutbox"))(pool, lease=60)
    client = memory_client()
    fifo, standard = client.queue("stuck.fifo"), client.queue("moving")
    async with client:
        group = [await fifo.prepare({"n": n}, group_id="g") for n in range(12)]
        unreadable = [await standard.prepare({"n": n}) for n in range(10)]
        others = [await standard.prepare({"n": n}) for n in range(4)]
    for message in [*group, *unreadable, *others]:
        damaged = message is group[1] or message in unreadable
        await pool.execute(
            "INSERT INTO outbox (id, message, fifo_group) VALUES ($1, $2, $3)",
            message.message_id,
            "{}" if damaged else message.to_json(),
            message.fifo_group,
        )
    first = await store.claim_batch(3)
    assert [r.id for r in first] == [group[0].message_id]
    await store.release(first)  # its destination refuses it: the group waits, more rows than a claim takes
    ids = [m.message_id for m in others]
    assert [r.id for r in await store.claim_batch(3)] == ids[:2], "behind ten rows that cannot be read"
    assert [r.id for r in await store.claim_batch(3)] == ids[2:]
    assert await store.claim_batch(3) == []


async def test_without_the_advisory_lock_two_relays_get_one_group(pool: Any) -> None:
    source = _block("python", "class MyPostgresOutbox")
    lock = "SELECT pg_advisory_xact_lock(hashtext('outbox'))"
    assert lock in source
    racy = _store_class(source.replace(lock, "SELECT 1"))

    async def repeatedly() -> None:
        for _ in range(5):  # a race: one run may miss it
            await _check(pool, racy, relays=6)
            await pool.execute("TRUNCATE outbox")

    with pytest.raises(OutboxContractError) as failure:
        await repeatedly()
    # Two claims at once may also lock the same rows in different orders: PostgreSQL then ends one of them.
    if not isinstance(failure.value.__cause__, asyncpg.DeadlockDetectedError):
        assert failure.value.rule in ("one relay per FIFO group", "exclusive claims")
