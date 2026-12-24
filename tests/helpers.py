"""Message types shared by integration and e2e tests (the flow helpers are in ``fanferro.testing``),
and the example count of property tests."""

from __future__ import annotations

import dataclasses

import pydantic

import fanferro


@fanferro.message_type("test.order_created.v1")
class OrderCreated(pydantic.BaseModel):
    order_id: int
    total: float = 0.0


@fanferro.message_type("test.order_cancelled.v1")
@dataclasses.dataclass
class OrderCancelled:
    order_id: int
    reason: str = ""


def examples(count: int) -> int:
    """How many examples a hypothesis property tries: ``count``, times ``FANFERRO_HYPOTHESIS_SCALE``
    (default 1) to search longer locally."""
    import os

    return count * max(1, int(os.environ.get("FANFERRO_HYPOTHESIS_SCALE", "1")))


def with_size_limit(prepared: fanferro.PreparedMessage, limit: int) -> fanferro.PreparedMessage:
    """``prepared`` for a destination that takes at most ``limit`` bytes: a relay is refused it for its size, as a
    row that a client with ``large_payloads`` stored is by a relay without. ``prepare()`` itself refuses one that is
    too large."""
    return dataclasses.replace(prepared, destination={**prepared.destination, "max_message_size": limit})
