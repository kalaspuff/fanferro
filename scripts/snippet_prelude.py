"""What the documentation's runnable snippets use without defining it (scripts/check_snippets.py).

Snippets marked ``python run`` run on the memory broker (tests/unit/test_snippets.py) with the
message classes and handlers of the application around them from here. Type checkers read
`snippet_prelude.pyi` instead, which declares these and the other names snippets assume.
"""

from __future__ import annotations

from dataclasses import dataclass

import fanferro as fanferro


@dataclass
class OrderPlaced:
    order_id: str
    amount_cents: int = 0


@dataclass
class OrderCreated:
    id: int


@dataclass
class MyEvent:
    id: str


@dataclass
class PaymentCaptured:
    payment_id: str
    amount: int = 0


@dataclass
class PaymentFailed:
    payment_id: str


@dataclass
class SignedUp:
    email: str


async def book(payment: PaymentCaptured) -> None:
    """A handler of the application."""
