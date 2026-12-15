"""Helpers for typing tests that every type checker reads the same way."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import cast


def returns[**P, R](handler: Callable[P, Awaitable[R]]) -> Callable[P, R]:
    """A handler's signature with what its awaitable gives in place of the awaitable.

    ``assert_type(returns(handler)(OrderPlaced("1")), None)`` checks which argument a decorated
    handler takes and what it returns, without spelling out its coroutine type, which checkers name
    differently (``Coroutine`` for mypy and pyrefly, ``CoroutineType`` for pyright and ty). At
    runtime the returned function does nothing: the handler is not called.
    """
    return cast("Callable[P, R]", _nothing)


def _nothing(*args: object, **kwargs: object) -> None:
    return None
