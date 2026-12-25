"""Internal helpers (not part of the public API)."""

from __future__ import annotations

import asyncio
import functools
import inspect
import operator
import types
import typing
import weakref
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from fanferro.errors import ConfigurationError

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

__all__ = [
    "LoopLocal",
    "PendingRun",
    "as_encodable",
    "by_identity",
    "check_choice",
    "encodable",
    "maybe_await",
    "optional_seconds",
    "seconds",
    "substitute",
    "unwrap_alias",
]

type Duration = float | int | timedelta
"""What options in seconds take: a number of seconds, or a ``timedelta``."""


class PendingRun:
    """A call of the ``run()`` of a consumer or an outbox relay whose task has not begun yet: a stop reaches it too."""

    __slots__ = ("__weakref__", "stopped")

    def __init__(self) -> None:
        self.stopped = False


def encodable(text: str) -> bool:
    """Whether UTF-8 can encode ``text`` (it cannot encode a lone surrogate)."""
    if text.isascii():
        return True
    try:
        text.encode()
    except UnicodeEncodeError:
        return False
    return True


def as_encodable(text: str) -> str:
    """``text`` with its lone surrogates, such as those of a file name that is not UTF-8, written as escapes."""
    return text if encodable(text) else text.encode("utf-8", "backslashreplace").decode()


def substitute(hint: Any, types_by_parameter: Mapping[Any, Any]) -> Any:
    """``hint`` with the type variables of a generic type replaced by its arguments.

    Members of unions keep their order. ``hint[arguments]`` would not do: ``typing`` answers it from a
    cache, and may return what it made for an equal union in another order.
    """
    if not types_by_parameter:
        return hint
    if isinstance(hint, typing.TypeVar):
        return types_by_parameter.get(hint, hint)
    parameters = getattr(hint, "__parameters__", ())
    if not parameters:
        return hint
    try:
        if all(isinstance(parameter, typing.TypeVar) for parameter in parameters):
            origin: Any = typing.get_origin(hint)
            if origin in _UNIONS:
                filled = (substitute(member, types_by_parameter) for member in typing.get_args(hint))
                return _union([one for member in filled for one in _members(member)])
            if type(hint) is types.GenericAlias:
                generic = types.GenericAlias(
                    origin, tuple(substitute(arg, types_by_parameter) for arg in hint.__args__)
                )
                return next(iter(generic)) if hint.__unpacked__ else generic  # iterating gives `*tuple[...]`
            if origin is not None and hasattr(
                hint, "copy_with"
            ):  # those of `typing`: `List[T]`, `Annotated[T, ...]`, `Page[T]`
                return hint.copy_with(tuple(substitute(arg, types_by_parameter) for arg in hint.__args__))
        return hint[tuple(types_by_parameter.get(parameter, parameter) for parameter in parameters)]
    except TypeError:
        return hint


_UNIONS = (typing.Union, types.UnionType)


def _union(members: list[Any]) -> Any:
    union = functools.reduce(operator.or_, members)
    if isinstance(union, types.UnionType):
        return union
    # Before Python 3.14, `|` with a type of `typing` is `Union[left, right]`, found in the cache for an equal
    # `left` in another order. With all members in one call, the cache tells them apart by their position.
    union_of: Any = typing.Union
    return union_of[tuple(members)]


def _members(hint: Any) -> tuple[Any, ...]:
    return typing.get_args(hint) if typing.get_origin(hint) in _UNIONS else (hint,)


_MAX_REMEMBERED = 512


def by_identity[T](function: Callable[[Any], T]) -> Callable[[Any], T]:
    """Remembers what ``function`` returns for a type, by the identity of the type.

    Equality is not enough: ``A | B == B | A``, although the order may matter. Handlers keep their
    types for all messages; types written out for each message don't pile up.
    """
    known: dict[int, tuple[Any, T]] = {}  # with the type itself, so that no other gets its id

    @functools.wraps(function)
    def remembered(hint: Any) -> T:
        entry = known.get(id(hint))
        if entry is None:
            entry = (hint, function(hint))
            if len(known) >= _MAX_REMEMBERED:
                known.clear()
            known[id(hint)] = entry
        return entry[1]

    return remembered


@by_identity
def _generic_alias_value(hint: Any) -> Any:
    """What a generic alias with arguments (``Pair[int]``) stands for: one object for all messages."""
    alias = typing.get_origin(hint)
    # As `typing` reads them: `Pair[None]`, `Pair["Order"]`.
    arguments = (typing.ForwardRef(arg) if isinstance(arg, str) else arg for arg in typing.get_args(hint))
    given = (types.NoneType if arg is None else arg for arg in arguments)
    return substitute(alias.__value__, dict(zip(alias.__type_params__, given, strict=False)))


def unwrap_alias(hint: Any) -> Any:
    """What a ``type`` alias (PEP 695) stands for, generic ones and aliases of aliases included.

    Only the outermost type: aliases inside a union or a generic type stay.
    """
    if isinstance(hint, type):  # a class: what nearly every message is decoded into
        return hint
    while True:
        if isinstance(hint, typing.TypeAliasType):
            value = hint.__value__
        elif isinstance(typing.get_origin(hint), typing.TypeAliasType):  # `Pair[int]`
            value = _generic_alias_value(hint)
        else:
            return hint
        if value is hint:  # `type T = T`
            return hint
        hint = value


def seconds(value: Duration, name: str) -> float:
    """Converts a number of seconds or a ``timedelta`` to float seconds (validating it).

    ``None`` is refused like other types (:func:`optional_seconds` keeps it): an option without a
    "none" meaning that took it failed only where it was used.
    """
    if isinstance(value, timedelta):
        value = value.total_seconds()
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise TypeError(f"{name} must be a number of seconds or a timedelta, got {type(value).__name__}")
    try:
        result = float(value)
    except OverflowError:  # an integer of more than about 300 digits
        raise ConfigurationError(f"{name} must be a number of seconds a float can hold, got a larger integer") from None
    if result < 0 or result != result:  # negative or NaN
        raise ConfigurationError(f"{name} must be a non-negative number of seconds, got {value!r}")
    return result


def check_choice(value: object, name: str, choices: tuple[object, ...]) -> None:
    """Rejects a value of a ``Literal`` option that is not one of its ``choices``."""
    if value not in choices:
        raise ConfigurationError(f"{name} must be one of {', '.join(map(repr, choices))}; got {value!r}")


def optional_seconds(value: Duration | None, name: str) -> float | None:
    """Like :func:`seconds` but keeps ``None``."""
    return None if value is None else seconds(value, name)


async def maybe_await[T](value: T | Awaitable[T]) -> T:
    """Awaits ``value`` if it is awaitable (supports sync and async callbacks)."""
    if inspect.isawaitable(value):
        return await value
    return value


def printable(text: str) -> str:
    r"""``text`` with its unprintable characters escaped (``\n``, ``\x1b``, ``\u202e``).

    For text that messages' senders chose (ids, types, keys, error messages) on its way to logs and
    terminals: a newline would forge a log line of its own in plain-text logs, an escape sequence
    would recolour or clear the terminal of whoever reads them.
    """
    if text.isprintable():
        return text
    return "".join(char if char.isprintable() else char.encode("unicode_escape").decode("ascii") for char in text)


def is_async_callable(function: Callable[..., Any]) -> bool:
    """Whether calling ``function`` returns a coroutine (functions, methods, callables, partials)."""
    # A partial's, or a wrapper's of the application. Not hasattr(function, "func"): a Mock has any attribute.
    while inspect.getattr_static(function, "func", None) is not None:
        function = function.func  # type: ignore[attr-defined]  # ty: ignore[unresolved-attribute]
    if inspect.iscoroutinefunction(function):
        return True
    call = getattr(function, "__call__", None)  # noqa: B004 - callable objects with async __call__
    return call is not None and inspect.iscoroutinefunction(call)


class LoopLocal[T]:
    """Holds one value per running event loop (for loop-bound asyncio primitives).

    asyncio locks, events and queues bind to the loop that first uses them. Clients may be
    used from several loops (e.g. one per test), so loop-bound helpers are created per loop.
    """

    def __init__(self, factory: Callable[[], T]) -> None:
        self._factory = factory
        self._values: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, T] = weakref.WeakKeyDictionary()

    def get(self) -> T:
        """Returns the value for the running loop, creating it on first use."""
        loop = asyncio.get_running_loop()
        try:
            return self._values[loop]
        except KeyError:
            value = self._factory()
            self._values[loop] = value
            return value


def cancelled_by_itself() -> bool:
    """Whether a ``CancelledError`` that the running task just caught is its callee's own: nobody cancelled the task.

    A database driver raises one from a future of a connection that went away, or of a pool that closed.
    """
    task = asyncio.current_task()
    return task is not None and not task.cancelling()
