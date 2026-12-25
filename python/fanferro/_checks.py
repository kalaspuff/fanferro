"""Checks options against their annotations when they are set (not part of the public API).

A wrong type was accepted and failed where the option was used: ``Consumer(retry=3)`` when the first message
failed. The annotations are what type checkers read already, so an option that is added is checked as well.
"""

from __future__ import annotations

import collections.abc
import enum
import functools
import importlib
import inspect
import sys
import types
import typing
from collections.abc import Callable, Collection, Iterable, Mapping
from collections.abc import Set as AbstractSet
from typing import Any, Literal

from fanferro._utils import Duration, is_async_callable, seconds, unwrap_alias
from fanferro.errors import ConfigurationError

__all__ = ["check_fields", "check_function", "check_options"]

_NAMED: dict[Any, str] = {
    str: "a string",
    int: "an integer",
    float: "a number",
    bool: "True or False",
    type(None): "None",
    Any: "anything",
}

_NONE = inspect.Parameter.empty
"""In place of the default of an option that has none."""

_WHERE = ("collections.abc", "datetime", "fanferro", "fanferro.codecs", "fanferro.consumer", "fanferro.middleware")
"""Modules whose names annotations use that are imported for type checkers only."""


class _Names(dict[str, Any]):
    """The names an annotation may use: those of its module, and those it imports ``if TYPE_CHECKING``."""

    def __missing__(self, name: str) -> Any:
        for module in _WHERE:
            try:
                return getattr(importlib.import_module(module), name)
            except AttributeError:
                continue
        raise KeyError(name)


@functools.cache
def _annotations(owner: Any) -> dict[str, Any]:
    """The annotations of a function's parameters or a dataclass's fields, evaluated.

    ``Any`` for those that need a package that is not installed (OpenTelemetry's providers).
    """
    names = _Names(vars(sys.modules[owner.__module__]))
    found = {}
    for name, annotation in inspect.get_annotations(owner).items():
        if name == "return":
            continue
        try:
            found[name] = eval(annotation, {}, names) if isinstance(annotation, str) else annotation  # noqa: S307
        except NameError:
            found[name] = Any
    return found


@functools.cache
def _defaults(owner: Any) -> dict[str, Any]:
    """The defaults of a function's parameters or a dataclass's fields, which need no check.

    Applications call ``client.queue(name)`` for each message: checking all its other options took longer than sending.
    """
    return {name: parameter.default for name, parameter in inspect.signature(owner).parameters.items()}


def _members(annotation: Any) -> tuple[Any, ...]:
    """The members of a union, those of its aliases included; else the annotation itself."""
    if annotation is Duration:
        return (annotation,)
    annotation = unwrap_alias(annotation)
    if typing.get_origin(annotation) in (typing.Union, types.UnionType):
        return tuple(member for part in typing.get_args(annotation) for member in _members(part))
    return (annotation,)


def _is_function(annotation: Any) -> bool:
    """Whether it is a ``Callable``, or a protocol of one."""
    kind = typing.get_origin(annotation) or annotation
    return kind is collections.abc.Callable or "__call__" in _protocol(kind)


def _protocol(kind: Any) -> list[str]:
    """The methods of a protocol, none for other types (``typing.get_protocol_members()`` came with Python 3.13)."""
    if not getattr(kind, "_is_protocol", False):
        return []
    return [name for name in kind.__protocol_attrs__ if callable(getattr(kind, name, None))]


def _fits(value: object, annotation: Any) -> bool:
    if annotation is Any or isinstance(annotation, typing.TypeVar):
        return True
    if annotation is Duration:
        return False  # seconds() has checked it, or it is None
    kind, arguments = typing.get_origin(annotation) or annotation, typing.get_args(annotation)
    if kind is Literal:
        # A member of an application's own StrEnum is its text. True is an int that equals 1, and no option's choice.
        return not isinstance(value, bool) and any(
            value == item and isinstance(value, type(item)) for item in arguments
        )
    if _is_function(annotation):
        return callable(value) and not (isinstance(value, type) and _protocol(kind))
    if isinstance(value, type) and kind is not type and not _protocol(kind):
        return False  # the class in place of an object of it: RetryPolicy for RetryPolicy()
    if kind in (int, float):
        return isinstance(value, int if kind is int else int | float) and not isinstance(value, bool)
    if kind is type:
        bound = arguments[0] if arguments else object
        return isinstance(value, type) and (not isinstance(bound, type) or issubclass(value, bound))
    if methods := _protocol(kind):
        # Applications write these: what lacks a method that is seldom used works for them.
        found = [name for name in methods if callable(getattr(value, name, None))]
        if isinstance(value, type):  # it will do if its methods need no object
            own = (classmethod, staticmethod)
            found = [name for name in found if isinstance(inspect.getattr_static(value, name), own)]
        enough = 2 * len(found) >= len(methods) or "encode" in found or "decode" in found  # a codec of one way
        return enough and not isinstance(value, str | bytes)  # which have these, too
    if issubclass(kind, enum.StrEnum):
        return value in list(kind)  # its text will do as well
    if not issubclass(kind, Iterable) or kind is str or not arguments:
        return isinstance(value, kind)
    if issubclass(kind, Mapping):
        keys, values = arguments
        return isinstance(value, Mapping) and all(
            _matches(key, keys) and _matches(item, values) for key, item in value.items()
        )
    # A set will do for a sequence. What can be read once only does where that is what is asked for, and is left unread.
    wanted = kind if kind in (tuple, Iterable) else Collection
    if isinstance(value, str | bytes | Mapping) or not isinstance(value, wanted):
        return False
    return not isinstance(value, Collection) or all(_matches(item, arguments[0]) for item in value)


def _matches(value: object, annotation: Any) -> bool:
    return any(_fits(value, member) for member in _members(annotation))


def _misfit(value: object, annotation: Any) -> str | None:
    """Which item of a mapping or list does not fit, in words: ``"int as the value of 'size'"``."""
    for member in _members(annotation):
        kind, arguments = typing.get_origin(member) or member, typing.get_args(member)
        if not arguments or not isinstance(kind, type) or not issubclass(kind, Iterable):
            continue
        if issubclass(kind, Mapping):
            for key, item in value.items() if isinstance(value, Mapping) else ():
                if not _matches(key, arguments[0]):
                    return f"{_got(key)} as a key"
                if not _matches(item, arguments[1]):
                    return f"{_got(item)} as the value of {key!r}"
        elif isinstance(value, kind if kind is tuple else Collection) and not isinstance(value, str | bytes | Mapping):
            for index, item in enumerate(typing.cast("Collection[object]", value)):
                if not _matches(item, arguments[0]):
                    return f"{_got(item)} as {'an item' if isinstance(value, AbstractSet) else f'item {index}'}"
    return None


def _got(value: object) -> str:
    """What was given, but not the value: it may be a secret."""
    return f"the class {value.__name__}" if isinstance(value, type) else type(value).__name__


def _describe(annotation: Any) -> str:
    """What to write for an option, in words."""
    words: list[str] = []
    for member in _members(annotation):
        kind, arguments = typing.get_origin(member) or member, typing.get_args(member)
        if member is Duration:
            text = "a number of seconds or a timedelta"
        elif kind is Literal:
            text = " or ".join(map(repr, arguments))
        elif kind in _NAMED:
            text = _NAMED[kind]
        elif kind.__name__.startswith("_"):
            continue  # the default that stands for "not given"
        elif _is_function(member):
            text = "a function"
        elif kind is type:
            text = "an exception class" if arguments == (BaseException,) else "a class"
        elif arguments and issubclass(kind, Mapping):
            text = f"a mapping of {_describe(arguments[0])} to {_describe(arguments[1])}"
        elif arguments and issubclass(kind, Iterable):
            text = f"a {'tuple' if kind is tuple else 'list'} (each item {_describe(arguments[0])})"
        else:
            text = f"{'an' if kind.__name__[0] in 'AEIOU' else 'a'} {kind.__name__}"
        if text not in words:
            words.append(text)
    return " or ".join(words)


def _check(name: str, value: object, annotation: Any) -> None:
    members = _members(annotation)
    if Duration in members and (value is not None or types.NoneType not in members):
        seconds(typing.cast("Duration", value), name)
        return
    if _matches(value, annotation):
        return
    choices = [member for member in members if typing.get_origin(member) is Literal]
    if choices and isinstance(value, str | int | None):
        got = repr(value)
    elif not isinstance(value, type) and (item := _misfit(value, annotation)):  # an Enum class has items
        got = f"{_got(value)} with {item}"
    else:
        got = _got(value)
    error = ConfigurationError if choices else TypeError
    raise error(f"{name} must be {_describe(annotation)}, got {got}")


def check_options(function: Callable[..., Any], given: Mapping[str, object], *, but: tuple[str, ...] = ()) -> None:
    """Checks the arguments of ``function`` (its ``locals()`` as it begins), except those named in ``but``.

    Raises:
        TypeError: One is of a wrong type.
        ConfigurationError: One is none of the values it may have.
    """
    defaults = _defaults(function)
    for name, annotation in _annotations(function).items():
        if (value := given[name]) is not defaults.get(name, _NONE) and name not in but:
            _check(name, value, annotation)


def check_fields(options: Any, owner: type) -> None:
    """Checks the fields that the dataclass ``owner`` declares, of which ``options`` is one, or one of a subclass."""
    defaults = _defaults(owner)
    for name, annotation in _annotations(owner).items():
        if (value := getattr(options, name)) is not defaults.get(name, _NONE):
            _check(name, value, annotation)


def check_function(value: Callable[..., Any] | None, name: str) -> None:
    """Refuses an ``async def`` function where its result is used at once."""
    if value is not None and is_async_callable(value):
        raise TypeError(f"{name} must be a plain function, not an async one: its result is used at once")
