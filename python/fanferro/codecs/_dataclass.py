"""Dataclass codec: dataclasses as JSON, decoded with a small type-directed converter."""

from __future__ import annotations

import contextlib
import dataclasses
import datetime
import decimal
import enum
import functools
import json
import operator
import sys
import types
import typing
import uuid
from collections.abc import (
    Callable,
    Collection,
    Iterable,
    Mapping,
    MutableMapping,
    MutableSequence,
    MutableSet,
    Sequence,
)
from collections.abc import Set as AbstractSet
from contextvars import ContextVar
from typing import Any

from fanferro._utils import printable, substitute
from fanferro.codecs._base import (
    JSON_CONTENT_TYPE,
    EncodedBody,
    SettingsEquality,
    _json_key,
    is_json_content_type,
    loads_json,
    media_type,
    parse_duration,
    referenced_types,
    to_jsonable,
)
from fanferro.errors import DecodeError, EncodeError

__all__ = ["DataclassCodec", "convert"]


@functools.cache
def _hints(cls: type, *, include_extras: bool = False) -> dict[str, Any]:
    try:
        return typing.get_type_hints(cls, include_extras=include_extras)
    except NameError:
        parameters = getattr(cls, "__type_params__", ())
        if not parameters:
            raise
        # Early Python 3.12 releases (3.12.3, for one) do not resolve the type parameters of
        # `class Box[T]` in string annotations (`from __future__ import annotations`).
        localns = {parameter.__name__: parameter for parameter in parameters}
        return typing.get_type_hints(cls, localns=localns, include_extras=include_extras)


# Converters are compiled once per target type: a function per type that checks and converts a
# value without inspecting the type again. JSON paths for error messages are built lazily, only
# when a value does not fit: a path is the root string or `(parent path, segment, kind)`.
type _Path = str | tuple[Any, Any, int]
type _Converter = Callable[[Any, _Path], Any]
_FIELD, _INDEX, _KEY = 0, 1, 2
_CONVERTERS: dict[Any, _Converter] = {}


def _render(path: _Path) -> str:
    parts: list[str] = []
    while isinstance(path, tuple):
        path, segment, kind = path
        parts.append(segment if kind == _FIELD else f"[{segment}]" if kind == _INDEX else f".{printable(str(segment))}")
    parts.append(path)
    parts.reverse()
    return "".join(parts)


def _kind(value: Any) -> str:
    """What a value of a message is, for errors: its type, never the value (personal data, maybe)."""
    return "null" if value is None else f"a {type(value).__name__} value"


def convert(value: Any, target: Any, path: str = "$") -> Any:
    """Converts JSON data into ``target`` (dataclasses, containers, enums, dates, UUIDs, ...).

    Raises:
        DecodeError: When ``value`` does not fit ``target``; the message includes a JSON path.
    """
    return _converter(target)(value, path)


def _converter(target: Any) -> _Converter:
    # Equal typing constructs can be spelled differently (`int | str` and `str | int`, or
    # `Optional[int]` and `int | None` before Python 3.14), and error messages show the spelling,
    # so they are cached by it too. Classes are equal only to themselves.
    key = target if isinstance(target, type) else (target, repr(target))
    try:
        return _CONVERTERS[key]
    except KeyError:
        return _compile(target, key)
    except TypeError:  # unhashable typing construct: compiled for every use
        return _compile(target, None)


def _compile(target: Any, key: Any) -> _Converter:
    if isinstance(target, type) and dataclasses.is_dataclass(target):
        # Registered before its fields are compiled (on first use), so recursive types work.
        converter = _dataclass_converter(target)
    else:
        converter = _type_converter(target)
    if key is not None:
        _CONVERTERS[key] = converter
    return converter


def _identity(value: Any, path: _Path) -> Any:
    return value


# Abstract collection types are decoded into the concrete type JSON arrays and objects map to.
_ABSTRACT_SEQUENCES: dict[Any, Any] = {
    Sequence: list,
    MutableSequence: list,
    Collection: list,
    Iterable: list,
    AbstractSet: set,
    MutableSet: set,
}


def _type_parameters(cls: Any) -> tuple[Any, ...]:
    """The type parameters of a generic class (``class Box[T]`` or ``Generic[T]``)."""
    return getattr(cls, "__type_params__", ()) or getattr(cls, "__parameters__", ())


def _lazy(resolve: Callable[[], Any]) -> _Converter:
    """The converter of the type ``resolve()`` returns, compiled on first use.

    A type alias may refer to itself (``type Json = dict[str, Json] | list[Json] | str | ...``): its
    converter is cached before that reference is compiled.
    """
    compiled: _Converter | None = None

    def convert_resolved(value: Any, path: _Path) -> Any:
        nonlocal compiled
        if compiled is None:
            compiled = _converter(resolve())
        return compiled(value, path)

    return convert_resolved


def _type_converter(target: Any) -> _Converter:
    if target is Any or target is object:
        return _identity
    if isinstance(target, typing.TypeAliasType):  # `type When = datetime` (PEP 695)
        return _lazy(lambda: target.__value__)
    if isinstance(target, typing.NewType):
        return _converter(target.__supertype__)
    origin = typing.get_origin(target)
    args = typing.get_args(target)
    if isinstance(origin, typing.TypeAliasType):  # a generic alias: `type Pair[T] = ...` as `Pair[int]`
        parameters = dict(zip(origin.__type_params__, args, strict=False))
        return _lazy(lambda: substitute(origin.__value__, parameters))
    if origin is typing.Annotated:
        return _converter(args[0])
    if origin in (typing.Union, types.UnionType):
        return _union_converter(target, args)
    if origin is typing.Literal:
        return _literal_converter(args)
    if origin in (list, set, frozenset, tuple) or origin in _ABSTRACT_SEQUENCES:
        return _sequence_converter(_ABSTRACT_SEQUENCES.get(origin, origin), args)
    if origin in (dict, Mapping, MutableMapping):
        return _mapping_converter(args)
    if isinstance(origin, type) and dataclasses.is_dataclass(origin):  # a generic dataclass: `Box[Item]`
        return _dataclass_converter(origin, dict(zip(_type_parameters(origin), args, strict=False)))
    if typing.is_typeddict(target):
        return _typed_dict_converter(target)
    if typing.is_typeddict(origin):  # a generic TypedDict: `Page[Item]`
        return _typed_dict_converter(origin, dict(zip(_type_parameters(origin), args, strict=False)))
    if _is_named_tuple(target):
        return _named_tuple_converter(target)
    if _is_named_tuple(origin):  # a generic NamedTuple: `Pair[int]`
        return _named_tuple_converter(origin, dict(zip(_type_parameters(origin), args, strict=False)))
    if target in (tuple, set, frozenset):  # bare annotations: `tuple[Any, ...]`, `set[Any]`
        return _sequence_converter(target, ())
    if isinstance(target, type):
        return _class_converter(target)
    return _identity


def _is_named_tuple(target: Any) -> bool:
    return isinstance(target, type) and issubclass(target, tuple) and hasattr(target, "_fields")


class _Attempts:
    """What the outermost union of a value, and the unions in it, tried so far.

    Members of a union are converted one after another, and each converts the unions inside it again:
    without the results, the work would double with every level of nesting.
    """

    __slots__ = ("met_model", "results", "without_models")

    def __init__(self) -> None:
        self.without_models = False
        """Whether models are refused for now, as if no member could be, or hold, one."""
        self.met_model = False
        """Whether a model was refused since this was last cleared."""
        self.results: dict[tuple[int, _Converter, bool], tuple[Any, Any, DecodeError | None, bool]] = {}
        """By id of an object or array, union and :attr:`without_models`: what was converted (kept, since another
        may get the id of one that is gone), its value or error, and whether a model was met."""


_ATTEMPTS: ContextVar[_Attempts | None] = ContextVar("fanferro_union_attempts", default=None)


def _union_converter(target: Any, args: tuple[Any, ...]) -> _Converter:
    nullable = type(None) in args
    members = [arg for arg in args if arg is not type(None)]
    converters = [_converter(member) for member in members]
    plain = all(isinstance(member, type) and member in _PLAIN_TYPES for member in members)
    with_models: list[_Converter] | None = None

    def first_fit(converters: list[_Converter], value: Any, path: _Path) -> Any:
        errors = []
        for convert_member in converters:
            try:
                return convert_member(value, path)
            except DecodeError as error:
                errors.append(_shortened(str(error)))
        raise DecodeError(f"{_render(path)}: value matches no member of {target}: {'; '.join(errors)}")

    def attempt(attempts: _Attempts, value: Any, path: _Path) -> Any:
        nonlocal with_models
        if attempts.without_models:
            return first_fit(converters, value, path)
        # Models ignore the fields they do not know, so one may fit what was sent as another member: they
        # are tried only for what fits nothing else.
        attempts.without_models, attempts.met_model = True, False
        try:
            return first_fit(converters, value, path)
        except DecodeError:
            if not attempts.met_model:
                raise
        finally:
            attempts.without_models = False
        if with_models is None:
            with_models = _with_models(members, converters)
        return first_fit(with_models, value, path)

    def remembered(attempts: _Attempts, value: Any, path: _Path) -> Any:
        if not isinstance(value, dict | list):
            return attempt(attempts, value, path)
        key = (id(value), convert_union, attempts.without_models)
        known = attempts.results.get(key)
        if known is None:
            met_before, attempts.met_model = attempts.met_model, False
            result, failure = None, None
            try:
                result = attempt(attempts, value, path)
            except DecodeError as error:
                failure = error
            known = attempts.results[key] = (value, result, failure, attempts.met_model)
            attempts.met_model = met_before
        _, result, failure, met_model = known
        attempts.met_model = attempts.met_model or met_model
        if failure is not None:
            raise DecodeError(str(failure))
        return result

    def convert_union(value: Any, path: _Path) -> Any:
        if value is None and nullable:
            return None
        if plain:
            return first_fit(converters, value, path)
        attempts = _ATTEMPTS.get()
        if attempts is not None:
            return remembered(attempts, value, path)
        attempts = _Attempts()
        token = _ATTEMPTS.set(attempts)
        try:
            return attempt(attempts, value, path)
        finally:
            _ATTEMPTS.reset(token)

    return convert_union


def _shortened(text: str) -> str:
    """An error inside the error of a union, which would double in length with every level of nesting."""
    return text if len(text) <= _LONGEST_NESTED_ERROR else f"{text[:_LONGEST_NESTED_ERROR]}..."


_LONGEST_NESTED_ERROR = 500


def _with_models(members: list[Any], converters: list[_Converter]) -> list[_Converter]:
    """The converters of a union's members, with one for all models among them, or for all lists or dicts of models.

    Pydantic knows which of several models fits best; the first that fits may not be the one that was sent.
    """
    flat = [inner for member in members for inner in _union_members(member)]
    forms = [_as_models(member) for member in flat]
    models = [form for form in forms if form is not None]
    if len(models) < 2:
        return converters
    others = [_converter(member) for member, form in zip(flat, forms, strict=True) if form is None]
    return [*others, _model_converter(_union(models))]


def _union(members: list[Any]) -> Any:
    return functools.reduce(operator.or_, members)


def _unwrapped(target: Any, aliases: tuple[Any, ...]) -> tuple[Any, tuple[Any, ...]]:
    """What ``type`` aliases, ``NewType`` and ``Annotated`` stand for, and ``aliases`` with those met on the way.

    An alias that is among ``aliases`` already, inside its own definition, is left as it is.
    """
    while True:
        origin = typing.get_origin(target)
        alias = target if isinstance(target, typing.TypeAliasType) else origin
        if isinstance(alias, typing.TypeAliasType):
            if alias in aliases:
                return target, aliases
            aliases = (*aliases, alias)
            arguments = dict(zip(alias.__type_params__, typing.get_args(target), strict=False))
            target = substitute(alias.__value__, arguments)
        elif isinstance(target, typing.NewType):
            target = target.__supertype__
        elif origin is typing.Annotated:
            target = typing.get_args(target)[0]
        else:
            return target, aliases


def _union_members(target: Any, aliases: tuple[Any, ...] = ()) -> list[Any]:
    """The members of a union, and of the unions among them, without ``None``; a list of any other type."""
    inner, aliases = _unwrapped(target, aliases)
    if typing.get_origin(inner) not in (typing.Union, types.UnionType):
        return [target]
    members = [arg for arg in typing.get_args(inner) if arg is not type(None)]
    return [member for arg in members for member in _union_members(arg, aliases)]


def _as_models(target: Any, aliases: tuple[Any, ...] = ()) -> Any:
    """``target`` as pydantic is to read it, if it is a model, or a list, set or ``dict[str, ...]`` of models.

    ``None`` for anything else, which pydantic may read otherwise than the converters here do.
    """
    target, aliases = _unwrapped(target, aliases)
    origin, args = typing.get_origin(target), typing.get_args(target)
    origin = _ABSTRACT_SEQUENCES.get(origin, origin)
    if origin in (typing.Union, types.UnionType):
        forms = [arg if arg is type(None) else _as_models(arg, aliases) for arg in args]
        return None if None in forms else _union(forms)
    if not args:  # a class, or a bare `typing.List` or `typing.Dict`
        return target if origin is None and _is_model(target) else None
    if origin in (list, set, frozenset) or (origin is tuple and args[1:] == (...,)):
        item = _as_models(args[0], aliases)
        if item is None:
            return None
        return types.GenericAlias(origin, (item, ...) if origin is tuple else item)
    if origin in (dict, Mapping, MutableMapping):
        item = _as_models(args[1], aliases) if _key_type(args[0]) is str else None
        return None if item is None else dict[str, item]
    return None


def _is_model(target: Any) -> bool:
    pydantic = sys.modules.get("pydantic")
    return pydantic is not None and isinstance(target, type) and issubclass(target, pydantic.BaseModel)


def _literal_converter(args: tuple[Any, ...]) -> _Converter:
    # Enum members are written as their values (`Literal[Color.RED]` as "red"): matched by value,
    # and of the same JSON type, so that `1` does not match a member whose value is `True`.
    members = [(to_jsonable(arg.value), arg) for arg in args if isinstance(arg, enum.Enum)]
    others = tuple(arg for arg in args if not isinstance(arg, enum.Enum))

    def convert_literal(value: Any, path: _Path) -> Any:
        for written, member in members:
            if written == value and type(written) is type(value):
                return member
        if value in others:
            return value
        raise DecodeError(f"{_render(path)}: expected one of {args!r}, got {_kind(value)}")

    return convert_literal


def _sequence_converter(origin: Any, args: tuple[Any, ...]) -> _Converter:
    if origin is tuple and args and args[-1] is not Ellipsis:
        members = [_converter(arg) for arg in args]

        def convert_fixed_tuple(value: Any, path: _Path) -> Any:
            if not isinstance(value, list):
                raise DecodeError(f"{_render(path)}: expected an array, got {type(value).__name__}")
            if len(members) != len(value):
                raise DecodeError(f"{_render(path)}: expected {len(members)} items, got {len(value)}")
            pairs = enumerate(zip(value, members, strict=True))
            return tuple(member(item, (path, i, _INDEX)) for i, (item, member) in pairs)

        return convert_fixed_tuple

    item = _converter(args[0] if args else Any)
    container: Any = origin if origin in (set, frozenset, tuple) else None

    def convert_items(value: Any, path: _Path) -> Any:
        if not isinstance(value, list):
            raise DecodeError(f"{_render(path)}: expected an array, got {type(value).__name__}")
        items = [item(entry, (path, i, _INDEX)) for i, entry in enumerate(value)]
        return items if container is None else container(items)

    return convert_items


# JSON object keys are strings (the codecs write other keys with str()): parsed back for these types.
_KEY_PARSERS: dict[type, Callable[[str], Any]] = {
    int: int,
    float: float,
    bool: {"True": True, "False": False, "true": True, "false": False}.__getitem__,
}


def _key_type(target: Any) -> Any:
    """The type a key annotation stands for: ``NewType``, ``Annotated`` and ``type`` aliases unwrapped."""
    while True:
        if isinstance(target, typing.TypeAliasType):
            target = target.__value__
        elif isinstance(target, typing.NewType):
            target = target.__supertype__
        elif typing.get_origin(target) is typing.Annotated:
            target = typing.get_args(target)[0]
        else:
            return target


def _key_parser(target: Any) -> Callable[[str], Any] | None:
    """How a key of ``target`` is read back from the string encoding wrote (``None``: as it is)."""
    target = _key_type(target)
    if typing.get_origin(target) is typing.Literal:
        # Encoding writes the value of a literal the converter takes (enum members by their value).
        by_text = {
            text: to_jsonable(arg.value if isinstance(arg, enum.Enum) else arg)
            for arg in typing.get_args(target)
            if not isinstance(arg, str)
            for text in {_json_key(arg), _json_key(arg).lower()}
        }
        return by_text.__getitem__ if by_text else None
    if not isinstance(target, type):
        return None
    if issubclass(target, enum.Enum):
        # By value; fanferro 0.5 wrote members of (str, Enum) and (int, Enum) classes by name.
        by_text = {str(member): member for member in target} | {str(member.value): member for member in target}
        return by_text.__getitem__
    return _KEY_PARSERS.get(target)


def _key_converter(target: Any) -> _Converter:
    convert_key = _converter(target)
    parse = _key_parser(target)
    if parse is None:
        return convert_key

    def convert_string_key(value: Any, path: _Path) -> Any:
        if isinstance(value, str):
            with contextlib.suppress(KeyError, ValueError):  # not parseable: reported by `convert_key`
                value = parse(value)
        return convert_key(value, path)

    return convert_string_key


def _mapping_converter(args: tuple[Any, ...]) -> _Converter:
    key_type, value_type = args or (Any, Any)
    key, item = _key_converter(key_type), _converter(value_type)

    def convert_mapping(value: Any, path: _Path) -> Any:
        if not isinstance(value, dict):
            raise DecodeError(f"{_render(path)}: expected an object, got {type(value).__name__}")
        return {key(k, (path, k, _KEY)): item(v, (path, k, _KEY)) for k, v in value.items()}

    return convert_mapping


def _dataclass_converter(target: type, types_by_parameter: Mapping[Any, Any] | None = None) -> _Converter:
    from fanferro.codecs._pydantic import create_dataclass, is_pydantic_dataclass

    compiled: list[tuple[str, str, _Converter, bool]] | None = None
    validates = is_pydantic_dataclass(target)

    def fields() -> list[tuple[str, str, _Converter, bool]]:
        # On first use: the hints may refer to classes defined later, or to this class itself.
        nonlocal compiled
        hints = _hints(target)
        result = []
        for f in dataclasses.fields(target):
            if f.init:
                required = f.default is dataclasses.MISSING and f.default_factory is dataclasses.MISSING
                hint = substitute(hints.get(f.name, Any), types_by_parameter or {})
                result.append((f.name, f".{f.name}", _converter(hint), required))
        compiled = result
        return result

    def convert_dataclass(value: Any, path: _Path) -> Any:
        if not isinstance(value, dict):
            raise DecodeError(f"{_render(path)}: expected an object for {target.__name__}, got {type(value).__name__}")
        kwargs = {}
        for name, segment, convert_field, required in fields() if compiled is None else compiled:
            if name in value:
                kwargs[name] = convert_field(value[name], (path, segment, _FIELD))
            elif required:
                raise DecodeError(f"{_render(path)}: missing required field {name!r} for {target.__name__}")
        if validates:
            return create_dataclass(target, kwargs, lambda: _render(path))
        return target(**kwargs)

    return convert_dataclass


def _named_tuple_converter(target: type, types_by_parameter: Mapping[Any, Any] | None = None) -> _Converter:
    """Named tuples, from objects (as fanferro writes them) or arrays (their fields in order)."""
    compiled: list[tuple[str, str, _Converter, bool]] | None = None

    def fields() -> list[tuple[str, str, _Converter, bool]]:
        nonlocal compiled
        hints = _hints(target)
        defaults: Mapping[str, Any] = getattr(target, "_field_defaults", {})
        compiled = [
            (
                name,
                f".{name}",
                _converter(substitute(hints.get(name, Any), types_by_parameter or {})),
                name not in defaults,
            )
            for name in getattr(target, "_fields", ())
        ]
        return compiled

    def convert_named_tuple(value: Any, path: _Path) -> Any:
        members = fields() if compiled is None else compiled
        if isinstance(value, list):
            required = sum(1 for *_, needed in members if needed)
            if not required <= len(value) <= len(members):
                expected = str(len(members)) if required == len(members) else f"{required}-{len(members)}"
                raise DecodeError(f"{_render(path)}: expected {expected} items for {target.__name__}, got {len(value)}")
            pairs = enumerate(zip(value, members, strict=False))
            return target(*(convert_member(item, (path, i, _INDEX)) for i, (item, (_, _, convert_member, _)) in pairs))
        if not isinstance(value, dict):
            raise DecodeError(
                f"{_render(path)}: expected an object or an array for {target.__name__}, got {type(value).__name__}"
            )
        kwargs = {}
        for name, segment, convert_member, required in members:
            if name in value:
                kwargs[name] = convert_member(value[name], (path, segment, _FIELD))
            elif required:
                raise DecodeError(f"{_render(path)}: missing required field {name!r} for {target.__name__}")
        return target(**kwargs)

    return convert_named_tuple


# Qualifiers of TypedDict keys, unwrapped from their hints (ReadOnly is new in Python 3.13).
_KEY_QUALIFIERS = tuple(
    qualifier
    for qualifier in (typing.Annotated, typing.Required, typing.NotRequired, getattr(typing, "ReadOnly", None))
    if qualifier is not None
)


def _typed_dict_converter(target: type, types_by_parameter: Mapping[Any, Any] | None = None) -> _Converter:
    """TypedDicts: dicts whose declared keys are converted to their types (other keys are kept)."""
    compiled: tuple[dict[str, _Converter], frozenset[str]] | None = None

    def keys() -> tuple[dict[str, _Converter], frozenset[str]]:
        nonlocal compiled
        # `__required_keys__` ignores `Required`/`NotRequired` in string annotations (`from
        # __future__ import annotations`): they are read from the hints.
        required = set(getattr(target, "__required_keys__", ()))
        converters = {}
        for name, hint in _hints(target, include_extras=True).items():
            while (origin := typing.get_origin(hint)) in _KEY_QUALIFIERS:
                if origin is typing.Required:
                    required.add(name)
                elif origin is typing.NotRequired:
                    required.discard(name)
                hint = typing.get_args(hint)[0]
            converters[name] = _converter(substitute(hint, types_by_parameter or {}))
        compiled = (converters, frozenset(required))
        return compiled

    def convert_typed_dict(value: Any, path: _Path) -> Any:
        if not isinstance(value, dict):
            raise DecodeError(f"{_render(path)}: expected an object for {target.__name__}, got {type(value).__name__}")
        converters, required = keys() if compiled is None else compiled
        for name in required:
            if name not in value:
                raise DecodeError(f"{_render(path)}: missing required key {name!r} for {target.__name__}")
        return {
            key: converters[key](item, (path, key, _KEY)) if key in converters else item for key, item in value.items()
        }

    return convert_typed_dict


_PARSERS: dict[type, Callable[[Any], Any]] = {
    datetime.datetime: datetime.datetime.fromisoformat,
    datetime.date: datetime.date.fromisoformat,
    datetime.time: datetime.time.fromisoformat,
    datetime.timedelta: parse_duration,
    uuid.UUID: lambda value: uuid.UUID(str(value)),
    decimal.Decimal: lambda value: decimal.Decimal(str(value)),
}


_PLAIN_TYPES = frozenset({str, int, float, bool, bytes, *_PARSERS})
"""Types that are, and hold, no models."""


def _model_converter(target: Any) -> _Converter:
    """The converter of a pydantic model, which ``to_jsonable`` writes as a model's body, or of a union of them."""
    from fanferro.codecs._pydantic import read_json

    def convert_model(value: Any, path: _Path) -> Any:
        attempts = _ATTEMPTS.get()
        if attempts is not None and attempts.without_models:
            attempts.met_model = True
            raise DecodeError(f"{_render(path)}: cannot convert {type(value).__name__} to {target.__name__}")
        try:
            # As JSON: strict models take text for a datetime or a UUID only there.
            return read_json(target, json.dumps(value))
        except DecodeError as error:
            raise DecodeError(f"{_render(path)}: {error}") from None

    return convert_model


def _class_converter(target: type) -> _Converter:
    if _is_model(target):
        return _model_converter(target)
    if issubclass(target, enum.Enum):

        def convert_enum(value: Any, path: _Path) -> Any:
            try:
                return target(value)
            except ValueError:
                raise DecodeError(f"{_render(path)}: expected a {target.__name__} value, got {_kind(value)}") from None

        return convert_enum
    if target is bool:

        def convert_bool(value: Any, path: _Path) -> Any:
            if isinstance(value, bool):
                return value
            raise DecodeError(f"{_render(path)}: expected a boolean, got {type(value).__name__}")

        return convert_bool
    if target is int:

        def convert_int(value: Any, path: _Path) -> Any:
            if isinstance(value, int) and not isinstance(value, bool):
                return value
            raise DecodeError(f"{_render(path)}: expected an integer, got {type(value).__name__}")

        return convert_int
    if target is float:

        def convert_float(value: Any, path: _Path) -> Any:
            if isinstance(value, int | float) and not isinstance(value, bool):
                try:
                    return float(value)
                except OverflowError:  # an integer of more than about 300 digits
                    raise DecodeError(f"{_render(path)}: the number is too large for a float") from None
            raise DecodeError(f"{_render(path)}: expected a number, got {type(value).__name__}")

        return convert_float
    if target is str:

        def convert_str(value: Any, path: _Path) -> Any:
            if isinstance(value, str):
                return value
            raise DecodeError(f"{_render(path)}: expected a string, got {type(value).__name__}")

        return convert_str
    parse = _PARSERS.get(target)
    if parse is not None:

        def convert_parsed(value: Any, path: _Path) -> Any:
            try:
                return parse(value)
            except (TypeError, ValueError, OverflowError, decimal.InvalidOperation):
                raise DecodeError(f"{_render(path)}: cannot convert {_kind(value)} to {target.__name__}") from None

        return convert_parsed

    def convert_instance(value: Any, path: _Path) -> Any:
        if target is bytes:
            if isinstance(value, str):
                return value.encode()
            if isinstance(value, list):
                try:
                    return bytes(value)
                except (TypeError, ValueError):
                    raise DecodeError(f"{_render(path)}: expected a list of byte values (0-255)") from None
        expected: Any = target
        if isinstance(value, expected):
            return value
        raise DecodeError(f"{_render(path)}: cannot convert {type(value).__name__} to {target.__name__}")

    return convert_instance


def _converted(target: Any) -> bool:
    """Whether the converter turns JSON data into something else for ``target``."""
    if typing.get_origin(target) in (tuple, set, frozenset) or target in (tuple, set, frozenset):
        return True
    return isinstance(target, type) and (
        dataclasses.is_dataclass(target)
        or issubclass(target, enum.Enum)
        or target in _PARSERS
        or _is_named_tuple(target)
    )


# One encoder for every call: json.dumps would create one per call for these options.
_ENCODER = json.JSONEncoder(separators=(",", ":"), ensure_ascii=False)


class DataclassCodec(SettingsEquality):
    """Encodes dataclass instances as JSON and decodes JSON into dataclasses.

    Nested dataclasses (generic ones too), lists, dicts (with int, float, bool or enum keys too),
    tuples, named tuples, sets, TypedDicts, optionals/unions, literals (of enum members too),
    enums, datetimes, dates, timedeltas (ISO 8601 durations; seconds are read too), UUIDs,
    Decimals, pydantic models, ``NewType`` and ``type`` aliases are converted according to the field type hints.
    """

    name = "dataclass"

    def __init__(self, content_type: str = JSON_CONTENT_TYPE) -> None:
        self.content_type = content_type

    def can_encode(self, value: object) -> bool:
        return dataclasses.is_dataclass(value) and not isinstance(value, type)

    def encode(self, value: Any) -> EncodedBody:
        try:
            data = _ENCODER.encode(to_jsonable(value)).encode()
        except UnicodeEncodeError as error:  # a lone surrogate: not quoted, the text may be personal data
            raise EncodeError(f"cannot encode {type(value).__name__} as UTF-8: {error.reason}") from None
        except (TypeError, ValueError) as error:
            raise EncodeError(f"cannot encode {type(value).__name__}: {error}") from error
        return EncodedBody(data, self.content_type)

    def can_decode(self, target: Any, content_type: str | None) -> bool:
        if (
            content_type is not None
            and not is_json_content_type(content_type)
            and media_type(content_type) != "text/plain"
        ):
            return False
        if isinstance(target, type) and dataclasses.is_dataclass(target):
            return True
        # Other targets built from what the converter makes of JSON (`list[Item]`, `Item | None`,
        # enums, datetimes, tuples and sets): left to the JSON codec, they stayed plain data.
        return any(_converted(referenced) for referenced in referenced_types(target))

    def decode(self, data: bytes, target: Any, content_type: str | None) -> Any:
        try:
            value = loads_json(data)
        except ValueError as error:
            raise DecodeError(f"message body is not valid JSON: {error}") from error
        try:
            return convert(value, target)
        except RecursionError:
            raise DecodeError("message body is nested too deeply to decode") from None

    def type_name(self, target: Any) -> str | None:
        return None
