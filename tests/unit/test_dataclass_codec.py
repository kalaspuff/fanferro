"""The dataclass codec's compiled converters behave exactly like the converter they replaced.

`reference_convert` (end of this file) is the converter of fanferro 0.3: it inspected the target
type for every value and built every JSON path eagerly. The compiled converters must give the same
results and the same errors, messages included, except where the reference was wrong: it returned
parametrized generic dataclasses (`Box[int]`) and type aliases unconverted, could not resolve the
hints of `Box` itself on Python 3.12.3, and refused the string keys of `dict[int, ...]` that
encoding writes (tested separately below). Its errors also quoted the values that did not fit,
which reach logs: they name their type now (`_kind`), and escape unprintable characters of keys in
paths, here as in the compiled converters.
"""

from __future__ import annotations

import dataclasses
import datetime
import decimal
import enum
import json
import types
import typing
import uuid
from collections.abc import Callable, Mapping, Sequence
from typing import Annotated, Any, Literal

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from fanferro._utils import printable
from fanferro.codecs._base import iso_duration, parse_duration
from fanferro.codecs._dataclass import _kind, convert
from fanferro.errors import DecodeError
from tests.helpers import examples


class Color(enum.Enum):
    RED = "red"
    BLUE = "blue"


class Level(enum.IntEnum):
    LOW = 1
    HIGH = 2


@dataclasses.dataclass
class Item:
    sku: str
    qty: int = 1


@dataclasses.dataclass
class Order:
    id: uuid.UUID
    items: list[Item]
    color: Color
    created: datetime.datetime
    total: decimal.Decimal
    tags: set[str] = dataclasses.field(default_factory=set)
    note: str | None = None
    kind: Literal["a", "b"] = "a"
    pair: tuple[int, str] = (0, "")
    computed: int = dataclasses.field(default=0, init=False)


@dataclasses.dataclass
class Node:
    name: str
    children: list[Node] = dataclasses.field(default_factory=list)
    parent: Node | None = None


@dataclasses.dataclass
class Box[T]:
    value: T


TARGETS: list[Any] = [
    Any,
    object,
    None,
    int,
    float,
    str,
    bool,
    bytes,
    list,
    dict,
    list[int],
    list[str],
    list[Any],
    tuple[int, str],
    tuple[int, ...],
    tuple[()],
    set[str],
    frozenset[int],
    Sequence[int],
    dict[str, int],
    Mapping[str, Any],
    typing.List[int],  # noqa: UP006 - old spellings must keep working
    typing.Optional[int],  # noqa: UP045
    int | None,
    str | int,
    int | str,  # equal to the one before, spelled differently (as some below)
    typing.Union[str, int],  # noqa: UP007
    int | list[int] | None,
    list[typing.Optional[int]],  # noqa: UP045
    list[int | None],
    Literal["a", "b"],
    Literal["b", "a"],
    Literal[1, True],
    Annotated[int, "meta"],
    Annotated[list[Item], "meta"],
    Color,
    Level,
    datetime.datetime,
    datetime.date,
    datetime.time,
    datetime.timedelta,
    uuid.UUID,
    decimal.Decimal,
    Item,
    Order,
    Node,
    list[Node],
    dict[str, list[Item]],
]

KNOWN: list[tuple[Any, Any]] = [
    ({"sku": "a"}, Item),
    ({"sku": "a", "qty": "2"}, Item),
    ({"qty": 2}, Item),
    (
        {
            "id": "2c6f6c0e-6b3b-4f1d-9c5e-4b8c2a1f0e11",
            "items": [{"sku": "a", "qty": 2}, {"sku": "b"}],
            "color": "red",
            "created": "2026-01-01T10:00:00+00:00",
            "total": "10.50",
            "tags": ["x", "y"],
            "note": None,
            "kind": "b",
            "pair": [1, "one"],
            "computed": 5,
        },
        Order,
    ),
    ({"id": "nope", "items": [], "color": "red", "created": "x", "total": "1"}, Order),
    ({"name": "root", "children": [{"name": "a", "children": [{"name": "b"}]}]}, Node),
    ({"name": "root", "children": [{"name": 1}]}, Node),
    ({"name": "a", "parent": {"name": "b", "parent": 3}}, Node),
    ([1, "a"], tuple[int, str]),
    ([1, "a", 2], tuple[int, str]),
    ([1, 2, 3], tuple[int, ...]),
    ([], tuple[()]),
    ([1, 2], set[str]),
    (["a", "a"], set[str]),
    ({"a": [{"sku": "x"}]}, dict[str, list[Item]]),
    ({"a": [{"sku": "x"}, {"sku": "y", "qty": "no"}]}, dict[str, list[Item]]),
    ("blue", Color),
    ("green", Color),
    (2, Level),
    ("12:30:00", datetime.time),
    ("2026-01-01", datetime.date),
    (90.5, datetime.timedelta),
    (90, datetime.timedelta),
    ("90.5", datetime.timedelta),
    ("P1DT1.5S", datetime.timedelta),
    ("-PT0.000001S", datetime.timedelta),
    ("PT", datetime.timedelta),
    ("P1e3D", datetime.timedelta),
    (True, datetime.timedelta),
    ([1], datetime.timedelta),
    ("x", datetime.timedelta),
    ("1.5e3", decimal.Decimal),
    ("abc", decimal.Decimal),
    ("text", bytes),
    ([104, 105], bytes),
    ([300], bytes),
    ([1.5], bytes),
    ("a", Literal["a", "b"]),
    (True, Literal[1, True]),
    ([1, "x"], int | list[int] | None),
]

json_values = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats(allow_nan=False) | st.text(max_size=8),
    lambda children: st.lists(children, max_size=4) | st.dictionaries(st.text(max_size=6), children, max_size=4),
    max_leaves=10,
)


def outcome(function: Callable[..., Any], value: Any, target: Any, path: str = "$") -> tuple[Any, ...]:
    try:
        return ("value", function(value, target, path))
    except DecodeError as error:
        return ("decode error", str(error))
    except Exception as error:  # other exceptions must be the same too
        return ("raised", type(error), str(error))


@pytest.mark.parametrize(("value", "target"), KNOWN)
def test_known_values_convert_as_before(value: Any, target: Any) -> None:
    assert outcome(convert, value, target) == outcome(reference_convert, value, target)
    assert outcome(convert, value, target, "body") == outcome(reference_convert, value, target, "body")


@settings(max_examples=1000)
@given(json_values, st.sampled_from(TARGETS))
def test_any_value_converts_as_before(value: Any, target: Any) -> None:
    assert outcome(convert, value, target) == outcome(reference_convert, value, target)


type When = datetime.datetime
type Items = list[Item]
type Pair[T] = tuple[T, T]
type Json = dict[str, Json] | list[Json] | str | int | float | bool | None
type Tree[T] = dict[str, Tree[T]] | T
UserId = typing.NewType("UserId", int)


class Shade(str, enum.Enum):  # noqa: UP042 - str() of such a member is its name, unlike StrEnum
    DARK = "dark"


class Size(int, enum.Enum):
    SMALL = 1


@dataclasses.dataclass
class Shipment:
    placed: When
    items: Items
    route: Pair[str]
    boxes: list[Box[Item]]
    owner: UserId
    labels: typing.Iterable[str] = ()
    extra: typing.MutableMapping[str, Item] = dataclasses.field(default_factory=dict)


def test_type_aliases_and_generic_dataclasses_are_converted() -> None:
    # They were returned as the JSON data (strings, dicts) without an error.
    value = {
        "placed": "2026-01-01T10:00:00+00:00",
        "items": [{"sku": "a"}],
        "route": ["here", "there"],
        "boxes": [{"value": {"sku": "b", "qty": 2}}],
        "owner": 7,
        "labels": ["x"],
        "extra": {"e": {"sku": "e"}},
    }
    shipment = convert(value, Shipment)
    assert shipment == Shipment(
        placed=datetime.datetime(2026, 1, 1, 10, tzinfo=datetime.UTC),
        items=[Item("a")],
        route=("here", "there"),
        boxes=[Box(Item("b", 2))],
        owner=UserId(7),
        labels=["x"],
        extra={"e": Item("e")},
    )
    with pytest.raises(DecodeError, match=r"^\$\.boxes\[0\]\.value\.qty: expected an integer, got str$"):
        convert({**value, "boxes": [{"value": {"sku": "b", "qty": "2"}}]}, Shipment)
    with pytest.raises(DecodeError, match=r"^\$\.owner: expected an integer, got str$"):
        convert({**value, "owner": "7"}, Shipment)
    # Without arguments, a type parameter accepts anything.
    assert convert({"value": {"sku": "b"}}, Box) == Box({"sku": "b"})


def test_recursive_type_aliases_are_converted() -> None:
    document = {"a": [1, "x", {"b": None, "c": 2.5}], "d": True}
    assert convert(document, Json) == document
    assert convert({"a": {"b": 1}, "c": 2}, Tree[int]) == {"a": {"b": 1}, "c": 2}
    with pytest.raises(DecodeError, match="matches no member"):
        convert({"a": {"b": "x"}}, Tree[int])


def test_keys_that_encoding_writes_as_strings_are_converted_back() -> None:
    @dataclasses.dataclass
    class Counts:
        by_id: dict[int, str]
        by_ratio: dict[float, int]
        by_flag: dict[bool, int]
        by_level: dict[Level, int]
        by_color: dict[Color, int]
        by_shade: dict[Shade, int] = dataclasses.field(default_factory=dict)
        by_size: dict[Size, int] = dataclasses.field(default_factory=dict)

    counts = Counts(
        {1: "a"}, {0.5: 1}, {True: 1, False: 0}, {Level.HIGH: 2}, {Color.RED: 1}, {Shade.DARK: 3}, {Size.SMALL: 4}
    )
    from fanferro.codecs import CodecRegistry

    registry = CodecRegistry()
    encoded = registry.encode(counts)
    assert json.loads(encoded.data)["by_shade"] == {"dark": 3}, "enum keys are written by value"
    assert registry.decode(encoded.data, Counts, encoded.content_type) == counts
    # Earlier versions wrote members of (str, Enum) and (int, Enum) classes by name.
    old = {"by_id": {}, "by_ratio": {}, "by_flag": {}, "by_level": {}, "by_color": {}, "by_shade": {"Shade.DARK": 3}}
    assert convert(old, Counts).by_shade == {Shade.DARK: 3}
    with pytest.raises(DecodeError, match=r"^\$\.by_id\.x: expected an integer, got str$"):
        convert({"by_id": {"x": "a"}, "by_ratio": {}, "by_flag": {}, "by_level": {}, "by_color": {}}, Counts)


type Ratio = float


def test_keys_of_new_types_aliases_and_literals_are_converted_back() -> None:
    # Encoding wrote them, but decoding parsed only keys of the classes themselves: a dict keyed by
    # a NewType of int (`dict[UserId, str]`) failed with "expected an integer, got str".
    @dataclasses.dataclass
    class Keyed:
        by_user: dict[UserId, str]
        by_ratio: dict[Ratio, int]
        by_size: dict[Annotated[int, "meta"], int]
        by_number: dict[Literal[1, 2], int]
        by_flag: dict[Literal[True], int]
        by_level: dict[Literal[Level.LOW], int]

    keyed = Keyed({UserId(7): "a"}, {0.5: 1}, {3: 4}, {2: 1}, {True: 1}, {Level.LOW: 1})
    from fanferro.codecs import CodecRegistry

    registry = CodecRegistry()
    encoded = registry.encode(keyed)
    assert registry.decode(encoded.data, Keyed, encoded.content_type) == keyed
    with pytest.raises(DecodeError, match=r"^\$\.by_number\.3: expected one of \(1, 2\), got a str value$"):
        convert({**json.loads(encoded.data), "by_number": {"3": 1}}, Keyed)


class Point(typing.NamedTuple):
    x: int
    y: int = 0


class Couple[T](typing.NamedTuple):
    first: T
    second: T


class Address(typing.TypedDict):
    street: str
    since: datetime.date
    unit: typing.NotRequired[int]


class Page[T](typing.TypedDict, total=False):
    items: typing.Required[list[T]]
    cursor: str


@dataclasses.dataclass
class Shapes:
    origin: Point
    corners: list[Point]
    pair: Couple[Item]
    address: Address
    page: Page[Item]
    red: Literal[Color.RED]
    level: Literal[Level.LOW, Level.HIGH]
    loose: tuple
    tags: set
    frozen: frozenset = frozenset()


def test_what_encoding_writes_is_converted_back() -> None:
    # Named tuples and TypedDicts are written as objects, enum literals as their values: decoding
    # failed ("cannot convert dict to Point", TypeError for TypedDicts, no literal matched), and
    # bare tuple and set annotations refused the arrays written for them.
    shapes = Shapes(
        origin=Point(1, 2),
        corners=[Point(3), Point(4, 5)],
        pair=Couple(Item("a"), Item("b", 2)),
        address={"street": "Main", "since": datetime.date(2026, 1, 2)},
        page={"items": [Item("c")], "cursor": "next"},
        red=Color.RED,
        level=Level.HIGH,
        loose=(1, "a"),
        tags={"x"},
        frozen=frozenset({1}),
    )
    from fanferro.codecs import CodecRegistry

    registry = CodecRegistry()
    encoded = registry.encode(shapes)
    written = json.loads(encoded.data)
    assert written["origin"] == {"x": 1, "y": 2}
    assert written["red"] == "red"
    decoded = registry.decode(encoded.data, Shapes, encoded.content_type)
    assert decoded == shapes
    assert type(decoded.origin) is Point
    assert type(decoded.red) is Color
    assert type(decoded.loose) is tuple
    # Named tuples are also read from arrays; a missing field with a default takes it.
    assert convert([7], Point) == Point(7, 0)
    assert convert({"x": 7}, Point) == Point(7, 0)
    assert convert([{"sku": "a"}, {"sku": "b"}], Couple[Item]) == Couple(Item("a"), Item("b"))
    # TypedDicts keep keys they do not declare; NotRequired keys may be missing.
    assert convert({"street": "S", "since": "2026-01-02", "unit": 3, "x": 1}, Address) == {
        "street": "S",
        "since": datetime.date(2026, 1, 2),
        "unit": 3,
        "x": 1,
    }
    assert convert({"items": []}, Page[Item]) == {"items": []}


def test_named_tuple_typed_dict_and_literal_errors() -> None:
    with pytest.raises(DecodeError, match=r"^\$\.y: expected an integer, got str$"):
        convert({"x": 1, "y": "2"}, Point)
    with pytest.raises(DecodeError, match=r"^\$\[1\]: expected an integer, got str$"):
        convert([1, "2"], Point)
    with pytest.raises(DecodeError, match=r"^\$: expected 1-2 items for Point, got 3$"):
        convert([1, 2, 3], Point)
    with pytest.raises(DecodeError, match=r"^\$: missing required field 'x' for Point$"):
        convert({"y": 1}, Point)
    with pytest.raises(DecodeError, match=r"^\$: expected an object or an array for Point, got str$"):
        convert("1,2", Point)
    with pytest.raises(DecodeError, match=r"^\$: missing required key 'since' for Address$"):
        convert({"street": "S"}, Address)
    with pytest.raises(DecodeError, match=r"^\$\.unit: expected an integer, got str$"):
        convert({"street": "S", "since": "2026-01-02", "unit": "3"}, Address)
    with pytest.raises(DecodeError, match=r"^\$: missing required key 'items' for Page$"):
        convert({"cursor": "c"}, Page[Item])
    with pytest.raises(DecodeError, match=r"^\$: expected an object for Address, got list$"):
        convert([], Address)
    with pytest.raises(DecodeError, match="expected one of"):
        convert("blue", Literal[Color.RED])
    # Of the same JSON type: true is not the member whose value is 1.
    with pytest.raises(DecodeError, match="expected one of"):
        convert(True, Literal[Level.LOW])
    assert convert("a", Literal["a", Color.RED]) == "a"


def test_errors_name_the_json_path() -> None:
    with pytest.raises(DecodeError, match=r"^body\.a\[1\]\.qty: expected an integer, got str$"):
        convert({"a": [{"sku": "x"}, {"sku": "y", "qty": "no"}]}, dict[str, list[Item]], "body")


def test_equal_targets_keep_their_spelling() -> None:
    # Equal typing constructs can be spelled differently; errors name the target as it was written
    # and list the members in its order, whichever spelling was converted first.
    spellings = [
        (int | str, str | int, typing.Union[str, int]),  # noqa: UP007
        (typing.Optional[int], int | None),  # noqa: UP045
        (Literal[1, 2], Literal[2, 1]),
        (list[typing.Optional[str]], list[str | None]),  # noqa: UP045
    ]
    for targets in spellings:
        for target in [*targets, *reversed(targets)]:
            assert outcome(convert, [[]], target) == outcome(reference_convert, [[]], target), target


# The converter of fanferro 0.3, kept as the reference.


def reference_convert(value: Any, target: Any, path: str = "$") -> Any:
    if target is Any or target is object:
        return value
    origin = typing.get_origin(target)
    args = typing.get_args(target)
    if origin is typing.Annotated:
        return reference_convert(value, args[0], path)
    if origin in (typing.Union, types.UnionType):
        if value is None and type(None) in args:
            return None
        errors = []
        for arg in args:
            if arg is type(None):
                continue
            try:
                return reference_convert(value, arg, path)
            except DecodeError as error:
                errors.append(str(error))
        raise DecodeError(f"{path}: value matches no member of {target}: {'; '.join(errors)}")
    if origin is typing.Literal:
        if value in args:
            return value
        raise DecodeError(f"{path}: expected one of {args!r}, got {_kind(value)}")
    if origin in (list, Sequence, set, frozenset, tuple):
        if not isinstance(value, list):
            raise DecodeError(f"{path}: expected an array, got {type(value).__name__}")
        if origin is tuple and args and args[-1] is not Ellipsis:
            if len(args) != len(value):
                raise DecodeError(f"{path}: expected {len(args)} items, got {len(value)}")
            return tuple(
                reference_convert(item, arg, f"{path}[{i}]")
                for i, (item, arg) in enumerate(zip(value, args, strict=True))
            )
        item_type = args[0] if args else Any
        items = [reference_convert(item, item_type, f"{path}[{i}]") for i, item in enumerate(value)]
        if origin in (set, frozenset):
            return origin(items)
        return tuple(items) if origin is tuple else items
    if origin in (dict, Mapping):
        if not isinstance(value, dict):
            raise DecodeError(f"{path}: expected an object, got {type(value).__name__}")
        key_type, value_type = args or (Any, Any)
        return {
            reference_convert(k, key_type, f"{path}.{printable(k)}"): reference_convert(
                v, value_type, f"{path}.{printable(k)}"
            )
            for k, v in value.items()
        }
    if isinstance(target, type):
        return _reference_convert_class(value, target, path)
    return value


def _reference_convert_class(value: Any, target: type[object], path: str) -> Any:
    if dataclasses.is_dataclass(target):
        if not isinstance(value, dict):
            raise DecodeError(f"{path}: expected an object for {target.__name__}, got {type(value).__name__}")
        hints = typing.get_type_hints(target)
        kwargs = {}
        for f in dataclasses.fields(target):
            if not f.init:
                continue
            if f.name in value:
                kwargs[f.name] = reference_convert(value[f.name], hints.get(f.name, Any), f"{path}.{f.name}")
            elif f.default is dataclasses.MISSING and f.default_factory is dataclasses.MISSING:
                raise DecodeError(f"{path}: missing required field {f.name!r} for {target.__name__}")
        return target(**kwargs)
    if issubclass(target, enum.Enum):
        try:
            return target(value)
        except ValueError:
            raise DecodeError(f"{path}: expected a {target.__name__} value, got {_kind(value)}") from None
    if target is bool:
        if isinstance(value, bool):
            return value
        raise DecodeError(f"{path}: expected a boolean, got {type(value).__name__}")
    if target is int:
        if isinstance(value, int) and not isinstance(value, bool):
            return value
        raise DecodeError(f"{path}: expected an integer, got {type(value).__name__}")
    if target is float:
        if isinstance(value, int | float) and not isinstance(value, bool):
            try:
                return float(value)
            except OverflowError:
                raise DecodeError(f"{path}: the number is too large for a float") from None
        raise DecodeError(f"{path}: expected a number, got {type(value).__name__}")
    if target is str:
        if isinstance(value, str):
            return value
        raise DecodeError(f"{path}: expected a string, got {type(value).__name__}")
    try:
        if target is datetime.datetime:
            return datetime.datetime.fromisoformat(value)
        if target is datetime.date:
            return datetime.date.fromisoformat(value)
        if target is datetime.time:
            return datetime.time.fromisoformat(value)
        if target is datetime.timedelta:
            # ISO 8601 durations since ADR 0018 (and seconds, as before); tested below.
            return parse_duration(value)
        if target is uuid.UUID:
            return uuid.UUID(str(value))
        if target is decimal.Decimal:
            return decimal.Decimal(str(value))
    except (TypeError, ValueError, OverflowError, decimal.InvalidOperation):
        raise DecodeError(f"{path}: cannot convert {_kind(value)} to {target.__name__}") from None
    if target is bytes:
        if isinstance(value, str):
            return value.encode()
        if isinstance(value, list):
            try:
                return bytes(value)
            except (TypeError, ValueError):
                raise DecodeError(f"{path}: expected a list of byte values (0-255)") from None
    expected: Any = target
    if isinstance(value, expected):
        return value
    raise DecodeError(f"{path}: cannot convert {type(value).__name__} to {target.__name__}")


# -- timedeltas (ADR 0018) ----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("span", "text"),
    [
        (datetime.timedelta(0), "PT0S"),
        (datetime.timedelta(seconds=90, microseconds=500_000), "PT90.5S"),
        (datetime.timedelta(days=1, seconds=1, microseconds=5), "P1DT1.000005S"),
        (datetime.timedelta(days=400), "P400D"),
        (datetime.timedelta(microseconds=-1), "-PT0.000001S"),
        (datetime.timedelta(days=-1, seconds=5), "-PT86395S"),
        (datetime.timedelta(days=99_421, microseconds=1), "P99421DT0.000001S"),
        (datetime.timedelta.max, "P999999999DT86399.999999S"),
        (datetime.timedelta.min, "-P999999999D"),
    ],
)
def test_timedeltas_are_written_as_iso_8601_durations(span: datetime.timedelta, text: str) -> None:
    assert iso_duration(span) == text
    assert parse_duration(text) == span


@pytest.mark.parametrize(
    ("value", "span"),
    [
        # What fanferro wrote before ADR 0018: float seconds (and integers).
        (90.5, datetime.timedelta(seconds=90.5)),
        (-3, datetime.timedelta(seconds=-3)),
        ("90.5", datetime.timedelta(seconds=90.5)),
        # What pydantic and msgspec write and read.
        ("P2739726Y9DT23H59M59.999999S", datetime.timedelta.max),
        ("-P2739726Y9D", datetime.timedelta.min),
        ("PT1M30.5S", datetime.timedelta(seconds=90.5)),
        ("P0D", datetime.timedelta(0)),
        ("P1W", datetime.timedelta(days=7)),
        ("P1M", datetime.timedelta(days=30)),
        ("P0.5D", datetime.timedelta(hours=12)),
        ("PT1,5S", datetime.timedelta(seconds=1.5)),
        ("+PT1H", datetime.timedelta(hours=1)),
        ("pt1s", datetime.timedelta(seconds=1)),
        # Fractions of a microsecond round half to even.
        ("PT0.0000005S", datetime.timedelta(0)),
        ("PT0.0000015S", datetime.timedelta(microseconds=2)),
    ],
)
def test_durations_and_seconds_are_read(value: object, span: datetime.timedelta) -> None:
    assert parse_duration(value) == span


@pytest.mark.parametrize(
    ("value", "error"),
    [
        ("P", ValueError),
        ("PT", ValueError),
        ("P1DT", ValueError),
        ("PT-1S", ValueError),
        ("P1S", ValueError),
        ("PT1D", ValueError),
        ("P1DP", ValueError),
        ("P\u0661D", ValueError),  # an Arabic-Indic digit
        ("P1000000000D", OverflowError),
        ("PT86400000000000S", OverflowError),
        ("nan", ValueError),
        ("", ValueError),
        (True, TypeError),
        (None, TypeError),
        ([1], TypeError),
    ],
)
def test_what_is_no_duration_is_refused(value: object, error: type[Exception]) -> None:
    with pytest.raises(error):
        parse_duration(value)


@settings(max_examples=examples(300))
@given(st.timedeltas() | st.sampled_from([datetime.timedelta.min, datetime.timedelta.max]))
def test_every_timedelta_reads_back_exactly(span: datetime.timedelta) -> None:
    assert parse_duration(iso_duration(span)) == span
    assert convert(json.loads(json.dumps(iso_duration(span))), datetime.timedelta) == span
