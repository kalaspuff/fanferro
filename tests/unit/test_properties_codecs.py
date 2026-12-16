"""Property-based tests of the codecs: what is encoded decodes back unchanged, and any body
decodes or raises ``DecodeError`` without quoting its values.

Field types and their values are generated together (``shapes``): a shape is a type hint and a
strategy for its values. Dataclasses, pydantic models and msgspec structs of generated fields are
built per example, encoded with a :class:`CodecRegistry` and decoded into the same class.
"""

from __future__ import annotations

import dataclasses
import datetime
import decimal
import enum
import json
import math
import sys
import typing
import uuid
from collections.abc import Callable
from typing import Any, Literal, NamedTuple

import msgspec
import pydantic
import pytest
from google.protobuf import struct_pb2, timestamp_pb2, wrappers_pb2
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

import fanferro
from fanferro.codecs import (
    BytesCodec,
    CodecRegistry,
    DataclassCodec,
    JsonCodec,
    MsgspecCodec,
    ProtobufCodec,
    PydanticCodec,
    TextCodec,
)
from tests.helpers import examples

REGISTRY = CodecRegistry()


class Color(enum.Enum):
    RED = "red"
    BLUE = "blue"


class Level(enum.IntEnum):
    LOW = 1
    HIGH = 2


class Mood(enum.StrEnum):
    CALM = "calm"
    ANGRY = "angry"


UserId = typing.NewType("UserId", int)


@dataclasses.dataclass(frozen=True)
class Shape:
    """A type hint and a strategy for its values."""

    hint: Any
    values: st.SearchStrategy[Any]
    hashable: bool = True

    def __repr__(self) -> str:
        return f"Shape({self.hint!r})"


def _zone(offset: datetime.timedelta) -> datetime.timezone:
    return datetime.UTC if not offset else datetime.timezone(offset)


# Fixed UTC offsets, down to the microsecond (what isoformat writes and fromisoformat reads); before
# Python 3.14, fromisoformat drops the microseconds of an offset (00:00+00:00:00.000001 reads as
# UTC), so there the offsets are whole seconds.
_ZONES = st.none() | st.timedeltas(
    min_value=datetime.timedelta(hours=-23, minutes=-59), max_value=datetime.timedelta(hours=23, minutes=59)
).map(
    (lambda offset: _zone(offset))
    if sys.version_info >= (3, 14)
    else (lambda offset: _zone(offset - datetime.timedelta(microseconds=offset.microseconds)))
)
# Whole minutes: pydantic and msgspec write offsets as +HH:MM.
_MINUTE_ZONES = st.none() | st.integers(min_value=-(24 * 60 - 1), max_value=24 * 60 - 1).map(
    lambda minutes: _zone(datetime.timedelta(minutes=minutes))
)

# Every code point, lone surrogates included: no codec can write those as UTF-8.
_ANY_TEXT = st.text(st.characters(exclude_categories=()), max_size=8)
_INTEGERS = st.integers(min_value=-(2**64), max_value=2**64) | st.integers()
_FLOATS = st.floats(allow_nan=True, allow_infinity=True)
_DECIMALS = st.decimals(allow_nan=False) | st.sampled_from(
    [decimal.Decimal("-0"), decimal.Decimal("1E+400"), decimal.Decimal("-1.000"), decimal.Decimal("Infinity")]
)

# Every timedelta, the extremes and negative ones included: the dataclass codec writes them as ISO
# 8601 durations, exact to the microsecond (ADR 0018; float seconds were exact only up to 2**33 s).
_TIMEDELTAS = st.timedeltas() | st.sampled_from(
    [datetime.timedelta.min, datetime.timedelta.max, datetime.timedelta(microseconds=-1), datetime.timedelta(0)]
)

LEAVES: list[Shape] = [
    Shape(int, _INTEGERS),
    Shape(float, _FLOATS),
    Shape(str, _ANY_TEXT),
    Shape(bool, st.booleans()),
    Shape(type(None), st.none()),
    Shape(bytes, st.binary(max_size=8)),
    Shape(datetime.datetime, st.datetimes(timezones=_ZONES)),
    Shape(datetime.date, st.dates()),
    Shape(datetime.time, st.times(timezones=_ZONES)),
    Shape(datetime.timedelta, _TIMEDELTAS),
    Shape(decimal.Decimal, _DECIMALS),
    Shape(uuid.UUID, st.uuids()),
    Shape(Color, st.sampled_from(Color)),
    Shape(Level, st.sampled_from(Level)),
    Shape(Mood, st.sampled_from(Mood)),
    Shape(Literal["a", "b"], st.sampled_from(["a", "b"])),
    Shape(Literal[1, 2], st.sampled_from([1, 2])),
    Shape(UserId, _INTEGERS.map(UserId)),
]

# Types of dict keys: JSON writes keys as strings, which the dataclass codec parses back.
KEYS: list[Shape] = [
    Shape(str, _ANY_TEXT),
    Shape(int, _INTEGERS),
    Shape(float, _FLOATS),
    Shape(bool, st.booleans()),
    Shape(Color, st.sampled_from(Color)),
    Shape(Level, st.sampled_from(Level)),
    Shape(Mood, st.sampled_from(Mood)),
    Shape(uuid.UUID, st.uuids()),
    Shape(datetime.date, st.dates()),
    Shape(UserId, _INTEGERS.map(UserId)),
    Shape(typing.Annotated[int, "meta"], _INTEGERS),
    Shape(Literal[1, 2], st.sampled_from([1, 2])),
    Shape(Literal[Level.LOW, Color.RED], st.sampled_from([Level.LOW, Color.RED])),
]

_counter = iter(range(10**9))


def _list(item: Shape) -> Shape:
    return Shape(list[item.hint], st.lists(item.values, max_size=3), hashable=False)


def _tuple(item: Shape) -> Shape:
    return Shape(tuple[item.hint, ...], st.lists(item.values, max_size=3).map(tuple), hashable=item.hashable)


def _pair(shapes: tuple[Shape, Shape]) -> Shape:
    first, second = shapes
    return Shape(
        tuple[first.hint, second.hint],
        st.tuples(first.values, second.values),
        hashable=first.hashable and second.hashable,
    )


def _set(item: Shape) -> Shape | None:
    if not item.hashable:
        return None
    return Shape(set[item.hint], st.sets(item.values, max_size=3), hashable=False)


def _frozenset(item: Shape) -> Shape | None:
    if not item.hashable:
        return None
    return Shape(frozenset[item.hint], st.frozensets(item.values, max_size=3))


def _dict(shapes: tuple[Shape, Shape]) -> Shape:
    key, value = shapes
    return Shape(dict[key.hint, value.hint], st.dictionaries(key.values, value.values, max_size=3), hashable=False)


def _optional(item: Shape) -> Shape:
    return Shape(item.hint | None, st.none() | item.values, hashable=item.hashable)


def _named_tuple(item: Shape) -> Shape:
    cls = NamedTuple(f"Tuple{next(_counter)}", [("first", item.hint), ("second", int)])  # type: ignore[misc]  # noqa: UP014
    return Shape(cls, st.builds(cls, item.values, _INTEGERS), hashable=item.hashable)


def _nested(fields: list[Shape]) -> Shape:
    """A dataclass of the fields (decoded by the dataclass codec only)."""
    cls = dataclasses.make_dataclass(
        f"Nested{next(_counter)}", [(f"f{index}", shape.hint) for index, shape in enumerate(fields)], frozen=True
    )
    values = st.tuples(*(shape.values for shape in fields)).map(lambda args: cls(*args))
    return Shape(cls, values, hashable=all(shape.hashable for shape in fields))


def _children(children: st.SearchStrategy[Shape]) -> st.SearchStrategy[Shape]:
    return st.one_of(
        children.map(_list),
        children.map(_tuple),
        st.tuples(children, children).map(_pair),
        children.map(_set).filter(lambda shape: shape is not None),  # type: ignore[arg-type]
        children.map(_frozenset).filter(lambda shape: shape is not None),  # type: ignore[arg-type]
        st.tuples(st.sampled_from(KEYS), children).map(_dict),
        children.map(_optional),
        children.map(_named_tuple),
        st.lists(children, min_size=1, max_size=3).map(_nested),
    )


SHAPES: st.SearchStrategy[Shape] = st.recursive(st.sampled_from(LEAVES), _children, max_leaves=4)


def same(left: Any, right: Any) -> bool:
    """Whether two values are equal and of the same types, all the way down.

    ``==`` is not enough: ``1 == 1.0 == True``, ``0.0 == -0.0``, ``Decimal("1.0") == Decimal("1")``,
    an aware datetime equals the same instant in another time zone, and NaN equals nothing.
    """
    if type(left) is not type(right):
        return False
    if isinstance(left, float):
        if math.isnan(left) or math.isnan(right):
            return math.isnan(left) and math.isnan(right)
        return left == right and math.copysign(1, left) == math.copysign(1, right)
    if isinstance(left, decimal.Decimal):
        return str(left) == str(right)
    if isinstance(left, datetime.datetime | datetime.time):
        return (
            left == right
            and (left.tzinfo is None) == (right.tzinfo is None)
            and (left.tzinfo is None or left.utcoffset() == right.utcoffset())
        )
    if isinstance(left, dict):
        return len(left) == len(right) and all(
            any(same(key, other) and same(value, right[other]) for other in right) for key, value in left.items()
        )
    if isinstance(left, set | frozenset):
        return len(left) == len(right) and all(any(same(item, other) for other in right) for item in left)
    if isinstance(left, list | tuple):
        return len(left) == len(right) and all(same(a, b) for a, b in zip(left, right, strict=True))
    if dataclasses.is_dataclass(left):
        return all(same(getattr(left, f.name), getattr(right, f.name)) for f in dataclasses.fields(left))
    return bool(left == right)


def _has_lone_surrogate(value: Any) -> bool:
    if isinstance(value, str):
        return any(0xD800 <= ord(char) <= 0xDFFF for char in value)
    if isinstance(value, dict):
        return any(_has_lone_surrogate(key) or _has_lone_surrogate(item) for key, item in value.items())
    if isinstance(value, list | tuple | set | frozenset):
        return any(_has_lone_surrogate(item) for item in value)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return any(_has_lone_surrogate(getattr(value, f.name)) for f in dataclasses.fields(value))
    return False


def _holder(shape: Shape) -> type:
    return dataclasses.make_dataclass(f"Holder{next(_counter)}", [("value", shape.hint)])


@settings(max_examples=examples(300), deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(st.data())
def test_dataclasses_decode_into_what_was_encoded(data: st.DataObject) -> None:
    shape = data.draw(SHAPES, label="shape")
    cls = _holder(shape)
    value = cls(data.draw(shape.values, label="value"))
    if _has_lone_surrogate(value):
        # UTF-8 has no encoding for them: refused when encoding, not written as something else.
        with pytest.raises(fanferro.EncodeError):
            REGISTRY.encode(value)
        return
    encoded = REGISTRY.encode(value)
    assert encoded.content_type == "application/json"
    json.loads(encoded.data)  # what the codec writes is a JSON document (NaN and Infinity aside)
    decoded = REGISTRY.decode(encoded.data, cls, encoded.content_type)
    assert same(decoded, value), (encoded.data, decoded)


@pytest.mark.parametrize(
    "span",
    [
        datetime.timedelta(days=99_421, microseconds=1),
        datetime.timedelta.max,
        datetime.timedelta.min,
        -datetime.timedelta(days=99_421, microseconds=1),
    ],
)
def test_long_timedeltas_keep_their_microseconds(span: datetime.timedelta) -> None:
    # Beyond 2**33 seconds (272 years) a double has no room for every microsecond: as float
    # seconds the first decoded a microsecond off and timedelta.max did not decode at all (#346).
    cls = dataclasses.make_dataclass("Span", [("value", datetime.timedelta)])
    encoded = REGISTRY.encode(cls(span))
    assert REGISTRY.decode(encoded.data, cls, encoded.content_type) == cls(span)


_Span = dataclasses.make_dataclass("Span", [("value", datetime.timedelta)])
_SpanModel = pydantic.create_model("SpanModel", value=(datetime.timedelta, ...))
_SpanStruct = msgspec.defstruct("SpanStruct", [("value", datetime.timedelta)])


@settings(max_examples=examples(200), deadline=None)
@given(_TIMEDELTAS)
def test_timedeltas_read_alike_in_the_dataclass_codec_pydantic_and_msgspec(span: datetime.timedelta) -> None:
    # The three codecs agree on the wire: what each writes, the others read back exactly; only
    # msgspec does not read the years pydantic writes from 365 days on (P1Y35D).
    for value in (_Span(span), _SpanModel(value=span), _SpanStruct(value=span)):
        encoded = REGISTRY.encode(value)
        for target in (_Span, _SpanModel, _SpanStruct):
            if isinstance(value, _SpanModel) and target is _SpanStruct and abs(span).days >= 365:
                continue
            assert REGISTRY.decode(encoded.data, target, encoded.content_type).value == span, (encoded.data, target)


# -- pydantic and msgspec ---------------------------------------------------------------------
#
# Values these libraries write differently by design are left out:
# * infinite and NaN floats: both write them as null (pydantic's default ser_json_inf_nan="null"),
#   which then fails to decode as a float (or decodes as None into an optional float);
# * bytes that are not UTF-8: pydantic writes bytes as UTF-8 text (ser_json_bytes="utf8");
# * msgspec: integers beyond 64 bits, Decimals and times with UTC offsets have their own
#   encodings or limits;
# * pydantic: dict keys with lone surrogates, which pydantic-core 2.x writes as U+FFFD
#   replacement characters (values with them are refused).

_FINITE = st.floats(allow_nan=False, allow_infinity=False)


def _library_leaves(*, msgspec_limits: bool) -> list[Shape]:
    integers = st.integers(min_value=-(2**63), max_value=2**64 - 1) if msgspec_limits else _INTEGERS
    leaves = [
        Shape(int, integers),
        Shape(float, _FINITE),
        Shape(str, _ANY_TEXT),
        Shape(bool, st.booleans()),
        Shape(datetime.datetime, st.datetimes(timezones=_MINUTE_ZONES)),
        Shape(datetime.date, st.dates()),
        Shape(uuid.UUID, st.uuids()),
        Shape(Color, st.sampled_from(Color)),
        Shape(Level, st.sampled_from(Level)),
        Shape(Mood, st.sampled_from(Mood)),
        Shape(Literal["a", "b"], st.sampled_from(["a", "b"])),
    ]
    if not msgspec_limits:
        leaves += [
            Shape(bytes, st.text(max_size=6).map(str.encode)),
            Shape(datetime.timedelta, _TIMEDELTAS),
            Shape(datetime.time, st.times(timezones=_MINUTE_ZONES)),
            Shape(decimal.Decimal, st.decimals(allow_nan=False, allow_infinity=False)),
        ]
    else:
        leaves += [
            Shape(bytes, st.binary(max_size=6)),
            Shape(datetime.time, st.times()),
            Shape(datetime.timedelta, _TIMEDELTAS),
        ]
    return leaves


def _library_shapes(*, msgspec_limits: bool) -> st.SearchStrategy[Shape]:
    text_keys = _ANY_TEXT if msgspec_limits else st.text(max_size=8)
    keys = [
        Shape(str, text_keys),
        Shape(int, st.integers(min_value=-(2**63), max_value=2**63 - 1)),
        Shape(Color, st.sampled_from(Color)),
    ]
    return st.recursive(
        st.sampled_from(_library_leaves(msgspec_limits=msgspec_limits)),
        lambda children: st.one_of(
            children.map(_list),
            st.tuples(children, children).map(_pair),
            st.tuples(st.sampled_from(keys), children).map(_dict),
            children.map(_optional),
        ),
        max_leaves=4,
    )


@settings(max_examples=examples(150), deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(st.data())
def test_pydantic_models_decode_into_what_was_encoded(data: st.DataObject) -> None:
    shape = data.draw(_library_shapes(msgspec_limits=False), label="shape")
    cls = pydantic.create_model(f"Model{next(_counter)}", value=(shape.hint, ...))
    raw = data.draw(shape.values, label="value")
    value: Any = cls(value=raw)
    try:
        encoded = REGISTRY.encode(value)
    except fanferro.EncodeError:
        # Only text UTF-8 cannot hold is refused (JSON can escape lone surrogates as \ud800).
        assert _has_lone_surrogate(raw)
        return
    decoded = REGISTRY.decode(encoded.data, cls, encoded.content_type)
    assert same(decoded.value, value.value), (encoded.data, decoded)


@settings(max_examples=examples(150), deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(st.data())
def test_msgspec_structs_decode_into_what_was_encoded(data: st.DataObject) -> None:
    shape = data.draw(_library_shapes(msgspec_limits=True), label="shape")
    cls = msgspec.defstruct(f"Struct{next(_counter)}", [("value", shape.hint)])
    raw = data.draw(shape.values, label="value")
    value = cls(value=raw)
    try:
        encoded = REGISTRY.encode(value)
    except fanferro.EncodeError:
        # Only text UTF-8 cannot hold is refused (JSON can escape lone surrogates as \ud800).
        assert _has_lone_surrogate(raw)
        return
    decoded = REGISTRY.decode(encoded.data, cls, encoded.content_type)
    assert same(decoded.value, raw), (encoded.data, decoded)


@settings(max_examples=examples(150), deadline=None)
@given(
    st.integers(min_value=-(2**63), max_value=2**63 - 1),
    st.integers(min_value=0, max_value=999_999_999),
    _ANY_TEXT,
    _FINITE,
    st.booleans(),
)
def test_protobuf_messages_decode_into_what_was_encoded(
    seconds: int, nanos: int, text: str, number: float, as_json: bool
) -> None:
    registry = CodecRegistry([ProtobufCodec(json=as_json), *REGISTRY.codecs])
    values: list[Any] = [
        timestamp_pb2.Timestamp(seconds=max(min(seconds, 253402300799), -62135596800), nanos=nanos),
        wrappers_pb2.Int64Value(value=seconds),
        wrappers_pb2.DoubleValue(value=number),
    ]
    if not _has_lone_surrogate(text):
        values.append(wrappers_pb2.StringValue(value=text))
        values.append(struct_pb2.Struct(fields={text: struct_pb2.Value(number_value=number)}))
    for value in values:
        encoded = registry.encode(value)
        assert registry.decode(encoded.data, type(value), encoded.content_type) == value


@settings(max_examples=examples(200), deadline=None)
@given(_ANY_TEXT, st.binary(max_size=16))
def test_text_and_bytes_decode_into_what_was_encoded(text: str, data: bytes) -> None:
    if _has_lone_surrogate(text):
        # UTF-8 has no encoding for them: refused, not written as something else ("?").
        with pytest.raises(fanferro.EncodeError):
            REGISTRY.encode(text)
    else:
        encoded = REGISTRY.encode(text)
        assert (encoded.data, encoded.content_type) == (text.encode(), "text/plain; charset=utf-8")
        assert REGISTRY.decode(encoded.data, str, encoded.content_type) == text
    encoded = REGISTRY.encode(data)
    assert REGISTRY.decode(encoded.data, bytes, encoded.content_type) == data
    for target in (bytes, bytearray):
        assert BytesCodec().decode(data, target, None) == data


_JSON_DATA = st.recursive(
    st.none() | st.booleans() | _INTEGERS | st.floats(allow_nan=False) | _ANY_TEXT,
    lambda children: st.lists(children, max_size=3) | st.dictionaries(_ANY_TEXT, children, max_size=3),
    max_leaves=10,
)


@settings(max_examples=examples(300), deadline=None)
@given(_JSON_DATA)
def test_plain_data_decodes_into_what_was_encoded(value: Any) -> None:
    if _has_lone_surrogate(value):
        with pytest.raises(fanferro.EncodeError):
            REGISTRY.encode(value)
        return
    encoded = REGISTRY.encode(value)
    target = (
        dict[str, Any]
        if isinstance(value, dict)
        else list[Any]
        if isinstance(value, list)
        else type(value)
        if value is not None
        else Any
    )
    if isinstance(value, str):  # the text codec writes strings: decoded as text
        assert REGISTRY.decode(encoded.data, str, encoded.content_type) == value
        return
    assert same(REGISTRY.decode(encoded.data, target, encoded.content_type), value)
    assert same(REGISTRY.decode(encoded.data, Any, encoded.content_type), value)


# -- decoding what senders choose ------------------------------------------------------------------


@dataclasses.dataclass
class Line:
    sku: str
    qty: int = 1
    price: decimal.Decimal | None = None


@dataclasses.dataclass
class Invoice:
    id: uuid.UUID
    lines: list[Line]
    color: Color
    level: Level
    issued: datetime.datetime
    due: datetime.date | None = None
    span: datetime.timedelta | None = None
    tags: frozenset[str] = frozenset()
    kind: Literal["a", "b"] = "a"
    by_level: dict[Level, int] = dataclasses.field(default_factory=dict)
    by_id: dict[UserId, str] = dataclasses.field(default_factory=dict)
    pair: tuple[int, str] = (0, "")
    blob: bytes = b""
    ratio: float = 0.0


class LineModel(pydantic.BaseModel):
    sku: str
    qty: int = 1
    price: decimal.Decimal | None = None


class InvoiceModel(pydantic.BaseModel):
    id: uuid.UUID
    lines: list[LineModel]
    color: Color
    issued: datetime.datetime
    span: datetime.timedelta | None = None
    kind: Literal["a", "b"] = "a"
    pair: tuple[int, str] = (0, "")


class LineStruct(msgspec.Struct):
    sku: str
    qty: int = 1


class InvoiceStruct(msgspec.Struct):
    id: uuid.UUID
    lines: list[LineStruct]
    color: Color
    issued: datetime.datetime
    kind: Literal["a", "b"] = "a"


class Cat(msgspec.Struct, tag="cat"):
    lives: int


class Dog(msgspec.Struct, tag="dog"):
    good: bool


TARGETS: list[Any] = [
    Invoice,
    Line,
    list[Line],
    Line | None,
    dict[str, Line],
    tuple[Line, int],
    InvoiceModel,
    list[InvoiceModel],
    InvoiceModel | LineModel,
    InvoiceStruct,
    list[InvoiceStruct],
    Cat | Dog,
    timestamp_pb2.Timestamp,
    struct_pb2.Struct,
    fanferro.aws.S3Event,
    fanferro.aws.SesNotification,
    fanferro.aws.CloudWatchAlarm,
    fanferro.aws.EcsTaskStateChange,
    datetime.datetime,
    uuid.UUID,
    Color,
    Level,
    Literal["a", "b"],
    dict[str, Any],
    list[Any],
    Any,
    int,
    float,
    bool,
    str,
    bytes,
]

SECRET = "SECRET"
"""Values of generated bodies carry this: no decode error may show it (keys may: they are names)."""

_FIELD_NAMES = st.sampled_from(
    [
        "id",
        "lines",
        "sku",
        "qty",
        "price",
        "color",
        "level",
        "issued",
        "due",
        "span",
        "tags",
        "kind",
        "by_level",
        "by_id",
        "pair",
        "blob",
        "ratio",
        "type",
        "lives",
        "good",
        "seconds",
        "Records",
        "eventName",
        "s3",
        "object",
        "key",
        "size",
        "1",
        "x",
    ]
)
_SECRET_TEXT = st.builds(lambda before, after: f"{before}{SECRET}{after}", st.text(max_size=3), st.text(max_size=3))
_SECRET_VALUES = st.recursive(
    st.none()
    | st.booleans()
    | _INTEGERS
    | st.floats()
    | _SECRET_TEXT
    | st.sampled_from(["red", "a", "2026-01-01", "1", "", "0e0", "nan", "Infinity"]),
    lambda children: (
        st.lists(children, max_size=3) | st.dictionaries(_FIELD_NAMES | st.text(max_size=4), children, max_size=4)
    ),
    max_leaves=12,
)


def _error_chain(error: BaseException | None) -> str:
    texts = []
    while error is not None:
        texts.append(str(error))
        error = error.__cause__ or (None if error.__suppress_context__ else error.__context__)
    return " | ".join(texts)


def _decode_error(decode: Callable[[], object]) -> fanferro.DecodeError | None:
    """The decode error ``decode()`` raises (anything else fails the test), or ``None``."""
    try:
        decode()
    except fanferro.DecodeError as error:
        return error
    return None


def _decode(data: bytes, target: Any, content_type: str | None) -> None:
    error = _decode_error(lambda: REGISTRY.decode(data, target, content_type))
    if error is not None:
        chain = _error_chain(error)
        assert SECRET not in chain, chain
        assert str(error).isprintable(), str(error)


@settings(max_examples=examples(500), deadline=None)
@given(_SECRET_VALUES, st.sampled_from(TARGETS))
def test_any_json_body_decodes_or_raises_a_decode_error_without_its_values(value: Any, target: Any) -> None:
    _decode(json.dumps(value).encode(), target, "application/json")


@settings(max_examples=examples(300), deadline=None)
@given(
    st.binary(max_size=32) | _SECRET_TEXT.map(str.encode),
    st.sampled_from(TARGETS),
    st.sampled_from(["application/json", None, "text/plain", "application/x-protobuf"]),
)
def test_any_bytes_decode_or_raise_a_decode_error(data: bytes, target: Any, content_type: str | None) -> None:
    _decode_error(lambda: REGISTRY.decode(data, target, content_type))


@pytest.mark.parametrize("depth", [10, 2_000, 100_000])
@pytest.mark.parametrize("target", [Invoice, list[Line], InvoiceModel, InvoiceStruct, dict[str, Any], Any])
def test_deeply_nested_bodies_decode_or_raise_a_decode_error(depth: int, target: Any) -> None:
    # Python 3.14 parses JSON nested 100,000 deep; earlier versions stop at their recursion limit.
    for body in (b"[" * depth + b"]" * depth, b'{"lines":' * depth + b"1" + b"}" * depth):
        _decode_error(lambda body=body: REGISTRY.decode(body, target, "application/json"))


_CODECS: list[Callable[[], Any]] = [
    DataclassCodec,
    JsonCodec,
    PydanticCodec,
    MsgspecCodec,
    ProtobufCodec,
    TextCodec,
    BytesCodec,
]


@settings(max_examples=examples(200), deadline=None)
@given(st.sampled_from(_CODECS), st.sampled_from(TARGETS), st.binary(max_size=24) | _SECRET_TEXT.map(str.encode))
def test_codecs_that_take_a_target_raise_only_decode_errors(codec: Callable[[], Any], target: Any, data: bytes) -> None:
    instance = codec()
    for content_type in ("application/json", None):
        if not instance.can_decode(target, content_type):
            continue
        error = _decode_error(lambda content_type=content_type: instance.decode(data, target, content_type))
        assert SECRET not in _error_chain(error)


@settings(max_examples=examples(300), deadline=None)
@given(_SECRET_VALUES, st.sampled_from([int, float, bool, str, dict[str, Any], list[Any]]))
def test_plain_targets_decode_into_their_types(value: Any, target: Any) -> None:
    # A JSON body decodes into what the handler's annotation names, or not at all.
    try:
        decoded = REGISTRY.decode(json.dumps(value).encode(), target, "application/json")
    except fanferro.DecodeError:
        return
    expected = typing.get_origin(target) or target
    assert isinstance(decoded, expected)
    assert isinstance(decoded, bool) == (expected is bool), decoded
