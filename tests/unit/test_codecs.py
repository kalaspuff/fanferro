from __future__ import annotations

import dataclasses
import datetime
import decimal
import enum
import json
import random
import re
import subprocess
import sys
import textwrap
import types
import typing
import uuid
from collections.abc import Callable, Sequence
from typing import Annotated, Any, Literal, NamedTuple, NewType

import msgspec
import pydantic
import pytest
from google.protobuf import struct_pb2, timestamp_pb2
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic.alias_generators import to_camel

import fanferro
from fanferro._utils import by_identity, substitute, unwrap_alias
from fanferro.codecs import (
    BytesCodec,
    Codec,
    CodecRegistry,
    DataclassCodec,
    EncodedBody,
    JsonCodec,
    MsgspecCodec,
    ProtobufCodec,
    PydanticCodec,
    TextCodec,
    is_json_content_type,
    to_jsonable,
)
from fanferro.codecs._base import loads_json
from fanferro.codecs._dataclass import convert
from fanferro.testing import memory_client


class Color(enum.Enum):
    RED = "red"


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


class Model(pydantic.BaseModel):
    id: int
    name: str


class Cat(pydantic.BaseModel):
    kind: Literal["cat"] = "cat"
    lives: int


class Dog(pydantic.BaseModel):
    kind: Literal["dog"] = "dog"
    good: bool


class Point(msgspec.Struct):
    x: int
    y: int


@pytest.fixture
def registry() -> CodecRegistry:
    return CodecRegistry()


def test_dataclass_roundtrip(registry: CodecRegistry) -> None:
    order = Order(
        id=uuid.uuid4(),
        items=[Item("a", 2), Item("b")],
        color=Color.RED,
        created=datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
        total=decimal.Decimal("10.50"),
        tags={"x"},
        pair=(1, "one"),
    )
    encoded = registry.encode(order)
    assert encoded.content_type == "application/json"
    assert registry.decode(encoded.data, Order, encoded.content_type) == order


def test_dataclass_errors(registry: CodecRegistry) -> None:
    with pytest.raises(fanferro.DecodeError, match="missing required field"):
        registry.decode(b'{"sku": "x", "qty": 1}', Order, "application/json")
    with pytest.raises(fanferro.DecodeError, match=r"\$\.qty"):
        registry.decode(b'{"sku": "x", "qty": "many"}', Item, "application/json")
    with pytest.raises(fanferro.DecodeError):
        registry.decode(b"not json", Item, "application/json")


def test_pydantic(registry: CodecRegistry) -> None:
    encoded = registry.encode(Model(id=1, name="n"))
    assert registry.decode(encoded.data, Model, encoded.content_type) == Model(id=1, name="n")
    assert registry.decode(b'[{"id": 1, "name": "a"}]', list[Model], "application/json") == [Model(id=1, name="a")]
    animal = Annotated[Cat | Dog, pydantic.Field(discriminator="kind")]
    assert registry.decode(b'{"kind": "dog", "good": true}', animal, "application/json") == Dog(good=True)
    with pytest.raises(fanferro.DecodeError, match="validation failed"):
        registry.decode(b'{"id": "x"}', Model, "application/json")
    assert isinstance(registry.decoder_for(Model, None), PydanticCodec)


class Appointment(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(strict=True, alias_generator=to_camel)

    starts_at: datetime.datetime
    room: str | None = None


@dataclasses.dataclass
class Schedule:
    first: Appointment
    others: list[Appointment]
    by_room: dict[str, Appointment]
    last: Appointment | None = None


def test_models_in_a_dataclass_are_read_as_they_are_written(registry: CodecRegistry) -> None:
    # They were written but not read: every such message ended in the dead-letter queue.
    at = Appointment.model_validate_json('{"startsAt": "2026-12-01T09:00:00Z"}')
    schedule = Schedule(first=at, others=[at], by_room={"a": at}, last=at)
    encoded = registry.encode(schedule)
    assert registry.decode(encoded.data, Schedule, encoded.content_type) == schedule
    assert registry.decode(encoded.data, Schedule | None, encoded.content_type) == schedule
    with pytest.raises(fanferro.DecodeError) as raised:
        registry.decode(b'{"first": {"startsAt": "secret"}, "others": [], "by_room": {}}', Schedule, None)
    assert str(raised.value).startswith("$.first: validation failed for Appointment: startsAt: ")
    assert "secret" not in str(raised.value)


class Kitten(pydantic.BaseModel):
    name: str


class Puppy(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(alias_generator=to_camel)

    name: str
    pet_breed: str = ""


class Lizard(pydantic.BaseModel):
    name: str
    scale: str = pydantic.Field(default="", validation_alias="lizardScale", serialization_alias="lizardScale")


@dataclasses.dataclass
class Bird:
    name: str
    wings: int


@dataclasses.dataclass
class Fish:
    name: str


type Furry = Kitten | Puppy
type Nest = dict[str, Nest] | list[Nest] | Kitten
type Kittens = list[Kitten]
type Many[T] = list[T]
type Tree[T] = T | dict[str, Tree[T]]
Named = NewType("Named", Kitten)


@dataclasses.dataclass
class Owner:
    pet: Kitten | Puppy | Lizard | None = None
    pets: list[Kitten] | list[Puppy] | None = None
    by_name: dict[str, Kitten] | dict[str, Puppy] | None = None
    flying: Kitten | Bird | None = None
    furry_or_flying: Furry | Bird | None = None
    furry_or_flying_by_name: dict[str, Furry] | dict[str, Bird] | None = None
    labels: Kitten | dict[str, str] | None = None
    nest: Nest | None = None
    furry_or_lizard: Furry | Lizard | None = None
    named: Named | Puppy | None = None
    noted: Annotated[Kitten, {"unhashable": 1}] | Puppy | None = None
    maybes: list[Kitten | None] | list[Puppy | None] | None = None
    aliased: Kittens | list[Puppy] | None = None
    generic: Many[Kitten] | Many[Puppy] | None = None
    furries: list[Furry] | list[Lizard] | None = None
    abstract: Sequence[Kitten] | Sequence[Puppy] | None = None
    furry_or_text: Furry | str | Lizard | None = None
    trees: Tree[Kitten] | Tree[Puppy] | None = None


@pytest.mark.parametrize(
    ("data", "owner"),
    [
        ('{"pet": {"name": "a"}}', Owner(pet=Kitten(name="a"))),
        ('{"pet": {"name": "a", "petBreed": "b", "new": 1}}', Owner(pet=Puppy(name="a", petBreed="b"))),
        ('{"pet": {"name": "a", "lizardScale": "b"}}', Owner(pet=Lizard(name="a", lizardScale="b"))),
        ('{"pets": [{"name": "a", "petBreed": "b"}]}', Owner(pets=[Puppy(name="a", petBreed="b")])),
        ('{"by_name": {"a": {"name": "a", "petBreed": "b"}}}', Owner(by_name={"a": Puppy(name="a", petBreed="b")})),
        # Dataclasses and plain types read what they did before models could be read at all.
        ('{"flying": {"name": "a", "wings": 2}}', Owner(flying=Bird("a", 2))),
        ('{"flying": {"name": "a"}}', Owner(flying=Kitten(name="a"))),
        ('{"furry_or_flying": {"name": "a", "wings": 2}}', Owner(furry_or_flying=Bird("a", 2))),
        (
            '{"furry_or_flying_by_name": {"a": {"name": "a", "wings": 2}}}',
            Owner(furry_or_flying_by_name={"a": Bird("a", 2)}),
        ),
        (
            '{"nest": [{"name": "a"}, {"b": [{"name": "c"}]}]}',
            Owner(nest=[Kitten(name="a"), {"b": [Kitten(name="c")]}]),
        ),
        ('{"labels": {"name": "a", "color": "red"}}', Owner(labels={"name": "a", "color": "red"})),
        # Models behind aliases, NewType and Annotated, and optional ones, are models too.
        (
            '{"furry_or_lizard": {"name": "a", "lizardScale": "b"}}',
            Owner(furry_or_lizard=Lizard(name="a", lizardScale="b")),
        ),
        ('{"furry_or_lizard": {"name": "a", "petBreed": "b"}}', Owner(furry_or_lizard=Puppy(name="a", petBreed="b"))),
        ('{"named": {"name": "a", "petBreed": "b"}}', Owner(named=Puppy(name="a", petBreed="b"))),
        ('{"noted": {"name": "a", "petBreed": "b"}}', Owner(noted=Puppy(name="a", petBreed="b"))),
        ('{"maybes": [null, {"name": "a", "petBreed": "b"}]}', Owner(maybes=[None, Puppy(name="a", petBreed="b")])),
        ('{"aliased": [{"name": "a", "petBreed": "b"}]}', Owner(aliased=[Puppy(name="a", petBreed="b")])),
        ('{"generic": [{"name": "a", "petBreed": "b"}]}', Owner(generic=[Puppy(name="a", petBreed="b")])),
        ('{"furries": [{"name": "a", "lizardScale": "b"}]}', Owner(furries=[Lizard(name="a", lizardScale="b")])),
        ('{"abstract": [{"name": "a", "petBreed": "b"}]}', Owner(abstract=[Puppy(name="a", petBreed="b")])),
        ('{"furry_or_text": "a"}', Owner(furry_or_text="a")),
        (
            '{"furry_or_text": {"name": "a", "lizardScale": "b"}}',
            Owner(furry_or_text=Lizard(name="a", lizardScale="b")),
        ),
        ('{"trees": {"name": "a", "petBreed": "b"}}', Owner(trees=Puppy(name="a", petBreed="b"))),
    ],
)
def test_a_union_with_models_takes_the_member_that_was_sent(registry: CodecRegistry, data: str, owner: Owner) -> None:
    assert registry.decode(data.encode(), Owner, None) == owner


type MaybeKitten = Kitten | None
type Maybe[T] = T | None
type Maybes[T] = list[T | None]
type OldMaybes[T] = typing.List[T | None]  # noqa: UP006
type Noted[T] = Annotated[T | None, "a note"]
type Marked[T] = Literal["none"] | T
type MarkedLast[T] = T | Literal["none"]
type Counted[T] = tuple[int, *tuple[T, ...]]


@dataclasses.dataclass
class KittenBox:
    pet: Kitten


@dataclasses.dataclass
class BirdBox:
    pet: Bird


class LooksLikeAModel:
    @classmethod
    def model_validate_json(cls, data: str) -> None:
        raise AssertionError("not a pydantic model")


BIRD = {"name": "a", "wings": 2}


@pytest.mark.parametrize(
    ("target", "value", "expected"),
    [
        (MaybeKitten | str, None, None),
        (Maybe[Kitten] | Bird, BIRD, Bird("a", 2)),
        (Named | Bird, BIRD, Bird("a", 2)),
        (Sequence[Kitten] | list[Bird], [BIRD], [Bird("a", 2)]),
        (tuple[Kitten, int] | tuple[Bird, int], [BIRD, 1], (Bird("a", 2), 1)),
        (list[Kitten | int] | list[Bird], [BIRD], [Bird("a", 2)]),
        (KittenBox | BirdBox, {"pet": BIRD}, BirdBox(Bird("a", 2))),
        (Annotated[Kitten, {"unhashable": 1}] | Fish, {"name": "a"}, Fish("a")),
        (LooksLikeAModel | dict[str, int], {"a": 1}, {"a": 1}),
        (KittenBox | BirdBox, {"pet": {"name": "a"}}, KittenBox(Kitten(name="a"))),
    ],
    ids=str,
)
def test_what_fits_without_a_model_is_read_without_one(target: Any, value: Any, expected: Any) -> None:
    assert convert(value, target) == expected


@pytest.mark.parametrize("bare", [typing.List, typing.Dict, typing.Tuple, typing.Set, list, dict], ids=str)  # noqa: UP006
def test_a_union_of_a_model_and_a_bare_collection_refuses_what_fits_neither(bare: Any) -> None:
    with pytest.raises(fanferro.DecodeError):
        convert(1, Kitten | bare)
    assert convert({"name": "a"}, Kitten | Puppy | bare) in (Kitten(name="a"), {"name": "a"})


@dataclasses.dataclass
class Parsed:
    texts: list[str]
    items: list[Any] = dataclasses.field(init=False)

    def __post_init__(self) -> None:
        # Each parsed value is gone before the next one, which may get its id.
        self.items = [convert(json.loads(text), Kitten | Fish) for text in self.texts]


def test_a_union_is_not_given_the_result_of_a_value_that_is_gone() -> None:
    names = [f"{n}" for n in range(50)]
    parsed = convert({"texts": [json.dumps({"name": name}) for name in names]}, Parsed | Bird)
    assert [fish.name for fish in parsed.items] == names


@dataclasses.dataclass
class Folder:
    entries: list[Folder | Archive | Kitten]


@dataclasses.dataclass
class Archive:
    entries: list[Folder | Archive | Kitten]
    packed: bool = True


@pytest.mark.parametrize("name", ["a", 1], ids=["valid", "invalid"])
def test_nested_unions_take_no_time_that_doubles_with_each_level(name: object) -> None:
    value: dict[str, Any] = {"name": name}
    for _ in range(40):  # each level was converted once for each member of the union
        value = {"entries": [value]}
    if name == "a":
        folder = convert(value, Folder)
        for _ in range(39):
            (folder,) = folder.entries
        assert folder == Folder([Kitten(name="a")])
    else:
        with pytest.raises(fanferro.DecodeError) as raised:
            convert(value, Folder)
        assert len(str(raised.value)) < 5000


class Account(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(alias_generator=to_camel)

    user_id: int
    display_name: str = ""


class Renamed(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(serialize_by_alias=True)

    user_id: int = pydantic.Field(alias="uid")


def test_pydantic_models_with_aliases(registry: CodecRegistry) -> None:
    # Bodies carry field names unless the codec or the model says otherwise; validation accepted
    # only aliases, so a model with aliases could not decode its own messages.
    encoded = registry.encode(Account(userId=7, displayName="Ada"))
    assert json.loads(encoded.data) == {"user_id": 7, "display_name": "Ada"}
    assert registry.decode(encoded.data, Account, encoded.content_type) == Account(userId=7, displayName="Ada")
    by_alias = PydanticCodec(by_alias=True).encode(Account(userId=7))
    assert json.loads(by_alias.data) == {"userId": 7, "displayName": ""}
    assert registry.decode(by_alias.data, Account, "application/json") == Account(userId=7)
    assert registry.decode(b'[{"userId": 1}, {"user_id": 2}]', list[Account], None) == [
        Account(userId=1),
        Account(userId=2),
    ]
    # The model's own serialization setting is kept unless the codec overrides it.
    assert json.loads(registry.encode(Renamed(uid=3)).data) == {"uid": 3}
    assert json.loads(PydanticCodec(by_alias=False).encode(Renamed(uid=3)).data) == {"user_id": 3}


def test_containers_decode_into_their_item_types(registry: CodecRegistry) -> None:
    # pydantic is imported here: containers of dataclasses still go to the dataclass codec (as when
    # it is not, see below), and containers of msgspec structs to msgspec (pydantic failed on them).
    assert registry.decode(b'[{"sku": "a", "qty": 2}]', list[Item], None) == [Item("a", 2)]
    assert registry.decoder_for(list[Item], None).name == "dataclass"
    assert registry.decode(b'{"x": {"sku": "b"}}', dict[str, Item], None) == {"x": Item("b")}
    assert registry.decode(b"null", Item | None, None) is None
    assert registry.decode(b'[{"x": 1, "y": 2}]', list[Point], None) == [Point(1, 2)]
    assert registry.decoder_for(list[Point], None).name == "msgspec"
    assert registry.decode(b'[{"id": 1, "name": "a"}]', list[Model], None) == [Model(id=1, name="a")]
    positive = Annotated[int, pydantic.Field(gt=0)]
    assert registry.decoder_for(positive, None).name == "pydantic"
    with pytest.raises(fanferro.DecodeError):
        registry.decode(b"0", positive, None)
    assert registry.decode(b'"red"', Color, None) is Color.RED
    assert registry.decode(b"[1, 2]", list[int], None) == [1, 2]


def test_containers_of_dataclasses_without_pydantic() -> None:
    # In a process that never imported pydantic, containers went to the JSON codec: dicts, not items.
    code = """
        import dataclasses, enum, sys
        from fanferro.codecs import CodecRegistry

        @dataclasses.dataclass
        class Item:
            sku: str

        class Color(enum.Enum):
            RED = "red"

        registry = CodecRegistry()
        print(registry.decode(b'[{"sku": "a"}]', list[Item], None))
        print(registry.decode(b'{"sku": "b"}', Item | None, None))
        print(registry.decode(b'["red"]', list[Color], None))
        print(registry.decode(b'[1, "x"]', tuple[int, str], None))
        print("pydantic" in sys.modules)
    """
    result = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(code)], capture_output=True, encoding="utf-8", timeout=60, check=False
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == [
        "[Item(sku='a')]",
        "Item(sku='b')",
        "[<Color.RED: 'red'>]",
        "(1, 'x')",
        "False",
    ]


def test_msgspec(registry: CodecRegistry) -> None:
    encoded = registry.encode(Point(1, 2))
    assert registry.decode(encoded.data, Point, encoded.content_type) == Point(1, 2)
    with pytest.raises(fanferro.DecodeError):
        registry.decode(b'{"x": "no"}', Point, "application/json")


def test_protobuf(registry: CodecRegistry) -> None:
    message = timestamp_pb2.Timestamp(seconds=12, nanos=5)
    encoded = registry.encode(message)
    assert encoded.content_type == "application/x-protobuf"
    assert registry.decode(encoded.data, timestamp_pb2.Timestamp, encoded.content_type) == message
    assert registry.type_name(timestamp_pb2.Timestamp) == "google.protobuf.Timestamp"
    json_codec = ProtobufCodec(json=True)
    encoded_json = json_codec.encode(struct_pb2.Value(string_value="hi"))
    assert encoded_json.content_type == "application/json"
    assert json_codec.decode(encoded_json.data, struct_pb2.Value, "application/json").string_value == "hi"
    with pytest.raises(fanferro.DecodeError):
        registry.decode(b"\xff\xff", timestamp_pb2.Timestamp, "application/x-protobuf")


def test_plain_values(registry: CodecRegistry) -> None:
    assert registry.encode({"a": 1}) == EncodedBody(b'{"a":1}', "application/json")
    assert registry.encode("hi") == EncodedBody(b"hi", "text/plain; charset=utf-8")
    assert registry.encode(b"\x00") == EncodedBody(b"\x00", "application/octet-stream")
    assert registry.encode([1, "x"]).data == b'[1,"x"]'
    assert registry.decode(b'{"a": 1}', dict, "application/json") == {"a": 1}
    assert registry.decode(b'{"a": 1}', dict[str, int], "application/json") == {"a": 1}
    assert registry.decode(b'"text"', str, "application/json") == "text"
    assert registry.decode(b"text", str, "text/plain") == "text"
    assert registry.decode(b"\x01", bytes, None) == b"\x01"
    assert registry.decode(b"3", float, "application/json") == 3
    with pytest.raises(fanferro.DecodeError):
        registry.decode(b"[1]", dict, "application/json")
    with pytest.raises(fanferro.DecodeError):
        registry.decode(b"\xff", str, "text/plain")


def test_plain_numbers_decode_into_their_types(registry: CodecRegistry) -> None:
    # The JSON codec returned true for int (bool is an int in Python) and the int 3 for float,
    # where the dataclass codec refuses the one and converts the other.
    assert type(registry.decode(b"3", float, "application/json")) is float
    assert type(registry.decode(b"3", int, "application/json")) is int
    for data, target in ((b"true", int), (b"false", float), (b"1", bool)):
        with pytest.raises(fanferro.DecodeError, match=f"expected {target.__name__}, got"):
            registry.decode(data, target, "application/json")
    with pytest.raises(fanferro.DecodeError, match="too large for a float"):
        registry.decode(b"1" + b"0" * 400, float, "application/json")


def test_no_codec(registry: CodecRegistry) -> None:
    class Opaque:
        pass

    with pytest.raises(fanferro.EncodeError):
        registry.encode(Opaque())
    with pytest.raises(fanferro.DecodeError):
        registry.decode(b"{}", Opaque, "application/json")


def test_custom_codec_takes_precedence() -> None:
    class Upper:
        name = "upper"

        def can_encode(self, value: object) -> bool:
            return isinstance(value, str)

        def encode(self, value: Any) -> EncodedBody:
            return EncodedBody(value.upper().encode(), "text/x-upper")

        def can_decode(self, target: Any, content_type: str | None) -> bool:
            return target is str and content_type == "text/x-upper"

        def decode(self, data: bytes, target: Any, content_type: str | None) -> Any:
            return data.decode().lower()

        def type_name(self, target: Any) -> str | None:
            return None

    registry = CodecRegistry()
    registry.register(Upper())
    assert registry.encode("abc") == EncodedBody(b"ABC", "text/x-upper")
    assert registry.decode(b"ABC", str, "text/x-upper") == "abc"
    assert registry.by_name("upper").name == "upper"
    with pytest.raises(fanferro.ConfigurationError, match="no codec named 'nope'; the registered codecs are 'upper', "):
        registry.by_name("nope")


def test_encoders_are_cached_per_type_only_for_builtin_codecs() -> None:
    registry = CodecRegistry()
    assert registry.encoder_for({"a": 1}) is registry.encoder_for({"b": 2})

    class CsvRows:
        """Encodes only dicts that contain rows (a decision based on the value)."""

        name = "csv"

        def can_encode(self, value: object) -> bool:
            return isinstance(value, dict) and "rows" in value

        def encode(self, value: Any) -> EncodedBody:
            return EncodedBody(b"\n".join(row.encode() for row in value["rows"]), "text/csv")

        def can_decode(self, target: Any, content_type: str | None) -> bool:
            return False

        def decode(self, data: bytes, target: Any, content_type: str | None) -> Any:
            raise NotImplementedError

        def type_name(self, target: Any) -> str | None:
            return None

    registry.register(CsvRows())
    assert registry.encode({"rows": ["a", "b"]}) == EncodedBody(b"a\nb", "text/csv")
    assert registry.encode({"plain": 1}).content_type == "application/json"
    assert registry.encode({"rows": ["c"]}).content_type == "text/csv"


def test_registry_order_and_helpers() -> None:
    names = [codec.name for codec in CodecRegistry().codecs]
    assert names == ["protobuf", "pydantic", "msgspec", "aws", "dataclass", "bytes", "text", "json"]
    assert is_json_content_type("application/vnd.api+json")
    assert not is_json_content_type(None)
    assert to_jsonable({"d": decimal.Decimal("1.1"), "e": Color.RED, "t": datetime.date(2026, 1, 1)}) == {
        "d": "1.1",
        "e": "red",
        "t": "2026-01-01",
    }
    custom = JsonCodec(dumps=lambda value: "custom", loads=lambda data: {"parsed": True})
    assert custom.encode({}).data == b"custom"
    assert custom.decode(b"x", dict, None) == {"parsed": True}
    assert isinstance(
        CodecRegistry([TextCodec(), BytesCodec(), DataclassCodec()]).decoder_for(Item, None), DataclassCodec
    )


def test_text_that_utf8_cannot_encode_raises_an_encode_error(registry: CodecRegistry) -> None:
    # A lone surrogate has no UTF-8 encoding: the text and dataclass codecs let UnicodeEncodeError
    # escape, which `except fanferro.EncodeError` (as the other codecs raise) did not catch.
    for value in ("caf\udce9", Item("caf\udce9"), {"name": "caf\udce9"}):
        with pytest.raises(fanferro.EncodeError, match="as UTF-8: surrogates not allowed") as raised:
            registry.encode(value)
        assert "\udce9" not in str(raised.value), "values are not quoted"
    assert registry.encode("caf\u00e9").data == "caf\u00e9".encode()


_LONE = "caf\udce9"


@pytest.mark.parametrize(
    ("options", "where"),
    [
        ({"attributes": {"a": _LONE}}, "attribute 'a'"),
        ({"attributes": {_LONE: "v"}}, "the name of an attribute"),
        ({"headers": {"h": _LONE}}, "header 'h'"),
        ({"headers": {_LONE: "v"}}, "the name of a header"),
        ({"type": _LONE}, "the message's type"),
        ({"id": _LONE}, "the message's id"),
        ({"subject": _LONE}, "the message's subject"),
        ({"source": _LONE}, "the message's source"),
        ({"data_schema": _LONE}, "the message's data_schema"),
        ({"content_type": _LONE}, "the message's content_type"),
        ({"deduplication_id": _LONE, "group_id": "g"}, "the message's deduplication_id"),
        ({"group_id": _LONE}, "the message's group_id"),
        ({"trace_header": _LONE}, "the message's trace_header"),
    ],
)
async def test_text_that_utf8_cannot_encode_in_a_message_raises_a_validation_error(
    options: dict[str, Any], where: str
) -> None:
    # pyo3's UnicodeEncodeError came from the native layer, quoting the character (#347).
    client = memory_client()
    queue = client.queue("text.fifo")
    async with client:
        merged: dict[str, Any] = {"group_id": "g", **options}
        for publish in (queue.send, queue.prepare):
            with pytest.raises(
                fanferro.errors.ValidationError, match=f"^{re.escape(where)} is not valid text"
            ) as raised:
                await publish({}, **merged)
            assert "\udce9" not in str(raised.value), "values are not quoted"


_JSON_VALUES = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats(allow_nan=False) | st.text(),
    lambda children: st.lists(children, max_size=4) | st.dictionaries(st.text(), children, max_size=4),
    max_leaves=8,
)


class North(pydantic.BaseModel):
    n: int


class South(pydantic.BaseModel):
    n: int


@dataclasses.dataclass
class Held[T]:
    held: T


type Holder[T] = Held[T]


@dataclasses.dataclass
class Compass:
    way: North | South
    back: South | North


def test_equal_unions_in_another_order_are_read_in_their_own_order(registry: CodecRegistry) -> None:
    # `A | B == B | A`, so the adapter made for the first was used for the other, whose own order did not count.
    for _ in range(2):
        for first, second in ((North, South), (South, North)):
            union = first | second
            for target, body, read in (
                (union, b'{"n": 1}', first(n=1)),
                (list[union], b'[{"n": 1}]', [first(n=1)]),  # type: ignore[valid-type]
                (dict[str, list[union] | None], b'{"a": [{"n": 1}]}', {"a": [first(n=1)]}),  # type: ignore[valid-type]
                (Annotated[union, {"unhashable": 1}], b'{"n": 1}', first(n=1)),
            ):
                assert registry.decode(body, target, None) == read
    assert registry.decode(b'{"way": {"n": 1}, "back": {"n": 1}}', Compass, None) == Compass(North(n=1), South(n=1))


def test_what_is_remembered_by_identity_is_made_once_for_a_type_and_does_not_pile_up() -> None:
    made: list[Any] = []
    remembered = by_identity(lambda hint: made.append(hint) or len(made))
    first, second = North | South, South | North
    assert [remembered(first), remembered(second), remembered(first), remembered(second)] == [1, 2, 1, 2]
    for _ in range(2000):
        remembered(list[int])
    assert remembered.__closure__ is not None
    (known,) = [cell.cell_contents for cell in remembered.__closure__ if isinstance(cell.cell_contents, dict)]
    assert len(known) <= 512


def test_a_generic_alias_stands_for_the_same_type_for_every_message(registry: CodecRegistry) -> None:
    # A new one for each message was never found among the adapters, which made decoding slower.
    target = Maybe[South | North]
    assert unwrap_alias(target) is unwrap_alias(target)


@pytest.mark.parametrize(
    ("alias", "body"),
    [
        (Maybe, b'{"n": 1}'),
        (Maybes, b'[{"n": 1}]'),
        (OldMaybes, b'[{"n": 1}]'),
        (Noted, b'{"n": 1}'),
        (Marked, b'{"n": 1}'),
        (MarkedLast, b'{"n": 1}'),
        (Holder, b'{"held": {"n": 1}}'),
    ],
    ids=str,
)
def test_a_generic_alias_reads_unions_in_their_own_order(registry: CodecRegistry, alias: Any, body: bytes) -> None:
    # Regression: `typing` finds what it made of `(T | None)[North | South]` for `[South | North]` too.
    for first, second in ((North, South), (South, North), (North, South)):
        decoded = registry.decode(body, alias[first | second], None)
        while not isinstance(decoded, (North, South)):
            decoded = decoded.held if isinstance(decoded, Held) else decoded[-1]
        assert type(decoded) is first


class Copied[T]:
    def copy_with(self, value: T) -> Copied[T]:
        raise NotImplementedError


def test_a_generic_class_is_not_taken_for_an_alias_of_typing() -> None:
    assert substitute(Copied, {Copied.__type_params__[0]: int}) == Copied[int]


def test_a_generic_alias_is_filled_as_typing_does() -> None:
    assert unwrap_alias(Counted[str]) == tuple[int, *tuple[str, ...]]
    assert unwrap_alias(Maybes[None]) == list[types.NoneType]
    maybe: Any = Maybe
    assert unwrap_alias(maybe["Kitten"]) == typing.Optional["Kitten"]
    assert unwrap_alias(OldMaybes[int]) == typing.List[int | None]  # noqa: UP006


def _parsed(loads: Callable[[bytes], Any], data: bytes) -> tuple[Any, ...]:
    try:
        return ("value", loads(data))
    except ValueError as error:  # JSONDecodeError, UnicodeDecodeError
        return (type(error), str(error))


@given(
    _JSON_VALUES,
    st.sampled_from(["utf-8", "utf-8-sig", "utf-16", "utf-16-le", "utf-16-be", "utf-32", "utf-32-le", "utf-32-be"]),
)
def test_json_bodies_parse_like_json_loads(value: Any, encoding: str) -> None:
    data = json.dumps(value, ensure_ascii=False).encode(encoding, "surrogatepass")
    assert _parsed(loads_json, data) == _parsed(json.loads, data)


@given(st.binary(max_size=24))
def test_any_body_parses_like_json_loads(data: bytes) -> None:
    assert _parsed(loads_json, data) == _parsed(json.loads, data)


_MSGSPEC_JSON = JsonCodec(dumps=msgspec.json.encode, loads=msgspec.json.decode)


def test_the_json_functions_of_msgspec_can_be_used() -> None:
    value = {"a": [1, "é", None, 2.5, True]}
    assert _MSGSPEC_JSON.decode(_MSGSPEC_JSON.encode(value).data, dict, None) == value
    for body in (b"{", b"", b'"\xff"', b"{} x", b"[" * 100_000):  # the last raised RecursionError
        with pytest.raises(fanferro.DecodeError, match="not valid JSON"):
            _MSGSPEC_JSON.decode(body, dict, None)
    loop: list[Any] = []
    loop.append(loop)
    for unsupported in ({"a": object()}, {(1, 2): 1}, "\ud800", loop):
        with pytest.raises(fanferro.EncodeError):
            _MSGSPEC_JSON.encode(unsupported)


@pytest.mark.parametrize(
    ("codec", "target"),
    [(JsonCodec(), dict), (_MSGSPEC_JSON, dict), (PydanticCodec(), dict[str, Any])],
    ids=["json", "msgspec", "pydantic"],
)
def test_no_document_changes_how_the_keys_of_another_are_read(codec: Codec, target: Any) -> None:
    # As in orjson, whose cache of keys takes some for others that an earlier document had:
    # https://blog.trailofbits.com/2026/12/10/unpatched-critical-vulnerabilities-in-orjson/
    chance = random.Random(11)
    known = ["admin", "group:tkim2bobgfja6gmln7n", "group", "id", "tkim2bobgfja6gmln7n"]
    letters = "abcdefghijklmnopqrstuvwxyz0123456789:"

    def key() -> str:
        if chance.random() < 0.3:
            return chance.choice(known)
        if chance.random() < 0.5:  # a known one with another ending, or with one letter changed
            text = chance.choice(known)
            at = chance.randrange(len(text))
            return text[:at] + chance.choice(letters) + text[at + chance.randrange(2) :]
        return "".join(chance.choices(letters, k=chance.randint(1, 40)))

    for _ in range(3000):
        document = json.dumps({key(): chance.randrange(9), key(): {key(): True}}).encode()
        assert codec.decode(document, target, None) == json.loads(document)


class Shade(enum.IntEnum):
    DARK = 1


class Mood(enum.StrEnum):
    CALM = "calm"


class Pair(NamedTuple):
    left: int
    right: str


@dataclasses.dataclass
class Wrapper:
    color: Color
    when: datetime.date
    amount: decimal.Decimal
    tags: frozenset[str]


_JSONABLE_LEAVES = (
    st.none()
    | st.booleans()
    | st.integers()
    | st.floats(allow_nan=False)
    | st.text(max_size=6)
    | st.sampled_from([Color.RED, Shade.DARK, Mood.CALM])
    | st.datetimes()
    | st.dates()
    | st.times()
    | st.timedeltas()
    | st.uuids()
    | st.decimals(allow_nan=False)
    | st.binary(max_size=6)
    | st.builds(Pair, st.integers(), st.text(max_size=4))
    | st.builds(
        Wrapper, st.just(Color.RED), st.dates(), st.decimals(allow_nan=False), st.frozensets(st.text(max_size=3))
    )
)
_JSONABLE_VALUES = st.recursive(
    _JSONABLE_LEAVES,
    lambda children: (
        st.lists(children, max_size=3)
        | st.tuples(children, children)
        | st.frozensets(st.integers() | st.text(max_size=3), max_size=3)
        | st.dictionaries(
            st.text(max_size=4) | st.integers() | st.sampled_from([Color.RED, Mood.CALM]), children, max_size=3
        )
    ),
    max_leaves=8,
)


def _jsonable(function: Callable[[Any], Any], value: Any) -> tuple[Any, ...]:
    try:
        return ("value", function(value))
    except TypeError as error:
        return ("error", str(error))


@settings(max_examples=500)
@given(_JSONABLE_VALUES)
def test_to_jsonable_converts_as_before(value: Any) -> None:
    assert _jsonable(to_jsonable, value) == _jsonable(reference_to_jsonable, value)
    assert _jsonable(to_jsonable, [value, object()]) == _jsonable(reference_to_jsonable, [value, object()])


# The to_jsonable of fanferro 0.3, kept as the reference; timedeltas are ISO 8601 durations since
# ADR 0018 (they were float seconds).


def reference_duration(value: datetime.timedelta) -> str:
    sign = "-" if value.days < 0 else ""
    microseconds = abs(value // datetime.timedelta(microseconds=1))
    days, microseconds = divmod(microseconds, 86_400_000_000)
    seconds, microseconds = divmod(microseconds, 1_000_000)
    time = f"T{seconds}{f'.{microseconds:06d}'.rstrip('0') if microseconds else ''}S"
    if not days:
        return f"{sign}P{time}"
    return f"{sign}P{days}D{time if seconds or microseconds else ''}"


def reference_to_jsonable(value: Any) -> Any:
    if value is None or isinstance(value, bool | int | float | str):
        return value
    if isinstance(value, enum.Enum):
        return reference_to_jsonable(value.value)
    if isinstance(value, datetime.datetime | datetime.date | datetime.time):
        return value.isoformat()
    if isinstance(value, datetime.timedelta):
        return reference_duration(value)
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, decimal.Decimal):
        return str(value)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: reference_to_jsonable(getattr(value, f.name)) for f in dataclasses.fields(value)}
    if isinstance(value, dict):
        return {str(reference_to_jsonable(key)): reference_to_jsonable(item) for key, item in value.items()}
    if hasattr(value, "_asdict"):
        return reference_to_jsonable(value._asdict())
    if isinstance(value, list | tuple | set | frozenset):
        return [reference_to_jsonable(item) for item in value]
    if isinstance(value, bytes):
        try:
            return value.decode()
        except UnicodeDecodeError:
            return list(value)
    model_dump = getattr(value, "model_dump", None)
    if callable(model_dump):
        return model_dump(mode="json")
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


class _Level(enum.Enum):
    LOW = "low"


@dataclasses.dataclass
class _Leaky:
    level: Literal["low", "high"] = "low"
    color: _Level = _Level.LOW
    when: datetime.datetime | None = None
    ident: uuid.UUID | None = None


class _LeakyStruct(msgspec.Struct):
    level: Literal["low", "high"]


class _TaggedA(msgspec.Struct, tag="a"):
    pass


class _TaggedB(msgspec.Struct, tag="b"):
    pass


class _LeakyModel(pydantic.BaseModel):
    n: int
    ident: uuid.UUID = uuid.UUID(int=0)


class _KindA(pydantic.BaseModel):
    kind: Literal["a"]


class _KindB(pydantic.BaseModel):
    kind: Literal["b"]


_Kinds = Annotated[_KindA | _KindB, pydantic.Field(discriminator="kind")]


def _error_chain(error: BaseException | None) -> str:
    """The texts of an error and the errors a traceback of it shows (causes, unsuppressed contexts)."""
    texts = []
    while error is not None:
        texts.append(str(error))
        error = error.__cause__ or (None if error.__suppress_context__ else error.__context__)
    return " | ".join(texts)


@pytest.mark.parametrize(
    ("target", "body"),
    [
        (_Leaky, {"level": "SECRET-1"}),
        (_Leaky, {"color": "SECRET-2"}),
        (_Leaky, {"when": "SECRET-3"}),
        (_Leaky, {"ident": "SECRET-4"}),
        (_LeakyStruct, {"level": "SECRET-5"}),
        (_TaggedA | _TaggedB, {"type": "SECRET-5b"}),
        (_LeakyModel, {"n": "SECRET-6"}),
        (_LeakyModel, {"n": 1, "ident": "SECRET-6a"}),
        (_Kinds, {"kind": "SECRET-6b"}),
        (timestamp_pb2.Timestamp, "SECRET-7"),
        (fanferro.aws.S3Object, {"key": "k", "size": "SECRET-8"}),
    ],
)
def test_decode_errors_leave_out_the_values_of_the_body(target: Any, body: Any) -> None:
    # Decode failures are logged (with their causes) and recorded in fanferro.dead-letter: values
    # of a body may be personal data, which must not reach logs.
    with pytest.raises(fanferro.DecodeError) as raised:
        CodecRegistry().decode(json.dumps(body).encode(), target, "application/json")
    assert "SECRET" not in _error_chain(raised.value), _error_chain(raised.value)


@pytest.mark.parametrize(
    ("target", "body"),
    [
        (Literal["low", "high"], "SECRET-1"),
        (_Level, "SECRET-2"),
        (_TaggedA | _TaggedB, {"type": "SECRET-3"}),
    ],
)
def test_msgspec_decode_errors_leave_out_the_values_of_the_body(target: Any, body: Any) -> None:
    # Without a path (the value is the whole body) msgspec's error ends with the value.
    with pytest.raises(fanferro.DecodeError) as raised:
        MsgspecCodec().decode(json.dumps(body).encode(), target, "application/json")
    assert "SECRET" not in _error_chain(raised.value), _error_chain(raised.value)


def test_msgspec_reports_a_body_nested_too_deeply_as_a_decode_error(registry: CodecRegistry) -> None:
    deep = b'{"any": ' + b"[" * 200_000 + b"]" * 200_000 + b"}"

    class Loose(msgspec.Struct):
        any: Any

    with pytest.raises(fanferro.DecodeError, match="nested too deeply"):  # it was a RecursionError
        registry.decode(deep, Loose, "application/json")


def test_msgspec_decode_errors_escape_unknown_field_names() -> None:
    class Strict(msgspec.Struct, forbid_unknown_fields=True):
        pass

    with pytest.raises(fanferro.DecodeError) as raised:
        MsgspecCodec().decode(b'{"a\\u001b[31mb": 1}', Strict, "application/json")
    # Field names are kept (they tell what to fix), with what could control a terminal escaped.
    assert "\x1b" not in str(raised.value)
    assert "a\\x1b[31mb" in str(raised.value)


type Handle = str
type Listed[T] = list[T]


def test_registry_decodes_into_what_a_type_alias_stands_for(registry: CodecRegistry) -> None:
    assert registry.decode(b'"ada"', Handle, "application/json") == registry.decode(b'"ada"', str, "application/json")
    assert registry.decode(b"[1, 2]", Listed[int], "application/json") == [1, 2]
