"""The codec protocol and shared helpers."""

from __future__ import annotations

import dataclasses
import datetime
import decimal
import enum
import json
import re
import typing
import uuid
from typing import Any, NamedTuple, Protocol, runtime_checkable

__all__ = [
    "JSON_CONTENT_TYPE",
    "OCTET_STREAM",
    "PROTOBUF_CONTENT_TYPE",
    "TEXT_CONTENT_TYPE",
    "Codec",
    "EncodedBody",
    "SettingsEquality",
    "is_json_content_type",
    "loads_json",
    "media_type",
    "to_jsonable",
]

JSON_CONTENT_TYPE = "application/json"
TEXT_CONTENT_TYPE = "text/plain; charset=utf-8"
OCTET_STREAM = "application/octet-stream"
PROTOBUF_CONTENT_TYPE = "application/x-protobuf"


class SettingsEquality:
    """Makes codecs of the same class with the same settings equal.

    Declaring a topic or queue again compares its settings, its codec too: two ``JsonCodec()``
    are the same codec, not a conflict. Settings are the instance attributes.
    """

    def __eq__(self, other: object) -> bool:
        if type(other) is not type(self):
            return NotImplemented
        return vars(self) == vars(other)

    def __hash__(self) -> int:
        return hash(type(self))


class EncodedBody(NamedTuple):
    """The result of encoding a value."""

    data: bytes
    """Encoded bytes."""
    content_type: str
    """Media type of ``data``."""


@runtime_checkable
class Codec(Protocol):
    """Converts application objects to bytes and back.

    Codecs are tried in registry order: the first whose ``can_encode`` accepts a value encodes
    it, and the first whose ``can_decode`` accepts a target type decodes into it. Implement this
    protocol to support additional serialization libraries.
    """

    @property
    def name(self) -> str:
        """Short identifier, e.g. ``"json"``."""
        ...

    def can_encode(self, value: object, /) -> bool:
        """Whether this codec can encode ``value``."""
        ...

    def encode(self, value: Any, /) -> EncodedBody:
        """Encodes ``value``."""
        ...

    def can_decode(self, target: Any, content_type: str | None, /) -> bool:
        """Whether this codec can decode data of ``content_type`` into ``target``."""
        ...

    def decode(self, data: bytes, target: Any, content_type: str | None, /) -> Any:
        """Decodes ``data`` into an instance of ``target``.

        An error means that the data is no good, and the message goes to the dead-letter queue, unless it is, or was
        raised from, a ``ConnectionError``, a ``TimeoutError``, a name that did not resolve or an error with
        ``retryable = True``: then something that the codec asks (a schema registry) is out, and the message is
        tried again later.
        """
        ...

    def type_name(self, target: Any, /) -> str | None:
        """A canonical message type name for a class (or ``None`` to use the default naming)."""
        ...


def media_type(content_type: str | None) -> str | None:
    """Lowercased media type without parameters."""
    if content_type is None:
        return None
    return content_type.split(";", 1)[0].strip().lower()


def is_json_content_type(content_type: str | None) -> bool:
    """Whether ``content_type`` is JSON (``application/json``, ``*/*+json``, ``text/json``)."""
    essence = media_type(content_type)
    return essence is not None and (essence in {"application/json", "text/json"} or essence.endswith("+json"))


# First bytes for which `json.loads` detects an encoding other than UTF-8 (BOMs, UTF-16/32).
_NOT_UTF8_LEADS = frozenset({0x00, 0xEF, 0xFE, 0xFF})


def loads_json(data: bytes | bytearray | str) -> Any:
    """``json.loads(data)``, without its encoding detection when that would choose UTF-8 anyway.

    Same results and errors as ``json.loads`` for every input, except that documents nested too
    deeply to parse raise ``ValueError`` (``json.loads`` raises ``RecursionError``), like other
    invalid documents: a message's sender chooses its nesting.
    """
    try:
        if type(data) is bytes and len(data) > 1 and data[0] not in _NOT_UTF8_LEADS and data[1]:
            return json.loads(data.decode("utf-8", "surrogatepass"))
        return json.loads(data)
    except RecursionError:
        raise ValueError("the document is nested too deeply") from None


def referenced_types(target: Any) -> list[Any]:
    """``target`` and everything its typing constructs refer to, each once.

    That is the arguments of generic types and unions, the metadata of ``Annotated``, the values
    of ``type`` aliases (recursive ones too) and the supertypes of ``NewType``.
    """
    seen: list[Any] = []
    pending = [target]
    while pending:
        current = pending.pop()
        if any(current is known for known in seen):
            continue
        seen.append(current)
        if isinstance(current, typing.TypeAliasType):
            pending.append(current.__value__)
        elif isinstance(current, typing.NewType):
            pending.append(current.__supertype__)
        origin = typing.get_origin(current)
        if origin is not None:
            pending.append(origin)
            pending.extend(typing.get_args(current))
    return seen


# Type checks of `to_jsonable`, built once (a `X | Y` union would be built anew for every value).
_JSON_SCALARS = (bool, int, float, str)
_EXACT_JSON_SCALARS = frozenset({str, int, float, bool, type(None)})
_DATE_TIMES = (datetime.datetime, datetime.date, datetime.time)
_SEQUENCES = (list, tuple, set, frozenset)


def _json_key(key: Any) -> str:
    """A JSON object key; enum members by their value.

    ``str()`` of a member of a ``(str, Enum)`` class is its qualified name, not its value.
    """
    return str(to_jsonable(key.value if isinstance(key, enum.Enum) else key))


def iso_duration(value: datetime.timedelta) -> str:
    """Writes a ``timedelta`` as an ISO 8601 duration of days and seconds, exact to the microsecond.

    The form msgspec writes (``P1DT3600.5S``, ``-PT0.000001S``), which pydantic and msgspec both
    read; a zero duration is ``PT0S``. Float seconds could not hold every microsecond beyond
    2**33 seconds (ADR 0018).
    """
    sign = "-" if value < _ZERO else ""
    value = abs(value)
    text = f"{sign}P{value.days}D" if value.days else f"{sign}P"
    if value.seconds or value.microseconds or not value.days:
        fraction = f".{value.microseconds:06d}".rstrip("0") if value.microseconds else ""
        text += f"T{value.seconds}{fraction}S"
    return text


_ZERO = datetime.timedelta(0)
_NUMBER = r"(\d+(?:[.,]\d+)?)"
_DURATION = re.compile(
    rf"([-+])?P(?:{_NUMBER}Y)?(?:{_NUMBER}M)?(?:{_NUMBER}W)?(?:{_NUMBER}D)?"
    rf"(T(?:{_NUMBER}H)?(?:{_NUMBER}M)?(?:{_NUMBER}S)?)?",
    re.ASCII | re.IGNORECASE,
)
# Microseconds per unit, in the order of the pattern's numbers; years and months count 365 and 30
# days, as pydantic reads (and, for years, writes) them.
_DURATION_UNITS = (365 * 86_400_000_000, 30 * 86_400_000_000, 7 * 86_400_000_000, 86_400_000_000)
_DURATION_TIME_UNITS = (3_600_000_000, 60_000_000, 1_000_000)


_MOST_DURATION_DIGITS = 20
"""Digits before the point of a duration's numbers: the longest ``timedelta`` has 14 in seconds."""


def parse_duration(value: Any) -> datetime.timedelta:
    """Reads a ``timedelta``: an ISO 8601 duration, or seconds (a number, or a number in a string).

    Durations as pydantic and msgspec write them are read too (years count 365 days, months 30,
    as in pydantic); fractions of a microsecond are rounded half to even. Numbers of seconds are
    what fanferro wrote before ADR 0018.

    Raises:
        ValueError: The value is no duration (``TypeError`` for other types, ``OverflowError``
            beyond the range of ``timedelta``).
    """
    if isinstance(value, bool):
        raise TypeError("a boolean is no duration")
    if isinstance(value, int | float):
        return datetime.timedelta(seconds=value)
    if not isinstance(value, str):
        raise TypeError(f"a {type(value).__name__} is no duration")
    match = _DURATION.fullmatch(value)
    if match is None:
        if value.lstrip("+-")[:1] in ("P", "p"):
            raise ValueError("invalid ISO 8601 duration")
        return datetime.timedelta(seconds=float(value))
    sign, *numbers = match.groups()
    time_part = numbers.pop(4)
    if all(number is None for number in numbers) or time_part == "T" or time_part == "t":
        raise ValueError("an ISO 8601 duration needs at least one number and unit")
    if any(len(re.split("[.,]", number)[0].lstrip("0")) > _MOST_DURATION_DIGITS for number in numbers if number):
        # The conversion below takes time that grows with the square of the digits.
        raise OverflowError("the duration is beyond the range of timedelta")
    with decimal.localcontext(prec=80):
        total = sum(
            (
                decimal.Decimal(number.replace(",", ".")) * unit
                for number, unit in zip(numbers, (*_DURATION_UNITS, *_DURATION_TIME_UNITS), strict=True)
                if number is not None
            ),
            decimal.Decimal(0),
        )
        microseconds = int(total.to_integral_value(decimal.ROUND_HALF_EVEN))
    return datetime.timedelta(microseconds=-microseconds if sign == "-" else microseconds)


def to_jsonable(value: Any) -> Any:
    """Converts common Python values into JSON-compatible structures.

    Handles dataclasses, enums, datetimes (ISO 8601), dates, times, timedeltas (ISO 8601
    durations, see :func:`iso_duration`), UUIDs, Decimals (as strings to
    preserve precision), bytes (UTF-8 or a list of ints), sets, tuples, mappings and objects with
    ``model_dump()`` (pydantic) or ``_asdict()`` (named tuples).
    """
    if type(value) in _EXACT_JSON_SCALARS or isinstance(value, _JSON_SCALARS):
        return value
    if isinstance(value, enum.Enum):
        return to_jsonable(value.value)
    if isinstance(value, _DATE_TIMES):
        return value.isoformat()
    if isinstance(value, datetime.timedelta):
        return iso_duration(value)
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, decimal.Decimal):
        return str(value)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: to_jsonable(getattr(value, f.name)) for f in dataclasses.fields(value)}
    if isinstance(value, dict):
        return {_json_key(key): to_jsonable(item) for key, item in value.items()}
    if hasattr(value, "_asdict"):
        return to_jsonable(value._asdict())
    if isinstance(value, _SEQUENCES):
        return [to_jsonable(item) for item in value]
    if isinstance(value, bytes):
        try:
            return value.decode()
        except UnicodeDecodeError:
            return list(value)
    model_dump = getattr(value, "model_dump", None)
    if callable(model_dump):
        return model_dump(mode="json")
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")
