"""Pydantic v2 codec (models, and generic types such as ``list[Model]`` or discriminated unions)."""

from __future__ import annotations

import dataclasses
import functools
import sys
import typing
from typing import TYPE_CHECKING, Any

from fanferro._utils import printable
from fanferro.codecs._base import (
    JSON_CONTENT_TYPE,
    EncodedBody,
    SettingsEquality,
    is_json_content_type,
    media_type,
    referenced_types,
)
from fanferro.errors import DecodeError, EncodeError

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = ["PydanticCodec"]


def _pydantic() -> Any:
    return sys.modules.get("pydantic")


@functools.lru_cache(maxsize=512)
def _adapter(target: Any) -> Any:
    import pydantic

    return pydantic.TypeAdapter(target)


@functools.cache
def _names_and_aliases() -> dict[str, Any]:
    """Validation options that accept field names as well as aliases (pydantic 2.11 or later).

    Bodies carry field names unless the codec or the model serializes by alias, while validation
    accepts only aliases by default: without both, a model with aliases could not read its own
    messages.
    """
    import pydantic

    major, minor = (int(part) for part in pydantic.VERSION.split(".")[:2])
    return {"by_alias": True, "by_name": True} if (major, minor) >= (2, 11) else {}


def validator(target: Any, *, strict: bool | None = None) -> Callable[[str | bytes], Any]:
    """A function that reads JSON as ``target``: a model, or a type that refers to models.

    It raises a :class:`~fanferro.errors.DecodeError` that quotes no values for what is not valid.
    """
    import pydantic

    model = isinstance(target, type) and issubclass(target, pydantic.BaseModel)
    validate = target.model_validate_json if model else _adapter(target).validate_json
    options = _names_and_aliases()

    def read(data: str | bytes) -> Any:
        try:
            return validate(data, strict=strict, **options)
        except pydantic.ValidationError as error:
            name = getattr(target, "__name__", target)
            raise DecodeError(f"validation failed for {name}: {_errors(error)}") from None

    return read


def _other_codec(target: Any) -> bool:
    """Whether ``target`` is a dataclass or a msgspec struct (not one of pydantic's own)."""
    if not isinstance(target, type):
        return False
    pydantic = _pydantic()
    if pydantic is not None and issubclass(target, pydantic.BaseModel):
        return False
    if dataclasses.is_dataclass(target) and not _is_pydantic_dataclass(target):
        return True
    msgspec = sys.modules.get("msgspec")
    return msgspec is not None and issubclass(target, msgspec.Struct)


def _is_pydantic_dataclass(target: type) -> bool:
    return "__pydantic_validator__" in vars(target)


class PydanticCodec(SettingsEquality):
    """Encodes pydantic models with ``model_dump_json`` and validates JSON into models.

    Besides ``BaseModel`` subclasses it decodes typing constructs (``list[Model]``,
    ``Annotated[A | B, Field(discriminator="kind")]``, ``TypedDict``...) through ``TypeAdapter``.

    Decoding accepts field names and aliases (with pydantic 2.11 or later; before, only aliases
    unless the model sets ``populate_by_name``), so models with aliases read messages written
    either way.

    Args:
        by_alias: Serialize using field aliases (``None``: as the model's ``serialize_by_alias``
            configures, field names by default).
        exclude_none: Omit fields whose value is ``None``.
        strict: Validate in strict mode.
    """

    name = "pydantic"

    def __init__(self, *, by_alias: bool | None = None, exclude_none: bool = False, strict: bool | None = None) -> None:
        self.by_alias = by_alias
        self.exclude_none = exclude_none
        self.strict = strict
        self.content_type = JSON_CONTENT_TYPE

    def can_encode(self, value: object) -> bool:
        pydantic = _pydantic()
        return pydantic is not None and isinstance(value, pydantic.BaseModel)

    def encode(self, value: Any) -> EncodedBody:
        options = {} if self.by_alias is None else {"by_alias": self.by_alias}
        try:
            data = value.model_dump_json(exclude_none=self.exclude_none, **options)
        except Exception as error:
            raise EncodeError(f"cannot encode {type(value).__name__}: {error}") from error
        return EncodedBody(data.encode(), self.content_type)

    def can_decode(self, target: Any, content_type: str | None) -> bool:
        pydantic = _pydantic()
        if pydantic is None:
            return False
        if (
            content_type is not None
            and not is_json_content_type(content_type)
            and media_type(content_type) != "text/plain"
        ):
            return False
        if isinstance(target, type):
            if issubclass(target, pydantic.BaseModel):
                return True
            return typing.is_typeddict(target)
        if typing.get_origin(target) is None:
            return False
        # Typing constructs, unless they contain dataclasses or msgspec structs, which their own
        # codecs decode, whether pydantic is imported or not (and pydantic cannot build structs).
        return not any(_other_codec(referenced) for referenced in referenced_types(target))

    def decode(self, data: bytes, target: Any, content_type: str | None) -> Any:
        return validator(target, strict=self.strict)(data)

    def type_name(self, target: Any) -> str | None:
        return None


_MESSAGES_WITHOUT_INPUT = {
    "union_tag_invalid": "Input tag found using {discriminator} does not match any of the expected tags: "
    "{expected_tags}",
    "uuid_parsing": "Input should be a valid UUID",
}
"""Messages of the errors whose own message quotes the input (its tag; a character of it)."""


def _errors(error: Any) -> str:
    """A pydantic ``ValidationError`` without the input values its text shows.

    Decode errors are logged, and values of a message may be personal data: the input
    (``input_value=``) is left out, and so is what some messages quote of it. Keys in the
    locations are kept, escaped, like those in the paths of other codecs' errors.
    """
    details = error.errors(include_url=False, include_input=False)
    return "; ".join(
        f"{printable('.'.join(str(part) for part in detail['loc'])) or '$'}: {_message(detail)} [type={detail['type']}]"
        for detail in details
    )


def _message(detail: Any) -> str:
    template = _MESSAGES_WITHOUT_INPUT.get(detail["type"])
    if template is None:
        return printable(detail["msg"])
    try:
        return template.format(**detail.get("ctx", {}))
    except (KeyError, IndexError):  # a pydantic version with other context
        return template.split(" found using ", 1)[0]
