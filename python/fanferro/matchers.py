"""Matchers: predicates that route messages to handlers.

Matchers look at a message before its body is decoded: attributes, envelope headers, the message
type, the SNS topic, or fields of a JSON body. Build them from fields and combine them with ``&``,
``|`` and ``~``::

    from fanferro import matchers as m

    router.route(OrderV2, when=m.header("version") >= 2)
    router.route(when=m.attribute("tenant").is_in("acme", "globex") & ~m.body("test").exists())
    router.route(when=(m.topic() == "orders") | m.message_type().startswith("orders."))

Comparisons follow the types compared. Two texts compare as text, ordering included: ``"007"`` is
not ``"7"`` (as SNS filter policies match strings exactly), and ``"10" < "9"``. A number on either
side compares by value, text that reads as a number included: ``m.header("version") >= 2`` matches
a header ``"10"``, and ``m.attribute("version") == 1`` an attribute ``"1.0"``. Compare with a number
for numeric order. A boolean equals only a boolean or its text (``"true"``) and orders only among
booleans.

Parenthesize comparisons when combining them: ``&`` and ``|`` bind tighter than ``==``. Python's
``and``, ``or`` and ``not`` cannot combine matchers: they raise :class:`TypeError`, as does testing a
matcher or a field for truth (``if matcher:``).
Any callable ``(Message) -> bool`` is accepted wherever a matcher is expected.
"""

from __future__ import annotations

import operator
import re
from collections.abc import Callable
from decimal import Decimal
from typing import TYPE_CHECKING, Any, ClassVar

from fanferro.errors import DecodeError

if TYPE_CHECKING:
    from fanferro.messages import Message

__all__ = [
    "MISSING",
    "Field",
    "Matcher",
    "all_of",
    "any_of",
    "as_matcher",
    "attribute",
    "body",
    "content_type",
    "envelope",
    "group_id",
    "header",
    "message_type",
    "predicate",
    "source",
    "subject",
    "topic",
]


class _Missing:
    def __repr__(self) -> str:
        return "MISSING"

    def __bool__(self) -> bool:
        return False


MISSING: Any = _Missing()
"""Returned by field getters when the field is absent."""

_NOT_A_BOOL = (
    "combine matchers with &, | and ~ (parenthesize comparisons), not with and, or and not: "
    "a matcher has no truth value; call it with a message to evaluate it"
)

type MessagePredicate = Callable[[Message[Any]], bool]


class Matcher:
    """A named predicate over a message. Combine with ``&``, ``|`` and ``~``."""

    __slots__ = ("_description", "_predicate")

    def __init__(self, predicate: MessagePredicate, description: str) -> None:
        self._predicate = predicate
        self._description = description

    def __call__(self, message: Message[Any]) -> bool:
        """Evaluates the matcher."""
        return bool(self._predicate(message))

    def __and__(self, other: Matcher | MessagePredicate) -> Matcher:
        right = as_matcher(other)
        return Matcher(lambda message: self(message) and right(message), f"({self} & {right})")

    def __or__(self, other: Matcher | MessagePredicate) -> Matcher:
        right = as_matcher(other)
        return Matcher(lambda message: self(message) or right(message), f"({self} | {right})")

    def __invert__(self) -> Matcher:
        return Matcher(lambda message: not self(message), f"~{self}")

    def __bool__(self) -> bool:
        # ``a and b`` would silently be ``b`` and ``a or b`` would be ``a``.
        raise TypeError(_NOT_A_BOOL)

    def __repr__(self) -> str:
        return self._description


def as_matcher(value: Matcher | MessagePredicate) -> Matcher:
    """Wraps a plain callable into a :class:`Matcher`."""
    if isinstance(value, Matcher):
        return value
    if not callable(value):
        raise TypeError(f"expected a matcher or a callable, got {type(value).__name__}")
    return Matcher(value, getattr(value, "__qualname__", repr(value)))


def _coerce_equal(left: Any, right: Any) -> bool:
    if left is MISSING:
        return False
    try:
        return _equal(left, right)
    except (ArithmeticError, ValueError):  # a signaling NaN equals nothing; nor does an int too long for str()
        return False


def _equal(left: Any, right: Any) -> bool:
    if isinstance(left, bool) != isinstance(right, bool):
        # A boolean equals its text ("true", as boolean attributes are sent), not the number 1
        # (or 0), which Python's True == 1 would make it.
        return (
            isinstance(left, str | bool) and isinstance(right, str | bool) and str(left).lower() == str(right).lower()
        )
    if left == right:
        return True
    numeric = (int, float, Decimal)
    if (
        isinstance(left, numeric)
        and isinstance(right, numeric)
        and not isinstance(left, bool)
        and not isinstance(right, bool)
    ):
        # By value, as the ordering comparisons: Number attributes are Decimals, and
        # Decimal("0.1") == 0.1 is false in Python (the float is not exactly 0.1).
        return bool(_number(left) == _number(right))
    if isinstance(left, str) and isinstance(right, numeric):
        # By text, or by value like the ordering comparisons: "1.0" == 1, as "1.0" <= 1 <= "1.0".
        return left == str(right) or bool(_number(left) == _number(right))
    if isinstance(right, str) and isinstance(left, numeric):
        return str(left) == right or bool(_number(left) == _number(right))
    return False


def _number(value: Any) -> Any:
    if isinstance(value, str):
        try:
            return Decimal(value)
        except ArithmeticError:
            return value
    if isinstance(value, float):
        return Decimal(repr(value))
    return value


def _compare(op: Callable[[Any, Any], bool]) -> Callable[[Any, Any], bool]:
    def compare(left: Any, right: Any) -> bool:
        if left is MISSING or left is None or isinstance(left, bool) != isinstance(right, bool):
            return False  # booleans order only among themselves: True is not the number 1
        if isinstance(left, str) and isinstance(right, str):
            # Two texts order as text, as they compare equal only as written: by value, "1" <= "1."
            # and "1" >= "1." matched while "1" == "1." did not, and "007" would sort as "7".
            return op(left, right)
        try:
            return bool(op(_number(left), _number(right)))
        except (TypeError, ArithmeticError):  # incomparable types, NaN (decimal.InvalidOperation)
            return False

    return compare


class Field:
    """A message field; comparisons produce :class:`Matcher` objects.

    Two texts compare as text (``"10" < "9"``); a number on either side compares by value, text
    that reads as a number included (``"10" > 9``).
    """

    __slots__ = ("_description", "_getter")
    __hash__: ClassVar[None] = None  # type: ignore[assignment] - == builds matchers

    def __init__(self, getter: Callable[[Message[Any]], Any], description: str) -> None:
        self._getter = getter
        self._description = description

    def value(self, message: Message[Any]) -> Any:
        """The field value (or :data:`MISSING`)."""
        try:
            return self._getter(message)
        except (KeyError, IndexError, TypeError, ValueError, DecodeError):
            return MISSING

    def _matcher(self, test: Callable[[Any], bool], description: str) -> Matcher:
        return Matcher(lambda message: test(self.value(message)), f"{self._description} {description}")

    def __eq__(self, other: object) -> Matcher:  # type: ignore[override]
        return self._matcher(lambda value: _coerce_equal(value, other), f"== {other!r}")

    def __ne__(self, other: object) -> Matcher:  # type: ignore[override]
        return self._matcher(lambda value: value is not MISSING and not _coerce_equal(value, other), f"!= {other!r}")

    def __lt__(self, other: Any) -> Matcher:
        return self._matcher(lambda value: _compare(operator.lt)(value, other), f"< {other!r}")

    def __le__(self, other: Any) -> Matcher:
        return self._matcher(lambda value: _compare(operator.le)(value, other), f"<= {other!r}")

    def __gt__(self, other: Any) -> Matcher:
        return self._matcher(lambda value: _compare(operator.gt)(value, other), f"> {other!r}")

    def __ge__(self, other: Any) -> Matcher:
        return self._matcher(lambda value: _compare(operator.ge)(value, other), f">= {other!r}")

    def is_in(self, *values: Any) -> Matcher:
        """The value equals one of ``values``."""
        return self._matcher(lambda value: any(_coerce_equal(value, v) for v in values), f"in {values!r}")

    def exists(self) -> Matcher:
        """The field is present."""
        return self._matcher(lambda value: value is not MISSING and value is not None, "exists")

    def missing(self) -> Matcher:
        """The field is absent."""
        return self._matcher(lambda value: value is MISSING or value is None, "is missing")

    def startswith(self, prefix: str) -> Matcher:
        """The (text) value starts with ``prefix``."""
        return self._matcher(
            lambda value: isinstance(value, str) and value.startswith(prefix), f"startswith {prefix!r}"
        )

    def endswith(self, suffix: str) -> Matcher:
        """The (text) value ends with ``suffix``."""
        return self._matcher(lambda value: isinstance(value, str) and value.endswith(suffix), f"endswith {suffix!r}")

    def contains(self, item: Any) -> Matcher:
        """The value (text, list or mapping) contains ``item``."""

        def test(value: Any) -> bool:
            try:
                return value is not MISSING and value is not None and item in value
            except (TypeError, ValueError, ArithmeticError):  # `300 in b"..."`, signaling NaNs
                return False

        return self._matcher(test, f"contains {item!r}")

    def matches(self, pattern: str | re.Pattern[str]) -> Matcher:
        """The (text) value matches the regular expression (``re.search``)."""
        compiled = re.compile(pattern) if isinstance(pattern, str) else pattern
        return self._matcher(
            lambda value: isinstance(value, str) and compiled.search(value) is not None, f"matches {compiled.pattern!r}"
        )

    def test(self, function: Callable[[Any], bool], description: str = "satisfies predicate") -> Matcher:
        """A custom test on the value."""
        return self._matcher(lambda value: value is not MISSING and bool(function(value)), description)

    def __bool__(self) -> bool:
        raise TypeError(_NOT_A_BOOL)

    def __repr__(self) -> str:
        return self._description


def attribute(name: str) -> Field:
    """A message attribute (``str``, ``int``/``Decimal`` for numbers, ``bytes`` for binary)."""
    return Field(lambda message: message.attribute(name, MISSING), f"attribute({name!r})")


def header(name: str) -> Field:
    """An envelope header (CloudEvents extension), falling back to the attribute of the same name."""

    def get(message: Message[Any]) -> Any:
        headers = message.headers
        if name in headers:
            return headers[name]
        return message.attribute(name, MISSING)

    return Field(get, f"header({name!r})")


def body(path: str) -> Field:
    """A field of a JSON body by dotted path (``"order.items.0.sku"``); ``""`` is the whole body."""
    parts = [part for part in path.split(".") if part]

    def get(message: Message[Any]) -> Any:
        value: Any = message.json()
        for part in parts:
            if isinstance(value, list):
                value = value[int(part)]
            elif isinstance(value, dict):
                if part not in value:
                    return MISSING
                value = value[part]
            else:
                return MISSING
        return value

    return Field(get, f"body({path!r})")


def message_type() -> Field:
    """The message type (envelope ``type`` or the ``fanferro.type`` attribute)."""
    return Field(lambda message: message.type if message.type is not None else MISSING, "message_type()")


def content_type() -> Field:
    """The body media type without parameters (``application/json``)."""

    def get(message: Message[Any]) -> Any:
        value = message.content_type
        return value.split(";", 1)[0].strip().lower() if value else MISSING

    return Field(get, "content_type()")


def source() -> Field:
    """The CloudEvents ``source``."""
    return Field(lambda message: message.source if message.source is not None else MISSING, "source()")


def subject() -> Field:
    """The CloudEvents ``subject``."""
    return Field(lambda message: message.subject if message.subject is not None else MISSING, "subject()")


def envelope() -> Field:
    """The envelope name (``cloudevents``, ``cloudevents-protobuf``, ``raw`` or a custom one)."""
    return Field(lambda message: message.envelope, "envelope()")


def group_id() -> Field:
    """The FIFO message group id."""
    return Field(lambda message: message.group_id if message.group_id is not None else MISSING, "group_id()")


def _is_topic(value: Any, topic: object) -> bool:
    """Whether the topic ARN ``value`` is ``topic``, given as an ARN or as the topic's name."""
    return isinstance(value, str) and (value == topic or value.rsplit(":", 1)[-1] == topic)


class _TopicField(Field):
    """Topic ARN; ``==``, ``!=`` and ``is_in`` also accept bare topic names."""

    def __eq__(self, other: object) -> Matcher:  # type: ignore[override]
        return self._matcher(lambda value: _is_topic(value, other), f"== {other!r}")

    def __ne__(self, other: object) -> Matcher:  # type: ignore[override]
        return self._matcher(lambda value: value is not MISSING and not _is_topic(value, other), f"!= {other!r}")

    def is_in(self, *values: Any) -> Matcher:
        """The topic is one of ``values`` (ARNs or names)."""
        return self._matcher(lambda value: any(_is_topic(value, topic) for topic in values), f"in {values!r}")


def topic() -> Field:
    """The SNS topic ARN the message was published to.

    ``== "name"``, ``!= "name"`` and ``.is_in("name", ...)`` match the topic's AWS name too, which
    includes a ``topic_prefix``: compare with ``topic.name`` of the declared topic.

    The name matches a topic of that name in any account: compare the whole ARN where that matters.
    SNS does not sign the notifications of FIFO topics, so whoever may send to the queue, or publish
    to a topic it subscribes to with raw delivery, can write one that names any FIFO topic
    (:attr:`Message.topic_verified <fanferro.Message.topic_verified>` is ``False``).
    """
    return _TopicField(lambda message: message.topic_arn if message.topic_arn is not None else MISSING, "topic()")


def predicate(function: MessagePredicate, description: str | None = None) -> Matcher:
    """A matcher from any ``(Message) -> bool`` function."""
    return Matcher(function, description or getattr(function, "__qualname__", "predicate"))


def any_of(*matchers: Matcher | MessagePredicate) -> Matcher:
    """True when any matcher is true."""
    items = [as_matcher(m) for m in matchers]
    return Matcher(lambda message: any(m(message) for m in items), f"any_of({', '.join(map(repr, items))})")


def all_of(*matchers: Matcher | MessagePredicate) -> Matcher:
    """True when every matcher is true."""
    items = [as_matcher(m) for m in matchers]
    return Matcher(lambda message: all(m(message) for m in items), f"all_of({', '.join(map(repr, items))})")
