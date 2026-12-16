"""Property-based tests of matchers and routing on generated messages.

Matchers combine like the boolean operations they stand for, never raise for a message whatever
its body, attributes and headers, and a router picks the first route that accepts a message in
the documented order: higher priority first, then registration order, default routes last.
"""

from __future__ import annotations

import dataclasses
import decimal
from typing import Any

from hypothesis import example, given, settings
from hypothesis import strategies as st

import fanferro
from fanferro import matchers as m
from fanferro.message_types import MessageTypes
from fanferro.testing import build_message
from tests.helpers import examples

_NAMES = st.sampled_from(["a", "b", "tenant", "n", "0", "x.y"])
_TEXT = st.text(max_size=6) | st.sampled_from(
    ["1", "1.", "1.0", "2", "-0", "1e2", "007", "7", "10", "9", "true", "false", "NaN", "acme"]
)
_NUMBERS = (
    st.integers(min_value=-(10**30), max_value=10**30)
    | st.floats(allow_nan=False, allow_infinity=False, width=32)
    | st.decimals(min_value=-(10**20), max_value=10**20, places=3)
    | st.sampled_from([0, 1, 2, -1, 0.5, decimal.Decimal("1.0"), decimal.Decimal("2.50")])
)
_ATTRIBUTE_VALUES = _TEXT | _NUMBERS | st.booleans() | st.binary(max_size=3)
_HEADER_VALUES = _TEXT | st.integers(min_value=-(2**63), max_value=2**63 - 1) | st.booleans()
_BODIES = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats(allow_nan=False) | _TEXT,
    lambda children: st.lists(children, max_size=3) | st.dictionaries(_NAMES, children, max_size=4),
    max_leaves=8,
)
_TYPES = st.none() | st.sampled_from(["orders.created", "orders.cancelled", "A", "B", "other"])


@st.composite
def messages(draw: st.DrawFn) -> fanferro.Message[Any]:
    body = draw(_BODIES)
    if isinstance(body, str) and draw(st.booleans()):
        body = body.encode()  # a binary body: body matchers find no JSON
    return build_message(
        body,
        type=draw(_TYPES),
        attributes=draw(st.dictionaries(_NAMES, _ATTRIBUTE_VALUES, max_size=3)),
        headers=draw(st.dictionaries(_NAMES, _HEADER_VALUES, max_size=3)),
        topic=draw(st.none() | st.sampled_from(["orders", "arn:aws:sns:eu-north-1:123456789012:orders", "other"])),
        group_id=draw(st.none() | st.sampled_from(["g1", "g2"])),
    )


_PATHS = st.lists(_NAMES, max_size=3).map(".".join)
_FIELDS = st.one_of(
    _NAMES.map(m.attribute),
    _NAMES.map(m.header),
    _PATHS.map(m.body),
    st.sampled_from([m.message_type(), m.content_type(), m.topic(), m.group_id(), m.envelope(), m.source()]),
)
_OPERANDS = _ATTRIBUTE_VALUES | st.none() | st.sampled_from(["orders", "orders.created", "application/json"])


def _comparison(field: m.Field, operation: str, operand: Any) -> m.Matcher:
    match operation:
        case "==":
            return field == operand
        case "!=":
            return field != operand
        case "<":
            return field < operand
        case "<=":
            return field <= operand
        case ">":
            return field > operand
        case ">=":
            return field >= operand
        case "is_in":
            return field.is_in(operand, "acme")
        case "exists":
            return field.exists()
        case "missing":
            return field.missing()
        case "contains":
            return field.contains(operand)
        case "startswith":
            return field.startswith(str(operand))
        case "matches":
            return field.matches(r"^\d+$")
        case _:
            raise AssertionError(operation)


_OPERATIONS = st.sampled_from(
    ["==", "!=", "<", "<=", ">", ">=", "is_in", "exists", "missing", "contains", "startswith", "matches"]
)
_COMPARISONS = st.builds(_comparison, _FIELDS, _OPERATIONS, _OPERANDS)


@settings(max_examples=examples(300), deadline=None)
@given(_COMPARISONS, _COMPARISONS, st.lists(_COMPARISONS, max_size=3), messages())
def test_matchers_combine_like_boolean_operations(
    a: m.Matcher, b: m.Matcher, more: list[m.Matcher], message: fanferro.Message[Any]
) -> None:
    # Evaluating a matcher never raises, whatever the message holds.
    left, right = a(message), b(message)
    assert isinstance(left, bool)
    assert (a & b)(message) == (left and right)
    assert (a | b)(message) == (left or right)
    assert (~a)(message) == (not left)
    assert (~(a & b))(message) == ((~a) | (~b))(message)
    assert (a & (lambda _: True))(message) == left
    everything = [a, b, *more]
    assert m.all_of(*everything)(message) == all(matcher(message) for matcher in everything)
    assert m.any_of(*everything)(message) == any(matcher(message) for matcher in everything)
    assert m.all_of()(message) is True
    assert m.any_of()(message) is False


@settings(max_examples=examples(300), deadline=None)
@given(_FIELDS, _OPERANDS, st.lists(_OPERANDS, max_size=3), messages())
@example(m.attribute("a"), "1.", [], build_message({}, attributes={"a": "1"}))  # issue #411
@example(m.attribute("a"), "7", [], build_message({}, attributes={"a": "007"}))
def test_field_comparisons_agree_with_each_other(
    field: m.Field, operand: Any, others: list[Any], message: fanferro.Message[Any]
) -> None:
    value = field.value(message)
    present = value is not m.MISSING
    equal = (field == operand)(message)
    assert (field != operand)(message) == (present and not equal)
    assert field.is_in(operand, *others)(message) == any((field == item)(message) for item in [operand, *others])
    assert field.exists()(message) == (not field.missing()(message))
    assert field.exists()(message) == (present and value is not None)
    less, more = (field < operand)(message), (field > operand)(message)
    at_most, at_least = (field <= operand)(message), (field >= operand)(message)
    assert not (less and at_least), "< and >= both matched"
    assert not (more and at_most), "> and <= both matched"
    assert not (less and more)
    if repr(field) == "topic()":
        return  # == also matches the topic's name, which orders apart from its ARN
    if less or more:
        assert not equal, f"{value!r} is ordered apart from {operand!r} but equal to it"
    if at_most and at_least:
        assert equal, f"{value!r} is neither below nor above {operand!r} but not equal to it"
    if equal and isinstance(value, bool) != isinstance(operand, bool):
        # A boolean equals only a boolean or its text ("true"), not the number 1 (or 0).
        other = operand if isinstance(value, bool) else value
        assert isinstance(other, str), f"{value!r} == {operand!r}"


def _topic_name(message: fanferro.Message[Any]) -> str | None:
    arn = message.topic_arn
    return None if arn is None else arn.rsplit(":", 1)[-1]


@settings(max_examples=examples(200), deadline=None)
@given(st.sampled_from(["orders", "other", "arn:aws:sns:eu-north-1:123456789012:orders"]), messages())
def test_topics_match_by_name_or_arn(topic: str, message: fanferro.Message[Any]) -> None:
    expected = message.topic_arn is not None and topic in (message.topic_arn, _topic_name(message))
    assert (m.topic() == topic)(message) == expected
    assert (m.topic() != topic)(message) == (message.topic_arn is not None and not expected)
    assert m.topic().is_in(topic, "nothing")(message) == expected


# -- routing --------------------------------------------------------------------------------------


@fanferro.message_type("A", "orders.created")
@dataclasses.dataclass
class A:
    pass


@fanferro.message_type("B")
@dataclasses.dataclass
class B:
    pass


async def _any_message(message: fanferro.Message[Any]) -> None: ...


async def _a(body: A) -> None: ...


async def _b(message: fanferro.Message[B]) -> None: ...


@dataclasses.dataclass(frozen=True)
class RouteSpec:
    """A route to register, and what it should accept."""

    message_type: type | str | None
    handler: str
    when: m.Matcher | None
    priority: int
    fallback: bool

    def accepts(self, message: fanferro.Message[Any]) -> bool:
        if self.fallback:
            return True
        names = {A: ("A", "orders.created"), B: ("B",)}
        if isinstance(self.message_type, type):
            accepted: tuple[str, ...] | None = names[self.message_type]
        elif isinstance(self.message_type, str):
            accepted = (self.message_type,)
        elif self.handler != "any" and self.when is None:
            # A typed handler without a type or a condition routes by its body type.
            accepted = names[A] if self.handler == "a" else names[B]
        else:
            accepted = None
        if accepted is not None and message.type not in accepted:
            return False
        return self.when is None or self.when(message)


_ROUTES = st.builds(
    RouteSpec,
    message_type=st.none() | st.sampled_from([A, B, "A", "B", "orders.created", "other"]),
    handler=st.sampled_from(["any", "a", "b"]),
    when=st.none() | _COMPARISONS,
    priority=st.integers(min_value=-2, max_value=2),
    fallback=st.booleans(),
).filter(
    # A typed handler of another class than its route's type fails registration: not generated.
    lambda spec: (
        spec.handler == "any"
        or (spec.message_type in (None, "A", "B", "orders.created", "other"))
        or (spec.message_type is (A if spec.handler == "a" else B))
    )
)

_HANDLERS = {"any": _any_message, "a": _a, "b": _b}


def _register(router: fanferro.Router, spec: RouteSpec) -> fanferro.Route:
    handler = _HANDLERS[spec.handler]
    if spec.fallback:
        return router.add(handler, fallback=True, priority=spec.priority)
    return router.add(handler, spec.message_type, when=spec.when, priority=spec.priority)


@settings(max_examples=examples(300), deadline=None)
@given(st.lists(_ROUTES, max_size=6), st.integers(min_value=0, max_value=6), st.lists(messages(), max_size=4))
def test_routers_pick_the_first_route_in_priority_and_registration_order(
    specs: list[RouteSpec], split: int, batch: list[fanferro.Message[Any]]
) -> None:
    # Some routes are registered on another router and included: they keep their order.
    router, other = fanferro.Router(), fanferro.Router()
    routes = [_register(router if index < split else other, spec) for index, spec in enumerate(specs)]
    router.include(other)
    types = MessageTypes()
    order = sorted(range(len(specs)), key=lambda index: (specs[index].fallback, -specs[index].priority, index))
    assert router.routes == [routes[index] for index in order]
    for message in batch:
        expected = next((routes[index] for index in order if specs[index].accepts(message)), None)
        assert router.resolve(message, types) is expected
