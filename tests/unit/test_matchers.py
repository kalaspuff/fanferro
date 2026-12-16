from __future__ import annotations

import re
from decimal import Decimal
from types import SimpleNamespace
from typing import Any

import pytest

import fanferro
from fanferro import matchers as m
from fanferro.testing import build_message


def message(**overrides: Any) -> fanferro.Message[Any]:
    options: dict[str, Any] = {
        "type": "orders.created",
        "attributes": {"tenant": "acme", "version": 2, "blob": b"\x01"},
        "headers": {"schema": "v3", "priority": 5, "replay": True},
    }
    options.update(overrides)
    return build_message({"order": {"status": "paid", "items": [{"sku": "a"}], "total": 12.5}}, **options)


def test_attributes() -> None:
    msg = message()
    assert (m.attribute("tenant") == "acme")(msg)
    assert (m.attribute("version") == 2)(msg)
    assert (m.attribute("version") == "2")(msg)
    assert (m.attribute("version") >= 2)(msg)
    assert not (m.attribute("version") > 2)(msg)
    assert (m.attribute("tenant").is_in("x", "acme"))(msg)
    assert (m.attribute("missing").missing())(msg)
    assert not (m.attribute("missing") == "x")(msg)
    assert not (m.attribute("missing") != "x")(msg)
    assert (m.attribute("tenant") != "other")(msg)
    assert (m.attribute("blob") == b"\x01")(msg)


def test_fractional_numbers_compare_by_value() -> None:
    # Number attributes arrive as Decimal, and Decimal("0.1") != 0.1 in Python: equality, is_in and
    # != missed what the ordering comparisons matched.
    from decimal import Decimal

    msg = message(attributes={"rate": 0.1, "price": Decimal("19.99"), "count": 3})
    assert (m.attribute("rate") == 0.1)(msg)
    assert not (m.attribute("rate") != 0.1)(msg)
    assert (m.attribute("rate") != 0.2)(msg)
    assert (m.attribute("rate").is_in(0.1, 0.2))(msg)
    assert (m.attribute("price") == 19.99)(msg)
    assert (m.attribute("price") == Decimal("19.990"))(msg)
    assert (m.attribute("count") == 3.0)(msg)
    assert not (m.attribute("count") == True)(msg)  # noqa: E712 - a boolean is not the number 1
    assert (m.body("order.total") == Decimal("12.5"))(msg)
    assert not (m.attribute("rate") == float("nan"))(msg)


def test_topics_match_by_name_or_arn() -> None:
    # `== "orders"` accepted the topic's name; `!=` and `is_in` compared the full ARN only, so
    # `m.topic() != "orders"` matched messages from orders and `is_in("orders")` never matched.
    orders: Any = SimpleNamespace(topic_arn="arn:aws:sns:us-east-1:123456789012:orders")
    returns: Any = SimpleNamespace(topic_arn="arn:aws:sns:us-east-1:123456789012:returns")
    direct: Any = SimpleNamespace(topic_arn=None)  # sent to the queue, not through SNS
    assert (m.topic() == "orders")(orders)
    assert not (m.topic() == "orders")(returns)
    assert not (m.topic() != "orders")(orders)
    assert (m.topic() != "orders")(returns)
    assert (m.topic().is_in("orders", "payments"))(orders)
    assert not (m.topic().is_in("payments"))(orders)
    assert (m.topic() == orders.topic_arn)(orders)
    assert (m.topic().is_in(orders.topic_arn))(orders)
    assert not (m.topic() == "orders")(direct)
    assert not (m.topic() != "orders")(direct)
    assert not (m.topic().is_in("orders"))(direct)


def test_headers_body_and_type() -> None:
    msg = message()
    assert (m.header("schema") == "v3")(msg)
    assert (m.header("priority") > 3)(msg)
    assert (m.header("replay") == "true")(msg)
    assert (m.header("tenant") == "acme")(msg), "falls back to attributes"
    assert (m.body("order.status") == "paid")(msg)
    assert (m.body("order.items.0.sku") == "a")(msg)
    assert (m.body("order.total") < 20)(msg)
    assert (m.body("order.nothing").missing())(msg)
    assert (m.body("order.items.5.sku").missing())(msg)
    assert (m.message_type() == "orders.created")(msg)
    assert (m.message_type().startswith("orders."))(msg)
    assert (m.message_type().matches(r"created$"))(msg)
    assert (m.content_type() == "application/json")(msg)
    assert (m.envelope() == "test")(msg)
    assert (m.body("order").contains("status"))(msg)


def test_combinators() -> None:
    msg = message()
    both = (m.attribute("tenant") == "acme") & (m.header("schema") == "v3")
    either = (m.attribute("tenant") == "x") | (m.header("schema") == "v3")
    assert both(msg)
    assert either(msg)
    assert not (~both)(msg)
    assert m.any_of(lambda _: False, m.attribute("tenant") == "acme")(msg)
    assert not m.all_of(lambda _: True, m.attribute("tenant") == "x")(msg)
    assert m.predicate(lambda msg: msg.type == "orders.created", "is created")(msg)
    assert "tenant" in repr(both)


def test_body_on_non_json() -> None:
    msg = build_message(b"\x00binary")
    assert not (m.body("a") == 1)(msg)


def test_invalid_matcher() -> None:
    with pytest.raises(TypeError):
        m.as_matcher(42)  # type: ignore[arg-type]


def test_comparisons_with_nan_values_do_not_match() -> None:
    # Values from other producers can be "NaN": comparisons must not match rather than raise
    # (an exception while routing would fail the message).
    msg = build_message({"score": "NaN", "ratio": float("nan")}, attributes={"score": "nan"})
    for field in (m.attribute("score"), m.body("score"), m.body("ratio")):
        assert not (field > 1)(msg)
        assert not (field <= 1)(msg)
        assert not (field == 1)(msg)
    assert (m.attribute("score") == "nan")(msg)


def test_booleans_are_not_the_numbers_one_and_zero() -> None:
    # Python's True == 1 and False == 0 made `== True` match the number 1, `== False` the number 0
    # and a header `true` compare as 1 (`>= 1`).
    msg = build_message({"flag": True, "count": 1}, attributes={"one": 1, "zero": 0}, headers={"replay": True})
    for field in (m.attribute("one"), m.body("count")):
        assert not (field == True)(msg)  # noqa: E712
        assert (field != True)(msg)  # noqa: E712
        assert not field.is_in(True)(msg)
    assert not (m.attribute("zero") == False)(msg)  # noqa: E712
    for field in (m.body("flag"), m.header("replay")):
        assert not (field == 1)(msg)
        assert not (field >= 1)(msg)
        assert not (field > 0)(msg)
        assert (field == True)(msg)  # noqa: E712
        assert (field == "true")(msg)


def test_numbers_in_text_equal_numbers_by_value() -> None:
    # "1.0" <= 1 and "1.0" >= 1 matched (by value), but "1.0" == 1 did not (by text).
    msg = build_message({"total": "2.50"}, attributes={"version": "1.0", "count": 2}, headers={"n": "00"})
    assert (m.attribute("version") == 1)(msg)
    assert not (m.attribute("version") != 1)(msg)
    assert (m.body("total") == Decimal("2.5"))(msg)
    assert (m.body("total") == 2.5)(msg)
    assert (m.header("n") == 0)(msg)
    assert (m.attribute("count") == "2.0")(msg)
    assert not (m.attribute("version") == 2)(msg)
    assert not (m.attribute("count") == "two")(msg)


def test_matchers_do_not_raise_for_any_value() -> None:
    # A Number attribute "sNaN" (a signaling NaN) raised decimal.InvalidOperation from ==, and
    # contains() on a Binary attribute raised ValueError for an int beyond a byte.
    msg = build_message({}, attributes={"score": Decimal("sNaN"), "blob": b"\x01"})
    assert not (m.attribute("score") == 1)(msg)
    assert (m.attribute("score") != 1)(msg)
    assert not m.attribute("score").is_in(1, "x")(msg)
    assert not m.attribute("blob").contains(300)(msg)
    assert m.attribute("blob").contains(1)(msg)


NO_TRUTH_VALUE = re.escape("combine matchers with &, | and ~")


@pytest.mark.parametrize(
    "matcher",
    [
        m.attribute("tenant") == "acme",
        m.body("order.status").exists(),
        m.message_type().startswith("orders."),
        m.topic() == "orders",
        m.predicate(lambda message: True),
        (m.attribute("tenant") == "acme") & m.attribute("region").exists(),
        ~(m.topic() == "orders"),
        m.any_of(m.attribute("tenant") == "acme"),
    ],
    ids=repr,
)
def test_matchers_have_no_truth_value(matcher: m.Matcher) -> None:
    # `a and b` would silently be `b`, `a or b` would be `a`: the other condition was dropped.
    other = m.attribute("region").exists()
    with pytest.raises(TypeError, match=NO_TRUTH_VALUE):
        _ = matcher and other
    with pytest.raises(TypeError, match=NO_TRUTH_VALUE):
        _ = matcher or other
    with pytest.raises(TypeError, match=NO_TRUTH_VALUE):
        _ = not matcher
    with pytest.raises(TypeError, match=NO_TRUTH_VALUE):
        bool(matcher)  # as `if matcher:`
    # The operators still work and evaluate.
    assert isinstance(matcher & other, m.Matcher)
    assert isinstance(matcher | other, m.Matcher)
    assert isinstance(~matcher, m.Matcher)


@pytest.mark.parametrize("field", [m.attribute("tenant"), m.body("order"), m.message_type(), m.topic()], ids=repr)
def test_fields_have_no_truth_value(field: m.Field) -> None:
    with pytest.raises(TypeError, match=NO_TRUTH_VALUE):
        _ = field and m.attribute("region").exists()
    with pytest.raises(TypeError, match=NO_TRUTH_VALUE):
        _ = not field


def test_text_compares_with_text_as_text() -> None:
    # Numbers in text equal numbers by value, but two texts are compared (and ordered) as written.
    msg = build_message({"version": "1.0"}, attributes={"version": "1.0"}, headers={"version": "1.0"})
    for field in (m.attribute("version"), m.header("version"), m.body("version")):
        assert not (field == "1")(msg)
        assert (field != "1")(msg)
        assert not field.is_in("1", "1.00")(msg)
        assert (field == "1.0")(msg)
        assert (field == 1)(msg)
        assert (field > "1")(msg)
        assert not (field <= "1")(msg)
        assert (field < "1.00")(msg)


def test_two_texts_order_as_text_like_they_compare_equal() -> None:
    # Issue #411: two texts ordered by value but compared equal as written, so "1" against "1."
    # (and "007" against "7") matched <= and >= but not ==. They order as text now.
    msg = build_message({"id": "007"}, attributes={"a": "1", "id": "007", "v": "10"}, headers={"v": "10"})
    for field, operand in ((m.attribute("a"), "1."), (m.attribute("id"), "7"), (m.body("id"), "7")):
        assert not (field == operand)(msg)
        assert (field != operand)(msg)
        assert (field < operand)(msg)
        assert (field <= operand)(msg)
        assert not (field > operand)(msg)
        assert not (field >= operand)(msg)
    assert not (m.attribute("id") == "7")(msg)
    for field in (m.attribute("v"), m.header("v")):
        assert (field < "9")(msg)  # text order
        assert not (field >= "9")(msg)
        assert (field > 9)(msg)  # a number operand compares by value
        assert (field >= 10)(msg)
        assert (field == 10)(msg)
        assert not (field < 9)(msg)
    assert (m.attribute("a") == 1.0)(msg)
    assert (m.attribute("a") <= 1)(msg)
    assert (m.attribute("a") >= 1)(msg)
    assert (m.attribute("id") == 7)(msg)


def test_number_values_compare_by_value_with_text() -> None:
    # A number on either side compares by value: a Number attribute 10 is above the text "9".
    msg = build_message({"n": 10}, attributes={"n": 10})
    for field in (m.attribute("n"), m.body("n")):
        assert (field > "9")(msg)
        assert (field == "10.0")(msg)
        assert (field >= "10.0")(msg)
        assert (field <= "10.0")(msg)
        assert not (field < "9")(msg)


def test_startswith_and_endswith_match_only_text_with_that_affix() -> None:
    msg = message()
    assert (m.message_type().endswith(".created"))(msg)
    assert not (m.message_type().endswith(".cancelled"))(msg)
    assert not (m.message_type().startswith("payments."))(msg)
    assert not (m.header("priority").endswith("5"))(msg)
    assert not (m.header("priority").startswith("5"))(msg)
    assert not (m.header("missing").endswith(""))(msg)


def test_custom_tests_see_present_values_only() -> None:
    msg = message()
    seen: list[object] = []

    def is_five(value: object) -> bool:
        seen.append(value)
        return value == 5

    assert (m.header("priority").test(is_five))(msg)
    assert not (m.header("schema").test(is_five))(msg)
    assert not (m.header("missing").test(lambda _value: True))(msg)
    assert seen == [5, "v3"]
    assert repr(m.header("priority").test(is_five, "is five")) == "header('priority') is five"


def test_cloudevents_fields_match_their_values_and_are_missing_when_absent() -> None:
    present: Any = SimpleNamespace(source="/orders", subject="order-1", group_id="tenant-a")
    absent: Any = SimpleNamespace(source=None, subject=None, group_id=None)
    for field, value in ((m.source(), "/orders"), (m.subject(), "order-1"), (m.group_id(), "tenant-a")):
        assert (field == value)(present)
        assert not (field.missing())(present)
        assert (field.missing())(absent)
        assert not (field == value)(absent)


def test_missing_is_falsy() -> None:
    assert not m.MISSING
    assert bool(m.MISSING) is False
