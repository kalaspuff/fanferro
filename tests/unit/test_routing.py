from __future__ import annotations

import asyncio
import dataclasses
import functools
import typing
from typing import Any

import pydantic
import pytest

import fanferro
from fanferro import matchers as m
from fanferro.message_types import MessageTypes
from fanferro.routing import AnyHandler
from fanferro.testing import build_message


@fanferro.message_type("orders.created.v1", "orders.created")
@dataclasses.dataclass
class Created:
    id: int


@dataclasses.dataclass
class Cancelled:
    id: int


async def on_created(order: Created) -> None: ...


async def on_cancelled(message: fanferro.Message[Cancelled]) -> None: ...


async def on_any(message: fanferro.Message) -> None:  # type: ignore[type-arg]
    ...


async def on_unannotated(message) -> None:  # type: ignore[no-untyped-def]
    ...


@pytest.fixture
def types() -> MessageTypes:
    return MessageTypes()


def test_handler_inspection() -> None:
    from fanferro.routing import inspect_handler

    assert inspect_handler(on_created) == (Created, False)
    assert inspect_handler(on_cancelled) == (Cancelled, True)
    assert inspect_handler(on_any) == (Any, True)
    assert inspect_handler(on_unannotated) == (Any, True)


async def created_with(order: Created, db: list[Any]) -> None:
    db.append(order)


async def cancelled_with(db: list[Any], message: fanferro.Message[Cancelled], *, audit: bool = False) -> None:
    db.append((message.body, audit))


def test_partial_handlers(types: MessageTypes) -> None:
    # The signature of a partial's __call__ is (*args, **keywords): partials were refused as
    # handlers that do not accept the message.
    from fanferro.routing import inspect_handler

    db: list[Any] = []
    keyword = functools.partial(created_with, db=db)
    positional = functools.partial(cancelled_with, db)
    nested = functools.partial(functools.partial(cancelled_with, db), audit=True)
    assert inspect_handler(keyword) == (Created, False)
    assert inspect_handler(positional) == (Cancelled, True)
    assert inspect_handler(nested) == (Cancelled, True)
    router = fanferro.Router()
    created_route = router.add(keyword)
    cancelled_route = router.add(nested)
    assert created_route.name == "created_with"
    assert cancelled_route.name == "cancelled_with"
    assert router.resolve(build_message(Created(1)), types) is created_route
    assert router.resolve(build_message(Cancelled(2)), types) is cancelled_route
    asyncio.run(created_route.invoke(build_message(Created(1))))
    asyncio.run(cancelled_route.invoke(build_message(Cancelled(2))))
    assert db == [Created(1), (Cancelled(2), True)]
    with pytest.raises(fanferro.RoutingError, match="created_with must accept the message"):
        router.add(functools.partial(created_with, Created(1), db))


def test_invalid_handlers() -> None:
    router = fanferro.Router()

    def sync_handler(message: fanferro.Message[Any]) -> None: ...

    async def no_args() -> None: ...

    with pytest.raises(fanferro.RoutingError, match="async"):
        router.add(sync_handler)  # type: ignore[arg-type]
    with pytest.raises(fanferro.RoutingError, match="first argument"):
        router.add(no_args)


def test_type_routing(types: MessageTypes) -> None:
    router = fanferro.Router()
    router.route()(on_created)
    router.route(Cancelled)(on_cancelled)
    assert router.resolve(build_message(Created(1)), types).handler is on_created  # type: ignore[union-attr]
    legacy = build_message({"id": 1}, type="orders.created")
    assert router.resolve(legacy, types).handler is on_created  # type: ignore[union-attr]
    assert router.resolve(build_message(Cancelled(1)), types).handler is on_cancelled  # type: ignore[union-attr]
    assert router.resolve(build_message({"x": 1}, type="unknown"), types) is None


async def on_any_message(message: fanferro.Message[Any]) -> None: ...


async def on_any_body(body: Any) -> None: ...


async def on_object_body(body: object) -> None: ...


@pytest.mark.parametrize("handler", [on_any, on_any_message, on_unannotated, on_any_body, on_object_body])
def test_routes_without_a_message_type_for_untyped_handlers_match_every_message(
    handler: AnyHandler, types: MessageTypes
) -> None:
    # Regression test for #176: these routes took typing.Any as their message type and matched nothing.
    decorated, routed, added = fanferro.Router(), fanferro.Router(), fanferro.Router()
    decorated.route(handler)
    routed.route()(handler)
    added.add(handler)
    for router in (decorated, routed, added):
        assert router.routes[0].message_type is None
        for message in (build_message(Created(1)), build_message({"x": 1}, type="unknown"), build_message(b"raw")):
            assert router.resolve(message, types) is router.routes[0]


def test_matchers_priorities_and_default(types: MessageTypes) -> None:
    router = fanferro.Router()

    @router.route(when=m.attribute("version") == "2")
    async def v2(message: fanferro.Message[Any]) -> None: ...

    @router.route(when=m.attribute("version").exists(), priority=10)
    async def any_version(message: fanferro.Message[Any]) -> None: ...

    @router.default
    async def fallback(message: fanferro.Message[Any]) -> None: ...

    assert router.resolve(build_message({}, attributes={"version": "2"}), types).handler is any_version  # type: ignore[union-attr]
    assert router.resolve(build_message({}), types).handler is fallback  # type: ignore[union-attr]
    assert [route.name for route in router.routes][-1].endswith("fallback")


def test_include_and_invoke(types: MessageTypes) -> None:
    calls: list[Any] = []
    inner = fanferro.Router()

    @inner.route(Created)
    async def created(order: Created) -> None:
        calls.append(order)

    outer = fanferro.Router()
    outer.include(inner)
    assert len(outer) == 1
    message = build_message(Created(5))
    route = outer.resolve(message, types)
    assert route is not None
    asyncio.run(route.invoke(message))
    assert calls == [Created(5)]


def test_message_types_registry() -> None:
    types = MessageTypes()
    assert types.name_of(Created) == "orders.created.v1"
    assert types.names_of(Created) == ("orders.created.v1", "orders.created")
    assert types.name_of(Cancelled(1)) == "Cancelled"
    assert types.names_of(Cancelled) == ("Cancelled",)
    types.register(Cancelled, "orders.cancelled", "orders.cancel")
    assert types.name_of(Cancelled) == "orders.cancelled"
    assert types.names_of(Cancelled) == ("orders.cancelled", "orders.cancel"), "registering refreshes cached names"
    assert types.class_for("orders.cancel") is Cancelled
    assert MessageTypes(naming=lambda cls: f"x.{cls.__name__}").name_of(Cancelled) == "x.Cancelled"


@fanferro.message_type("tests.routing.funds_deposited.v1")
class FundsDeposited(pydantic.BaseModel):
    account_id: str
    amount_cents: int


@fanferro.message_type("tests.routing.funds_withdrawn.v1")
class FundsWithdrawn(pydantic.BaseModel):
    account_id: str
    amount_cents: int


async def on_funds(message: fanferro.Message[FundsDeposited | FundsWithdrawn]) -> None: ...


async def on_funds_body(event: FundsDeposited | FundsWithdrawn | None) -> None: ...


async def on_model(event: pydantic.BaseModel) -> None: ...


async def on_bytes(message: fanferro.Message[bytes]) -> None: ...


class FundsDict(typing.TypedDict):
    account_id: str


class HasAccount(typing.Protocol):
    account_id: str


async def on_typed_dict(event: FundsDict) -> None: ...


async def on_protocol(message: fanferro.Message[HasAccount]) -> None: ...


async def test_a_routes_type_decides_the_body_type_when_the_handler_takes_a_supertype() -> None:
    # A handler of a union registered for each member decoded every body into the union, and
    # pydantic took its first member that validates: withdrawals arrived as deposits.
    from fanferro.routing import inspect_handler

    assert inspect_handler(on_funds, FundsWithdrawn) == (FundsWithdrawn, True)
    assert inspect_handler(on_funds_body, FundsWithdrawn) == (FundsWithdrawn, False)
    assert inspect_handler(on_model, FundsWithdrawn) == (FundsWithdrawn, False)
    assert inspect_handler(on_any_message, FundsWithdrawn) == (FundsWithdrawn, True)
    assert inspect_handler(on_bytes, FundsWithdrawn) == (bytes, True)  # asks for the raw body
    assert inspect_handler(on_funds) == (FundsDeposited | FundsWithdrawn, True)  # no route type
    # Classes issubclass() refuses keep the handler's annotation, as before.
    assert inspect_handler(on_typed_dict, FundsWithdrawn) == (FundsDict, False)
    assert inspect_handler(on_protocol, FundsWithdrawn) == (HasAccount, True)
    fanferro.Router().route(FundsWithdrawn)(on_typed_dict)  # type: ignore[arg-type]

    seen: list[object] = []

    async def record(message: fanferro.Message[FundsDeposited | FundsWithdrawn]) -> None:
        seen.append(message.body)

    router = fanferro.Router()
    router.route(FundsDeposited)(record)
    router.route(FundsWithdrawn)(record)
    await fanferro.testing.dispatch(router, FundsWithdrawn(account_id="a", amount_cents=2500))
    await fanferro.testing.dispatch(router, FundsDeposited(account_id="a", amount_cents=100))
    assert [type(body) for body in seen] == [FundsWithdrawn, FundsDeposited]


def test_unresolvable_hints_of_a_closure_say_how_to_annotate_it() -> None:
    def make[E: (Created, Cancelled)]() -> Any:
        async def handle(message: fanferro.Message[E]) -> None: ...

        return handle

    with pytest.raises(fanferro.RoutingError, match="a closure's own type parameters cannot be resolved"):
        fanferro.Router().route(Created)(make())


async def on_annotated_funds(
    message: fanferro.Message[typing.Annotated[FundsDeposited | FundsWithdrawn, "funds"]],
) -> None: ...


async def on_plain_dict(event: dict) -> None:  # type: ignore[type-arg]
    ...


def test_annotated_handlers_keep_their_metadata_and_admit_the_routes_type() -> None:
    # The metadata reaches the codec (pydantic reads discriminators and constraints from it); a
    # route's type is looked up in the annotated type, not in its metadata.
    from fanferro.routing import inspect_handler

    annotated = typing.Annotated[FundsDeposited | FundsWithdrawn, "funds"]
    assert inspect_handler(on_annotated_funds) == (annotated, True)
    assert inspect_handler(on_annotated_funds, FundsWithdrawn) == (FundsWithdrawn, True)


def test_a_handler_of_a_builtin_type_keeps_it_for_a_subclass_route() -> None:
    # A TypedDict is a dict subclass at runtime: a handler that asks for a plain dict gets one.
    from fanferro.routing import inspect_handler

    assert inspect_handler(on_plain_dict, FundsDict) == (dict, False)


def test_callable_objects_are_routed_by_their_call_signature() -> None:
    class Handler:
        label: str = "handler"

        async def __call__(self, order: Created) -> None: ...

    router = fanferro.Router()
    route = router.add(Handler())
    assert (route.body_type, route.pass_message, route.message_type) == (Created, False, Created)


def test_routes_without_a_priority_come_after_those_with_a_higher_one() -> None:
    async def first(message: fanferro.Message[Any]) -> None: ...

    async def second(message: fanferro.Message[Any]) -> None: ...

    async def third(message: fanferro.Message[Any]) -> None: ...

    async def fourth(message: fanferro.Message[Any]) -> None: ...

    router = fanferro.Router()
    router.add(first)
    router.add(second, priority=1)
    router.route()(third)
    router.route(priority=1)(fourth)
    assert [route.handler for route in router.routes] == [second, fourth, first, third]
    assert [route.priority for route in router.routes] == [1, 1, 0, 0]


def test_routes_are_frozen_and_default_to_no_priority_or_fallback() -> None:
    route = fanferro.Route(handler=on_created, body_type=Created, pass_message=False, name="created")
    assert (route.priority, route.fallback, route.message_type, route.matcher, route.batch) == (
        0,
        False,
        None,
        None,
        None,
    )
    with pytest.raises(dataclasses.FrozenInstanceError):
        route.priority = 1  # type: ignore[misc]


type AnyFunds = FundsDeposited | FundsWithdrawn
type Deposit = FundsDeposited
type AliasOfAlias = Deposit
type Received[T] = fanferro.Message[T]
type AnyFundsMessage = fanferro.Message[FundsDeposited | FundsWithdrawn]
type Batched[T] = list[fanferro.Message[T]]


async def test_type_aliases_in_a_handlers_annotation_stand_for_their_type() -> None:
    # Type checkers accept them all; every message was dead-lettered, or handed over without its message.
    seen: list[Any] = []

    async def union(message: fanferro.Message[AnyFunds]) -> None:
        seen.append(message.body)

    async def body(deposit: AliasOfAlias) -> None:
        seen.append(deposit)

    async def whole_message(message: AnyFundsMessage) -> None:
        seen.append(message.body)

    async def generic(message: Received[FundsDeposited]) -> None:
        seen.append(message.body)

    deposit = FundsDeposited(account_id="a", amount_cents=1)
    for handler in (union, body, whole_message, generic):
        router = fanferro.Router()
        router.route(FundsDeposited)(handler)
        assert (await fanferro.testing.dispatch(router, deposit)).outcome == "acked", handler.__name__
    assert seen == [deposit] * 4

    async def several(messages: Batched[FundsDeposited]) -> None:
        seen.extend(message.body for message in messages)

    router = fanferro.Router()
    router.route(FundsDeposited, batch=fanferro.Batch(max_size=2))(several)
    assert [r.outcome for r in await fanferro.testing.dispatch_batch(router, [deposit, deposit])] == ["acked"] * 2
    assert len(seen) == 6


async def test_a_default_route_decodes_into_what_an_alias_stands_for() -> None:
    bodies: list[object] = []

    async def handle(body: AnyFunds) -> None:
        bodies.append(body)

    router = fanferro.Router()
    router.default(handle)
    withdrawn = FundsWithdrawn(account_id="a", amount_cents=1)
    assert (await fanferro.testing.dispatch(router, withdrawn)).outcome == "acked"
    assert len(bodies) == 1


def test_a_handler_typed_with_an_alias_of_a_class_routes_by_its_type_name(types: MessageTypes) -> None:
    async def handle(order: CreatedAlias) -> None: ...

    router = fanferro.Router()
    assert router.add(handle).message_type is Created


type CreatedAlias = Created


def test_hints_of_types_imported_for_type_checking_only_say_so() -> None:
    async def handle(order: OnlyForTypeCheckers) -> None: ...  # type: ignore[name-defined]  # noqa: F821

    with pytest.raises(fanferro.RoutingError, match="outside `if TYPE_CHECKING:`"):
        fanferro.Router().add(handle)


type Unresolvable = FundsDeposited | OnlyForTypeCheckers  # type: ignore[name-defined]  # noqa: F821


def test_an_alias_of_a_type_that_does_not_exist_yet_says_so() -> None:
    # Not a bare NameError: without the alias, the annotation raises a RoutingError too.
    async def body(funds: Unresolvable) -> None: ...

    async def message(message: fanferro.Message[Unresolvable]) -> None: ...

    async def member(message: fanferro.Message[Unresolvable | int]) -> None: ...

    async def batch(messages: list[fanferro.Message[Unresolvable]]) -> None: ...

    expected = "type alias Unresolvable .*OnlyForTypeCheckers.*outside `if TYPE_CHECKING:`"
    for handler in (body, message, member):
        with pytest.raises(fanferro.RoutingError, match=expected):
            fanferro.Router().route(FundsWithdrawn)(handler)
    with pytest.raises(fanferro.RoutingError, match=expected):
        fanferro.Router().add(batch, FundsWithdrawn, batch=fanferro.Batch(max_size=2))
