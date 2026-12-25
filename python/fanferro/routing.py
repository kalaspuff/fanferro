"""Routing messages to handlers.

A :class:`Router` holds routes; each route has a handler, an optional message type and an optional
matcher. For every message the first matching route wins (higher ``priority`` first, then
registration order). The handler's first parameter annotation decides what it receives:

* ``Message[OrderCreated]`` - the message, with ``message.body`` decoded as ``OrderCreated``;
* ``OrderCreated`` - only the decoded body;
* ``Message`` / no annotation - the message, body decoded from its content type (JSON -> Python
  data, text -> ``str``, otherwise ``bytes``).

Example::

    router = fanferro.Router()


    @router.route(OrderCreated)  # matches messages whose type is OrderCreated's type name
    async def created(order: OrderCreated) -> None: ...


    @router.route("orders.cancelled", when=m.header("version") >= 2)
    async def cancelled_v2(message: fanferro.Message[CancelledV2]) -> None: ...


    @router.default
    async def unknown(message: fanferro.Message[bytes]) -> None: ...

A route with ``batch=Batch(...)`` calls its handler with a list of messages (``list[Message[T]]``)
or bodies (``list[T]``) instead (see :mod:`fanferro.batching`)::

    @router.route(OrderCreated, batch=fanferro.Batch(max_size=100, max_wait=0.5))
    async def store(orders: list[fanferro.Message[OrderCreated]]) -> fanferro.BatchResult | None: ...
"""

from __future__ import annotations

import functools
import inspect
import itertools
import types
import typing
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Protocol, overload

from fanferro._checks import check_options
from fanferro._utils import is_async_callable, unwrap_alias
from fanferro.batching import Batch
from fanferro.errors import RoutingError
from fanferro.matchers import Matcher, MessagePredicate, as_matcher
from fanferro.messages import Message

if TYPE_CHECKING:
    from fanferro.batching import BatchResult
    from fanferro.message_types import MessageTypes

__all__ = [
    "AnyBatchHandler",
    "AnyHandler",
    "BatchHandler",
    "BatchRouteDecorator",
    "Handler",
    "Route",
    "RouteDecorator",
    "Router",
]

type AnyHandler = Callable[..., Awaitable[None]]
"""An async callable taking a :class:`Message` or a decoded body."""

type AnyBatchHandler = Callable[..., Awaitable[BatchResult | None]]
"""An async callable taking a list of :class:`Message` objects or decoded bodies (a batch route)."""

type Handler[T] = Callable[[T], Awaitable[None]]
"""A handler of ``T``, for annotating handlers an application passes around (factories, registries).

``Handler[OrderPlaced]`` takes the decoded body and ``Handler[Message[OrderPlaced]]`` the whole
message; ``route(OrderPlaced)`` accepts either.
"""

type BatchHandler[T] = Callable[[list[T]], Awaitable[BatchResult | None]]
"""A batch handler of ``T``: ``BatchHandler[OrderPlaced]`` or ``BatchHandler[Message[OrderPlaced]]``.

``route(OrderPlaced, batch=...)`` accepts either.
"""


class RouteDecorator[T](Protocol):
    """What ``route(MessageType)`` returns: a decorator taking a handler of ``MessageType``.

    The handler takes a ``Message[MessageType]`` (or a message of a supertype, such as
    ``Message[Any]``) or the body alone (``MessageType`` or a supertype); type checkers reject a
    handler of another type. The body is decoded into ``MessageType`` even when the handler takes a
    supertype (a union, a base class, ``Any``), so one handler of a union can serve a route per
    member. The handler is returned unchanged; type checkers see it as a callable of its first
    parameter (called positionally).
    """

    @overload
    def __call__[R: Awaitable[None]](self, handler: Callable[[Message[T]], R], /) -> Callable[[Message[T]], R]: ...
    @overload
    def __call__[R: Awaitable[None]](self, handler: Callable[[T], R], /) -> Callable[[T], R]: ...


class BatchRouteDecorator[T](Protocol):
    """What ``route(MessageType, batch=...)`` returns: a decorator taking a batch handler of ``MessageType``.

    The handler takes a ``list[Message[MessageType]]`` or a list of bodies (``list[MessageType]``),
    or a ``Sequence`` of either, and returns a :class:`~fanferro.BatchResult` or ``None``.
    """

    @overload
    def __call__[R: Awaitable[BatchResult | None]](
        self, handler: Callable[[list[Message[T]]], R], /
    ) -> Callable[[list[Message[T]]], R]: ...
    @overload
    def __call__[R: Awaitable[BatchResult | None]](
        self, handler: Callable[[list[T]], R], /
    ) -> Callable[[list[T]], R]: ...


_counter = itertools.count()


@dataclass(frozen=True, slots=True, repr=False)
class Route:
    """A handler and the conditions under which it receives messages."""

    handler: AnyHandler | AnyBatchHandler
    body_type: Any
    """Type the body is decoded into (``Any`` = decide by content type)."""
    pass_message: bool
    """Call the handler with the :class:`Message` (``True``) or only the body (a list of them for a batch route)."""
    name: str
    message_type: type | str | None = None
    """Message type condition (a class resolves to its registered type names)."""
    matcher: Matcher | None = None
    priority: int = 0
    fallback: bool = False
    batch: Batch | None = None
    """How the route collects messages into batches (``None``: one message per handler call)."""
    order: int = field(default_factory=lambda: next(_counter))

    def type_names(self, types: MessageTypes) -> tuple[str, ...] | None:
        """Accepted message type names (``None`` = any type)."""
        if self.message_type is None:
            return None
        if isinstance(self.message_type, str):
            return (self.message_type,)
        return types.names_of(self.message_type)

    def matches(self, message: Message[Any], types: MessageTypes) -> bool:
        """Whether this route accepts ``message``."""
        names = self.type_names(types)
        if names is not None and message.type not in names:
            return False
        return self.matcher is None or self.matcher(message)

    def __repr__(self) -> str:
        parts = [repr(self.name)]
        if self.message_type is not None:
            parts.append(f"message_type={_type_repr(self.message_type)}")
        if self.matcher is not None:
            parts.append(f"when={self.matcher!r}")
        if self.priority:
            parts.append(f"priority={self.priority!r}")
        if self.fallback:
            parts.append("fallback=True")
        if self.batch is not None:
            parts.append(f"batch={self.batch!r}")
        return f"Route({', '.join(parts)})"

    async def invoke(self, message: Message[Any]) -> None:
        """Calls the handler (of a route without ``batch``)."""
        if self.pass_message:
            await self.handler(message)
        else:
            await self.handler(message.body)

    async def invoke_batch(self, messages: list[Message[Any]]) -> BatchResult | None:
        """Calls the handler of a batch route with ``messages`` (or their bodies)."""
        if self.pass_message:
            return await self.handler(messages)
        return await self.handler([message.body for message in messages])


def _type_repr(value: type | str) -> str:
    """A message type condition as written in a route: a class by its qualified name, a type name quoted."""
    return value.__qualname__ if isinstance(value, type) else repr(value)


def _unwrap_partial(handler: Callable[..., Any]) -> Callable[..., Any]:
    while isinstance(handler, functools.partial):
        handler = handler.func
    return handler


def _signature_target(handler: Callable[..., Any]) -> Callable[..., Any]:
    if inspect.isfunction(handler) or inspect.ismethod(handler) or isinstance(handler, functools.partial):
        # The signature of a partial leaves out the arguments it binds (its __call__ takes any).
        return handler
    call = getattr(handler, "__call__", None)  # noqa: B004 - callable objects
    return call if call is not None else handler


def _hints_target(handler: Callable[..., Any]) -> Callable[..., Any]:
    # A partial has no annotations of its own: the hints are those of the function it wraps.
    return _signature_target(_unwrap_partial(handler))


def _handler_name(handler: Callable[..., Any]) -> str:
    """The qualified name of a handler (of the function a partial wraps), for route names and errors."""
    return getattr(_unwrap_partial(handler), "__qualname__", None) or repr(handler)


def _first_annotation(handler: AnyHandler | AnyBatchHandler) -> Any:
    """The annotation of the handler's first positional parameter (``Parameter.empty`` if none).

    Raises:
        RoutingError: If the handler takes no parameters, is not async, or has unresolvable hints.
    """
    if not is_async_callable(handler):
        raise RoutingError(f"handler {handler!r} must be an async function")
    try:
        signature = inspect.signature(_signature_target(handler))
    except (TypeError, ValueError) as error:
        raise RoutingError(f"cannot inspect handler {handler!r}: {error}") from error
    parameters = [p for p in signature.parameters.values() if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)]
    if not parameters:
        raise RoutingError(f"handler {_handler_name(handler)} must accept the message as its first argument")
    first = parameters[0]
    try:
        hints = typing.get_type_hints(_hints_target(handler), include_extras=True)
    except Exception as error:
        raise RoutingError(
            f"cannot resolve the type hints of {_handler_name(handler)}: {error}. "
            "fanferro reads them at run time: import the types of its first parameter outside "
            "`if TYPE_CHECKING:` and define them at module level (a closure's own type parameters "
            "cannot be resolved: annotate it with the route's type, or a union of the types it handles)."
        ) from error
    return hints.get(first.name, inspect.Parameter.empty)


def _unwrapped(annotation: Any) -> Any:
    """What a ``type`` alias in a handler's annotation stands for.

    Raises:
        RoutingError: If it names what does not exist yet: an alias is evaluated when it is first used.
    """
    try:
        return unwrap_alias(annotation)
    except Exception as error:
        raise RoutingError(
            f"cannot resolve the type alias {annotation} in a handler's annotation: {error}. fanferro reads it when "
            "the handler is registered: define the types it names before that, and import them outside "
            "`if TYPE_CHECKING:`."
        ) from error


def inspect_handler(handler: AnyHandler | AnyBatchHandler, message_type: type | str | None = None) -> tuple[Any, bool]:
    """Determines ``(body_type, pass_message)`` from the handler signature.

    Raises:
        RoutingError: If the handler takes no parameters, is not async, or has unresolvable hints.
    """
    return _from_annotation(_first_annotation(handler), message_type)


def _from_annotation(annotation: Any, message_type: type | str | None) -> tuple[Any, bool]:
    explicit_class = message_type if isinstance(message_type, type) else None
    annotation = _unwrapped(annotation)
    if annotation is inspect.Parameter.empty:
        return (explicit_class or Any), True
    if annotation is Message:
        return (explicit_class or Any), True
    if typing.get_origin(annotation) is Message:
        args = typing.get_args(annotation)
        return _body_type(args[0] if args else Any, explicit_class), True
    return _body_type(annotation, explicit_class), False


def _body_type(annotation: Any, explicit_class: type | None) -> Any:
    """What the body decodes into: the route's class when the handler's annotation admits it.

    ``route(FundsWithdrawn)`` on a handler of ``FundsDeposited | FundsWithdrawn`` (a supertype, as
    ``Any``, ``object`` or a base class are) decodes into ``FundsWithdrawn``: decoding into the
    annotation would let a codec pick another member of the union (pydantic takes the first that
    validates). An annotation that does not admit the route's class (``bytes``, ``dict``) keeps the
    body as it asks.
    """
    annotation = _unwrapped(annotation)
    if explicit_class is not None and _admits(annotation, explicit_class):
        return explicit_class
    return annotation


def _admits(annotation: Any, cls: type) -> bool:
    """Whether a value of ``cls`` is a value of ``annotation``."""
    annotation = _unwrapped(annotation)
    if annotation is Any or annotation is object or annotation is cls:
        return True
    if typing.get_origin(annotation) is typing.Annotated:
        return _admits(typing.get_args(annotation)[0], cls)
    if isinstance(annotation, types.UnionType) or typing.get_origin(annotation) is typing.Union:
        return any(_admits(member, cls) for member in typing.get_args(annotation))
    if not isinstance(annotation, type) or _is_generic_type(annotation):
        return False
    try:
        return issubclass(cls, annotation)
    except TypeError:  # TypedDicts and protocols that are not runtime-checkable refuse issubclass()
        return False


_SEQUENCES = (list, Sequence)


def inspect_batch_handler(handler: AnyBatchHandler, message_type: type | str | None = None) -> tuple[Any, bool]:
    """Determines ``(body_type, pass_message)`` from the signature of a batch route's handler.

    Its first parameter is a list of what a handler of a single message takes: ``list[Message[T]]``
    (or ``Sequence[...]``), ``list[T]``, or a bare ``list`` / no annotation (messages).

    Raises:
        RoutingError: If the handler cannot be inspected or does not take a list.
    """
    annotation = _unwrapped(_first_annotation(handler))
    if annotation is inspect.Parameter.empty or annotation in _SEQUENCES:
        return _from_annotation(inspect.Parameter.empty, message_type)
    if typing.get_origin(annotation) in _SEQUENCES:
        args = typing.get_args(annotation)
        return _from_annotation(args[0] if args else inspect.Parameter.empty, message_type)
    raise RoutingError(
        f"the handler of a batch route takes a list: annotate the first parameter of {_handler_name(handler)} "
        f"as list[Message[T]] or list[T], not {annotation!r}"
    )


class Router:
    """An ordered collection of routes. Routers can be nested with :meth:`include`."""

    def __init__(self, *, name: str | None = None) -> None:
        self.name = name
        self._routes: list[Route] = []
        self._sorted: list[Route] | None = None

    @property
    def routes(self) -> list[Route]:
        """Routes in evaluation order."""
        return list(self._ordered())

    def _ordered(self) -> list[Route]:
        if self._sorted is None:
            self._sorted = sorted(self._routes, key=lambda r: (r.fallback, -r.priority, r.order))
        return self._sorted

    def add(
        self,
        handler: AnyHandler | AnyBatchHandler,
        message_type: type | str | None = None,
        *,
        when: Matcher | MessagePredicate | None = None,
        priority: int = 0,
        name: str | None = None,
        fallback: bool = False,
        batch: Batch | None = None,
    ) -> Route:
        """Adds a route (the non-decorator form of :meth:`route`).

        Raises:
            RoutingError: If the handler's signature does not fit (see :meth:`route`).
            TypeError: If ``batch`` is not a :class:`~fanferro.Batch`.
        """
        check_options(Router.add, locals(), but=("handler", "message_type", "when", "batch"))
        if batch is not None and not isinstance(batch, Batch):
            raise TypeError(f"batch must be a fanferro.Batch, got {type(batch).__name__}")
        if batch is not None:
            body_type, pass_message = inspect_batch_handler(handler, message_type)
        else:
            body_type, pass_message = inspect_handler(handler, message_type)
        typed = isinstance(body_type, type) and not _is_generic_type(body_type)
        if message_type is None and not fallback and when is None and typed:
            # A typed handler without conditions routes by the body type's message type name.
            message_type = body_type
        route = Route(
            handler=handler,
            body_type=body_type,
            pass_message=pass_message,
            name=name or _handler_name(handler),
            message_type=message_type,
            matcher=as_matcher(when) if when is not None else None,
            priority=priority,
            fallback=fallback,
            batch=batch,
        )
        self._routes.append(route)
        self._sorted = None
        return route

    @overload
    def route[H: AnyHandler](self, handler: H, /) -> H: ...
    @overload
    def route[T](
        self,
        message_type: type[T],
        /,
        *,
        batch: Batch,
        when: Matcher | MessagePredicate | None = None,
        priority: int = 0,
        name: str | None = None,
    ) -> BatchRouteDecorator[T]: ...
    @overload
    def route[T](
        self,
        message_type: type[T],
        /,
        *,
        batch: None = None,
        when: Matcher | MessagePredicate | None = None,
        priority: int = 0,
        name: str | None = None,
    ) -> RouteDecorator[T]: ...
    @overload
    def route[H: AnyBatchHandler](
        self,
        message_type: str | None = None,
        /,
        *,
        batch: Batch,
        when: Matcher | MessagePredicate | None = None,
        priority: int = 0,
        name: str | None = None,
    ) -> Callable[[H], H]: ...
    @overload
    def route[H: AnyHandler](
        self,
        message_type: str | None = None,
        /,
        *,
        batch: None = None,
        when: Matcher | MessagePredicate | None = None,
        priority: int = 0,
        name: str | None = None,
    ) -> Callable[[H], H]: ...
    def route(
        self,
        message_type: Any = None,
        /,
        *,
        batch: Batch | None = None,
        when: Matcher | MessagePredicate | None = None,
        priority: int = 0,
        name: str | None = None,
    ) -> Any:
        """Decorator registering a route.

        Args:
            message_type: A message class (matches its type name and decodes into it) or a type name.
                Omit it to route by the handler's annotation (typed handlers) or ``when`` only; a
                handler of ``Message``, ``Message[Any]``, a union or an untyped body then matches every message,
                and with ``when`` the annotation only decides the decoding.
            when: Additional matcher (attributes, headers, body fields, topic...): with ``message_type``, both
                must match, so leave that out for messages without a type.
            priority: Higher priorities are evaluated first.
            name: Route name used in events (defaults to the handler's qualified name).
            batch: Collect the route's messages into batches and call the handler once per batch
                with a list of them (``list[Message[T]]``) or of their bodies (``list[T]``); it may
                return a :class:`~fanferro.BatchResult` to fail some of them (see
                :mod:`fanferro.batching`).
        """
        if callable(message_type) and not isinstance(message_type, type):
            self.add(message_type)
            return message_type

        def decorate(handler: Any) -> Any:
            self.add(handler, message_type, when=when, priority=priority, name=name, batch=batch)
            return handler

        return decorate

    def default[H: AnyHandler](self, handler: H) -> H:
        """Decorator registering the fallback route (used when nothing else matches)."""
        self.add(handler, fallback=True)
        return handler

    def include(self, router: Router) -> None:
        """Adds all routes that another router has now (keeping their priorities and order)."""
        self._routes.extend(router._routes)
        self._sorted = None

    def resolve(self, message: Message[Any], types: MessageTypes) -> Route | None:
        """The first route that accepts ``message``."""
        for route in self._ordered():
            if route.matches(message, types):
                return route
        return None

    def __len__(self) -> int:
        return len(self._routes)

    def __repr__(self) -> str:
        name = f"name={self.name!r}, " if self.name is not None else ""
        return f"Router({name}routes={self._ordered()!r})"


def _is_generic_type(value: Any) -> bool:
    # Any is a class since Python 3.11 (isinstance(Any, type)), but names no message type.
    return (
        value is Any
        or value in (bytes, str, dict, list, int, float, bool, object)
        or typing.get_origin(value) is not None
    )
