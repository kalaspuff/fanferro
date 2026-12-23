# Type checkers

fanferro ships type information (`py.typed`, and stubs for its native module) and is tested with
the type checkers applications use. On every change CI type-checks code that uses fanferro the way
these guides show (`tests/typing/` and `examples/`) with:

* [pyright](https://github.com/microsoft/pyright) 1.1.414, strict mode (also basedpyright and
  Pylance, which build on it); `pyright --verifytypes fanferro` scores the public API 100% complete
* [mypy](https://mypy-lang.org/) 2.5.0, `--strict`
* [ty](https://github.com/astral-sh/ty) 1.5.0, default rules
* [pyrefly](https://pyrefly.org/), the version in `uv.lock`

with Python 3.12 as the target version. Correct application code checks without errors and
without `Any` where fanferro has a real type, and each checker reports the usual mistakes: a
misspelt or misplaced option (`topic.publish(order, delay=3)`: `delay` is for queues), a handler
of another type than its route's (`@consumer.route(OrderPlaced)` on `async def h(event:
OrderShipped)`), a handler that is not `async`, a batch handler that returns something other than
a `BatchResult` or `None`, and values of the wrong type.

To annotate handlers an application passes around (a factory that closes over dependencies, a
registry), use `fanferro.Handler[T]` (`Callable[[T], Awaitable[None]]`) and
`fanferro.BatchHandler[T]` (`Callable[[list[T]], Awaitable[BatchResult | None]]`), with `T` the
body type or `fanferro.Message` of it: routes accept them and every checker rejects one of another
type, as with a decorated handler.

Options in seconds take `fanferro.Duration` (a number or a `timedelta`): annotate settings of your own
that you pass on with it. `AwsError.kind` is a `Literal` of its values, so checkers with strict
comparisons report a misspelt one.

A project with its code in `src/` and helpers in `tests/` needs `search-path = ["src", "."]` in
`[tool.pyrefly]` (and `extraPaths` or an installed package for pyright): pyrefly takes `src` alone for the
import root and does not find `tests.helpers`.

## Differences to know about

* **Typed routes return a positional callable.** `@consumer.route(OrderPlaced)` takes a handler of
  `OrderPlaced` (or a supertype) or of `Message[OrderPlaced]` (or `Message[Any]`), and type
  checkers see the decorated handler as `(OrderPlaced) -> Coroutine[...]`: call it positionally in
  tests (`await on_order(order)`, not `on_order(order=order)`). `route(handler)`, `route("type
  name")`, `route(when=...)` and `default` return the handler with its own signature.
* **Coroutine types are named differently.** pyright and ty name what an `async def` returns
  `CoroutineType[Any, Any, None]`, mypy and pyrefly `Coroutine[Any, Any, None]`: assert on what
  the call gives when awaited (`assert_type(await handler(order), ...)`) rather than on the
  coroutine.
* **Message classes need type information.** A message class from a package without types (protobuf
  messages without [types-protobuf](https://pypi.org/project/types-protobuf/), for instance) is
  `Any` to the checkers: mypy then reports `Untyped decorator makes function untyped` on
  `@consumer.route(Timestamp)` and pyright's strict mode `reportUntypedFunctionDecorator`. Install
  the package's stubs.
* **Unannotated handler parameters** of a typed route are taken for messages, as at runtime
  (`Message[OrderPlaced]`); annotate them in typed code.
* **Bodies of untyped routes are `Any`.** `message.json()` is the decoded JSON document (`Any`), and
  `fanferro.Message` without a type argument is `Message[Any]` (strict modes ask for the argument:
  write `Message[Any]` or the body type).
