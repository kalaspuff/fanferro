"""Exceptions raised by fanferro.

Every exception derives from :class:`FanferroError` and carries a ``retryable`` attribute that
tells whether retrying the same operation unchanged may succeed. Errors raised by the Rust core
(AWS failures, validation, payload problems, leases) are defined in the native module and
re-exported here, the module they name as theirs (``fanferro.errors.AccessDeniedError``); the rest
are raised by the Python layer. Errors pickle with their attributes, leaving out values that do not
pickle (``None``), and copy with all of them.

Hierarchy:

.. code-block:: text

    FanferroError
    ├── ConfigurationError (also a ValueError)
    ├── ValidationError
    │   └── MessageTooLargeError
    ├── AwsError
    │   ├── ResourceNotFoundError
    │   ├── AccessDeniedError
    │   └── ThrottledError
    ├── TransportError
    ├── PayloadError
    │   └── PayloadIntegrityError
    ├── EnvelopeError
    ├── LeaseError (also a RuntimeError)
    ├── ShutdownError
    ├── ProvisioningError
    ├── ResourceUnavailableError
    ├── CodecError
    │   ├── EncodeError
    │   └── DecodeError
    ├── RoutingError
    ├── BatchPublishError
    ├── RedriveError
    ├── DeleteMessagesError
    ├── HandlerTimeoutError
    ├── HandlerCancelledError
    ├── ConsumerStateError
    ├── BatchItemFailedError
    └── BatchItemFailuresError
"""

from __future__ import annotations

import copy
import copyreg
import dataclasses
import pickle
from typing import TYPE_CHECKING, Any, cast

from fanferro._core import (
    AccessDeniedError,
    AwsError,
    ConfigurationError,
    EnvelopeError,
    FanferroError,
    LeaseError,
    MessageTooLargeError,
    PayloadError,
    PayloadIntegrityError,
    ResourceNotFoundError,
    ShutdownError,
    ThrottledError,
    TransportError,
    ValidationError,
)

if TYPE_CHECKING:
    from fanferro.messages import BatchPublishResult
    from fanferro.provisioning import ProvisioningReport
    from fanferro.redrive import DeleteMessagesResult, RedriveResult

__all__ = [
    "AccessDeniedError",
    "AwsError",
    "BatchItemFailedError",
    "BatchItemFailuresError",
    "BatchPublishError",
    "CodecError",
    "ConfigurationError",
    "ConsumerStateError",
    "DecodeError",
    "DeleteMessagesError",
    "EncodeError",
    "EnvelopeError",
    "FanferroError",
    "HandlerCancelledError",
    "HandlerTimeoutError",
    "LeaseError",
    "MessageTooLargeError",
    "PayloadError",
    "PayloadIntegrityError",
    "ProvisioningError",
    "RedriveError",
    "ResourceNotFoundError",
    "ResourceUnavailableError",
    "RoutingError",
    "ShutdownError",
    "ThrottledError",
    "TransportError",
    "ValidationError",
]


class ProvisioningError(FanferroError):
    """A queue, topic, subscription or bucket could not be provisioned as configured.

    Raised when the provisioning policy's failure mode is ``"raise"``. The full outcome is
    available as :attr:`report`.
    """

    retryable: bool = False

    def __init__(self, message: str, report: ProvisioningReport) -> None:
        super().__init__(message)
        self.report = report
        error = report.error
        self.retryable = bool(getattr(error, "retryable", False))


class ResourceUnavailableError(FanferroError):
    """A resource is not available (missing, or provisioning failed in ``"log"``/``"ignore"`` mode).

    fanferro retries resolution on later use, so this error clears once the resource exists.
    """

    retryable: bool = True


class CodecError(FanferroError):
    """A message body could not be encoded or decoded."""

    retryable: bool = False


class EncodeError(CodecError):
    """A value could not be encoded into bytes."""


class DecodeError(CodecError):
    """Message bytes could not be decoded into the requested type.

    Its text names the keys of the message on the way to what is wrong, which are as long as the
    message's sender likes: past 4,000 characters the middle is left out.
    """

    def __init__(self, *args: object) -> None:
        if args and isinstance(text := args[0], str) and len(text) > _LONGEST_DECODE_ERROR:
            args = (f"{text[: _LONGEST_DECODE_ERROR - 1000]} ... {text[-995:]}", *args[1:])
        super().__init__(*args)


_LONGEST_DECODE_ERROR = 4000


class RoutingError(FanferroError):
    """Invalid routing configuration (for example a handler signature that cannot be resolved)."""

    retryable: bool = False


class BatchPublishError(FanferroError):
    """Some entries of a batch publish failed after retries.

    The successful entries were published. Inspect :attr:`result` for per-entry outcomes.
    """

    def __init__(self, message: str, result: BatchPublishResult) -> None:
        super().__init__(message)
        self.result = result
        self.retryable: bool = all(getattr(failure.error, "retryable", False) for failure in result.failed)


class RedriveError(FanferroError):
    """A redrive stopped before the queue was empty: a receive failed (the cause, ``__cause__``).

    Or SQS refused every send or delete, for a missing permission, KMS key or queue (the cause): fix
    that first. When it refused the deletes, the messages sent just before, at most ten, are in both
    queues, and each further run would copy as many. A redrive with a filter also stops when it holds
    100,000 messages that stay: SQS hands out no more than about 120,000 at a time. One that gets no
    more messages because consumers hold them, so that the queue is at that limit, stops with a
    retryable :class:`ThrottledError` as the cause. So does one whose client is closed (with a
    :class:`ShutdownError`). The messages moved until then stay moved. Inspect :attr:`result` for
    what the redrive did, such as the messages it left in both queues
    (:attr:`RedriveResult.not_deleted <fanferro.RedriveResult.not_deleted>`), and run it again.
    """

    def __init__(self, message: str, result: RedriveResult, *, retryable: bool = False) -> None:
        super().__init__(message)
        self.result = result
        self.retryable: bool = retryable


class DeleteMessagesError(FanferroError):
    """:meth:`Queue.delete_messages <fanferro.Queue.delete_messages>` stopped before the end of the queue.

    As for :class:`RedriveError`: a receive failed or SQS refused every delete (the cause,
    ``__cause__``), or too many messages that stay were held. The messages deleted until then are
    gone; :attr:`result` says how many.
    """

    def __init__(self, message: str, result: DeleteMessagesResult, *, retryable: bool = False) -> None:
        super().__init__(message)
        self.result = result
        self.retryable: bool = retryable


class HandlerTimeoutError(FanferroError, TimeoutError):
    """A handler exceeded the consumer's ``handler_timeout``, or the time of its Lambda invocation ran out."""

    retryable: bool = True


class HandlerCancelledError(FanferroError):
    """A handler raised :class:`asyncio.CancelledError` although the consumer did not cancel it.

    Something the handler awaited was cancelled (a task, a future, a library's internal timeout).
    The consumer handles it like any other failure (retried after the backoff, then dead-lettered),
    not like a shutdown; the ``CancelledError`` is its ``__cause__``.
    """

    retryable: bool = True


class ConsumerStateError(FanferroError):
    """An operation is not valid in the consumer's current state (e.g. starting it twice)."""

    retryable: bool = False


class BatchItemFailedError(FanferroError):
    """A batch handler reported the message as failed without an error of its own.

    The error of the messages a :class:`~fanferro.BatchResult` lists without one: the retry policy
    applies to it like to any handler error (it is retried by default).
    """

    retryable: bool = True


class BatchItemFailuresError(FanferroError):
    """Records of an SQS event failed, and the Lambda function does not report batch item failures.

    Raised by :mod:`fanferro.aws_lambda` handlers created with ``report_batch_item_failures=False``,
    so that Lambda returns the whole batch to the queue instead of deleting it. ``item_identifiers``
    are the SQS message ids of the records that failed.
    """

    retryable: bool = True

    def __init__(self, message: str, item_identifiers: list[str]) -> None:
        super().__init__(message)
        self.item_identifiers = item_identifiers


def error_details(error: BaseException) -> dict[str, Any]:
    """Structured description of an exception (used in events and dead-letter metadata)."""
    details: dict[str, Any] = {
        "error_type": f"{type(error).__module__}.{type(error).__qualname__}",
        "error_message": str(error),
        "retryable": bool(getattr(error, "retryable", False)),
    }
    for name in ("code", "request_id", "kind", "category"):
        value = getattr(error, name, None)
        if isinstance(value, str):
            details[name] = value
    return details


def _round_trips(value: object) -> bool:
    try:
        pickle.loads(pickle.dumps(value))  # noqa: S301 - our own value, unpickled to check it
    except Exception:  # noqa: BLE001 - whatever does not pickle or unpickle
        return False
    return True


def _picklable(value: object) -> object:
    # Leaves out only what does not pickle: the fields of a dataclass (a failed message's body, a
    # batch failure's error) and the items of a tuple, list or dict, else the value itself.
    if _round_trips(value):
        return value
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        fields = {
            field.name: _picklable(getattr(value, field.name)) for field in dataclasses.fields(value) if field.init
        }
        try:
            rebuilt = dataclasses.replace(value, **fields)
        except Exception:  # noqa: BLE001 - a field the dataclass does not accept as None
            return None
        return rebuilt if _round_trips(rebuilt) else None  # the class itself may not pickle
    if isinstance(value, tuple) and type(value) is tuple:
        return tuple(_picklable(item) for item in value)
    if isinstance(value, list) and type(value) is list:
        return [_picklable(item) for item in value]
    if isinstance(value, dict) and type(value) is dict:
        return {key: _picklable(item) for key, item in value.items()}
    return None


def _reduce_error(error: BaseException) -> tuple[Any, ...]:
    # Unpickling creates the error without calling its constructor (ProvisioningError and
    # BatchPublishError take a second argument) and restores its attributes. A value that does not
    # pickle, or does not unpickle, is left out (None), so the error still reaches the caller of a
    # worker process or task queue as itself.
    state = vars(error)
    if not _round_trips(state):
        state = {name: _picklable(value) for name, value in state.items()}
    return (copyreg.__newobj__, (type(error), *error.args), state)  # pyrefly: ignore[missing-attribute]


def _blank[E: BaseException](error: E, args: tuple[Any, ...]) -> E:
    # A new instance of the error's class, created without calling its constructor, like unpickling.
    cls = type(error)
    return cast("E", cls.__new__(cls, *args))


def _copy_error[E: BaseException](error: E) -> E:
    copied = _blank(error, error.args)
    copied.__dict__.update(error.__dict__)
    return copied


def _deepcopy_error[E: BaseException](error: E, memo: dict[int, Any]) -> E:
    copied = _blank(error, copy.deepcopy(error.args, memo))
    memo[id(error)] = copied
    copied.__dict__.update(copy.deepcopy(error.__dict__, memo))
    return copied


# Every fanferro error, native or defined above, derives from the native base class. Copies keep
# every attribute: only pickles leave out what does not pickle.
setattr(FanferroError, "__reduce__", _reduce_error)  # noqa: B010
setattr(FanferroError, "__copy__", _copy_error)  # noqa: B010
setattr(FanferroError, "__deepcopy__", _deepcopy_error)  # noqa: B010
