"""The :class:`Client`: connection, resources, consumers, events and telemetry."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import itertools
import os
import random
import re
import signal
import weakref
from typing import TYPE_CHECKING, Any, Literal, Self, TypeGuard, Unpack, overload

from fanferro import _core
from fanferro._checks import check_function, check_options
from fanferro._core import CoreClient, MemoryBroker
from fanferro._utils import Duration, LoopLocal, PendingRun, maybe_await, seconds
from fanferro.codecs import Codec, CodecRegistry
from fanferro.config import AwsRetry, Credentials, Timeouts
from fanferro.envelopes import Envelope, Raw, WireMessage, as_tuple
from fanferro.errors import (
    ConfigurationError,
    ConsumerStateError,
    FanferroError,
    ProvisioningError,
    ResourceUnavailableError,
    ThrottledError,
)
from fanferro.events import Event, EventDispatcher, EventHook, EventKind, KindSelector, LoggingConfig, failure_is_due
from fanferro.message_types import MessageTypes
from fanferro.messages import BatchFailure, BatchPublishResult, PreparedMessage, PublishResult
from fanferro.payloads import LargePayloads, PayloadFetch
from fanferro.provisioning import (
    DeadLetterQueue,
    Fallback,
    Provisioning,
    ProvisioningFailure,
    ProvisioningReport,
    QueueAttributes,
    QueueInfo,
    TopicAttributes,
    allows_source,
    attributes_to_aws,
)
from fanferro.resources import _UNSET, MAX_MESSAGE_SIZE, GroupId, Queue, Subscription, Topic, _Unset
from fanferro.routing import Router
from fanferro.stats import ClientCounters, ClientHealth, ClientMetrics
from fanferro.telemetry import Telemetry, TelemetryRuntime, monotonic

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Coroutine, Iterable, Mapping, Sequence

    from fanferro.consumer import Consumer
    from fanferro.middleware import ConsumeMiddleware, PublishMiddleware
    from fanferro.options import ConsumerOptions
    from fanferro.outbox import OutboxRelay
    from fanferro.routing import AnyHandler

__all__ = ["Client"]


_NAME_LIMITS = {"queue": ("SQS", 80), "topic": ("SNS", 256)}
"""Service and maximum length (``.fifo`` suffix included) of queue and topic names."""
_VALID_NAME = re.compile(r"[A-Za-z0-9_-]+(?:\.fifo)?")
_VALID_PREFIX = re.compile(r"[A-Za-z0-9_-]*")
_VALID_BUCKET_PREFIX = re.compile(r"(?:[a-z0-9][a-z0-9.-]*)?")
_EVENTS_WAIT = 1.0
"""Seconds the event pump waits for events per call (stopping wakes it at once)."""
_STARTUP_BACKOFF = (2.0, 30.0)
"""Seconds before provisioning starts over while AWS throttles it: the first pause, then doubled up to the second."""
_PROVISION_CONCURRENCY = 8
"""Resources client.provision() resolves at once: enough to overlap the calls, few enough not to be throttled."""
_PUBLISH_CONCURRENCY = 8
"""Destinations of one ``publish_prepared_batch`` sent at once."""
_REDRIVE_STOP_TIMEOUT = 30.0
"""Seconds ``client.close()`` waits for redrives and deletes to stop and release their messages: they
let a receive in progress finish (up to 20 seconds of long polling), which would take messages otherwise."""
_RELAYS_START_WITHIN = 10.0
"""Seconds after a run with targets began before the client's other relays, if nothing runs them, are warned of."""


type _Provisioned = dict[int | str, ProvisioningReport | BaseException]
"""What provisioning is done with: resources by their ``id()``, buckets by name."""


if hasattr(os, "register_at_fork"):
    os.register_at_fork(
        before=_core._before_fork,
        after_in_parent=_core._after_fork_in_parent,
        after_in_child=_core._reset_after_fork,
    )


def _checked_prefix(argument: str, kind: Literal["queue", "topic"], prefix: str) -> str:
    """Validates ``queue_prefix``/``topic_prefix``: characters AWS allows in names, no ``.fifo``."""
    if ".fifo" in prefix:
        raise ConfigurationError(f"{argument} {prefix!r} must not contain '.fifo' (the suffix of FIFO {kind} names)")
    if not _VALID_PREFIX.fullmatch(prefix):
        raise ConfigurationError(
            f"{argument} {prefix!r} may only contain letters, digits, '-' and '_', "
            f"like the {kind} names it is prepended to"
        )
    return prefix


def _checked_bucket_prefix(prefix: str) -> str:
    """Validates ``bucket_prefix``: the start of an S3 bucket name."""
    if not _VALID_BUCKET_PREFIX.fullmatch(prefix) or ".." in prefix:
        raise ConfigurationError(
            f"bucket_prefix {prefix!r} may only contain lowercase letters, digits, '-' and '.' and must start "
            "with a letter or a digit, like the S3 bucket names it is prepended to"
        )
    return prefix


def _resource_name(kind: Literal["queue", "topic"], name: str, prefix: str = "") -> str:
    """The AWS name of a queue or topic, ``prefix + name``, checked against the AWS naming rules.

    The prefix is never guessed: ``name`` is taken as given, so a name that already starts with
    the prefix gets it twice.
    """
    if not name:
        raise ConfigurationError(f"{kind} name must not be empty")
    full = prefix + name
    described = f"{kind} name {full!r}" + (f" (prefix {prefix!r} + {name!r})" if prefix else "")
    if not _VALID_NAME.fullmatch(full):
        raise ConfigurationError(
            f"{described} may only contain letters, digits, '-' and '_' (FIFO {kind}s end in '.fifo')"
        )
    service, limit = _NAME_LIMITS[kind]
    if len(full) > limit:
        shorten = "the prefix or the name" if prefix else "the name"
        raise ConfigurationError(f"{described} is {len(full)} characters; {service} allows {limit} - shorten {shorten}")
    return full


def _conflicts(kind: str, name: str, declared: Mapping[str, Any], given: Mapping[str, Any]) -> None:
    """Raises unless every setting in ``given`` equals the one ``declared`` (redeclaring is allowed)."""
    differ = [option for option, value in given.items() if value != declared[option]]
    if differ:
        raise ConfigurationError(
            f"{kind} {name!r} is already declared with other settings ({', '.join(differ)}); configure it in one place"
        )


def _given(**options: Any) -> dict[str, Any]:
    """The options a call actually sets (``None`` and unset ones are not settings)."""
    return {option: value for option, value in options.items() if value is not None and value is not _UNSET}


_LOOP_SIGNALS = "_fanferro_signals"
"""The attribute of an event loop that holds its :class:`_LoopSignals` (it lives as long as the loop)."""


class _LoopSignals:
    """The SIGINT/SIGTERM handlers of one event loop, shared by the runs on it (see ``Client._on_signals``)."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self._callbacks: list[Callable[[], None]] = []
        self._installed: list[signal.Signals] = []

    def add(self, callback: Callable[[], None]) -> Callable[[], None]:
        if not self._callbacks:
            for sig in (signal.SIGINT, signal.SIGTERM):
                try:
                    self._loop.add_signal_handler(sig, self._signalled)
                    self._installed.append(sig)
                except (NotImplementedError, RuntimeError, ValueError):
                    break
        self._callbacks.append(callback)

        def remove() -> None:
            if callback not in self._callbacks:
                return
            self._callbacks.remove(callback)
            if not self._callbacks:
                for sig in self._installed:
                    self._loop.remove_signal_handler(sig)
                self._installed = []

        return remove

    def _signalled(self) -> None:
        for callback in list(self._callbacks):
            callback()


class _Run:
    """One call of :meth:`Client.run`, from the call on: how it is asked to stop, and what it has running."""

    def __init__(self) -> None:
        self.stopping = asyncio.Event()
        self.forced = False
        """Asked twice: nothing is waited for any more."""
        self.consumers: list[Consumer] = []
        """Those it is for, started or not."""
        self.left_out: weakref.WeakSet[Consumer | OutboxRelay] = weakref.WeakSet()
        """Those that were removed or stopped since the call: it does not start them."""
        self._started: list[Consumer] = []
        self.relaying: dict[OutboxRelay, asyncio.Task[None]] = {}
        self.waiting: list[asyncio.Task[None]] = []
        """The stops of consumers that are not its own, awaited before its relays end."""
        self.task: asyncio.Task[Any] | None = None
        self.loop: asyncio.AbstractEventLoop | None = None
        self._asked = False

    def stop(self) -> None:
        """Ends the run gracefully, however often it is called."""
        if not self._left_behind():
            self.stopping.set()

    def request_stop(self) -> None:
        """Ends the run gracefully, and at once when it is called again."""
        if self._left_behind():
            return
        if self._asked and not self.forced:
            self.forced = True
            for consumer in self.started():
                consumer._hurry_stop(0, True)
            for waiting in self.waiting:
                waiting.cancel()
            for relay, task in self.relaying.items():
                relay._hurry(task)
        self._asked = True
        self.stop()

    async def start(self, consumer: Consumer) -> None:
        if consumer.state in ("created", "stopped"):  # else its start is refused, and another run may have it
            consumer._run_by = self
            self._started.append(consumer)
        await consumer.start()

    def started(self) -> list[Consumer]:
        """The consumers it starts or started, without those that another run has started since."""
        return [consumer for consumer in self._started if consumer._run_by is self]

    async def stop_consumer(self, consumer: Consumer) -> None:
        """Stops one of its consumers, hurried when the run was asked twice by the time this begins."""
        if self.forced:
            await consumer._stop_for_run(0, True)
        else:
            await consumer._stop_for_run()

    def _left_behind(self) -> bool:
        """Whether its event loop was closed while it was pending: nothing of it runs any more."""
        return self.loop is not None and self.loop.is_closed()

    def relay_ended(self, task: asyncio.Task[None]) -> None:
        """Ends the run with a relay that failed, or with the last one when it has no consumers."""
        failed = not task.cancelled() and task.exception() is not None
        if failed or not (self.consumers or [other for other in self.relaying.values() if not other.done()]):
            self.stop()  # never like a second signal


class Client:
    """Entry point of fanferro: connection, resources, publishing and consumers.

    Connects to AWS (or MiniStack, or the in-memory broker), declares topics, queues and
    subscriptions, publishes, and runs consumers.

    Example::

        client = fanferro.Client(region="eu-west-1", source="urn:service:orders")
        orders = client.topic("orders", provisioning=fanferro.Provisioning.ensure())
        worker = client.queue("orders-worker", dead_letter=fanferro.DeadLetterQueue("orders-worker-dlq"))
        client.subscription(orders, worker)

        async with client:
            await orders.publish(OrderCreated(id=1))

    Args:
        region: AWS region (default: environment/profile).
        endpoint_url: Custom endpoint, e.g. ``"http://localhost:4566"`` for MiniStack.
        profile: Named AWS profile.
        credentials: Static credentials (default: the AWS provider chain).
        account_id: AWS account id (avoids an STS call when deriving topic ARNs). With ``broker``, the account the
            client acts as (default: the broker's).
        queue_prefix: Prepended as is to every queue name, dead-letter queues included, e.g.
            ``"staging-"`` when several environments share an AWS account (letters, digits, ``-``
            and ``_``). Queues are always declared and referred to without it, while
            ``queue.name``, events and metrics carry the prefixed name. Opt a queue out with
            ``prefixed=False``; a queue given by ``url`` is never prefixed.
        topic_prefix: Prepended as is to every topic name, like ``queue_prefix``; a topic given by
            ``arn`` is never prefixed.
        bucket_prefix: Prepended as is to the bucket of every :class:`~fanferro.LargePayloads`
            setting, the client's and those of topics and queues, e.g. ``"staging-"`` (lowercase
            letters, digits, ``-`` and ``.``, like S3 bucket names). Opt a bucket out with
            ``LargePayloads(prefixed=False)``. Consumers read payloads only from the buckets their
            client offloads to, prefix included, unless ``PayloadFetch(allowed_buckets=...)``
            lists others.
        source: CloudEvents ``source`` of published messages, e.g. ``"urn:service:orders"`` (only
            carried by CloudEvents envelopes).
        envelope: Envelope for publishing (default: :class:`~fanferro.envelopes.Raw`: the payload
            is the body, the message id and type travel in attributes). Pass
            ``fanferro.envelopes.CloudEvents()`` for self-describing CloudEvents.
        accept_envelopes: Envelopes consumers try, in order (default: CloudEvents JSON,
            CloudEvents protobuf, AWS notifications, raw).
        codecs: Codec registry (default: protobuf, pydantic, msgspec, AWS notifications, dataclass, bytes, text,
            JSON).
        naming: Fallback function naming message classes (default: ``cls.__name__``).
        large_payloads: Claim-check offloading of large messages to S3.
        payload_fetch: How consumers download offloaded payloads.
        telemetry: OpenTelemetry settings (no-op without ``opentelemetry-api``).
        logging: Event logging configuration.
        provisioning: Default provisioning policy of declared resources.
        aws_retry: Retries of individual AWS calls.
        timeouts: Timeouts of AWS calls.
        publish_retry_attempts: Attempts for batch entries the service reports as failed with a
            retryable error (or leaves out of its response), and for checksum mismatches. A batch
            call that fails as a whole is retried by the AWS SDK only (``aws_retry``), except that the
            entries of one SNS refuses as invalid are sent one by one.
        verify_md5: Verify SQS MD5 digests of sent and received messages (opt-in; TLS already
            protects messages in transit).
        verify_sns_signatures: Verify the signatures of SNS notifications (subscriptions without
            raw message delivery) and subscription confirmations before consumers unwrap them, with
            the certificate SNS serves on the endpoint of the topic's region: whoever can send to a
            queue can write a document shaped like a notification of any topic. A message whose
            signature does not verify fails to decode. SNS does not sign the notifications of FIFO
            topics: they are unwrapped, with :attr:`Message.topic_verified
            <fanferro.Message.topic_verified>` ``False``. On by default; turn it off for emulators that
            do not sign (MiniStack, LocalStack). The in-memory broker signs as SNS does.
        split_batches_by_trace_header: Send the entries of a batch publish to a topic in separate
            ``PublishBatch`` calls per X-Ray trace header, so that each message keeps its
            ``X-Amzn-Trace-Id``: SNS takes one per call. Off by default: a call whose entries have
            different trace headers (prepared messages of an outbox relay) sends none, and trace
            context still travels in the ``traceparent`` attribute.
        publish_middleware: Middleware wrapping message preparation.
        consume_middleware: Middleware wrapping every handler of every consumer.
        broker: Use an in-memory broker instead of AWS (see :mod:`fanferro.testing`).
        event_buffer: Maximum buffered core events (excess events are dropped and reported).
        app_name: Application name added to the AWS user agent.
        auto_provision: Provision every declared resource when entering ``async with client``
            (fail fast on missing or misconfigured infrastructure).
        startup_patience: How long ``async with client`` goes on trying to provision while AWS
            throttles it, in seconds or a ``timedelta`` (default 5 minutes; 0 gives up after the
            first five attempts, about 8 seconds, as other errors do at once or after these). A
            process that ended instead would be restarted, together with every other one, and ask
            AWS all over again. Meanwhile the client is live but not ready (:mod:`fanferro.health`).
    """

    def __init__(
        self,
        *,
        region: str | None = None,
        endpoint_url: str | None = None,
        profile: str | None = None,
        credentials: Credentials | None = None,
        account_id: str | None = None,
        queue_prefix: str = "",
        topic_prefix: str = "",
        bucket_prefix: str = "",
        source: str = "fanferro",
        envelope: Envelope | None = None,
        accept_envelopes: Sequence[Envelope] | None = None,
        codecs: CodecRegistry | Iterable[Codec] | None = None,
        naming: Callable[[type], str] | None = None,
        large_payloads: LargePayloads | None = None,
        payload_fetch: PayloadFetch | None = None,
        telemetry: Telemetry | None = None,
        logging: LoggingConfig | None = None,
        provisioning: Provisioning | None = None,
        aws_retry: AwsRetry | None = None,
        timeouts: Timeouts | None = None,
        publish_retry_attempts: int = 4,
        verify_md5: bool = False,
        verify_sns_signatures: bool = True,
        split_batches_by_trace_header: bool = False,
        publish_middleware: Sequence[PublishMiddleware] = (),
        consume_middleware: Sequence[ConsumeMiddleware] = (),
        broker: MemoryBroker | None = None,
        event_buffer: int = 10_000,
        app_name: str | None = None,
        auto_provision: bool = True,
        startup_patience: Duration = 300.0,
    ) -> None:
        check_options(Client.__init__, locals())
        check_function(naming, "naming")
        self.queue_prefix: str = _checked_prefix("queue_prefix", "queue", queue_prefix)
        self.topic_prefix: str = _checked_prefix("topic_prefix", "topic", topic_prefix)
        self.bucket_prefix: str = _checked_bucket_prefix(bucket_prefix)
        if large_payloads is not None:
            large_payloads.bucket_name(self.bucket_prefix)  # fail fast on a name S3 rejects
        self.region = region
        self.endpoint_url: str | None = endpoint_url
        # Checked on the way, and kept for repr(): the URL itself may hold a password.
        shown = None if endpoint_url is None or broker is not None else _core.endpoint_without_secrets(endpoint_url)
        self._shown_endpoint = shown
        self.profile = profile
        self.credentials = credentials
        self.account_id = account_id
        self.source = source
        self.envelope: Envelope = envelope or Raw()
        self.accept_envelopes: tuple[Envelope, ...] | None = as_tuple(accept_envelopes)
        self.codecs: CodecRegistry
        if isinstance(codecs, CodecRegistry):
            self.codecs = codecs
        else:
            self.codecs = CodecRegistry(codecs) if codecs is not None else CodecRegistry()
        self.types: MessageTypes = MessageTypes(self.codecs, naming)
        self.large_payloads = large_payloads
        self.payload_fetch: PayloadFetch = payload_fetch or PayloadFetch()
        self.provisioning: Provisioning = provisioning or Provisioning()
        self.aws_retry: AwsRetry = aws_retry or AwsRetry()
        self.timeouts: Timeouts = timeouts or Timeouts()
        self.publish_retry_attempts = publish_retry_attempts
        self.startup_patience: float = seconds(startup_patience, "startup_patience")
        self.verify_md5 = verify_md5
        self.verify_sns_signatures = verify_sns_signatures
        self.split_batches_by_trace_header = split_batches_by_trace_header
        self.publish_middleware: list[PublishMiddleware] = list(publish_middleware)
        self.consume_middleware: list[ConsumeMiddleware] = list(consume_middleware)
        self.broker = broker
        self.event_buffer = event_buffer
        self.app_name = app_name
        self.auto_provision = auto_provision
        self.events: EventDispatcher = EventDispatcher(logging)
        self.events.on_change(self._update_event_filter)
        self._telemetry = TelemetryRuntime(telemetry, _core.__version__)
        self._core_client: CoreClient | None = None
        self._redrives_started = False
        self._closes = 0  # a redrive that resolves its queues notices a close() meanwhile
        self._connect_lock: LoopLocal[asyncio.Lock] = LoopLocal(asyncio.Lock)
        self._queue_policy_locks: LoopLocal[dict[str, asyncio.Lock]] = LoopLocal(dict)
        """One lock per queue ARN, held while a subscription rewrites that queue's policy."""
        self._topics: dict[str, Topic] = {}
        self._queues: dict[str, Queue] = {}
        self._subscriptions: list[Subscription] = []
        self._consumers: list[Consumer] = []
        self._running_consumers: set[Consumer] = set()
        self._pending_runs: weakref.WeakSet[PendingRun] = weakref.WeakSet()
        """Calls of ``run()`` of consumers and relays that have not begun, also of those that others replaced."""
        self._replaced: set[Consumer] = set()
        """Those that were asked to stop and have not yet, while another was created in their place."""
        self._runs: weakref.WeakSet[_Run] = weakref.WeakSet()
        """The calls of :meth:`run` that have not returned. The coroutine of each holds it: one that nobody awaits
        takes it along."""
        self._begun_runs: set[_Run] = set()
        """Those whose task has begun, and so the tasks: the event loop holds tasks weakly."""
        self._trace_warned: set[tuple[str, str, str]] = set()
        """The destinations (kind and name) and the limits for which trace context was left out of a message."""
        self._consumers_ended = 0
        """How often a consumer stopped: its handlers may have added to an outbox since the relay last looked."""
        self._relays: list[OutboxRelay | weakref.ref[OutboxRelay]] = []
        """Outbox relays created with this client: held weakly those that the application drives itself."""
        self._idle_relays_told: weakref.WeakSet[OutboxRelay] = weakref.WeakSet()
        """The relays that a warning has said nobody runs."""
        this = weakref.ref(self)  # telemetry outlives a client that is gone
        self._telemetry.watch_relays(lambda: client.relays if (client := this()) is not None else ())
        self._pump_users = 0
        self._pump_task: asyncio.Task[None] | None = None
        self._entered = 0  # `async with client` blocks open: the last one to exit closes the client
        self._entering = 0  # blocks connecting and provisioning
        self._closed = False
        self._provisioned = False
        self._starting: set[asyncio.Event] = set()
        """Set by :meth:`close`: one for each ``async with client`` that waits for throttled resources."""
        """Whether everything declared was provisioned once (later subscriptions resolve before publishing)."""
        self._create_payload_buckets = False
        """Create every large payload bucket while provisioning, as if it set ``create_bucket`` (memory clients)."""

    # -- connection ------------------------------------------------------------------------

    def _client_config(self) -> dict[str, Any]:
        return {
            "offload": self.large_payloads.to_core(self.bucket_prefix) if self.large_payloads is not None else None,
            "fetch": self.payload_fetch.to_core(),
            "publish_retry": {"max_attempts": self.publish_retry_attempts, "initial_backoff": 0.1, "max_backoff": 5.0},
            "verify_md5": self.verify_md5,
            "verify_sns_signatures": self.verify_sns_signatures,
            "split_batches_by_trace_header": self.split_batches_by_trace_header,
            "event_capacity": self.event_buffer,
        }

    def _aws_config(self) -> dict[str, Any]:
        return {
            "region": self.region,
            "endpoint_url": self.endpoint_url,
            "profile": self.profile,
            "credentials": self.credentials.to_core() if self.credentials is not None else None,
            "account_id": self.account_id,
            "app_name": self.app_name,
            "retry": self.aws_retry.to_core(),
            "timeouts": self.timeouts.to_core(),
        }

    async def _core(self) -> CoreClient:
        if self._core_client is not None:
            return self._core_client
        async with self._connect_lock.get():
            if self._core_client is None:
                if self.broker is not None:
                    core = CoreClient.memory(self.broker, self._client_config(), self.account_id)
                else:
                    core = await CoreClient.connect(self._aws_config(), self._client_config())
                for destination in [*self._topics.values(), *self._queues.values()]:
                    destination._add_own_payload_bucket(core)
                self._core_client = core
                self._update_event_filter()
                self._telemetry.watch_client(core.metrics)
        return self._core_client

    async def connect(self) -> None:
        """Connects to AWS eagerly (otherwise the first operation connects)."""
        await self._core()
        self._closed = False

    async def __aenter__(self) -> Self:
        """Connects, starts dispatching events and provisions (``auto_provision``).

        Blocks may nest or overlap (a component entering the application's client): each one
        provisions, and only the exit of the last one open closes the client.
        """
        self._entering += 1
        try:
            await self._core()
            self._entered += 1
            self._acquire_pump()
            self._closed = False
            if self.auto_provision:
                try:
                    await self._provision_patiently()
                except BaseException:
                    await self.__aexit__()  # closes the client unless another block is open
                    raise
        finally:
            self._entering -= 1
        return self

    async def _provision_patiently(self) -> None:
        """Provisions what is declared, and what AWS throttled again for up to ``startup_patience``."""
        started = monotonic()
        delay, maximum = _STARTUP_BACKOFF
        done: _Provisioned = {}
        closed = asyncio.Event()
        self._starting.add(closed)
        try:
            for attempt in itertools.count(1):
                try:
                    await self._provision((), done)
                except ProvisioningError as error:
                    pause = delay * random.uniform(0.5, 1)  # so that processes don't ask in step
                    if not _throttled(error) or monotonic() - started + pause > self.startup_patience:
                        raise
                    self.events.emit(
                        EventKind.RESOURCE_RETRIED,
                        f"AWS throttles provisioning; trying again in {pause:.0f} s",
                        exception=error.report.error,
                        resource=error.report.kind,
                        name=error.report.name,
                        attempt=attempt,
                        delay=pause,
                    )
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(closed.wait(), pause)
                    if closed.is_set():
                        raise  # nobody waits for the resources any more
                    delay = min(delay * 2, maximum)
                else:
                    return
        finally:
            self._starting.discard(closed)

    async def __aexit__(self, *exc_info: object) -> None:
        if self._entered > 1:
            self._entered -= 1
            self._release_pump()
            return
        await self.close()

    async def close(self) -> None:
        """Stops running consumers (concurrently) and outbox relays, flushes events and waits for async hooks.

        The relays stop after the consumers, with one more round for what their last handlers added, and mark
        what they published first.

        Called by a consumer's handler, it begins that consumer's stop, which waits for the
        handler (see :meth:`Consumer.stop`), and returns: the close completes in the background
        once the consumer stopped. So it does when a method of a running outbox relay's store awaits it. Await it
        there directly: through a task in between (``asyncio.gather()``) it waits for itself, until the consumer's
        ``drain_timeout`` or the relay's 30 seconds for a call of its store ran out.
        Redrives and deletes in progress stop with a :class:`RedriveError <fanferro.RedriveError>`
        or :class:`DeleteMessagesError <fanferro.DeleteMessagesError>` once they released their
        messages. Closes the client also inside nested ``async with client``
        blocks.
        """
        from fanferro.consumer import _begun_task

        self._closed = True  # not ready from now on, see health()
        for closed in self._starting:
            closed.set()
        for run in list(self._runs):  # one that has not begun, or still starts its consumers, starts nothing more
            run.stop()
        for pending in list(self._pending_runs):
            pending.stopped = True
        consumers = list(self._running_consumers)
        for consumer in consumers:
            # Before the first await: a close() cancelled at once still stops every consumer (the
            # stops run as tasks of their own), like a cancelled consumer.stop().
            consumer._begin_stop_now()
        relays = [relay for relay in self.relays if relay.state in ("running", "stopping")]
        if any(consumer._within_handler() for consumer in consumers) or any(relay._within_round() for relay in relays):
            if self._closing is None or self._closing.done():  # one close in the background
                # Kept: the loop holds tasks weakly.
                self._closing = asyncio.get_running_loop().create_task(self._close_after_stops())
            return
        # Shielded: when this close() is cancelled, the consumers go on stopping, and the relays publish what the last
        # handlers add.
        stops = await asyncio.shield(_begun_task(_stop_in_order(consumers, relays), "fanferro-client-close"))
        for relay in relays:  # also one that ended and was run again meanwhile
            relay._stop_for_run(one_more=bool(consumers) or None)
        await asyncio.gather(*(relay._wait_ended() for relay in relays))
        failure = next((result for result in stops if isinstance(result, BaseException)), None)
        await self._stop_redrives()
        if self._entered:
            self._entered = 0
            self._release_pump()
        await self._stop_pump()
        self._drain_core_events()
        self._telemetry.client_closed()
        await self.events.flush()
        if failure is not None:
            raise failure

    async def _stop_redrives(self) -> None:
        """Stops redrives and deletes, and waits (a while) until they released their messages.

        Those cancelled before are waited for too. The core finishes their batch and releases the
        rest on its own; a process that exits before would leave the messages hidden until their
        visibility timeout runs out.
        """
        self._closes += 1
        if not self._redrives_started or self._core_client is None:
            return
        # Every close() waits, also one made while another waits or after one was cancelled.
        with contextlib.suppress(TimeoutError, FanferroError):
            await asyncio.wait_for(self._core_client.stop_background(), _REDRIVE_STOP_TIMEOUT)

    async def _close_after_stops(self) -> None:
        """Closes the client in a task of its own (see :meth:`close` called by a handler)."""
        try:
            await self.close()
        except Exception as error:  # noqa: BLE001 - nobody awaits this task: report the failure
            self.events.emit(EventKind.CONSUMER_ERROR, "closing the client failed", exception=error)

    _closing: asyncio.Task[None] | None = None

    # -- events ----------------------------------------------------------------------------

    @overload
    def on(self, selector: KindSelector, hook: EventHook) -> Callable[[], None]: ...
    @overload
    def on[H: EventHook](self, selector: KindSelector) -> Callable[[H], H]: ...
    def on(self, selector: KindSelector, hook: EventHook | None = None) -> Any:
        """Registers an event hook (sync or async) for kinds or glob patterns like ``"message.*"``.

        Usable as a decorator (``@client.on("message.dead_lettered")``) or directly, in which case
        it returns an unsubscribe function.
        """
        if hook is not None:
            return self.events.subscribe(selector, hook)

        def decorate[H: EventHook](function: H) -> H:
            self.events.subscribe(selector, function)
            return function

        return decorate

    def _update_event_filter(self) -> None:
        if self._core_client is not None:
            self._core_client.set_event_filter([kind.value for kind in self.events.enabled_kinds()])

    def _dispatch_core(self, raw_events: Iterable[Mapping[str, Any]]) -> None:
        for raw in raw_events:
            try:
                event = Event.from_core(raw)
            except (KeyError, ValueError):
                continue
            self.events.dispatch(event)

    def _drain_core_events(self) -> None:
        """Dispatches buffered core events (used when no event pump is running)."""
        core = self._core_client
        if core is None or (self._pump_task is not None and not self._pump_task.done()):
            return
        self._dispatch_core(core.drain_events(max(self.event_buffer, 1)))
        self._report_dropped(core)

    async def _flush_core_events(self) -> None:
        """Dispatches every event the core emitted so far, also while an event pump is running."""
        task, core = self._pump_task, self._core_client
        if task is None or task.done():
            self._drain_core_events()
        elif task.get_loop() is asyncio.get_running_loop():
            # A pump that is not the current one any more dispatches what its pending wait took, then
            # all that is buffered, and ends.
            self._pump_task = None
            try:
                if core is not None:
                    core.wake_events()
                await asyncio.wait({task}, timeout=5.0)
            finally:
                if self._pump_task is None:
                    self._pump_task = task
                    if self._pump_users > 0:
                        self._start_pump()

    def _report_dropped(self, core: CoreClient) -> None:
        dropped = core.take_dropped_events()
        if dropped:
            self.events.emit(EventKind.EVENTS_DROPPED, f"{dropped} events were dropped (buffer full)", dropped=dropped)

    def _acquire_pump(self) -> None:
        self._pump_users += 1
        if self._pump_task is None or self._pump_task.done():
            self._start_pump()

    def _start_pump(self) -> None:
        self._pump_task = asyncio.get_running_loop().create_task(self._pump(), name="fanferro-events")

    def _release_pump(self) -> None:
        self._pump_users = max(0, self._pump_users - 1)
        if self._pump_users == 0 and self._core_client is not None:
            # The pump dispatches what its pending wait already took, then exits on its own
            # (cancelling it could drop events that wait had taken from the buffer).
            self._core_client.wake_events()

    async def _stop_pump(self) -> None:
        task = self._pump_task
        self._pump_task = None
        self._pump_users = 0
        if task is None or task.done() or task.get_loop() is not asyncio.get_running_loop():
            return  # nothing to wait for (a task of an event loop that ended, cancelled with it)
        if self._core_client is not None:
            self._core_client.wake_events()
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=5.0)
        except TimeoutError:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, RuntimeError):
                await task
        except RuntimeError:
            pass

    async def _pump(self) -> None:
        try:
            core = await self._core()
        except Exception:  # noqa: BLE001 - the operation that needs the connection raises the error
            return
        current = asyncio.current_task()
        # Now and then, since log levels may change; and here, since a Lambda invocation starts a new pump.
        self._update_event_filter()
        refreshed = monotonic()
        try:
            while self._pump_users > 0 and self._pump_task is current:
                events = await core.next_events(256, _EVENTS_WAIT)
                self._dispatch_core(events)
                self._report_dropped(core)
                if monotonic() - refreshed > 10:
                    refreshed = monotonic()
                    self._update_event_filter()
        finally:
            self._dispatch_core(core.drain_events(max(self.event_buffer, 1)))
            self._report_dropped(core)

    # -- resources -------------------------------------------------------------------------

    def topic(
        self,
        name: str | None = None,
        *,
        arn: str | None = None,
        prefixed: bool = True,
        attributes: TopicAttributes | Mapping[str, str] | None = None,
        tags: Mapping[str, str] | None = None,
        provisioning: Provisioning | None = None,
        envelope: Envelope | None = None,
        large_payloads: LargePayloads | _Unset | None = _UNSET,
        group_id: GroupId | None = None,
        codec: Codec | str | None = None,
    ) -> Topic:
        """Declares (or returns the already declared) SNS topic.

        Args:
            name: Topic name without the client's ``topic_prefix`` (``.fifo`` suffix for FIFO
                topics). Optional when ``arn`` is given.
            arn: Topic ARN (skips deriving it from the account id). The topic is then named as in
                the ARN (or by ``name``), without the prefix. A topic of another account or region
                is never created: provisioning fails while it does not exist.
            prefixed: Prepend the client's ``topic_prefix`` to ``name`` (``False`` for a topic
                shared by several environments).
            attributes: Desired attributes (:class:`~fanferro.TopicAttributes` or raw AWS names).
            tags: Desired tags.
            provisioning: Provisioning policy (default: the client's).
            envelope: Envelope for this topic (default: the client's).
            large_payloads: Claim-check settings for this topic (``None`` disables offloading).
            group_id: Default FIFO group id or a function computing it from the message.
            codec: Codec (or codec name) for this topic.
        """
        check_options(Client.topic, locals())
        if arn is not None:
            # The ARN identifies the topic itself, so its name is used as is.
            name = _resource_name("topic", arn.rsplit(":", 1)[-1] if name is None else name)
        elif name is not None:
            name = _resource_name("topic", name, self.topic_prefix if prefixed else "")
        else:
            raise ConfigurationError("topic() needs a name or an arn")
        existing = self._topics.get(name)
        if existing is not None:
            given = _given(
                arn=arn,
                attributes=attributes_to_aws(attributes) if attributes is not None else None,
                tags=dict(tags) if tags is not None else None,
                provisioning=provisioning,
                envelope=envelope,
                group_id=group_id,
                codec=codec,
            )
            if large_payloads is not _UNSET:  # None (no offloading) is a setting too
                given["large_payloads"] = large_payloads
            _conflicts("topic", name, existing._settings(), given)
            return existing
        topic = Topic(
            self,
            name,
            arn=arn,
            attributes=attributes,
            tags=tags,
            provisioning=provisioning,
            envelope=envelope,
            large_payloads=large_payloads,
            group_id=group_id,
            codec=codec,
        )
        self._topics[name] = topic
        return topic

    def queue(
        self,
        name: str | None = None,
        *,
        url: str | None = None,
        owner_account_id: str | None = None,
        prefixed: bool = True,
        attributes: QueueAttributes | Mapping[str, str] | None = None,
        tags: Mapping[str, str] | None = None,
        dead_letter: DeadLetterQueue | None = None,
        provisioning: Provisioning | None = None,
        envelope: Envelope | None = None,
        large_payloads: LargePayloads | _Unset | None = _UNSET,
        group_id: GroupId | None = None,
        codec: Codec | str | None = None,
    ) -> Queue:
        """Declares (or returns the already declared) SQS queue.

        Args:
            name: Queue name without the client's ``queue_prefix`` (``.fifo`` suffix for FIFO
                queues). Optional when ``url`` is given.
            url: Queue URL (skips ``GetQueueUrl``). The queue is then named as in the URL (or by
                ``name``), without the prefix.
            owner_account_id: Owner account for cross-account queues.
            prefixed: Prepend the client's ``queue_prefix`` to ``name`` (``False`` for a queue
                shared by several environments).
            attributes: Desired attributes (:class:`~fanferro.QueueAttributes` or raw AWS names).
            tags: Desired tags.
            dead_letter: Dead-letter queue to provision and wire up with a redrive policy.
            provisioning: Provisioning policy (default: the client's).
            envelope: Envelope for messages sent to this queue (default: the client's).
            large_payloads: Claim-check settings for this queue (``None`` disables offloading).
            group_id: Default FIFO group id or a function computing it from the message.
            codec: Codec (or codec name) for this queue.
        """
        check_options(Client.queue, locals())
        if url is not None:
            # The URL identifies the queue itself, so its name is used as is.
            name = _resource_name("queue", url.rstrip("/").rsplit("/", 1)[-1] if name is None else name)
        elif name is not None:
            name = _resource_name("queue", name, self.queue_prefix if prefixed else "")
        else:
            raise ConfigurationError("queue() needs a name or a url")
        existing = self._queues.get(name)
        if existing is not None:
            given = _given(
                url=url,
                owner_account_id=owner_account_id,
                attributes=attributes_to_aws(attributes) if attributes is not None else None,
                tags=dict(tags) if tags is not None else None,
                dead_letter=dead_letter,
                provisioning=provisioning,
                envelope=envelope,
                group_id=group_id,
                codec=codec,
            )
            if large_payloads is not _UNSET:  # None (no offloading) is a setting too
                given["large_payloads"] = large_payloads
            _conflicts("queue", name, existing._settings(), given)
            return existing
        queue = Queue(
            self,
            name,
            url=url,
            owner_account_id=owner_account_id,
            attributes=attributes,
            tags=tags,
            dead_letter=dead_letter,
            provisioning=provisioning,
            envelope=envelope,
            large_payloads=large_payloads,
            group_id=group_id,
            codec=codec,
        )
        self._queues[name] = queue
        return queue

    def subscription(
        self,
        topic: Topic | str,
        queue: Queue | str,
        *,
        raw_message_delivery: bool | None = None,
        filter_policy: Mapping[str, Any] | None = None,
        filter_policy_scope: Literal["MessageAttributes", "MessageBody"] | None = None,
        dead_letter_queue: Queue | str | None = None,
        manage_queue_policy: bool | None = None,
        provisioning: Provisioning | None = None,
    ) -> Subscription:
        """Declares (or returns the already declared) subscription of ``queue`` to ``topic``.

        Declaring it again returns the same subscription; settings that differ from the first
        declaration raise :class:`~fanferro.ConfigurationError`. A subscription declared after the
        client provisioned everything (``async with client`` or ``await client.provision()``) is
        resolved before the topic's next ``publish``, ``publish_batch`` or ``prepare``, so messages
        published after the declaration reach the queue.

        Args:
            topic: Topic handle, or a topic name (the client's ``topic_prefix`` is prepended).
            queue: Queue handle, or a queue name (the client's ``queue_prefix`` is prepended).
            raw_message_delivery: Deliver messages unwrapped (default ``True``, recommended; attributes
                become SQS message attributes). fanferro also understands wrapped SNS notifications.
            filter_policy: SNS filter policy, e.g. ``{"fanferro.type": ["orders.created"]}``.
            filter_policy_scope: ``"MessageAttributes"`` (default) or ``"MessageBody"``.
            dead_letter_queue: Queue (handle or name) receiving messages SNS fails to deliver.
            manage_queue_policy: Allow the topic to send to the queue (and the dead-letter queue;
                default ``True``).
            provisioning: Provisioning policy (default: the client's).
        """
        check_options(Client.subscription, locals())
        topic_handle = topic if isinstance(topic, Topic) else self.topic(topic)
        queue_handle = queue if isinstance(queue, Queue) else self.queue(queue)
        dead_letter_handle = (
            dead_letter_queue
            if isinstance(dead_letter_queue, Queue) or dead_letter_queue is None
            else self.queue(dead_letter_queue)
        )
        for existing in self._subscriptions:
            if existing.topic is topic_handle and existing.queue is queue_handle:
                given = _given(
                    raw_message_delivery=raw_message_delivery,
                    filter_policy=dict(filter_policy) if filter_policy is not None else None,
                    filter_policy_scope=filter_policy_scope,
                    dead_letter_queue=dead_letter_handle,
                    manage_queue_policy=manage_queue_policy,
                    provisioning=provisioning,
                )
                _conflicts("subscription", existing.name, existing._settings(), given)
                return existing
        subscription = Subscription(
            self,
            topic_handle,
            queue_handle,
            raw_message_delivery=True if raw_message_delivery is None else raw_message_delivery,
            filter_policy=filter_policy,
            filter_policy_scope=filter_policy_scope,
            dead_letter_queue=dead_letter_handle,
            manage_queue_policy=True if manage_queue_policy is None else manage_queue_policy,
            provisioning=provisioning,
        )
        self._subscriptions.append(subscription)
        if self._provisioned:
            # Provisioning already ran: without this, messages published to the topic before a
            # consumer of the queue starts would reach no queue and be lost.
            topic_handle._pending_subscriptions.append(subscription)
        return subscription

    def _declared_queue(self, name: str, *, prefixed: bool = True) -> Queue | None:
        """The queue already declared under ``name`` (as :meth:`queue` would name it), if any."""
        return self._queues.get(_resource_name("queue", name, self.queue_prefix if prefixed else ""))

    @property
    def topics(self) -> dict[str, Topic]:
        """Declared topics by AWS name (with the ``topic_prefix``)."""
        return dict(self._topics)

    @property
    def queues(self) -> dict[str, Queue]:
        """Declared queues by AWS name (with the ``queue_prefix``)."""
        return dict(self._queues)

    @property
    def subscriptions(self) -> list[Subscription]:
        """Declared subscriptions."""
        return list(self._subscriptions)

    async def provision(self, *resources: Topic | Queue | Subscription) -> list[ProvisioningReport | BaseException]:
        """Resolves resources according to their provisioning policies.

        Without arguments, provisions everything declared on the client (topics, queues with their
        dead-letter queues, subscriptions, and the large payload buckets whose settings set
        ``create_bucket``: the client's and those of topics and queues). Given resources, it
        provisions those and the buckets of the given topics and queues. A
        :func:`~fanferro.testing.memory_client` whose provisioning policy creates resources creates
        every large payload bucket, as if each set ``create_bucket``. Errors are raised according
        to each resource's failure modes; resources configured to only log failures are reported as
        exceptions in the returned list.

        Buckets, topics and queues are resolved concurrently (up to 8 at a time), then the
        subscriptions, those of the same queue one after another. When a resource raises, the
        others finish first, and the error of the first in declaration order is raised.
        """
        return await self._provision(resources)

    async def _provision(
        self, resources: tuple[Topic | Queue | Subscription, ...], done: _Provisioned | None = None
    ) -> list[ProvisioningReport | BaseException]:
        """:meth:`provision`, leaving out what is in ``done`` and adding what need not be tried again.

        With ``done``, an error that waiting cannot help is raised rather than one before it that it can.
        """
        starting = done is not None
        done = {} if done is None else done
        if not resources:
            self._provisioned = True
        targets: list[Topic | Queue | Subscription] = list(resources) or [
            *self._topics.values(),
            *self._queues.values(),
            *self._subscriptions,
        ]
        settings = [] if resources else [self.large_payloads]
        settings += [target.large_payloads for target in targets if isinstance(target, Topic | Queue)]
        # Each bucket once, in declaration order (several resources may share one).
        buckets: dict[str, str | None] = {}
        for s in settings:
            if s is not None and (s.create_bucket or self._create_payload_buckets):
                bucket_name = s.bucket_name(self.bucket_prefix)
                if bucket_name not in done:
                    buckets.setdefault(bucket_name, s.bucket_owner)
        limit = asyncio.Semaphore(_PROVISION_CONCURRENCY)

        async def bucket(name: str, owner: str | None) -> BaseException | None:
            async with limit:
                try:
                    core = await self._core()
                    report = ProvisioningReport.from_core(await core.ensure_bucket(name, True, owner))
                    await self._settle_report(report, Provisioning.create_missing())
                except Exception as error:  # noqa: BLE001 - raised below, once the others have finished
                    return error
            done[name] = report
            return None

        async def resolve(resource: Topic | Queue | Subscription) -> ProvisioningReport | BaseException:
            if id(resource) in done:
                return done[id(resource)]
            async with limit:
                try:
                    info = await resource._resolve(force=True)
                except Exception as error:  # noqa: BLE001 - raised below, once the others have finished
                    return settled(resource, error)
            report = resource.last_report
            if report is None:
                report = ProvisioningReport(kind=resource.kind, name=resource.name, status="found", resource=info)
            return settled(resource, report)

        def settled(
            resource: Topic | Queue | Subscription, outcome: ProvisioningReport | BaseException
        ) -> ProvisioningReport | BaseException:
            if not _raises(outcome):
                done[id(resource)] = outcome
            return outcome

        async def in_turn(group: list[Subscription]) -> list[ProvisioningReport | BaseException]:
            return [await resolve(subscription) for subscription in group]

        queues = [target for target in targets if isinstance(target, Queue)]
        # The dead-letter queue of a queue provisioned here comes with that queue's report (its
        # ensure_queue provisions it first): looking it up on its own again would repeat the calls.
        adopted = {
            id(queue._dead_letter_queue)
            for queue in queues
            if queue.dead_letter is not None and queue._dead_letter_queue is not None
        }
        first = [target for target in targets if not isinstance(target, Subscription) and id(target) not in adopted]
        outcomes: dict[int, ProvisioningReport | BaseException] = {}
        for queue in queues:
            queue._adopted = None
        try:
            # Buckets, topics and queues at once (at most _PROVISION_CONCURRENCY of them).
            failed, resolved = await asyncio.gather(
                asyncio.gather(*(bucket(name, owner) for name, owner in buckets.items())),
                asyncio.gather(*map(resolve, first)),
            )
            outcomes.update(zip(map(id, first), resolved, strict=True))
            for queue in queues:
                if id(queue) in adopted:
                    # None when its queue failed before provisioning it: then it is resolved alone.
                    outcome = queue._adopted
                    outcomes[id(queue)] = await resolve(queue) if outcome is None else settled(queue, outcome)
        finally:
            for queue in queues:
                queue._adopted = None
        _raise_first(
            [*failed, *(outcomes[id(target)] for target in targets if id(target) in outcomes)], throttled_last=starting
        )
        # Subscriptions after the topics and queues they need. Those sharing a queue would wait for
        # each other's policy writes anyway (_queue_policy_turn), so they run one after another in
        # declaration order, without taking the slots of subscriptions of other queues meanwhile.
        groups = _sharing_queues([target for target in targets if isinstance(target, Subscription)])
        for group, results in zip(groups, await asyncio.gather(*map(in_turn, groups)), strict=True):
            outcomes.update(zip(map(id, group), results, strict=True))
        self._drain_core_events()
        ordered = [outcomes[id(target)] for target in targets]
        _raise_first(ordered, throttled_last=starting)
        return ordered

    async def _provision_subscriptions_for(self, queue: Queue) -> None:
        for subscription in self._subscriptions:
            if subscription.queue is queue:
                with contextlib.suppress(ResourceUnavailableError):
                    await subscription.resolve()

    @contextlib.asynccontextmanager
    async def _queue_policy_turn(self, *queue_arns: str | None) -> AsyncGenerator[None]:
        """Holds the locks of the given queues, so one subscription at a time rewrites each queue's policy.

        Subscriptions write the ``Policy`` of their queue (and of their dead-letter queue)
        read-modify-write: two at once could drop the topic the other has just added, and SNS
        would then silently drop that topic's messages. The locks are taken in a fixed order.
        """
        locks = self._queue_policy_locks.get()
        async with contextlib.AsyncExitStack() as stack:
            for arn in sorted({arn for arn in queue_arns if arn}):
                await stack.enter_async_context(locks.setdefault(arn, asyncio.Lock()))
            yield

    async def _ensure(
        self, kind: Literal["queue", "topic", "subscription"], spec: Mapping[str, Any]
    ) -> ProvisioningReport:
        core = await self._core()
        if kind == "queue":
            raw = await core.ensure_queue(spec)
        elif kind == "topic":
            raw = await core.ensure_topic(spec)
        else:
            raw = await core.ensure_subscription(spec)
        self._drain_core_events()
        return ProvisioningReport.from_core(raw)

    async def _settle_report(
        self, report: ProvisioningReport, policy: Provisioning, *, queue_url: str | None = None
    ) -> Any:
        """Applies the policy's failure modes to a provisioning report; returns the resource info.

        ``queue_url`` is the URL a queue was declared with.
        """
        if report.status == "failed":
            mode, reason, kind = policy.on_error, "error", EventKind.RESOURCE_FAILED
        elif report.status == "missing":
            mode, reason, kind = policy.on_missing, "missing", EventKind.RESOURCE_MISSING
        elif report.drift:
            mode, reason, kind = policy.on_drift, "drift", EventKind.RESOURCE_DRIFT
        else:
            return report.resource
        description = self._describe_failure(report, reason, queue_url)
        if mode != "ignore":
            self.events.emit(
                kind,
                description,
                exception=report.error,
                resource=report.kind,
                name=report.name,
                status=report.status,
                drift=[f"{d.attribute}: expected {d.expected!r}, actual {d.actual!r}" for d in report.drift] or None,
            )
        if mode == "raise":
            raise ProvisioningError(description, report)
        if isinstance(mode, Fallback):
            replacement = await maybe_await(mode.handler(ProvisioningFailure(reason=reason, report=report)))  # type: ignore[arg-type]
            self.events.emit(
                EventKind.RESOURCE_FALLBACK,
                f"fallback used for {report.kind} {report.name}",
                resource=report.kind,
                name=report.name,
                reason=reason,
                replacement=getattr(replacement, "name", None),
            )
            if replacement is not None:
                return replacement
        return report.resource if reason == "drift" else None

    @staticmethod
    def _describe_failure(report: ProvisioningReport, reason: str, queue_url: str | None = None) -> str:
        if reason == "missing":
            return f"{report.kind} {report.name} does not exist (enable Provisioning(create=True) to create it)"
        if reason == "drift":
            details = ", ".join(d.attribute for d in report.drift)
            if any(d.attribute == "PendingConfirmation" for d in report.drift):
                return (
                    f"{report.kind} {report.name} waits for its confirmation, and nothing is delivered until then "
                    f"({details}): the queue belongs to another account, whose policy must let the topic send and "
                    "whose consumer confirms it (auto_confirm_subscriptions=True)"
                )
            return (
                f"{report.kind} {report.name} differs from its spec ({details}); "
                "enable Provisioning(update=True) to fix it"
            )
        description = f"provisioning {report.kind} {report.name} failed: {report.error}"
        dead_letter = report.dead_letter
        if (
            dead_letter is None
            or not isinstance(dead_letter.resource, QueueInfo)
            or "RedriveAllowPolicy attribute prevents" not in str(report.error)
        ):
            return description
        # A queue given by its URL may have another name here.
        name = queue_url.rpartition("/")[2] if queue_url else report.name
        arn = f"{dead_letter.resource.arn.rpartition(':')[0]}:{name}"
        declared = next((d.expected for d in dead_letter.drift if d.attribute == "RedriveAllowPolicy"), None)
        if declared is not None and allows_source(declared, arn):
            return (
                f"{description}; the redrive_allow_policy of {dead_letter.name} differs from its spec, which allows "
                "this queue: enable Provisioning(update=True) to apply it"
            )
        return (
            f"{description}; the redrive_allow_policy of {dead_letter.name} must allow this queue: add {arn} to its "
            "sourceQueueArns (byQueue, at most 10), or set it to allowAll"
        )

    # -- consumers -------------------------------------------------------------------------

    def consumer(
        self, queue: Queue | str, handler: AnyHandler | Router | None = None, /, **options: Unpack[ConsumerOptions]
    ) -> Consumer:
        """Creates a consumer for ``queue``.

        Args:
            queue: Queue handle, or a queue name (the client's ``queue_prefix`` is prepended).
            handler: A handler (receives every message), a :class:`~fanferro.Router`, or ``None``
                to add routes later with ``@consumer.route(...)``.
            **options: :class:`~fanferro.Consumer` options, listed by :class:`fanferro.ConsumerOptions`
                (``concurrency``, ``retry``, ``handler_timeout``...) and described in the
                configuration reference.
        """
        from fanferro.consumer import Consumer

        queue_handle = queue if isinstance(queue, Queue) else self.queue(queue)
        if isinstance(handler, Router):
            router = handler
        else:
            router = Router()
            if handler is not None:
                router.add(handler, fallback=True)
        consumer = Consumer(self, queue_handle, router, **options)
        for other in list(self._consumers):
            # A new one for the work of one that ended takes its place. Those that were made side by side don't: each
            # counts, whichever stops first.
            if (other.name, other.queue) == (consumer.name, consumer.queue):
                if other.state == "stopped":
                    self._forget(other)
                elif other._asked_to_stop():
                    self._replaced.add(other)
        self._consumers.append(consumer)
        return consumer

    @property
    def consumers(self) -> list[Consumer]:
        """Consumers created by this client.

        One that stopped leaves when another is created for its queue under its name, or with :meth:`remove`.
        """
        return list(self._consumers)

    def remove(self, target: Consumer | OutboxRelay) -> None:
        """Forgets a consumer or outbox relay that is not to run again: a stopped one counts as work that is not done.

        It leaves :attr:`consumers` or :attr:`relays`, :meth:`health` and so the probes of :mod:`fanferro.health`,
        :meth:`metrics` and what :meth:`run` without arguments runs::

            await consumer.stop()
            client.remove(consumer)

            relay.stop()
            client.remove(relay)  # leaves once its round has ended

        So does one that failed, which the client is not live with, and one that never ran. Starting it again makes it
        count again; a :meth:`run` that was called before does not start it. Removing one that was removed before does
        nothing.

        Raises:
            TypeError: It is neither a consumer nor a relay.
            ConsumerStateError: The consumer has not stopped; stop it first.
            RuntimeError: The relay is running; stop it first.
            ConfigurationError: It belongs to another client.
        """
        from fanferro.consumer import Consumer
        from fanferro.outbox import OutboxRelay

        if isinstance(target, OutboxRelay):
            self._remove_relay(target)
        elif isinstance(target, Consumer):
            self._remove_consumer(target)
        else:
            raise TypeError(f"client.remove() takes a consumer or an outbox relay, got {type(target).__name__}")

    def _remove_consumer(self, consumer: Consumer) -> None:
        if consumer._client is not self:
            raise ConfigurationError(f"consumer {consumer.name!r} belongs to another client; remove it from that one")
        if consumer.state == "stopping":
            raise ConsumerStateError(
                f"consumer {consumer.name!r} is stopping; remove it once it has stopped (await consumer.stop() waits"
                " for that, but not in its own handler, which the stop waits for)"
            )
        if consumer.state not in ("created", "stopped"):
            raise ConsumerStateError(
                f"consumer {consumer.name!r} is {consumer.state}; stop it before you remove it: await consumer.stop()"
            )
        self._keep_from_starting(consumer)
        self._forget(consumer)

    def _remove_relay(self, relay: OutboxRelay) -> None:
        if relay.client is not self:
            raise ConfigurationError(f"outbox relay {relay.name!r} belongs to another client; remove it from that one")
        if relay.state == "running":
            raise RuntimeError(f"outbox relay {relay.name!r} is running; stop it before you remove it: relay.stop()")
        self._keep_from_starting(relay)
        if relay.state == "stopping":  # until then close() waits for it
            relay._removed = True
        else:
            self._forget_relay(relay)

    def _forget_relay(self, relay: OutboxRelay) -> None:
        """Lists a relay no more."""
        self._relays = [
            other for other in self._relays if (other() if isinstance(other, weakref.ref) else other) is not relay
        ]

    def _keep_from_starting(self, target: Consumer | OutboxRelay) -> None:
        """Keeps every :meth:`run` called so far from starting ``target``, if it has not come to it yet."""
        for run in list(self._runs):
            run.left_out.add(target)

    @property
    def relays(self) -> list[OutboxRelay]:
        """Outbox relays created with this client.

        One that ended is replaced by the next of its name, or leaves with :meth:`remove`. One that the
        application drives with :meth:`OutboxRelay.run_once() <fanferro.outbox.OutboxRelay.run_once>` is
        listed while the application keeps it.
        """
        known = [relay() if isinstance(relay, weakref.ref) else relay for relay in list(self._relays)]
        return [relay for relay in known if relay is not None]

    def _register_relay(self, relay: OutboxRelay) -> None:
        """Lists ``relay``. One that stopped leaves once another that runs has taken its place."""
        listed = self.relays
        if relay not in listed:
            listed.append(relay)
        running = {_place(other) for other in listed if other.state == "running"}
        listed = [other for other in listed if other.state != "stopped" or _place(other) not in running]
        self._relays = [weakref.ref(other) if other._driven else other for other in listed]

    def _forget(self, consumer: Consumer) -> None:
        """Lists a consumer no more: replaced, removed, or used by a helper only (``fanferro.testing.drain``)."""
        if consumer in self._consumers:
            self._consumers.remove(consumer)

    def _register_consumer(self, consumer: Consumer) -> None:
        self._running_consumers.add(consumer)
        if consumer not in self._consumers:  # one that was replaced or removed runs again
            self._consumers.append(consumer)
        self._telemetry.watch_consumer(consumer)

    def _unregister_consumer(self, consumer: Consumer) -> None:
        self._running_consumers.discard(consumer)
        self._consumers_ended += 1
        if consumer in self._replaced:
            self._replaced.discard(consumer)
            self._forget(consumer)
        self._telemetry.consumer_stopped(consumer)

    @inspect.markcoroutinefunction
    def run(self, *targets: Consumer | OutboxRelay, install_signal_handlers: bool = True) -> Coroutine[Any, Any, None]:
        """Runs consumers and outbox relays until SIGINT/SIGTERM or :meth:`stop`, then ends them gracefully.

        Runs every consumer and :class:`~fanferro.outbox.OutboxRelay` created with this client unless some are
        given (but no relay that the application drives with ``run_once()``). The relays stop once the
        consumers have drained and with one more round, so that what the last handlers added to the outbox
        goes out too (up to ``batch_size`` records, the rest waits for the next relay), and each marks what it
        published before ``run()`` returns. A second signal (or a second :meth:`stop`) skips the drain:
        handlers are cancelled, long polls aborted and rounds cut off, whose records are released.

        One that stops by itself stops the others too, and ``run()`` raises its error: a consumer whose
        receives keep failing (``max_receive_failures``) or a relay whose store does (``max_store_failures``).
        An error of a consumer's stop is raised too, once all have stopped.

        A web application, whose server has the signals, runs it in a task between start and shutdown::

            @contextlib.asynccontextmanager
            async def lifespan(app: object) -> AsyncGenerator[None]:
                async with client:
                    running = asyncio.create_task(client.run(install_signal_handlers=False))
                    try:
                        yield
                    finally:
                        client.stop()
                        await running

        :meth:`stop` and :meth:`close` reach a run from this call on, also before its task has begun: it then
        starts nothing. Several runs may go on side by side, each with targets of its own (consumers in one task,
        a relay in another). They are stopped together, relays after the consumers of the other runs too, but one
        that ends by itself ends none of the others. A relay that no run has started 10 seconds after one began
        with targets gets a ``config.warning``: what its store holds would wait for ever.
        """
        # Not an async function: that would run no code before its task begins, and miss a stop() until then.
        run = _Run()
        self._runs.add(run)
        return self._run(run, targets, install_signal_handlers)

    async def _run(self, run: _Run, targets: Sequence[Consumer | OutboxRelay], install_signal_handlers: bool) -> None:
        consumers, relays = self._run_targets(targets)
        run.loop = asyncio.get_running_loop()
        run.task = asyncio.current_task()
        self._begun_runs.add(run)
        run.consumers = consumers
        cancelled = False
        look: asyncio.TimerHandle | None = None
        remove_signal_handler = self._on_signals(run.request_stop) if install_signal_handlers else None
        try:
            for consumer in consumers:
                if run.stopping.is_set():
                    break
                if consumer not in run.left_out:
                    await run.start(consumer)
            for relay in relays if not run.stopping.is_set() else ():
                if relay in run.left_out:
                    continue
                task = relay._start()
                run.relaying[relay] = task
                task.add_done_callback(run.relay_ended)
            if relays and not run.consumers and not run.relaying:  # its relays were stopped, as if they had ended
                run.stop()
            if targets:  # without any, it runs them all
                look = run.loop.call_later(_RELAYS_START_WITHIN, self._warn_of_idle_relays)
            await run.stopping.wait()
        except asyncio.CancelledError:
            cancelled = True
            raise
        finally:
            if look is not None:
                look.cancel()
            # The handlers stay installed while consumers drain: a second signal cuts it short.
            others = False
            stops: list[BaseException | None] = []
            try:
                stops = await asyncio.gather(*map(run.stop_consumer, run.started()), return_exceptions=True)
                if not cancelled:
                    others = await self._other_consumers_ended(run)
            finally:
                try:
                    one_more = False if run.forced else bool(consumers) or others or None
                    await _end_relays(run.relaying, one_more=one_more)
                finally:
                    if remove_signal_handler is not None:
                        remove_signal_handler()
                    self._runs.discard(run)
                    self._begun_runs.discard(run)
        for consumer in run.started():
            if consumer._failure is not None:
                raise consumer._failure
        for task in run.relaying.values():
            if not task.cancelled() and (error := task.exception()) is not None:
                raise error
        for outcome in stops:
            if isinstance(outcome, Exception):
                raise outcome

    _run.__qualname__ = "Client.run"  # in the repr of its task and the warning about a run that nobody awaits

    def _run_targets(self, targets: Sequence[Consumer | OutboxRelay]) -> tuple[list[Consumer], list[OutboxRelay]]:
        """The consumers and relays that :meth:`run` runs, checked before anything starts."""
        from fanferro.consumer import Consumer
        from fanferro.outbox import OutboxRelay

        chosen = list(dict.fromkeys(targets)) or [*self._consumers, *_current(self.relays)]
        if not chosen:
            raise ConfigurationError(
                "no consumers or outbox relays to run: create one with client.consumer(...) or"
                " fanferro.outbox.OutboxRelay(client, store)"
            )
        for target in chosen:
            if not isinstance(target, Consumer | OutboxRelay):
                raise TypeError(f"client.run() takes consumers and outbox relays, got {type(target).__name__}")
        consumers = [target for target in chosen if isinstance(target, Consumer)]
        relays = [target for target in chosen if isinstance(target, OutboxRelay)]
        stores = {relay.name: relay.store for relay in relays}
        for relay in relays:
            relay._check_idle()
            if relay.store is not stores[relay.name]:
                raise ConfigurationError(
                    f"several outbox relays with different stores are named {relay.name!r}: health and metrics could"
                    " not tell them apart, pass OutboxRelay(name=...)"
                )
        return consumers, relays

    def _warn_of_idle_relays(self) -> None:
        """Tells of relays that no run has started a while after one began with other targets: nobody else would."""
        for relay in self.relays:
            if relay.state != "created" or relay._driven or relay in self._idle_relays_told:
                continue
            self._idle_relays_told.add(relay)
            self.events.emit(
                EventKind.CONFIG_WARNING,
                f"outbox relay {relay.name!r} does not run, so nothing publishes what its store holds: client.run() was"
                " given other consumers or relays and runs only those. Call it without arguments, which runs all of the"
                " client's, or pass the relay too; client.remove(relay) if another process publishes for it."
                " Ignore this for a relay whose run_once() you call yourself",
                relay=relay.name,
            )

    async def _other_consumers_ended(self, run: _Run) -> bool:
        """Waits for consumers outside ``run`` that are being stopped too, whose handlers add to the outbox.

        Returns whether there were any. Not for those that go on, nor when ``run`` has no relay left to end or
        was asked twice.
        """
        if not run.stopping.is_set() or run.forced or all(task.done() for task in run.relaying.values()):
            return False
        stopped = {consumer for other in self._begun_runs if other.stopping.is_set() for consumer in other.started()}
        ending = [consumer for consumer in self._running_consumers if consumer in stopped or consumer._asked_to_stop()]
        if not ending:
            return False
        # stop() of a consumer that is asked to stop joins the stop that its own run begins, whichever is first.
        run.waiting = [asyncio.create_task(consumer._stop_for_run()) for consumer in ending]
        try:
            await asyncio.wait(run.waiting)
        finally:
            for waiting in run.waiting:  # the stops go on
                waiting.cancel()
                if waiting.done() and not waiting.cancelled():
                    waiting.exception()  # whoever runs the consumer raises it
        return True

    def _on_signals(self, callback: Callable[[], None]) -> Callable[[], None]:
        """Calls ``callback`` on SIGINT and SIGTERM until the returned function is called.

        The runs on the running loop (``client.run()``, ``consumer.run()``, of any client) share one
        handler per signal, kept on the loop: each signal reaches all of them, and the handler is
        removed when the last one ends. Where the loop cannot handle signals (Windows, not the
        main thread), nothing is installed.
        """
        loop = asyncio.get_running_loop()
        signals = getattr(loop, _LOOP_SIGNALS, None)
        if not isinstance(signals, _LoopSignals):
            signals = _LoopSignals(loop)
            with contextlib.suppress(AttributeError):  # a loop that takes no attributes: this run alone
                setattr(loop, _LOOP_SIGNALS, signals)
        return signals.add(callback)

    def _consumer_failed(self, consumer: Consumer) -> None:
        """A consumer stopped by itself (``max_receive_failures``): its :meth:`run` stops the others.

        Gracefully, also when another consumer failed or a signal arrived before: only a second
        signal (or :meth:`stop`) skips the drain.
        """
        for run in list(self._runs):
            if consumer in run.started():
                run.stop()

    def stop(self) -> None:
        """Asks every :meth:`run` called so far to shut down, also one whose task has not begun yet.

        Called again, it skips the drain, like a second signal.
        """
        for run in list(self._runs):
            run.request_stop()

    # -- outbox ----------------------------------------------------------------------------

    async def publish_prepared(self, prepared: PreparedMessage) -> PublishResult:
        """Sends a message produced by ``topic.prepare(...)``/``queue.prepare(...)`` (e.g. from an outbox)."""
        core = await self._core()
        transport = await self._transport_for_destination(prepared)
        started = monotonic()
        kind = prepared.destination.get("kind", "queue")
        with self._telemetry.publish_span(prepared.destination_name, kind, prepared.message_id) as span:
            try:
                receipt = await core.publish(
                    prepared.destination,
                    prepared.wire,
                    prepared.message_id,
                    group_id=prepared.group_id,
                    deduplication_id=prepared.deduplication_id,
                    delay=prepared.delay,
                    subject=prepared.sns_subject,
                    trace_header=prepared.trace_header,
                    trace_attributes=prepared.trace_attributes,
                    transport=transport,
                )
            except Exception as error:
                self._telemetry.mark_error(span, error)
                self._telemetry.record_publish(prepared.destination_name, kind, monotonic() - started, 1, error)
                self._prepared_failed(
                    f"failed to publish prepared message to {prepared.destination_name}", prepared, error
                )
                self._drain_core_events()
                raise
        self._telemetry.record_publish(prepared.destination_name, kind, monotonic() - started, 1, None)
        if receipt["trace_left_out"]:
            self._warn_of_trace_size(
                prepared.destination, prepared.destination_name, prepared.wire, receipt, prepared.trace_header
            )
        result = PublishResult.from_core(receipt, prepared.destination_name)
        if self.events.is_enabled(EventKind.PUBLISH_SUCCEEDED):
            self.events.emit(
                EventKind.PUBLISH_SUCCEEDED,
                f"published prepared message to {prepared.destination_name}",
                destination=prepared.destination_name,
                message_id=result.message_id,
                transport_message_id=result.transport_message_id,
            )
        self._drain_core_events()
        return result

    async def publish_prepared_batch(
        self, messages: Sequence[PreparedMessage], *, raise_on_failure: bool = False
    ) -> BatchPublishResult:
        """Sends prepared messages, batching those with the same destination.

        The destinations' batches are sent at once (up to eight at a time); results keep the
        order of ``messages``. Like ``publish_batch``, each destination's batch emits ``publish.succeeded`` (with the
        count) and ``publish.failed`` per failed entry, and records the publish metrics.
        """
        core = await self._core()
        results: list[PublishResult | BatchFailure | None] = [None] * len(messages)
        groups: dict[str, list[int]] = {}
        for index, prepared in enumerate(messages):
            key = repr(sorted(prepared.destination.items()))
            groups.setdefault(key, []).append(index)
        limit = asyncio.Semaphore(_PUBLISH_CONCURRENCY)

        async def publish(indexes: list[int]) -> None:
            async with limit:
                await self._publish_prepared_group(core, messages, indexes, results)

        # One batch per destination, at most _PUBLISH_CONCURRENCY of them at once.
        await asyncio.gather(*map(publish, groups.values()))
        batch = BatchPublishResult(tuple(r for r in results if r is not None))
        self._drain_core_events()
        if raise_on_failure:
            batch.raise_for_failures()
        return batch

    async def _publish_prepared_group(
        self,
        core: CoreClient,
        messages: Sequence[PreparedMessage],
        indexes: list[int],
        results: list[PublishResult | BatchFailure | None],
    ) -> None:
        """Publishes the prepared messages at ``indexes`` (one destination) into ``results``."""
        first = messages[indexes[0]]
        name = first.destination_name
        kind = first.destination.get("kind", "queue")
        started = monotonic()
        with self._telemetry.publish_span(name, kind, None, batch_size=len(indexes)) as span:
            try:
                transport = await self._transport_for_destination(first)
                receipts = await core.publish_batch(
                    first.destination, [messages[i].core_entry() for i in indexes], transport=transport
                )
            except Exception as error:  # noqa: BLE001 - deliberate catch-all; the error is reported, never swallowed silently
                receipts = [error] * len(indexes)
            errors = [receipt for receipt in receipts if isinstance(receipt, BaseException)]
            self._telemetry.mark_failed_entries(span, errors, len(indexes))
        duration = monotonic() - started
        succeeded = 0
        for index, receipt in zip(indexes, receipts, strict=True):
            if isinstance(receipt, BaseException):
                results[index] = BatchFailure(index, messages[index], receipt)
                self._telemetry.record_publish(name, kind, duration, 1, receipt)
                text = f"failed to publish prepared batch entry {index} to {kind} {name}"
                self._prepared_failed(text, messages[index], receipt, kind=kind, index=index)
            else:
                if receipt["trace_left_out"]:
                    prepared = messages[index]
                    self._warn_of_trace_size(first.destination, name, prepared.wire, receipt, prepared.trace_header)
                results[index] = PublishResult.from_core(receipt, name)
                succeeded += 1
        if succeeded:
            self._telemetry.record_publish(name, kind, duration, succeeded, None)
            if self.events.is_enabled(EventKind.PUBLISH_SUCCEEDED):
                self.events.emit(
                    EventKind.PUBLISH_SUCCEEDED,
                    f"published {succeeded} prepared messages to {kind} {name}",
                    destination=name,
                    kind=kind,
                    count=succeeded,
                    duration=round(duration, 6),
                )

    def _warn_of_trace_size(
        self,
        destination: Mapping[str, Any],
        name: str,
        wire: WireMessage,
        receipt: Mapping[str, Any],
        trace_header: str | None,
    ) -> None:
        """Reports the trace attributes that the core left out of ``wire`` (see ``PreparedMessage.trace_attributes``).

        Not those whose values its envelope carries too: they reach the consumer.
        """
        lost = [
            key
            for key in receipt["trace_left_out"]
            if key in wire.attributes and str(wire.attributes[key].value).encode() not in wire.body
        ]
        if lost:
            kind = destination.get("kind", "queue")
            limit = destination.get("max_message_size") or MAX_MESSAGE_SIZE[kind]
            reason = f"it would be larger than {limit} bytes"
            self._warn_of_trace_left_out(kind, name, lost, trace_header, reason, "the size")

    def _warn_of_trace_left_out(
        self, kind: str, name: str, dropped: list[str], trace_header: str | None, limit: str, reduce: str
    ) -> None:
        if (kind, name, limit) in self._trace_warned:
            return
        self._trace_warned.add((kind, name, limit))
        fallback = (
            "the trace continues through the AWS trace header"
            if trace_header is not None
            else "the trace context is not propagated"
        )
        self.events.emit(
            EventKind.CONFIG_WARNING,
            f"left trace context {', '.join(dropped)} out of a message to {kind} {name!r}: "
            f"{limit} and {fallback}; "
            f"reduce {reduce} of its messages to propagate it (reported once per destination)",
            destination=name,
            attributes=dropped,
        )

    def _prepared_failed(self, text: str, prepared: PreparedMessage, error: BaseException, **fields: Any) -> None:
        due = failure_is_due.get()
        if due is not None and not due(prepared, error):
            return
        name = prepared.destination_name
        self.events.emit(
            EventKind.PUBLISH_FAILED,
            text,
            exception=error,
            destination=name,
            message_id=prepared.message_id,
            **fields,
        )

    async def _transport_for_destination(self, prepared: PreparedMessage) -> Any:
        # A topic and a queue may share a name (``orders`` and its subscriber queue ``orders``),
        # with different large payload settings: the destination's kind picks the right one.
        resources = self._topics if prepared.destination.get("kind", "queue") == "topic" else self._queues
        resource = resources.get(prepared.destination_name)
        if resource is None:
            return None
        return await resource._transport_for()

    # -- introspection ---------------------------------------------------------------------

    def metrics(self) -> ClientMetrics:
        """On-demand metrics: client counters (from Rust) and per-consumer statistics.

        ``client.metrics().client.messages_published``, ``client.metrics().consumers["orders"].processed``;
        ``as_dict()`` gives the plain dictionary. A second consumer of the same name is
        ``"orders#2"``, as in :meth:`health`.
        """
        return ClientMetrics(
            client=ClientCounters._from_core(self._core_client.metrics() if self._core_client is not None else None),
            consumers=_by_name([(consumer.name, consumer.stats()) for consumer in list(self._consumers)]),
        )

    def health(self) -> ClientHealth:
        """Liveness and readiness of this client, its consumers and its outbox relays, for health checks.

        ``client.health().healthy()`` (liveness) and ``ready()`` (readiness), with ``problems()``
        and ``not_ready()`` saying why not; see :class:`~fanferro.stats.ClientHealth`. Cheap: no
        AWS call; safe to call from another thread. :mod:`fanferro.health` serves both to
        orchestrators' probes.
        """
        consumers = _by_name([(consumer.name, consumer.health()) for consumer in list(self._consumers)])
        relays = _by_name([(relay.name, relay.health()) for relay in self.relays if not relay._driven])
        connected = self._core_client is not None and not self._entering and not self._closed
        return ClientHealth(consumers=consumers, relays=relays, connected=connected)

    async def account(self) -> str:
        """The AWS account id of the configured credentials."""
        core = await self._core()
        return await core.account_id()

    def __repr__(self) -> str:
        backend = "memory" if self.broker is not None else (self._shown_endpoint or "aws")
        return f"Client(backend={backend!r}, region={self.region!r})"


async def _stop_in_order(consumers: list[Consumer], relays: list[OutboxRelay]) -> list[BaseException | None]:
    """Stops the consumers, then tells the relays to stop, and returns what the consumers' stops raised."""
    runs = [(relay, relay._ended) for relay in relays]
    try:
        return await asyncio.gather(*(consumer._stop_for_run() for consumer in consumers), return_exceptions=True)
    finally:
        for relay, run in runs:
            if relay._ended is run:  # not one that ended and was run again meanwhile
                relay._stop_for_run(one_more=bool(consumers) or None)


async def _end_relays(relaying: Mapping[OutboxRelay, asyncio.Task[None]], *, one_more: bool | None) -> None:
    """Stops relays after their rounds, or cuts the rounds off when it is cancelled, and waits for their end."""
    tasks = relaying.values()
    for relay, task in relaying.items():
        if not task.done():  # else it may run again by now
            relay._stop_for_run(one_more=one_more)
    if tasks:
        try:
            await asyncio.wait(tasks)
        except asyncio.CancelledError:
            for relay, task in relaying.items():
                relay._hurry(task)
            await asyncio.wait(tasks)
            raise


def _place(relay: OutboxRelay) -> tuple[object, ...]:
    """What a relay that replaces another has in common with it (as far as stores can be told apart)."""
    store = relay.store
    names = [getattr(store, attribute, None) for attribute in ("path", "table")]
    return relay.name, type(store), *(str(name) if isinstance(name, str | os.PathLike) else None for name in names)


def _current(relays: Sequence[OutboxRelay]) -> list[OutboxRelay]:
    """Those to run: none that the application drives itself or removed, nor one that ended and has a successor."""
    return [
        relay
        for position, relay in enumerate(relays)
        if not relay._driven
        and not relay._removed
        and not (
            relay.state == "stopped"
            and _place(relay) in {_place(later) for later in relays[position + 1 :] if not later._driven}
        )
    ]


def _by_name[T](items: list[tuple[str, T]]) -> dict[str, T]:
    """``items`` by name. Names need not be unique (a consumer's defaults to its queue's): none may hide another."""
    named: dict[str, T] = {}
    for name, item in items:
        key, count = name, 1
        while key in named:
            count += 1
            key = f"{name}#{count}"
        named[key] = item
    return named


def _raises(outcome: ProvisioningReport | BaseException | None) -> TypeGuard[BaseException]:
    """Whether the failure modes do not let ``outcome`` pass."""
    return isinstance(outcome, BaseException) and not isinstance(outcome, ResourceUnavailableError)


def _throttled(error: BaseException) -> bool:
    return isinstance(error, ProvisioningError) and isinstance(error.report.error, ThrottledError)


def _raise_first(
    outcomes: Iterable[ProvisioningReport | BaseException | None], *, throttled_last: bool = False
) -> None:
    """Raises the first error that the failure modes do not let pass (in declaration order)."""
    errors = [outcome for outcome in outcomes if _raises(outcome)]
    if throttled_last:
        errors.sort(key=_throttled)
    if errors:
        raise errors[0]


def _sharing_queues(subscriptions: list[Subscription]) -> list[list[Subscription]]:
    """Groups subscriptions (in declaration order) that touch the policy of a common queue."""
    groups: dict[int, list[Subscription]] = {}  # by the id of the group's first subscription
    group_of: dict[int, int] = {}  # queue id -> group key
    for subscription in subscriptions:
        queues = [id(q) for q in (subscription.queue, subscription.dead_letter_queue) if q is not None]
        keys = sorted({group_of[queue] for queue in queues if queue in group_of}, key=list(groups).index)
        key = keys[0] if keys else id(subscription)
        group = groups.setdefault(key, [])
        for other in keys[1:]:
            group.extend(groups.pop(other))
            group_of.update({queue: key for queue, owner in group_of.items() if owner == other})
        group.append(subscription)
        group_of.update(dict.fromkeys(queues, key))
    order = {id(subscription): index for index, subscription in enumerate(subscriptions)}
    return [sorted(group, key=lambda s: order[id(s)]) for group in groups.values()]
