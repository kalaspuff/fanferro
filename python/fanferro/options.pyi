# Generated from options.py by scripts/generate_reference.py: do not edit.
#
# Type checkers read these declarations instead of options.py, which documents the options. The
# TypedDicts are closed (PEP 728), which typing.TypedDict accepts at runtime only from Python 3.15
# on, so that every type checker reports an option that does not exist.

from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import datetime
from typing import Any, Literal, TypedDict

from fanferro._core import MemoryBroker
from fanferro._utils import Duration
from fanferro.codecs import Codec, CodecRegistry
from fanferro.config import AwsRetry, Credentials, Timeouts
from fanferro.envelopes import Envelope
from fanferro.events import LoggingConfig
from fanferro.messages import AttributeInput, HeaderValue
from fanferro.middleware import ConsumeMiddleware, PublishMiddleware
from fanferro.payloads import LargePayloads, PayloadFetch
from fanferro.policies import DeadLetterPolicy, Heartbeat, RateLimit, RetryPolicy, ShutdownPolicy
from fanferro.provisioning import FailureMode, Provisioning
from fanferro.resources import Queue
from fanferro.telemetry import Telemetry

__all__ = [
    "ClientOptions",
    "ConsumerOptions",
    "ProvisioningOverrides",
    "PublishOptions",
    "QueuePublishOptions",
    "SubscriptionOptions",
    "TopicPublishOptions",
]

class PublishOptions(TypedDict, total=False, closed=True):
    type: str | None
    attributes: Mapping[str, AttributeInput]
    headers: Mapping[str, HeaderValue]
    id: str
    time: datetime | None
    subject: str | None
    source: str | None
    data_schema: str | None
    content_type: str | None
    group_id: str | None
    deduplication_id: str | None
    codec: Codec | str | None
    envelope: Envelope | None
    trace_header: str | None

class TopicPublishOptions(TypedDict, total=False, closed=True):
    type: str | None
    attributes: Mapping[str, AttributeInput]
    headers: Mapping[str, HeaderValue]
    id: str
    time: datetime | None
    subject: str | None
    source: str | None
    data_schema: str | None
    content_type: str | None
    group_id: str | None
    deduplication_id: str | None
    codec: Codec | str | None
    envelope: Envelope | None
    trace_header: str | None
    sns_subject: str | None

class QueuePublishOptions(TypedDict, total=False, closed=True):
    type: str | None
    attributes: Mapping[str, AttributeInput]
    headers: Mapping[str, HeaderValue]
    id: str
    time: datetime | None
    subject: str | None
    source: str | None
    data_schema: str | None
    content_type: str | None
    group_id: str | None
    deduplication_id: str | None
    codec: Codec | str | None
    envelope: Envelope | None
    trace_header: str | None
    delay: Duration | None

class ConsumerOptions(TypedDict, total=False, closed=True):
    name: str | None
    concurrency: int
    prefetch: int | None
    batch_size: int
    min_receive_batch: int | None
    receive_batch_wait: Duration
    wait_time: Duration
    pollers: int
    max_pollers: int | None
    rate_limit: RateLimit | float | None
    visibility_timeout: Duration | None
    heartbeat: Heartbeat | bool
    retry: RetryPolicy | None
    dead_letter: DeadLetterPolicy | None
    shutdown: ShutdownPolicy | None
    handler_timeout: Duration | None
    ordering: Literal["auto", "fifo", "none"]
    strict_ordering: bool
    envelopes: Sequence[Envelope] | None
    middleware: Sequence[ConsumeMiddleware]
    auto_ack: bool
    settle_linger: Duration
    sns_unwrap: bool
    auto_confirm_subscriptions: bool
    delete_offloaded_payloads: bool
    max_receive_failures: int | None

class SubscriptionOptions(TypedDict, total=False, closed=True):
    raw_message_delivery: bool | None
    filter_policy: Mapping[str, Any] | None
    filter_policy_scope: Literal["MessageAttributes", "MessageBody"] | None
    dead_letter_queue: Queue | str | None
    manage_queue_policy: bool | None
    provisioning: Provisioning | None

class ProvisioningOverrides(TypedDict, total=False, closed=True):
    lookup: bool
    verify: bool
    create: bool
    update: bool
    on_missing: FailureMode
    on_drift: FailureMode
    on_error: FailureMode

class ClientOptions(TypedDict, total=False, closed=True):
    region: str | None
    endpoint_url: str | None
    profile: str | None
    credentials: Credentials | None
    account_id: str | None
    queue_prefix: str
    topic_prefix: str
    bucket_prefix: str
    source: str
    envelope: Envelope | None
    accept_envelopes: Sequence[Envelope] | None
    codecs: CodecRegistry | Iterable[Codec] | None
    naming: Callable[[type], str] | None
    large_payloads: LargePayloads | None
    payload_fetch: PayloadFetch | None
    telemetry: Telemetry | None
    logging: LoggingConfig | None
    provisioning: Provisioning | None
    aws_retry: AwsRetry | None
    timeouts: Timeouts | None
    publish_retry_attempts: int
    verify_md5: bool
    verify_sns_signatures: bool
    split_batches_by_trace_header: bool
    publish_middleware: Sequence[PublishMiddleware]
    consume_middleware: Sequence[ConsumeMiddleware]
    broker: MemoryBroker | None
    event_buffer: int
    app_name: str | None
    auto_provision: bool
    startup_patience: Duration
