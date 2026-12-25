# Configuration reference

Every option of the public configuration surface. `scripts/check_consistency.py` verifies that
each parameter and field listed here exists in the code and that every one in the code is listed.

Methods that pass keyword options on take them typed as `**options: Unpack[...]`, with the
TypedDicts of `fanferro.options`, so type checkers report a misspelt or mistyped option:
`ClientOptions` (`fanferro.testing.memory_client`), `ConsumerOptions` (`client.consumer`,
`queue.consumer`), `SubscriptionOptions` (`topic.subscribe`, `queue.subscribe_to`),
`ProvisioningOverrides` (`Provisioning.existing/create_missing/ensure/assume`), and
`TopicPublishOptions`/`QueuePublishOptions` (`publish`, `send`, `prepare`, `publish_batch`,
`send_batch`; see the [publishing guide](../guides/publishing.md#options)). A TypedDict also holds
options shared by several calls: `options: fanferro.ConsumerOptions = {"concurrency": 20}`.
`scripts/check_consistency.py` checks that each one matches the parameters it stands for.

Options are checked when they are set, without a type checker too: a value of another type raises `TypeError`
(`retry must be a RetryPolicy or None, got int`), one out of range or none of the choices `ConfigurationError`.

## `Client(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `region` | provider chain | AWS region |
| `endpoint_url` | `None` | Custom endpoint, an `http://` or `https://` URL (MiniStack: `http://localhost:4566`) |
| `profile` | `None` | Named AWS profile |
| `credentials` | provider chain | `Credentials(access_key_id, secret_access_key, session_token)`; see [Deployment → Credentials and regions](../guides/deployment.md#credentials-and-regions) |
| `account_id` | STS lookup | Account id used to derive topic ARNs and assumed queue URLs. With `broker`, the account the client acts as (default: the broker's) |
| `queue_prefix` | `""` | Prepended to every queue name, dead-letter queues included (e.g. `"staging-"`); see [Deployment → Several environments in one AWS account](../guides/deployment.md#several-environments-in-one-aws-account) |
| `topic_prefix` | `""` | Prepended to every topic name |
| `bucket_prefix` | `""` | Prepended to the bucket of every `LargePayloads`, the client's and those of topics and queues (lowercase letters, digits, `-`, `.`; starting with a letter or digit) |
| `source` | `"fanferro"` | CloudEvents `source` of published messages (e.g. `urn:service:orders`) |
| `envelope` | `Raw()` | Envelope for publishing (`CloudEvents()` for CloudEvents) |
| `accept_envelopes` | CloudEvents, CloudEventsProtobuf, AwsNotifications, Raw | Envelopes consumers try, in order (add `envelopes.compat.TomodachiJSON()`/`TomodachiProtobuf()`/`MetadataProtobuf(name)` before Raw for [tomodachi services](../guides/message-formats.md#tomodachi-services)) |
| `codecs` | `CodecRegistry()` | Codec registry or list of codecs |
| `naming` | class name | Fallback `(cls) -> str` for message type names |
| `large_payloads` | `None` | `LargePayloads(...)` claim-check offloading |
| `payload_fetch` | `PayloadFetch()` | How consumers download offloaded payloads |
| `telemetry` | `Telemetry()` | OpenTelemetry settings |
| `logging` | `LoggingConfig()` | Event logging |
| `provisioning` | `Provisioning.existing()` | Default provisioning policy |
| `aws_retry` | `AwsRetry()` | SDK retries per AWS call |
| `timeouts` | `Timeouts()` | AWS call timeouts |
| `publish_retry_attempts` | `4` | Attempts for batch entries the service reports as failed with a retryable error (or leaves out of its response), and for checksum mismatches; a batch call that fails as a whole is retried by the AWS SDK only (`aws_retry`), except that the entries of one SNS refuses as invalid are sent one by one |
| `verify_md5` | `False` | Verify SQS MD5 digests of sent and received messages (standard queues) |
| `verify_sns_signatures` | `True` | Verify the signatures of SNS notifications (without raw delivery) and subscription confirmations before unwrapping them (`False` for emulators that do not sign; the memory broker signs). SNS does not sign the notifications of FIFO topics: they are unwrapped with `message.topic_verified` `False` |
| `split_batches_by_trace_header` | `False` | Batch publishes to topics: one `PublishBatch` call per X-Ray trace header among the entries, so that each keeps its `X-Amzn-Trace-Id` (SNS takes one per call); off, a call with different headers sends none |
| `publish_middleware` | `()` | Publish middleware |
| `consume_middleware` | `()` | Consume middleware applied to every consumer |
| `broker` | `None` | `MemoryBroker` to use instead of AWS |
| `event_buffer` | `10000` | Buffered core events before dropping |
| `app_name` | `"fanferro"` | Application name in the AWS user agent |
| `auto_provision` | `True` | Provision declared resources when entering `async with client` |
| `startup_patience` | 5 minutes | How long `async with client` goes on trying to provision while AWS throttles it (`0`: gives up after the first five attempts, about 8 seconds) |

## `client.topic(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `name` | - | Topic name without the prefix (`.fifo` suffix for FIFO) |
| `arn` | derived | Topic ARN (never prefixed) |
| `prefixed` | `True` | Prepend the client's `topic_prefix`; `False` for a topic shared by environments |
| `attributes` | `None` | `TopicAttributes(...)` or raw AWS attributes |
| `tags` | `None` | Tags |
| `provisioning` | client default | Provisioning policy |
| `envelope` | client default | Envelope for this topic |
| `large_payloads` | client default | Claim-check settings (`None` disables) |
| `group_id` | `None` | Default FIFO group id or `(OutgoingMessage) -> str` |
| `codec` | automatic | Codec or codec name |

## `client.queue(...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `name` | - | Queue name without the prefix (`.fifo` suffix for FIFO) |
| `url` | looked up | Queue URL (never prefixed) |
| `owner_account_id` | own account | Owner of a cross-account queue |
| `prefixed` | `True` | Prepend the client's `queue_prefix`; `False` for a queue shared by environments |
| `attributes` | `None` | `QueueAttributes(...)` or raw AWS attributes |
| `tags` | `None` | Tags |
| `dead_letter` | `None` | `DeadLetterQueue(name, max_receive_count, attributes, tags, provisioning, prefixed)` |
| `provisioning` | client default | Provisioning policy |
| `envelope` | client default | Envelope for messages sent to this queue |
| `large_payloads` | client default | Claim-check settings (`None` disables) |
| `group_id` | `None` | Default FIFO group id or `(OutgoingMessage) -> str` |
| `codec` | automatic | Codec or codec name |

## `client.subscription(topic, queue, ...)`

| Parameter | Default | Description |
| --- | --- | --- |
| `raw_message_delivery` | `True` | Deliver the original message and attributes |
| `filter_policy` | `None` | SNS filter policy |
| `filter_policy_scope` | `"MessageAttributes"` | Or `"MessageBody"` |
| `dead_letter_queue` | `None` | Queue (or name) receiving undeliverable messages, such as those for a queue that was deleted or whose policy refuses them ([more](../guides/provisioning.md#topics-and-queues-of-two-accounts)) |
| `manage_queue_policy` | `True` | Allow the topic to send to the queue (and its DLQ) |
| `provisioning` | client default | Provisioning policy |

## `client.consumer(queue, handler_or_router, ...)`

Every option in seconds (`receive_batch_wait`, `wait_time`, `visibility_timeout`, `handler_timeout`,
`settle_linger`) also takes a `timedelta`; out-of-range values raise `ConfigurationError` (also a `ValueError`) when the consumer is
created.

| Parameter | Default | Description |
| --- | --- | --- |
| `name` | queue name | Name used in events and metrics |
| `concurrency` | `10` | Handlers running at the same time (with `prefetch`, at most 10,000,000 messages in flight) |
| `prefetch` | `min(batch_size, concurrency) × pollers` | Extra messages leased ahead (a receive batch per poller; by default each extra receive loop adds one batch while it runs); at least the largest `Batch.max_size` of the batch routes when not set |
| `batch_size` | `10` | Messages per receive call (1-10); one at a time on a FIFO queue [while a message of it keeps failing](../guides/consuming.md#fifo-queues) |
| `min_receive_batch` | `batch_size` (FIFO: 1) | Free slots a poller waits for before receiving (1 to `batch_size`) |
| `receive_batch_wait` | `0.1` | Seconds a poller waits for `min_receive_batch` free slots before receiving fewer (0-20) |
| `wait_time` | `20` | Long polling wait in seconds (0-20; fractions round up; `0` short-polls, pausing a second while the queue is empty) |
| `pollers` | `1` | Receive loops that always run |
| `max_pollers` | `None` | Most receive loops at once (`pollers` to 64; `None`: one per batch of `concurrency + prefetch`, rounded up, at least `pollers`); extra loops run while receives come back full and a batch of slots is free |
| `rate_limit` | `None` | `RateLimit(per_second, burst)` or messages per second |
| `visibility_timeout` | queue attribute (30 when it is 0) | Visibility timeout in seconds applied on receive (more than 0, at most 43200) |
| `heartbeat` | `True` | `Heartbeat(...)`, `True` (defaults) or `False` |
| `retry` | `RetryPolicy()` | Retry policy |
| `dead_letter` | `DeadLetterPolicy()` | Dead-letter policy |
| `shutdown` | `ShutdownPolicy()` | Shutdown policy |
| `handler_timeout` | `None` | Cancel handlers after N seconds (positive) |
| `ordering` | `"auto"` | `"fifo"` (per-group sequencing), `"none"`, or auto (FIFO queues) |
| `strict_ordering` | `True` | A group's next message waits until the automatic ack of the previous one is confirmed (`False`: background acks; a failed delete can reorder the group) |
| `envelopes` | client default | Envelopes to try |
| `middleware` | `()` | Consume middleware for this consumer |
| `auto_ack` | `True` | Ack when the handler returns |
| `settle_linger` | `0.005` | Seconds a batch of acks/retries waits to fill up (0-1; full batches of 10 go at once) |
| `sns_unwrap` | `True` | Unwrap SNS notification JSON (bodies that arrive without SQS message attributes of their own, as SNS delivers them). `False` for queues that only get raw deliveries: nothing a sender writes is then taken for a notification, nor a subscription confirmed (`auto_confirm_subscriptions`) |
| `auto_confirm_subscriptions` | `False` | Confirm SNS subscription confirmation messages of the topics the client subscribes the queue to (others are dropped with a `config.warning`) |
| `delete_offloaded_payloads` | `False` | Delete S3 payload objects after acking; a message whose object is missing (`NoSuchKey`) is then acked as an already processed duplicate (`message.duplicate`), including one whose object expired or was deleted for another reason (see [large payloads](../guides/large-payloads.md#cleanup)) |
| `max_receive_failures` | `None` | Stop the consumer after this many failed receives in a row when the last one is not retryable (the queue does not exist, access is denied); `run()` then raises that error. `None` retries forever, since a queue may be recreated or a permission granted (see [health checks](../guides/deployment.md#health-checks)) |

## `fanferro.aws_lambda.sqs_handler(client, handler_or_router, ...)`

A Lambda function handler for an SQS event source mapping (see the
[deployment guide](../guides/deployment.md#lambda)). It takes the consumer options that apply to
records Lambda received: `name`, `concurrency`, `retry`, `dead_letter`, `handler_timeout`,
`ordering`, `strict_ordering`, `envelopes`, `middleware`, `auto_ack`, `sns_unwrap`,
`auto_confirm_subscriptions` and `delete_offloaded_payloads` (as above), and:

| Parameter | Default | Description |
| --- | --- | --- |
| `queue` | each record's `eventSourceARN` | The queue the mapping receives from (a handle, or a name the `queue_prefix` is prepended to); records of other queues raise `ConfigurationError`. A queue declared with a `url` is the one of the URL, whatever `name` it was given |
| `report_batch_item_failures` | `True` | Return failed records as `batchItemFailures` (the mapping must report them); `False` raises `BatchItemFailuresError` when records failed, so the whole batch comes back |
| `timeout_margin` | `1.0` | Seconds before the invocation times out at which running handlers are cancelled and their records reported as failed (0-60; the invocation may need up to 0.9 seconds of it to end) |

## `fanferro.health.serve(client, ...)`

An HTTP server that answers liveness and readiness probes (see
[health checks](../guides/deployment.md#health-checks)). Takes one or more clients (each with
its consumers and outbox relays), consumers or relays.

| Parameter | Default | Description |
| --- | --- | --- |
| `port` | `8080` | Port to listen on; `0` takes any free one (`server.port` tells which) |
| `host` | `None` | Address to listen on; `None` is every interface, IPv4 and IPv6 |
| `details` | `False` | Put the reasons into failing answers (they name consumers, relays, queues, topics and AWS error codes) |
| `max_receive_gap` | `60.0` | Longest time a live consumer may receive nothing (seconds or a `timedelta`), unless it backs off from a retryable error; keep it well above the consumers' `wait_time` |
| `max_dispatch_gap` | `30.0` | Longest time a live consumer's dispatcher may not run (seconds or a `timedelta`) |
| `max_relay_gap` | `60.0` | Longest time a live outbox relay may wait for one answer of its store or AWS, and a ready one may have records wait for a destination that accepts nothing (seconds or a `timedelta`; for the first at least twice the relay's `round_timeout`, 10 minutes if that is `None`, and four times the `timeout` of a `SqliteOutbox`) |

## `fanferro.health.touch_file(client, ...)`

A file that is touched while the process is live, for probes that run a command (see
[ECS](../guides/deployment.md#ecs)). Takes one or more clients (each with
its consumers and outbox relays), consumers or relays.

| Parameter | Default | Description |
| --- | --- | --- |
| `path` | required | The file; its directory must exist and be writable |
| `interval` | `5.0` | How often to touch it (seconds or a `timedelta`) |
| `max_receive_gap` | `60.0` | As for `serve` |
| `max_dispatch_gap` | `30.0` | As for `serve` |
| `max_relay_gap` | `60.0` | As for `serve` |

## Policies

`RetryPolicy`: `max_attempts` (5), `backoff` (`Backoff()`), `strategy` (`"visibility"`),
`retry_on` (`(Exception,)`), `dead_letter_on` (`()`), `classify` (`None`), `dead_letter_unknown` (`False`).

`Backoff`: `initial` (1.0), `maximum` (300.0), `multiplier` (2.0), `jitter` (`True`);
constructors `exponential()`, `constant()`, `immediate()`.

`DeadLetterPolicy`: `queue` (`None`; a queue name, prefixed like the others), `on_exhausted` /
`on_decode_error` / `on_unroutable` (`"dead_letter"`; or `"retry"`, `"discard"`, `"leave"`),
`on_missing_queue` (`"leave"`), `include_error` (`True`).

`DeadLetterQueue`: `name` (without the prefix), `max_receive_count` (`None`: 5, or 20 for FIFO queues; 1-1000), `attributes` (14
days of retention), `tags` (`{}`), `provisioning` (the queue's), `prefixed` (`True`: the client's
`queue_prefix` applies). Queues may share one; its first declaration sets its attributes.

`ShutdownPolicy`: `drain_timeout` (30.0; `None` = wait forever), `cancel_timeout` (10.0),
`progress_interval` (5.0), `release_unfinished` (`True`), `release_prefetched` (`True`),
`abort_receives` (`True`).

`Heartbeat`: `interval` (a third of the visibility timeout; must be shorter than it), `extend_by`
(the visibility timeout; at most 12 hours), `max_duration` (12 hours after the receive, which is
also its maximum).

`RateLimit`: `per_second`, `burst`.

`Batch` (`route(..., batch=...)`, see [batch handlers](../guides/consuming.md#batch-handlers)):
`max_size` (10; 1-10,000), `max_wait` (1.0; 0-900 seconds).

`InMemoryIdempotencyStore`: `clock` (`time.monotonic`), `sweep_interval` (60 s), `max_entries`
(100,000; `None` for no bound; beyond it the oldest completed keys are forgotten first).

`SqliteOutbox`: `path` (a database file), `table` (`"outbox"`), `lease` (60 s: how long a relay
holds the records it claimed, longer than a round takes), `timeout` (30 s, for another writer of the
database). `InMemoryOutbox`: `lease` (60 s).

`OutboxRelay`: `batch_size` (50 records claimed per round), `poll_interval` (1 s: the pause after a
round that published nothing; it grows to 10 s while the store fails), `round_timeout` (30 s to claim and
publish, below the store's lease; `None` for no limit), `max_attempts` (10 refusals of a record for
what it is before it is given up; `None` for no limit), `max_store_failures` (`None`: go on trying; or the
rounds in a row with a failing store after which `run()` raises the store's error), `name` (`"outbox"`, which health tells relays apart by).

Durations in the policies (`Backoff`'s delays, `ShutdownPolicy`'s timeouts, `Heartbeat`,
`Batch.max_wait`), in `AwsRetry`, `Timeouts` and `LargePayloads.presign_ttl`, in
`Retry(delay=...)`, `Requeue(delay=...)`, `message.retry()`, `message.requeue()`,
`message.extend()`, `consumer.stop()` and `run_until_idle()`, `IdempotencyMiddleware`,
`InMemoryIdempotencyStore(sweep_interval=)`, `OutboxRelay(poll_interval=, round_timeout=)`, the outbox stores,
`sqs_handler(timeout_margin=)` and a publish's `delay` are seconds or a `timedelta`; `Backoff`,
`ShutdownPolicy`, `Batch` and `OutgoingMessage` keep them as float seconds, `Heartbeat`, `AwsRetry`,
`Timeouts` and `LargePayloads` as given.

`Provisioning`: `lookup` (`True`), `verify` (`True`), `create` (`False`), `update` (`False`),
`on_missing` (`"raise"`), `on_drift` (`"log"`), `on_error` (`"raise"`); presets `existing()`,
`create_missing()`, `ensure()`, `assume()`.

`LargePayloads`: `bucket`, `prefix` (`"fanferro/"`), `threshold` (262144), `always` (`False`),
`max_bytes` (64 MiB: larger payloads raise `MessageTooLargeError` before upload; `None` for S3's
5 GiB), `reference` (`"s3"`), `presign_ttl` (24 hours), `format` (`"fanferro"`), `encryption` (`None`),
`bucket_key` (`True`), `storage_class` (`None`), `create_bucket` (`False`), `prefixed` (`True`:
the client's `bucket_prefix` applies; `False` for a bucket shared by environments), `bucket_owner`
(`None`: the client's own account; the 12-digit account id sent as S3's `ExpectedBucketOwner`).

`PayloadFetch`: `max_bytes` (64 MiB), `prefer` (`"s3"`), `allowed_url_hosts` (S3 endpoints; the
`endpoint_url`'s scheme, host and port are allowed either way), `allow_http` (`False`),
`allowed_buckets` (the buckets the client offloads to itself, from its `large_payloads` and
those of its topics and queues; `["*"]` for any; also limits `delete_offloaded_payloads`),
`bucket_owners` (`{}`: bucket name to the 12-digit account id that owns it, for buckets of other
accounts; any other must belong to the client's account), `verify_checksum` (`True`).

`Telemetry`: `tracing` (`True`), `metrics` (`True`), `propagation` (`Propagation()`),
`consumer_span_parent` (`"child"`), `tracer_provider`, `meter_provider`.

`Propagation`: `inject` (message attributes, AWS trace header), `extract` (message attributes,
envelope, AWS trace header), `attribute_keys` (`traceparent`, `tracestate`), `propagator`.

`LoggingConfig`: `enabled` (`True`), `logger` (`"fanferro"`), `levels` (`{}`), `disabled` (`()`),
`include_fields` (`True`), `include_tracebacks` (`True`), `formatter` (`None`).

`AwsRetry`: `max_attempts` (5), `mode` (`"standard"`), `initial_backoff` (0.2), `max_backoff` (20.0).
Each client has a retry quota per service, about 350 retries at once and four per second while calls keep
failing, and one of its own for the receives of consumers; a call beyond it fails with the error it met.
A receive of a consumer is tried at most twice, and once if it got no answer in time: the consumer repeats it.

`Timeouts`: `connect` (3.1), `read` (10.0: until the response starts; long polls get at least
their wait time plus 15 s, large uploads one more second per 64 KiB, rounded up to a power of two seconds), `attempt`
(`None`: 50 s more than `read`, so 60 s, for an answer that arrives a little at a time; no limit without `read`; receives have one more second than their `read`), `operation`
(`None`: none). A payload object in S3 has five minutes to arrive besides the time for its size, as for an upload, whatever these say.

## Environment variables

| Variable | Effect |
| --- | --- |
| `AWS_REGION`, `AWS_DEFAULT_REGION` | Region when `region=` is not passed |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | Credentials when `credentials=` is not passed (take precedence over profiles) |
| `AWS_PROFILE` | Profile when `profile=` is not passed |
| `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_ROLE_ARN`, `AWS_CONTAINER_CREDENTIALS_*` | Web identity (EKS IRSA), ECS task role and EKS Pod Identity credentials |
| `FANFERRO_WORKER_THREADS` | Tokio worker threads of the native runtime (default 2-4) |
| `FANFERRO_TEST_ENDPOINT_URL` | Test suite: use this emulator instead of starting MiniStack |
