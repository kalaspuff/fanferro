# Observability

## Events

Everything notable is an `Event` of a stable `EventKind` (`"message.acked"`, `"lease.extended"`,
`"resource.created"`, ... - full list in the [events reference](../reference/events.md) or
`fanferro events`). Events carry `level`, `message`, `time`, structured `fields` (`queue`,
`message_id`, `sqs_message_id`, `message_type`, `attempt`, `duration`, ...), `error` details and,
for Python-side failures, the `exception`. `queue` and `dead_letter_queue` are names in every event
of a consumer and its messages, so that one search finds them all; durations are in seconds.

Kinds that nobody logs or hooks are never produced (the Rust core checks a flag per kind).

## Logging

Events are logged with the standard `logging` module to `fanferro.<category>` loggers
(`fanferro.message`, `fanferro.consumer`, `fanferro.resource`, `fanferro.lease`, ...).

```python
client = fanferro.Client(
    logging=fanferro.LoggingConfig(
        levels={"message.processed": logging.INFO, "lease.*": None},   # change levels; None = never log
        disabled=["receive.*"],                                         # never log these kinds
        include_fields=True,                                            # "text (queue=... message_id=...)"
        include_tracebacks=True,                                        # exc_info on failures
        formatter=None,                                                 # or (event) -> str
    )
)
```

Every record has `record.fanferro = {"kind", "fields", "error"}` for structured log processors
(e.g. a JSON formatter or structlog's stdlib integration). Logger levels still apply: enable DEBUG
on `fanferro.message` to see per-message events.

Message ids, types and errors come from the messages, which their senders write: the text of a
record (without a `formatter`) escapes their unprintable characters (`\n`, `\x1b`), so that a
crafted id cannot forge a log line or send escape sequences to a terminal; `record.fanferro` keeps
them as they are. Bodies are never logged, and decode errors name the path and the type of a value
that did not fit, not the value (`$.level: expected one of ('low', 'high'), got a str value`).

## Hooks

```python
@client.on("message.dead_lettered")
async def alert(event: fanferro.Event) -> None:
    await pager.trigger(f"dead letter on {event.fields['queue']}: {event.fields['reason']}")

unsubscribe = client.on(["resource.drift", "resource.missing"], lambda event: audit.append(event))
client.on("*", metrics_bridge)        # glob patterns: "message.*", "*.failed", ...
```

Hooks may be sync or async; async hooks run as tasks on the event loop, and so does an awaitable
that a sync hook returns (`lambda event: notify(event)` with an async `notify`). A failing hook emits
`hook.failed` and never affects message processing. Core events reach hooks within milliseconds.

Async hooks are bounded. At most `client.events.max_pending_hooks` (1,000) calls run at once: past
that, hooks are skipped for further events, a warning is logged, and an `events.dropped` event with
`reason="hooks"` and the count follows once the calls catch up (`client.events.hooks_skipped` keeps
the total). `client.close()` waits `client.events.flush_timeout` (5 s) for running hooks, then
cancels them and logs how many, so a hook that hangs (an HTTP call without a timeout) cannot keep a
shutting-down process alive. Give such calls their own timeout anyway.

An exception from the application's logging setup (a `logging.Filter`, a handler or its formatter)
never reaches fanferro's operations: the first one is reported once on stderr (through
`logging.lastResort`) and the event's log record is skipped.

## OpenTelemetry

Install `fanferro[otel]` and configure the OpenTelemetry SDK as usual. Then fanferro:

* creates `send <queue>` / `publish <topic>` producer spans and `process <queue>` consumer spans
  (messaging semantic conventions; handler spans nest under the consumer span);
* propagates trace context through the carriers you choose:

```python
fanferro.Telemetry(
    propagation=fanferro.Propagation(
        inject=(fanferro.Carrier.MESSAGE_ATTRIBUTES, fanferro.Carrier.AWS_TRACE_HEADER),           # default
        extract=(fanferro.Carrier.MESSAGE_ATTRIBUTES, fanferro.Carrier.ENVELOPE, fanferro.Carrier.AWS_TRACE_HEADER),
        attribute_keys=("traceparent", "tracestate"),     # add "baggage" if you use it
    ),
    consumer_span_parent="child",       # or "link": new trace linked to the producer
)
```

| Carrier | Where | Cost / notes |
| --- | --- | --- |
| `MESSAGE_ATTRIBUTES` | `traceparent`/`tracestate` attributes | 1-2 of 100 attributes; what OpenTelemetry's AWS SDK instrumentations use |
| `ENVELOPE` | CloudEvents distributed-tracing extension | free; CloudEvents envelopes only |
| `AWS_TRACE_HEADER` | `AWSTraceHeader` system attribute (SQS), `X-Amzn-Trace-Id` (SNS) | free; X-Ray format; understood by AWS Lambda/X-Ray |

SNS takes one `X-Amzn-Trace-Id` per `PublishBatch` call, not one per entry. A call whose entries
share a trace header sends it: messages of one `publish_batch()` share the batch's span, so they
keep it. A call whose entries differ (prepared messages of an outbox relay, each with the trace
context it was prepared in) sends none, and those messages carry their context in the `traceparent`
attribute only. `Client(split_batches_by_trace_header=True)` sends such batches in one call per
trace header instead (at once on standard topics, one after the other on FIFO topics): up to ten
calls per ten messages, for consumers that rely on the X-Ray header alone.

Trace context attributes never make a message fail. A message carries at most 100 attributes,
and fanferro's own (`fanferro.id`, `fanferro.type`, `content-type`...) count too; when the
propagation attributes would push a message over the limit, `tracestate` (and any other key) is
left out first, then `traceparent`, and a `config.warning` event names the destination (once per
destination). The trace then continues through the AWS trace header, which takes no attribute slot
(left out of `inject`, the context is not propagated). fanferro keeps one slot free for the
transport where it may need one: a binary body's `fanferro.encoding` attribute, or the pointer of a
payload offloaded to S3 when the destination has large payloads enabled. Only messages with more
than 90 attributes of their own come near this. The same goes for a message that would be larger than the
destination takes with the trace context (about 100 bytes with `traceparent` alone) and not without it, also in the
envelope (`Carrier.ENVELOPE`). The pointer to an offloaded payload counts with its
presigned URL (`reference="url"`), also when the message is prepared for an outbox and signed as the relay sends it.

Context is injected from the current span (your web request's span if tracing is off for
fanferro), so `Telemetry(tracing=False)` still propagates. `Telemetry.disabled()` turns everything off.
Messages sent with the `AwsNotifications` envelope (an AWS service's notification, as tests send
them) carry no trace context, as AWS sends them.

With `opentelemetry-api` installed but no SDK configured (a common transitive dependency), spans
and metrics would record nothing, so fanferro skips them, and propagation runs only while a span is
active (a context from an upstream request or the message being handled). Per message this costs
well under a microsecond. An SDK configured later, after the client was created, is used from the
next message on.

## Metrics

With an OpenTelemetry `MeterProvider`, fanferro records the messaging semantic convention metrics
`messaging.client.sent.messages`, `messaging.client.operation.duration`,
`messaging.client.consumed.messages` and `messaging.process.duration`, and observes every counter and
gauge of each consumer's `consumer.stats().engine` as a `fanferro.consumer.<field>` instrument
(attributes `messaging.system` and `messaging.destination.name`; calls in `{request}`, messages in
`{message}`), the consumer's own `consumer.stats()` counters `fanferro.consumer.duplicates`,
`fanferro.consumer.unroutable` and `fanferro.consumer.message_decode_failures` (envelope, transport
and codec failures) and its `fanferro.consumer.active` gauge (messages in handlers), plus
`fanferro.client.*` counters for payloads, retries and bytes. The clients of a meter provider share
these instruments: consumers of the same queue and the counters of every client are summed, and the
counters keep what closed clients counted. The [metric reference](../reference/metrics.md) lists them
all. The ones to alert on:

- `dead_letter_failures`: the dead-letter queue did not take a message, mostly as the consumer may not
  `sqs:SendMessage` to it. The message comes back until SQS moves it there itself after `maxReceiveCount` receives, without a
  reason (or, without a redrive policy, until it expires). `healthy()` and `ready()` stay true, and no `message.dead_lettered` is emitted:
  this counter, the event `message.dead_letter_failed` and `dead_letter_failing_since` in `health().consumers[...]` tell;
- `ack_failures`, `requeue_failures`: a delete or the sending of a copy failed, so the message comes
  back and may be processed twice; `retry_failures` and `release_failures`: the visibility change
  failed, so the message comes back only when its visibility timeout runs out.
- `leases_lost` and `leases_lapsed`: a message may be processed twice (its receipt handle became
  invalid, or its visibility ran out while it was held: `lease.lost` and `lease.lapsed` events say
  which message).
- `lease_extension_failures`, `receive_errors`: SQS calls failing; `in_flight`, `buffered`,
  `active` and `available_permits` show how full the consumer is.
- `duplicates`, when there are more than your publishers can explain: an idempotency key that is the same for many
  messages drops them;
- `unroutable` and `message_decode_failures`: messages the application cannot handle (a producer
  sends a type no route takes, or a body that does not decode), which `DeadLetterPolicy` settles.

Alert on the length of dead-letter queues too (CloudWatch's `ApproximateNumberOfMessagesVisible`): what SQS moves there
after `maxReceiveCount` receives has no event and no counter.

One event has no counter and is worth an alert too: `receive.in_flight_limit` says that a consumer gets
nothing although the queue has messages, because [too many are in
flight](failure-handling.md#too-many-messages-in-flight). (A consumer that polls a standard queue with
`wait_time=0` gets `receive.failed` with `OverLimit` instead.)

So is `config.warning`, logged on `fanferro.config`, mostly only once per process: it names mistakes that raise nothing, such as an
outbox relay that nobody runs.

Another is `credentials.load_failed`: the source of the AWS credentials is down, and calls go on with the ones in hand
for the next `expires_in` seconds ([credentials](deployment.md#credentials-and-regions)).

With `delete_offloaded_payloads=True`, alert on `payload.missing` as well: a message was acked without a handler because its
payload object no longer exists, so it was a second copy or [is lost](large-payloads.md#cleanup). The event names the object,
whose key holds the message's id; the `duplicates` counter includes such messages, but does not tell them apart.

`messages_released` counts the releases SQS confirmed (messages handed back unprocessed), not the
ones attempted.

The same numbers are available on demand without OpenTelemetry:

```python
metrics = client.metrics()          # fanferro.ClientMetrics
metrics.client.messages_published   # ClientCounters: publishing and payload counters
metrics.consumers["orders"]         # ConsumerStats of each consumer, by name

stats = consumer.stats()            # fanferro.ConsumerStats
stats.processed, stats.failed       # failed: handler calls that raised (Retry, Requeue, Reject too), or could not be made (store or registry out)
stats.retried, stats.discarded      # also duplicates, unroutable, decode_failures, handler_seconds
stats.engine.messages_acked         # EngineStats: the receive engine's counters and gauges
stats.engine.in_flight

counts = await queue.approximate_count()  # fanferro.QueueCounts
counts.visible, counts.in_flight, counts.delayed, counts.total
```

They are frozen dataclasses (`fanferro.stats`), so type checkers catch a misspelt name and editors
complete them; `as_dict()` gives the plain dictionary, e.g. to log it as JSON
(`json.dumps(client.metrics().as_dict())`). Their docstrings describe every counter.

For liveness and readiness (when a receive last succeeded, the failures since, whether the event
loop still dispatches), use `client.health()` and `consumer.health()`, or serve them to probes with
`fanferro.health`; see [health checks](deployment.md#health-checks).

### Outbox relays

A relay reports little, since it goes on by itself: what it cannot mend needs you.

| Event | When | Fields besides `relay` |
| --- | --- | --- |
| `outbox.destination_refused` | a destination refuses every message (a missing permission, topic or KMS key); once | `destination` |
| `outbox.destination_recovered` | it accepts them again, or no record has waited for it for two minutes | `destination`, `reason` (`published`, `uploaded` for large payloads, or `nothing waits`) |
| `outbox.store_failed` | a call of the store failed; at most once a minute per method (and without `method`: `max_store_failures` ends the relay) | `store`, `method`, `consecutive_failures`, and `record_id` or up to ten `record_ids` if it was about records |
| `outbox.record_abandoned` | a record was given up after `max_attempts` | `record_id`, `destination`, `message_id`, `message_type`, `attempt` |

They reach `client.on("outbox.*", hook)` and the log (`fanferro.outbox`), with the exception. OpenTelemetry gets
metrics for them: `fanferro.outbox.oldest_pending_age` (seconds since the oldest record that could not be
published was prepared) and `store_failures` (rounds in a row), the two to alert on, with
`relay.health().not_ready()` for a relay that does not run at all, of which they say nothing; `refusing` and
`abandoned`, by relay (`fanferro.relay`). A publish that failed is a `publish.failed` event too, but not each time: a
relay tries a destination that is out again and again, and reports the same error of it once a minute at most
(`messaging.client.sent.messages` with `error.type` counts them all). A publish that got no answer before the
round ended (`round_timeout`) is in neither: the relay logs a warning, and its health names the destination.
