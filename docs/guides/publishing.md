# Publishing

```python
topic = client.topic("orders")            # SNS
queue = client.queue("jobs")              # SQS

await topic.publish(OrderPlaced(...))     # → PublishResult
await queue.send(ResizeImage(...))        # queue.send is queue.publish in SQS terms
```

## What can be published

Anything a [codec](message-formats.md) understands: pydantic models, dataclasses, `msgspec.Struct`,
protobuf messages, dicts/lists/numbers (JSON), `str` (text) and `bytes`. The message type defaults
to the class's registered name (`@fanferro.message_type(...)`), the protobuf full name, or the class
name; plain values (dict, str, bytes...) have no type unless you pass `type=`.

## Options

Every option is a field of `fanferro.OutgoingMessage`; pass them as keywords or build the object.
The keywords are typed (`fanferro.TopicPublishOptions` for topics, `fanferro.QueuePublishOptions`
for queues), so type checkers and editors complete them and report a misspelt option, `delay=` on
a topic or `sns_subject=` on a queue. Options given together with an `OutgoingMessage` raise
`TypeError`: set them on the message instead.

| Option | Meaning |
| --- | --- |
| `type` | Message type name (routing, filter policies) |
| `attributes` | User message attributes: `str` → String, numbers → Number ([limits](#number-attributes) apply), `bytes` → Binary |
| `headers` | Envelope headers (CloudEvents extensions, lowercase alphanumeric names; message attributes with the raw envelope) |
| `id` | Message id; stable across retries; FIFO deduplication id by default (then 1-128 ASCII letters, digits and punctuation) |
| `time`, `source`, `subject`, `data_schema` | CloudEvents attributes (not carried by the raw envelope) |
| `content_type` | Override the codec's content type (for `bytes`/`str` bodies) |
| `group_id` | Message group id (required for FIFO destinations; 1-128 ASCII letters, digits and punctuation) |
| `deduplication_id` | FIFO deduplication id (defaults to `id`, but none with content-based deduplication; 1-128 ASCII letters, digits and punctuation) |
| `delay` | Delivery delay in seconds (standard queues, ≤ 900) |
| `sns_subject` | SNS `Subject` (topics only) |
| `codec`, `envelope` | Override codec or envelope for this message |
| `trace_header` | AWS X-Ray trace header (set by telemetry; pass one to continue a trace) |

```python
await topic.publish(
    order,
    attributes={"tenant": "acme", "priority": 5},
    headers={"schemaversion": 2},
    group_id=order.customer_id,        # FIFO topic
)
```

At most **100 attributes** per message, including fanferro's (`fanferro.id` with the default raw
envelope, `fanferro.type` when the message has a type, `content-type` unless a raw message's body
is JSON, `fanferro.encoding` for a body that is not valid SQS text, and one for the pointer of an
offloaded payload). SQS refuses more, and SNS would take them and drop the message for its raw
subscriptions without an error. Names starting with `fanferro.` are reserved. Header integers fit in 64 bits
(send larger ones as text). An empty body (`b""` or `""` with the raw envelope) is refused too, as
SQS and SNS refuse it. Violations raise `ValidationError` before any network call.
Trace context attributes (`traceparent`, `tracestate`) are only added as far as the limit leaves
room. AWS raised the limit from 10 in 2026. Names, types and values count toward the message size.

### Number attributes

SQS and SNS take numbers of at most 38 significant digits: zero, or an absolute value from 10^-128 to
below 10^126. Others raise `ValidationError` before any network call; send them as `str`.

AWS checks how a number is written, not only its value: it counts trailing zeros as digits and
refuses `0E-200`. fanferro sends such numbers in an equal form that AWS takes, so `10**40` goes out
as `1E+40`. SQS returns numbers written out in full, without leading and trailing zeros: `1.50` as
`1.5`, `1E+40` with its 40 zeros. A notification (raw delivery off) carries the number as it was
sent, so its value may read as a `Decimal` where raw delivery gives an `int`.

## Batches

```python
result = await queue.send_batch([ResizeImage(id=i) for i in range(100)], attributes={"source": "import"})
```

Batches are split into calls of up to 10 entries, and of at most 1 MiB in all to a queue
(whatever its `MaximumMessageSize`, which limits each message) or the topic's maximum message size
to a topic. Up to eight calls are in flight at
once, and up to sixteen payload uploads (see large payloads); a slow call or upload does not hold
back the others, which start as soon as a slot is free. On FIFO destinations the message groups are spread over up to eight lanes (one per ten
entries, a group always in the same lane), and each lane sends its calls one after another, with
the retries of a call before its next one, so that each message group keeps its order. Entries the
service reports as failed with retryable errors are retried, up to `publish_retry_attempts` in all.
SQS and SNS store the entries of a FIFO batch call independently, so a FIFO entry is not retried
once a later message of its group in the same call was stored (it would land after it), and once a
message of a group fails (in a call, or before it was sent: validation, an upload), the group's later
messages are not sent: they fail with its error. Send a group's failed messages again in order, from the first that failed.
A call that fails as a whole (throttling, a timeout, a 5xx) has been retried by the AWS SDK already
(`aws_retry`) and is not retried again: its error becomes the result of each of its entries, as
`publish()` raises it. A call that SNS refuses as invalid is the exception: SNS refuses all of a call for
one entry it finds invalid, where SQS fails that entry. Its
entries are sent again one by one, so that only those SNS refuses fail. If some entries still fail, `BatchPublishError` is raised after the others
were sent (`error.result.failed` lists them).
Pass `raise_on_failure=False` to inspect `result.failed`. Cancelling a `send()`, `publish()` or batch
(a timeout, a cancelled task) does not take back what was under way: messages whose call had started
may still arrive, so treat a cancelled publish like a failed one that may have been sent. The options of a batch apply to the plain
bodies; an `OutgoingMessage` in the batch keeps its own.

## FIFO

Destinations whose name ends in `.fifo` are FIFO. Every message needs a group id (pass `group_id=`
or declare `client.topic("x.fifo", group_id=lambda m: m.body.account_id)`). The message id is the
deduplication id unless content-based deduplication is enabled or you pass `deduplication_id`, so
publishing the same message again within five minutes is a no-op.

## Size limits

SQS accepts up to 1 MiB (less when the queue's `MaximumMessageSize` is lower); SNS 256 KiB by
default (topics can raise it with `TopicAttributes(max_message_size=...)`). Larger messages fail
with `MessageTooLargeError` unless [large payload offloading](large-payloads.md) is enabled, and
offloaded payloads over `LargePayloads.max_bytes` (64 MiB by default) fail the same way.

## Prepared messages

`await topic.prepare(obj, **options)` does everything except sending and returns a
`PreparedMessage` that serializes to JSON (`to_json()` / `from_json()`). Send it later with
`client.publish_prepared(...)`, or many with `client.publish_prepared_batch(...)`, which returns
failed entries in `result.failed` rather than raising (`raise_on_failure=False` by default, unlike
`publish_batch`: a relay settles each record by its own outcome). This is the basis of the
[transactional outbox](patterns.md#transactional-outbox).

`prepare()` refuses what `publish()` of the same client would refuse before it calls AWS, with the same error,
so that such a message fails before it is stored: `MessageTooLargeError` for one over the
[size limit](#size-limits) without `large_payloads=`, or with a payload over its `max_bytes`, and
`ValidationError` for its attributes, group id, deduplication id or delay. A payload to offload is uploaded only
when the message is published, so the client that publishes it needs the same `large_payloads=`. What
`prepare()` cannot know shows only then: what AWS refuses (a permission, a topic or bucket that is gone), a lower
size limit of a destination declared with `Provisioning.assume()` (which counts the `max_message_size` you
declare, or else the defaults above), and a presigned URL too long for a message full of attributes.

## Middleware

```python
async def stamp_tenant(context: fanferro.PublishContext, call_next: fanferro.PrepareNext) -> fanferro.PreparedMessage:
    context.message.attributes.setdefault("tenant", current_tenant())
    return await call_next(context)

client = fanferro.Client(publish_middleware=[stamp_tenant])
```

Publish middleware wraps preparation (codec + envelope) for single publishes, batches and
`prepare()` alike.
