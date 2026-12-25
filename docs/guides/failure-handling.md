# Failure handling

## Decision order

When a handler raises:

1. **Handler actions** decide explicitly: `fanferro.Retry(delay=...)`, `fanferro.Requeue(delay=...)`,
   `fanferro.Reject(reason)` (dead-letter now), `fanferro.Discard(reason)` (delete, no retries).
   `Retry` and `Requeue`, like `message.retry()` and `message.requeue()`, count as attempts: once the
   attempt number reached `max_attempts`, `DeadLetterPolicy.on_exhausted` applies to them as in step 4. A delay is a non-negative number
   of seconds: `Retry(delay=-1)` and `message.retry(delay=-1)` raise `ConfigurationError` (also a
   `ValueError`) and leave the message unsettled.
2. `RetryPolicy.classify(error)` (if set) may return `"retry"`, `"dead_letter"` or `"discard"`.
   A `classify` that raises, or returns anything else but `None`, is reported as a `consumer.error` event, and
   the next steps decide as if it had returned `None`.
3. `RetryPolicy.dead_letter_on` exceptions are dead-lettered immediately, and so, with
   `dead_letter_unknown=True`, are exceptions not listed in `RetryPolicy.retry_on`.
4. Otherwise the message is retried, unless the attempt number reached `max_attempts`, in which
   case `DeadLetterPolicy.on_exhausted` applies (default: dead-letter). `on_exhausted="retry"`
   keeps retrying past `max_attempts`, with the backoff of each attempt, until the handler succeeds
   (or SQS redrive moves the message).

The attempt number is SQS's receive count (plus the attempts of requeued copies), less the receives that this consumer
knows were none (see [FIFO queues](consuming.md#fifo-queues)). What it cannot know is that another process handed the message back
untried: as it stopped, or crashed, with the message prefetched, or since an earlier message of the FIFO group
failed. So a message that arrives past `max_attempts` is not given up on sight: its handler runs, and
`on_exhausted` applies if that fails or asks for a retry (a released message is received again first). A message that then stays in the queue (`"leave"`, no dead-letter queue, or one that refuses it) is not run
again by the process that saw it fail. Only more than five attempts past `max_attempts` (on a FIFO queue past attempt 20, or twice `max_attempts`
if that is more) is it taken for one that crashes its workers, and given up without another try. SQS moves it earlier, without a reason and a `message.dead_lettered` event, where the
queue's `maxReceiveCount` is no higher, as a `DeadLetterQueue`'s is by default (5, and 20 on FIFO queues). Messages whose handler could not run, since
[S3](#when-s3-or-sns-cannot-be-reached) or the [idempotency store](#when-a-store-or-a-registry-is-out) is out, are dead-lettered
at `max_attempts` as before, with that error. A handler must therefore stand another run also with `max_attempts=1`, as
delivery is at least once.

### At most once

Some calls must not be made twice, such as charging a card at a provider without idempotency keys. `max_attempts=1` does
not promise that, and neither does `idempotent()`, whose claim expires so that a crashed worker's message runs again. Record the
attempt in a database that all consumers share, before the call, and give up a message that has one:

```python
@consumer.route(PaymentCaptured)
async def charge(message: fanferro.Message[PaymentCaptured]) -> None:
    begun = await db.execute(                         # committed before the call
        "INSERT INTO charges (message_id) VALUES ($1) ON CONFLICT DO NOTHING", message.id)
    if begun == "INSERT 0 0":
        raise fanferro.Reject("tried before: ask the provider whether the card was charged")
    await charge_card(message.body)
```

A message that failed or was cut off at the call then waits in the dead-letter queue for a person, and a redrive does not
charge again until the row is deleted. For messages without a publisher's id (sent by boto3 or an AWS service), key the row on
the payment's own id: `message.id` is SQS's then, which a redrive changes, and `strategy="requeue"` for some messages ([retry strategies](#retry-strategies)). Two copies are no case for a person, so let the row tell them apart. Store the outcome
in it, and return when it says done. Store when the call began, and `raise fanferro.Retry(delay=60)` while the call may still
run: that copy came beside the first. Look for rows that began long ago without an outcome too, as a crashed worker's message may
not have reached the dead-letter queue yet.

Leave `max_attempts` above 1, so that a message whose payload or SNS certificate could not be fetched gets another try: the row
stops those that reached the call. A `message.receive_count > 1` in place of the table misses copies that the publisher or an
outbox relay sent twice.

When you add the record to consumers that ran without one, or upgrade them from 0.13, messages that the old ones tried come back without a
row. For as long as the queue keeps messages (4 days by default), also reject those that were received before, after the
check above, so that the row stays and a redrive does not call again. Don't redrive dead letters of that time unchecked: they
arrive as attempt 1, without a row.

```python
if message.attempt > 1:
    raise fanferro.Reject("perhaps tried before there was a record")
```

### A message that crashes its workers

A message whose handler takes the process down with it (out of memory, a segmentation fault) fails without anybody seeing
it. So it comes back after its visibility timeout and crashes the next process, until a consumer takes it for what it is:

| Queue | Crashes with `max_attempts=5` | with `max_attempts=3` | over about |
| --- | --- | --- | --- |
| standard | 10 (`max_attempts + 5`) | 8 | 7 minutes |
| FIFO | 20 | 20 | 15 minutes |

(At a visibility timeout of 30 seconds and processes that are back within a minute.) SQS ends it earlier where the queue
has a redrive policy with a lower `maxReceiveCount`: after 5 crashes with a `DeadLetterQueue` on a standard queue, 20 on a FIFO
queue. An idempotency store makes it slower, as each next try waits for the claim of the crashed worker (`lock_ttl`, 15
minutes): about two hours in all. It takes as many crashes as in the table on a standard queue then, also with a lower `maxReceiveCount`, since
what waits for a claim goes back as a copy whose receives SQS counts anew, and about 9 on a FIFO queue. A message without a publisher's id
goes back itself, unless your `key=` reads neither `message.id` (SQS's then) nor `message.sqs_message_id`: 5 crashes at the defaults, in about an hour, and 2 with a
`DeadLetterQueue` of the defaults. With `on_exhausted="retry"` or
`max_attempts=None` only SQS ends it, and on a standard queue with a store not even SQS does while copies are sent: it runs again after each claim
until you remove it. On a standard queue, `max_attempts` lowers the bound; on a FIFO queue it is `max_receive_count` that does, at the
price below: there each message behind a failing one is received with it several times, unseen, so that a lower bound would
give up messages that no handler has run. On a standard queue that can still happen to a message that waits in the same
process behind the crashing one each time (`concurrency=1`): the consumer gives it up at the table's bound, and SQS moves it at a lower `maxReceiveCount`.
`prefetch=0` avoids it, as the consumer then receives only what it can handle at once. Without a dead-letter queue, a message that is given up stays in its queue
(`on_missing_queue`) but is not run any more.

A handler that raises `asyncio.CancelledError` while the consumer is not cancelling it (it awaited
a task or future that something else cancelled) fails like any other handler: the consumer raises
`HandlerCancelledError` in its place (the `CancelledError` is its `__cause__`) and the steps above
decide. Only a cancellation of the message's task, when the consumer stops past its drain timeout,
releases the message unfinished. Exceptions that do not derive from `Exception` (the
`BaseException` timeouts of some libraries) are failures too; only `KeyboardInterrupt` and
`SystemExit` (the process is ending) and `GeneratorExit` (the coroutine is being closed) end the
handler like a cancellation.

A message whose processing fails outside these steps (a bug in fanferro or in a consume middleware's
failure path, reported as `consumer.error`) is retried after the backoff of its attempt, so that
`max_attempts` and the dead-letter policy still apply; it is not left leased.

```python
consumer = client.consumer(
    queue,
    retry=fanferro.RetryPolicy(
        max_attempts=5,
        backoff=fanferro.Backoff.exponential(initial=1, maximum=300),   # jittered
        strategy="visibility",              # or "requeue"
        dead_letter_on=(ValidationError, PermissionError),
    ),
    dead_letter=fanferro.DeadLetterPolicy(on_unroutable="dead_letter", on_decode_error="dead_letter"),
)
```

## Retry strategies

* `"visibility"` (default): `ChangeMessageVisibility` to the backoff delay. Cheap; the SQS receive
  count keeps growing; delays up to 12 hours; a FIFO group is blocked while its message waits.
* `"requeue"`: send a copy with `fanferro.attempt` incremented and delete the original. The copy has another
  `message.sqs_message_id`. Its `message.id` stays, except where that is SQS's as the publisher gave none, and SNS delivers without raw
  delivery or the message has 98 attributes or more. Resets the SQS
  receive count (a queue `RedrivePolicy` never cuts the sequence short before `max_attempts`) and supports delays up to
  15 minutes on standard queues. A crash between send and delete can duplicate the message. On a
  FIFO queue the copy goes behind the rest of its message group, which loses its order (consumers
  emit a `config.warning`); keep `"visibility"` there. SQS refuses a copy larger than the queue's `MaximumMessageSize`,
  which SNS deliveries need not keep to: such a message goes back itself after the same delay, as with
  `"visibility"`, and the consumer says so once (`config.warning`).

`message.attempt` counts processing attempts across both (SQS receives plus requeues; not the
receives of FIFO messages handed back unprocessed, see [FIFO queues](consuming.md#fifo-queues)).

## Dead-letter queues

Declare one with the queue:

```python
queue = client.queue("orders", dead_letter=fanferro.DeadLetterQueue("orders-dlq", max_receive_count=10))
```

fanferro provisions the DLQ first and sets the queue's `RedrivePolicy`. When fanferro dead-letters a
message it **forwards** it (original body and attributes) and adds `fanferro.dead-letter` (when the
message has fewer than 100 attributes and room for it within the DLQ's maximum size): a JSON document with `reason`, `source`, `queue`,
`sqs_message_id`, `receive_count`, `attempt`, `message_type`, `message_id`, `error_type`,
`error_message` and `time`.
Consuming the DLQ, `message.dead_letter_info` reads it as a `fanferro.DeadLetterInfo`
(`info.reason`, `info.attempt`, `info.time` as a `datetime`; `info.document` is the whole document).

While the DLQ does not answer, answers with an error of the server or throttles, the consumer keeps the message and tries the
forward again for two minutes. After that, and at once when SQS refuses it (no permission, no such queue) or the
consumer stops, `message.dead_letter_failed` tells it and the message comes back to its queue. Alert on that event, or on `dead_letter_failing_since` of the
consumer's `health()`: with a missing `sqs:SendMessage` on the DLQ the consumer stays `healthy()` and `ready()`, while the DLQ looks
empty and the messages come back until they expire. If a message
has attempts left, or `on_exhausted="retry"`, its handler runs again. Otherwise the consumer forwards it again each time it
comes back, with the reason and error of its last attempt, and does not drop it with `on_exhausted="discard"`. Only the consumer
that was refused knows of it: another process, also the same one restarted, runs the handler again, or, for a message
[far past `max_attempts`](#a-message-that-crashes-its-workers), applies `on_exhausted` at once, so `"discard"` deletes it. SQS moves it by
itself once it was received `max_receive_count` times, with its source but without a reason.
The first failure is the last where a message cannot be kept, which is so in AWS Lambda and with `heartbeat=False`, and
where that would hold up others: for a handler that settles the message itself (`await message.dead_letter()`), and while many messages are
kept already (twice as many as may be in flight; on a FIFO queue one for every 20, and at least one).
A copy whose answer was lost may be in the DLQ, so an outage can leave several there, as each receive always could.

Keep `max_receive_count` at least `RetryPolicy.max_attempts` (both are 5 by default) so SQS redrive
is only the safety net (with `strategy="visibility"`, a consumer emits a `config.warning` when
`max_attempts` exceeds it). On FIFO queues keep it at least twice `max_attempts`, more where several
messages of a group may fail in a row: SQS also counts the receives of messages handed back since an
earlier message of their group is retried, a few for each process that reads the queue (see [FIFO queues](consuming.md#fifo-queues)). Unset, it
is 20 for FIFO queues, and a consumer warns when it is below twice `max_attempts`.

The consumer finds the DLQ from `DeadLetterPolicy(queue=...)`, the queue's `DeadLetterQueue`
declaration, or the queue's `RedrivePolicy`. Without one, `on_missing_queue` applies
(`"leave"`: retry with maximum backoff; `"retry"`; `"discard"`), with a `config.warning` event that
says which. The message's `outcome` is then what happened (`"retried"` or `"discarded"`, and a
discard emits `message.dropped`), and a later settlement's `LeaseError` says that `dead_letter()`
found no dead-letter queue. `"discard"` deletes messages nobody has read, too: one whose payload or codec could not be
reached until its attempts were used up.

## Messages that never reach a handler

| Situation | Action (configurable) | Event |
| --- | --- | --- |
| Envelope/transport/codec cannot decode | `on_decode_error` (dead-letter) | `message.decode_failed` |
| Payload, or certificate of an SNS signature, cannot be fetched for now | [goes back for about an hour in all](#when-s3-or-sns-cannot-be-reached), then `on_exhausted` | `payload.unavailable`, `sns.certificate_unavailable` |
| No route matches | `on_unroutable` (dead-letter) | `message.unroutable` |
| Past `max_attempts`, and its last attempt failed in this process, or [far past `max_attempts`](#a-message-that-crashes-its-workers) | `on_exhausted` (dead-letter; `"retry"` runs the handler) | `message.dead_lettered` |
| Idempotency: already processed | acked | `message.duplicate` |
| Idempotency: claimed elsewhere (in progress, or its worker crashed) | postponed by `retry_delay`, not counted as an attempt | `message.requeued` (FIFO, or with SQS's id in the key: `message.retry_scheduled`) |
| Idempotency store fails to claim, or a codec cannot reach what it asks | [goes back for about an hour in all](#when-a-store-or-a-registry-is-out), then `on_exhausted` | `message.failed` |
| Offloaded payload missing, with `delete_offloaded_payloads=True` | acked as already processed, although [it may be lost](large-payloads.md#cleanup) | `payload.missing`, `message.duplicate` |

### When S3 or SNS cannot be reached

A consumer fetches the payload of a [large message](large-payloads.md) from S3, and the certificate of
an SNS signature from SNS. When that fails for a reason that may pass (no answer, an error of S3, denied access, a
disabled KMS key), the message goes back to its queue for 10 seconds, then 80 seconds, 11 minutes and 45 minutes. Its
handler does not see it, but each time counts as an attempt and as a receive, so with the defaults
(`max_attempts` and `max_receive_count` of 5) an outage or a wrong policy may last about an hour before messages reach the
dead-letter queue, with the error of the fetch. `redrive()` gets them back.

With `RetryPolicy(strategy="requeue")` on a standard queue whose `maxReceiveCount` is lower than `max_attempts`, the messages go
back as copies, which are no receives, so that SQS does not dead-letter them before their attempts are used up. A copy waits for 15 minutes at most:
with the default of 5 attempts that makes about 27 minutes in all, so raise `max_attempts` to survive a longer outage.

* It is the same on standard and FIFO queues (where the message's group waits behind it, as behind one whose handler
  failed), with `heartbeat=False` and in AWS Lambda. `RetryPolicy(max_attempts=...)` applies, its backoff does not.
* Alarm on `payload.unavailable` and `sns.certificate_unavailable`: they tell of it with the first message, and then once a
  minute at most (for certificates, once for the queue's region and once for others). `consumer.health()` has the figures. Only the certificates of the queue's own region count for
  `ready()`: which bucket or other region is asked is up to who sends the message.
* A bucket or endpoint that gave no answer several times in a row is asked by one message every 15 seconds. The others that
  need it go back for five minutes or more meanwhile (`message.requeued`), which is no attempt, so that messages without a payload in S3
  find a place. This takes `sqs:SendMessage` on the queue: without it, on a FIFO queue, and in a Lambda function with
  `report_batch_item_failures=False`, SQS counts the receive.
* Without heartbeats, and in AWS Lambda, keep the visibility timeout above a minute: a fetch that gets no answer takes
  some 50 seconds, and a message that becomes visible meanwhile is received again.
* `on_exhausted="discard"` dead-letters such a message, since nobody has read it.
* With `reference="both"` such a fetch takes some 70 seconds, as it tries the URL as well: make that visibility timeout 90
  seconds or more.
* In AWS Lambda a fetch ends with the time of the invocation (`timeout_margin` before the function times out), and its
  message goes back as above. The other records of the batch do not wait for it, but on a FIFO queue those behind it in its
  group go back too. The function returns only then, so such an invocation takes all of its time, until S3 is known to be silent
  (three fetches in a row without an answer for 5 seconds or more, in one execution environment).
* A payload that is gone (`NoSuchKey`, or a presigned URL that expired) or damaged is no outage: the message
  fails to decode, at once.
* Give consumers `s3:ListBucket` on the bucket. Without it S3 answers `AccessDenied` for an object that
  does not exist as well, and its message is tried for an hour.

### When a store or a registry is out

An idempotency store that fails to claim a message, or a codec that cannot reach the schema registry it asks
([how it says so](message-formats.md)), is no fault of the message either: the message goes back for 10 seconds, 80 seconds,
11 minutes and 45 minutes, as above, with a `message.failed` event each time. This uses up its attempts, so after about an hour by
default `on_exhausted` applies (`"discard"` dead-letters it, as no handler has seen it). With
`RetryPolicy(strategy="requeue")` a standard queue gets a copy each time (not of a message with SQS's id in its key while the store is out), for 15 minutes at most, so that `on_exhausted`
applies after about 27 minutes by default: raise `max_attempts` to survive a longer outage.

A call of the store that takes longer than 10 seconds has failed. If the store fails to complete or release a claim, that is
reported (`consumer.error`), and the message goes on as its handler decided. These calls come after the handler, so their time does not
count towards `handler_timeout`; in AWS Lambda they end with the invocation, within 0.9 seconds after the time of its handlers is up ([`timeout_margin`](deployment.md#lambda)). An error of the store that your own handler raises is an error of the handler, with the backoff of the
`RetryPolicy`.

## Poison messages and redrive

Look at what is in a dead-letter queue with `peek`, and move the messages back with `redrive` once
the cause is fixed. A message there may have been handled already, if its handler was slower than the visibility timeout or its
delete failed, so a redrive of handlers that are not idempotent repeats their effects:

```python
dlq = queue.dead_letter_queue  # the queue of its DeadLetterQueue (None without one)
assert dlq is not None
for message in await dlq.peek(limit=20):
    info = message.dead_letter_info  # a fanferro.DeadLetterInfo; None when SQS's redrive policy moved it
    reason = f"{info.reason} ({info.error_type})" if info else "moved by SQS"
    print(message.sqs_message_id, reason, message.body[:200])

result = await dlq.redrive(max_per_second=50)
print(result.moved, result.destinations, result.not_moved)
```

`peek(limit=10)` receives up to `limit` messages, keeps them hidden until it has them all (or the
queue has no more visible ones) and makes them visible again before it returns. Each
`PeekedMessage` has the SQS body as received (the encoded message, or an SNS notification or
claim-check pointer, which are not unwrapped or fetched), `raw_attributes` and `attributes`,
`dead_letter_info`, `source` and `requeued_attempts`. A peek is a receive: it adds one to each
message's `ApproximateReceiveCount`, which matters for a dead-letter queue that has a redrive
policy of its own, and for a consumer of yours on the dead-letter queue: give that `RetryPolicy(max_attempts=None)`. On a FIFO queue, SQS hands out no further messages of a group while
some are hidden, so a peek shows at most the first 10 messages of each group. A peek that takes longer than its
`visibility_timeout` (30 seconds) ends once it receives only messages it already has, so it may show fewer than there are: give a longer one
for a large `limit`.

`redrive(to=None, *, types=None, reason=None, limit=None, max_per_second=None, reset_attempts=True)`
moves messages until the queue has no visible messages left or `limit` were moved:

* Each message goes back to its source: for messages SQS's redrive policy moved, the queue SQS
  recorded (`DeadLetterQueueSourceArn`), else the queue fanferro dead-lettered it from (`source` in
  `fanferro.dead-letter`). Whoever sends a message can set that attribute, so a recorded `source`
  is used only when that queue's `RedrivePolicy` names this dead-letter queue, as a
  `DeadLetterQueue` declaration sets it: otherwise a crafted message could have the redrive send it,
  with your credentials, to any queue you may send to. Messages forwarded with
  `DeadLetterPolicy(queue=...)` from a queue whose redrive policy names another queue (or none)
  therefore stay, and need `to=`. So do those that SNS could not deliver and put into the subscription's dead-letter
  queue: nothing in them names a source. `to=` (a queue or a queue name) sends every message there
  instead.
* It is sent with its body and attributes, without `fanferro.dead-letter` and, unless
  `reset_attempts=False`, without `fanferro.attempt`. With `RetryPolicy(strategy="requeue")` that
  attribute counts the attempts: a message dead-lettered after 4 requeues would otherwise start at
  attempt 5 and, with `max_attempts=5`, go back to the dead-letter queue after one try. (With the
  default `strategy="visibility"`, the receive count starts over anyway, since the redriven message
  is a new SQS message.)
* It is deleted from the dead-letter queue once it was sent (one whose delete fails is then in
  both queues, counted in `result.moved` and listed in `result.not_deleted`; a delete that fails for a
  moment is tried again first). FIFO messages keep
  their message group and their order within it: each call to a FIFO queue carries one message of a
  group, so a queue whose messages share one group is moved more slowly.
* Messages that cannot be moved (no known source, a source queue that no longer exists, a failed
  send) stay in the dead-letter queue, visible again, and are listed in `result.not_moved` with the
  error; `result.ok` is false then. Redrive them with `to=` once you know where they belong. A source that cannot
  be looked up for a reason that may pass is tried a few times, and again 30 seconds later at the earliest, if the
  redrive still goes on then: the next redrive moves the messages it lists meanwhile.
* A message whose visibility timeout ran out before its turn came, as extending it failed until then, is listed
  there too: another redrive of the queue can receive it again by then, and may have moved it. Redrive it again, with a
  longer `visibility_timeout` or at a higher rate if that goes on.
* A message that fails again while the redrive runs comes back to the dead-letter queue. The redrive
  moves each message once: it leaves such a message there and lists it in `result.not_moved`, also when
  it failed for another `reason` than the one the redrive was limited to. (Messages that say the same
  and have no id of their own are told apart by when they arrived: one that arrives after another was
  moved may be taken for a copy of it, and is moved by the next redrive. If every message was received
  before, as by a peek, this needs a client whose clock is right.)
* A receive from the dead-letter queue that fails (after the SDK's retries) stops the redrive with
  a `RedriveError`, the receive error as its cause. What was moved stays moved, and the error's
  `result` says what the redrive did until then, messages left in both queues included: run it
  again.
* So does a missing permission, KMS key or queue, for which SQS refuses whatever the redrive asks. When
  it may not delete, the redrive stops at once: the messages it had just sent, at most ten, are then in
  both queues (`result.not_deleted`). Fix that before you run it again, or it copies ten more. When it
  may not send to the queue given as `to=`, it stops too. Without `to=`, messages may come from several
  queues: it lists those of a queue that refuses them in `result.not_moved`, moves the others, and
  raises at the end only if every queue refused.

### Only some of the messages

A dead-letter queue often holds several kinds of messages, and a fix is ready for one of them.
`types` and `reason` limit a redrive to the messages they match, and `delete_messages` deletes
messages that will never succeed:

```python
result = await dlq.redrive(types=[OrderPlaced, "billing.invoice_paid.v1"], limit=100)
print(result.moved, result.skipped)

preview = await dlq.delete_messages(types=["inventory.reserved.v1"], dry_run=True)
print(preview.matched, preview.skipped)  # {"inventory.reserved.v1": 12} 88
deleted = await dlq.delete_messages(types=["inventory.reserved.v1"], reason="retries exhausted")
```

* `types` takes message classes (their type name and aliases) and type names, compared exactly. A
  message's type is the one fanferro recorded when it dead-lettered it, else the one its envelope
  has: `fanferro.type`, a CloudEvents `type`, `aws.s3.event` and the like, inside an SNS notification
  too, read with the client's `accept_envelopes`. A custom envelope is not called, and might read
  another type than a built-in one after it: a message that none of the built-in envelopes before it
  reads matches only by the type recorded when fanferro dead-lettered it, and is skipped when SQS's
  redrive policy moved it. The command line and other clients do not know your custom envelopes, nor
  those of a consumer's own `envelopes`: check with `peek` or a dry run first. A message without a type, or one no envelope can read,
  matches no `types`; one without a type that fanferro dead-lettered can be matched by `reason`.
* `reason` is the reason fanferro recorded (`message.dead_letter_info.reason`), compared exactly;
  messages SQS's redrive policy moved have none. With both, a message must match both.
* `delete_messages` refuses to run without either; `purge()` empties a queue. With `dry_run=True` it
  only counts, receiving the messages as a real run does. On a FIFO queue a dry run sees the front of
  each message group only: a real run deletes that, and then what it finds behind it (`unreached`
  counts it, whether it matches or not, and also what is behind a message that does not match or one in flight elsewhere, which a real run does not reach either). The payload of a deleted message that was
  offloaded stays in S3 (a lifecycle rule expires it), since copies of the message in other queues may
  point to it. Payloads are not fetched to find the type either.
* `limit` counts the messages moved or deleted, and `max_per_second` those moved, not the ones
  looked at.

SQS has no way to look for a message: every message is received, those that match are moved or
deleted, and the others (`result.skipped`) are kept hidden, so that each is seen once, and made
visible again when the run ends. They stay the same messages, with their id, body, attributes and
sent time (retention goes on counting from it). This has consequences:

* **They are hidden while it runs**, from consumers and other runs. They are released however the run
  ends: done, at its `limit`, by an error, or cancelled, when it finishes the batch it is sending or
  deleting and releases the rest in the background. `client.close()` stops the runs in progress and
  waits for that, up to 30 seconds. Those whose release fails are counted in `result.unreleased` and
  reappear, like all of them if the process is killed, after `visibility_timeout`: 60 seconds, extended
  while the run goes on, and growing to several minutes when it holds tens of thousands.
* **Their receive count goes up** by one, as with a peek. A queue with a redrive policy of its own
  would move them on because of it, so a filter on one is a `ValidationError`.
* **SQS allows about 120,000 messages in flight** per queue, then returns no more. A run that holds
  100,000 stops with a `RedriveError` or `DeleteMessagesError` (`result` says what it did) instead of
  passing for finished: move or delete some of the messages that stay first. So does any run, with a
  filter or without, that gets no more messages because consumers or other runs hold them:
  `result.unreached` says about how many it did not look at, and the error is retryable (its cause is a
  `ThrottledError`), as others come within reach once consumers have deleted or released some. When it is
  what the run itself skips that fills the queue, move or delete some of that first. A peek that gets
  none for that reason raises the `ThrottledError`; one that gets some returns those. On a FIFO queue
  just below the limit nothing tells whether that was the reason or the groups in flight: the run ends
  without an error, `unreached` counts what is still visible and `result.ok` is false.
* **On a FIFO queue, a message that stays hides those behind it.** SQS returns no further messages of
  a group while one is hidden, and releasing it does not help, as it comes first again. A redrive to a
  FIFO queue never moves a message past an earlier one of its group that stays: those received with it
  are in `result.not_moved`, and `result.unreached` says about how many were not seen at all. A redrive
  to a standard queue, and a delete, take the matching messages that were received (a delete leaves the
  order of the others as it was) and count the rest in `unreached`. `result.ok` is false unless
  `unreached` is 0 (`None`: not known). Move or delete what is in front to get further. `unreached` is an
  estimate by SQS's `ApproximateNumberOfMessages`, which lags for up to about a minute. A run that holds
  messages therefore waits at its end, for up to 10 seconds, until SQS counts exactly those as in flight
  (at least a second when it moved or deleted some, and in vain when consumers hold others). After that, messages it has just moved, deleted or
  received may still be counted, `unreached` is `None` when the counts are out of date and would say that
  nothing is left, and counts from before an earlier run ended can be too low: run again after a minute
  to be sure. Messages behind one that a consumer has, or a run that was killed, are in
  `unreached` too. For them, a run that holds none itself waits at its end until SQS counts none as visible, or the
  counts have held still for 10 seconds (or as long as the run ever paused, up to a minute). It waits for about a
  minute at most, or two after such pauses. `unreached`
  is `None` if they still change then, or show visible messages but none in flight to a run that got no message.
* **A receive whose answer the network lost hides messages from the run**, on a standard queue too: SQS may have taken up
  to ten for it, which come back after `visibility_timeout`. The receive is tried again, and when the run gets to the end
  of the queue before that time is over, `unreached` is `None` rather than 0 and `result.ok` is false: run it again then.
  (A run that stops at its `limit` does not look for what is left.)

Peek, redrive and delete are built on receive, send and delete, so they work the same on SQS, emulators and the
in-memory broker, and need `sqs:ReceiveMessage`, `sqs:ChangeMessageVisibility`, `sqs:SendMessage`,
`sqs:DeleteMessage` (redrive and delete also `sqs:GetQueueAttributes` on the dead-letter queue, redrive on the
recorded sources too, and `sqs:GetQueueUrl` for sources given as ARNs), besides what resolving the
queue takes (`sqs:GetQueueAttributes`, and `sqs:GetQueueUrl` for a queue given by name).

The same from a shell, for any queue URL (with the usual AWS credentials and region):

```bash
fanferro dlq stats --queue-url https://sqs.eu-north-1.amazonaws.com/123456789012/orders-dlq
fanferro dlq peek --queue-url ... --limit 20          # --json for every attribute and the full body
fanferro dlq redrive --queue-url ... --max-per-second 50 [--to-url ...] [--limit N] [--keep-attempts]
fanferro dlq redrive --queue-url ... --type orders.placed.v1 --type orders.cancelled.v1
fanferro dlq delete --queue-url ... --type orders.placed.v1         # shows what it would delete
fanferro dlq delete --queue-url ... --type orders.placed.v1 --yes   # deletes it [--limit N]
```

`--type` can be repeated, and `--reason "retries exhausted"` filters by reason. `fanferro dlq delete`
needs one of the two, and deletes nothing without `--yes`. Both commands exit with 1 when messages they
should have moved or deleted were left behind, were out of reach on a FIFO queue, or could not be made
visible again; skipped messages are not a failure.

> **Prefer `Queue.redrive()` or `fanferro dlq redrive` to "Start DLQ redrive" in the SQS console**
> (`StartMessageMoveTask`). Without a destination, SQS's own redrive fails with
> `CouldNotDetermineMessageSource` for messages that fanferro dead-lettered, and moves none of them. With
> the queue as its destination ("Redrive to custom destination") it moves them, but leaves
> `fanferro.attempt` on them: a message that was requeued (`RetryPolicy(strategy="requeue")`) keeps the
> attempts it has used, and one that had used them all goes back to the dead-letter queue after one more
> failure.

SQS records a source only for messages that its own redrive policy moved to the dead-letter queue, after
`max_receive_count` receives. fanferro sends a message there as soon as its retries are used up or its
handler rejects it, so most messages in a fanferro dead-letter queue are of the other kind.
`Queue.redrive()` moves both kinds to their source (or to `to=`, which some need, see above), and removes `fanferro.dead-letter` and
`fanferro.attempt`, which SQS keeps. What SQS did in a run on AWS is in the
[parity notes](../parity/README.md) (M15).

## Robustness built in

* Every AWS call is retried by the AWS SDK (standard mode, jittered exponential backoff;
  `AwsRetry`) and has timeouts (`Timeouts`): a call whose response does not start within 10 s
  (a dead connection) fails and is retried, instead of waiting for as long as the connection
  stays open. Long polls get at least their wait time plus 15 s, large uploads more time per
  64 KiB. An answer that began has 50 s more to arrive, a payload object in S3 five minutes besides the time for its size. The receives of a consumer are tried at most twice, since it repeats them itself (below), and those of
  `peek()`, `redrive()` and `delete_messages()` once more after one without an answer: with their short waits that ends after about half a minute.
  In an outage a quota for each client and service keeps the retries to about four per second, so that they add
  little to the load of a service that fails; within seconds of its end calls are retried again.
* After a call that got no answer the client opens new connections: those that lay idle are likely as dead (a NAT
  gateway that failed over, a service that moved to other addresses), and each would cost a call its timeout.
* An answer that is not AWS's never counts as success: a proxy or load balancer on the way that answers
  `200 OK` with nothing, or with a page of its own, fails the call like a lost connection does. Nor does it count
  as a refusal: the `404` or `403` of a proxy, without an error code or a request id of AWS's, says nothing about
  the queue or your permissions. The call is retried, and the error (`kind="transient"`) says what came instead.
* Batch entries the service reports as failed are retried individually
  (`publish_retry_attempts`); a batch call that fails as a whole is retried by the SDK only, except that the
  entries of one SNS refuses as invalid are sent one by one. With
  `Client(verify_md5=True)` (off by default: TLS protects messages in transit), MD5 digests of
  received messages and of messages sent to standard queues are verified.
* The receive loops back off on errors (1 s → 10 s) and recover by themselves. A long poll that
  gets no answer is given up 15 s after its wait time, so that health checks tell an outage from a consumer that
  is stuck; the receives after it wait for a second only until one succeeds, so that consumers are back within
  half a minute of the network. `receive.failed` and `lease.extension_failed` are emitted at most once a minute for the same error;
  the metrics (`receive_errors`, `lease_extension_failures`) count every failure.
* A queue that hands out nothing because too many of its messages are in flight is reported
  (`receive.in_flight_limit`, [below](#too-many-messages-in-flight)).
* Settlement (deletes, visibility changes) is batched, and retried where that is safe. A delete that fails emits
  `message.ack_failed`, a release (`message.release()`, a stop, the messages of a FIFO group behind one that is retried) `message.release_failed`, the retry of a failed handler
  or of a message that waits for an idempotency claim `consumer.error`, and an awaited `message.retry()` or `release()` raises in the handler; the message is redelivered (handlers must be idempotent). One that comes [after the visibility ran out](consuming.md#visibility-and-heartbeats) fails too (a retry with `message.ack_failed`, or `consumer.error` on a FIFO queue, which refuses it itself).
* Publishing uses stable message ids, so retries are deduplicated on FIFO destinations and by
  idempotent consumers on standard ones.

### Too many messages in flight

SQS lets a queue have about 120,000 messages in flight: received, not deleted yet and not visible
again. At that limit it hands out no more until some are deleted or released, and a long poll returns
nothing, exactly as if the queue were empty. On a standard queue only a short poll (`wait_time=0`)
fails, with `OverLimit` (`receive.failed`); a FIFO queue never says so.

A consumer handles at most `concurrency` + `prefetch` messages at a time, but others wait in flight too:
`RetryPolicy` keeps a failed one in flight for its backoff, so many failures with long delays add up, and
so do handlers that leave messages unsettled with a long visibility timeout. When a receive returns
nothing, a consumer therefore looks at the queue's counts, at most every five minutes, and emits a
`receive.in_flight_limit` warning (fields `queue`, `visible` and `in_flight`) when messages are visible and
as many as SQS allows are in flight (at least 108,000 on a standard queue, where the limit is
approximate, and 120,000 on a FIFO queue). That takes `sqs:GetQueueAttributes`, which consumers
have anyway to resolve their queue; without it the consumer goes on and does not ask again.

To get below the limit, shorten the backoff, or dead-letter what cannot succeed. On a standard queue
retries that wait up to 15 minutes can use `strategy="requeue"`: their copies are delayed, not in
flight. AWS also suggests more queues, or [asking for a higher
quota](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-queues.html).
fanferro cannot see a raised quota: it goes by 120,000, so a queue that has more than 132,000 in flight
is taken for one with a higher limit, and is not reported when it reaches that.

A FIFO queue can also hand out nothing with few messages in flight: when every visible message is
behind one of its group that is in flight, or beyond the first 120,000 messages of the queue, which are
all that [SQS looks through](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/avoid-backlog-with-the-same-message-group-id.html)
for groups with a message to hand out. Neither is reported.
CloudWatch's `ApproximateNumberOfMessagesNotVisible` is the metric to alert on before it happens.
