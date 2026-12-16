# Failure handling

## Decision order

When a handler raises:

1. **Handler actions** decide explicitly: `fanferro.Retry(delay=...)`, `fanferro.Requeue(delay=...)`,
   `fanferro.Reject(reason)` (dead-letter now), `fanferro.Discard(reason)` (delete, no retries).
   `Retry` and `Requeue` count as attempts: once the attempt number reached `max_attempts`,
   `DeadLetterPolicy.on_exhausted` applies to them as in step 4. A delay is a non-negative number
   of seconds: `Retry(delay=-1)` and `message.retry(delay=-1)` raise `ConfigurationError` (also a
   `ValueError`) and leave the message unsettled.
2. `RetryPolicy.classify(error)` (if set) may return `"retry"`, `"dead_letter"` or `"discard"`.
   A `classify` that raises is reported as a `consumer.error` event (with its own exception), and
   the next steps decide as if it had returned `None`.
3. `RetryPolicy.dead_letter_on` exceptions are dead-lettered immediately, and so, with
   `dead_letter_unknown=True`, are exceptions not listed in `RetryPolicy.retry_on`.
4. Otherwise the message is retried, unless the attempt number reached `max_attempts`, in which
   case `DeadLetterPolicy.on_exhausted` applies (default: dead-letter). `on_exhausted="retry"`
   keeps retrying past `max_attempts`, with the backoff of each attempt, until the handler succeeds
   (or SQS redrive moves the message).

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
* `"requeue"`: send a copy with `fanferro.attempt` incremented and delete the original. Resets the SQS
  receive count (a queue `RedrivePolicy` never cuts the sequence short) and supports delays up to
  15 minutes on standard queues. A crash between send and delete can duplicate the message. On a
  FIFO queue the copy goes behind the rest of its message group, which loses its order (consumers
  emit a `config.warning`); keep `"visibility"` there.

`message.attempt` counts processing attempts across both (SQS receives plus requeues; not the
receives of FIFO messages handed back unprocessed, see [FIFO queues](consuming.md#fifo-queues)).

## Dead-letter queues

Declare one with the queue:

```python
queue = client.queue("orders", dead_letter=fanferro.DeadLetterQueue("orders-dlq", max_receive_count=10))
```

fanferro provisions the DLQ first and sets the queue's `RedrivePolicy`. When fanferro dead-letters a
message it **forwards** it (original body and attributes, so SQS "redrive to source" works) and
adds `fanferro.dead-letter` (when the message has fewer than 10 attributes): a JSON document with
`reason`, `source`, `queue`, `sqs_message_id`, `receive_count`, `attempt`, `message_type`,
`message_id`, `error_type`, `error_message` and `time`.
Consuming the DLQ, `message.dead_letter_info` reads it as a `fanferro.DeadLetterInfo`
(`info.reason`, `info.attempt`, `info.time` as a `datetime`; `info.document` is the whole document).

Keep `max_receive_count` at least `RetryPolicy.max_attempts` (both are 5 by default) so SQS redrive
is only the safety net (with `strategy="visibility"`, a consumer emits a `config.warning` when
`max_attempts` exceeds it). On FIFO queues keep it at least twice `max_attempts`, more where several
messages of a group may fail in a row: SQS also counts the receives of messages handed back while an
earlier message of their group is retried (see [FIFO queues](consuming.md#fifo-queues)). Unset, it
is 20 for FIFO queues, and a consumer warns when it is below twice `max_attempts`.

The consumer finds the DLQ from `DeadLetterPolicy(queue=...)`, the queue's `DeadLetterQueue`
declaration, or the queue's `RedrivePolicy`. Without one, `on_missing_queue` applies
(`"leave"`: retry with maximum backoff; `"retry"`; `"discard"`), with a `config.warning` event that
says which. The message's `outcome` is then what happened (`"retried"` or `"discarded"`, and a
discard emits `message.dropped`), and a later settlement's `LeaseError` says that `dead_letter()`
found no dead-letter queue.

## Messages that never reach a handler

| Situation | Action (configurable) | Event |
| --- | --- | --- |
| Envelope/transport/codec cannot decode | `on_decode_error` (dead-letter) | `message.decode_failed` |
| Transient decode failure (S3 download error) | retried with backoff | `message.decode_failed` |
| No route matches | `on_unroutable` (dead-letter) | `message.unroutable` |
| Attempt > `max_attempts` on receipt | `on_exhausted` (dead-letter; `"retry"` runs the handler) | `message.dead_lettered` |
| Idempotency: already processed | acked | `message.duplicate` |
| Idempotency: claimed elsewhere (in progress, or its worker crashed) | postponed by `retry_delay`, not counted as an attempt | `message.requeued` (FIFO: `message.retry_scheduled`) |
| Offloaded payload missing, with `delete_offloaded_payloads=True` | acked as already processed | `message.duplicate` |

## Poison messages and redrive

Look at what is in a dead-letter queue with `peek`, and move the messages back with `redrive` once
the cause is fixed:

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
message's `ApproximateReceiveCount`, which matters only for a dead-letter queue that has a redrive
policy of its own. On a FIFO queue, SQS hands out no further messages of a group while
some are hidden, so a peek shows at most the first 10 messages of each group.

`redrive(to=None, *, limit=None, max_per_second=None, reset_attempts=True)` moves messages until
the queue has no visible messages left or `limit` were moved:

* Each message goes back to its source: for messages SQS's redrive policy moved, the queue SQS
  recorded (`DeadLetterQueueSourceArn`), else the queue fanferro dead-lettered it from (`source` in
  `fanferro.dead-letter`). Whoever sends a message can set that attribute, so a recorded `source`
  is used only when that queue's `RedrivePolicy` names this dead-letter queue, as a
  `DeadLetterQueue` declaration sets it: otherwise a crafted message could have the redrive send it,
  with your credentials, to any queue you may send to. Messages forwarded with
  `DeadLetterPolicy(queue=...)` from a queue whose redrive policy names another queue (or none)
  therefore stay, and need `to=`. `to=` (a queue or a queue name) sends every message there
  instead.
* It is sent with its body and attributes, without `fanferro.dead-letter` and, unless
  `reset_attempts=False`, without `fanferro.attempt`. With `RetryPolicy(strategy="requeue")` that
  attribute counts the attempts: a message dead-lettered after 4 requeues would otherwise start at
  attempt 5 and, with `max_attempts=5`, go back to the dead-letter queue after one try. (With the
  default `strategy="visibility"`, the receive count starts over anyway, since the redriven message
  is a new SQS message.)
* It is deleted from the dead-letter queue once it was sent (one whose delete fails is then in
  both queues, counted in `result.moved` and listed in `result.not_deleted`). FIFO messages keep
  their message group and their order within it.
* Messages that cannot be moved (no known source, a source queue that no longer exists, a failed
  send) stay in the dead-letter queue, visible again, and are listed in `result.not_moved` with the
  error; `result.ok` is false then. Redrive them with `to=` once you know where they belong.
* A receive from the dead-letter queue that fails (after the SDK's retries) stops the redrive with
  a `RedriveError`, the receive error as its cause. What was moved stays moved, and the error's
  `result` says what the redrive did until then, messages left in both queues included: run it
  again.

Both are built on receive, send and delete, so they work the same on SQS, emulators and the
in-memory broker, and need `sqs:ReceiveMessage`, `sqs:ChangeMessageVisibility`, `sqs:SendMessage`,
`sqs:DeleteMessage` (redrive also `sqs:GetQueueAttributes` on the dead-letter queue and the
recorded sources, and `sqs:GetQueueUrl` for sources given as ARNs), besides what resolving the
queue takes (`sqs:GetQueueAttributes`, and `sqs:GetQueueUrl` for a queue given by name).

The same from a shell, for any queue URL (with the usual AWS credentials and region):

```bash
fanferro dlq stats --queue-url https://sqs.eu-north-1.amazonaws.com/123456789012/orders-dlq
fanferro dlq peek --queue-url ... --limit 20          # --json for every attribute and the full body
fanferro dlq redrive --queue-url ... --max-per-second 50 [--to-url ...] [--limit N] [--keep-attempts]
```

`fanferro dlq redrive` exits with 1 when messages were left behind.

SQS's own "Start DLQ redrive" (`StartMessageMoveTask`) also moves messages back, but it keeps
`fanferro.dead-letter` and `fanferro.attempt`, and whether it moves messages a consumer sent to the
dead-letter queue (rather than SQS's redrive policy) to their source has not been checked yet: the
`sqs.message_move_task` probe of `scripts/probe_backends.py` answers it on AWS.

## Robustness built in

* Every AWS call is retried by the AWS SDK (standard mode, jittered exponential backoff;
  `AwsRetry`) and has timeouts (`Timeouts`): a call whose response does not start within 10 s
  (a dead connection) fails and is retried, instead of waiting for as long as the connection
  stays open. Long polls get at least their wait time plus 15 s, large uploads more time per
  64 KiB.
* Batch entries the service reports as failed are retried individually
  (`publish_retry_attempts`); a batch call that fails as a whole is retried by the SDK only. With
  `Client(verify_md5=True)` (off by default: TLS protects messages in transit), MD5 digests of
  received messages and of messages sent to standard queues are verified.
* The receive loop backs off on errors (1 s → 30 s) and recovers by itself (`receive.failed`).
* Settlement (deletes, visibility changes) is batched and retried; failures emit
  `message.ack_failed` (the message will be redelivered - handlers must be idempotent).
* Publishing uses stable message ids, so retries are deduplicated on FIFO destinations and by
  idempotent consumers on standard ones.
