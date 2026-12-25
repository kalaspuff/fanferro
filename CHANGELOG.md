# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/) (0.x: minor versions may contain breaking changes).
Entries are generated from conventional commits with [git-cliff](https://git-cliff.org)
(`cliff.toml`) by the release workflow; edit the generated text if it needs polishing.

## [Unreleased]

## [0.16.0] - 2026-12-25

**Coming from 0.14 or before, on queues with messages that have no publisher's id** (sent by boto3, S3, EventBridge and other AWS services, not by fanferro, with two exceptions that the guide names): **stop the old consumers before the new ones start. If you cannot, upgrade them all to 0.15.0 first, beginning with whoever calls `redrive()`, and then to this version.** Consumers before 0.15 find no idempotency claim for the copies that this version sends back, and may run a message beside the worker that holds it, or once more. Whoever calls `redrive()` belongs to them. While 0.14 and 0.15.0 run side by side, neither finds the other's claim on a copy that 0.15.0 sent back: if the worker that has it crashes, outlives its visibility or cannot delete it, the other version may run it beside that worker, or once more. So a handler that must never run twice needs the stop. To go back to 0.14, follow [Rolling back to 0.14](https://github.com/kalaspuff/fanferro/blob/v0.16.0/docs/guides/deployment.md#rolling-back-to-014) (#694).

**Coming from 0.15,** the order matters only for messages with 98 attributes and no publisher's id: upgrade whoever calls `redrive()` first, and roll them back last.

**Consumers of standard queues with `idempotent()`, Lambda functions included, need `sqs:SendMessage` on their own queue now, also for messages without a publisher's id.** Such a message goes back to the queue as a copy while another worker holds its claim, as messages with a publisher's id did already. On a queue encrypted with a KMS key of your own they need `kms:GenerateDataKey` and `kms:Decrypt` on the key too. Without the permission such messages go back themselves, as in 0.15.0, and a `config.warning` says so. With `strategy="requeue"`, which needs it for every retry, there is no such way out: while the store is out, they come back after each visibility timeout and are given up within minutes at the defaults (#694).

[Upgrading fanferro](https://github.com/kalaspuff/fanferro/blob/v0.16.0/docs/guides/deployment.md#upgrading-fanferro) has all of this in more detail.

### Breaking changes

- **idempotency:** Every copy that a consumer sends back to its queue keeps the `message.id`, also where SNS wrapped the message and where it has 98 attributes. So on standard queues a message without a publisher's id goes back as a copy too, where 0.15.0 sent it back itself: while another worker holds its claim, and with `strategy="requeue"` while the store is out. Neither uses up the queue's `maxReceiveCount` any more. What changes for such messages with `idempotent()` (#694):
  - Each copy has a new `sqs_message_id` and starts at one receive. `message.requeued` tells of it instead of `message.retry_scheduled`.
  - While another worker holds the claim, they are tried every `retry_delay` (30 seconds by default). 0.15.0 doubled the pause with each receive: raise `retry_delay` if you set it to a second or so.
  - With `strategy="requeue"`, they are given up after about 27 minutes without the store at the defaults, as others are, where it was about an hour: a copy waits for 15 minutes at most. Raise `max_attempts` to survive a longer outage.
  - One that kills its worker does so more often before it is given up: 10 times at the defaults (`max_attempts` + 5), where it was 5, or 2 with a `DeadLetterQueue` of the defaults. **With `on_exhausted="retry"` or `max_attempts=None` not even SQS gives it up any more** while copies are sent: it runs again after each claim, until you remove it.
  - They still go back themselves on FIFO queues, with a `key=` that reads `message.sqs_message_id`, and in a Lambda function with `report_batch_item_failures=False`.
- **consumer:** A message whose copy would have more than 100 attributes, `fanferro.attempt` and `fanferro.sqs-id` included, goes back itself with its delay, and a `config.warning` says so once: its receives count towards `maxReceiveCount`. `strategy="requeue"` failed for a message with 100 attributes, and gave the copy of one with 99 and no publisher's id another `message.id` (#694).

### What handlers that take too long may notice

A handler can outlive the visibility of its message with `heartbeat=False`, past `Heartbeat(max_duration=...)`, or when its process freezes or cannot reach SQS. Another consumer may have the message by then. The event `lease.lapsed` names such messages, in 0.15.0 too (but not those that their handler extended again with `message.extend()`): look for it before you upgrade. Nothing changes in Lambda functions, where the consumer does not know when the visibility runs out.

- **`await message.retry()`, `requeue()` and `release()` raise `LeaseError` on standard queues** once the visibility has run out, where they returned before. No copy is sent, and the message comes back by itself, without the delay that was asked for. On FIFO queues all three raised an `AwsError` already; `requeue()` raises `LeaseError` there now, and no longer leaves a copy beside the message; the other two still raise `AwsError`. At the last attempt, `retry()` and `requeue()` still send the message to the dead-letter queue where `on_exhausted` says so. The handler has nothing to do about it, but what follows the call does not run, and a handler that lets the error out counts as failed: catch `fanferro.LeaseError` where that matters, on FIFO queues `fanferro.AwsError` too (#695).
- **On a standard queue, a message that was extended again after its visibility ran out, or whose last extension SQS did not answer** (as when it cannot be reached), can still be retried or released, but stays hidden for one visibility timeout at least. `requeue()` raises `LeaseError` for it (#695, #698).
- **After its consumer has stopped,** a handler that goes on and calls `message.requeue()` or `message.dead_letter()` gets a `ShutdownError` as before, but no copy is sent any more (#697).

### What your alerts and dashboards may show

- **`failed` in `consumer.stats()` may rise:** it counts `message.retry()` and `message.requeue()` at the last attempt, when `on_exhausted` applies instead. Their `message.failed` event is not new (#693).
- **`retry_failures`, `requeue_failures` and `release_failures` may rise** with the late calls above. On standard queues, a stop that comes after the visibility ran out has `message.release_failed` instead of `message.released`, and a handler that raises that late has `message.ack_failed` beside its `message.failed` (#695).
- **`retried` and `discarded` may fall a little,** as they leave out what a stop cut off and SQS then refused, and `retried` also the late calls above. `message.dropped` comes only once SQS has deleted the message (#693, #695).
- **`messaging.client.consumed.messages` may rise a little:** at a stop it takes in messages whose payload was still being fetched, and subscription confirmations of SNS (#693).
- **`redrive()` and `delete_messages()` can return `unreached=None` with `ok` false** where they said that nothing was left. `fanferro dlq redrive` and `fanferro dlq delete` exit with 1 then. It means that the network lost the answer to a receive shortly before the end, so SQS may still hide up to ten messages that the run did not see. Run it again after the visibility timeout. A refused connection counts as a lost answer, so there may be none (#689).
- **A FIFO consumer may be slower for longer after a failure:** when a message keeps coming back together with others of its group, the consumer receives one message at a time for as long as that message has been coming back, at least 15 minutes as before and at most an hour (#692).

### Bug fixes

- **consumer:** A message whose visibility ran out was handed on to a third consumer while the second was at work on it, when the first handler then failed, retried or released it, or its consumer stopped. On standard queues, in all versions since 0.1.0. The second delivery itself is SQS's, and stays: such handlers need heartbeats, a longer visibility timeout or a longer `max_duration` (#695, #698)
- **idempotency:** A message without a publisher's id that had been handled, but could not be deleted, ran again after it was sent back as a copy, where SNS delivers without raw message delivery or the message has 98 or 99 attributes. This was left open in 0.15.0 (#694)
- **idempotency:** A handler that failed after `lock_ttl` dropped the claim that another worker had taken by then, so that a further delivery could run beside it (#695)
- **consumer:** A handler that outlived the stop of its consumer, and then requeued or dead-lettered its message, left it in the queue twice, or in the dead-letter queue as well as in the queue. In 0.15.0 and earlier (#697)
- **consumer:** With `on_exhausted="leave"` on a FIFO queue and several processes, SQS moved messages to the dead-letter queue that no handler had seen. This is much rarer now, but from about 20 processes on one queue it can still happen now and then. `batch_size=1` avoids it, at one receive call for each message, and so does `on_exhausted="dead_letter"`; a higher `max_receive_count` makes it worse (#692)
- **redrive:** A run that lost the answer to a receive said that nothing was left, although up to ten messages were (#689)

### Performance

- Consuming, publishing and `idempotent()` cost what they did in 0.15.0. Only messages that SNS wrapped take about 3 µs more CPU each, 52 instead of 49

### Documentation

- The upgrade notes for 0.16 name what an application notices (#699)

### Tests

- The fleet model compares what each process reports with what its handlers did, and tests that failed now and then on a busy machine no longer do (#691, #696)

## [0.15.0] - 2026-12-25

**A handler that must never run twice needs care while 0.14 and 0.15 run side by side.** They have different idempotency keys for a copy that a consumer of 0.15 sent back to the queue, if its publisher gave the message no id (boto3 or an AWS service sent it): when the worker that has such a copy crashes or cannot delete it, the other version may run it again. This concerns `idempotent()` with its default key or a `key=` that reads `message.id`, and tables of your own keyed on `message.id`. A `key=` made from the body is not affected, nor are messages with a publisher's id, which fanferro gives by default. What to do (#680):

- Stop the old consumers before the new ones start.
- Before a rollback, stop the publishers, let the consumers of 0.15 empty the queue (nothing visible, in flight or delayed), and stop them before those of 0.14 start, which do not recognise the copies left in it. Nor do they recognise those in the dead-letter queue: redrive them with 0.15 before that, or check each one first. Where publishers cannot be stopped, the upgrade notes have a `key=` for 0.14.

Most of the release corrects what fanferro tells: events, counters, traces and health now agree with what became of each message, so alerts and dashboards may show other numbers although your application does the same. Options of a wrong type and headers that start with `fanferro.` are refused where they used to fail later, or not at all: run your tests against 0.15.0 before you deploy, as type checkers do not see what comes from settings or the environment. Upgrade in the usual order: whoever calls `redrive()` and consumers first, then outbox relays, then publishers. [Upgrading fanferro](https://github.com/kalaspuff/fanferro/blob/v0.15.0/docs/guides/deployment.md#upgrading-fanferro) has the same points.

### Breaking changes

- **config:** Options are checked when they are set, all of them: of clients, topics, queues, subscriptions, routes, consumers, Lambda handlers, outbox relays, `idempotent()`, the policy classes and the other classes of options. A wrong type raises `TypeError`, a value that is none of an option's choices `ConfigurationError` as before, and the error says what to write. `retry=3` used to break only when the consumer started, and `auto_ack="false"` counted as true. Some values that happened to work are refused too (#675, #685, #686):
  - text from the environment where a number or a boolean belongs, `5.0`, a `Decimal` or a numpy integer for an integer, and `1`, `0` or `None` for a boolean: convert them first.
  - `retry_on` or `dead_letter_on` as a single class, a union or a list, and lists for the options of `Propagation`: write tuples, such as `(ValueError,)`. A generator where a sequence belongs: make it a list or tuple.
  - `None` for an option that does not take it, such as `Client(source=None)` or `RetryPolicy(dead_letter_on=None)`: leave the option out.
  - numbers as the values of an `attributes` mapping, such as `{"DelaySeconds": 5}`: write them as text.
  - an `async def` for `RetryPolicy.classify`, `naming` or the `key` of `idempotent()`: it was never awaited.
  - a `Mock()` for a policy in tests: use a real policy, or give the mock a `spec=` beside the attributes that it has: `Mock(spec=RetryPolicy, max_attempts=5, ...)`.
- **consumer:** A `RetryPolicy.classify` that returns something else than a decision or `None`, such as `"dead-letter"`, is reported as `consumer.error`, and the default rules decide. It counted as a retry without a word. `RetryPolicy.decide()` called directly raises `ConfigurationError` for it (#675).
- **envelopes:** With the envelopes that send headers as message attributes, `Raw` (the default) among them, a header whose name starts with `fanferro.` raises `ValidationError` before anything is sent. `headers={"fanferro.attempt": 4}` had the message dead-lettered after its first failure. Rename the header, and pass `type=` instead of a header `fanferro.type` (#674).

### What your alerts and dashboards may show

These changes are only in what is told of your application, not in what it does:

- **More errors during deployments:** a handler that a stop cut off is an error in its span and in `messaging.process.duration` (`error.type` `asyncio.exceptions.CancelledError`). It counted as a success. Handlers that end within `drain_timeout` make no difference (#663).
- **More errors when publishing:** the span of a batch is an error when any of its messages failed (#653).
- **Fewer errors:** a message that `idempotent()` skips as a duplicate, or puts off as another worker has it, is no error any more. Count duplicates by the event `message.duplicate`, or outside of Lambda by `fanferro.consumer.duplicates` (#643).
- **Higher counts:** `retried` and `discarded` include messages that are settled after their handler returned (#659), and `messaging.client.consumed.messages` those that were prefetched when a consumer began to stop (#666).
- **More `message.released` events,** which are logged at debug by default: every message that goes back unhandled has one (#654).
- **One `message.ack_failed` for each failed delete.** There were two on FIFO queues, with `delete_offloaded_payloads=True` and for a settlement that was not awaited. The one that is left has `queue` and `sqs_message_id`, but not `consumer` or `message_id` (#656).
- **A new warning, `message.release_failed`,** for a message that could not be handed back and stays away until its visibility timeout runs out. It is the only event for that: an alert on `message.ack_failed` or `consumer.error` no longer sees it (#681).
- **Other names and values:** a second consumer of one queue is `orders#2` in `client.metrics().consumers`, where it hid the first (#649). `message.requeued` and `message.retry_scheduled` give the delay in the whole seconds that SQS was asked for, 0 for a requeue on a FIFO queue (#660). `message.failed` has no `action`, `exhausted`, `error` or `error_type` when the handler had settled the message before it raised `Retry`, `Requeue` or `Reject` (#661). While a topic and a queue of one name are both in trouble, a relay's health calls them `orders (topic)` and `orders (queue)`, and the events of its destinations and of records given up have a field `kind` (#665).

### What may have hurt you on 0.14.0

Messages that were handled twice:

- **Messages without a publisher's id beside their first run:** on a standard queue with `idempotent()` and a key that reads SQS's id, as the default one does, when another worker held the claim, after a lapsed lease or a crash, the message went back as a copy with a new id, found no claim, and ran beside the first handler. Now the message itself goes back, later with each receive, also when the store cannot be reached and `strategy="requeue"` would send a copy. That counts towards `maxReceiveCount`, so with a `DeadLetterQueue` of the defaults such a message may be dead-lettered sooner (#640).
- **Copies of such messages after an outage:** a message that had been handled, but could not be deleted, ran again when it was sent back as a copy, for example while S3 did not answer. A copy now keeps the first id, in the new attribute `fanferro.sqs-id`, and with it the `message.id`. **Two kinds are not covered yet:** notifications that SNS delivers without raw message delivery, and messages with 98 attributes or more (#680, #670).
- **A store that raises `CancelledError` itself,** as database drivers do when a pool closes: a handled message ran again, and an outbox relay published records twice if the store went on doing so until their claims ran out (#632).

Order and shutdowns:

- **FIFO batches out of order:** when a message of a group could not be encoded, or a middleware refused it, `send_batch()` and `publish_batch()` sent the later ones of its group all the same. These now fail with its error, so more entries of a batch can fail (#644, #667).
- **Shutdowns longer than the guides said:** an outbox relay whose database was locked waited for it once for each record of a failed batch, about 25 minutes at the defaults. Now, once failing calls of the store have taken half a second in a round, the other failed records are released together, through `release()` rather than `mark_failed()` if the store has it, so that their rows get no attempt and no error (#641). And a consumer with `auto_ack=False` and `idempotent()` waited 20 seconds instead of 14 when neither SQS nor the store answered (#635).
- **Left in the outbox until the next start:** what the last handlers stored, when the relay's read failed just as the application stopped (#633).
- **Claims left behind in Lambda:** when a handler that was cut off ended its clean-up in the last milliseconds, its message was put off for `lock_ttl`, 15 minutes by default. Such an invocation may now take up to 0.25 seconds longer: leave `timeout_margin` at its default of 1 second, or above (#636). With `auto_ack=False`, a store call that ignored its cancellation held up the next invocation (#669).

What sent you looking in the wrong place:

- **A dead-letter queue that looked done:** `redrive()` and `delete_messages()` on a FIFO queue reported `ok` when messages waited behind others that somebody else held. They now wait up to a minute or two for SQS's counts, and report such messages in `unreached`, or `None` for not known: then `ok` is false, and `fanferro dlq redrive` exits with 1. Messages in flight with none behind them are still not reported (#655).
- **Permissions that were not missing:** expired credentials were reported as a missing permission (#676), and a denied delete after a dead-letter copy as a missing `sqs:SendMessage` (#642).
- **Old reasons in `health()`:** a consumer that failed to start gave the receive errors of the run before (#657), and a relay a permission that it had been given since (#662).

### IAM policies copied from the docs

fanferro asks for no other permissions than before, but the guides lacked some. If you wrote a role by them, compare it with [the table](https://github.com/kalaspuff/fanferro/blob/v0.15.0/docs/guides/provisioning.md#iam-permissions), which a test now compares with the calls that fanferro makes (#646, #679):

- queues and topics encrypted with a KMS key of your own: `kms:GenerateDataKey` and `kms:Decrypt` to send, `kms:Decrypt` to receive;
- publishers that offload payloads with `reference="url"` or `"both"`: `s3:GetObject` and `s3:ListBucket`;
- Lambda functions: `sqs:GetQueueUrl` and `sqs:GetQueueAttributes` on a declared dead-letter queue, `s3:DeleteObject` with `delete_offloaded_payloads=True` and `sns:ConfirmSubscription` with `auto_confirm_subscriptions=True`;
- tools that call `delete_messages()`: `sqs:GetQueueAttributes`, also where the queue is not looked up.

### Features

- **health:** `consumer.health()` and `client.health()` tell since when a dead-letter queue takes no messages, and why: `dead_letter_failures`, `dead_letter_failing_since` and `last_dead_letter_error`. `ready()` and `not_ready()` leave it out (#638)
- **outbox:** `OutboxStore.mark_abandoned()` may return `False` when another relay has the record, which is then not reported as given up. A store that returns nothing works as before (#677)

### Bug fixes

- **client:** `client.run()` raises what the stop of a consumer raised (#634)
- **outbox:** `OutboxRelay(batch_size=0)` or less raises `ConfigurationError` (#650)
- **codecs:** A body nested too deeply for msgspec is a `DecodeError` (#645)
- **consumer:** `messages_released` counts a release during that of a stop once (#684)
- **events:** A delete that fails for a handler that outlived its consumer's stop is reported when the handler ends, also after the client has closed (#672)

### Performance

- Consuming and publishing cost what they did in 0.14.0. The check of the options takes a few microseconds for each that is made: `client.queue("orders")` for a queue that is declared already takes about 5 µs, where it took 1 (#687)

### Documentation

- The guides, the reference and the docstrings were run or read against the code, and corrected (#646, #647, #648, #651, #652, #668)
- An inbox table with the keys of the old recipe, `message.id` alone, can stay as it is if one queue uses it. [The patterns guide](https://github.com/kalaspuff/fanferro/blob/v0.15.0/docs/guides/patterns.md#idempotent-consumer-inbox) says how to add the queue to the key (#682)
- The [performance page](https://github.com/kalaspuff/fanferro/blob/v0.15.0/docs/performance.md) has the numbers of 0.14.0 (#673)

### Tests

- The soaks compare events, stats and counters with each other (#664), and more of the consumer and the engine is pinned by tests (#639, #678, #683, #688)

### Build

- Main has one CI run at work and one that waits, the newest (#658)

## [0.14.0] - 2026-12-25

**A message is now given up only once a handler has had it, unless it is far past `max_attempts`. So a handler can run again after a crash, a kill or a stop that outlasts its drain, even with `max_attempts=1`.** A handler that must not run twice, one that charges a card for example, needs a record of its own from before the call: [the "At most once" recipe](https://github.com/kalaspuff/fanferro/blob/v0.14.0/docs/guides/failure-handling.md#at-most-once). Consumers of 0.13.0 leave no such record. So for as long as the queue keeps messages after the last of them stopped (4 days by default), also reject a message with `message.attempt > 1` whose record is new, once that is written: what they held comes back. And don't redrive dead letters from their time unchecked: those arrive as attempt 1, without a record (#587).

Type checkers show none of the changes below: all of them are behaviour. Read them, or [Upgrading fanferro](https://github.com/kalaspuff/fanferro/blob/v0.14.0/docs/guides/deployment.md#upgrading-fanferro), before you deploy. No message format changed, and outbox rows only gained an optional field, but upgrade consumers first, all of a queue's at once if you can, then outbox relays, then publishers: a relay of 0.13.0 may refuse a row of 0.14.0 that is close to the size limit.

The rest of the release is about messages that were given up, dropped or repeated without a handler's say: in fleets of several processes, around stops and deployments, and at the end of a Lambda invocation.

### Breaking changes

- **consumer:** A message past `max_attempts` runs again each time the consumer did not see its last attempt end: after a crash, a kill, a stop whose drain ended before the handler did, or when another process had it. Before, it was dead-lettered, or deleted with `on_exhausted="discard"`, often without any handler having seen it (#587). What to do:
  - A handler that must not run twice needs the record described above. `max_attempts=1` never meant "at most once", and now a deployment can show it.
  - A message that crashes its workers does so up to `max_attempts` + 5 times on a standard queue and 20 times on a FIFO queue, or twice `max_attempts` if that is more, unless SQS moves it before at `maxReceiveCount`. With a `DeadLetterQueue` of the defaults on a standard queue that is 5 times, as before with the default `max_attempts=5`, but also with `max_attempts=1`, where it was once. If that is too often, lower `max_receive_count` where there is a redrive policy (on a FIFO queue not below twice `max_attempts`, for the messages behind one that fails; those received together with one that crashes can be dead-lettered unseen at any value: check for them and redrive them), and `max_attempts` on a standard queue without one or with an idempotency store. With an idempotency store it is `max_attempts` + 5 times on a standard queue whatever `max_receive_count` says, if the consumer may send to its queue (fewer otherwise), and about 9 on a FIFO queue.
  - SQS now moves some messages that the consumer used to give up, once they reach `maxReceiveCount`. They arrive in the dead-letter queue without a reason and without a `message.dead_lettered` event: alarm on the length of that queue too.
  - If your consumers of 0.13.0 have `on_exhausted="discard"`, deploy them with `"dead_letter"` before you upgrade: what they give up unseen while both versions run can then be redriven (not unchecked for a handler that must not run twice).
- **consumer:** `await message.requeue()` on the last attempt applies `on_exhausted` at once, as `raise Requeue` and `message.retry()` do (with `"retry"` it still sends copies). It sent one more copy, which was given up when it arrived (#587).
- **idempotency:** With `auto_ack=False` and `idempotent()`, a message that its handler leaves unsettled runs again when it comes back. It was taken for processed, and its next delivery deleted. Its key now stays claimed until the message is settled or comes back. If you relied on the old behaviour to finish such a message, call `await message.ack()` (#621).
- **idempotency:** A message that `message.retry()` or `message.dead_letter()` was to hand back, and that a policy dropped instead, is not marked as processed: sent again, it runs (#587).
- **consumer:** On a FIFO queue, a consumer that receives a message for the third time or more, together with others of its group, takes one message at a time until none has come for the third time or more for 15 minutes. The messages behind a failing one lose two or three receives to it in each process, no longer one for each retry; in Lambda functions they still do. Meanwhile there are up to ten times the receive requests, and quick handlers get some 200 messages a second at the defaults: raise `max_pollers` or `concurrency` if that is too few. With `on_exhausted="leave"` or `"retry"`, messages of one group that fail for good now hold it up one after another, with `"leave"` for some 80 minutes each at the defaults (#590).
- **outbox:** A consumer's handler that runs an outbox relay (`relay.run()`, `client.run(relay)`) gets a `RuntimeError` that says where to run it. It used to work until the shutdown, which then waited for the whole drain (#577).
- **outbox:** A relay that is to stop, or is cancelled, gives a call of its store 30 seconds, or 5 more than twice the store's `timeout` if that is longer, then cancels it and gives all further calls 5 seconds together. What it could not mark is published again when the claim runs out. If the round's `round_timeout` ran out in the call, it is made twice, and the stop can take over a minute. Give a store of your own whose calls take longer a `timeout` attribute (#602, #610).
- **testing:** `run_until_idle()` raises what made its consumer fail, and `fanferro.testing.dispatch()` runs the handler for a message up to five attempts past `max_attempts` (on FIFO queues up to attempt 20, or twice `max_attempts`): a test that expects it to be given up at once fails now (#577, #587).
- **consumer:** `pause()` holds until `resume()`, also when it is called before the start, during it or between two starts. A consumer that was paused and stopped starts paused (#577).
- **lambda:** One event may reach a batch route in several batches: a batch waits for records whose payload is still being fetched for `Batch.max_wait` at most, and no longer than for half of the invocation's time. A payload that is not there when the time is up sends its record back for 10 seconds to 45 minutes, which counts as an attempt until S3 is known to be silent. It used to hold all records of the event, for up to a minute (#581).
- **lambda:** A handler that ignores its cancellation at the deadline, or shields itself from it, holds the invocation for about half a second at most, where it held it until it ended. It goes on, frozen in between, while the next one runs (#607).
- **idempotency:** `handler_timeout` no longer covers the time in which the store marks or releases a key. The limit of 10 seconds for each call of the store does (#582).
- **redrive:** `redrive()` leaves a message in the dead-letter queue, listed in `result.not_moved`, when its visibility ran out before its turn. Run it again for those. A filter with so low a `max_per_second` that ten messages take longer than `visibility_timeout`, in a role without `sqs:ChangeMessageVisibility`, now meets this in every run (#588).

### What may have hurt you on 0.13.0

Messages that were lost, or given up without a handler:

- **Given up unseen:** SQS counts a receive for every message of a FIFO group behind a failing one, and for those that a process had prefetched when it stopped. Another process took these for attempts. In a model of a fleet at the default settings, a handler outage of five minutes dead-lettered 268 of 2,400 FIFO messages that no handler had seen (#587, #590).
- **Dropped with an INFO line only:** with `delete_offloaded_payloads=True`, a message whose payload object is gone, by a lifecycle rule for instance, is taken for a second copy and deleted. That stays so, but the new event `payload.missing`, a WARNING, names the object. Alert on it (#622).
- **Deleted with `on_exhausted="discard"` when the dead-letter queue refused a message:** a rejected or undecodable message whose forward was denied, mostly for a missing `sqs:SendMessage`, came back until its attempts ran out and was then deleted. With `"dead_letter"` it lost its reason. It is now forwarded again with its own reason and error by the process that rejected it. Alert on `message.dead_letter_failed` (#623).
- **Left in the outbox:** what the last handlers stored stayed there until the next start when the application had stopped the consumers itself before the client, or when `client.close()` was cancelled, by `asyncio.wait_for()` for example (#604, #618).
- **Too large for a copy:** a message larger than the queue's own `MaximumMessageSize`, which SNS delivers all the same, could not go back as a copy (`strategy="requeue"`, `message.requeue()`, a claimed idempotency key). The backoff was ignored, and one that waited for another worker's claim could be given up unseen. The message itself goes back now, with the delay; that counts towards `maxReceiveCount`, which a copy does not, and a `config.warning` says to raise the queue's limit (#606).

Messages that were handled or moved twice:

- **A store that hung after the handler:** an idempotency store that stopped answering while the handler ran made `handler_timeout`, or the deadline in Lambda, end a handler that was done, and the handler ran again, five times in a test (#582).
- **A stop while a key was marked:** a message whose task was cancelled just then came back after `lock_ttl`, 15 minutes by default, and ran again (#589).
- **Batch routes:** a message whose task was cancelled while its batch was collected, waited for a slot or had just ended could be handled and handed back both (#600).
- **Two redrives of one dead-letter queue** could move a message twice, if one held it for more than 60 seconds and could not extend that (#588).

Stops, starts and shutdowns:

- `stop()`, `request_stop()` and `client.close()` had no effect on a `run()` whose task had not begun, nor `relay.stop()` on a relay that `client.run()` was about to start: each then ran on. A stop that was cancelled itself left messages hidden for their visibility timeout (#577, #599).
- `consumer.stop()` could wait for ever with small receives (`batch_size=1`) and an event loop that was blocked at that moment (#598).
- A relay did not stop while its database hung, nor did a cancelled one, so `asyncio.run()` never returned (#602, #610).
- `run_until_idle()` and `fanferro.testing.drain()` could return while a message had just been received, which a test then missed (#603).

AWS Lambda:

- One payload in an S3 that did not answer used up the invocation: 50 seconds and no record handled, with 10 seconds left. Each record is now handled as soon as its own payload is there (#581).
- An invocation that was cut off waited without limit for a handler that ignored its cancellation, and could affect the later ones of the same environment: batches waited for their whole `max_wait`, a batch that had been reported as failed could still run, and on FIFO queues every later record could be reported as failed (#584, #607).

### Features

- **client:** `client.remove()` takes a consumer or an outbox relay that was stopped for good and is not to run again, so that it no longer keeps the client from being ready (#586, #608)
- **client:** A `config.warning` names an outbox relay that nobody runs while `client.run()` was given targets of its own, and a relay that is run twice (#624)
- **consumer:** The event `payload.missing` for a message that is dropped because its payload object no longer exists (#622)
- **idempotency:** A `config.warning` when a process has skipped five messages with different ids for one key of your own (`idempotent(key=...)`), as such a key deletes all but the first (#625)
- **events:** `lease.lapsed` has the visibility timeout and says when heartbeats are off, and `message.dead_letter_failed` names the permission that is missing (#626)

### Bug fixes

- **telemetry:** A message close to the size limit no longer fails with `MessageTooLargeError` because of its trace context, which is left out instead, with a `config.warning` once per destination. An `OutgoingMessage` that is sent again carries the trace of the span it is sent in (#579, #596)
- **redrive:** A source whose lookup failed for a moment is asked again: one `ServiceUnavailable` left all of its messages in the dead-letter queue for that run (#583)
- **credentials:** An answer of the EC2 metadata service that the AWS SDK cannot read, such as a proxy's page, is reported by `credentials.load_failed` instead of showing first as `ExpiredToken` (#619)
- **consumer:** A message whose task was cancelled no longer keeps the rest of its FIFO group hidden, and a handler that outlived a stop no longer upsets the counters of the next start (#577, #584)
- **consumer:** `run_until_idle(pending=True)` ends when the consumer is stopped, and the `TimeoutError` of `run_until_idle()` says what the messages of a FIFO group wait for (#577, #620)
- **lambda:** With `asyncio.eager_task_factory`, a batch route gets the records of an event together (#609)
- **lambda:** Records that got no handler slot in an invocation that was cut off go back at once (#617)
- **cli:** The guides that `fanferro guide` prints link to pages outside the wheel by their URL (#627)

### Performance

- `idempotent()` costs about 3 µs more CPU per message than in 0.13.0, some 10 % in the worst case: a store in memory, no network and a handler that does nothing. It buys marks that a hanging store or a stop no longer loses (#582, #587, #589). Publishing, consuming and batch routes cost the same as before, within 5 %

### Documentation

- [What each call does](https://github.com/kalaspuff/fanferro/blob/v0.14.0/docs/reference/life-cycle.md) to a consumer, a relay and a client in each state (#577)
- The guides say how to make a call at most once, how long a shutdown takes at worst, what to alert on, how to route messages without a type, and how to test a worker that is killed (#612, #631)
- The [performance page](https://github.com/kalaspuff/fanferro/blob/v0.14.0/docs/performance.md) has the numbers of 0.13.0 (#594)

### Build

- The GitHub release is public only once PyPI has its files, and a release's pull request waits for its builds (#605)

### Tests

- A model of several processes on one queue, on a clock that never waits, and a state machine of starts and stops found many of these faults (#577, #587). Tests that depended on the speed of the machine no longer do (#580, #585, #614, #616), and pull requests run half of the pytest jobs (#597)

## [0.13.0] - 2026-12-24

This release is about what happens when AWS, the network or something your handlers need is away: messages wait instead of ending in the dead-letter queue, calls that failed are not reported as sent, and consumers, relays and shutdowns recover in seconds. Outbox relays now run like consumers. No wire format changed. Upgrade consumers first, then outbox relays, then publishers, and roll back in the reverse order; [the deployment guide](https://github.com/kalaspuff/fanferro/blob/v0.13.0/docs/guides/deployment.md#upgrading-fanferro) says what each step is for (#562).

### Breaking changes

- **client:** `client.run()` without arguments also runs the outbox relays that were created with the client. If you run a relay in a task of its own, remove that task: whichever starts second, `client.run()` or `relay.run()`, raises a `RuntimeError` that says so. A relay whose `run_once()` you call yourself is left out only if you called it before `client.run()`: otherwise `client.run()` runs the relay and `run_once()` raises a `RuntimeError`, so pass your consumers to `client.run()` if the first call comes later. Relays with different stores in one client need a `name=` each. A stop now waits for the relay's last round: give the process 120 seconds until it is killed where a relay runs, and 60 with consumers alone (`terminationGracePeriodSeconds`, `stopTimeout`), and more if your `ShutdownPolicy` or `round_timeout` is longer than the default; the 45 of the guide's samples were too few for an outage (#511, #571).
- **health:** `client.health()` and the probes of `fanferro.health` include the client's outbox relays, except those whose `run_once()` you call yourself. A client whose relay was created but does not run, or cannot publish or reach its store, is not ready, and one whose relay is stuck in a round is not live. A web application that should go on taking orders meanwhile answers its probe from `client.health().connected`, or runs the relay in a process of its own (#509).
- **outbox:** `topic.prepare()` and `queue.prepare()` raise what `publish()` and `send()` of the same client would raise before they call AWS, such as `MessageTooLargeError` and `ValidationError`, where they stored a message that could never be sent. If only your relay has `large_payloads=`, give the application's client the same setting. `prepare()` uploads nothing by that, but what this client publishes itself over the threshold then goes to S3, which takes `s3:PutObject`. Rows that are stored already are relayed as before (#521).
- **outbox:** `prepare()` raises `ShutdownError` in a forked child on a client that had connected before `fork()`, as `publish()` does. Create the client in the child (#521).
- **outbox:** `prepare()` raises `TypeError` for a field that is not text, such as `group_id=7`, and `PreparedMessage.from_json()` refuses a stored message with lone surrogates (#492).
- **outbox:** A relay's round claims and publishes for at most 30 seconds. A record that needs longer by itself, such as a large payload over a slow link, is not published until you raise `OutboxRelay(round_timeout=...)`, which has to stay below the lease of the store; the log names the record (#508).
- **consumer:** A message whose payload cannot be fetched from S3 for now (no answer, an error of S3, denied access, a disabled KMS key), or whose SNS certificate cannot, goes back to its queue for 10 seconds, 80 seconds, 11 minutes and 45 minutes. With the default five attempts and a `maxReceiveCount` of at least five, it reaches the dead-letter queue after about an hour, and by `on_exhausted`; lower values end it sooner. Before, a payload had it dead-lettered at once or within seconds, by `on_decode_error`, and a certificate after some minutes, by SQS. Alert on the new event `payload.unavailable`, and on `sns.certificate_unavailable`, rather than on `message.decode_failed` or the depth of the dead-letter queue, and give consumers `s3:ListBucket` on the bucket: without it, S3 answers `AccessDenied` for an object that does not exist too, and its message is tried for an hour. While a bucket stays silent, messages that were not tried go back to a standard queue as copies, which takes `sqs:SendMessage` on that queue: grant it. Without it, and on FIFO queues, each return counts as a receive. `sns.certificate_unavailable` has no `retry_in` any more (#548, #568).
- **consumer:** The same delays, rather than the backoff of your `RetryPolicy`, and `on_exhausted` apply to messages whose idempotency store cannot claim them, and to those whose codec cannot reach what it asks, such as a schema registry. The event is `message.failed` here. With `strategy="requeue"` on a standard queue this lasts about 27 minutes. A codec of your own whose error is, or comes from, a `ConnectionError` or `TimeoutError`, or has `retryable = True`, is tried again instead of dead-lettered at once. A call of the idempotency store fails after 10 seconds (#552).
- **consumer:** With `on_exhausted="discard"`, a message that no handler has seen is dead-lettered, not deleted, in both cases above (#548, #552).
- **health:** Only certificates from the SNS endpoint of the queue's own region count for `ready()`. Those of topics in other regions have figures of their own in `consumer.health()` (`foreign_certificate_failures` and two more): alert on `sns.certificate_unavailable` if you subscribe to topics of another region (#558).
- **events:** `receive.failed`, `lease.extension_failed` and a relay's `publish.failed` are emitted at most once a minute for the same error, not for each failure. Count failures by the metrics. `consecutive_failures` of `receive.failed` counts those of the whole consumer (#524, #538).
- **client:** An `endpoint_url` that is no `http://` or `https://` URL, such as `localhost:4566`, raises `ConfigurationError` when the client is created (#547).
- **client:** Each try of an AWS call ends 50 seconds after its `Timeouts(read=...)`, so after 60 by default, with more time for large uploads; `Timeouts(attempt=...)` sets another limit. The download of a payload has five minutes and the time for its size, which cannot be set (#549).
- **payloads:** An S3-compatible store has to answer uploads and downloads with an `ETag`, as S3 does: fanferro takes an answer without one for that of something else on the way (#523).
- **client:** A client keeps the AWS identity it started with: the profile, and the kind of source its first credentials came from. Restart the application to change it (#519).
- **testing:** `fanferro.testing.check_outbox_store()` also fails a store that stops claiming a record after up to 25 failed attempts, and one whose `release()` ends the claims of other relays (#494).
- **testing:** The memory broker refuses more of what AWS refuses, so tests of a setup that would fail in production can fail now (#489, #497, #559):
  - `aws:PrincipalArn` is read as IAM reads it: an account's root ARN is the root user alone, a role's session has the ARN of the role, and `StringEquals` takes no wildcards. Name the role, or put the account in `Principal`.
  - Topic policies with `*`, `sns:*` or actions that are not SNS's for topics, and malformed or foreign `RedriveAllowPolicy` documents, are refused with AWS's errors.
  - A dead-letter queue whose `RedriveAllowPolicy` no longer allows its source gets no more messages of it from SQS.

### What may have hurt you on 0.12.0

Messages that were lost, or left in a dead-letter queue or outbox:

- **Sent, but not stored:** a proxy, load balancer or captive portal that answered in AWS's place with an empty `200 OK` was taken for AWS. `send()` reported a message as sent that nobody had stored, an offloaded message pointed at a payload that was never uploaded, and a consumer deleted a message whose dead-letter copy did not exist. Such answers are now errors that are retried (#523). In the same way, a proxy's `404`, `403` or `400` page no longer counts as a missing queue, a denied call or an invalid message (#535).
- **Dead-lettered during an outage:** see the breaking changes on payloads, certificates, idempotency stores and schema registries. S3 that gave no answer at all also held up every message that needed nothing of it (#548, #552).
- **Topics that never reached their queue:** three kinds of statements in a queue's own policy were taken for ones that allow the topic, though they don't, so SNS dropped its messages without an error. Queues get the missing statement the next time `Provisioning.ensure()` or `create_missing()` provisions them; otherwise, check their policies and add it. 0.10.1 and 0.11.0 have this too (#488).
- **Given up by the outbox for another's fault:** a relay counted errors that had nothing to do with a record, such as a topic in another region than the client's, a client that had connected before `fork()` or has no region, or an upload that S3 or STS refused with a code like `InvalidToken` or `PermanentRedirect`, and gave up the whole backlog after `max_attempts`. Such records now wait. Once your relays run 0.13.0, look for rows with `abandoned = 1` (`abandoned_at` in the guide's PostgreSQL store) whose error is one of these, or that of another message of their batch (next item), and set them back; a row of a FIFO group then goes out after later ones of its group (#567).
- **Failed in company:** a message that SNS refuses failed the up to nine others of its batch, also in outbox relays (#496).
- **Crafted messages:** a message with a crafted payload pointer made a consumer panic, which took the other messages of its receive to the dead-letter queue after a few tries (#545, #546). One with a time past the year 9999 made `message.time` raise an error that `except Exception` does not catch (#543), one with a huge `fanferro.attempt` was never dead-lettered by fanferro (#539), and a body of a few hundred kilobytes could fill the log or block the event loop with its errors (#540).
- **Dead letters without a reason:** a copy for the dead-letter queue that was refused in passing, or whose error text held characters SQS refuses, arrived without its reason and source, so `redrive()` left it there. While the dead-letter queue was out, a message that failed for good ran its handler again; the consumer now keeps such messages for about two minutes and tries the copy again. It keeps a limited number (on a FIFO queue one for every 20 in flight); beyond that, in AWS Lambda, with `heartbeat=False` and where a handler calls `message.dead_letter()` itself, handlers still run again (#531, #536).
- **Crashed workers on FIFO queues:** with the idempotency middleware, a message whose worker crashed in the handler could reach the dead-letter queue, or be dropped with `on_exhausted="discard"`, without a second try. Its postponements now double with each receive, up to 15 minutes, and the one before the last attempt lasts as long as the claim (`lock_ttl`, 15 minutes by default), so that the handler runs again; the message's group waits behind it. A worker that crashes with the last attempt, or the one before it, still uses the message up where several processes read the queue: with `max_attempts` of 1 or 2 that is every crash (#552, #578).
- **Payload URLs:** with `LargePayloads(reference="url")` or `"both"`, a publisher whose clock was wrong wrote URLs that did not work (#542).

Messages that were handled or published twice, or out of order:

- **Outbox with several relays:** a relay whose claim had run out could end the claim of the relay that took over, or bring back a record that was given up, so that records of a FIFO group went out twice or out of order. **The PostgreSQL store of the guide still does the former**; the guide says to give the lease room (#494).
- **Retries and releases:** a change of visibility that SQS may have applied, or refused only after another consumer could hold the message, was sent again and could make the message visible while it was being handled (#526, #554).
- **Peeks:** a `peek()` that took longer than its `visibility_timeout` made messages visible that a consumer had received meanwhile, so they were handled twice (#569).
- **Outbox records marked late:** a relay that was cancelled while it marked a round did not wait for that, so the records were published again after the lease (#492).

Calls, consumers and shutdowns that hung or gave up:

- **Credentials:** when the source of temporary credentials was slow or down as they were due, receives, deletes and lease extensions stalled for up to 22 seconds and failed, although the ones in hand were valid. They are now renewed about 15 minutes ahead, in the background (#519).
- **Broken connections:** when many connections broke at once, most calls in flight failed without a retry, as all clients of a process shared a quota of about 35. Each client now has one of its own, for about 350 (#527). Idle connections that had died no longer fail a call after 50 seconds, one after the other (#528), and an answer that trickles in no longer holds up a call without end (#549). An STS that does not answer holds up the messages with large payloads once, not one after the other; `Client(account_id=...)` spares the call (#570).
- **Outages of SQS:** a consumer noticed one only after three minutes, by when liveness probes had restarted it, and log lines came by the hundred a minute. It now reports a failed receive after one long poll, stays live, and handles messages again within seconds of the end (#524, #528).
- **Shutdown:** stopping a consumer while SQS did not answer took minutes (202 seconds in a test). It now takes about 10 seconds after the drain, 14 at most (#525).
- **Outbox rounds:** a store or a destination that did not answer held up a relay for as long as it took, past its lease, and the records of every other destination with it (#508).
- **Wrong clocks:** after the clock of a host jumped, calls failed as if access was denied, and retried messages stayed hidden until their visibility timeout ended (#526).

### Features

- **Free-threaded Python:** fanferro supports free-threaded CPython from 3.14 on and leaves the GIL off. There are wheels for 3.14t and 3.15t on every platform (#445, #471)
- **outbox:** `client.run()` runs relays beside the consumers, or alone, with signal handling and a shutdown in order: consumers drain, then the relays publish what the last handlers stored. `OutboxRelay(max_store_failures=...)` ends a relay whose database stays away (#511)
- **outbox:** `OutboxRelay.health()`, `client.relays`, and relays in the health probes, with `oldest_pending_at` to alert on (#509)
- **outbox:** The events `outbox.destination_refused`, `outbox.destination_recovered`, `outbox.store_failed` and `outbox.record_abandoned`, which replace the relay's own log lines, and four OpenTelemetry instruments for each relay (#512)
- **outbox:** A destination in trouble no longer holds up the others: the relay looks past its records and tries it with one at a time (#508)
- **provisioning:** A queue takes about 100 SNS topics instead of 20: one statement of its policy lists them. Existing statements are merged with the next write. A tool of yours that reads the policy finds a list in `aws:SourceArn` (#507)
- **consumer:** `consumer.health()` has the failures to fetch payloads (`payload_failures`, `payload_failing_since`, `last_payload_error`) (#548)
- **consumer:** A `config.warning` at the start when the dead-letter queue no longer allows the queue, since SQS then stops moving messages there without a word (#563)
- **credentials:** The events `credentials.load_failed`, with the seconds left to act, and `credentials.recovered` (#519)
- **testing:** `MemoryBroker.lag_message_counts()` answers with message counts of a while ago, as SQS does (#495)

### Bug fixes

- **client:** `stop()` and `close()` reach every `client.run()`, also a second one and one whose task has not begun yet: `await asyncio.sleep(0)` after `create_task(client.run())` is no longer needed (#520)
- **client:** `repr(client)`, `queue.url` and the errors of the AWS SDK no longer show the password or the query of an `endpoint_url` (#547)
- **client:** A consumer that stopped and was replaced by a new one no longer keeps its client from being ready, and is not started again by `client.run()` (#565)
- **consumer:** One crafted SNS notification no longer makes a consumer unready (#558)
- **outbox:** What waited during an outage goes out within seconds of its end, also behind a large backlog (#530, #534)
- **outbox:** `SqliteOutbox` leaves no rows claimed when a program ends (#493), and a relay notices that a destination has recovered behind records that are refused for themselves (#492)
- **aws:** Payload URLs and SNS certificates are fetched again after a fault, for 15 seconds without data rather than 5 minutes (#529)
- **aws:** `peek()`, `redrive()` and `delete_messages()` fail within about half a minute when SQS gives no answer, not 80 seconds (#549)
- **redrive:** `result.unreached` no longer counts messages that the run itself holds on a FIFO queue, and is `None` where SQS's counts are out of date. Such a run may take up to 10 seconds longer (#495)
- **publish:** `Number` attributes with more than 128 decimal places are accepted, as by AWS, down to 10^-128 (#498)
- **provisioning:** The order of a list in a policy is no drift, so a policy built from a set is not written again at each start (#560)
- **provisioning:** A queue whose dead-letter queue does not allow it gets an error that names the ARN to add (#499)
- **lambda:** A queue declared with a URL and another name takes the records of the queue that the URL names, and provisioning uses its ARN (#503)
- **codecs:** Unions behind generic aliases (`Maybe[B | A]`) are read in their own order (#491)
- **testing:** `check_outbox_store()` names the error that broke a rule as the cause (#504)
- **fork:** A fork waits, for up to 2 seconds, until the memory broker draws no random bytes, which could hang the child (#490)

### Performance

- **payloads:** A payload read from S3 is hashed once, not twice: about a quarter less CPU for 1 MB (#515)
- **codecs:** Decoding into a class skips the search for a type alias that 0.12.0 added (#516)

### Documentation

- The [performance page](https://github.com/kalaspuff/fanferro/blob/v0.13.0/docs/performance.md) has the numbers of 0.12.0, and what they mean for a choice (#517)
- The [patterns guide](https://github.com/kalaspuff/fanferro/blob/v0.13.0/docs/guides/patterns.md#transactional-outbox) has a relay process without supervision code, and outbox stores for PostgreSQL and SQLite (#513)
- SQS's own redrive ("Start DLQ redrive") moves messages that fanferro dead-lettered only when it is given a destination (#500)
- The deployment guide has the order in which to upgrade (#562) and longer grace periods (#571), and SECURITY.md says what a message can cost a consumer, and that its id is its sender's to choose (#550)

### Build

- Wheels and the sdist carry the licence texts of the Rust crates they link, in `THIRD-PARTY-LICENSES` (#566)
- The sdist is uploaded before a wheel is built from it (#551)

### Tests

- The network between fanferro and AWS breaks at random in a test of everything at once, and mutation testing found what no test pinned in the outbox relay and the AWS client (#533, #555)
- Tests that depended on the speed of the machine no longer do (#502, #506, #553, #556, #575), and the probes have more questions for real AWS (#501, #564)

## [0.12.0] - 2026-12-23

This release fixes faults of 0.11.0 that lose, repeat or hold back messages. Most breaking changes are small, but read "Before you upgrade": what 0.11.0 has set aside does not come back by itself.

**What may have hurt you on 0.11.0**

- **FIFO topics:** consumers refused every SNS notification of a FIFO topic that arrived without raw message delivery, and dead-lettered it. SNS does not sign those notifications, which AWS does not document, and 0.11.0 began to require a signature. Subscriptions with raw delivery, fanferro's default, were not affected (#482).
- **Outbox, records given up:** a missing permission, expired credentials, or a topic or queue that did not exist made `OutboxRelay` give up every waiting record after ten attempts, about ten seconds. Such records now wait until the cause is fixed (#447).
- **Outbox, one bad row:** a stored row that could not be read, such as one written by a newer fanferro, stopped the whole outbox. The other records now go out (#483).
- **Outbox, repeated sending:** records that were published but could not be marked as published were sent again at once, over and over: three became hundreds of messages within seconds. The relay now pauses and marks them again, and sends them again only when their lease ends (#483).
- **Redrive and delete by type:** with a custom envelope in `accept_envelopes`, `delete_messages(types=...)` could delete, and `redrive(types=...)` move, messages of another type than the one asked for (#449).
- **Redrive without end:** `redrive()` did not end while a consumer still rejected a message, and moved it again each time. It now moves each message once. 0.10.1 has this too (#456).
- **Redrive that copies:** with a role that may send but not delete, `redrive()` copied the whole dead-letter queue to its source and returned normally. It now stops with an error after at most ten messages. Earlier versions have this too (#477).
- **Retries without end:** with `RetryPolicy(strategy="requeue")`, whoever publishes to a topic could set the attempt count inside an SNS notification, so that a message that fails was retried forever. 0.10.1 has this too (#482).
- **Messages close to the size limit:** a failing message that had no room left for the dead-letter metadata never reached the dead-letter queue by way of fanferro. It is now forwarded without the metadata. 0.10.1 has this too (#454).
- **Lambda:** an invocation could return before all its events were delivered, so logs and hooks ran with the next invocation, or never (#478).
- **Fork and exit:** a forked child could hang if another thread was using fanferro for the first time, and a process could hang at exit while other threads used it (#443, #453, #484). One rare hang of a forked child remains, in the random generator of the cryptography library (#475): fork before other threads use fanferro.

### Before you upgrade

1. **Redrive what consumers refused:** if queues are subscribed to a FIFO topic without raw delivery, upgrade their consumers, then run `await queue.dead_letter_queue.redrive()` to get the notifications 0.11.0 dead-lettered (#482).
2. **Look for outbox records that were given up**, and let the relay publish them again. Records of the same FIFO group that went out meanwhile are not sent again, so these arrive after them (#447):

   ```sql
   UPDATE outbox SET abandoned = 0, attempts = 0 WHERE abandoned = 1;                       -- SqliteOutbox
   UPDATE outbox SET abandoned_at = NULL, attempts = 0 WHERE abandoned_at IS NOT NULL;      -- the guide's PostgreSQL store
   ```

3. **Replace `claim_batch` in a copied PostgreSQL outbox store** with [the guide's new one](https://github.com/kalaspuff/fanferro/blob/v0.12.0/docs/guides/patterns.md#postgresql): upgrading fanferro does not fix a copy. It logs rows it cannot read, so the module needs a `logger`. The table stays as it is (#483).
4. **Decide what a FIFO topic's name may prove:** whoever can send to a queue, or publish to a topic it subscribes to with raw delivery, can write a notification that names any FIFO topic. `message.topic_verified` is `False` for those. Restrict who may send to the queue, set `sns_unwrap=False` on consumers of queues that only get raw deliveries, and grant nothing by an unverified topic (#482).

### Breaking changes

- **outbox:** Records of a topic or queue that does not exist, or that you may not send to, wait instead of being given up. Alert on the age of the oldest pending record, and mark records abandoned yourself when their destination is gone for good. `OutboxRelay(max_attempts=...)` counts only refusals of the record itself, such as invalid attributes or too large a body. A disabled KMS key of the payload bucket still counts as one (#447, #479).
- **outbox:** `fanferro.testing.check_outbox_store()` checks one more rule, that an unreadable record stops no other, and that a relay does not get its own claims again. A store of your own that fails needs a `claim_batch` that logs such a row, leaves it claimed and goes on, and claims that end by themselves. `PreparedMessage.from_json()` and `from_dict()` raise `ValueError` for anything that is not a prepared message, where some damaged ones raised `KeyError` or another error: catch `ValueError` (#483).
- **events:** `queue` and `dead_letter_queue` hold the queue's name in every event of a consumer and its messages. In most of them, such as `message.acked` and `message.dead_lettered`, they held its URL. Change hooks, log searches and alerts that match a URL to match the name (#466).
- **redrive:** `redrive()` and `delete_messages()` raise `RedriveError` or `DeleteMessagesError` when SQS refuses their calls for a missing permission, KMS key or queue, where they returned normally. Catch it: `error.result` says what was done, and `error.__cause__` why it stopped (#477).
- **redrive:** Messages that fail again during a redrive stay in the dead-letter queue and are listed in `result.not_moved`, so `result.ok` is `False`. Fix their cause, then run the redrive again (#456).
- **redrive:** With a custom envelope in `accept_envelopes`, runs limited to `types=` skip messages whose type only that envelope could tell: those that no built-in envelope before it reads and for which fanferro recorded no type. `result.skipped` counts them. Handle them without a filter, or by `reason` where one was recorded (#449).
- **redrive:** When consumers hold as many messages as SQS allows in flight (about 120,000), a redrive or delete raises its error, and a peek `ThrottledError`, instead of taking the queue for empty. Both are retryable: run them again once some messages are settled (#440).
- **client:** `async with client` goes on for up to 5 minutes while AWS throttles provisioning, where it raised after about 8 seconds. Set `Client(startup_patience=0)` for scripts and web applications that should fail at once. Other errors still raise at once (#455).
- **lambda:** A handler cut off by the invocation's deadline has failed with `HandlerTimeoutError`: it is retried with the policy's backoff, and dead-lettered after its last attempt, where its message came back at once. It is reported as `message.failed`, no longer as `consumer.error`: change alerts on that (#460).
- **errors:** `AwsError.kind` is `kms` for a disabled or unusable KMS key of a queue, and `access_denied` for `RequestExpired` (a wrong clock). Both were `invalid_request`. The attribute is typed as a `Literal`, so type checkers report a misspelt value (#477, #447, #469).
- **testing:** The memory broker enforces queue and topic policies, as AWS does. This may fail tests of setups that would lose messages in production (#438):
  - A subscription with `manage_queue_policy=False` receives nothing until something allows the topic: write the queue's policy with `QueueAttributes(policy=...)`, or let fanferro manage it.
  - A client acts as the account of its `account_id`. Give clients that share queues the same one.
  - Malformed policies, and those over AWS's quotas (20 statements in a queue's policy), are refused.
  - `ConfirmSubscription` needs the token SNS sent.
- **testing:** The memory broker does not sign the notifications of FIFO topics either, and hands out at most 120,000 messages of a queue at a time (`MemoryBroker(in_flight_limit=...)`) (#482, #440).

### Features

- **client:** `Client(startup_patience=...)` sets how long a client waits at startup while AWS throttles it. Health probes answer live but not ready meanwhile (#455)
- **consumer:** `message.topic_verified` says whether SNS's signature proves `message.topic_arn` (#482)
- **consumer:** The warning `receive.in_flight_limit` tells a queue that hands out nothing, because too many of its messages are in flight, from an empty one (#440)
- **provisioning:** Subscribing to another account's topic needs only `sns:Subscribe` on it when the topic is declared with `Provisioning.assume()`. A subscription that waits for its confirmation is reported as drift (`PendingConfirmation`), and errors say what the other account has to allow. The provisioning guide says what each side sets up (#438)
- **testing:** Two accounts can meet on one memory broker: `memory_client(broker=broker, account_id=...)` for each side, or `create_topic()` and `create_queue()` with `owner=` (#438)
- **cli:** `fanferro guide <topic>` prints the full guides, which the wheel now contains. `fanferro guide -h` lists them (#452)
- **types:** `fanferro.Duration` is the type of options in seconds: a number or a `timedelta` (#469)

### Bug fixes

- **codecs:** Dataclasses with pydantic models in them can be consumed. They could be published, but every such message was dead-lettered (#468)
- **routing:** Handlers annotated with a type alias (`type AnyFunds = Deposited | Withdrawn`) get their messages, which failed to decode before. The error for a type imported only under `if TYPE_CHECKING:` names that cause (#446)
- **codecs:** A union of pydantic models is read in its own order: `B | A` could be read in the order of an `A | B` used before. A generic alias over a union (`Maybe[A | B]`) can still be, on Python 3.12 and 3.13 (#481)
- **codecs:** A deeply nested document raises `DecodeError` with a custom JSON parser too. The documentation no longer suggests orjson, which has unpatched vulnerabilities, but msgspec's JSON functions (#481)
- **redrive:** A delete that fails for a moment is tried up to five times, so that the message does not stay in both queues (#450)
- **redrive:** `result.unreleased` counts messages that may still be hidden because SQS's answers were lost, and a tiny `max_per_second` no longer panics (#451)
- **consumer:** An SNS signature no longer verifies for a `TopicArn` with line breaks in it: a signed one has to be the ARN of one SNS topic (#482)
- **health:** `fanferro.health.serve()` answers a probe that arrives just before a burst of connections, instead of closing it unread (#459)
- **stores:** `InMemoryIdempotencyStore` and `InMemoryOutbox` keep their promises when event loops in several threads share them. The deployment guide says what threads may share (#444)
- What a signal handler raises while fanferro's native code runs, such as `KeyboardInterrupt`, reaches the caller; it could be lost and the process hang (#470)
- **telemetry:** OpenTelemetry counters no longer dip when another thread frees a client during a collection (#470)
- In a forked child, settling a message that the parent received raises `ShutdownError`, where it never returned (#453)
- **provisioning:** Queue policies with `ArnEquals` and `ArnLike` are read as IAM reads them, so a policy that only seemed to allow a topic gets the statement it lacks (#438)
- **errors:** AWS errors name their causes instead of ending in dumps of the SDK's structs (#465)

### Tests

- Thread tests leave the workers time between garbage collections, and the test of an engine started after shutdown waits for the runtime to close (#480, #485)
- **outbox:** The test of a store that locks lets its relays meet every time (#487)

## [0.11.0] - 2026-12-23

This release closes several ways a crafted message could make a consumer do what its sender wanted, and fixes losses and duplicates that nothing reported. It also has many breaking changes, most of them small: read "Before you upgrade" below first.

**Why upgrade from 0.10.1**

- **TLS:** the bundled `rustls-webpki` has a security advisory that affects every HTTPS connection to AWS (RUSTSEC-2026-0382, certificates of distrusted intermediates could be accepted) (#308).
- **Claim-check buckets:** whoever could send to a queue chose the S3 bucket and key that its consumer read, and with `delete_offloaded_payloads=True` deleted. Consumers now keep to the buckets of their own client (#309), and S3 checks who owns them (#328).
- **SNS notifications:** a message sent straight to a queue could pass for a notification of any topic. Consumers now verify SNS's signature (#332).
- **Decoding:** a crafted message could cost a consumer gigabytes of memory, or raise errors that fanferro did not expect while decoding (#315, #319).
- **Lost topic permissions:** subscribing several topics to one queue within about a minute could remove an earlier topic's permission from the queue's policy, because SQS may answer with attributes up to 60 seconds old. SNS then dropped that topic's messages without an error (#425).
- **The PostgreSQL outbox store of the patterns guide:** it let two relays publish the same rows, and a FIFO group's rows out of order. **If you copied it, change yours**: upgrading fanferro does not fix it (#436).

### Before you upgrade

1. **Upgrade consumers before producers** if your messages are dataclasses with `timedelta` values: they are now written as ISO 8601 durations, which the dataclass codec of 0.10.1 and earlier refuses. Code that reads them as plain JSON data gets a string where it got a number, whatever its version of fanferro: make it accept both before you upgrade producers (#369).
2. **Give consumers a route to SNS** if SNS wraps the messages they get (subscriptions without raw message delivery, which is not fanferro's default): they fetch SNS's signing certificate over HTTPS from `sns.<region>.amazonaws.com`. A private subnet needs a NAT gateway or an SNS interface VPC endpoint (#332).
3. **Set `verify_sns_signatures=False` on clients of MiniStack and LocalStack**, whose notifications have no signature that verifies. fanferro does not infer it from the endpoint (#332).
4. **List the payload buckets of other services and accounts** on consumers, `PayloadFetch(allowed_buckets=[...], bucket_owners={...})`, and set `LargePayloads(bucket_owner=...)` on publishers to a bucket of another account. Without this, consumers dead-letter those messages, and publishing fails with `AccessDenied`. Set `account_id=` on clients with payloads that cannot reach STS (#309, #328).
5. **Replace a copied PostgreSQL outbox store**, table included, with [the guide's new one](https://github.com/kalaspuff/fanferro/blob/v0.11.0/docs/guides/patterns.md#postgresql), and run a single relay until you have. Once the pending rows are published, this brings the old table up to date:

   ```sql
   ALTER TABLE outbox DROP CONSTRAINT outbox_pkey;
   ALTER TABLE outbox ALTER COLUMN id SET NOT NULL, ADD UNIQUE (id),
       ADD COLUMN seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
       ADD COLUMN claimed_until timestamptz;
   DROP INDEX outbox_pending;
   CREATE INDEX outbox_pending ON outbox (seq) WHERE published_at IS NULL AND abandoned_at IS NULL;
   CREATE INDEX outbox_claimed ON outbox (fifo_group) WHERE claimed_until IS NOT NULL;
   ```

6. **Provision each shared queue again** if several topics were subscribed to it in quick succession: with `Provisioning.ensure()`, that adds back permissions that were lost. A verify-only run (`Provisioning.existing()`) reports them as drift of `QueuePolicy(<queue ARN>)` (#425).
7. **Check what your probes and alerts read**: `healthy()` and `ready()` mean something else now (#435), and so do some metrics (#324).
8. **Run your type checker**: handlers are now checked against the type of their route (#306).

### Breaking changes

#### Messages on the wire

- **codecs:** `timedelta` values are written as ISO 8601 durations, exact to the microsecond (`P1DT3600.5S`), instead of float seconds. The dataclass codec reads both forms from 0.11.0 on, so upgrade its consumers first. pydantic consumers already read both, msgspec consumers read only durations, and plain JSON data holds a string where it held a number (#369).
- `Number` attributes of 10^126 or more, or with more than 128 decimal places, raise `ValidationError`, because AWS refuses them; send them as `str`. A number AWS would refuse only for how it is written is sent in an equal form (`10**40` as `1E+40`) (#429, #370).

#### SNS notifications

- **consumer:** Consumers unwrap SNS notifications, and handle subscription confirmations, only when SNS signed them. Others fail to decode and are dead-lettered. While the certificate cannot be fetched, messages are released and retried, with an `sns.certificate_unavailable` event. `Client(verify_sns_signatures=False)` turns the check off, for emulators and for queues that only your topics may send to (#332).
- **consumer:** `auto_confirm_subscriptions` confirms only the topics that the client subscribes the queue to (#332).
- **consumer:** A body shaped like an SNS notification is unwrapped only when the message has no SQS attributes of its own (#317).

#### Payloads in S3

- **payloads:** Consumers read and delete payloads only in the buckets that their client offloads to. Name others in `PayloadFetch(allowed_buckets=[...])`; `["*"]` allows any, as before (#309).
- **payloads:** Every S3 call for a payload requires the bucket to belong to the client's own account. Name other accounts with `LargePayloads(bucket_owner=...)` and `PayloadFetch(bucket_owners={...})` (#328).
- **payloads:** Clients that publish, consume or provision payloads look up their account with STS `GetCallerIdentity`, once. Where STS cannot be reached, such as in a private subnet without a route to it, set `Client(account_id=...)` (#328).
- **payloads:** With `LargePayloads(create_bucket=True)`, provisioning fails when S3 denies both `HeadBucket` and `GetBucketLocation`, where it took the bucket to exist before: grant `s3:ListBucket` on it (#328).
- **payloads:** Payloads over 64 MiB, which consumers refuse by default, raise `MessageTooLargeError` before the upload. For larger ones, raise `LargePayloads(max_bytes=...)` and `PayloadFetch(max_bytes=...)` together (#331).
- **envelopes:** Compressed data of tomodachi and `MetadataProtobuf` messages may expand to 16 MiB, not 64 MiB; a message beyond that is dead-lettered (#315).

#### Routing and handlers

- **matchers:** Two texts compare as text, in ordering too: `"10" < "9"`. For numeric order compare with a number, `m.header("version") >= 2` rather than `>= "2"` (#414). A number on either side compares by value, equality included (`"1.0" == 1`), a boolean no longer equals 1 or 0, and a comparison that makes no sense does not match instead of raising (#344).
- **routing:** A body is decoded into the type of its route when the handler takes a supertype: `route(A)` on a handler of `Message[A | B]` gives an `A`, where pydantic could pick `B` before, and on `Message[Any]` an `A` rather than JSON data (#393).
- **codecs:** A handler of plain `int` or `float` refuses a JSON `true` or `false`, and one of `bool` a number (#343).

#### Queues, consumers and redrives

- **provisioning:** `DeadLetterQueue.max_receive_count` defaults to 20 on FIFO queues (still 5 on standard ones), so that messages behind a failing one are not dead-lettered without being handled. A FIFO queue declared without a value shows drift until it is updated (#323).
- **consumer:** `visibility_timeout=0` is refused; it was ignored (#311).
- Options of the wrong type raise `TypeError`, and unknown choices or values out of bounds `ConfigurationError`, where they are given. Before, some failed only later or did something else: `DeadLetterPolicy(on_exhausted="dead-letter")` left exhausted messages to SQS (#345).
- **redrive:** `Queue.redrive()` moves a message that fanferro dead-lettered back only to a queue whose redrive policy names this dead-letter queue, since a sender could forge the recorded source; for other setups pass `to=`. It also needs `sqs:GetQueueAttributes` on the dead-letter queue and on the source queues (#313).
- **redrive:** A redrive that a failed receive stops raises `RedriveError`, whose `result` says what was moved and whose `__cause__` is the AWS error that was raised before (#363).

#### Health and metrics

- **health:** `healthy()` and `problems()` are about liveness: they report only what a restart may fix, such as a blocked event loop, receives that hang or fail for good, or a consumer that stopped by itself. Consumers that are throttled, not started or stopped on request are healthy but not ready: `ready()` and the new `not_ready()` tell. A client without consumers is ready only once it is connected and provisioned (#435).
- **consumer:** `messages_released` counts the releases that SQS confirmed; failed retries, releases and requeues have counters of their own. The unit of `fanferro.consumer.receive_errors` is `{request}`, and the `fanferro.client.*` instruments have units now (#324).
- **telemetry:** The clients of one meter provider report their sums through one set of instruments. Before, an OpenTelemetry SDK reported only the first client (#403).

#### Outbox and test helpers

- **outbox:** Claims of `InMemoryOutbox` end after a lease of 60 seconds (`lease=`); they never ended before. A store of your own needs claims that end by themselves too, to pass the new check (#436).
- **testing:** `drain()` hands over every message whatever its receive count, never dead-letters, and leaves no consumer behind on the client (#311).

#### Types only

Nothing changes at runtime, except the renamed aliases.

- **routing:** Type checkers reject a handler whose parameter does not fit its route's type. A handler decorated with `route(OrderPlaced)` takes one positional argument to them, so tests call `on_order(order)`, not `on_order(order=order)` (#306).
- **routing:** `fanferro.routing.Handler` and `BatchHandler`, the untyped aliases, are now `AnyHandler` and `AnyBatchHandler` (#417).
- **lambda:** The Lambda handler's response is an `SqsBatchResponse`, not a `dict[str, Any]`: annotate it as that or as `Mapping[str, Any]` (#385).
- **typing:** `TopicPublishOptions` and `QueuePublishOptions` are no longer subtypes of `PublishOptions` (#305).

### Features

- **health:** `fanferro.health.serve()` answers liveness and readiness probes over HTTP, and `fanferro.health.touch_file()` keeps a file fresh for the command health checks of ECS (#435)
- **outbox:** `fanferro.outbox.SqliteOutbox`, a complete store for SQLite, and `fanferro.testing.check_outbox_store()`, which runs a store of your own through the whole contract on its real database and names the rule it breaks; give it a lease of about 5 seconds (#436, #437, #441)
- **redrive:** Redrive or delete dead letters by message type or reason: `Queue.redrive(types=, reason=)`, `Queue.delete_messages()`, `fanferro dlq redrive --type` and `fanferro dlq delete`. `client.close()` now stops a running redrive, and one to a FIFO queue sends one message of each group per call (#424)
- Messages carry up to 100 attributes, as SQS and SNS now allow, instead of 10 (#430)
- **testing:** `MemoryBroker.fail()` makes calls of the memory broker fail with AWS's error codes (#405), and `create_bucket()`, `put_object()`, `get_object()` and `object_keys()` reach its S3 (#377)
- **routing:** `fanferro.Handler[T]` and `fanferro.BatchHandler[T]` annotate handlers that factories and registries pass around (#417)
- **aws:** `EcsTaskStateChange` has `cluster_name`, `failed_containers` and `container()` (#415)
- **consumer:** `ConsumerStats` counts `retried` and `discarded` messages; `testing.peek()` shows each message's `id` and its body as bytes in `data` (#406)
- **consumer:** A message whose visibility ran out while it was handled, and may be handled twice, is reported with a `lease.lapsed` event and counted in `leases_lapsed` (#322)
- **telemetry:** Every statistic of a consumer is exported through OpenTelemetry; the new [metrics reference](https://github.com/kalaspuff/fanferro/blob/v0.11.0/docs/reference/metrics.md) lists them (#324, #329)
- **typing:** The public API has precise types under pyright, mypy, ty and pyrefly, misspelt keyword options are reported by all four, and a `ThrottledError` or `TransportError` your tests create is `retryable` (#305)

### Bug fixes

Security and privacy:

- **deps:** Update Rust dependencies with security advisories: rustls-webpki, webpki-root-certs, url and ctutils (#308)
- **logging:** Decode errors, logs and reprs no longer show values of message bodies, and escape sequences in what messages hold cannot forge log lines or reach an operator's terminal (#318)
- **codecs:** Whatever a crafted body holds fails with `DecodeError`, a negative `fanferro.attempt` no longer grants endless retries, and the default idempotency key of a message id over 200 characters is its hash (#319)

Publishing:

- **publish:** A FIFO batch no longer stores a message after later ones of its group: once one fails, the group's later messages are not sent and are reported as failed with it (#350)
- **publish:** One slow batch call or upload no longer holds back the others (#326)
- Empty bodies, header integers beyond 64 bits and text that UTF-8 cannot encode raise `ValidationError` before the network, or `EncodeError` in a body (#360, #362, #343)
- A message too large even with its payload offloaded says to send fewer or smaller attributes (#364)
- **envelopes:** `AwsNotifications` sends EventBridge event classes wrapped in their event, as EventBridge delivers them (#327), and without trace context, as AWS does (#381)

Consuming:

- **consumer:** A release or retry whose answer was lost is not sent again, which could hand a message to a second consumer while the first handled it (#334)
- **consumer:** A handler's own `CancelledError`, or another `BaseException`, counts as a failure, with backoff and `max_attempts`, instead of bringing the message back at once (#375, #390)
- **consumer:** Settling a message in a thread without an event loop raises `RuntimeError`; it did nothing, and the message stayed held (#376)
- **codecs:** Dict keys of `NewType`, `Annotated`, alias and `Literal` types decode again, and whole numbers decode into `float` (#343)
- **idempotency:** `InMemoryIdempotencyStore` forgets expired keys before live ones when it is full (#354)
- Error messages and events say what kept `run_until_idle()` busy (#382), how many message tasks outlast `cancel_timeout` (#391) and what `dead_letter()` did without a dead-letter queue (#401)

Starting and stopping:

- **client:** Leaving a nested `async with client` no longer closes the client for the outer block (#378)
- **consumer:** SIGINT and SIGTERM stop every run on the event loop, not only the one started last (#389)
- **consumer:** A consumer whose event loop ends stops receiving and extending leases (#394)
- **consumer:** A handler can stop its own consumer or close the client without waiting for itself (#386)
- **client:** `close()` stops the consumers even when it is cancelled at once (#400)
- **fork:** Brokers and consumer state inherited across `fork()` are refused instead of deadlocking or answering with the parent's state (#380)
- **telemetry:** Closed clients are freed, with their connections, when OpenTelemetry is installed (#388)
- Importing fanferro on a free-threaded build of CPython says that these are not supported (#387)

Provisioning, redrive and stats:

- **provisioning:** A client keeps every topic's permission on a queue when SQS answers with an outdated policy. Two processes that change one queue's policy within a minute of each other can still race: see the [provisioning guide](https://github.com/kalaspuff/fanferro/blob/v0.11.0/docs/guides/provisioning.md) (#425)
- **provisioning:** `subscription.delete()` also removes the topic's permission from the queue's policy, and `queue.prune_topic_permissions()` cleans up what earlier deletions left (#330)
- **stats:** `as_dict()` converts any `Mapping` (#348)

The in-memory broker:

- **memory:** It enforces a dead-letter queue's `RedriveAllowPolicy` (#426) and serves aborted long polls as SQS does with `orphaned_polls=True` (#365)
- **testing:** `drain()` does not leave a long poll behind that takes the next message (#351), and `memory_client()` creates the claim-check buckets it declares (#323)

### Performance

- Queue batches are filled up to 1 MiB whatever the queue's maximum message size (#431)

### Documentation

- The usage guide, the skill and the guides were corrected wherever they misled agents that built applications from them (#310, #323, #374, #379)
- SQS's own dead-letter redrive leaves the messages that fanferro dead-lettered where they are (#432)
- **parity:** The run on AWS of 2026-12-22 is recorded, with what it settled, and the probes cover what the next run should answer (#433, #434)

### Tests, build and CI

- The Rust core and the Python layer have property-based tests and soaks under injected faults, which found many of the bugs above (#333, #342, #348, #353, #357, #365, #366), and mutation testing filled gaps in the tests (#367, #368, #371, #402, #404, #407, #408, #410, #412, #413)
- Every pull request type-checks and runs the Python code of the docs, and checks `tests/typing` and the examples with four type checkers (#307, #312)
- Release pull requests build and smoke-test every artifact, and only a commit whose CI passed is published (#341); the locked dependencies are audited for known vulnerabilities (#339)
- The AWS SDK for Rust and the other dependencies are updated (#301, #304, #418, #420)

## [0.10.1] - 2026-11-03

### Features

- **consumer:** Batch routes that hand several messages to one handler call (#288)
- **testing:** Ship drain, consume_until, wait_for, record_published and peek (#287)

### Bug fixes

- **consumer:** Keep heartbeats on leases while their delete is in flight (#286)

## [0.10.0] - 2026-11-01

### Features

- Envelopes of tomodachi services (fanferro.envelopes.compat) (#269)
- S3 event and SES email notifications as typed messages (fanferro.aws) (#270)
- **aws:** EventBridge events, their detail decoded into the handler's class (#271)
- **aws:** Typed scheduled, ECS, Step Functions, EC2, Auto Scaling and Health events (#272)
- **aws:** CloudWatch alarms, Lambda destination records and dead letters (#273)
- **envelopes:** MetadataProtobuf, a protobuf data + metadata envelope for tomodachi services (#274)

### Documentation

- How fanferro compares with tomodachi exchanging the same messages (#275)
- **readme:** Events of AWS services and tomodachi services (#277)
- **readme:** Keep lines within 93 characters (#278)
- **readme:** Explain message type names in their own section (#279)

## [0.9.0] - 2026-11-01

### Features

- [**breaking**] Statistics, metrics, queue counts and dead-letter info are typed objects (#250)
- **lambda:** Consume SQS event source records in Lambda with fanferro's decoding and routing (#251)
- **dead-letter:** Inspect and redrive dead-letter queues with queue.peek(), queue.redrive() and fanferro dlq (#252)
- **consumer:** Consumer.health() and client.health() for liveness and readiness probes (#260)
- **testing:** Transport metadata on built messages and dispatch() through a consumer's processing (#265)
- Type the keyword options of publishing, consumers, subscriptions, provisioning and memory_client (#266)
- Python-style reprs for native types, and reprs for Router, MemoryBroker, CodecRegistry and MessageTypes (#264)

### Bug fixes

- **consumer:** Heartbeats back off failed extensions and a slow call no longer delays other leases (#259)
- **publish:** Publish_batch no longer retries batch calls that failed as a whole on top of the AWS SDK (#254)
- **release:** Prepare release gives git-cliff a GitHub token and shows why git-cliff failed (#262)
- **typing:** @consumer.route, @consumer.default and @client.on keep the types of the functions they decorate (#263)
- [**breaking**] Invalid options, unknown codec names and double settlements raise fanferro errors (#267)

### Performance

- **publish:** FIFO batches send their message groups' calls in parallel lanes (#255)
- **outbox:** Relay rounds publish FIFO groups and destinations at once (#256)
- **publish:** Less Python per publish, and OpenTelemetry without an SDK costs well under a microsecond (#257)
- **idempotency:** InMemoryIdempotencyStore sweeps only expired keys and keeps at most max_entries (#253)
- **consumer:** Decode received bodies without a copy, presize downloads and hash large payloads off the workers (#258)
- **publish:** Share bodies from Python to the SDK, hash offloaded payloads once and check text faster (#261)

### Tests

- Run the Python tests in parallel with pytest-xdist (#249)

## [0.8.0] - 2026-11-01

### Bug fixes

- Errors cross process boundaries: `ProvisioningError` and `BatchPublishError` could not be
  unpickled, and an error holding a value that does not pickle (a failed message's body of a class
  defined in a function, an `AttributeValue` attribute, a `PreparedMessage`) could not be pickled,
  so raised in a `ProcessPoolExecutor` worker, multiprocessing or a task queue they never reached
  the caller. Errors now unpickle with their attributes, leaving out (`None`) only the values that
  do not pickle; copies keep every attribute, and `AttributeValue` and `WireMessage` pickle (#167)
- **errors:** Native errors name fanferro.errors as their module (#165)
- **typing:** Pyright and Pylance know fanferro.errors and the other public submodules after import fanferro (#166)
- **routing:** A route without a type for a Message[Any] handler matches every message (#221)
- **idempotency:** Messages claimed elsewhere wait without using up attempts; a failed complete() no longer fails the message (#223)
- **matchers:** And, or and not on matchers raise TypeError instead of dropping a condition (#224)
- **provisioning:** Subscriptions declared after entering the client are resolved before the topic's next publish (#229)
- **outbox:** Failed or cancelled relay rounds mark what they published, several relays keep FIFO groups in order, prepared batches report events (#228)
- **consumer:** A message whose task fails unexpectedly is retried with the backoff instead of staying leased (#230)
- **payloads:** Consumers fetch payload URLs from S3 endpoints only, and only for pointers with a SHA-256 (#222)
- **consumer:** A settlement called without await still settles the message (#231)
- **events:** Hanging or piling async hooks no longer block client.close(), and logging errors never break an operation (#234)
- Options in seconds take a timedelta everywhere, and handler_timeout=timedelta no longer dead-letters every message (#227)
- **telemetry:** Record publish exceptions once on producer spans (#232)
- **memory:** The in-memory broker forgets earlier receipt handles with their message (#238)
- **telemetry:** Trace context never pushes a message over the attribute limit, and prepare() validates attributes (#236)
- **consumer:** Stopping no longer waits without a bound for claim-check downloads (#242)
- **provisioning:** Retry resources whose calls fail transiently or that are not visible yet right after creation (#246)
- **provisioning:** Subscriptions of the same queue rewrite its policy one at a time however they are resolved (#247)

### Performance

- **consumer:** Receives in flight follow the backlog instead of one per poller (#225)
- **provisioning:** Client.provision() resolves topics, queues and buckets concurrently, then subscriptions (#226)
- **aws:** Requests with large bodies share a few connection pools instead of one per 64 KiB of size (#239)

### Documentation

- **parity:** Record the 2026-11-01 probe runs; the filter probe records why a subscription failed (#245)

### Tests

- Fix the flaky outbox relays FIFO-order test (#237)
- Examples no longer leave a global tracer provider and logging config behind for later tests (#240)
- Run the runtime and integration tests on uvloop (#241)

### Build and CI

- Building from source requires Rust 1.99 or newer, up from 1.94 (#163)
- The packaging job keeps its cross-built crates cached and builds an optimized wheel (#243)

## [0.7.0] - 2026-10-31

### Features

- **memory:** `MemoryBroker(orphaned_polls=True)` serves long polls that a stopping consumer
  aborted until their wait time ends, as SQS does: a message sent meanwhile stays invisible for its
  visibility timeout. Off by default; consumers keep the messages they release while stopping out
  of such polls on any backend that serves them (#155)

### Bug fixes

- **memory:** The in-memory broker refuses queue attributes and names that SQS refuses, with SQS's
  error codes and texts: out-of-range values, unknown attribute names, FIFO attributes of standard
  queues, `FifoQueue` on an existing queue, a per-message-group throughput limit without the
  message group deduplication scope; queues encrypted with a KMS key report
  `SqsManagedSseEnabled=false` (#146)
- **memory:** Receipt handles of the in-memory broker behave like SQS's: on standard queues the
  handle of an earlier receive still deletes the message or changes its visibility, and a message
  that is visible again can be hidden with its latest handle; FIFO queues refuse earlier handles
  with "The receipt handle has expired"; visibility changes past 12 hours after the receive and for
  deleted messages fail with SQS's codes and texts (#147)
- SQS's `QueueDeletedRecently` (creating a queue within 60 seconds of deleting one of the same
  name) and `PurgeQueueInProgress` (purging a queue twice within 60 seconds) are retryable
  `ThrottledError`s instead of invalid requests; the in-memory broker refuses both for 60 seconds,
  like SQS (#148)
- **memory:** `Number` attributes come back from the in-memory broker without leading and trailing
  zeros (`1.50` as `1.5`), with the attributes' MD5 of the values as returned, as from SQS (#149)
- **memory:** Errors of the in-memory broker carry what AWS sends: status 400 for a missing queue,
  the service's own text in failed batch entries (`EmptyValue` for an empty body), and AWS's texts
  for too large messages, invalid characters and a missing payload behind a presigned URL (#150)
- FIFO group ids, deduplication ids and message ids used as deduplication ids must be 1-128 ASCII
  letters, digits and punctuation, as SQS and SNS require: others raise `ValidationError` before
  sending instead of failing at AWS (and passing on the in-memory broker) (#151)
- **memory:** SNS topics and subscriptions of the in-memory broker are validated and reported like
  SNS's: the code `InvalidParameter` with SNS's texts (also for the filter policies SNS refuses), FIFO
  attributes and invalid `SignatureVersion` values of standard topics refused, topic ARNs of other
  regions refused, and the default `Policy`, `EffectiveDeliveryPolicy`, `SubscriptionPrincipal` and
  `FilterPolicyScope` reported (#152)
- Provisioning a subscription to a queue encrypted with the AWS managed key `alias/aws/sqs` emits a
  `config.warning`: SNS cannot use that key and drops the messages silently. The in-memory broker
  drops such deliveries too, and gives deliveries of topics with active X-Ray tracing a parent of
  SNS's own, as SNS does (#153)
- **payloads:** Provisioning a payload bucket with credentials S3 does not know fails with
  `AccessDeniedError` instead of reporting the bucket as found (S3 answers `HeadBucket` with 403 for
  both) (#154)
- **memory:** A FIFO queue of the in-memory broker expires the receipt handle of a message that is
  visible again ("The receipt handle has expired"), as SQS does, instead of answering
  `MessageNotInflight` (#158)
- **memory:** SNS of the in-memory broker refuses topic ARNs of other regions in every operation,
  refuses invalid FIFO ids with SNS's text (a whole `PublishBatch` call for one such entry), and
  writes the default topic policy as SNS does (#159)
- `Number` attributes with more than 38 significant digits raise `ValidationError` before sending,
  as SQS refuses them; the in-memory broker refuses them with SQS's text (#160)
- **release:** Generated changelog entries list their pull request once (#144)

### Documentation

- How real AWS, MiniStack, LocalStack and the in-memory broker differ, as measured by
  `scripts/probe_backends.py` and `scripts/probe_aws_cli.sh` on all four, with every finding and
  what fanferro did about it: [Parity with AWS](docs/parity/README.md), summarised in the README
  (#145, #157, #161)

### Build and CI

- GitHub releases of 0.x versions are full releases, no longer pre-releases; an older tag released
  again does not become the latest release (#161)

## [0.6.0] - 2026-10-31

### Behaviour changes

- With `auto_ack=False`, a message the handler leaves unsettled stops being extended by heartbeats
  when the handler returns, as documented, and comes back after its visibility timeout. It was
  released at once when its delivery was garbage-collected (and redelivered in a loop), or extended
  for up to 12 hours while the application kept a reference to it. Settle such a message before
  its visibility timeout runs out, or extend it with `message.extend()`.
- Dicts keyed by members of `(str, Enum)` or `(int, Enum)` classes are encoded with the members'
  values as keys (`{"dark": 3}`) instead of their names (`{"Shade.DARK": 3}`), as for other enums;
  the dataclass codec reads both.
- `OutboxRelay` gives up a record after `max_attempts` (10) attempts that failed with an error
  retrying cannot fix, through the new `OutboxStore.mark_abandoned()`, instead of retrying it
  forever ahead of every record behind it. Implement `mark_abandoned` in your store (keep the
  record, never claim it again); without it the relay warns and keeps retrying, as before.
- Offloaded payloads are stored under `{prefix}{message_id}/{sha256 of the body}` instead of
  `{prefix}{message_id}`, so that publishing a message again with another body cannot replace the
  payload an earlier copy points to. Consumers read the key from the pointer, so messages published
  before the change stay readable; S3 lifecycle rules on the prefix keep working.

### Bug fixes

- **payloads:** Payload URL downloads no longer follow redirects, which could lead a crafted pointer
  past `allowed_url_hosts` (#58)
- Forked processes no longer hang in `fork()` while awaitables complete (#59)
- **consumer:** Unsettled messages are left to time out with `auto_ack=False` or
  `release_unfinished=False` instead of being released at once (#60)
- **payloads:** An S3 download that breaks off is retried instead of dead-lettered (#61)
- **codecs:** Pydantic models with field aliases decode their own messages (#62)
- **consumer:** Stopping hides released messages only while an aborted long poll can take them (a
  busy consumer on SQS hid them for about 20 s) (#63)
- **consumer:** Idle consumers with a `wait_time` under a second no longer poll SQS
  continuously (#64)
- **provisioning:** `Provisioning.assume()` makes no API calls for subscriptions either (#65)
- Missing AWS credentials raise `AccessDeniedError` instead of a retryable network error (#66)
- **provisioning:** Queue policies that only allow other accounts or topics get the subscription's
  permission (#67)
- **payloads:** Messages over a destination's size limit are offloaded, also below the
  threshold (#68)
- **codecs:** The dataclass codec decodes type aliases, generic dataclasses and non-string dict
  keys (#69)
- **envelopes:** Raw messages whose JSON body is a CloudEvent are no longer unwrapped as one (#70)
- A publish cancelled while its destination is looked up no longer makes the next ones fail (#71)
- **routing:** `==` and `is_in()` match fractional `Number` attributes against float literals (#72)
- **consumer:** `pause()` also stops a poller that waits for a free slot (#106)
- **consumer:** Heartbeats no longer cut short an explicit `message.extend()` (#107)
- **consumer:** Messages can be dead-lettered to a queue of the other type (FIFO or standard) (#108)
- **provisioning:** Subscriptions can move a nested filter policy to the message body scope (#109)
- **provisioning:** A topic declared by the ARN of another account or region is never created in the
  client's (#110)
- **consumer:** FIFO messages handed back unprocessed keep their retry budget (#112)
- **outbox:** The relay gives up records that can never be published instead of stalling behind
  them (#113)
- **codecs:** Containers of dataclasses and msgspec structs decode into their item types (#114)
- **payloads:** Publishing a message again with another body no longer breaks its offloaded
  payload (#115)
- **payloads:** A large message's attributes are validated before its payload is uploaded (#116)
- ARNs, assumed queue URLs and presigned URL hosts follow every AWS partition (#117)
- **routing:** `m.topic() !=` and `.is_in()` accept topic names like `==` (#118)
- **outbox:** Prepared messages for a queue named like a topic use the queue's large payload
  settings (#121)
- **outbox:** Prepared message bodies with control characters such as NUL are stored as base64, so
  that a `jsonb` outbox column takes them (#122)
- **events:** Awaitables returned by sync event hooks (a lambda calling an async function) are
  awaited (#123)
- **routing:** `functools.partial` handlers are accepted (#124)
- **consumer:** A negative or NaN retry delay raises `ValueError` before the message is marked
  settled, so that it can still be settled (#125)
- Declaring a topic or queue again with an equal envelope or codec (`CloudEvents()`, `JsonCodec()`)
  returns it instead of raising `ConfigurationError` (#126)
- **provisioning:** `create_bucket` of a topic's or queue's own `LargePayloads` creates its bucket (#127)
- **envelopes:** CloudEvents JSON keeps a JSON `null` payload instead of turning it into an empty
  body (#128)
- **payloads:** Legacy AWS extended client pointers (`SQSLargePayloadSize`, `MessageS3Pointer`) are read,
  and `SQSLargePayloadSize` is reserved when publishing (#129)
- The in-memory broker deduplicates FIFO messages per message group when the queue's
  `DeduplicationScope` is `messageGroup`, as SQS does (#130)
- The in-memory broker wakes a waiting long poll when a visibility change makes a message visible
  sooner, so a retry after 2 s arrives after 2 s instead of when the poll ends, as on SQS (#133)
- The in-memory broker refuses a `RedrivePolicy` SQS refuses (a missing target or one of the other
  queue type, a `maxReceiveCount` outside 1-1000), keeps a message in its queue when the dead-letter
  queue cannot take it, moves FIFO messages without deduplicating them, and keeps their receive
  count, so a consumer of the dead-letter queue sees the same attempt as on SQS (#134)
- Subscribing a FIFO queue to a standard topic raises `ConfigurationError` when it is declared, and
  the in-memory broker refuses it like SNS, instead of failing only when provisioning on AWS (#135)
- **consumer:** `DeadLetterPolicy(on_exhausted="retry")` runs the handler again for messages
  received past `max_attempts` instead of retrying them forever without processing them (#136)
- **consumer:** A FIFO message group no longer stays stuck after a consumer is stopped and started
  again; with `ShutdownPolicy(release_prefetched=False)`, messages still buffered once the drain
  deadline has passed are released (or left with `release_unfinished=False`) instead of being
  scheduled and cancelled (#137)
- **codecs:** The dataclass codec decodes the `NamedTuple`, `TypedDict`, enum `Literal` and bare
  `tuple`/`set` fields it writes, instead of dead-lettering such messages (#138)
- Batch publishes to SNS topics send the X-Ray trace header (`X-Amzn-Trace-Id`) when their entries
  share it, instead of leaving it out; `Client(split_batches_by_trace_header=True)` sends entries
  with different headers in separate calls. The in-memory broker keeps a batch's trace header only
  when its entries share it, like SNS (#139)
- **consumer:** A retry or a release waits for a heartbeat extension of the message that is in
  flight, which could otherwise reach SQS after it and hide the message for another visibility
  timeout (#140)
- **consumer:** `delete_offloaded_payloads` acks a copy whose payload was already deleted (#142)

### Features

- **payloads:** `Client(bucket_prefix=...)` prefixes the buckets of large payloads per environment (#132)

### Documentation

- Agents that can push open their own pull requests (#56)
- Changelog entries for the bug fixes since 0.5.0 (#119)

### Tests

- The immediate-stop tests no longer fail on slow CI runners (#105)

## [0.5.0] - 2026-10-17

### Behaviour changes

- Visibility timeouts and delays are rounded up to whole seconds, as SQS counts them: a visibility
  timeout of 0.5 s is 1 s instead of 0, and a retry after 0.7 s waits 1 s instead of none. The
  in-memory broker rounds them the same way, so sub-second timeouts behave in tests as in
  production.
- `consumer.stop()` called while a stop is in progress waits for it instead of returning at once,
  and `client.close()` stops its consumers concurrently instead of one after another.
- Declaring a queue or topic again with the same settings returns it instead of raising, and
  declaring a subscription again with different settings raises `ConfigurationError` instead of
  silently keeping the first declaration.
- On FIFO queues, the next message of a message group starts once the automatic ack of the
  previous one is confirmed, which adds a delete round trip per message of a group. A message
  whose delete failed is redelivered before the group's later messages instead of after them.
  `client.consumer(queue, strict_ordering=False)` acks in the background as before.
- Presigned URLs of offloaded payloads (`LargePayloads(reference="url" | "both")`) are valid for
  24 hours instead of 1 hour by default, so messages that wait in a queue for a while can still be
  fetched; `presign_ttl=timedelta(hours=1)` keeps the old lifetime.
- AWS calls fail (and are retried) when their response does not start within 10 seconds
  (`Timeouts(read=10)`), instead of waiting for as long as a dead connection stays open: a stuck
  delete no longer stalls a consumer, a stuck publish no longer hangs its caller. Long polls get
  at least their wait time plus 15 seconds, requests with large bodies one more second per 64 KiB
  uploaded; `Timeouts(read=None)` turns it off.
- The in-memory broker evaluates filter policies like SNS: it refuses a policy SNS would refuse
  when the subscription is created (`ProvisioningError`), and values match by type, so a numeric
  condition no longer matches a `String` attribute that holds a number, nor a string condition a
  `Number` attribute.

### Features

- **memory:** The in-memory broker filters messages like SNS (#46) (#46)

### Bug fixes

- **idempotency:** Explicit retries are no longer skipped as duplicates (#25) (#25)
- **idempotency:** The in-memory store forgets expired keys (#26) (#26)
- **publish:** FIFO batches keep their order when failed entries are retried (#27) (#27)
- **consumer:** A FIFO group's redelivery is no longer released again (#42) (#42)
- **consumer:** FIFO message groups keep their order when a delete fails (#43) (#43)
- **payloads:** Presigned URLs are valid for 24 hours by default (#44) (#44)
- AWS calls time out when no response starts within 10 seconds (#45) (#45)

### Documentation

- Highlights, design and performance sections in the README (#41) (#41)
- A shorter, easier README (#48) (#48)
- The fanferro logo in the README (#49) (#49)

## [0.4.0] - 2026-10-16

### Faster publishing and consuming

Awaitables, publishing and consuming cost much less per message (`scripts/benchmark.py` measures
it). Behaviour is unchanged, except:

- Each event loop that awaits fanferro operations holds a socket pair (two file descriptors) until
  the loop is closed; delivering results no longer starts threads.
- A panic in the Rust core raises `FanferroError` instead of `pyo3_async_runtimes.RustPanic`.
- `publish_batch()` and `send_batch()` send up to eight batch calls at once to standard queues and
  topics; FIFO destinations still get one call after another.

### Performance

- **consumer:** Pipelined settlement batches and fewer wake-ups (#15) (#15)
- **memory:** Indexed queues in the memory broker (#16) (#16)
- A leaner bridge between the Rust runtime and asyncio (#17) (#17)
- **codecs:** Faster JSON and dataclass codecs (#18) (#18)
- **consumer:** Less work per message on the event loop (#19) (#19)
- **publish:** A lighter publish path and concurrent batch calls (#20) (#20)
- **telemetry:** No span work without an OpenTelemetry SDK (#21) (#21)
- Build the HTTP client for presigned URLs on first use (#22) (#22)

### Tests

- A benchmark of publishing and consuming throughput (#14) (#14)

## [0.3.0] - 2026-10-15

### Queue and topic names are checked when they are declared

Names must follow the rules of SQS and SNS: letters, digits, `-` and `_`, a `.fifo` suffix for
FIFO resources, and at most 80 characters for a queue or 256 for a topic, including the new
`queue_prefix`/`topic_prefix` (see
[Deployment](docs/guides/deployment.md#several-environments-in-one-aws-account)). Other names
raise `ConfigurationError` before any network call. AWS and the in-memory broker never accepted
them, but MiniStack does: a name such as `orders.v1` that worked against MiniStack is now
rejected.

### Features

- Queue_prefix and topic_prefix for per-environment resource names (#12) (#12)

### Documentation

- Document AWS credential and region resolution (#10) (#10)
- A skill for pull requests, stacks and publish kits (#11) (#11)

## [0.2.0] - 2026-10-14

### Lean, fast defaults (breaking)

Without any tuning, clients and consumers now perform like a hand-tuned 0.1 configuration
([ADR 0008](docs/adr/0008-lean-defaults.md)):

- Messages are published with the **raw envelope**: the body is the encoded payload (e.g. the
  JSON document); `fanferro.id` and `fanferro.type` (typed messages) travel as message attributes,
  `content-type` only for payloads that are not JSON. CloudEvents is opt-in:
  `Client(envelope=fanferro.envelopes.CloudEvents())`. Consumers still read CloudEvents (JSON and
  protobuf), so messages from 0.1 producers keep working.
- **MD5 verification** of sent and received messages is opt-in: `Client(verify_md5=True)`.
- **`consumer.stop()` returns at once**: `ShutdownPolicy.abort_receives` defaults to `True` (running
  handlers still drain). SQS may still hand the aborted long poll up to `batch_size` messages per
  poller; they are redelivered after their visibility timeout.
- **Full receives**: a poller waits until `min_receive_batch` handler slots are free (default:
  `batch_size`; FIFO queues: 1), for at most `receive_batch_wait` (0.1 s) after the first one, and
  `prefetch` defaults to one receive batch per poller (`min(batch_size, concurrency) × pollers`).
- **Slots are freed when settlement starts**: a handler that returns hands its slot to the next
  message while the delete is in flight; settlements in progress are bounded separately.
- **Batched acks**: deletes and visibility changes wait up to `settle_linger` (5 ms) to fill a
  batch of ten, and are sent at once when every running handler awaits an explicit settlement
  in that batch.
- **Automatic acks are not awaited per message**: the engine deletes the message in the
  background (`consumer.stop()` waits for it). `consumer.stats()["processed"]` and the
  `message.processed` event count handlers that succeeded; `stats()["engine"]["messages_acked"]`
  counts confirmed deletes, and a failed delete is reported as a `message.ack_failed` event. Explicit
  settlements (`await message.ack()`...) still resolve once SQS confirmed them.
- `consumer.stop()` and `client.close()` no longer wait up to half a second for the dispatcher or
  the event pump, and events emitted just before `close()` are no longer lost.
- Per-message work in the consumer and publisher is lighter: settlement awaitables are resolved
  in batches, event checks, type names and encoders are cached, and messages are no longer copied
  while being decoded.

Migrating from 0.1:

- Upgrade consumers before producers. 0.1 consumers read 0.2 messages (typed routes, message ids
  and filter policies on `fanferro.type` work), but they do not imply JSON for raw messages:
  untyped routes see JSON scalars as `bytes`, and CloudEvents metadata (`message.source`,
  `subject`, headers) is absent.
- Services that parse fanferro messages as CloudEvents themselves keep producing them with
  `Client(envelope=fanferro.envelopes.CloudEvents())`.
- The 0.1 behaviour is one configuration away:

  ```python
  client = fanferro.Client(envelope=fanferro.envelopes.CloudEvents(), verify_md5=True)
  consumer = client.consumer(
      queue,
      min_receive_batch=1,
      prefetch=0,
      settle_linger=0,
      shutdown=fanferro.ShutdownPolicy(abort_receives=False),
  )
  ```

### Features

- **consumer:** Full receive batches (min_receive_batch, receive_batch_wait, default prefetch) (#5) (#5)
- [**breaking**] Lean defaults - raw envelope, opt-in CloudEvents and MD5 checks, immediate stop (#6) (#6)

### Bug fixes

- **consumer:** Wake the dispatcher and the event pump immediately when stopping (#2) (#2)

### Performance

- **consumer:** Free handler slots when settlement starts and bound the settling backlog (#3) (#3)
- **consumer:** Batch acks and retries (full batches at once, 5 ms linger) (#4) (#4)
- Cheaper per-message consume and publish paths (#7) (#7)

## [0.1.0] - 2026-10-12

First release.

### Features

- Rust core (`fanferro-core`) with Python bindings (`fanferro._core`, abi3 for CPython 3.12+).
- Publishing to SNS topics and SQS queues: single and batch, FIFO group ids and deduplication,
  delays, attributes, envelope headers, partial-failure retries, MD5 verification.
- Envelopes: CloudEvents 1.0 JSON (default), CloudEvents protobuf, raw, and custom Python envelopes.
- Codecs: pydantic, dataclasses, msgspec, protobuf, JSON, text, bytes, and custom codecs.
- Large payloads (claim checks) in S3 with bucket/key and/or presigned URL pointers, SHA-256
  verification, SSRF-safe URL allow-list, and AWS Extended Client format compatibility.
- Consumers: long polling with in-flight limits, prefetch, rate limiting, multiple pollers, visibility
  heartbeats, batched settlement, routing (types, headers, attributes, JSON body, topic), FIFO
  per-group ordering, handler timeouts, middleware, pause/resume.
- Failure handling: retry policies (visibility or requeue strategies, backoff), handler actions
  (`Retry`, `Requeue`, `Reject`, `Discard`), dead-letter forwarding with metadata, max-attempt limits,
  decode/unroutable policies.
- Graceful shutdown with drain/cancel timeouts, progress events, release of unfinished messages and
  protection against orphaned long polls; SIGINT/SIGTERM handling.
- Declarative provisioning of topics, queues (with dead-letter queues), subscriptions (with queue
  policies) and payload buckets: lookup, verify, create, update; drift detection; failure modes
  raise/log/ignore/fallback; KMS settings.
- Events with per-kind logging configuration and sync/async hooks; OpenTelemetry tracing, metrics
  and configurable context propagation (message attributes, CloudEvents envelope, AWS X-Ray header);
  on-demand metrics.
- Transactional outbox relay, idempotency middleware, in-memory broker for tests, `fanferro` CLI
  (`guide`, `events`, `attributes`, `version`).
- abi3 wheels for CPython 3.12+ on Linux x86_64/aarch64 (manylinux2014 and musllinux_1_2), macOS
  (arm64, x86_64) and Windows (x64; arm64 best effort), plus the sdist.
- Usage guide for AI agents shipped in the wheel (`fanferro guide`) and a copyable agent skill.
