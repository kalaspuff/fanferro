# Life cycle reference

What each call does in each state of a consumer, an outbox relay and a client. How a shutdown goes, step by step, is in
[consuming](../guides/consuming.md#lifecycle).

Three rules hold for all of them:

* A stop reaches every `run()` **from its call on**, also one whose task has not begun yet (it then starts nothing), and
  one that still starts. It says nothing about a `run()` that is called later.
* A stop that has begun **goes on** when whoever waits for it is cancelled.
* Once `await consumer.stop()`, `await client.close()` or `client.run()` returned, no handler begins, and what was received
  and not finished goes back to its queue (`release_unfinished`). `client.stop()` and `relay.stop()` only ask.

## Consumer

`consumer.state` is `created`, `starting`, `running`, `stopping` or `stopped`. A consumer that failed is `stopped` with
`consumer.health().failed`: its start raised, or `max_receive_failures` stopped it. A stopped one can be started again.

| Call | `created`, `stopped` | `starting` | `running` | `stopping` |
| --- | --- | --- | --- | --- |
| `start()`, `run()`, `async with` | starts it | `ConsumerStateError` | `ConsumerStateError` | `ConsumerStateError` |
| `run_until_idle()` | starts it, stops it once idle | `ConsumerStateError` | stops it once idle | `ConsumerStateError` |
| `request_stop()` | a `run()` that has not begun starts nothing | `run()` stops it once it started | `run()` or `run_until_idle()` stops it; one that `start()` or `client.run()` started goes on | cancels the handlers and aborts the long poll |
| `stop()` | a `run()` that has not begun starts nothing, a `client.run()` that has not come to it leaves it out | stops it once it started | drains and stops it | waits for the stop in progress; an earlier `drain_timeout` or `abort_receives=True` cuts it short |
| `pause()`, `resume()` | it starts paused | it starts paused | receiving pauses or goes on | kept for the next start |
| `client.remove(consumer)` | the client forgets it | `ConsumerStateError` | `ConsumerStateError` | `ConsumerStateError` |

* `request_stop()` twice before the consumer runs also cancels the handlers at once.
* Only a `run()` counts from its call on: `start()` and `run_until_idle()` begin with their task, and a stop before that
  says nothing to them.
* `stop()` called by one of the consumer's own handlers begins the stop and returns at once, as the stop waits for that
  handler. So does `client.close()`, also when a method of a running outbox relay's store awaits it. Await them there
  directly. Through a task made for the call (`asyncio.gather()`, a task group) it waits for itself, since fanferro cannot
  tell that anyone waits for that task: a handler until the `drain_timeout` cancels it, a store for 30 seconds.
* `pause()` holds until `resume()`, over a restart too. `consumer.health().paused` tells.
* `client.remove()` is for a consumer that is not to run again: a stopped one keeps the client not ready. It leaves
  `client.consumers`, `client.health()` and `client.metrics()`, and a `client.run()` called before does not start it.
  Starting it again makes it count again.
* A stop ends `run()` and `run_until_idle()`, which raise the error that stopped the consumer if there was one.
* A handler that ignores its cancellation is left behind after `cancel_timeout` (`consumer.error`). A later run of the
  consumer does not wait for it, nor count it.
* An application that cancels every task (`asyncio.run()` does at its end) stops its consumers without a drain: their
  handlers are cancelled, unfinished messages go back.

## Outbox relay

`relay.state` is `created`, `running`, `stopping` (until the round in progress ended) or `stopped`.

| Call | `created`, `stopped` | `running` | `stopping` |
| --- | --- | --- | --- |
| `run()`, `client.run(relay)` | runs it | `RuntimeError` | `RuntimeError` |
| `run_once()` | one round | `RuntimeError` | `RuntimeError` |
| `stop()` | a `run()` that has not begun does nothing, a `client.run()` that has not come to it does without it | ends it after its round | nothing more |
| `client.remove(relay)` | the client forgets it | `RuntimeError` | the client forgets it once it ended |

`client.remove()` is for a relay that is not to run again: a stopped one keeps the client not ready. It leaves
`client.relays` and `client.health()`, and a `client.run()` called before does not start it. Running it again makes it
count again.

A relay that is to stop, or whose `run()` or `run_once()` is cancelled, gives its store 30 seconds for each call, or 5 seconds more than twice the store's own `timeout` if
that is longer. Then it cancels the call, reports it (`outbox.store_failed`), gives all calls that are left 5 seconds
together and ends; what it could not mark is published again when the claims run out. A round whose `round_timeout` ran out
in such a call makes it once more, so a stop can take over a minute while the database hangs. (A method that ignores its cancellation holds it up nevertheless.)

A handler cannot run a relay (`RuntimeError`): relays stop after the consumers, which wait for their handlers. Run it beside
the consumers (`client.run()` without arguments runs both), or in a task of its own.

## Client

| Call | Nothing runs | A `client.run()` whose task has not begun | Its consumers start | It runs | It ends |
| --- | --- | --- | --- | --- | --- |
| `client.stop()` | nothing | it starts nothing | no more consumers start; those started stop | stops the consumers, then the relays | the second call cancels handlers and cuts rounds off |
| `client.close()` | closes the client | it starts nothing | as `stop()`, and waits | stops everything, and waits | waits |

* A `client.run()` whose consumers were all stopped one by one goes on until `client.stop()` or a signal.
* `client.stop()` ends the calls of `client.run()`. Consumers and relays that the application runs itself
  (`consumer.run()`, `consumer.start()`, `relay.run()`) end with their own `stop()` or with `client.close()`.
* `client.close()` stops the relays that still run after the consumers, with one more round for what the last handlers
  added, also those of a consumer that was stopped before.
  When whoever waits for it is cancelled, both still stop in this order: a `relay.run()` goes on until the consumers have
  drained.
* `client.close()` may be called by a handler or by an event hook. It ends the client also inside nested
  `async with client` blocks; leaving one of them closes it only when it is the last one open.
