# 0025: Outbox relays run and are watched like consumers

Status: Accepted

## Context

An outbox relay was a coroutine that the application had to look after. `client.run()` refused a process
without consumers, so a relay-only process wrote its own signal handling, and a relay beside consumers was a
task that nobody watched. A round lasted for as long as AWS or the database gave no answer, longer than the lease
of its claims, so that other relays sent the same records. Nothing but the log told that a relay did not
publish. Applications wrote supervisors around it: restarts, timeouts, back-off and a health check (#473).

## Decision

* `client.run()` runs the relays of the client beside its consumers, or alone. They stop after the
  consumers have drained, with one more round, since handlers add to the outbox, and each marks what it
  published before `run()` returns. A second signal cuts the rounds off. `client.close()` waits for relays as it does for consumers.
* A client may have several runs side by side: an application starts its consumer in one task and its relay in
  another without thinking of it, and signals reached each of them anyway. `stop()` and `close()` go through all
  of them, and a relay waits for the consumers that are stopped with it in other runs too. Refusing the second
  run would have turned that into an error at start and gained nothing.
* `run()` counts from its call, not from when its task begins: it is a plain function that notes the run and
  returns the coroutine (marked with `inspect.markcoroutinefunction`), so that a `stop()` in between is not lost.
  An `async with client.running():` would have been a second way to run that leaves the first one with the gap.
* A round ends within `round_timeout`, below the lease. What was published is marked, the rest released
  without counting an attempt. Marking has no limit while the relay runs: giving up a mark would publish the
  records again. Once it is to stop, each call of the store has 30 seconds, or 5 more than twice the store's `timeout`.
* Nothing but a stop ends a relay. While nothing works it tries again, at most 10 seconds apart. With
  `max_store_failures` it ends with the error of its store, as `max_receive_failures` ends a consumer.
* A destination that does not work must not hold up the others: it is tried with few records, and the relay
  looks past the rest. Which records those are, and what waits, is known to the relay alone: the store
  protocol has no methods for it, so that a store stays short enough to copy from the guide.
* `OutboxRelay.health()` keeps to [ADR 0020](0020-liveness-is-what-a-restart-can-fix.md): not live when a
  round is stuck or the relay gave up, not ready while it cannot publish. The age of the oldest record that
  waits comes from the message ids, which carry their time (UUIDv7).

## Consequences

* A process needs `async with client: await client.run()` and no code of its own for a relay.
* `client.run()` without arguments runs relays that an application used to run itself, in a task of its own.
  Such a relay is refused with an error that says so. A relay used only through `run_once()` is not run, and
  `run_once()` is refused while the relay runs: its store gets one call at a time.
* Relays with different stores need names of their own to run in one client: a relay with the name of one that
  runs hides it in health and metrics. A relay that ended is not run again beside a later one in its place.
* A record that by itself needs longer than `round_timeout` is not published until that is raised.
* A database that hangs while the relay marks records holds it up until the driver gives up; its liveness
  fails after a minute. Only a stop ends the call. Set a timeout in the driver.
* A relay forgets what it knows of destinations and failed records when its process ends.
