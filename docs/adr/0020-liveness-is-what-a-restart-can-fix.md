# 0020: Liveness is what a restart can fix

Status: Accepted

## Context

`client.health().healthy()` was documented as the liveness verdict, and `fanferro.health` now serves
it to probes that kill the container. It was false for every consumer that had received nothing for
60 seconds, whatever the reason, and for consumers not started yet or stopped on request:

* during a throttling episode or an outage of SQS, every worker would have been killed over and
  over, which adds calls (connecting, provisioning) at the worst time and drops what handlers do;
* a probe during provisioning, or during a graceful shutdown with one consumer already stopped,
  would have cut both short.

## Decision

* **Live** (`healthy()`, reasons in `problems()`) is false only when a restart may help: the event
  loop or the dispatcher is stuck, receives hang (no answer, not even an error, for
  `max_receive_gap`), they fail with an error that is not retryable, or the consumer stopped by
  itself (a failed start included, which a process that runs consumers in a background task may
  outlive). Restarting does not bring back a deleted queue, but it does reload credentials, and a
  crash loop is what operators notice.
* **Ready** (`ready()`, reasons in `not_ready()`) is false whenever the client does not do its
  work: not started or connected, provisioning, paused, stopping, backing off, or failing its very
  first receive, so that a rollout stops at a wrong queue or permission. Everything that is not
  live is not ready either.
* The error classes decide (`retryable`), as for retries and `max_receive_failures`.
* The probe server and the file are touched and answered on the event loop, so that a blocked loop
  fails them without a thread to watch it.

## Consequences

* A worker that SQS throttles for hours stays up and shows as not ready. Alert on readiness, or on
  the `receive.failed` event, not on restarts.
* A consumer that the application stopped keeps the client not ready: a restart, a shutdown and a stop for good look
  alike, and guessing would report ready in the middle of a shutdown. `client.remove(consumer)` says that it is for good. The same
  holds for an outbox relay.
* A network that accepts connections and never answers looks like a stuck consumer until the first
  receive times out: 35 s for a wait time of 20 s, which is why receive loops have a receive tried only
  once then, not five times as the AWS SDK would (three minutes).
