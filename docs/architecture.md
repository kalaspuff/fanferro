# Architecture

fanferro is a Rust core with a Python API on top. This document explains how the pieces fit,
which layer owns what, and the invariants every change must preserve. Read it before changing
anything non-trivial; update it in the same change when you move a responsibility.

## Layers

```text
 Python application code
 ───────────────────────────────────────────────────────────────────────────────────────────
 python/fanferro            Client · Topic/Queue/Subscription · Consumer · Router/matchers
 (asyncio, user objects)    codecs (pydantic, dataclasses, protobuf, msgspec, JSON...)
                            envelopes protocol · middleware · events/logging/hooks
                            OpenTelemetry · idempotency · outbox · testing helpers
 ───────────────────────── PyO3 boundary: fanferro._core (crates/fanferro-py) ─────────────
 crates/fanferro-py         conversions, fork-aware Tokio runtime, asyncio bridge,
                            exception mapping. No business logic.
 ───────────────────────────────────────────────────────────────────────────────────────────
 crates/fanferro-core       envelope/      raw · CloudEvents JSON and protobuf · tomodachi · AWS
 (Tokio, no Python)         transport/     base64 for binary bodies · claim checks (S3,
                                           presigned URLs, SSRF allow-list) · SNS unwrapping
                            publish.rs     send/publish, batches, FIFO dedup, MD5 checks
                            consumer/      pollers · leases · heartbeats · settlement · shutdown
                            provision/     lookup → verify → update/create, drift, policies
                                           (policy_doc: the topics a queue's policy lists,
                                          recent_writes: queue policies read back stale)
                            redrive/       peek, redrive and filtered delete of dead-letter queues
                            events.rs      typed events (filtered, bounded buffer)
                            metrics.rs     lock-free counters, on-demand snapshots
                            backend/       ports: SqsApi · SnsApi · ObjectStoreApi · HttpFetch
                                           · IdentityApi, with two adapters:
                                             aws/    AWS SDK for Rust (AWS, MiniStack...)
                                             memory/ in-process broker for tests
```

**Why this split.** Everything that touches application objects (pydantic models, protobuf classes,
handler functions, OpenTelemetry context) lives in Python, because only Python can do it well.
Everything that is protocol, timing or I/O heavy (SigV4 signing, retries, long polling,
visibility heartbeats, batching, base64/JSON/protobuf envelopes, S3 transfers) lives in Rust:
it is fast, runs on its own threads (heartbeats keep working even if a handler blocks the event
loop), and is testable without Python. See [ADR 0001](adr/0001-rust-core-python-api.md).

## Message pipeline

Publishing (`topic.publish(obj)`):

```text
Python  obj ─ middleware (PublishContext) ─ telemetry injects trace context
        ─ codec ─▶ Payload(data, content_type, type, id, time, source, headers)
        Envelope.wrap ─▶ WireMessage(body bytes, attributes)     [builtin = Rust, custom = Python]
        user attributes merged (fanferro.* is reserved)            ─▶ PreparedMessage (outbox-ready)
Rust    transport: non-text body → base64 + fanferro.encoding
                   size > threshold or limit → S3 + pointer + fanferro.claim-check   (or AWS extended format)
                   size > limit without offloading → MessageTooLargeError (fail fast)
                   (`prepare()` runs these checks too, `Client::check`: an outbox stores nothing they refuse)
        FIFO: group id required, dedup id defaults to the message id (unless content-based)
        SendMessage/Publish (+ batches, partial-failure retries, optional MD5 verification)
```

Consuming (`consumer.run()`):

```text
Rust    pollers: acquire in-flight permits (+ rate limiter) ─▶ ReceiveMessage (long poll)
        lease each message (heartbeats start now) ─▶ MD5 check (opt-in) ─▶ SNS notification unwrap
        ─▶ transport decode (claim-check fetch, base64) ─▶ envelope unwrap (built-in envelopes)
        ─▶ Delivery into a bounded channel
Python  dispatcher: next_batch() ─▶ per-message task (FIFO: sequenced per group)
        envelope unwrap (custom envelopes, in the configured order) ─▶ Message ─▶ attempts check
        router.resolve ─▶ codec decode into the route's type ─▶ middleware ─▶ handler
          (batch route: ─▶ middleware ─▶ join the route's batch ─▶ one handler call per batch,
           in a task of its own; each message's task waits for its outcome)
        success → ack (batched delete)   failure → RetryPolicy/DeadLetterPolicy
Rust    settle loop batches DeleteMessage / ChangeMessageVisibility (ten at once, also while
        earlier calls are in flight; fewer after the linger, or at once when every handler awaits a
        settlement of the batch); DLQ forward / requeue send a copy (original body + attributes +
        fanferro.dead-letter / fanferro.attempt / fanferro.sqs-id)
```

Consuming in AWS Lambda (`fanferro.aws_lambda.sqs_handler`): the event source mapping receives
the messages, so the engine runs in *external* mode (`ConsumerConfig::external`): no pollers and
no heartbeats; `accept_records` converts the event's records (`consumer/records.rs`) into received
messages, leases them and decodes each on its own, exactly as above but only until the invocation's time runs out, and
the Python consumer handles each as soon as it is decoded (`Consumer._run_records`: a FIFO group in order). Settlements that delete a message (ack, dead-letter and requeue after their copy) are
recorded instead of sent (`take_deleted`); visibility changes are sent. The records not deleted
become the response's `batchItemFailures`, and Lambda deletes the others.

## Invariants

These are relied upon across layers; tests cover each of them.

1. **At-least-once, never silently dropped.** A received message is always settled: acked,
   retried (visibility), requeued, dead-lettered, released, or explicitly discarded with an event.
   Dropping a `Delivery` without settling releases the message (Rust `Drop`), unless it was left
   to time out (`auto_ack=False`), the consumer stops with `release_unfinished=False`, or runs in Lambda. `Drop` is
   the safety net, not the path: a message whose task fails unexpectedly is retried with the
   backoff explicitly, and the dispatcher keeps no delivery in a local across awaits.
   A message, a copy or a payload counts as stored only with an answer that says what AWS always
   says (an id, an ETag): one that something on the way gave instead fails the call and is retried
   (`backend/aws/answers.rs`).
2. **Bounded in-flight.** A consumer never holds more than `concurrency + prefetch` unsettled
   messages, plus one batch per extra receive loop when `prefetch` is left at its default
   (`extra_poller_slots`, [ADR 0012](adr/0012-receives-follow-the-backlog.md)); pollers acquire
   one in-flight permit per requested message before calling `ReceiveMessage`. Messages that a handler left unsettled
   (`auto_ack=False`) and Lambda's records do not count. A settlement exchanges the message's permit for one of `max_settling`
   settling permits (default: four times the in-flight limit, at least 20) when it starts, so
   receiving continues during the settlement's round trip and the settlement backlog is bounded
   too. A payload or an SNS certificate that cannot be fetched holds its message's permit for about a minute, so a source that is
   silent is not asked by every message (`transport/silence.rs`,
   [ADR 0028](adr/0028-what-cannot-be-fetched-goes-back-for-an-hour.md)).
3. **Leases are protected until settled.** Heartbeats extend visibility (batched by ten) while a
   message is buffered, processing or waiting for a settling permit, and while a settlement that
   deletes it is in flight (an ack, a dead-letter forward or a requeue, through the send of the
   copy and the delete with its retries), capped at 12 hours after receipt and `max_duration`. An
   extension of such a lease that fails because its receipt handle is no longer valid only stops
   its heartbeats (the delete reached SQS first, or fails too and reports it): it is no
   `lease.lost`. Retries and releases set the visibility themselves and are not extended. An
   extension call that gets no answer within half the heartbeat interval (0.5-10 s) is retried at
   the next tick; the heartbeat loop keeps its calls in flight
   next to its tick, so a slow or stuck call does not delay the extension of other leases. Failed
   extensions that retrying soon cannot fix (throttling, access denied, a deleted queue) back off
   per lease from 1 s up to the heartbeat interval, reported in one `lease.extension_failed` event
   per tick, and per minute while the same error goes on (`consumer/reports.rs`; receives too). A lease whose visibility ran out while it was held (`visible_until` passed when the
   heartbeat loop looks at it, or when its settlement starts) is reported once, as
   `lease.lapsed` and `leases_lapsed`, and still extended: a standard queue keeps accepting the
   old receipt handle after another consumer received the message, so only the time tells.
   A retry or a release of a lease waits until an extension call of it that is in flight ended
   (at most that call's timeout), so that the extension cannot reach SQS after it and hide the
   message for another `extend_by`. A retry or a release whose call (or entry of a batch) may have been applied without an answer that says so
   (a lost connection, a timeout, a server error; not throttling, nor a refusal of its credentials or of the time it was signed at) is not sent again, by the settle
   loop or the AWS SDK: a standard queue takes earlier receipt handles, so the change sent again
   could make the message visible while a consumer that received it since processes it. The
   message comes back when its visibility runs out instead. A change that SQS refused unread is sent again. On a standard queue none is sent, and on any queue no
   copy for a requeue, once the visibility of the message has run out (which the consumer does not know in Lambda): whoever received it since has
   it. One that was extended after that, or by an extension whose answer never came, is hidden then for a whole visibility timeout at least (`EngineInner::hidden_for`), so that another consumer keeps it, unless that one extended it for longer itself. The lease stays tracked until its settlement completed.
4. **Stable message ids.** The fanferro message id is generated once per message and reused on
   retries; FIFO destinations use it as the deduplication id, unless one is given or deduplication is content-based; idempotency keys default to it.
5. **Transport details are invisible to handlers.** Base64, claim checks and SNS wrapping are
   undone before envelopes see the message; `fanferro.*` attributes are hidden from
   `message.attributes` (`message.raw_attributes` has those that decoding did not take off).
6. **Fail fast before the network.** Queue and topic names (AWS naming rules, environment prefix
   included), attribute limits (100, names, numbers, empty values), reserved names, FIFO group ids and size
   limits are validated locally with actionable messages.
7. **No hidden I/O on import.** Importing fanferro does nothing; the client connects lazily or
   on `async with`. Optional libraries (pydantic, protobuf, msgspec) are never
   imported by fanferro unless the application uses them; `opentelemetry-api`, if installed, when a client is created.
8. **Graceful shutdown leaks nothing.** Stopping aborts the long poll in flight and keeps
   messages it releases invisible until SQS ended that poll (or waits for the poll, see
   [ADR 0007](adr/0007-shutdown-and-orphaned-long-polls.md) and [ADR 0008](adr/0008-lean-defaults.md)),
   drains handlers within the policy, releases or abandons what is left, flushes settlements. What SQS does
   not answer is given up after about 10 s and received again, as after a kill, but no copy (dead-letter, requeue) is
   begun that late, nor (outside Lambda) by a handler that outlives the stop: its original could no longer be deleted, or was released.
   A redrive or filtered delete whose caller is cancelled finishes its batch and releases the messages it
   holds in a task of its own, which `client.close()` waits for
   ([ADR 0019](adr/0019-filtered-redrives-hold-what-they-skip.md)).
   `client.stop()` and `close()` reach every `client.run()`, from its call on, and so do a consumer's and a relay's own stops
   their `run()`. A stop ends however it is interrupted: the tasks that clean up have begun when they are made
   (`_begun_task`), and the engine's `close()` is waited for through cancellations
   ([what each call does in each state](reference/life-cycle.md)).
   Outbox relays stop after the consumers (of every run), whose handlers add to the outbox, and mark what their last
   round published before the client closes ([ADR 0025](adr/0025-outbox-relays-run-like-consumers.md)).
9. **Events are cheap when unused.** Rust only builds events of kinds that logging or a hook
   wants (atomic flag check); the buffer is bounded and overflow is reported (`events.dropped`).
10. **Fork safety.** The Tokio runtime is per process; clients, consumers and in-memory brokers
    created before `fork()` refuse to work in the child (`ShutdownError`) instead of corrupting
    connections, waiting for a lock a thread of the parent held, or reporting the parent's state.
    Received messages stay the parent's to settle. Locks the Python layer shares between clients
    are `_fork.ForkSafeLock`s: free in the child. What the binding creates on first use is in cells
    no thread waits for (`once.rs`), and what PyO3 creates in cells of its own is created on import
    (`runtime::prepare`), so a `fork()` meanwhile leaves none half-made. A fork waits until fanferro
    draws no random bytes from aws-lc (`fanferro_core::fork`), whose lock a child would otherwise find
    taken; those of TLS handshakes are out of its reach.
11. **Clean interpreter exit.** An `atexit` hook stops the runtime (detached from the interpreter, bounded wait)
    before the interpreter finalizes, so no Rust thread touches Python during finalization
    (CPython 3.12 kills such threads, which crashes the process). Runtime threads hand results to
    the event loop without attaching to the interpreter at all, except on loops that cannot watch
    file descriptors (see below). Afterwards awaitables raise `ShutdownError`, and no thread can
    start another runtime. A task is never spawned under a lock that dropping it takes: Tokio drops
    a task spawned on a runtime that has shut down on the spot. Tests:
    `tests/unit/test_interpreter_lifecycle.py`.

## Concurrency model

* One Tokio runtime per process (`crates/fanferro-py/src/runtime.rs`), 2-4 worker threads by
  default (`FANFERRO_WORKER_THREADS`). An awaitable is an asyncio future (`RustFuture`) driven by
  one Tokio task; cancelling it aborts the task, which drops the Rust future at its next await
  point. Outcomes are converted into Python objects on the event loop's thread, in batches: a
  finished task queues its outcome on the bridge of its loop, and the first outcome of a batch
  wakes the loop by writing a byte to a socket the loop watches (`loop.add_reader`), so runtime
  threads never wait for the GIL (nor hold up a garbage collection on free-threaded builds). Loops that cannot watch file descriptors (the proactor loop on
  Windows) get one `call_soon_threadsafe` per batch from a blocking task instead
  ([ADR 0009](adr/0009-results-reach-asyncio-in-batches.md)). Settlements (`delivery.ack()`,
  `nack()`...) run as tasks the engine tracks (`close()` waits for them; cancelling their
  awaitable does not stop a started delete).
* Nothing relies on the GIL for exclusion ([ADR 0023](adr/0023-free-threaded-cpython.md)): clients of
  several event loops in threads share the runtime, module-level caches and what the application
  hands to each (a memory broker, an in-memory store, a meter provider), which are locked or written
  once. The rules for locks in the binding are in `crates/fanferro-py/src/lib.rs`. Everything else of a
  client is touched by its event loop's thread only.
* Per consumer engine: `pollers` receive loops (plus up to `max_pollers - pollers` extra ones
  while receives come back full, see ADR 0012), one heartbeat loop, one settle loop and one
  decode task per received batch (decoded and unwrapped concurrently, handed out together and in
  order). Lease state is in a `parking_lot` mutex that is never held across an `.await`. An ack
  queues its delete synchronously when a settling permit is free, so acks reach the settle loop in
  the order they were requested; queueing wakes the loop only when it can then send something
  sooner (the first pending settlement, a full batch, an urgent or awaited settlement). The loop
  sends full batches while earlier calls are in flight and finishes each lease when its batch call
  returns.
* Per Python consumer: one dispatcher task, one task per message (or per FIFO group), a
  semaphore of `concurrency` permits held while decoding, middleware and the handler run; the
  task settles the message after giving its permit back. Automatic acks are not awaited (except with `delete_offloaded_payloads=True`): the
  engine deletes the message in the background (`message.ack_failed` events report failures).
  A FIFO group's task awaits them (`strict_ordering`): its next message starts once the delete
  is confirmed, and a settlement that failed hands the group's later messages back.
  A message of a batch route gives its permit back when it joins its route's batch
  (`consumer._Batcher`); the batch's task takes one permit for the handler call and hands each
  message's task its outcome, which settles the message as above. Its lease (in-flight permit,
  heartbeats) is held until then, so `concurrency + prefetch` bounds the messages being
  collected too.
* Events flow Rust → Python through a bounded channel drained by an event pump task (started
  while a consumer runs or the client is entered) or synchronously after operations. The pump
  is stopped by waking its pending wait, not by cancelling it, so events that wait already took
  are still dispatched.

## Extension points

| Extension | How | Where |
| --- | --- | --- |
| Message formats | implement `Codec` (Python protocol) | `python/fanferro/codecs/_base.py` |
| Wire layouts | implement `Envelope` (Python protocol) or add a Rust envelope | `python/fanferro/envelopes/__init__.py`, `crates/fanferro-core/src/envelope/` |
| Behaviour around publishing/handling | publish/consume middleware | `python/fanferro/middleware.py` |
| Observability | event hooks, `LoggingConfig`, OpenTelemetry providers | `python/fanferro/events.py`, `telemetry.py` |
| Failure decisions | `RetryPolicy(classify=...)`, handler actions, `Fallback` | `policies.py`, `actions.py`, `provisioning.py` |
| Idempotency/outbox storage | implement `IdempotencyStore` / `OutboxStore` (check it with `fanferro.testing.check_outbox_store`) | `idempotency.py`, `outbox.py` |
| New AWS operations | extend a backend trait + both adapters | `crates/fanferro-core/src/backend/` |

## Where things live

| Concern | Rust | Python |
| --- | --- | --- |
| Errors | `error.rs` (classification) | `errors.py` (hierarchy re-export + Python-only errors) |
| Configuration | serde structs next to their module | dataclasses with `to_core()` |
| Events | `events.rs` (`EventKind`) | `events.py` (`EventKind`, must match) |
| Reserved attributes | `types/reserved.rs` | `messages.py` hides `fanferro.*` |
| Tests | `#[cfg(test)]` modules, `tests/aws_emulator.rs` | `tests/unit`, `tests/integration`, `tests/e2e` |

The rules for keeping these in sync are in [AGENTS.md](../AGENTS.md) and enforced by
`scripts/check_consistency.py`.
