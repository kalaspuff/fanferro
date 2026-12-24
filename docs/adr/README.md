# Architecture decision records

Short records of decisions that shape fanferro. Add one (next number, `NNNN-title.md`) when a
change alters a layer boundary, a wire format, a default with behavioural impact, or a guarantee.
Status values: Accepted, Superseded by NNNN, Deprecated.

| ADR | Decision |
| --- | --- |
| [0001](0001-rust-core-python-api.md) | Rust core for protocol, timing and I/O; Python for application objects |
| [0002](0002-cloudevents-default-envelope.md) | CloudEvents 1.0 (JSON) as the default envelope (default superseded by 0008) |
| [0003](0003-claim-checks-in-the-transport-layer.md) | Claim checks and base64 live in the transport layer, below envelopes |
| [0004](0004-events-pulled-from-the-core.md) | Core events are pulled into Python, never pushed from Rust threads |
| [0005](0005-in-memory-backend.md) | An in-memory backend implements the same ports as AWS |
| [0006](0006-ministack-for-end-to-end-tests.md) | MiniStack as the end-to-end test target |
| [0007](0007-shutdown-and-orphaned-long-polls.md) | Shutdown waits for the last long poll by default (default superseded by 0008) |
| [0008](0008-lean-defaults.md) | Lean defaults: raw messages, opt-in CloudEvents and MD5 checks, immediate stop |
| [0009](0009-results-reach-asyncio-in-batches.md) | Results of Rust futures reach asyncio in batches, without runtime threads taking the GIL |
| [0010](0010-payload-keys-include-the-body-hash.md) | Offloaded payload keys include the body's hash (amends 0003) |
| [0011](0011-real-aws-is-the-reference.md) | Real AWS is the reference for the in-memory broker and the error mapping (amends 0005, 0006) |
| [0012](0012-receives-follow-the-backlog.md) | Receives in flight follow the backlog: extra receive loops while receives come back full |
| [0013](0013-tomodachi-envelopes.md) | Envelopes of tomodachi services: opt-in, in Rust, destination-aware wrapping, the topic as the message type |
| [0014](0014-aws-service-notifications.md) | Notifications of AWS services (S3 events, SES email) are recognised and typed by default |
| [0015](0015-eventbridge-events-are-an-envelope.md) | EventBridge events are unwrapped like an envelope: the detail is the body, the type follows the source |
| [0016](0016-metadata-protobuf-envelope.md) | A metadata protobuf envelope for tomodachi services with envelopes of their own: the name is a setting, correlation ids are headers |
| [0017](0017-batch-routes.md) | Batch routes collect decoded messages in Python, per route, after middleware; each message keeps its lease and is settled on its own |
| [0018](0018-timedeltas-are-iso-8601-durations.md) | Timedeltas are written as ISO 8601 durations, exact to the microsecond, as pydantic and msgspec write them; seconds are still read |
| [0019](0019-filtered-redrives-hold-what-they-skip.md) | Filtered redrives and deletes hold every message they skip until they end, in a task of their own |
| [0020](0020-liveness-is-what-a-restart-can-fix.md) | Liveness fails only for what a restart can fix; readiness for everything that keeps a consumer from working |
| [0021](0021-outbox-claims-are-leases.md) | Outbox claims are leases that cover the FIFO group, and `check_outbox_store` holds stores to it |
| [0022](0022-the-memory-broker-enforces-resource-policies.md) | The memory broker evaluates queue and topic policies for SNS deliveries and between accounts; a client acts as its `account_id` |
| [0023](0023-free-threaded-cpython.md) | Free-threaded CPython has builds of its own; a client still belongs to one event loop, on every build |
| [0024](0024-one-statement-for-the-topics-of-a-queue.md) | One statement of a queue's policy lists the topics fanferro allows; everything goes by topic, not by statement |
| [0025](0025-outbox-relays-run-like-consumers.md) | `client.run()` runs outbox relays beside consumers; rounds end within a limit, and only a stop, or a store that keeps failing if asked, ends a relay |
| [0026](0026-credentials-are-renewed-ahead-by-no-call.md) | Temporary credentials are renewed 15 minutes ahead in a task that no call waits for; an outage of their source is not the calls' while they are valid |
| [0027](0027-prepare-refuses-what-its-client-would.md) | `prepare()` refuses what `publish()` of the same client would refuse before it calls AWS, size included; the relay's client needs the same `large_payloads=` |
| [0028](0028-what-cannot-be-fetched-goes-back-for-an-hour.md) | A message whose payload or SNS certificate cannot be fetched for now goes back to its queue, for about an hour in all; a source that is silent is not asked by every message |
