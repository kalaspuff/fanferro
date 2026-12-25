# Performance

Per message, everything that needs no Python objects runs in Rust: request signing, HTTP, the SQS
and SNS protocols, built-in envelopes, base64, leases and batching. The event loop is left with
codecs, routing and your handlers.

## What to choose

* **Publish in batches when you have several messages.** `send_batch()` and `publish_batch()` take
  a fifth of the CPU of single sends over HTTP, or less, and a tenth of the calls. Next best are
  concurrent sends, which overlap their round trips; `await queue.send(...)` in a loop waits out a
  whole round trip for each message.
* **Give an I/O-bound consumer concurrency, and leave the receive loops alone.** A receive returns at
  most ten messages, so one receive at a time caps a consumer at ten messages per round trip to
  SQS, whatever its `concurrency`. By default more receives run while a backlog lasts (the second
  table).
* **Subscribe queues with raw message delivery** (the default) unless you need the SNS notification:
  unwrapping one and checking its signature, since 0.11.0, costs 20 to 30 µs. That runs on the runtime's
  threads, so throughput hardly changes.
* **Offload payloads only when they are large.** Each one adds a round trip to S3 on both sides, and
  hashing it takes about half a millisecond of CPU per MB.

## Numbers

<!-- numbers: written by scripts/performance_page.py -->

fanferro 0.14.0 from PyPI, 2026-12-25: medians of 10 runs on
Python 3.14.8, Linux aarch64 (4 CPUs, a VM on Apple silicon), MiniStack 1.6.4.

| Scenario | CPU per message, in-memory broker | CPU per message, MiniStack over HTTP | Messages per second, in-memory broker |
| --- | ---: | ---: | ---: |
| `publish`: `await queue.send(...)`, one after another | 61 µs | 110 µs | 14,000 |
| `publish-concurrent`: 64 sends at a time | 28 µs | 110 µs | 54,000 |
| `publish-batch-10`: `send_batch()` of 10 messages | 15 µs | 22 µs | 61,000 |
| `publish-batch-100`: `send_batch()` of 100 messages | 10 µs | 17 µs | 99,000 |
| `consume`: handler taking `fanferro.Message`, concurrency 100 | 22 µs | 37 µs | 78,000 |
| `consume-typed`: body decoded into a dataclass | 24 µs | 40 µs | 66,000 |
| `consume --sns`: SNS notifications, without raw message delivery | 43 µs | - | 89,000 |
| `publish --offload`: 1 MB bodies, stored in S3 | 1,100 µs | 770 µs | 880 |
| `consume --offload`: 1 MB bodies, read from S3 | 490 µs | 990 µs | 7,100 |

| Receive loops, 15 ms per call to SQS | Messages per second |
| --- | ---: |
| one at a time (`max_pollers=1`) | 423 |
| default (extra loops while receives come back full) | 1,810 |
| `pollers=4` (four always running) | 1,860 |

<!-- /numbers -->

The body is a small JSON object unless the row says otherwise, and the handler is empty. CPU is that of
the whole process: the event loop and the Rust threads. The in-memory broker answers at once, so its
columns are fanferro's own cost and the broker's; over HTTP the CPU adds signing and the SQS protocol.
MiniStack is an emulator written in Python, so its throughput says nothing about SQS and is left out.

In the second table a proxy in front of MiniStack adds 15 ms to every call, like a round trip to SQS from
inside its region. The handlers wait 50 ms with `concurrency=100`, so at most 2,000 messages per second are
possible, and 3,000 messages are queued (`consume-io`).

Compare versions only by numbers measured in turns: the same release differs by up to a third from one day to the
next, as the virtual machine does. Measured that way, 0.14.0 costs what 0.13.0 does, within 5 % in every row. Only `idempotent()`,
which the tables leave out, takes about 3 µs more CPU per message (25 instead of 22 µs with a store in memory and an empty
handler, 17 µs without it): a store that hangs, or a stop, no longer loses the mark of a handled message.

Versions 0.9.0 to 0.12.0 hash a payload twice when they read it from S3: measured in turns with 0.13.0, which
does so once, 0.12.0 took about 1,800 µs of CPU to read 1 MB over HTTP, and 0.13.0 1,400 µs.

## What keeps the cost down

* **Full batches, overlapping.** Pollers receive full batches of ten and prefetch the next one
  while handlers run; while receives come back full, more receives run at once. Acks and visibility
  changes go out ten per call, also while earlier calls are in flight, and heartbeats extend ten
  leases per call. `send_batch()` and `publish_batch()` keep up to eight calls in flight; to FIFO queues
  and topics, the messages of one group stay in order, one call after another.
* **Acks do not hold handler slots.** A handler's slot goes to the next message as soon as it
  returns, while the delete is batched with others.
* **Little Python per message.** Built-in envelopes are unwrapped in Rust while a batch is decoded, and
  dataclass converters are compiled once per type. Publishing one message runs about 7 µs of
  fanferro's Python (encoding with the codec, the envelope, telemetry checks and the result), of which about
  1 µs, since 0.11.0, refuses text that UTF-8 cannot encode with an error that says where it is.
* **Results reach asyncio in batches** ([ADR 0009](adr/0009-results-reach-asyncio-in-batches.md)). Most of
  a sequential `send()`'s CPU is the round trip of its awaitable to the Rust runtime and back: about
  35 µs for one at a time, but 2.4 µs each for a hundred at once, which share it. (With
  `pyo3-async-runtimes`, up to 0.3.0, they cost 62 and 51 µs.)
* **Lean defaults.** Raw bodies with few attributes, no MD5 digests on top of TLS, events built only
  for kinds that something logs or hooks, no span or metric work without an OpenTelemetry SDK, and
  no propagation work without an active span: `opentelemetry-api` installed without an SDK costs
  about 0.6 µs per message published ([ADR 0008](adr/0008-lean-defaults.md)).

## Run it yourself

[`scripts/performance_page.py`](../scripts/performance_page.py) measures a release from PyPI and writes the
tables above, in about four minutes. With `--against` it measures other versions or wheels in turns with it
and prints them side by side, which takes as long again for each. It rewrites the tables then too, unless `--only` picks
scenarios:

```bash
uv run --no-project scripts/performance_page.py 0.13.0 --machine "4 CPUs, a VM on Apple silicon"
uv run --no-project scripts/performance_page.py 0.13.0 --against 0.12.0 --only consume-typed
```

It runs [`scripts/benchmark.py`](../scripts/benchmark.py), which also measures the source tree. Start
MiniStack with `uv run ministack` for the last two:

```bash
uv run python scripts/benchmark.py --repeat 5                                        # in-memory broker
uv run python scripts/benchmark.py --endpoint http://localhost:4566 -n 2000 --repeat 3  # MiniStack
uv run python scripts/benchmark.py --endpoint http://localhost:4566 --latency 0.015 -n 3000 --scenarios consume-io
```

`-o NAME=JSON` passes a consumer option to the consume scenarios (`-o max_pollers=1`). Each
scenario runs with the default `Telemetry()` (with `opentelemetry-api` installed, as with
`fanferro[all]`, and no SDK configured) and with `Telemetry.disabled()`, so that the cost of the
default configuration stays visible; `--telemetry default` or `--telemetry disabled` runs one.
`--sns` publishes through a topic without raw message delivery. `--body-size BYTES` sends text bodies of
that size instead of the small JSON object, and `--offload` stores every payload in S3; run them with a
few messages, and without `consume-typed`, which needs the JSON object:
`--body-size 4000000 --offload -n 40 --scenarios publish,consume`.

From the source tree, `uv run` builds and measures the editable install, with Cargo's `editable` profile
(`Cargo.toml`): optimized like the `release` profile (opt-level 3, no LTO) and as fast. The
published wheels' `dist` profile (fat LTO, one codegen unit) takes about 5 % less CPU. For `perf` and
`gdb`, the editable build keeps its symbols. For file and line numbers too, rebuild it with line tables:
`CARGO_PROFILE_EDITABLE_DEBUG=line-tables-only uv sync --reinstall-package fanferro`.
