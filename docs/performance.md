# Performance

Per message, everything that needs no Python objects runs in Rust: request signing, HTTP, the SQS
and SNS protocols, built-in envelopes, base64, leases and batching. The event loop is left with
codecs, routing and your handlers.

## Numbers

<!-- numbers: written by scripts/performance_page.py -->

fanferro 0.12.0 from PyPI, 2026-12-23: medians of 10 runs on
Python 3.14.8, Linux aarch64 (4 CPUs, a VM on Apple silicon), MiniStack 1.6.4.

| Scenario | CPU per message, in-memory broker | CPU per message, MiniStack over HTTP | Messages per second, in-memory broker |
| --- | ---: | ---: | ---: |
| `publish`: `await queue.send(...)`, one after another | 65 µs | 150 µs | 13,000 |
| `publish-concurrent`: 64 sends at a time | 27 µs | 140 µs | 54,000 |
| `publish-batch-10`: `send_batch()` of 10 messages | 17 µs | 26 µs | 56,000 |
| `publish-batch-100`: `send_batch()` of 100 messages | 12 µs | 19 µs | 84,000 |
| `consume`: handler taking `fanferro.Message`, concurrency 100 | 20 µs | 43 µs | 81,000 |
| `consume-typed`: body decoded into a dataclass | 22 µs | 48 µs | 65,000 |
| `consume --sns`: SNS notifications, without raw message delivery | 46 µs | - | 84,000 |
| `publish --offload`: 1 MB bodies, stored in S3 | 1,200 µs | 930 µs | 800 |
| `consume --offload`: 1 MB bodies, read from S3 | 530 µs | 1,600 µs | 6,500 |

| Receive loops, 15 ms per call to SQS | Messages per second |
| --- | ---: |
| one at a time (`max_pollers=1`) | 390 |
| default (extra loops while receives come back full) | 1,800 |
| `pollers=4` (four always running) | 1,900 |

<!-- /numbers -->

[`scripts/benchmark.py`](../scripts/benchmark.py), medians of ten runs: fanferro 0.4.0, Python
3.14, Linux aarch64 (10 cores, a VM on Apple silicon), a small JSON body, an empty handler. CPU is
that of the whole process: the event loop and the Rust threads. The in-memory broker answers at
once, so its columns are fanferro's own cost; over HTTP the CPU adds signing and the SQS protocol,
while the elapsed time is MiniStack's (an emulator written in Python). Against SQS, round trips of
a few milliseconds dominate, and batches, prefetch and concurrency overlap them.

Round trips to SQS cap a consumer that receives one batch at a time. With a proxy that adds 15 ms
to every call in front of MiniStack (`--latency 0.015`), `consume-io` (handlers that wait 50 ms,
`concurrency=100`: at most 2,000 messages per second, 3,000 messages queued) reached:

| Receive loops | Messages per second |
| --- | ---: |
| one at a time (`max_pollers=1`, the earlier behaviour) | 451 |
| default (extra loops while receives come back full) | 1,856 |
| `pollers=4` (four always running) | 1,880 |

## What keeps the cost down

* **Full batches, overlapping.** Pollers receive full batches of ten and prefetch the next one
  while handlers run; while receives come back full, more receives run at once. Acks and visibility changes go out ten per call, also while earlier calls are
  in flight, and heartbeats extend ten leases per call. `send_batch()` and `publish_batch()` keep
  up to eight calls in flight (standard queues and topics).
* **Acks do not hold handler slots.** A handler's slot goes to the next message as soon as it
  returns, while the delete is batched with others.
* **Little Python per message.** Built-in envelopes are unwrapped in Rust while a batch is decoded,
  dataclass converters are compiled once per type, and a trivial awaitable costs about 14 µs of CPU
  instead of 75 µs with `pyo3-async-runtimes`
  ([ADR 0009](adr/0009-results-reach-asyncio-in-batches.md)). Publishing one message runs about
  7 µs of fanferro's Python (encoding with the codec, the envelope, telemetry checks and the
  result): most of a sequential `send()`'s CPU is the awaitable's round trip to the Rust runtime,
  which `send_batch()` and concurrent sends share between messages.
* **Lean defaults.** Raw bodies with few attributes, no MD5 digests on top of TLS, events built only
  for kinds that something logs or hooks, no span or metric work without an OpenTelemetry SDK, and
  no propagation work without an active span: `opentelemetry-api` installed without an SDK costs
  well under a microsecond per message ([ADR 0008](adr/0008-lean-defaults.md)).

## Run it yourself

```bash
uv run python scripts/benchmark.py --repeat 5                                        # in-memory broker
uv run python scripts/benchmark.py --endpoint http://localhost:4566 -n 2000 --repeat 3  # MiniStack
uv run python scripts/benchmark.py --endpoint http://localhost:4566 --latency 0.015 -n 3000 --scenarios consume-io
```

`-o NAME=JSON` passes a consumer option to the consume scenarios (`-o max_pollers=1`). Each
scenario runs with the default `Telemetry()` (with `opentelemetry-api` installed, as with
`fanferro[all]`, and no SDK configured) and with `Telemetry.disabled()`, so that the cost of the
default configuration stays visible; `--telemetry default` or `--telemetry disabled` runs one.
`--body-size BYTES` sends text bodies of that size instead of the small JSON object, and `--offload`
stores every payload in S3; run them with a few messages (`--body-size 4000000 --offload -n 40`).

Start MiniStack with `uv run ministack` first.

Run from the source tree, the benchmark measures the editable install that `uv run` builds, with
Cargo's `editable` profile (`Cargo.toml`). It optimizes like the `release` profile (opt-level 3, no
LTO), so the numbers match a release-profile build. The published wheels' `dist` profile (fat LTO,
one codegen unit) optimizes further. For `perf` and `gdb`, the editable build keeps its
symbols. For file and line numbers too, rebuild it with line tables:
`CARGO_PROFILE_EDITABLE_DEBUG=line-tables-only uv sync --reinstall-package fanferro`.
