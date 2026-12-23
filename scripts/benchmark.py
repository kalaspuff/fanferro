"""Publishing and consuming throughput, per message: wall time and CPU time of this process.

    uv run python scripts/benchmark.py                        # in-memory broker
    uv run python scripts/benchmark.py --endpoint http://127.0.0.1:4566 -n 2000   # MiniStack
    uv run python scripts/benchmark.py --endpoint http://127.0.0.1:4566 --latency 0.015 --scenarios consume-io
    uv run python scripts/benchmark.py --body-size 4000000 --offload -n 50 --scenarios publish,consume
    uv run python scripts/benchmark.py --sns --scenarios publish,consume     # SNS notifications

CPU time is the whole process (the event loop and the Rust runtime's threads), so it shows what
fanferro costs per message even when the broker is the bottleneck of the wall time. Each scenario
uses a queue of its own; consumers handle messages with an empty handler, except in ``consume-io``,
whose handlers wait 50 ms (I/O-bound, ``concurrency=100``: at most 2,000 messages per second).
``--latency`` puts a proxy in front of the endpoint that delays every call, like the round trip
to SQS from inside its region (about 15 ms), which local endpoints do not have. Results vary
between runs: compare the best of a few (``--repeat``), on the same machine. ``--body-size`` sends
larger text bodies, and ``--offload`` stores every payload in S3 (a bucket of its own per run).
``--sns`` publishes to a topic whose subscription delivers to the queue without raw delivery:
consumers then unwrap SNS notifications and, on the memory broker, verify their signatures (about
25 µs of CPU each, on the runtime's threads); MiniStack does not sign them, so its clients don't
verify. The memory broker signs each publish (about 0.9 ms of RSA: the publish scenarios with
``--sns`` measure the broker more than fanferro). Each row reports the peak resident memory of
the process so far, which earlier rows' scenarios may have set: to compare a scenario's own peak,
run it alone (one ``--scenarios`` entry, one ``--telemetry``, ``--repeat 1``).

Each scenario runs with the default telemetry (``Telemetry()``: with ``opentelemetry-api``
installed, as with ``fanferro[all]``, and no SDK configured) and with ``Telemetry.disabled()``
(``--telemetry`` picks one), so that the cost of the default configuration stays visible.
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import http.client
import http.server
import json
import sys
import threading
import time
import urllib.parse
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import fanferro
from fanferro import testing

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

type Destination = fanferro.Queue | fanferro.Topic

BODY = {"order_id": 1, "total": 12.5, "customer": "c-123", "items": [{"sku": "a", "qty": 2}, {"sku": "b", "qty": 1}]}


@dataclass(frozen=True)
class Order:
    """The body above as a dataclass (typed consumers decode into it)."""

    order_id: int
    total: float
    customer: str
    items: list[dict[str, Any]]


@dataclass(frozen=True)
class Result:
    scenario: str
    messages: int
    wall: float
    cpu: float
    telemetry: str = "default"
    peak_rss: float | None = None

    def row(self) -> dict[str, Any]:
        return {
            "scenario": self.scenario,
            "telemetry": self.telemetry,
            "messages": self.messages,
            "messages_per_second": round(self.messages / self.wall),
            "wall_us_per_message": round(self.wall / self.messages * 1e6, 1),
            "cpu_us_per_message": round(self.cpu / self.messages * 1e6, 1),
            "peak_rss_mib": None if self.peak_rss is None else round(self.peak_rss, 1),
        }


async def measure(scenario: str, messages: int, work: Callable[[], Awaitable[None]]) -> Result:
    cpu, wall = time.process_time(), time.perf_counter()
    await work()
    return Result(scenario, messages, time.perf_counter() - wall, time.process_time() - cpu, peak_rss=peak_rss_mib())


def peak_rss_mib() -> float | None:
    """The peak resident memory of this process so far, in MiB (None on Windows)."""
    try:
        import resource
    except ImportError:
        return None
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / 1024 / (1024 if sys.platform == "darwin" else 1)  # KiB on Linux, bytes on macOS


def sized_body(size: int) -> bytes:
    """A text body of ``size`` bytes, JSON-like and with some non-ASCII characters (as the
    SQS-safe text check sees real documents), sent as ``bytes`` with the raw envelope."""
    unit = '{"name": "Åsa Öberg", "note": "plain ASCII text follows"}\n'.encode() + b"x" * 200 + b"\n"
    return (unit * (size // len(unit) + 1))[:size]


async def publish(destination: Destination, messages: int, body: Any) -> None:
    for _ in range(messages):
        await destination.publish(body)


async def publish_concurrently(destination: Destination, messages: int, body: Any, concurrency: int = 64) -> None:
    limit = asyncio.Semaphore(concurrency)

    async def one() -> None:
        async with limit:
            await destination.publish(body)

    await asyncio.gather(*(one() for _ in range(messages)))


async def publish_batches(destination: Destination, messages: int, body: Any, size: int) -> None:
    for start in range(0, messages, size):
        await destination.publish_batch([body] * min(size, messages - start))


async def fill(destination: Destination, messages: int, body: Any) -> None:
    # Batches of 10 at most: large bodies do not fit more in one call anyway.
    calls = [destination.publish_batch([body] * min(10, messages - start)) for start in range(0, messages, 10)]
    for start in range(0, len(calls), 8):
        await asyncio.gather(*calls[start : start + 8])


class _DelayingProxy(http.server.BaseHTTPRequestHandler):
    """Forwards every request to ``target`` after ``delay`` seconds (keep-alive, no Nagle delays)."""

    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True
    wbufsize = -1
    target: tuple[str, int] = ("127.0.0.1", 4566)
    delay = 0.0

    def setup(self) -> None:
        super().setup()
        self.upstream = http.client.HTTPConnection(*self.target)

    def finish(self) -> None:
        self.upstream.close()
        super().finish()

    def do_POST(self) -> None:
        self._forward()

    def do_GET(self) -> None:
        self._forward()

    def do_PUT(self) -> None:
        self._forward()

    def do_DELETE(self) -> None:
        self._forward()

    def do_HEAD(self) -> None:
        self._forward()

    def _forward(self) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else None
        time.sleep(self.delay)
        headers = {key: value for key, value in self.headers.items() if key.lower() != "connection"}
        self.upstream.request(self.command, self.path, body=body, headers=headers)
        response = self.upstream.getresponse()
        data = response.read()
        self.send_response(response.status)
        for key, value in response.getheaders():
            if key.lower() not in ("connection", "transfer-encoding", "content-length"):
                self.send_header(key, value)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def log_message(self, format: str, *args: Any) -> None:
        pass


def start_proxy(endpoint: str, delay: float) -> str:
    """Starts a proxy in front of ``endpoint`` that delays every call by ``delay``; returns its URL."""
    parsed = urllib.parse.urlsplit(endpoint)
    handler = type(
        "Proxy", (_DelayingProxy,), {"target": (parsed.hostname or "127.0.0.1", parsed.port or 80), "delay": delay}
    )
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{server.server_address[1]}"


async def consume(
    client: fanferro.Client,
    queue: fanferro.Queue,
    destination: Destination,
    messages: int,
    *,
    typed: bool,
    io: bool = False,
    body: Any = BODY,
    options: dict[str, Any] | None = None,
) -> Result:
    await fill(destination, messages, body)
    done = asyncio.Event()
    handled = 0

    def count() -> None:
        nonlocal handled
        handled += 1
        if handled >= messages:
            done.set()

    async def handle_message(message: fanferro.Message[Any]) -> None:
        if io:
            await asyncio.sleep(0.05)
        count()

    async def handle_order(order: Order) -> None:
        count()

    handler = handle_order if typed else handle_message
    consumer_options: dict[str, Any] = {"concurrency": 100, "wait_time": 1} | (options or {})
    consumer = client.consumer(queue, handler, **consumer_options)
    scenario = "consume-typed" if typed else "consume-io" if io else "consume"

    async def work() -> None:
        await consumer.start()
        await asyncio.wait_for(done.wait(), timeout=600)

    try:
        return await measure(scenario, messages, work)
    finally:
        await consumer.stop()


SCENARIOS = (
    "publish",
    "publish-concurrent",
    "publish-batch-10",
    "publish-batch-100",
    "consume",
    "consume-typed",
    "consume-io",
)


TELEMETRY = {"default": fanferro.Telemetry, "disabled": fanferro.Telemetry.disabled}


async def run(
    scenario: str,
    messages: int,
    endpoint: str | None,
    options: dict[str, Any] | None = None,
    telemetry: str = "default",
    *,
    body_size: int | None = None,
    offload: bool = False,
    sns: bool = False,
) -> Result:
    result = await _run(
        scenario, messages, endpoint, options, TELEMETRY[telemetry](), body_size=body_size, offload=offload, sns=sns
    )
    return dataclasses.replace(result, telemetry=telemetry)


async def _run(
    scenario: str,
    messages: int,
    endpoint: str | None,
    options: dict[str, Any] | None,
    telemetry: fanferro.Telemetry,
    *,
    body_size: int | None,
    offload: bool,
    sns: bool,
) -> Result:
    quiet = fanferro.LoggingConfig(enabled=False)  # e.g. warnings about the missing dead-letter queue
    bucket = f"benchmark-payloads-{uuid.uuid4().hex[:8]}"
    large_payloads = fanferro.LargePayloads(bucket, always=True, create_bucket=True) if offload else None
    body: Any = BODY if body_size is None else sized_body(body_size)
    # MiniStack does not sign SNS notifications. Only then: releases before the option can run the rest.
    signatures: dict[str, Any] = {"verify_sns_signatures": False} if sns else {}
    if endpoint is None:
        client = testing.memory_client(logging=quiet, telemetry=telemetry, large_payloads=large_payloads)
    else:
        client = fanferro.Client(
            region="us-east-1",
            endpoint_url=endpoint,
            credentials=fanferro.Credentials("test", "test"),
            account_id="000000000000",
            **signatures,
            provisioning=fanferro.Provisioning.ensure(),
            logging=quiet,
            telemetry=telemetry,
            large_payloads=large_payloads,
        )
    async with client:
        name = f"benchmark-{scenario}-{uuid.uuid4().hex[:8]}"
        queue = client.queue(name)
        await queue.resolve()
        destination: Destination = queue
        if sns:
            topic = destination = client.topic(name)
            await client.provision(topic, topic.subscribe(queue, raw_message_delivery=False))
        try:
            if scenario == "publish":
                return await measure(scenario, messages, lambda: publish(destination, messages, body))
            if scenario == "publish-concurrent":
                return await measure(scenario, messages, lambda: publish_concurrently(destination, messages, body))
            if scenario.startswith("publish-batch-"):
                size = int(scenario.removeprefix("publish-batch-"))
                return await measure(scenario, messages, lambda: publish_batches(destination, messages, body, size))
            return await consume(
                client,
                queue,
                destination,
                messages,
                typed=scenario == "consume-typed",
                io=scenario == "consume-io",
                body=body,
                options=options,
            )
        finally:
            if endpoint is not None:
                try:
                    await queue.delete()
                finally:
                    if sns:
                        await destination.delete()


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--endpoint", help="an AWS-compatible endpoint, e.g. MiniStack (default: in-memory broker)")
    parser.add_argument("-n", "--messages", type=int, default=5000, help="messages per scenario (default 5000)")
    parser.add_argument("--repeat", type=int, default=1, help="runs per scenario; the best one is reported")
    parser.add_argument(
        "--scenarios", default=",".join(SCENARIOS), help=f"comma-separated, from {', '.join(SCENARIOS)}"
    )
    parser.add_argument(
        "--latency", type=float, default=0.0, help="seconds added to every call to --endpoint (e.g. 0.015)"
    )
    parser.add_argument(
        "-o",
        "--consumer-option",
        action="append",
        default=[],
        metavar="NAME=JSON",
        help="a consumer option for the consume scenarios, e.g. -o pollers=4 (repeatable)",
    )
    parser.add_argument(
        "--body-size",
        type=int,
        metavar="BYTES",
        help="send text bodies of this many bytes (as bytes, raw envelope) instead of a small JSON object",
    )
    parser.add_argument(
        "--offload",
        action="store_true",
        help="offload every payload to a new bucket (LargePayloads(always=True)), e.g. with --body-size 4000000",
    )
    parser.add_argument(
        "--sns",
        action="store_true",
        help="publish through a topic subscribed without raw delivery (consumers unwrap SNS notifications)",
    )
    parser.add_argument(
        "--telemetry",
        choices=("both", *TELEMETRY),
        default="both",
        help="Telemetry() ('default': opentelemetry-api without an SDK, if installed), Telemetry.disabled() "
        "('disabled') or both (default)",
    )
    parser.add_argument("--json", action="store_true", help="print one JSON object per scenario")
    args = parser.parse_args()
    try:
        options = {key: json.loads(value) for key, _, value in (o.partition("=") for o in args.consumer_option)}
    except json.JSONDecodeError as error:
        parser.error(f"--consumer-option values are JSON: {error}")
    if args.latency and not args.endpoint:
        parser.error("--latency needs --endpoint")
    endpoint = start_proxy(args.endpoint, args.latency) if args.latency else args.endpoint
    scenarios = [scenario.strip() for scenario in args.scenarios.split(",") if scenario.strip()]
    unknown = sorted(set(scenarios) - set(SCENARIOS))
    if unknown:
        parser.error(f"unknown scenarios: {', '.join(unknown)}")
    if args.body_size is not None and "consume-typed" in scenarios:
        parser.error("consume-typed decodes the small JSON body: leave it out with --body-size")
    telemetries = list(TELEMETRY) if args.telemetry == "both" else [args.telemetry]
    if not args.json:
        print(
            f"{'scenario':20} {'telemetry':10} {'messages/s':>11} {'wall µs/msg':>12} {'CPU µs/msg':>11} "
            f"{'RSS peak so far, MiB':>21}"
        )
    for scenario in scenarios:
        for telemetry in telemetries:
            runs = [
                await run(
                    scenario,
                    args.messages,
                    endpoint,
                    options,
                    telemetry,
                    body_size=args.body_size,
                    offload=args.offload,
                    sns=args.sns,
                )
                for _ in range(max(1, args.repeat))
            ]
            row = min(runs, key=lambda result: result.wall).row()
            if args.json:
                print(json.dumps(row), flush=True)
            else:
                print(
                    f"{row['scenario']:20} {row['telemetry']:10} {row['messages_per_second']:>11} "
                    f"{row['wall_us_per_message']:>12} {row['cpu_us_per_message']:>11} "
                    f"{row['peak_rss_mib'] or '-':>21}",
                    flush=True,
                )


if __name__ == "__main__":
    asyncio.run(main())
