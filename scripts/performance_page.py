"""Measures what docs/performance.md shows and writes its tables: one release, one command, one commit.

    uv run --no-project scripts/performance_page.py 0.12.0 --machine "4 CPUs, a VM on Apple silicon"
    uv run --no-project scripts/performance_page.py 0.12.0 --against 0.11.0 --against target/wheels/fanferro-….whl

Installs the release's wheel from PyPI into a virtual environment of its own, and the MiniStack version of
``uv.lock`` into another. ``scripts/benchmark.py`` runs with ``python -I``, so that this checkout is not
imported, in a fresh process for each scenario. The page gets the medians of ``--runs`` rounds. Builds
given with ``--against`` (versions or wheels) take turns with the release, scenario by scenario, and are
only printed, side by side with quartiles: that is how to see whether something became slower. ``--only``
narrows a comparison to the scenarios whose name contains a text and leaves the page alone.

Nothing else should run on the machine meanwhile. Timings are not checked in CI: its runners are too noisy.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime
import json
import os
import platform
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import tomllib
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

ROOT = Path(__file__).resolve().parent.parent
PAGE = ROOT / "docs" / "performance.md"
BEGIN = "<!-- numbers: written by scripts/performance_page.py -->"
END = "<!-- /numbers -->"

type Samples = dict[str, list[dict[str, float]]]


@dataclass(frozen=True)
class Series:
    """One scenario of ``scripts/benchmark.py`` with its arguments."""

    name: str
    arguments: str
    http: bool = False


# Enough messages for each run to take a good part of a second, or to be as steady as one that does.
SMALL = {
    "publish": "`publish`: `await queue.send(...)`, one after another",
    "publish-concurrent": "`publish-concurrent`: 64 sends at a time",
    "publish-batch-10": "`publish-batch-10`: `send_batch()` of 10 messages",
    "publish-batch-100": "`publish-batch-100`: `send_batch()` of 100 messages",
    "consume": "`consume`: handler taking `fanferro.Message`, concurrency 100",
    "consume-typed": "`consume-typed`: body decoded into a dataclass",
}
SNS = "`consume --sns`: SNS notifications, without raw message delivery"
LARGE = {
    "publish": "`publish --offload`: 1 MB bodies, stored in S3",
    "consume": "`consume --offload`: 1 MB bodies, read from S3",
}
RECEIVES = {
    "max_pollers=1": "one at a time (`max_pollers=1`)",
    "default": "default (extra loops while receives come back full)",
    "pollers=4": "`pollers=4` (four always running)",
}
_LARGE = "--offload --body-size 1000000 -n 100"
SERIES = (
    *(Series(f"memory {name}", f"--scenarios {name} -n 20000") for name in SMALL),
    Series("memory consume sns", "--scenarios consume --sns -n 5000"),
    *(Series(f"memory {name} large", f"--scenarios {name} {_LARGE}") for name in LARGE),
    *(Series(f"http {name}", f"--scenarios {name} -n 2000", http=True) for name in SMALL),
    *(Series(f"http {name} large", f"--scenarios {name} {_LARGE}", http=True) for name in LARGE),
    *(
        Series(
            f"latency {name}",
            f"--scenarios consume-io --latency 0.015 -n 3000 {'' if name == 'default' else f'-o {name}'}",
            http=True,
        )
        for name in RECEIVES
    ),
)


def install(directory: Path, *requirements: str) -> Path:
    """A virtual environment with the requirements, from wheels only; returns its bin directory."""
    subprocess.run(["uv", "venv", "--quiet", "--no-project", "--python", "3.14", directory], check=True)
    command = ["uv", "pip", "install", "--quiet", "--no-config", "--only-binary", "fanferro"]
    command += ["--refresh-package", "fanferro", "--python", str(directory), *requirements]
    subprocess.run(command, check=True)
    return directory / "bin"


def describe(python: Path) -> tuple[str, str]:
    """The Python version of an environment and where it imports fanferro from."""
    code = (
        "import fanferro, platform, sys; assert sys._is_gil_enabled(), 'a free-threaded Python'; "
        "print(platform.python_version()); print(fanferro.__version__, fanferro.__file__)"
    )
    output = subprocess.run([python, "-I", "-c", code], capture_output=True, encoding="utf-8", check=True).stdout
    version, imported = output.splitlines()
    return version, imported


def locked_ministack() -> str:
    packages = tomllib.loads((ROOT / "uv.lock").read_text(encoding="utf-8"))["package"]
    return next(package["version"] for package in packages if package["name"] == "ministack")


@contextlib.contextmanager
def ministack(executable: Path, directory: Path) -> Iterator[str]:
    """A MiniStack of its own on a free port; it keeps payloads in memory, so each round gets a new one."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    url = f"http://127.0.0.1:{port}"
    with (directory / "ministack.log").open("wb") as log:
        environment = {**os.environ, "GATEWAY_PORT": str(port), "MINISTACK_REGION": "us-east-1"}
        process = subprocess.Popen([executable], cwd=directory, env=environment, stdout=log, stderr=log)
    try:
        deadline = time.monotonic() + 60
        while True:
            try:
                with urllib.request.urlopen(f"{url}/_ministack/health", timeout=2):
                    break
            except OSError:
                if process.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError(
                        f"MiniStack did not start: {(directory / 'ministack.log').read_text()}"
                    ) from None
                time.sleep(0.1)
        yield url
    finally:
        process.kill()  # its state is not needed any more
        process.wait()


def measure(python: Path, series: Series, endpoint: str) -> dict[str, float]:
    command = [str(python), "-I", str(ROOT / "scripts" / "benchmark.py"), "--json", "--telemetry", "default"]
    command += series.arguments.split() + (["--endpoint", endpoint] if series.http else [])
    result = subprocess.run(command, capture_output=True, encoding="utf-8", timeout=300, check=False)
    if result.returncode:
        raise RuntimeError(f"{' '.join(command)} failed:\n{result.stderr}")
    row = json.loads(result.stdout)
    return {"cpu": row["cpu_us_per_message"], "rate": row["messages_per_second"]}


def rounded(value: float, digits: int = 2) -> str:
    """To significant digits: more than two would claim a precision that most runs don't have."""
    return f"{float(f'{value:.{digits}g}'):,.0f}"


def render(samples: Samples, setup: str) -> str:
    """The generated part of the page: what was measured on, and the two tables."""

    def median(series: str, value: str) -> float:
        return statistics.median(run[value] for run in samples[series])

    def row(label: str, name: str) -> str:
        cells = [f"{rounded(median(f'memory {name}', 'cpu'))} µs"]
        over_http = f"http {name}"
        cells.append(f"{rounded(median(over_http, 'cpu'))} µs" if over_http in samples else "-")
        cells.append(rounded(median(f"memory {name}", "rate")))
        return f"| {label} | {' | '.join(cells)} |"

    lines = [
        setup,
        "",
        "| Scenario | CPU per message, in-memory broker | CPU per message, MiniStack over HTTP "
        "| Messages per second, in-memory broker |",
        "| --- | ---: | ---: | ---: |",
        *(row(label, name) for name, label in SMALL.items()),
        row(SNS, "consume sns"),
        *(row(label, f"{name} large") for name, label in LARGE.items()),
        "",
        "| Receive loops, 15 ms per call to SQS | Messages per second |",
        "| --- | ---: |",
        *(f"| {label} | {rounded(median(f'latency {name}', 'rate'), 3)} |" for name, label in RECEIVES.items()),
    ]
    return "\n".join(lines)


def replace_numbers(page: str, numbers: str) -> str:
    before, begin, rest = page.partition(BEGIN)
    _, end, after = rest.partition(END)
    if not begin or not end:
        raise SystemExit(f"docs/performance.md needs {BEGIN} and {END} around its numbers")
    return f"{before}{BEGIN}\n\n{numbers}\n\n{END}{after}"


def compare(results: dict[str, Samples]) -> str:
    """Every build side by side: median and quartiles of each series. Wheels go by directory and version."""
    wheels = {build: Path(build) for build in results if build.endswith(".whl")}
    names = {build: f"{path.resolve().parent.name}/{path.name.split('-')[1]}" for build, path in wheels.items()}
    lines = [f"{'':28}" + "".join(f"{names.get(build, build)[-30:]:>32}" for build in results)]
    for series in next(iter(results.values())):
        for value, unit in (("cpu", "CPU µs/msg"), ("rate", "msg/s")):
            cells = ""
            for samples in results.values():
                values = [run[value] for run in samples[series]]
                if not values:
                    cells += f"{'-':>32}"
                    continue
                low, middle, high = statistics.quantiles(values, n=4, method="inclusive") if values[1:] else values * 3
                cells += f"{f'{middle:,.1f} [{low:,.1f}-{high:,.1f}]':>32}"
            lines.append(f"{series if value == 'cpu' else '':28}{cells}  {unit}")
    return "\n".join(lines)


def main(arguments: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("version", help="the release on PyPI that the page describes, e.g. 0.12.0")
    parser.add_argument("--against", action="append", default=[], help="another version or a wheel (repeatable)")
    parser.add_argument("--runs", type=int, default=10, help="rounds to take the medians of (default 10)")
    parser.add_argument("--only", help="compare only the scenarios whose name contains this; leaves the page alone")
    parser.add_argument("--machine", default=f"{os.cpu_count()} CPUs", help="what the page says about the machine")
    args = parser.parse_args(arguments)
    if args.runs < 1:
        parser.error("--runs must be at least 1")
    selected = [series for series in SERIES if not args.only or args.only in series.name]
    if not selected:
        parser.error(f"--only matches none of: {', '.join(series.name for series in SERIES)}")
    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="fanferro-performance-") as temporary:
        directory = Path(temporary)
        emulator = locked_ministack()
        emulator_bin = install(directory / "ministack", f"ministack=={emulator}")
        pythons: dict[str, Path] = {}
        python_version = ""
        for number, build in enumerate(dict.fromkeys([args.version, *args.against])):
            requirement = str(Path(build).resolve()) if build.endswith(".whl") else f"fanferro=={build}"
            pythons[build] = install(directory / str(number), requirement, "opentelemetry-api") / "python"
            python_version, imported = describe(pythons[build])
            print(f"{build}: Python {python_version}, fanferro {imported}", flush=True)
        results: dict[str, Samples] = {build: {series.name: [] for series in selected} for build in pythons}
        unsupported: set[tuple[str, Series]] = set()
        for turn in range(args.runs):
            builds = list(pythons)
            builds = builds[turn % len(builds) :] + builds[: turn % len(builds)]
            with ministack(emulator_bin / "ministack", directory) as endpoint:
                for series in selected:
                    for build in builds:
                        if (build, series) in unsupported:
                            continue
                        try:
                            results[build][series.name].append(measure(pythons[build], series, endpoint))
                        except RuntimeError as error:
                            if build == args.version or turn:
                                raise
                            unsupported.add((build, series))  # an older release may lack an option
                            print(f"{build} cannot run '{series.name}': {str(error).splitlines()[-1]}", flush=True)
            print(f"round {turn + 1} of {args.runs}, {time.monotonic() - started:.0f} s", file=sys.stderr, flush=True)
    print(compare(results))
    if not args.only:
        setup = (
            f"fanferro {args.version} from PyPI, {datetime.datetime.now(datetime.UTC).date()}: medians of {args.runs} "
            f"runs on\nPython {python_version}, {platform.system()} {platform.machine()} ({args.machine}), "
            f"MiniStack {emulator}."
        )
        page = PAGE.read_text(encoding="utf-8")
        PAGE.write_text(replace_numbers(page, render(results[args.version], setup)), encoding="utf-8")
        print(f"wrote {PAGE.relative_to(ROOT)} in {time.monotonic() - started:.0f} s")


if __name__ == "__main__":
    main()
