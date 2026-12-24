"""Checks that code, stubs and documentation agree. Run by CI and ``make check``.

    uv run python scripts/check_consistency.py

Each check prints what to fix. Add a check here whenever a new "remember to also update X" rule
appears, so agents and humans cannot forget it.
"""

from __future__ import annotations

import ast
import dataclasses
import inspect
import json
import pkgutil
import re
import sys
import tomllib
from collections.abc import Callable, Iterator
from pathlib import Path

import fanferro
from fanferro import _core, errors, options, stats, telemetry
from fanferro.client import Client
from fanferro.consumer import Consumer
from fanferro.events import EventKind

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import generate_reference  # noqa: E402 - after sys.path setup

Check = Callable[[], Iterator[str]]
CHECKS: list[Check] = []


def check(function: Check) -> Check:
    CHECKS.append(function)
    return function


def read(path: str) -> str:
    return (ROOT / path).read_text(encoding="utf-8")


@check
def generated_references() -> Iterator[str]:
    if read("docs/reference/events.md") != generate_reference.render_events():
        yield "docs/reference/events.md is stale: run `uv run python scripts/generate_reference.py`"
    if read("docs/reference/attributes.md") != generate_reference.render_attributes():
        yield "docs/reference/attributes.md is stale: run `uv run python scripts/generate_reference.py`"
    if read("docs/reference/metrics.md") != generate_reference.render_metrics():
        yield "docs/reference/metrics.md is stale: run `uv run python scripts/generate_reference.py`"
    engine_fields = [field.name for field in dataclasses.fields(stats.EngineStats)][2:]
    if [instrument[0] for instrument in telemetry._ENGINE_INSTRUMENTS] != engine_fields:
        yield (
            "python/fanferro/telemetry.py: _ENGINE_INSTRUMENTS must list the fields of fanferro.stats.EngineStats "
            "after state and paused, in order"
        )
    consumer_fields = {
        field.name for field in dataclasses.fields(stats.ConsumerStats) if field.type in ("int", "float", int, float)
    }
    exported = {instrument[0] for instrument in telemetry._CONSUMER_INSTRUMENTS}
    if consumer_fields != exported | set(telemetry._CONSUMER_STATS_RECORDED):
        yield (
            "python/fanferro/telemetry.py: every number of fanferro.stats.ConsumerStats needs an entry in "
            f"_CONSUMER_INSTRUMENTS or _CONSUMER_STATS_RECORDED (missing: "
            f"{sorted(consumer_fields - exported - set(telemetry._CONSUMER_STATS_RECORDED))})"
        )
    if read("python/fanferro/options.pyi") != generate_reference.render_options_stub():
        yield "python/fanferro/options.pyi is stale: run `uv run python scripts/generate_reference.py`"


@check
def event_kinds_match() -> Iterator[str]:
    rust = [name for name, _, _ in _core.event_kinds()]
    python = [kind.value for kind in EventKind]
    if rust != python:
        missing = sorted(set(rust) - set(python))
        extra = sorted(set(python) - set(rust))
        yield (
            "EventKind differs between crates/fanferro-core/src/events.rs and python/fanferro/events.py "
            f"(order matters): missing in Python {missing}, missing in Rust {extra}"
        )


@check
def stub_matches_native_module() -> Iterator[str]:
    tree = ast.parse(read("python/fanferro/_core.pyi"))
    names = {node.name for node in tree.body if isinstance(node, ast.ClassDef | ast.FunctionDef)}
    names |= {
        node.target.id for node in tree.body if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)
    }
    names -= {"AttributeInput", "AwsErrorKind", "HeaderValue"}
    runtime = {name for name in dir(_core) if not name.startswith("__") or name == "__version__"}
    for name in sorted(runtime - names):
        yield f"python/fanferro/_core.pyi is missing `{name}` (exported by crates/fanferro-py)"
    for name in sorted(names - runtime):
        yield f"python/fanferro/_core.pyi declares `{name}`, which the native module does not export"
    for class_name in sorted(names & runtime):
        runtime_object = getattr(_core, class_name)
        if not isinstance(runtime_object, type) or issubclass(runtime_object, BaseException):
            continue
        stub_class = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == class_name)
        stub_members = {n.name for n in stub_class.body if isinstance(n, ast.FunctionDef)}
        runtime_members = {m for m in vars(runtime_object) if not m.startswith("_")}
        for member in sorted(runtime_members - stub_members):
            yield f"python/fanferro/_core.pyi: `{class_name}.{member}` is missing"
        for member in sorted(stub_members - runtime_members - {"__init__", "__eq__", "__hash__"}):
            if member.startswith("__") and member in vars(runtime_object):
                continue  # a special method the stub declares (__enter__, __exit__)
            yield f"python/fanferro/_core.pyi: `{class_name}.{member}` does not exist at runtime"


@check
def error_kinds_match() -> Iterator[str]:
    rust = read("crates/fanferro-core/src/error.rs").split("impl AwsErrorKind {", 1)[1].split("\n}\n", 1)[0]
    names = re.findall(r'Self::\w+ => "(\w+)"', rust.split("fn as_str", 1)[1].split("\n    }\n", 1)[0])
    stub = re.search(r"type AwsErrorKind = Literal\[(.*?)\]", read("python/fanferro/_core.pyi"), re.DOTALL)
    typed = re.findall(r'"(\w+)"', stub.group(1)) if stub else []
    if not names or sorted(names) != sorted(typed):
        yield f"AwsErrorKind of _core.pyi ({typed}) differs from AwsErrorKind::as_str in error.rs ({names})"


def rust_metric_sets() -> dict[str, list[str]]:
    """The fields of each ``metric_set!`` in crates/fanferro-core/src/metrics.rs, in order."""
    source = read("crates/fanferro-core/src/metrics.rs")
    sets: dict[str, list[str]] = {}
    for name, body in re.findall(r"metric_set!\s*\{.*?\b(\w+)\s*\{(.*?)\}\s*\}", source, re.DOTALL):
        sets[name] = re.findall(r"^\s*(\w+)\s*:\s*(?:Counter|Gauge)\s*,", body, re.MULTILINE)
    return sets


@check
def metrics_typed() -> Iterator[str]:
    # client.metrics() and consumer.stats() return typed snapshots of the core's counters: each
    # counter needs a field (or it is dropped) and every field a counter (or it is always 0).
    sets = rust_metric_sets()
    engine_only = {"state", "paused", "leases", "available_permits"}
    for rust, python, extra in (
        ("ClientMetrics", stats.ClientCounters, set()),
        ("ConsumerMetrics", stats.EngineStats, engine_only),
    ):
        if not sets.get(rust):
            yield f"crates/fanferro-core/src/metrics.rs: no `metric_set!` named {rust} found"
            continue
        fields = [field.name for field in dataclasses.fields(python) if field.name not in extra]
        if fields != sets[rust]:
            missing = [name for name in sets[rust] if name not in fields]
            unknown = [name for name in fields if name not in sets[rust]]
            yield (
                f"python/fanferro/stats.py: {python.__name__} must have the fields of {rust} in "
                f"crates/fanferro-core/src/metrics.rs, in order (missing {missing}, not in Rust {unknown}); "
                "document them in its docstring"
            )


def sections(markdown: str) -> dict[str, str]:
    parts: dict[str, str] = {}
    current = ""
    for line in markdown.splitlines():
        if line.startswith("## "):
            current = line[3:].strip()
            parts[current] = ""
        else:
            parts[current] = parts.get(current, "") + line + "\n"
    return parts


def parameters(function: Callable[..., object], skip: set[str]) -> list[str]:
    return [name for name in inspect.signature(function).parameters if name not in skip | {"self"}]


@check
def configuration_reference() -> Iterator[str]:
    docs = sections(read("docs/reference/configuration.md"))
    expectations = {
        "`Client(...)`": parameters(Client.__init__, set()),
        "`client.topic(...)`": parameters(Client.topic, set()),
        "`client.queue(...)`": parameters(Client.queue, set()),
        "`client.subscription(topic, queue, ...)`": parameters(Client.subscription, {"topic", "queue"}),
        "`client.consumer(queue, handler_or_router, ...)`": parameters(
            Consumer.__init__, {"client", "queue", "router"}
        ),
        "`fanferro.health.serve(client, ...)`": parameters(fanferro.health.serve, {"targets"}),
        "`fanferro.health.touch_file(client, ...)`": parameters(fanferro.health.touch_file, {"targets"}),
    }
    for section, names in expectations.items():
        text = docs.get(section)
        if text is None:
            yield f"docs/reference/configuration.md has no section {section}"
            continue
        documented = set(re.findall(r"^\| `([a-z0-9_]+)` \|", text, re.MULTILINE))
        for name in names:
            if name not in documented:
                yield f"docs/reference/configuration.md section {section} does not document `{name}`"
        for name in sorted(documented - set(names)):
            yield f"docs/reference/configuration.md section {section} documents unknown parameter `{name}`"
    policies = docs.get("Policies", "")
    for cls in (
        fanferro.RetryPolicy,
        fanferro.Backoff,
        fanferro.DeadLetterPolicy,
        fanferro.DeadLetterQueue,
        fanferro.ShutdownPolicy,
        fanferro.Heartbeat,
        fanferro.RateLimit,
        fanferro.Provisioning,
        fanferro.LargePayloads,
        fanferro.PayloadFetch,
        fanferro.Telemetry,
        fanferro.Propagation,
        fanferro.LoggingConfig,
        fanferro.AwsRetry,
        fanferro.Timeouts,
    ):
        paragraph = re.search(rf"^`{cls.__name__}`:(.*?)(?:\n\n|\Z)", policies, re.MULTILINE | re.DOTALL)
        if paragraph is None:
            yield f"docs/reference/configuration.md (Policies) does not describe `{cls.__name__}`"
            continue
        for field in dataclasses.fields(cls):
            if f"`{field.name}`" not in paragraph.group(1):
                yield f"docs/reference/configuration.md (Policies): `{cls.__name__}.{field.name}` is not documented"


def _annotations(owner: Callable[..., object] | type, skip: set[str]) -> dict[str, str]:
    """Parameter (or dataclass field) names and their annotations, as written in the source."""
    if dataclasses.is_dataclass(owner):
        fields = {field.name: field.type for field in dataclasses.fields(owner)}
    else:
        fields = {name: p.annotation for name, p in inspect.signature(owner).parameters.items()}
    return {name: str(kind) for name, kind in fields.items() if name not in skip | {"self"}}


def _typed_dict(cls: type) -> dict[str, str]:
    """A TypedDict's keys and their annotations (strings, or forward references to them)."""
    return {name: str(getattr(kind, "__forward_arg__", kind)) for name, kind in cls.__annotations__.items()}


@check
def option_typed_dicts() -> Iterator[str]:
    # `**options: Unpack[...]` must offer exactly what the constructor the options go to takes.
    message = _annotations(fanferro.OutgoingMessage, {"body"})
    # The message copies attributes and headers into dicts of its own: the options take any mapping.
    message = {name: re.sub(r"^dict\[", "Mapping[", kind) for name, kind in message.items()}
    common = {name: kind for name, kind in message.items() if name not in {"delay", "sns_subject"}}
    expectations: dict[type, tuple[str, dict[str, str]]] = {
        options.ClientOptions: ("Client.__init__", _annotations(Client.__init__, set())),
        options.ConsumerOptions: ("Consumer.__init__", _annotations(Consumer.__init__, {"client", "queue", "router"})),
        options.SubscriptionOptions: (
            "Client.subscription",
            _annotations(Client.subscription, {"topic", "queue"}),
        ),
        options.ProvisioningOverrides: ("Provisioning", _annotations(fanferro.Provisioning, set())),
        options.PublishOptions: ("OutgoingMessage (without delay and sns_subject)", common),
        options.TopicPublishOptions: (
            "OutgoingMessage (without delay)",
            {name: kind for name, kind in message.items() if name != "delay"},
        ),
        options.QueuePublishOptions: (
            "OutgoingMessage (without sns_subject)",
            {name: kind for name, kind in message.items() if name != "sns_subject"},
        ),
    }
    for cls, (source, expected) in expectations.items():
        actual = _typed_dict(cls)
        for name in sorted(expected.keys() - actual.keys()):
            yield f"fanferro.options.{cls.__name__} lacks `{name}: {expected[name]}` of {source}"
        for name in sorted(actual.keys() - expected.keys()):
            yield f"fanferro.options.{cls.__name__} has `{name}`, which {source} does not take"
        for name in sorted(actual.keys() & expected.keys()):
            if actual[name] != expected[name]:
                yield (
                    f"fanferro.options.{cls.__name__}.{name} is `{actual[name]}`, but {source} takes `{expected[name]}`"
                )


@check
def error_reference() -> Iterator[str]:
    text = read("docs/reference/errors.md")
    for name in errors.__all__:
        if name == "FanferroError":
            continue
        if f"`{name}`" not in text:
            yield f"docs/reference/errors.md does not document `{name}`"


@check
def submodules_typed() -> Iterator[str]:
    # At runtime every imported submodule is an attribute of the package; type checkers (pyright and
    # Pylance) only see the ones `__init__.py` imports as `from fanferro import m as m` or lists in
    # `__all__`, and a module-level `__getattr__` would make them type every unknown name as `Any`.
    tree = ast.parse(read("python/fanferro/__init__.py"))
    bound = {
        alias.name
        for node in tree.body
        if isinstance(node, ast.ImportFrom) and node.module == "fanferro"
        for alias in node.names
        if alias.asname == alias.name or alias.name in fanferro.__all__
    }
    for module in sorted(pkgutil.iter_modules([str(ROOT / "python" / "fanferro")])):
        if not module.name.startswith("_") and module.name not in bound:
            yield f"python/fanferro/__init__.py must import `from fanferro import {module.name} as {module.name}`"
    if any(isinstance(node, ast.FunctionDef) and node.name == "__getattr__" for node in tree.body):
        yield "python/fanferro/__init__.py must define __getattr__ under `if not TYPE_CHECKING:`"


TYPE_CHECKS = (
    "uv run pyrefly check --enabled-ignores pyrefly --error unused-ignore tests/typing",
    "uv run pyright",
    "uv run pyright --verifytypes fanferro --ignoreexternal",
    "uv run mypy",
    "uv run ty check",
)
"""What applications see of fanferro, under each type checker (docs/guides/type-checkers.md)."""


@check
def type_checkers_run() -> Iterator[str]:
    # The Makefile, CI and AGENTS.md run the same type checks, and the guide names the versions pinned.
    makefile, workflow, agents = read("Makefile"), read(".github/workflows/ci.yml"), read("AGENTS.md")
    for command in TYPE_CHECKS:
        if f"\t{command}\n" not in makefile:
            yield f"Makefile's typecheck target does not run `{command}`"
        if f"- run: {command}\n" not in workflow:
            yield f".github/workflows/ci.yml's lint job does not run `{command}`"
        if f"`{command}`" not in agents:
            yield f"AGENTS.md's command table does not mention `{command}`"
    guide = read("docs/guides/type-checkers.md")
    lint = tomllib.loads(read("pyproject.toml"))["dependency-groups"]["lint"]
    for checker in ("pyright", "mypy", "ty"):
        pins = [item.removeprefix(f"{checker}==") for item in lint if item.startswith(f"{checker}==")]
        if not pins:
            yield f"pyproject.toml's lint group must pin {checker} (`{checker}==<version>`)"
        elif f"{checker}]" not in guide or f" {pins[0]}" not in guide:
            yield f"docs/guides/type-checkers.md must name {checker} {pins[0]}, the version CI pins"


def workflow_jobs(text: str) -> dict[str, str]:
    """The jobs of a GitHub workflow: id -> its lines (jobs are indented by two spaces)."""
    body = text.split("\njobs:\n", 1)[1]
    parts = re.split(r"^  ([a-z0-9_-]+):\n", body, flags=re.MULTILINE)
    return dict(zip(parts[1::2], parts[2::2], strict=True))


@check
def workflow_jobs_guarded() -> Iterator[str]:
    # ci-ok is the check the "main branch" ruleset requires: a job missing from its needs is not
    # required. A job without timeout-minutes runs for GitHub's default of six hours when it hangs.
    for path in sorted((ROOT / ".github" / "workflows").glob("*.yml")):
        jobs = workflow_jobs(path.read_text(encoding="utf-8"))
        for job, lines in jobs.items():
            if "\n    timeout-minutes: " not in f"\n{lines}":
                yield f".github/workflows/{path.name}: job {job} does not set timeout-minutes"
        if path.name == "ci.yml":
            needs = re.search(r"^    needs: \[(.*)\]$", jobs.get("ci-ok", ""), flags=re.MULTILINE)
            listed = {name.strip() for name in needs.group(1).split(",")} if needs else set()
            for job in sorted(set(jobs) - listed - {"ci-ok"}):
                yield f".github/workflows/ci.yml: the ci-ok job's needs do not list job {job}"


def _pytest_jobs(job: str) -> tuple[set[tuple[str, str]], set[tuple[str, str]]]:
    """The (python, os) jobs of a matrix in ci.yml, and those that a pull request leaves out."""
    lists = {
        key: re.findall(r"[^\s\",]+", values)
        for key, values in re.findall(r"^        (os|python): \[(.*)\]$", job, flags=re.MULTILINE)
    }
    jobs = {(python, system) for python in lists.get("python", []) for system in lists.get("os", [])}
    added = re.findall(r"^          - python: \"(.+)\"\n            os: (.+)$", job, flags=re.MULTILINE)
    excluded = re.search(r"^        exclude: >-\n.*?'(\[.*?\])'", job, flags=re.MULTILINE | re.DOTALL)
    left_out = json.loads(excluded.group(1)) if excluded else []
    return jobs | set(added), {(entry["python"], entry["os"]) for entry in left_out}


@check
def pull_requests_test_enough() -> Iterator[str]:
    # Pull requests run some of the pytest jobs, main all of them; ci-ok has the number of each.
    text = read(".github/workflows/ci.yml")
    jobs = workflow_jobs(text)
    where = ".github/workflows/ci.yml"
    conditions = re.findall(r"(?:fromJSON\(|REDUCED: \$\{\{ )(.*?)(?: && '\[| \}\}$)", text, flags=re.MULTILINE)
    if len(conditions) != 3 or len(set(conditions)) != 1:
        yield f"{where}: the matrices of python and other-platforms and REDUCED in ci-ok must have the same condition"
    full: set[tuple[str, str]] = set()
    reduced: set[tuple[str, str]] = set()
    for name in ("python", "other-platforms"):
        matrix, left_out = _pytest_jobs(jobs[name])
        for python, system in sorted(left_out - matrix):
            yield f"{where}: job {name} excludes Python {python} on {system}, which its matrix does not have"
        full |= matrix
        reduced |= matrix - left_out
    versions = sorted({python for python, _ in full if not python.endswith("t")}, key=lambda v: int(v.split(".")[1]))
    tested = {python for python, _ in reduced}
    for version in (versions[0], versions[-1]):
        if version not in tested:
            yield f"{where}: pull requests must test Python {version}, an end of the supported range"
    if not any(python.endswith("t") for python in tested):
        yield f"{where}: pull requests must test a Python without the GIL"
    for system in sorted({system for _, system in full} - {system for _, system in reduced}):
        yield f"{where}: pull requests must test on {system}"
    others = len(re.findall(r"^    name: Python [^$\n]*$", text, flags=re.MULTILINE))  # uvloop
    expected = [len(full) + others, len(reduced) + others]
    if [int(number) for number in re.findall(r"expected=(\d+)", jobs["ci-ok"])] != expected:
        yield f"{where}: ci-ok must expect {expected[0]} pytest jobs, and {expected[1]} on a pull request"


@check
def examples_listed() -> Iterator[str]:
    readme = read("examples/README.md")
    for path in sorted((ROOT / "examples").glob("*.py")):
        if not path.stem.startswith("_") and f"{path.name}" not in readme:
            yield f"examples/README.md does not list {path.name}"


@check
def guides_linked() -> Iterator[str]:
    index = read("docs/index.md")
    for path in sorted((ROOT / "docs" / "guides").glob("*.md")):
        if f"guides/{path.name}" not in index:
            yield f"docs/index.md does not link docs/guides/{path.name}"


@check
def versions_agree() -> Iterator[str]:
    cargo = tomllib.loads(read("Cargo.toml"))
    version = cargo["workspace"]["package"]["version"]
    if fanferro.__version__ != version:
        yield f"installed fanferro {fanferro.__version__} != Cargo.toml {version} (rebuild: `uv sync`)"
    core_dependency = cargo["workspace"]["dependencies"]["fanferro-core"]["version"]
    if core_dependency != version:
        yield f"Cargo.toml workspace dependency fanferro-core = {core_dependency}, expected {version}"
    changelog = read("CHANGELOG.md")
    if "## [Unreleased]" not in changelog and f"## [{version}]" not in changelog:
        yield f"CHANGELOG.md has neither an [Unreleased] section nor a [{version}] section"


@check
def agent_guide_packaged() -> Iterator[str]:
    guide = read("python/fanferro/AGENT_GUIDE.md")
    if len(guide) < 2000:
        yield "python/fanferro/AGENT_GUIDE.md looks empty; it is printed by `fanferro guide`"
    skill = read("skills/fanferro/SKILL.md")
    if "fanferro guide" not in skill:
        yield "skills/fanferro/SKILL.md must point agents to `fanferro guide`"
    topics = {path.stem for path in (ROOT / "docs" / "guides").glob("*.md")}
    texts = [ROOT / "skills/fanferro/SKILL.md", ROOT / "python/fanferro/AGENT_GUIDE.md"]
    for path in [*texts, *sorted((ROOT / "python" / "fanferro").glob("*.py"))]:
        for topic in re.findall(r"`fanferro guide ([a-z][a-z-]*)`", path.read_text(encoding="utf-8")):
            if topic not in topics:
                yield f"{path.relative_to(ROOT)} names `fanferro guide {topic}`, but there is no docs/guides/{topic}.md"


def main() -> int:
    problems = [problem for function in CHECKS for problem in function()]
    for problem in problems:
        print(f"✗ {problem}")
    if problems:
        print(f"\n{len(problems)} consistency problem(s). See AGENTS.md for the rules.")
        return 1
    print(f"✓ {len(CHECKS)} consistency checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
