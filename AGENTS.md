# AGENTS.md - working on fanferro

This file is for AI agents (and humans) changing fanferro itself. If you are *using* fanferro in an
application, read `python/fanferro/AGENT_GUIDE.md` (`fanferro guide`) instead.

fanferro is an SNS + SQS messaging library: a Rust core (`crates/fanferro-core`), a thin PyO3
binding (`crates/fanferro-py` → `fanferro._core`) and the Python API (`python/fanferro`). Read
[docs/architecture.md](docs/architecture.md) before any non-trivial change - it defines the layers,
the message pipeline and the invariants you must preserve.

## Repository map

```text
crates/fanferro-core/src/      Rust core (no Python): envelope/, transport/, publish.rs, consumer/,
                               provision/, backend/{aws,memory}/, events.rs, metrics.rs, retry.rs,
                               redrive.rs and redrive/
crates/fanferro-core/tests/    Rust end-to-end tests against an emulator (aws_emulator.rs)
crates/fanferro-py/src/        PyO3 bindings: runtime.rs (Tokio + asyncio bridge), errors.rs, convert.rs,
                               types.rs, envelopes.rs, client.rs, consumer.rs
python/fanferro/               Python API (client, resources, consumer, routing, codecs, events, ...)
python/fanferro/_core.pyi      Type stubs of the native module - keep in sync with crates/fanferro-py
python/fanferro/AGENT_GUIDE.md Usage guide shipped in the wheel (`fanferro guide`)
tests/unit|integration|e2e     pytest suites (integration runs on the memory broker AND MiniStack)
tests/typing/                  typing tests: assert_type checks of the public API and misuse every type
                               checker must reject (pyright, mypy, ty and pyrefly check them)
examples/                      Runnable examples (executed by tests/unit/test_examples.py)
docs/                          Guides, reference (events/attributes generated), ADRs
skills/fanferro/SKILL.md       Skill for agents of applications using fanferro (copy into a project)
.claude/skills/                Skills for agents developing fanferro (this repository)
scripts/                       check_consistency.py, check_snippets.py (the docs' Python code under each type
                               checker), generate_reference.py, release.py, release_notes.py,
                               pypi_files.py (a release's files that PyPI has already),
                               smoke_test.py (run against every built wheel), benchmark.py,
                               performance_page.py (measures releases and writes docs/performance.md's tables),
                               third_party_licenses.py (writes THIRD-PARTY-LICENSES; texts that crates lack are
                               in scripts/licenses/), check_upgrades.py (releases and this checkout read what each
                               other wrote), mutate_python.py (mutation testing), probe_backends.py and probe_aws_cli.sh
                               (real AWS vs MiniStack, LocalStack and memory)
.github/workflows/             ci.yml, audit.yml, caches.yml, prepare-release.yml, tag-release.yml, release.yml,
                               pr-title.yml
```

## Setup and commands

Requirements: Rust (stable, see `rust-toolchain.toml`), [uv](https://docs.astral.sh/uv/). No Docker.

| Task | Command |
| --- | --- |
| Install/refresh everything (builds the extension) | `uv sync` |
| Most of what CI runs (not: other Python versions and platforms, uvloop, PostgreSQL, the Rust emulator tests, the oldest Rust version, packaging, the audit) | `make check` |
| Python tests (unit + integration on memory and MiniStack + e2e) | `uv run pytest -n auto --dist worksteal` (`make test`; without `-n` they run one at a time, for debugging single tests) |
| Only fast tests (no emulator) | `uv run pytest -n auto --dist worksteal -m "not e2e"` |
| Async tests on uvloop instead of asyncio | `FANFERRO_TEST_EVENT_LOOP=uvloop uv run pytest tests/integration` |
| Rust tests | `cargo test --workspace` |
| Rust e2e against an emulator | `FANFERRO_TEST_ENDPOINT_URL=http://localhost:4566 cargo test -p fanferro-core --test aws_emulator` |
| Lint/format Python | `uv run ruff check --fix python tests examples scripts && uv run ruff format python tests examples scripts` |
| Type check Python | `uv run pyrefly check` (the repository) |
| Type check what applications see (tests/typing, examples) | `make typecheck`: also `uv run pyright`, `uv run pyright --verifytypes fanferro --ignoreexternal`, `uv run mypy`, `uv run ty check` and `uv run pyrefly check --enabled-ignores pyrefly --error unused-ignore tests/typing` |
| Lint/format Rust | `cargo fmt --all && cargo clippy --workspace --all-targets -- -D warnings` |
| Docs drift checks | `uv run python scripts/check_consistency.py` |
| Type-check the Python code of the docs (README, guides, usage guide, skill, docstring examples) | `uv run python scripts/check_snippets.py` (part of `make typecheck`; `--checker pyrefly` for one, `--list` for the snippets; `tests/unit/test_snippets.py` compiles them and runs those fenced ```` ```python run ````) |
| Regenerate the event, attribute and metric reference and `options.pyi` | `uv run python scripts/generate_reference.py` |
| Release wheels for all Linux targets | `make wheels` (maturin + zig, `--profile dist`, like release.yml; `make wheels-fast` takes a `build-wheels` command that is not part of the repository) |
| Smoke-test an installed wheel | `python -I scripts/smoke_test.py` |
| Throughput per message (wall and CPU time) | `uv run python scripts/benchmark.py` (`--endpoint` for MiniStack) |
| Measure a release for docs/performance.md, or compare builds | `uv run --no-project scripts/performance_page.py 0.12.0` (`--against VERSION-OR-WHEEL`; rewrites the page's tables unless `--only NAME` is given) |
| Compare behaviour and errors with real AWS | `uv run python scripts/probe_backends.py run --target memory` (`ministack`, `localstack`, `aws`), then `compare`; raw API calls: `scripts/probe_aws_cli.sh` (see the e2e testing skill) |
| Old and new versions side by side, before a release | `uv run python scripts/check_upgrades.py run` (releases from PyPI on one MiniStack, about a minute); `sample VERSION` records a release's wire format in `tests/samples/wire` |
| Lint GitHub workflows | `uvx --from actionlint-py actionlint` and `uvx zizmor@1.33.1 .github/workflows` (risky patterns, configured in `.github/zizmor.yml`; both part of `make lint`) |
| Run MiniStack manually | `uv run ministack` (port 4566) |
| Regenerate `THIRD-PARTY-LICENSES`, the licence texts of the crates in a wheel (when CI says that it no longer fits `Cargo.lock`) | `uv run --no-project scripts/third_party_licenses.py` (`make licenses`; needs Cargo, builds nothing; a licence it does not know has to be accepted in the script) |
| Known vulnerabilities in the locked dependencies | `make audit` (cargo-audit on `Cargo.lock`, `cargo install cargo-audit --locked` first; pip-audit on `uv.lock`). CI runs it on pull requests that change a lock file, and `audit.yml` every Monday, opening an issue when it fails |

`uv run ...` rebuilds the native extension automatically when Rust sources change (see
`[tool.uv] cache-keys`), with Cargo's `editable` profile (incremental, unstripped, optimized like
`release`; published wheels don't use it): a fresh build takes about two minutes, a rebuild after a small
change a few seconds. The pytest fixture starts MiniStack
on a free port by itself unless `FANFERRO_TEST_ENDPOINT_URL` is set.

## Golden rules

1. **Respect the layer split.** Protocol, timing and I/O → Rust core. Application objects (codecs,
   handlers, hooks, OpenTelemetry) → Python. The binding crate contains conversions only.
2. **Never break the invariants** in docs/architecture.md (at-least-once settlement, bounded
   in-flight, leases protected until settled, stable message ids, transport details invisible,
   fail fast before the network, no I/O on import, graceful shutdown, cheap events, fork safety,
   clean interpreter exit).
3. **Every behaviour change ships with tests, docs and a changelog-worthy commit message.**
   CI enforces formatting, lint, types (pyrefly; pyright, mypy and ty over `tests/typing` and `examples`), clippy `-D warnings`, tests on Python 3.12-3.15 and 3.14t
   (a pull request runs half of those jobs, main all: see Commits, PRs and releases),
   and `scripts/check_consistency.py`.
4. **Both backends.** A new SQS/SNS/S3 operation must be implemented in `backend/aws` *and*
   `backend/memory` and tested against both (integration tests are parametrized).
5. **Errors are actionable.** Validation errors say what to change; AWS errors keep code, request id
   and a retry classification.
6. **Public API is typed and documented.** Google-style docstrings, PEP 695 generics, `from
   __future__ import annotations`, no `Any` where a real type exists. Rust public items need docs
   (`missing_docs` is on); `unsafe` is forbidden.
7. **Do not add required runtime dependencies** to the Python package. Optional integrations are
   imported lazily (see codecs and telemetry).
8. **Wire format changes are breaking changes** (envelopes, reserved attributes, pointer formats):
   keep reading the old format, write an ADR, mention it in the changelog and in the deployment guide's
   "Upgrading fanferro". `tests/unit/test_wire_samples.py` compares with recorded samples of each release.

## Change checklists

Use the matching checklist; the skills in `.claude/skills/` walk through them in detail.

**New or changed option** (client, resource, consumer, policy):
- [ ] Python dataclass/parameter with docstring and validation (`__post_init__` or constructor)
- [ ] Rust config field (serde, `deny_unknown_fields`) + validation, if the core needs it
- [ ] `to_core()` mapping and tests for both
- [ ] `docs/reference/configuration.md` (CI checks every parameter/field is listed) and the guide
- [ ] keyword options: their TypedDict in `fanferro.options`, then `uv run python scripts/generate_reference.py`
  (regenerates the closed stub `options.pyi` that type checkers read)
- [ ] `python/fanferro/AGENT_GUIDE.md` if it changes how applications should be written

**New event kind**:
- [ ] `EventKind` in `crates/fanferro-core/src/events.rs` (variant, name, level, description)
- [ ] `EventKind` in `python/fanferro/events.py` (same order) + `_DEFAULT_LEVELS`
- [ ] emit it (Rust `events.emit(kind, || Event::new(...))` or Python `client.events.emit(...)`)
- [ ] `uv run python scripts/generate_reference.py`; test that it is emitted

**New reserved attribute**: `types/reserved.rs` (and `ALL`), description in
`scripts/generate_reference.py`, regenerate the reference, hide it from `message.attributes` if internal.

**New native API**: Rust binding + `python/fanferro/_core.pyi` (CI compares names and methods) +
Python wrapper + tests.

**New or changed public API (types)**: applications check fanferro with pyright, mypy, ty and
pyrefly (docs/guides/type-checkers.md), so annotate every public attribute, parameter and return
(`pyright --verifytypes` must stay at 100%, without `Any` where a real type exists), add
`assert_type` checks to `tests/typing/`, and a line to `tests/typing/test_misuse.py` for misuse
every checker must reject (with each checker's ignore comment and error code); `make typecheck`
runs all four. Keyword options live in `fanferro.options`: regenerate its closed stub
`options.pyi` with `uv run python scripts/generate_reference.py`.

**New backend operation**: trait method in `backend/mod.rs`, AWS adapter (map errors with
`map_sdk_error`), memory adapter (realistic semantics and error codes), tests in
`backend/memory/tests.rs`, `tests/aws_emulator.rs` or Python e2e.

**New codec / envelope**: implement the protocol, register in defaults only if it needs no
dependency at import, document in `docs/guides/message-formats.md`, round-trip tests incl. errors.

**Bug fix**: reproduce with a failing test first (memory backend if possible, MiniStack if it is a
protocol issue), fix, keep the test.

## Testing guidance

* Rust unit tests live next to the code (`#[cfg(test)] mod tests;`). Use the in-memory broker and
  `#[tokio::test(start_paused = true)]` for anything time-related: tests run instantly and deterministically.
* Property-based tests: Rust's in `crates/fanferro-core/src/properties/` (proptest: every envelope,
  the transport, SNS notifications, claim-check pointers, filter policies, text and attribute
  rules, and the memory broker's SQS queues against a model of SQS: sends, receives, long polls,
  aborted polls, deletes, visibility changes, FIFO groups, deduplication and a redrive policy). A
  decoder or parser of received data gets a property there: any input is refused without a panic,
  and what is written reads back. CI runs 256 cases each; search longer with
  `PROPTEST_CASES=100000 cargo test -p fanferro-core --lib properties` (a few minutes).
  Python's are in `tests/unit/test_properties_*.py` (hypothesis: codecs, matchers and routing,
  option validation, stats, the in-memory idempotency store against a model, outbox relays under
  publish and store failures, messages sent and received through each envelope), a few hundred
  examples each (about 7 s in all); search longer with
  `FANFERRO_HYPOTHESIS_SCALE=50 uv run pytest tests/unit -k properties -n 4`. Keep what they find
  as example-based regression tests too.
* The consumer soak (`crates/fanferro-core/src/consumer/soak.rs`) runs seeded consumers on the
  memory broker while `backend/testing.rs`'s `ChaosSqs` throttles, slows and fails calls (and loses
  answers of calls that applied), restarts consumers mid-flight, uses FIFO queues in some seeds and
  keeps aborted long polls going like SQS (`orphaned_polls`) in half, and checks the invariants: no message lost, no duplicate a lapsed lease or failed settlement does
  not explain, FIFO order, bounded in-flight, a timely close. CI runs five seeds; search longer
  with `FANFERRO_SOAK_SEEDS=500 FANFERRO_SOAK_MESSAGES=2000 cargo test -p fanferro-core --lib
  consumer::soak -- --nocapture` (a failure prints each duplicate's history). The publisher soak
  (`crates/fanferro-core/src/publish/soak.rs`, the same variables, `publish::soak`) sends batches
  and single messages to a standard and a FIFO queue under `ChaosSqs` and checks that what was
  reported sent is stored once, results come back in input order and FIFO groups keep their order.
  The redrive soak (`redrive/soak.rs`, `redrive::soak`) runs redrives one after another until the
  dead-letter queue is empty and checks that nothing is lost and every extra copy is explained; its
  filtered variant runs redrives and deletes by type, some cancelled midway, and checks that what a
  filter skips stays the same message, visible at once, and that FIFO groups keep their order.
* The Python soak (`tests/integration/test_soak.py`, memory broker and MiniStack) publishes from
  several tasks while handlers fail and time out (retried by visibility, or by requeued copies; in
  one seed with every payload offloaded and deleted on ack) and consumers are stopped mid-flight,
  and checks that every message succeeds or is dead-lettered after
  its attempts, that stops keep to their policy, and, from the third round on, that tasks, threads,
  file descriptors and traced memory stay flat; on FIFO queues, that a group's messages are handled
  one at a time and in order; with batch routes whose batches fail in whole or in part, that no
  message is in two batches at once; and the Lambda handler's batch item failures, batch routes
  included. CI runs one round; search longer with `FANFERRO_SOAK_ROUNDS=20
  FANFERRO_SOAK_MESSAGES=1000 uv run pytest tests/integration/test_soak.py -n 4` (and
  `FANFERRO_TEST_EVENT_LOOP=uvloop`).
* What an operator reads must agree: the consumer soaks count every event and compare them at the end with
  `consumer.stats()` and the engine's counters, and the gauges must be 0 after a stop. `tests/reports.py` does it for
  any Python test of consumers that fail and restart; a new event or counter that tells the same goes in its tables.
* Fleets (`tests/unit/test_fleet.py`): several processes that share nothing but a queue, on a clock of their own that
  never waits, so an hour takes milliseconds. Each runs the real Python `Consumer` on a model of SQS and of the engine
  (`tests/fleet.py`: receive counts, FIFO groups, receipt handles, a redrive policy, heartbeats), while processes crash,
  stall past their leases or are replaced, with the options drawn per seed. Whatever depends on what another process
  did with a message (attempts, claims, hand-backs) gets its scenario there. CI runs 60 seeds in 2 s; search longer with
  `FANFERRO_SOAK_ROUNDS=2400 uv run pytest tests/unit/test_fleet.py -n 4` (30 s).
* The network (`tests/e2e/test_network_faults.py`, MiniStack behind `tests/fault_proxy.py`): a proxy that
  refuses, resets, freezes or cuts connections, answers in AWS's place, breaks batch answers, delays them or
  has a clock of its own, per operation, before the call reached MiniStack or after it was applied. A change
  to `backend/aws`, retries or timeouts gets its faults there; `calls` tells what arrived and when.
  `tests/e2e/test_network_soak.py` mixes them: publishers, a consumer for each of a standard, a FIFO and a topic's
  queue, an outbox relay, a redrive, offloaded payloads and credentials that expire, under spells of broken calls,
  one operation broken at every call, outages, clocks that are wrong and sources of credentials that fail. Nothing may
  be lost, out of order or left behind, and all is well within a minute after it. CI runs one seed for 12 seconds;
  search longer with `FANFERRO_SOAK_ROUNDS=20 FANFERRO_SOAK_SECONDS=60 uv run pytest
  tests/e2e/test_network_soak.py -n 3` (`FANFERRO_SOAK_SEED` is the first seed; a seed draws the same weather, but
  what it hits depends on the timing).
* The life cycle (`tests/unit/test_properties_lifecycle.py`): a state machine calls start, run, stop, close, cancel and the
  like in any order while handlers fail, hang, ignore their cancellation or stop what runs them, and checks that all ends in
  time, nothing is handled after a stop and no task, error or message is left behind. A change to starting or stopping gets
  an example test in `tests/integration/test_stops.py`; search longer with `FANFERRO_HYPOTHESIS_SCALE=12`.
* Races between threads: `tests/unit/test_threads.py` (several event loops in threads, each with a
  client of its own; what clients share) and the exit and fork tests of
  `tests/unit/test_interpreter_lifecycle.py`. CI runs three rounds; search longer with
  `FANFERRO_THREAD_ROUNDS=50 uv run pytest tests/unit/test_threads.py
  tests/unit/test_interpreter_lifecycle.py -n 4`. Run them without the GIL too, where threads really
  overlap: `UV_PROJECT_ENVIRONMENT=/tmp/v3.14t uv sync --python 3.14t`, then
  `/tmp/v3.14t/bin/python -m pytest` (its extension lies next to the ordinary one).
* Mutation testing finds behaviour no test pins (not in CI: too slow). Rust: `cargo install
  cargo-mutants --locked`, then one file at a time from a worktree of its own (`git worktree add
  /tmp/mutants HEAD --detach`: `--in-place` edits its sources) with a target dir of its own:
  `CARGO_TARGET_DIR=/tmp/mutants-target CARGO_PROFILE_DEV_DEBUG=0 cargo mutants --in-place -p
  fanferro-core -C --lib --timeout 25 -f crates/fanferro-core/src/consumer/settle.rs` (`-C --lib`
  leaves out the emulator tests). Without debug info a mutant rebuilds in about 5 s instead of
  25-180 s. Don't share the checkout's target dir: Cargo names a workspace member's test binary the
  same whatever its path, so builds in the checkout and the worktree overwrite each other's binary
  and either side may run the other's code. Without `--in-place` cargo-mutants copies the tree, and
  every copy rebuilds all dependencies (minutes, gigabytes of disk); `-j` above 1 only adds
  contention on 4 CPUs. Survivors land in `mutants.out/missed.txt`; timeouts are mutants the tests
  caught by hanging. Confirm a survivor by applying it by hand before writing its test.
  Python: `uv run python scripts/mutate_python.py run python/fanferro/routing.py --out
  /tmp/mutate-routing --tests <test files> --workers 3 --pytest-args="-n 6"` (`list` and `show`
  first; `--lines 200-480` keeps to the functions you are after, and mutant ids depend on it). It
  tests each mutant in a copy of the repository of its own, several at once (the tests mostly
  wait), and leaves annotations, strings and keyword-only markers alone; mutmut 2 cannot read most
  of the package (parso refuses PEP 695 syntax). A survivor of a narrow `--tests` selection may be
  killed elsewhere: check it against all of `tests/unit` and `tests/integration` (`-m "not e2e"`),
  or with the test you write for it, which must fail with the mutant applied (`apply --out
  <copy>`). Equivalent mutants and message wording make up many survivors; documented defaults,
  boundaries and option values were the ones worth a test. Scopes worth running again:
  `consumer/settle.rs`, `consumer/lease.rs`, `consumer/poller.rs` and `consumer/heartbeat.rs` in
  Rust (gaps found in each), `idempotency.py`, `payloads.py`, `aws_lambda.py` and the parts of
  `consumer.py` not run yet (start, stop, drain, health) in Python.
* Python integration tests use the `client_factory` fixture → each scenario runs on the memory
  broker and on MiniStack. Use unique resource names (`name` fixture) and `wait_time=1`.
* CI runs pytest in parallel (`-n auto --dist worksteal`, one MiniStack per worker): a test must not
  depend on another having run, in the same process or before it, and wall-clock bounds must
  leave room for a loaded machine.
* Prefer asserting on events, `consumer.stats()`, `queue.approximate_count()` over sleeping.
  Helpers: `fanferro.testing` (`wait_for`, `consume_until`, `drain`, `peek`, `record_published`).
* Time-sensitive tests: keep visibility timeouts ≥ 2 s and use generous `wait_for` timeouts; a test
  that is flaky on MiniStack usually reveals a real protocol subtlety (see ADR 0007).
* Real AWS is the reference, not MiniStack (ADR 0011): `docs/parity/README.md` lists how AWS,
  MiniStack, LocalStack and the memory broker differ. Model AWS behaviour in the memory broker; test
  what MiniStack gets wrong on the memory broker only.
* Examples are tests: if you change the API, update `examples/` (they run in CI).

## Documentation duties

Update in the same change: the relevant guide in `docs/guides/`, `docs/reference/*`
(generated files via the script), `python/fanferro/AGENT_GUIDE.md` and `skills/fanferro/SKILL.md`
for user-facing behaviour, `docs/architecture.md` for structural changes, a new ADR for decisions,
docstrings everywhere. README stays short and links to the docs.

Code in the docs is checked like code (`scripts/check_snippets.py`): every ```` ```python ```` block
of the README, the guides, the reference, the usage guide and the skill, and every docstring example
(an indented block after `::`), must type-check under pyrefly, pyright (strict), mypy (`--strict`)
and ty. Names a snippet assumes (`client`, `OrderPlaced`, the application's helpers) come from
`scripts/snippet_prelude.pyi`: add one there rather than defining it in the doc when the doc does
not need it. Fence a complete example ```` ```python run ```` to run it on the memory broker too
(`fanferro.Client` builds memory clients, `run()` stops once the queues are idle; message classes
it does not define come from `scripts/snippet_prelude.py`), and code that cannot type-check on
purpose ```` ```python fragment ```` with a sentence saying why.

## Commits, PRs and releases

* Conventional commits (`feat:`, `fix:`, `perf:`, `refactor:`, `docs:`, `test:`, `ci:`, `chore:`;
  `feat!:`/`BREAKING CHANGE:` for breaking changes). PR titles are checked; squash merges use them;
  the changelog is generated from them by git-cliff (`cliff.toml`).
* Pull requests are squash-merged: the title becomes the subject of the commit on main and its
  changelog line, the description its body. Write descriptions for that history, with no
  instructions for whoever merges, and each paragraph and list item on a single line: GitHub wraps
  them at 72 columns in the squash commit. Split large changes into stacked pull requests that each
  pass CI.
* Which pytest jobs run: main, a release's pull request and runs started by hand have all 14 (Python 3.12-3.15 on
  Linux x86_64 and arm64, 3.14t, 3.12 and 3.15 on macOS and Windows, uvloop); other pull requests seven: Linux x86_64
  with 3.12.3, 3.13 (with PostgreSQL and coverage) and 3.14t, arm64 with 3.15, macOS with 3.15, Windows with 3.12, and
  uvloop. The label `full-ci`, added before a push, asks for all of them: use it once for changes to the event
  loop, the binding (`crates/fanferro-py`), a platform or Python version left out, or CI itself.
* Agents that can push to GitHub work like any contributor: they branch, commit, push, open their
  pull requests with `gh pr create`, follow the checks and answer reviews themselves, without
  handing anything over. Pushed commits are never amended, rebased or force-pushed; branches are
  brought up to date by merging. `.claude/skills/fanferro-pull-requests` covers pull requests,
  stacks, updates after reviews and merges, and failed checks; an agent that cannot push hands
  over a publish kit instead (`kits.md` in that skill).
* Versions: one version for the workspace (`Cargo.toml` `[workspace.package]`) - the Python package
  takes it from the binding crate. 0.x: breaking changes bump the minor version.
* Release: run the "Prepare release" workflow (or `uv run --no-project scripts/release.py <version>`)
  → polish the generated CHANGELOG.md section and squash-merge the release PR → the `v<version>` tag
  is created → `release.yml` builds wheels (Linux x86_64/aarch64 glibc+musl, macOS, Windows) and the
  sdist, smoke-tests them, waits for CI on the tagged commit, drafts the GitHub release with the
  changelog section as notes, publishes to PyPI (trusted publishing) once a person has approved the
  upload, and then makes the GitHub release public. The release PR runs the
  same builds and smoke tests first (when it is opened with the `RELEASE_TOKEN` secret, which lets
  it start workflows), and `ci-ok` waits for them when a pull request changes the version. See `.claude/skills/fanferro-release`.

## Things to avoid

* Calling into Python from Rust threads (events are pulled, see ADR 0004; results are handed to
  the event loop, see ADR 0009).
* Threads or Tokio runtimes outside `crates/fanferro-py/src/runtime.rs`, or awaitables not created
  with `runtime::future_into_py` (or `runtime::pending_future` for settlements): they would
  outlive the `atexit` shutdown of the runtime.
* Holding a `parking_lot` lock across `.await`.
* Long `wait_time` in tests; `time.sleep` in async code; global state in Python modules.
* Logging message bodies (they may contain personal data) - log ids and types.
* Weakening validation to make a test pass; skipping the memory backend implementation.
