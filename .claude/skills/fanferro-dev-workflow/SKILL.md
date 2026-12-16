---
name: fanferro-dev-workflow
description: Default workflow for any change to the fanferro library (Rust core, PyO3 bindings, Python API) - where code belongs, test-first steps, docs to update, and the checks to run before finishing. Use for every feature, fix or refactor in this repository.
---

# Changing fanferro

1. **Orient.** Read `AGENTS.md` and the parts of `docs/architecture.md` you touch. Decide the layer:
   protocol/timing/I/O → `crates/fanferro-core`; Python objects, handlers, hooks, OpenTelemetry →
   `python/fanferro`; conversions only → `crates/fanferro-py`.
2. **Write the failing test first.**
   - Rust logic: unit test next to the code using the in-memory broker
     (`MemoryBroker::new(...).backend()`) and `#[tokio::test(start_paused = true)]` for timing.
   - Python behaviour: `tests/integration/...` with the `client_factory` fixture (runs on memory and
     MiniStack), or `tests/unit/...` for pure logic.
   - Code that reads received data (envelopes, the transport, parsers): a property next to the
     others in `crates/fanferro-core/src/properties/` (proptest), besides the example test.
   - Codecs, matchers and routing, option validation and stats: extend their properties
     (hypothesis) in `tests/unit/test_properties_*.py`.
   - Consumer engine changes (leases, heartbeats, settlement, shutdown): run the soak for a few
     hundred seeds too (AGENTS.md, testing guidance); a duplicate or lost message it finds is a bug.
     Changes to the Python consumer, its shutdown or the Lambda handler: run the Python soak
     (`tests/integration/test_soak.py`) for a few rounds, on uvloop too.
   - Changes to settlement, leases, heartbeats or backoff (`consumer/settle.rs`, `consumer/lease.rs`,
     `consumer/heartbeat.rs`, `retry.rs` in `crates/fanferro-core/src/`), or to the idempotency
     store: run cargo mutants (or `scripts/mutate_python.py`) on the file you changed (AGENTS.md, testing guidance,
     has the fast setup) and pin each surviving mutant that changes behaviour with a test.
3. **Implement** following the surrounding style (docstrings, typed, small functions, clear errors).
   Rust: no `unsafe`, no locks across `.await`, map AWS errors with `map_sdk_error`.
   Python: PEP 695 generics, `from __future__ import annotations`, no new required dependencies.
4. **Wire through every layer** the change crosses:
   - native API → `crates/fanferro-py` + `python/fanferro/_core.pyi`
   - config → Rust serde struct + Python dataclass `to_core()` + `docs/reference/configuration.md`
   - events → see the `fanferro-add-event-kind` skill
   - public API → typed for every checker applications use (pyright, mypy, ty, pyrefly):
     `assert_type` checks in `tests/typing/`, misuse they must reject in `tests/typing/test_misuse.py`
     (each checker's own ignore comment), keyword options in `fanferro.options` (then
     `uv run python scripts/generate_reference.py` for its closed stub `options.pyi`)
5. **Document**: guide in `docs/guides/`, `python/fanferro/AGENT_GUIDE.md` + `skills/fanferro/SKILL.md`
   for user-facing behaviour, ADR in `docs/adr/` for decisions, examples if the API changed.
6. **Verify** (all must pass):
   ```bash
   cargo fmt --all && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace
   uv run ruff format python tests examples scripts && uv run ruff check python tests examples scripts
   make typecheck   # pyrefly; pyright (strict, --verifytypes), mypy --strict, ty over tests/typing + examples
                    # and the docs' snippets (scripts/check_snippets.py)
   uv run python scripts/check_consistency.py
   uv run pytest -n auto --dist worksteal
   ```
   (`make check` runs all of them.)

   Two things CI tests that a default local run doesn't:
   - **Text encodings.** CI's test jobs set `PYTHONWARNDEFAULTENCODING=1`, so a file opened or a
     process run in text mode without an encoding raises `EncodingWarning`, which fails the test
     (it would read the locale's encoding, cp1252 on Windows). Pass `encoding="utf-8"` to
     `open()`, `read_text()`, `write_text()` and `subprocess.run()` (in place of `text=True`), and
     run `PYTHONWARNDEFAULTENCODING=1 uv run pytest -n auto --dist worksteal` to check.
   - **Python 3.12.3**, the oldest 3.12 CI tests (Ubuntu 24.04's; its `typing` differs from later
     3.12 releases). Reproduce in an environment of its own, which leaves `.venv` alone:
     ```bash
     export UV_PROJECT_ENVIRONMENT=.venv-3.12.3
     uv sync -p 3.12.3 && uv run -p 3.12.3 pytest -n auto --dist worksteal
     ```
7. **Commit** with a conventional commit message (`feat(consumer): ...`, `fix(transport): ...`);
   breaking changes use `feat!:` and an explanation - they feed the changelog. Push and open the
   pull request (or a stack of them) yourself with `fanferro-pull-requests`; only an agent that
   cannot push hands over a publish kit.
