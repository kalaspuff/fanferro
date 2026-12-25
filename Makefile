# Development tasks. All Python commands run through uv, which rebuilds the native
# extension when Rust sources change.

.PHONY: help sync check lint fmt typecheck test test-fast test-rust e2e-rust docs-check audit reference licenses wheels wheels-fast clean

help:  ## List targets
	@grep -E '^[a-z0-9-]+:.*##' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-12s %s\n", $$1, $$2}'

sync:  ## Install dependencies and build the extension
	uv sync

check: lint typecheck docs-check test-rust test  ## Most of what CI runs

lint:  ## Format check and lint (Rust + Python)
	cargo fmt --all -- --check
	cargo clippy --workspace --all-targets -- -D warnings
	uv run ruff format --check python tests examples scripts
	uv run ruff check python tests examples scripts
	uvx --from actionlint-py actionlint
	uvx zizmor@1.33.1 .github/workflows

fmt:  ## Format and auto-fix
	cargo fmt --all
	uv run ruff format python tests examples scripts
	uv run ruff check --fix python tests examples scripts

typecheck:  ## Python type checking: pyrefly over the repository; pyright, mypy, ty and pyrefly over tests/typing, examples and the docs' snippets
	uv run pyrefly check
	uv run pyrefly check --enabled-ignores pyrefly --error unused-ignore tests/typing
	uv run pyright
	uv run pyright --verifytypes fanferro --ignoreexternal
	uv run mypy
	uv run ty check
	uv run python scripts/check_snippets.py

test:  ## Python tests (unit, integration on memory + MiniStack, e2e), one worker per CPU
	uv run pytest -n auto --dist worksteal

test-fast:  ## Python tests without the emulator
	uv run pytest -n auto --dist worksteal -m "not e2e"

test-rust:  ## Rust unit tests
	cargo test --workspace

e2e-rust:  ## Rust end-to-end tests (needs FANFERRO_TEST_ENDPOINT_URL)
	cargo test -p fanferro-core --test aws_emulator

docs-check:  ## Code/docs consistency checks, and THIRD-PARTY-LICENSES against Cargo.lock
	uv run python scripts/check_consistency.py
	uv run python scripts/third_party_licenses.py --check

audit:  ## Known vulnerabilities in the locked Rust and Python dependencies (needs cargo-audit: cargo install cargo-audit --locked)
	cargo audit --deny unsound --deny yanked
	@mkdir -p target
	uv export --format requirements-txt --frozen --all-extras --all-groups --no-emit-project --quiet -o target/audit-requirements.txt
	uvx pip-audit==2.10.1 --strict --disable-pip --require-hashes -r target/audit-requirements.txt

reference:  ## Regenerate generated reference docs
	uv run python scripts/generate_reference.py

licenses:  ## Regenerate THIRD-PARTY-LICENSES (after a change of Cargo.lock)
	uv run --no-project scripts/third_party_licenses.py

# Free-threaded CPython needs a wheel for each of its versions; the abi3 wheel serves the others.
FREE_THREADED ?= 3.14t 3.15t
WHEEL_TARGETS ?= x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu x86_64-unknown-linux-musl aarch64-unknown-linux-musl

wheels:  ## Release wheels (dist profile) for x86_64/aarch64 × glibc/musl, built like release.yml (needs zig)
	@for target in $(WHEEL_TARGETS); do \
		case $$target in *-musl) compat=musllinux_1_2 ;; *) compat=manylinux2014 ;; esac; \
		build="maturin build --locked --profile dist --zig --target $$target --compatibility $$compat --out target/wheels"; \
		echo "==> $$target ($$compat)"; \
		$$build || exit 1; \
		for python in $(FREE_THREADED); do \
			echo "==> $$target ($$compat, $$python)"; \
			$$build --interpreter $$python || exit 1; \
		done; \
	done

wheels-fast:  ## Quicker Linux wheels with the release profile (build-wheels)
	build-wheels -o target/wheels

clean:  ## Remove build artifacts
	cargo clean
	rm -rf target/wheels .pytest_cache .ruff_cache
