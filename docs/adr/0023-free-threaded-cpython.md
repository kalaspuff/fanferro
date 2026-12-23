# 0023: Free-threaded CPython has builds of its own, and clients still belong to one event loop

Status: Accepted

## Context

fanferro ships one abi3 wheel per platform, which free-threaded builds of CPython (`python3.14t`) cannot
load: `import fanferro` raised an `ImportError` (#396). CPython declared those builds supported in 3.14, the
libraries fanferro integrates with have wheels for them that leave the GIL off, and `uv` may pick one when it
is asked for "3.15".

A spike (Linux aarch64, 4 CPUs, CPython 3.14.8) built the unchanged binding for 3.14t and ran the whole
suite on it. One event loop costs about the same (consuming a little less CPU per message, publishing up
to 13% more, 8 MiB more memory). Four loops in threads, each with a client of its own, publish and
consume 72,000 messages per second instead of 34,000: with the GIL, threads add nothing.

## Decision

* The module declares `gil_used = false`. That claims the binding never relies on the GIL for exclusion.
  The compiler checks most of it (frozen classes, `Send + Sync`, no `unsafe`); the rules for locks and
  Python, which it cannot check, are written down in `crates/fanferro-py/src/lib.rs`.
* What fanferro promises across threads does not depend on the build: a client belongs to one event loop,
  and a process may run any number of them in threads. What their clients may share, and what may be
  called from any thread, is in the deployment guide. Making a client usable from every thread would put
  locks on each message's path for something `asyncio.run_coroutine_threadsafe` does.
* Each free-threaded version gets version-specific builds (`cp314t`, `cp315t`) from the same source tree,
  where PyO3 leaves the stable ABI out by itself. The abi3 wheels stay as they are. A release grows by
  one wheel of about 7.7 MB per platform and version (from 9 files and about 63 MB to 25 files and about
  186 MB), and each build job by a few minutes per version, since the dependencies are
  compiled once.
* CI runs the whole suite on 3.14t on one platform. Stress tests run event loops in threads, exit and
  fork meanwhile (`tests/unit/test_threads.py`, `tests/unit/test_interpreter_lifecycle.py`).

## Alternatives

* **`abi3t`** (PEP 803), the stable ABI that free-threaded builds load from 3.15 on, would need no new wheel
  per version, though 3.14t still would. maturin tags such a wheel for the ordinary builds of 3.15 and later
  too, and installers would prefer it to the abi3 wheel there: every user of 3.15 would get another build
  because of this one. Worth another look once 3.14t is gone.
* **Free-threaded 3.13** was experimental in CPython, and PyO3 no longer supports it.

## Consequences

* A new free-threaded version of CPython needs a line in the release matrix, unlike an ordinary one. Until
  then it builds fanferro from source.
* protobuf runs its pure Python implementation on free-threaded builds, so its messages cost more there.
* A lock must never be held while Python runs: without the GIL, a garbage collection stops every attached
  thread, and one that waits for a lock whose holder waits for the collection never stops.
