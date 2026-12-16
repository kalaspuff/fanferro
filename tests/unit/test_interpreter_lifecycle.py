"""Process-level behaviour: interpreter exit and fork() with the Tokio runtime running.

Each scenario runs in a fresh interpreter, because it ends (or forks) the process.
"""

from __future__ import annotations

import os
import subprocess
import sys
import textwrap

import pytest

PUBLISH_AND_EXIT = """
import asyncio
from fanferro.testing import memory_client

async def main():
    client = memory_client()
    topic = client.topic("t")
    async with client:
        await topic.publish({"n": 1}, type="t")

asyncio.run(main())
print("done")
"""


def run_python(code: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-X", "faulthandler", "-c", textwrap.dedent(code)],
        capture_output=True,
        encoding="utf-8",
        timeout=60,
        check=False,
    )


def test_importing_fanferro_leaves_out_what_only_some_paths_need() -> None:
    # Optional integrations are imported when used, and so are modules that only a few paths
    # need and that cost memory in every process (hashlib: 1.3 MiB of resident memory).
    result = run_python("""
        import sys
        import fanferro, fanferro.idempotency, fanferro.testing
        print(sorted({"hashlib", "msgspec", "opentelemetry", "pydantic", "google.protobuf"} & set(sys.modules)))
    """)
    assert (result.returncode, result.stdout.strip()) == (0, "[]"), result.stderr


def test_free_threaded_builds_get_a_clear_import_error() -> None:
    # A free-threaded CPython (3.14t) cannot load the abi3 extension and failed with "SystemError:
    # init function of _core returned uninitialized object". Simulated: the extension does not load
    # and the build reports Py_GIL_DISABLED.
    result = run_python("""
        import sys
        import sysconfig

        sys.modules["fanferro._core"] = None  # importing it raises ImportError
        get_config_var = sysconfig.get_config_var
        sysconfig.get_config_var = lambda name: 1 if name == "Py_GIL_DISABLED" else get_config_var(name)
        try:
            import fanferro
        except ImportError as error:
            print(error)
    """)
    assert result.returncode == 0, result.stderr
    assert "does not support free-threaded CPython builds" in result.stdout, result.stdout + result.stderr


def test_exiting_right_after_awaiting_does_not_crash() -> None:
    # Regression: Tokio threads delivered results to Python while CPython 3.12 finalized and were
    # killed with pthread_exit (segfault at exit, most runs). The runtime now stops in atexit.
    for _ in range(5):
        result = run_python(PUBLISH_AND_EXIT)
        assert (result.returncode, result.stdout.strip()) == (0, "done"), result.stderr


def test_exiting_with_a_running_consumer_does_not_crash() -> None:
    result = run_python("""
        import asyncio
        import fanferro
        from fanferro.testing import memory_client

        async def main():
            client = memory_client()
            queue = client.queue("q")
            consumer = client.consumer(queue, wait_time=5)

            @consumer.default
            async def handle(message: fanferro.Message[bytes]) -> None:
                await asyncio.sleep(10)

            await client.__aenter__()
            await queue.send(b"x", type="x")
            asyncio.get_running_loop().create_task(consumer.run(install_signal_handlers=False))
            await asyncio.sleep(0.5)
            # Return without stopping the consumer or closing the client.

        asyncio.run(main())
        print("done")
    """)
    assert (result.returncode, result.stdout.strip()) == (0, "done"), result.stderr


def test_awaitables_fail_cleanly_after_shutdown() -> None:
    result = run_python("""
        import asyncio
        import fanferro
        from fanferro import _core
        from fanferro.testing import memory_client

        async def main():
            client = memory_client()
            topic = client.topic("t")
            async with client:
                await topic.publish({"n": 1}, type="t")
                _core._shutdown()  # what atexit does
                try:
                    await topic.publish({"n": 2}, type="t")
                except fanferro.ShutdownError as error:
                    print("ShutdownError:", error)

        asyncio.run(main())
    """)
    assert result.returncode == 0, result.stderr
    assert "ShutdownError: fanferro is shut down" in result.stdout, result.stdout + result.stderr


@pytest.mark.skipif(
    sys.platform != "linux" or not hasattr(os, "fork"),
    reason="fork() of a multi-threaded process is only dependable on Linux",
)
def test_fork_child_gets_a_fresh_runtime() -> None:
    result = run_python("""
        import asyncio
        import os
        import warnings
        import fanferro
        from fanferro.testing import memory_client

        warnings.simplefilter("ignore", DeprecationWarning)  # "multi-threaded process" fork warning

        async def publish(client, label):
            topic = client.topic("t")
            async with client:
                await topic.publish({"n": 1}, type="t")
            print(label, "published", flush=True)

        parent_client = memory_client()
        asyncio.run(publish(parent_client, "parent"))

        pid = os.fork()
        if pid == 0:
            try:
                asyncio.run(publish(parent_client, "child-with-parent-client"))
            except fanferro.ShutdownError as error:
                print("child refused the parent's client:", "before fork()" in str(error), flush=True)
            asyncio.run(publish(memory_client(), "child"))
            os._exit(0)
        _, status = os.waitpid(pid, 0)
        print("child exit status", os.waitstatus_to_exitcode(status))
    """)
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == [
        "parent published",
        "child refused the parent's client: True",
        "child published",
        "child exit status 0",
    ], result.stdout + result.stderr


@pytest.mark.skipif(
    sys.platform != "linux" or not hasattr(os, "fork"),
    reason="fork() of a multi-threaded process is only dependable on Linux",
)
def test_fork_while_runtime_threads_complete_futures_does_not_hang_the_child() -> None:
    # Regression: the child closed the event loop bridges it inherited, which takes a lock that a
    # runtime thread of the parent may have held at fork() (it queues finished futures there). That
    # thread does not exist in the child, so the child waited for the lock forever inside fork().
    result = run_python("""
        import asyncio
        import os
        import threading
        import time
        import warnings
        from fanferro.testing import memory_client

        warnings.simplefilter("ignore", DeprecationWarning)  # "multi-threaded process" fork warning
        running = threading.Event()
        stop = threading.Event()

        async def complete_futures():
            core = await memory_client()._core()
            while not stop.is_set():
                # Completed by runtime threads on their timers, whatever the main thread does.
                await asyncio.gather(*(core.next_events(1, 0.0) for _ in range(200)))
                running.set()

        thread = threading.Thread(target=asyncio.run, args=(complete_futures(),), daemon=True)
        thread.start()
        running.wait(10)
        forks = hung = 0
        deadline = time.monotonic() + 5
        while forks < 150 and time.monotonic() < deadline:
            pid = os.fork()
            if pid == 0:
                os._exit(0)
            forks += 1
            waited = time.monotonic() + 2
            while os.waitpid(pid, os.WNOHANG) == (0, 0):
                if time.monotonic() > waited:
                    hung += 1
                    os.kill(pid, 9)
                    os.waitpid(pid, 0)
                    break
                time.sleep(0.001)
        stop.set()
        thread.join(5)
        print("forks", forks > 20, "hung", hung, flush=True)
    """)
    assert result.returncode == 0, result.stderr
    assert result.stdout.split() == ["forks", "True", "hung", "0"], result.stdout + result.stderr


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork()")
def test_a_child_refuses_what_its_parent_created_instead_of_reporting_its_state() -> None:
    # Regression: a MemoryBroker created before fork() could deadlock the child (a runtime thread of
    # the parent may have held its lock), and a consumer's stats(), health() and pause() in the
    # child read the parent's state: an inherited consumer looked healthy and running.
    result = run_python("""
        import asyncio
        import os
        import warnings
        import fanferro
        from fanferro.testing import memory_client

        warnings.simplefilter("ignore", DeprecationWarning)  # "multi-threaded process" fork warning

        async def start():
            client = memory_client()
            queue = client.queue("q")
            consumer = client.consumer(queue, wait_time=1)

            @consumer.default
            async def handle(message: fanferro.Message[bytes]) -> None: ...

            await client.__aenter__()
            await consumer.start()
            return client, consumer

        loop = asyncio.new_event_loop()
        client, consumer = loop.run_until_complete(start())
        pid = os.fork()
        if pid == 0:
            refused = []
            for name, call in [
                ("broker", lambda: client.broker.queue_urls()),
                ("new client of the broker", lambda: asyncio.run(memory_client(broker=client.broker).connect())),
                ("stats", consumer.stats),
                ("health", consumer.health),
                ("pause", consumer.pause),
                ("metrics", client.metrics),
            ]:
                try:
                    call()
                except fanferro.ShutdownError as error:
                    refused.append(name if "before fork()" in str(error) else f"{name}: {error}")
            print(refused, "before fork()" in repr(client.broker), flush=True)
            os._exit(0)
        _, status = os.waitpid(pid, 0)
        print("child exit status", os.waitstatus_to_exitcode(status), consumer.stats().state, flush=True)
        loop.run_until_complete(client.close())
    """)
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == [
        "['broker', 'new client of the broker', 'stats', 'health', 'pause', 'metrics'] True",
        "child exit status 0 running",
    ], result.stdout + result.stderr
