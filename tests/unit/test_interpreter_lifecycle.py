"""Process-level behaviour: interpreter exit and fork() with the Tokio runtime running.

Each scenario runs in a fresh interpreter, because it ends (or forks) the process.
"""

from __future__ import annotations

import os
import random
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


# Rounds of the tests that look for races: search longer with, say, 50.
ROUNDS = int(os.environ.get("FANFERRO_THREAD_ROUNDS", "3"))


on_linux = pytest.mark.skipif(
    sys.platform != "linux" or not hasattr(os, "fork"),
    reason="fork() of a multi-threaded process is only dependable on Linux",
)


def run_python(code: str, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-X", "faulthandler", "-c", textwrap.dedent(code), *args],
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


def test_free_threaded_builds_without_an_extension_get_a_clear_import_error() -> None:
    # A free-threaded CPython cannot load the abi3 extension (3.14t failed with "SystemError: init
    # function of _core returned uninitialized object"), nor one built for another version of it.
    # Simulated: the extension does not load and the build reports Py_GIL_DISABLED.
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
    assert "was not built for this interpreter (free-threaded python3." in result.stdout, result.stdout + result.stderr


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


@on_linux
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


@on_linux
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


BUSY_THREADS = """
    import asyncio, logging, os, sys, threading, time, warnings
    import fanferro
    from fanferro.testing import memory_client

    warnings.simplefilter("ignore", DeprecationWarning)  # fork() with threads
    # Not fanferro's to fix: a daemon thread that CPython stops for good while it logs keeps
    # logging's locks and stderr's. Finalizing then waits for the first to log an exception nobody
    # retrieved, or aborts on the second ("could not acquire lock for <_io.BufferedWriter
    # name='<stderr>'> at interpreter shutdown"). So nothing logs here, nor takes a lock to decide.
    logging.Logger.isEnabledFor = lambda logger, level: False
    delay = float(sys.argv[1])
    working = threading.Semaphore(0)

    async def main():
        client = memory_client()
        queue = client.queue("q", dead_letter=fanferro.DeadLetterQueue("dlq"))
        consumer = client.consumer(queue, wait_time=1)

        @consumer.default
        async def handle(message: fanferro.Message[bytes]) -> None:
            working.release()

        async with client, consumer:
            while True:
                await asyncio.gather(*(queue.send(b"x", type="t") for _ in range(10)))

    def run():
        while True:
            try:
                asyncio.run(main())
            except fanferro.ShutdownError:
                return

    for _ in range(4):
        threading.Thread(target=run, daemon=True).start()
"""


def test_exiting_while_threads_use_fanferro_does_not_crash_or_hang() -> None:
    # Daemon threads go on while the interpreter shuts the runtime down and finalizes: right after
    # they started (the runtime may be starting too) and in the middle of their work. Regression: a
    # consumer started on the runtime that had just shut down waited for itself, attached to the
    # interpreter, which then never finished (about 1 exit in 15 without the GIL).
    # Finalizing with daemon threads is safe on CPython 3.14 with the GIL only, whatever they run:
    # without it, the interpreter waits for a lock of a dict or a type that a thread it stopped for good
    # holds (about 1 exit in 300), and before 3.14 it ends threads with pthread_exit(), which aborts in
    # the Rust frames of any extension. There the process ends once fanferro has shut down and
    # garbage collections, which take the GIL or stop every thread, show that none is stuck.
    chance = random.Random(7)
    code = (
        """
    import atexit, gc, os, sys, sysconfig, time

    def after_shutdown():  # registered before fanferro's own hook, so it runs after it
        for _ in range(10):
            gc.collect()
            time.sleep(0.005)
        os._exit(0)

    if sys.version_info < (3, 14) or sysconfig.get_config_var("Py_GIL_DISABLED"):
        atexit.register(after_shutdown)
"""
        + BUSY_THREADS
        + """
    time.sleep(delay)
    print("done", flush=True)
"""
    )
    for _ in range(ROUNDS * 4):
        delay = chance.choice([0.0, chance.random() * 0.02, chance.random() * 0.3])
        result = run_python(code, str(delay))
        assert result.returncode == 0, f"{result.returncode} after {delay} s: {result.stderr[-3000:]}"
        assert result.stdout.strip() == "done"
        assert "Fatal Python error" not in result.stderr
        assert "panicked" not in result.stderr


@on_linux
def test_a_forked_child_finds_no_lock_of_fanferro_held() -> None:
    # Regression: a client created in one thread while another forked left the lock of the shared
    # OpenTelemetry instruments held in the child, whose first client then waited for it forever.
    # The in-memory stores, which threads may share, have locks too.
    result = run_python("""
        import asyncio, os, threading, warnings
        from fanferro import _fork
        from fanferro.idempotency import InMemoryIdempotencyStore
        from fanferro.outbox import InMemoryOutbox
        from fanferro.testing import memory_client

        warnings.simplefilter("ignore", DeprecationWarning)  # fork() with threads

        store, outbox = InMemoryIdempotencyStore(), InMemoryOutbox()

        async def use():
            await store.claim("key", lock_ttl=60)
            await outbox.claim_batch(10)
            async with memory_client() as client:
                await client.queue("q").send({"n": 1}, type="t")

        asyncio.run(use())
        locks, held, done = list(_fork._LOCKS), threading.Barrier(2), threading.Event()

        def hold():
            for lock in locks:
                lock.__enter__()
            held.wait()
            done.wait()

        holder = threading.Thread(target=hold)
        holder.start()
        held.wait()
        pid = os.fork()
        if pid == 0:
            import signal
            signal.alarm(20)
            asyncio.run(use())
            os._exit(0)
        done.set()
        print(len(locks) >= 4, os.waitpid(pid, 0)[1])
    """)
    assert (result.returncode, result.stdout.strip()) == (0, "True 0"), result.stdout + result.stderr


@on_linux
def test_forking_while_threads_use_fanferro_leaves_the_child_working() -> None:
    code = (
        BUSY_THREADS
        + """
    for _ in range(4):
        working.acquire()

    async def child():
        async with memory_client() as client:
            await client.queue("child").send({"n": 1}, type="t")

    for _ in range(5):
        time.sleep(delay)
        pid = os.fork()
        if pid == 0:
            asyncio.run(child())
            os._exit(0)
        deadline = time.monotonic() + 20
        while (done := os.waitpid(pid, os.WNOHANG)) == (0, 0) and time.monotonic() < deadline:
            time.sleep(0.005)
        if done == (0, 0):
            os.kill(pid, 9)
            print("the child hangs", flush=True)
            os._exit(1)
        if done[1]:
            print("the child failed", done[1], flush=True)
            os._exit(1)
    print("done", flush=True)
    os._exit(0)  # without finalizing: see the test above
"""
    )
    for round_ in range(ROUNDS):
        result = run_python(code, str(0.003 * round_))
        assert (result.returncode, result.stdout.strip()) == (0, "done"), result.stdout + result.stderr[-3000:]


@on_linux
def test_forking_while_a_thread_uses_fanferro_first_leaves_the_child_working() -> None:
    # Regressions: a child forked while another thread created what fanferro makes once, on first
    # use, waited for that thread forever: Python objects of the binding, and the key that signs the
    # SNS documents of the memory broker (tens of milliseconds of work, the longest window).
    code = """
        import asyncio, os, signal, sys, threading, time, warnings
        import fanferro
        from fanferro.testing import memory_client

        warnings.simplefilter("ignore", DeprecationWarning)  # fork() with threads

        async def use():
            async with memory_client() as client:
                topic, queue = client.topic("t"), client.queue("q")
                queue.subscribe_to(topic, raw_message_delivery=False)
                await queue.send(b"x", type="t", attributes={"n": 1, "b": b"1"})
                await topic.publish({"n": 1}, type="t")
                await queue.send_batch([b"y", b"z"], type="t")

        # Locks of CPython do not survive fork() either: those of imports, so what fanferro imports
        # lazily is imported here, and the one asyncio creates its event loop policy under.
        memory_client()
        asyncio.run(asyncio.sleep(0))
        thread = threading.Thread(target=lambda: asyncio.run(use()))
        thread.start()
        children = []
        for _ in range(5):
            time.sleep(float(sys.argv[1]))
            pid = os.fork()
            if pid == 0:
                signal.alarm(30)
                asyncio.run(use())
                os._exit(0)
            children.append(pid)
        thread.join()
        print([os.waitpid(pid, 0)[1] for pid in children])
    """
    for round_ in range(ROUNDS):
        result = run_python(code, str((0.003, 0.0003, 0.012)[round_ % 3]))
        assert (result.returncode, result.stdout.strip()) == (0, "[0, 0, 0, 0, 0]"), result.stdout + result.stderr


def test_importing_fanferro_creates_the_class_of_its_awaitables() -> None:
    # Regression: it was created for the first awaitable, by PyO3's `Python::run()`, which lets go of the
    # GIL while it fills a cell of its own. A thread that forked right then left a child that waited for
    # that cell forever (one in 150 of the test above on Python 3.14, on a busy machine).
    result = run_python("""
        import asyncio
        import fanferro

        print("RustFuture" in [cls.__name__ for cls in asyncio.Future.__subclasses__()])
    """)
    assert (result.returncode, result.stdout.strip()) == (0, "True"), result.stdout + result.stderr


@on_linux
def test_nothing_is_signed_while_a_process_forks() -> None:
    # Regression: aws-lc, which signs the SNS documents of the memory broker, locks its random
    # generator at every draw, and never lets go in a child forked meanwhile.
    result = run_python("""
        import json, os, threading, time

        hooks = []
        register = os.register_at_fork
        os.register_at_fork = lambda **kwargs: (hooks.append(kwargs), register(**kwargs))
        from fanferro import MemoryBroker, _core

        (hook,) = [hook for hook in hooks if hook.get("before") is _core._before_fork]
        signed = threading.Event()

        def sign():
            MemoryBroker.sign_sns_document(json.dumps({"Type": "Notification", "Message": "x"}))
            signed.set()

        def go_on():  # signing would wait 2 seconds each time if a fork were still counted
            signed.wait()
            start = time.monotonic()
            for _ in range(5):
                sign()
            return time.monotonic() - start < 6

        hook["before"]()
        threading.Thread(target=sign).start()
        print(signed.wait(0.5))
        hook["after_in_parent"]()
        print(go_on())

        hook["before"]()
        pid = os.fork()  # the child is not held up by the fork its parent had begun
        if pid == 0:
            sign()
            os._exit(0 if go_on() else 1)
        print(os.waitpid(pid, 0)[1])
        hook["after_in_parent"]()
    """)
    assert (result.returncode, result.stdout.split()) == (0, ["False", "True", "0"]), result.stdout + result.stderr


@on_linux
def test_a_forked_child_leaves_the_messages_and_faults_of_its_parent_alone() -> None:
    # Regression: acking a message of the parent in a child never resolved (no runtime thread of the
    # child settles it), and some methods of a parent's MemoryBroker took a lock that may be held.
    result = run_python("""
        import asyncio, os, signal, warnings
        import fanferro
        from fanferro.testing import memory_client

        warnings.simplefilter("ignore", DeprecationWarning)  # fork() with threads

        async def main():
            async with memory_client() as client:
                broker = client.broker
                fault = broker.fail("sqs:SendMessage", code="InternalError", times=1)
                fault.clear()
                broker.create_bucket("bucket")
                queue = client.queue("q")
                await queue.send(b"x", type="t")
                consumer = client.consumer(queue, wait_time=1)
                got = asyncio.Queue()

                @consumer.default
                async def handle(message: fanferro.Message[bytes]) -> None:
                    await got.put(message)
                    await asyncio.sleep(0.5)

                async with consumer:
                    message = await got.get()
                    delivery = message.delivery
                    pid = os.fork()
                    if pid == 0:
                        signal.alarm(20)
                        worked = []
                        for name, use in {
                            "ack": delivery.ack,
                            "ack_in_background": delivery.ack_in_background,
                            "release": delivery.release,
                            "leave": delivery.leave,
                            "mark_active": delivery.mark_active,
                            "lease_status": lambda: delivery.lease_status,
                            "remaining": lambda: delivery.remaining_visibility,
                            "create_bucket": lambda: broker.create_bucket("other"),
                            "put_object": lambda: broker.put_object("bucket", "k", b""),
                            "get_object": lambda: broker.get_object("bucket", "k"),
                            "object_keys": lambda: broker.object_keys("bucket"),
                            "fault.calls": lambda: fault.calls,
                            "fault.clear": fault.clear,
                        }.items():
                            try:
                                use()
                            except fanferro.ShutdownError as error:
                                if "before fork()" not in str(error):
                                    worked.append(f"{name}: {error}")
                            else:
                                worked.append(name)
                        with fault:  # clears nothing
                            pass
                        print(worked, "before fork()" in repr(delivery), "before fork()" in repr(fault), flush=True)
                        del delivery, message
                        os._exit(0)
                    status = (await asyncio.to_thread(os.waitpid, pid, 0))[1]
                print("child", status, "left", (await queue.approximate_count()).visible, flush=True)

        asyncio.run(main())
    """)
    assert result.stdout.splitlines() == ["[] True True", "child 0 left 0"], result.stdout + result.stderr


@pytest.mark.parametrize("raises", ["when resolving", "when registering"])
def test_what_a_signal_handler_raises_inside_fanferro_reaches_the_caller(raises: str) -> None:
    # Regressions: what a signal handler raised while the binding called the event loop was dropped.
    # Resolving an awaitable, its task never woke up and Ctrl-C did nothing. Asking whether the loops of
    # other threads are closed, a live one counted as closed and its awaitables never resolved.
    result = run_python(
        """
        import asyncio, signal, sys, threading
        from fanferro.testing import memory_client

        signal.signal(signal.SIGINT, signal.default_int_handler)
        when = {"when resolving": "call_soon", "when registering": "is_closed"}[sys.argv[1]]
        armed = threading.Event()

        def interrupt(method: str) -> None:
            if method == when and armed.is_set() and threading.current_thread() is threading.main_thread():
                armed.clear()
                signal.raise_signal(signal.SIGINT)

        class Loop(asyncio.SelectorEventLoop):
            def call_soon(self, *args, **kwargs):
                interrupt("call_soon")
                return super().call_soon(*args, **kwargs)

            def is_closed(self):
                interrupt("is_closed")
                return super().is_closed()

        async def wait():
            core = await memory_client()._core()
            events = core.next_events(1, 0.5)
            waiting.set()
            await events
            return "resolved"

        waiting = threading.Event()
        other = []
        thread = threading.Thread(target=lambda: other.append(asyncio.run(wait(), loop_factory=Loop)))
        thread.start()
        waiting.wait()

        async def main():
            core = await memory_client()._core()
            if when == "is_closed":
                armed.set()
            awaitable = core.next_events(1, 0.05)
            asyncio.get_running_loop().call_later(0.01, armed.set)
            done, _ = await asyncio.wait([asyncio.ensure_future(awaitable)], timeout=5)
            print("done" if done else "stuck")

        loop = Loop()
        try:
            loop.run_until_complete(main())
        except KeyboardInterrupt:
            print("interrupted")
        thread.join()
        print(other)
        """,
        raises,
    )
    assert result.stdout.split() == ["interrupted", "['resolved']"], result.stdout + result.stderr


def test_exceptions_of_signal_handlers_are_told_from_those_of_the_event_loop() -> None:
    # Of two handlers that raise while one batch is resolved, SystemExit counts, not the exception the
    # loop only logs. A loop whose is_closed() always raises does not keep others from being used, and
    # an alarm that raises inside add_reader() is neither lost nor leaves a watched socket behind.
    result = run_python("""
        import asyncio, os, signal, sys, threading, time
        from fanferro.testing import memory_client

        def alarm(*_):
            raise TimeoutError("alarm")

        signal.signal(signal.SIGINT, alarm)
        signal.signal(signal.SIGTERM, lambda *_: sys.exit(3))

        class Loop(asyncio.SelectorEventLoop):
            on_call_soon = ()
            on_add_reader = ()

            def call_soon(self, *args, **kwargs):
                if self.on_call_soon:
                    signal.raise_signal(self.on_call_soon.pop(0))
                return super().call_soon(*args, **kwargs)

            def add_reader(self, *args):
                super().add_reader(*args)
                if self.on_add_reader:
                    signal.raise_signal(self.on_add_reader.pop(0))

        class Picky(asyncio.SelectorEventLoop):
            def is_closed(self):
                if threading.current_thread() is threading.main_thread():
                    raise RuntimeError("ask me on my own thread")
                return super().is_closed()

        async def wait(seconds):
            return await (await memory_client()._core()).next_events(1, seconds)

        started, finish = threading.Event(), threading.Event()

        async def picky():
            await wait(0.01)
            started.set()
            await asyncio.to_thread(finish.wait)
            return await wait(0.01)

        other = []
        thread = threading.Thread(target=lambda: other.append(asyncio.run(picky(), loop_factory=Picky)), daemon=True)
        thread.start()
        started.wait()
        print("beside a picky loop:", asyncio.run(wait(0.01)))
        finish.set()
        thread.join()
        print("on the picky loop:", other)

        async def interrupted():
            core, loop = await memory_client()._core(), asyncio.get_running_loop()
            loop.on_add_reader = [signal.SIGINT]
            before = len(loop._selector.get_map())
            try:
                core.next_events(1, 0.01)
            except TimeoutError:
                print("alarm raised, sockets left:", len(loop._selector.get_map()) - before)
            print("afterwards:", await core.next_events(1, 0.01))

        asyncio.run(interrupted(), loop_factory=Loop)

        async def both():
            core, loop = await memory_client()._core(), asyncio.get_running_loop()
            awaitables = [core.next_events(1, 0.05) for _ in range(2)]
            for awaitable in awaitables:
                awaitable.add_done_callback(lambda _: None)
            time.sleep(0.3)  # both are resolved in one batch
            loop.on_call_soon = [signal.SIGINT, signal.SIGTERM]
            await asyncio.sleep(5)

        loop = Loop()
        try:
            loop.run_until_complete(both())
        except SystemExit as error:
            print("exit", error.code)
    """)
    assert result.stdout.splitlines() == [
        "beside a picky loop: []",
        "on the picky loop: [[]]",
        # On Windows the loop watches no socket (call_soon_threadsafe wakes it): nothing to interrupt.
        *([] if sys.platform == "win32" else ["alarm raised, sockets left: 0"]),
        "afterwards: []",
        "exit 3",
    ], result.stdout + result.stderr
