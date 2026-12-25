"""Health probes: the HTTP server and the file of fanferro.health."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import errno
import json
import logging
import os
import re
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

import fanferro
from fanferro import health, testing
from fanferro.health import HealthServer
from fanferro.testing import wait_for
from tests.conftest import ClientFactory

GUIDE = Path(__file__).resolve().parents[2] / "docs" / "guides" / "deployment.md"


async def _ignore(message: fanferro.Message[Any]) -> None:
    pass


async def exchange(server: HealthServer, request: bytes, *, host: str = "127.0.0.1") -> bytes:
    """Sends raw bytes and reads until the server closes."""
    reader, writer = await asyncio.open_connection(host, server.port)
    try:
        writer.write(request)
        await writer.drain()
        return await asyncio.wait_for(reader.read(), 20)
    finally:
        writer.close()


async def get(server: HealthServer, path: str, method: str = "GET") -> tuple[int, dict[str, Any]]:
    answer = await exchange(server, f"{method} {path} HTTP/1.1\r\nHost: probe\r\n\r\n".encode())
    head, _, body = answer.partition(b"\r\n\r\n")
    assert f"\r\nContent-Length: {len(body)}\r\n".encode() in head + b"\r\n" or method == "HEAD"
    return int(head.split(b" ")[1]), json.loads(body) if body else {}


async def status(server: HealthServer, path: str) -> int:
    return (await get(server, path))[0]


async def test_probes_from_provisioning_to_the_end_of_the_drain(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("probed"))
    consumer = client.consumer(queue, wait_time=1)
    started, finish = asyncio.Event(), asyncio.Event()

    @consumer.default
    async def slow(message: fanferro.Message[Any]) -> None:
        started.set()
        await finish.wait()

    server = health.serve(client, port=0, details=True)
    async with server:
        port = server.port
        assert (await get(server, "/livez")) == (200, {"status": "ok"})
        assert (await get(server, "/readyz"))[0] == 503
        async with client:
            assert (await get(server, "/readyz")) == (
                503,
                {"status": "not ready", "reasons": [f"consumer {consumer.name} has not started"]},
            )
            run = asyncio.ensure_future(client.run(install_signal_handlers=False))
            await wait_for(lambda: client.health().ready())
            assert (await get(server, "/readyz")) == (200, {"status": "ok"})
            await queue.send({"n": 1})
            await asyncio.wait_for(started.wait(), 15)

            # The shutdown begins: not ready at once, live and answering while the handler drains.
            client.stop()
            await asyncio.sleep(0)
            code, answer = await get(server, "/readyz")
            assert (code, answer["status"]) == (503, "not ready")
            assert answer["reasons"] == [f"consumer {consumer.name} is stopping"]
            assert await status(server, "/livez") == 200
            finish.set()
            await run
            assert consumer.stats().processed == 1
            assert await status(server, "/livez") == 200
            assert await status(server, "/readyz") == 503
    with pytest.raises(ConnectionRefusedError):
        await asyncio.open_connection("127.0.0.1", port)


async def test_a_deleted_queue_fails_liveness(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory()
    queue = client.queue(name("gone"))
    consumer = client.consumer(queue, _ignore, wait_time=1)
    async with health.serve(consumer, port=0, max_receive_gap=1.5) as server, client:
        await consumer.start()
        await wait_for(lambda: consumer.health().last_receive_at is not None)
        assert await status(server, "/livez") == 200
        await queue.delete()
        await wait_for(lambda: consumer.health().receive_gap > 1.5, timeout=20)
        assert await get(server, "/healthz") == (503, {"status": "not live"}), "reasons only with details=True"
        assert await status(server, "/readyz") == 503


async def test_a_throttled_consumer_stays_live_but_is_not_ready(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, "fanferro.health")
    broker = fanferro.MemoryBroker()
    client = testing.memory_client(broker=broker)
    queue = client.queue("throttled")
    consumer = client.consumer(queue, _ignore, wait_time=1)
    async with health.serve(client, port=0, max_receive_gap=1.5) as server, client:
        await consumer.start()
        await wait_for(lambda: consumer.health().last_receive_at is not None)
        assert await status(server, "/readyz") == 200
        with broker.fail("sqs:ReceiveMessage", code="ThrottlingException", resource=queue.name):
            await wait_for(lambda: consumer.health().receive_gap > 2, timeout=20)
            assert await status(server, "/livez") == 200
            assert await status(server, "/readyz") == 503
            assert await status(server, "/readyz") == 503
        await wait_for(lambda: consumer.health().consecutive_receive_failures == 0, timeout=40)
        assert await status(server, "/readyz") == 200
    messages = [record.getMessage() for record in caplog.records if record.name == "fanferro.health"]
    assert len([m for m in messages if m.startswith("not ready: consumer throttled has received nothing")]) == 1
    assert messages.count("ready") == 2


async def test_a_wrong_permission_is_never_ready() -> None:
    broker = fanferro.MemoryBroker()
    client = testing.memory_client(broker=broker)
    consumer = client.consumer(client.queue("denied"), _ignore, wait_time=1)
    async with health.serve(client, port=0, details=True) as server, client:
        with broker.fail("sqs:ReceiveMessage", code="AccessDenied"):
            await consumer.start()
            await wait_for(lambda: consumer.health().consecutive_receive_failures > 0)
            code, answer = await get(server, "/readyz")
            assert code == 503
            assert "has not received from queue denied yet" in answer["reasons"][0]
            assert await status(server, "/livez") == 200, "for max_receive_gap: a role may take a moment to apply"


async def test_a_consumer_that_gave_up_is_not_live() -> None:
    client = testing.memory_client()
    queue = client.queue("gave-up")
    consumer = client.consumer(queue, _ignore, wait_time=1, max_receive_failures=1)
    async with health.serve(client, port=0) as server, client:
        await consumer.start()
        await wait_for(lambda: consumer.health().last_receive_at is not None)
        await queue.delete()
        await wait_for(lambda: consumer.state == "stopped", timeout=20)
        assert consumer.health().failed
        assert await status(server, "/livez") == 503


async def test_a_consumer_that_could_not_start_is_not_live(client_factory: ClientFactory, name: Any) -> None:
    client = client_factory(provisioning=fanferro.Provisioning.existing(), auto_provision=False)
    consumer = client.consumer(client.queue(name("missing")), _ignore, wait_time=1)
    async with health.serve(client, port=0, details=True) as server, client:
        # As a web application would run it: next to the server, which goes on without it.
        background = asyncio.ensure_future(client.run(install_signal_handlers=False))
        await asyncio.wait([background], timeout=20)
        assert isinstance(background.exception(), fanferro.FanferroError)
        assert consumer.state == "stopped"
        reasons = [f"consumer {consumer.name} failed to start"]
        assert await get(server, "/livez") == (503, {"status": "not live", "reasons": reasons})


async def test_a_failed_restart_is_not_put_down_to_receives_of_the_run_before(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # health() gave the reason why the last run had stopped, and counted its failed receives.
    broker = testing.MemoryBroker()
    client = testing.memory_client(broker=broker)
    consumer = client.consumer(client.queue("restarted"), _ignore, wait_time=1, max_receive_failures=1)
    async with client:
        await client.provision()
        broker.fail("sqs:ReceiveMessage", code="AccessDenied")
        await consumer.start()
        await wait_for(lambda: consumer.state == "stopped", timeout=20)
        assert "AccessDenied" in consumer.health().problems()[0]
        broker.clear_faults()

        async def refuse(*_args: Any, **_kwargs: Any) -> None:
            raise fanferro.ConfigurationError("no such dead-letter queue")

        with monkeypatch.context() as patched:
            patched.setattr(consumer, "_start", refuse)
            with pytest.raises(fanferro.ConfigurationError):
                await consumer.start()
        state = consumer.health()
        assert state.problems() == (f"consumer {consumer.name} failed to start",)
        assert (state.consecutive_receive_failures, state.last_error, state.last_receive_at) == (0, None, None)
        await consumer.start()
        await wait_for(lambda: consumer.health().ready(), timeout=20)


async def test_a_cancelled_start_is_not_a_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    client = testing.memory_client()
    consumer = client.consumer(client.queue("cancelled-start"), _ignore, wait_time=1)
    async with client:
        with monkeypatch.context() as patched:
            patched.setattr(consumer, "_start", asyncio.Event().wait)
            starting = asyncio.ensure_future(consumer.start())
            await asyncio.sleep(0)
            assert consumer.state == "starting"
            starting.cancel()
            with pytest.raises(asyncio.CancelledError):
                await starting
        assert consumer.state == "stopped"
        assert consumer.health().healthy(), "it was asked to end"


async def test_a_stuck_dispatcher_is_not_live(caplog: pytest.LogCaptureFixture) -> None:
    client = testing.memory_client()
    consumer = client.consumer(client.queue("stuck"), _ignore, wait_time=1)
    async with health.serve(client, port=0) as server, client:
        await consumer.start()
        await wait_for(lambda: consumer.health().dispatch_gap is not None)
        dispatched = consumer._dispatched
        assert dispatched is not None
        consumer._dispatched = (dispatched[0] - 100, dispatched[1])
        assert await status(server, "/livez") == 503
        consumer._dispatched = dispatched
        assert await status(server, "/livez") == 200
    messages = [record.getMessage() for record in caplog.records if record.name == "fanferro.health"]
    assert "not live: consumer stuck has not dispatched messages for 100 s; is the event loop blocked?" in messages


async def test_a_blocked_event_loop_does_not_answer() -> None:
    client = testing.memory_client()
    outcome: list[str] = []

    def probe(port: int) -> None:
        with socket.create_connection(("127.0.0.1", port), timeout=0.4) as connection:
            connection.sendall(b"GET /livez HTTP/1.1\r\n\r\n")
            try:
                outcome.append(connection.recv(100).decode())
            except TimeoutError:
                outcome.append("timeout")

    async with health.serve(client, port=0) as server:
        thread = threading.Thread(target=probe, args=(server.port,))
        thread.start()
        time.sleep(1)  # noqa: ASYNC251 - deliberately blocks the event loop
        thread.join()
        assert outcome == ["timeout"]
        assert await status(server, "/livez") == 200


async def test_a_client_without_consumers_is_ready_while_it_is_open() -> None:
    client = testing.memory_client()
    provisioning, go_on = asyncio.Event(), asyncio.Event()
    provision = client._provision

    async def slow(*arguments: Any) -> Any:
        provisioning.set()
        await go_on.wait()
        return await provision(*arguments)

    client._provision = slow  # type: ignore[method-assign]
    async with health.serve(client, port=0) as server:
        assert await status(server, "/readyz") == 503
        entering = asyncio.ensure_future(client.__aenter__())
        await provisioning.wait()
        assert await status(server, "/readyz") == 503
        assert await status(server, "/livez") == 200
        go_on.set()
        await entering
        assert await status(server, "/readyz") == 200
        async with client:
            pass
        assert await status(server, "/readyz") == 200, "the outer block is still open"
        await client.close()
        assert await status(server, "/readyz") == 503
        await client.connect()
        assert await status(server, "/readyz") == 200


async def test_several_clients_and_consumers_in_one_server() -> None:
    first, second = testing.memory_client(), testing.memory_client()
    running = first.consumer(first.queue("running"), _ignore, wait_time=1)
    unused = first.consumer(first.queue("unused"), _ignore, wait_time=1)
    async with (
        health.serve(first, second, port=0, details=True) as everything,
        health.serve(running, second, port=0) as used,
        first,
    ):
        assert everything.port != used.port
        await running.start()
        async with second:
            assert (await get(everything, "/readyz"))[1]["reasons"] == [f"consumer {unused.name} has not started"]
            assert await status(used, "/readyz") == 200
        assert await status(used, "/readyz") == 503


async def test_requests() -> None:
    client = testing.memory_client()
    async with health.serve(client, port=0) as server:
        assert await status(server, "/livez?verbose=1") == 200
        assert await get(server, "/") == (404, {"status": "not found"})
        assert await status(server, "/livez/") == 404
        for method in ("POST", "DELETE", "get"):
            assert await get(server, "/livez", method) == (405, {"status": "method not allowed"})
        head = await exchange(server, b"HEAD /livez HTTP/1.0\r\n\r\n")
        assert head.startswith(b"HTTP/1.1 200 OK\r\n")
        assert head.endswith(b"Connection: close\r\n\r\n"), "no body"
        assert b"Content-Length: 17\r\n" in head
        assert b"\r\nAllow: GET, HEAD\r\n" in await exchange(server, b"PUT /readyz HTTP/1.1\r\n\r\n")
        for junk in (
            b"\r\n\r\n",
            b"GET /livez\r\n\r\n",
            b"\x16\x03\x01\x02 \xff\xfe\r\n\r\n",
            b"GET  /livez HTTP/1.1\r\n\r\n",
        ):
            assert (await exchange(server, junk)).startswith(b"HTTP/1.1 400 Bad Request\r\n"), junk
        # A request with a body, or with more requests behind it, gets one whole answer.
        for behind in (b"x" * 200_000, b"GET /livez HTTP/1.1\r\n\r\n" * 3):
            answer = await exchange(server, b"GET /livez HTTP/1.1\r\n\r\n" + behind)
            assert answer.count(b"HTTP/1.1") == 1
            assert answer.endswith(b'{"status": "ok"}\n')
        # In pieces.
        reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
        for piece in (b"GET /li", b"vez HTTP/1.1\r\nHost: x\r", b"\n\r", b"\n"):
            writer.write(piece)
            await asyncio.sleep(0.02)
        assert (await reader.read()).startswith(b"HTTP/1.1 200 OK")
        writer.close()


async def test_requests_are_bounded_in_size() -> None:
    async with health.serve(testing.memory_client(), port=0) as server:
        for request in (
            b"GET /livez HTTP/1.1\r\nX: " + b"x" * 9000,
            b"x" * 1_000_000,
            b"GET /" + b"x" * 9000 + b"\r\n\r\n",
        ):
            assert (await exchange(server, request)).startswith(b"HTTP/1.1 431 ")
        padding = b"x" * (8192 - len(b"GET /livez HTTP/1.1\r\nX: "))
        assert (await exchange(server, b"GET /livez HTTP/1.1\r\nX: " + padding + b"\r\n\r\n")).startswith(
            b"HTTP/1.1 200"
        )


async def test_slow_requests_are_cut_off(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(health, "_REQUEST_TIMEOUT", 0.3)
    async with health.serve(testing.memory_client(), port=0) as server:
        reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
        started = time.monotonic()

        async def trickle() -> None:
            while True:
                writer.write(b"x")
                await asyncio.sleep(0.05)

        trickling = asyncio.ensure_future(trickle())
        try:
            with contextlib.suppress(ConnectionError):  # reset, or closed: not answered
                assert await asyncio.wait_for(reader.read(), 10) == b""
            assert time.monotonic() - started >= 0.25
        finally:
            trickling.cancel()
            writer.close()
        await wait_for(lambda: not server._connections)


async def test_open_connections_are_bounded_and_do_not_keep_probes_out() -> None:
    async with health.serve(testing.memory_client(), port=0) as server:
        idle = [await asyncio.open_connection("127.0.0.1", server.port) for _ in range(health._MAX_CONNECTIONS + 20)]
        await wait_for(lambda: len(server._connections) == health._MAX_CONNECTIONS)
        assert await status(server, "/livez") == 200
        await wait_for(lambda: len(server._connections) <= health._MAX_CONNECTIONS)
        for _, writer in idle:
            writer.close()
        await wait_for(lambda: not server._connections)
        assert await status(server, "/livez") == 200


@pytest.mark.parametrize("behind", [health._MAX_CONNECTIONS, 90])
async def test_a_probe_that_arrived_is_answered_before_a_burst_of_connections_closes_it(behind: int) -> None:
    # asyncio accepts up to a hundred connections at once and reads them afterwards: with 64 behind it, a
    # probe whose request had arrived was reset, and an orchestrator restarts the container for that.
    async with health.serve(testing.memory_client(), port=0, host="127.0.0.1") as server:
        with contextlib.ExitStack() as stack:
            probe = stack.enter_context(socket.create_connection(("127.0.0.1", server.port), timeout=10))
            probe.sendall(b"GET /livez HTTP/1.1\r\n\r\n")
            for _ in range(behind):  # while the event loop is busy with this
                stack.enter_context(socket.create_connection(("127.0.0.1", server.port), timeout=10))
            probe.setblocking(False)
            answer = await asyncio.wait_for(asyncio.get_running_loop().sock_recv(probe, 1000), 10)
            assert answer.startswith(b"HTTP/1.1 200 ")
            await wait_for(lambda: len(server._connections) <= health._MAX_CONNECTIONS)
        # Windows accepts one connection at a time: this one is answered after all before it were accepted.
        # Left for later, one accepted as the server closes fails an assertion in asyncio's Server.
        assert await status(server, "/livez") == 200
        await wait_for(lambda: not server._connections)


async def test_closing_with_open_connections() -> None:
    server = health.serve(testing.memory_client(), port=0)
    await server.start()
    with pytest.raises(RuntimeError, match="already started"):
        await server.start()
    reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
    await wait_for(lambda: len(server._connections) == 1)
    await asyncio.wait_for(server.close(), 5)
    await server.close()
    with contextlib.suppress(ConnectionError):
        assert await asyncio.wait_for(reader.read(), 5) == b""
    writer.close()
    assert server.port == 0
    async with server:  # it can start again
        assert await status(server, "/livez") == 200


async def test_a_failing_check_answers_500(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    client = testing.memory_client()

    def broken() -> Any:
        raise LookupError("secret")

    monkeypatch.setattr(client, "health", broken)
    async with health.serve(client, port=0, details=True) as server:
        assert await get(server, "/livez") == (500, {"status": "error"})
    assert "the health check failed" in caplog.text


async def test_addresses() -> None:
    client = testing.memory_client()
    async with health.serve(client, port=0) as server:
        if socket.has_dualstack_ipv6():
            try:
                answer = await exchange(server, b"GET /livez HTTP/1.1\r\n\r\n", host="::1")
            except OSError:  # no IPv6 loopback here
                pass
            else:
                assert answer.startswith(b"HTTP/1.1 200")
        entered = False
        others = [health.serve(client, port=server.port)]
        if sys.platform != "win32":  # Windows lets an IPv4 address share the port of a dual-stack socket
            others.append(health.serve(client, port=server.port, host="0.0.0.0"))
        for taken in others:
            with pytest.raises(fanferro.ConfigurationError, match=rf"port {server.port}: .*pass another port="):
                async with taken:
                    entered = True
        assert not entered
    async with health.serve(client, port=0, host="127.0.0.1") as local:
        assert await status(local, "/livez") == 200
        assert local._server is not None
        assert [s.getsockname()[0] for s in local._server.sockets] == ["127.0.0.1"]
    with pytest.raises(fanferro.ConfigurationError, match=r"cannot listen on 203\.0\.113\.7 port"):
        await health.serve(client, port=0, host="203.0.113.7").start()


async def test_a_taken_port_is_not_tried_again_for_ipv4_only(monkeypatch: pytest.MonkeyPatch) -> None:
    # Windows: IPv4 alone may still get the port, and probes would reach either process.
    families: list[int] = []

    def create_server(address: tuple[str, int], *, family: int = socket.AF_INET, **_: object) -> socket.socket:
        families.append(family)
        raise OSError(errno.EADDRINUSE, "Address already in use")

    monkeypatch.setattr(socket, "has_dualstack_ipv6", lambda: True)
    monkeypatch.setattr(socket, "create_server", create_server)
    with pytest.raises(fanferro.ConfigurationError, match="pass another port="):
        await health.serve(testing.memory_client(), port=8080).start()
    assert families == [socket.AF_INET6]


async def test_socket_errors_of_windows_keep_their_text(monkeypatch: pytest.MonkeyPatch) -> None:
    def create_server(*_: object, **__: object) -> socket.socket:
        raise OSError(10013, "An attempt was made to access a socket in a way forbidden by its access permissions")

    monkeypatch.setattr(socket, "create_server", create_server)
    with pytest.raises(fanferro.ConfigurationError, match="port 8080: An attempt was made to access a socket"):
        await health.serve(testing.memory_client(), port=8080).start()


def test_arguments_are_checked() -> None:
    client = testing.memory_client()
    for port in (-1, 65536, True, "8080", None):
        with pytest.raises(ValueError, match="port must be a number"):
            health.serve(client, port=port)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="pass the clients"):
        health.serve()
    with pytest.raises(ValueError, match="pass the clients"):
        health.touch_file(path="x")
    with pytest.raises(ValueError, match="interval must be more than 0"):
        health.touch_file(client, path="x", interval=0)
    with pytest.raises(ValueError, match="max_receive_gap"):
        health.serve(client, max_receive_gap=-1)
    with pytest.raises(ValueError, match="max_dispatch_gap"):
        health.touch_file(client, path="x", max_dispatch_gap=-1)
    with pytest.raises(TypeError, match=r"got int; options are keywords \(port=8080\)"):
        health.serve(client, 8080)  # type: ignore[arg-type]
    assert health.serve(client).port == 8080


# -- the file ----------------------------------------------------------------------------------


def _age(path: Path) -> float:
    return time.time() - path.stat().st_mtime


async def test_the_file_is_touched_while_the_process_is_live(tmp_path: Path) -> None:
    client = testing.memory_client()
    queue = client.queue("filed")
    consumer = client.consumer(queue, _ignore, wait_time=1)
    path = tmp_path / "live"
    path.touch()
    os.utime(path, (1, 1))  # left by an earlier process
    async with health.touch_file(client, path=path, interval=0.05) as file, client:
        assert file.path == path
        assert _age(path) < 60, "touched at the start, before provisioning"
        os.utime(path, (1, 1))
        await wait_for(lambda: _age(path) < 60)
        path.unlink()
        await wait_for(path.exists)
        await consumer.start()
        await wait_for(lambda: consumer.health().dispatch_gap is not None)

        # A consumer that needs a restart lets it grow old; one that recovers does not.
        health_of = consumer.health
        stuck = True

        def report() -> fanferro.ConsumerHealth:
            return dataclasses.replace(health_of(), dispatch_gap=100.0) if stuck else health_of()

        consumer.health = report  # type: ignore[method-assign]
        await asyncio.sleep(0.1)
        os.utime(path, (1, 1))
        await asyncio.sleep(0.3)
        assert _age(path) > 60
        stuck = False
        await wait_for(lambda: _age(path) < 60)

        # So does a blocked event loop.
        os.utime(path, (1, 1))
        time.sleep(0.3)  # noqa: ASYNC251 - deliberately blocks the event loop
        assert _age(path) > 60
        await wait_for(lambda: _age(path) < 60)
    assert not path.exists()


async def test_the_file_cannot_be_written(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    client = testing.memory_client()
    entered = False
    for path in (tmp_path / "missing" / "live", tmp_path):
        with pytest.raises(fanferro.ConfigurationError, match=r"cannot be written: .*mount a writable volume"):
            async with health.touch_file(client, path=path), client:
                entered = True
    assert not entered

    # Later failures are logged once, and the file recovers.
    directory = tmp_path / "volume"
    directory.mkdir()
    path = directory / "live"
    async with health.touch_file(client, path=path, interval=0.02) as file:
        with pytest.raises(RuntimeError, match="already started"):
            await file.start()
        path.unlink()
        directory.rename(tmp_path / "unmounted")
        await wait_for(lambda: "cannot be touched" in caplog.text)
        await asyncio.sleep(0.1)
        assert caplog.text.count("cannot be touched") == 1
        directory.mkdir()
        await wait_for(path.exists)
    await file.close()
    assert os.listdir(directory) == []


def _ecs_commands() -> Iterator[list[str]]:
    for command in re.findall(r'^ *"command": (\[.*\]),?$', GUIDE.read_text(encoding="utf-8"), re.MULTILINE):
        yield json.loads(command)


@pytest.mark.skipif(sys.platform != "linux", reason="the commands are for Linux containers")
def test_the_ecs_commands_of_the_guide(tmp_path: Path) -> None:
    path = tmp_path / "live"
    checks = [command for command in _ecs_commands() if "/tmp/fanferro-live" in command[-1]]
    assert [command[0] for command in checks] == ["CMD-SHELL", "CMD"]
    for command in checks:
        script = command[-1].replace("/tmp/fanferro-live", str(path))
        argv = ["/bin/sh", "-c", script] if command[0] == "CMD-SHELL" else [sys.executable, "-c", script]

        def code(argv: list[str] = argv) -> int:
            return subprocess.run(argv, capture_output=True, check=False).returncode

        path.unlink(missing_ok=True)
        assert code() == 1, "missing"
        path.touch()
        assert code() == 0, "fresh"
        os.utime(path, (time.time() - 31, time.time() - 31))
        assert code() == 1, "stale"


@pytest.mark.skipif(sys.platform != "linux", reason="the commands are for Linux containers")
async def test_the_http_command_of_the_guide() -> None:
    (command,) = [command for command in _ecs_commands() if "urllib" in command[-1]]
    client = testing.memory_client()
    async with health.serve(client, port=0) as server:

        async def code(path: str) -> int:
            script = command[-1].replace(":8080/livez", f":{server.port}{path}")
            process = await asyncio.create_subprocess_exec(
                sys.executable, "-c", script, stderr=asyncio.subprocess.DEVNULL
            )
            return await process.wait()

        assert await code("/livez") == 0
        assert await code("/readyz") == 1
