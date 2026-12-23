"""Health probes for Kubernetes, ECS and load balancers: an HTTP server and a file.

* :func:`serve` answers HTTP probes: ``/livez`` (also as ``/healthz``) and ``/readyz``, with 200
  or 503.
* :func:`touch_file` keeps a file's modification time fresh while the process is live, for
  orchestrators that run a command instead (ECS container health checks).

Both run on the event loop with nothing but the standard library, and are used around the client,
so that they answer before provisioning and until the consumers have stopped::

    async with fanferro.health.serve(client, port=8080), client:
        await client.run()

*Live* means that no restart is needed: ``client.health().healthy()``. It holds while the client
starts, provisions and shuts down, and while AWS throttles it or the network fails; it does not
when the event loop is blocked (the server cannot answer, the file is not touched), a consumer is
stuck or stopped by itself, receives fail with an error that retrying cannot fix, or a round of an
outbox relay is stuck. *Ready* means that every consumer and relay does its work:
``client.health().ready()``. It turns false as soon as a shutdown begins, while the server goes on
answering until they have stopped.

A web application that serves HTTP anyway can answer probes from ``client.health()`` in a route of
its own instead.
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import json
import logging
import os
import socket
from http import HTTPStatus
from pathlib import Path
from typing import TYPE_CHECKING, Self, cast, override

from fanferro._utils import Duration, printable, seconds
from fanferro.errors import ConfigurationError
from fanferro.stats import (
    DEFAULT_MAX_DISPATCH_GAP,
    DEFAULT_MAX_RECEIVE_GAP,
    DEFAULT_MAX_RELAY_GAP,
    ClientHealth,
    ConsumerHealth,
    RelayHealth,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from fanferro.client import Client
    from fanferro.consumer import Consumer
    from fanferro.outbox import OutboxRelay

__all__ = ["HealthFile", "HealthServer", "serve", "touch_file"]

_LOGGER = logging.getLogger("fanferro.health")

_MAX_REQUEST_BYTES = 8192
"""Longest request head read."""
_REQUEST_TIMEOUT = 5.0
"""Seconds a connection may stay open, whatever it sends (or does not send)."""
_MAX_CONNECTIONS = 64
"""Connections open at once: one more closes the oldest, so that probes still get an answer."""
_ROUNDS_TO_READ = 3
"""Iterations of the event loop from accepting a connection to reading a request that was there already."""


class _Probes:
    """What the probes of some clients, consumers and relays answer now; logs when it changes."""

    def __init__(
        self,
        targets: tuple[Client | Consumer | OutboxRelay, ...],
        max_receive_gap: Duration,
        max_dispatch_gap: Duration,
        max_relay_gap: Duration,
    ) -> None:
        if not targets:
            raise ConfigurationError("pass the clients (or consumers and relays) whose health to report")
        for target in targets:
            if not callable(getattr(target, "health", None)):
                raise TypeError(
                    f"expected fanferro clients, consumers or outbox relays, got {type(target).__name__};"
                    " options are keywords (port=8080)"
                )
        self._targets = targets
        self._max_receive_gap = seconds(max_receive_gap, "max_receive_gap")
        self._max_dispatch_gap = seconds(max_dispatch_gap, "max_dispatch_gap")
        self._max_relay_gap = seconds(max_relay_gap, "max_relay_gap")
        self._live = True
        self._ready = False

    def _reasons(self, *, live: bool) -> tuple[str, ...]:
        """Why the targets are not live, or not ready: each once, also when a client and its relay are given."""
        reasons: list[str] = []
        for target in self._targets:
            health: ClientHealth | ConsumerHealth | RelayHealth = target.health()
            check = health.problems if live else health.not_ready
            limits: dict[str, float] = {}
            if not isinstance(health, RelayHealth):
                limits |= {"max_receive_gap": self._max_receive_gap, "max_dispatch_gap": self._max_dispatch_gap}
            if not isinstance(health, ConsumerHealth):
                limits["max_relay_gap"] = self._max_relay_gap
            reasons.extend(check(**limits))
        return tuple(dict.fromkeys(reasons))

    def not_live(self) -> tuple[str, ...]:
        """Why the process needs a restart (empty while it does not)."""
        reasons = self._reasons(live=True)
        if self._live and reasons:
            _LOGGER.warning("not live: %s", printable("; ".join(reasons)))
        elif not self._live and not reasons:
            _LOGGER.info("live again")
        self._live = not reasons
        return reasons

    def not_ready(self) -> tuple[str, ...]:
        """Why some consumer or relay does no work now (empty while all do)."""
        reasons = self._reasons(live=False)
        if self._ready and reasons:
            _LOGGER.info("not ready: %s", printable("; ".join(reasons)))
        elif not self._ready and not reasons:
            _LOGGER.info("ready")
        self._ready = not reasons
        return reasons


class HealthServer:
    """An HTTP server for liveness and readiness probes, created by :func:`serve`.

    ``async with`` starts and closes it; :meth:`start` and :meth:`close` do the same where a block
    does not fit.
    """

    def __init__(self, probes: _Probes, *, port: int, host: str | None, details: bool) -> None:
        if isinstance(port, bool) or not isinstance(port, int) or not 0 <= port <= 65535:
            raise ConfigurationError(f"port must be a number from 0 (any free port) to 65535, got {port!r}")
        self._probes = probes
        self._port = port
        self._host = host
        self._details = details
        self._server: asyncio.Server | None = None
        self._connections: dict[_Connection, None] = {}  # oldest first

    @property
    def port(self) -> int:
        """The port it listens on: with ``port=0``, the one the system chose once it started."""
        if self._server is not None and self._server.sockets:
            port: int = self._server.sockets[0].getsockname()[1]
            return port
        return self._port

    async def start(self) -> None:
        """Starts listening.

        Raises:
            ConfigurationError: If the address cannot be used, e.g. because the port is taken.
        """
        if self._server is not None:
            raise RuntimeError("the health server is already started")
        loop = asyncio.get_running_loop()
        try:
            if self._host is None:
                listener = _listen_everywhere(self._port)
                try:
                    self._server = await loop.create_server(lambda: _Connection(self), sock=listener)
                except BaseException:
                    listener.close()
                    raise
            else:
                self._server = await loop.create_server(lambda: _Connection(self), self._host, self._port)
        except OSError as error:
            address = f"port {self._port}" if self._host is None else f"{self._host} port {self._port}"
            raise ConfigurationError(
                f"the health server cannot listen on {address}: {_reason(error)};"
                " pass another port= to fanferro.health.serve() (0 takes any free port)"
            ) from error
        _LOGGER.info("health probes on port %d: /livez and /readyz", self.port)

    async def close(self) -> None:
        """Stops listening and closes the open connections."""
        server, self._server = self._server, None
        if server is None:
            return
        server.close()
        for connection in list(self._connections):
            connection.abort()
        await server.wait_closed()

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.close()

    def _answer(self, head: bytes) -> tuple[HTTPStatus, bytes]:
        """The status and body for a request head."""
        parts = head.partition(b"\r\n")[0].split(b" ")
        if len(parts) != 3 or not parts[2].startswith(b"HTTP/1."):
            return HTTPStatus.BAD_REQUEST, _body("bad request")
        method, target, _ = parts
        path = target.partition(b"?")[0]
        check: Callable[[], tuple[str, ...]]
        if path in (b"/livez", b"/healthz"):
            check, failing = self._probes.not_live, "not live"
        elif path == b"/readyz":
            check, failing = self._probes.not_ready, "not ready"
        else:
            return HTTPStatus.NOT_FOUND, _body("not found")
        if method not in (b"GET", b"HEAD"):
            return HTTPStatus.METHOD_NOT_ALLOWED, _body("method not allowed")
        try:
            reasons = check()
        except Exception:
            _LOGGER.exception("the health check failed")
            return HTTPStatus.INTERNAL_SERVER_ERROR, _body("error")
        if not reasons:
            return HTTPStatus.OK, _body("ok")
        return HTTPStatus.SERVICE_UNAVAILABLE, _body(failing, reasons if self._details else ())


def _body(status: str, reasons: tuple[str, ...] = ()) -> bytes:
    return json.dumps({"status": status, "reasons": reasons} if reasons else {"status": status}).encode() + b"\n"


def _reason(error: OSError) -> str:
    """What the system says, without what asyncio adds to ``strerror``."""
    if error.errno is not None and 0 < error.errno < 10_000:  # strerror() lacks Windows' socket errors
        return os.strerror(error.errno)
    return error.strerror or str(error)


def _listen_everywhere(port: int) -> socket.socket:
    """One socket on every interface, IPv4 and IPv6 (a socket for each would take two ports for 0)."""
    if socket.has_dualstack_ipv6():
        try:
            return socket.create_server(("", port), family=socket.AF_INET6, dualstack_ipv6=True)
        except OSError as error:
            if error.errno in (errno.EADDRINUSE, errno.EACCES):
                raise  # Windows would still give out the port for IPv4, to a second server
            # else IPv6 without an address to bind
    return socket.create_server(("", port))


class _Connection(asyncio.Protocol):
    """One request and its answer, in bounded time and memory; the connection is then closed."""

    def __init__(self, server: HealthServer) -> None:
        self._server = server
        self._head = bytearray()
        self._answered = False
        self._transport: asyncio.Transport | None = None
        self._timeout: asyncio.TimerHandle | None = None

    @override
    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self._transport = cast("asyncio.Transport", transport)  # uvloop's are not its subclasses
        self._timeout = asyncio.get_running_loop().call_later(_REQUEST_TIMEOUT, self.abort)
        connections = self._server._connections
        connections[self] = None
        if len(connections) > _MAX_CONNECTIONS:
            self._make_room(_ROUNDS_TO_READ)
        if self._server._server is None:  # accepted while the server closed
            self.abort()

    def _make_room(self, rounds: int) -> None:
        """Closes a connection ``rounds`` iterations of the event loop from now, if there are too many still.

        Not at once: asyncio accepts up to a hundred connections in one iteration and reads their
        requests in a later one, so a probe whose request had arrived was closed unread.
        """
        if rounds:
            asyncio.get_running_loop().call_soon(self._make_room, rounds - 1)
            return
        connections = self._server._connections
        if len(connections) > _MAX_CONNECTIONS:
            answered = (connection for connection in connections if connection._answered)
            next(answered, next(iter(connections))).abort()

    @override
    def data_received(self, data: bytes) -> None:
        if self._answered:
            return  # e.g. the body of a POST: read, so that closing does not reset the answer
        self._head += data
        if (end := self._head.find(b"\r\n\r\n")) >= 0 and end <= _MAX_REQUEST_BYTES:
            self._respond(*self._server._answer(bytes(self._head[:end])), head_only=self._head.startswith(b"HEAD "))
        elif len(self._head) > _MAX_REQUEST_BYTES:
            self._respond(HTTPStatus.REQUEST_HEADER_FIELDS_TOO_LARGE, _body("request too large"))

    @override
    def connection_lost(self, exc: Exception | None) -> None:
        self._server._connections.pop(self, None)
        if self._timeout is not None:
            self._timeout.cancel()

    def abort(self) -> None:
        self._server._connections.pop(self, None)
        if self._transport is not None:
            self._transport.abort()

    def _respond(self, status: HTTPStatus, body: bytes, *, head_only: bool = False) -> None:
        self._answered = True
        self._head.clear()
        assert self._transport is not None
        allow = "Allow: GET, HEAD\r\n" if status == HTTPStatus.METHOD_NOT_ALLOWED else ""
        head = (
            f"HTTP/1.1 {status.value} {status.phrase}\r\nContent-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\nCache-Control: no-store\r\n{allow}Connection: close\r\n\r\n"
        )
        self._transport.write(head.encode() + (b"" if head_only else body))
        # Closed once the peer has closed too, or the timeout has passed: closing with unread
        # data would reset the connection, and the peer might lose the answer.
        if self._transport.can_write_eof():
            self._transport.write_eof()
        else:
            self._transport.close()


class HealthFile:
    """A file touched while the process is live, created by :func:`touch_file`.

    ``async with`` starts and closes it; :meth:`start` and :meth:`close` do the same where a block
    does not fit.
    """

    def __init__(self, probes: _Probes, *, path: str | os.PathLike[str], interval: Duration) -> None:
        self._probes = probes
        self.path: Path = Path(path)
        self.interval: float = seconds(interval, "interval")
        if self.interval == 0:
            raise ConfigurationError("interval must be more than 0 seconds")
        self._task: asyncio.Task[None] | None = None
        self._failing = False

    async def start(self) -> None:
        """Touches the file and goes on doing so every ``interval`` seconds while the process is live.

        Raises:
            ConfigurationError: If the file cannot be written, e.g. on a read-only file system.
        """
        if self._task is not None:
            raise RuntimeError("the health file is already started")
        try:
            if self.path.is_dir():
                raise IsADirectoryError(errno.EISDIR, os.strerror(errno.EISDIR))
            self.path.touch()
        except OSError as error:
            raise ConfigurationError(
                f"the health file {self.path} cannot be written: {_reason(error)}; with a read-only root"
                " file system, mount a writable volume and pass a path= on it"
            ) from error
        self._task = asyncio.get_running_loop().create_task(self._run(), name="fanferro-health-file")

    async def close(self) -> None:
        """Stops touching the file and removes it."""
        task, self._task = self._task, None
        if task is None:
            return
        task.cancel()
        await asyncio.wait([task])
        with contextlib.suppress(OSError):
            self.path.unlink()

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.close()

    async def _run(self) -> None:
        # On the event loop, not in a thread: a blocked loop must let the file grow old.
        while True:
            await asyncio.sleep(self.interval)
            try:
                if not self._probes.not_live():
                    self.path.touch()
                self._failing = False
            except Exception:
                if not self._failing:
                    _LOGGER.exception("the health file %s cannot be touched: it grows old", self.path)
                self._failing = True


def serve(
    *targets: Client | Consumer | OutboxRelay,
    port: int = 8080,
    host: str | None = None,
    details: bool = False,
    max_receive_gap: Duration = DEFAULT_MAX_RECEIVE_GAP,
    max_dispatch_gap: Duration = DEFAULT_MAX_DISPATCH_GAP,
    max_relay_gap: Duration = DEFAULT_MAX_RELAY_GAP,
) -> HealthServer:
    """An HTTP server for the liveness and readiness probes of clients, their consumers and outbox relays.

    Enter it around the client: it then answers while the client provisions, and until the
    consumers have stopped::

        async with fanferro.health.serve(client, port=8080), client:
            await client.run()

    ``GET /livez`` (or ``/healthz``) answers 200 while no restart is needed and ``GET /readyz`` 200
    while every consumer and relay works, else 503 (see :mod:`fanferro.health`). ``HEAD`` works too, and other
    paths are 404. Changes are logged with their reasons by the ``fanferro.health`` logger. The
    server reads at most 8 KiB of a request, closes each connection after one answer or 5 seconds,
    and keeps at most 64 open.

    Args:
        targets: The clients to report on, each with every consumer and outbox relay it has when a
            probe asks (or single consumers and relays). One that fails makes the probe fail.
        port: The port to listen on; 0 takes any free one, which :attr:`HealthServer.port` tells
            (for tests).
        host: The address to listen on. The default is every interface, IPv4 and IPv6, since probes
            of Kubernetes and load balancers come from outside the container; ``"127.0.0.1"`` for
            probes that run inside it.
        details: Whether the answer of a failing probe has its ``reasons``, which name consumers,
            queues and AWS error codes. By default it has only the status, as anyone who reaches the
            port can read it.
        max_receive_gap: See :meth:`ConsumerHealth.problems() <fanferro.ConsumerHealth.problems>`.
        max_dispatch_gap: See :meth:`ConsumerHealth.problems() <fanferro.ConsumerHealth.problems>`.
        max_relay_gap: See :meth:`RelayHealth.problems() <fanferro.RelayHealth.problems>`.
    """
    probes = _Probes(targets, max_receive_gap, max_dispatch_gap, max_relay_gap)
    return HealthServer(probes, port=port, host=host, details=details)


def touch_file(
    *targets: Client | Consumer | OutboxRelay,
    path: str | os.PathLike[str],
    interval: Duration = 5.0,
    max_receive_gap: Duration = DEFAULT_MAX_RECEIVE_GAP,
    max_dispatch_gap: Duration = DEFAULT_MAX_DISPATCH_GAP,
    max_relay_gap: Duration = DEFAULT_MAX_RELAY_GAP,
) -> HealthFile:
    """A file that is touched while the process is live, for probes that run a command.

    Enter it around the client, and have the command check the file's age, which must allow for a
    few intervals (30 seconds for the default)::

        async with fanferro.health.touch_file(client, path="/tmp/fanferro-live"), client:
            await client.run()

    The file is touched under the conditions of :func:`serve`'s ``/livez``: it grows old when the
    event loop is blocked, when a consumer or relay needs a restart (logged with the reasons), or when the
    process is gone. It is removed at the end. ``fanferro guide deployment`` has the ECS
    ``healthCheck`` for it.

    Args:
        targets: The clients to report on, each with every consumer and outbox relay it has (or single
            consumers and relays).
        path: The file; its directory must exist and be writable.
        interval: How often to touch it (seconds or a ``timedelta``).
        max_receive_gap: See :meth:`ConsumerHealth.problems() <fanferro.ConsumerHealth.problems>`.
        max_dispatch_gap: See :meth:`ConsumerHealth.problems() <fanferro.ConsumerHealth.problems>`.
        max_relay_gap: See :meth:`RelayHealth.problems() <fanferro.RelayHealth.problems>`.
    """
    probes = _Probes(targets, max_receive_gap, max_dispatch_gap, max_relay_gap)
    return HealthFile(probes, path=path, interval=interval)
