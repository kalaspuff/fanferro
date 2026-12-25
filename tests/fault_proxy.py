"""A proxy between fanferro and an AWS emulator that breaks connections and answers.

It speaks HTTP/1.1 to the client, knows which AWS operation each request is, and asks a plan what is to
go wrong with it (:class:`Fault`): before the call reached the emulator, or after it was applied, so that only its
answer is lost or broken. ``FaultProxy.outage`` breaks every connection instead, the open ones included.

Everything it does is written down (``calls``), so that a test can count calls per second, or tell a
message that was stored from one whose send failed. A plan made by :func:`mixed` is seeded: the same seed draws
the same faults for the same sequence of calls of each operation.

It runs on an event loop in a thread of its own, so it goes on while a test blocks its own.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import datetime as dt
import json
import random
import re
import socket
import struct
import threading
import time
import urllib.parse
from collections.abc import Callable, Coroutine, Generator, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

type Kind = Literal[
    # connections
    "close",  # closed without an answer (FIN)
    "reset",  # reset without an answer (RST)
    "reset-midway",  # reset after half of the answer
    "hang",  # no answer, and the connection stays open
    "freeze",  # nothing of the answer's body arrives after its head
    "idle-close",  # answered, then closed while the client keeps it for the next call
    "idle-reset",
    # answers
    "cut-off",  # closed after half of the answer
    "trickle",  # one byte at a time
    "trickle-body",  # the same, once the headers are there
    "length-too-long",  # Content-Length promises more than comes, and the connection stays open
    "length-too-short",  # Content-Length ends the answer early
    "empty",  # 200 without a body
    "html-200",
    "html-400",  # a proxy's pages, which say nothing about the call
    "html-403",
    "html-404",
    "html-429",
    "html-502",
    "html-503",
    "html-504",
    "bad-json",  # 200 with a body that does not parse
    "status-429",  # as AWS's throttling, with Retry-After
    "status-503",
    "unknown-code-400",
    "unknown-code-500",
    "skewed",  # refused as signed too long ago
    "skewed-ahead",  # refused as signed in the future
    # batch answers
    "batch-omits",  # leaves out the last entry
    "batch-twice",  # names the first entry twice
    "batch-unknown",  # names an entry that nobody sent
    # time
    "slow",
]

HTML = b"<html><head><title>Bad Gateway</title></head><body><h1>Bad Gateway</h1></body></html>"


@dataclass(frozen=True, slots=True)
class Fault:
    """What goes wrong with one call."""

    kind: Kind
    #: The emulator gets the call before anything goes wrong with the answer.
    applied: bool = True
    #: Seconds: how late a ``slow`` answer is, the time between two bytes that ``trickle``, and how long an
    #: idle connection stays open.
    delay: float = 0.05


@dataclass(slots=True)
class Call:
    """One request that arrived."""

    operation: str
    at: float
    connection: int
    fault: Fault | None = None
    #: Whether the emulator answered it with success.
    applied: bool = False
    fields: Mapping[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class _Message:
    start: str
    headers: list[tuple[str, str]]
    body: bytes

    def header(self, name: str) -> str | None:
        return next((value for key, value in self.headers if key.lower() == name), None)


async def _read(reader: asyncio.StreamReader, *, answers_head: bool = False) -> _Message | None:
    """The next request or response, or ``None`` at the end of the connection."""
    try:
        head = await reader.readuntil(b"\r\n\r\n")
    except asyncio.IncompleteReadError:
        return None
    start, *lines = head.decode("latin-1").rstrip("\r\n").split("\r\n")
    headers = [(name.strip(), value.strip()) for name, _, value in (line.partition(":") for line in lines)]
    message = _Message(start, headers, b"")
    if answers_head:
        return message
    if (message.header("transfer-encoding") or "").lower() == "chunked":
        chunks = []
        while size := int((await reader.readuntil(b"\r\n")).split(b";")[0], 16):
            chunks.append(await reader.readexactly(size))
            await reader.readexactly(2)
        await reader.readuntil(b"\r\n")
        message.body = b"".join(chunks)
    elif length := int(message.header("content-length") or 0):
        message.body = await reader.readexactly(length)
    return message


def _operation(request: _Message) -> tuple[str, dict[str, Any]]:
    """``"sqs:SendMessage"`` and the like, and the fields of the request."""
    if target := request.header("x-amz-target"):
        return f"sqs:{target.rpartition('.')[2]}", json.loads(request.body or b"{}")
    method, target, _ = request.start.split(" ", 2)
    path = urllib.parse.urlsplit(target)
    if method == "POST" and request.body.startswith(b"Action="):
        form = {name: values[0] for name, values in urllib.parse.parse_qs(request.body.decode()).items()}
        service = "sts" if form["Action"] == "GetCallerIdentity" else "sns"
        return f"{service}:{form['Action']}", form
    is_object = len(path.path.strip("/").split("/", 1)) > 1
    name = {"GET": "Get", "PUT": "Put", "HEAD": "Head", "DELETE": "Delete", "POST": "Post"}.get(method, method)
    if name == "Put" and not is_object:
        name = "Create"
    if name == "Get" and path.query.startswith("location"):
        return "s3:GetBucketLocation", {"path": urllib.parse.unquote(path.path)}
    return f"s3:{name}{'Object' if is_object else 'Bucket'}", {"path": urllib.parse.unquote(path.path)}


def _broken_batch(kind: Kind, answer: _Message) -> bytes:
    """A batch answer that does not match its request."""
    if answer.body.lstrip().startswith(b"{"):
        document = json.loads(answer.body)
        entries = document.get("Successful") or []
        if kind == "batch-omits":
            document["Successful"] = entries[:-1]
        elif entries:
            document["Successful"] = [*entries, entries[0] | ({"Id": "77"} if kind == "batch-unknown" else {})]
        return json.dumps(document).encode()
    members = re.findall(rb"<member>.*?</member>", answer.body, re.DOTALL)
    if not members:
        return answer.body
    if kind == "batch-omits":
        return answer.body.replace(members[-1], b"", 1)
    extra = re.sub(rb"<Id>.*?</Id>", b"<Id>77</Id>", members[0]) if kind == "batch-unknown" else members[0]
    return answer.body.replace(members[0], members[0] + extra, 1)


def _aws_error(operation: str, code: str, message: str) -> tuple[str, bytes]:
    """An error as the operation's service words it."""
    if operation.startswith("sqs:"):
        body = json.dumps({"__type": f"com.amazonaws.sqs#{code}", "message": message}).encode()
        return "application/x-amz-json-1.0", body
    error = f"<Error><Code>{code}</Code><Message>{message}</Message></Error>"
    if not operation.startswith("s3:"):
        error = f"<ErrorResponse>{error}</ErrorResponse>"
    return "text/xml", error.encode()


_SKEWED = {
    "skewed": "Signature expired: 20260101T000000Z is now earlier than 20260101T000500Z (20260101T001000Z - 5 min.)",
    "skewed-ahead": "Signature not yet current: 20260101T001000Z is still later than 20260101T000500Z "
    "(20260101T000000Z + 5 min.)",
}
_REASONS = {
    200: "OK",
    400: "Bad Request",
    403: "Forbidden",
    404: "Not Found",
    429: "Too Many Requests",
    500: "Internal Server Error",
}


def _made_up(operation: str, kind: Kind) -> _Message | None:
    """The answer that takes the place of the emulator's."""
    status, headers, content_type = 200, [], "text/html"
    match kind:
        case "empty":
            body = b""
        case "bad-json":
            body, content_type = b'{"Messages": [{"MessageId": "x", ', "application/x-amz-json-1.0"
        case "html-200" | "html-400" | "html-403" | "html-404" | "html-429" | "html-502" | "html-503" | "html-504":
            status, body = int(kind[5:]), HTML
        case "status-429" | "status-503":
            status, headers = int(kind[7:]), [("Retry-After", "1")]
            code = "ThrottlingException" if status == 429 else "ServiceUnavailable"
            content_type, body = _aws_error(operation, code, "come back later")
        case "unknown-code-400" | "unknown-code-500":
            status = int(kind[13:])
            content_type, body = _aws_error(operation, "SomethingNew", f"nobody knows this {status}")
        case "skewed" | "skewed-ahead":
            status = 403
            code = {"sqs": "InvalidSignatureException", "s3": "RequestTimeTooSkewed"}.get(operation.split(":")[0])
            content_type, body = _aws_error(operation, code or "SignatureDoesNotMatch", _SKEWED[kind])
        case _:
            return None
    reason = _REASONS.get(status, "Bad Gateway")
    return _Message(f"HTTP/1.1 {status} {reason}", [("Content-Type", content_type), *headers], body)


class _GoneError(Exception):
    """The connection to the client ends here."""


type Plan = Callable[[str, int], Fault | None]


class FaultProxy:
    """See the module's docstring. ``plan`` gets the operation and how many calls of it came before."""

    def __init__(self, upstream: str, plan: Plan = lambda operation, number: None) -> None:
        self.plan = plan
        self.calls: list[Call] = []
        #: Connections accepted, and those open now.
        self.connections = 0
        self.open: dict[int, asyncio.StreamWriter] = {}
        #: How far AWS's clock is ahead of this host's, in seconds. Its answers carry the time, and it refuses requests
        #: that were signed more than 5 minutes off (S3: 15), as AWS does. ``None``: no clock.
        self.clock: float | None = None
        #: The access keys of ``credential_sources.FakeAws`` tell when they expire: whether those that did are refused.
        self.expires = False
        self._outage: str | None = None
        #: The connections that an outage silenced for good.
        self._silent: set[int] = set()
        self._counts: collections.Counter[str] = collections.Counter()
        host = urllib.parse.urlsplit(upstream)
        self._upstream = (host.hostname or "127.0.0.1", host.port or 80)
        self._loop = asyncio.new_event_loop()
        self._tasks: set[asyncio.Task[None]] = set()
        self._server: asyncio.Server | None = None
        self._thread = threading.Thread(target=self._loop.run_forever, name="fault-proxy", daemon=True)
        self._thread.start()
        self.port = self._do(self._listen(0))
        self.url = f"http://127.0.0.1:{self.port}"

    # -- for tests ---------------------------------------------------------------------------------------------

    def fail(self, operation: str, fault: Fault, *, times: int | None = None) -> None:
        """Breaks the next ``times`` calls of ``operation`` (``"sqs:SendMessage"``, or ``"*"``), or all of them."""
        left = [times]

        def plan(name: str, number: int) -> Fault | None:
            if operation not in ("*", name) or left[0] == 0:
                return None
            if left[0] is not None:
                left[0] -= 1
            return fault

        self.plan = plan

    def heal(self) -> None:
        self.plan = lambda operation, number: None

    def begin_outage(self, kind: Literal["refused", "blackhole", "reset"]) -> None:
        """Takes the network away: new connections are refused (or accepted and never served), open ones reset, or
        silent for good (``"blackhole"``: what a lost route or a firewall that forgot them looks like)."""
        self._do(self._begin_outage(kind))

    def end_outage(self) -> None:
        """New connections work again. Those that fell silent stay silent, as nobody knows them any more."""
        self._do(self._end_outage())

    @contextlib.contextmanager
    def outage(self, kind: Literal["refused", "blackhole", "reset"]) -> Generator[None]:
        self.begin_outage(kind)
        try:
            yield
        finally:
            self.end_outage()

    def silenced(self) -> int:
        """How many connections the client still has that a ``"blackhole"`` silenced."""
        return len(self._silent & set(self.open))

    def of(self, operation: str) -> list[Call]:
        return [call for call in list(self.calls) if call.operation == operation]

    def close(self) -> None:
        self._do(self._close())
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(10)
        self._loop.close()

    # -- on its own loop ---------------------------------------------------------------------------------------

    def _do[T](self, work: Coroutine[Any, Any, T]) -> T:
        return asyncio.run_coroutine_threadsafe(work, self._loop).result(30)

    async def _listen(self, port: int) -> int:
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", port, limit=2**21, backlog=500)
        return int(self._server.sockets[0].getsockname()[1])

    async def _begin_outage(self, kind: str) -> None:
        self._outage = kind
        if kind == "refused" and self._server is not None:
            self._server.close()
            self._server = None
        if kind == "blackhole":
            self._silent |= self.open.keys()
        else:
            for writer in list(self.open.values()):
                _reset(writer)

    async def _end_outage(self) -> None:
        self._outage = None
        if self._server is None:
            await self._listen(self.port)

    async def _close(self) -> None:
        if self._server is not None:
            self._server.close()
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task is not None
        self._tasks.add(task)
        self.connections += 1
        number = self.connections
        self.open[number] = writer
        served = _Connection(self, number, reader, writer)
        try:
            await served.serve()
        except (_GoneError, OSError, asyncio.IncompleteReadError, asyncio.CancelledError):
            pass
        finally:
            self._tasks.discard(task)
            self.open.pop(number, None)
            served.end()


def _reset(writer: asyncio.StreamWriter) -> None:
    """Closes with a RST instead of a FIN."""
    sock = writer.get_extra_info("socket")
    with contextlib.suppress(OSError):
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    writer.transport.abort()


class _Connection:
    """One connection of the client, with one of its own to the emulator."""

    def __init__(
        self, proxy: FaultProxy, number: int, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.proxy = proxy
        self.number = number
        self.reader = reader
        self.writer = writer
        self.upstream: tuple[asyncio.StreamReader, asyncio.StreamWriter] | None = None

    def end(self) -> None:
        self.writer.close()
        if self.upstream is not None:
            self.upstream[1].close()

    async def _silent(self) -> None:
        """Reads what comes and says nothing, until the client gives up."""
        while await self.reader.read(65536):
            pass
        raise _GoneError

    async def _until_outage(self) -> None:
        if self.proxy._outage == "blackhole" or self.number in self.proxy._silent:
            await self._silent()

    async def serve(self) -> None:
        while True:
            await self._until_outage()
            request = await _read(self.reader)
            await self._until_outage()
            if request is None:
                return
            operation, fields = _operation(request)
            number = self.proxy._counts[operation]
            self.proxy._counts[operation] += 1
            fault = self.proxy.plan(operation, number)
            call = Call(operation, time.monotonic(), self.number, fault, fields=fields)
            self.proxy.calls.append(call)
            answer = None
            if refusal := self._refused_for_its_time(operation, request) or self._refused_for_its_key(
                operation, request
            ):
                answer, fault = refusal, None
            elif fault is None or fault.applied:
                answer = await self._forward(request)
                call.applied = answer.start.split(" ")[1].startswith("2")
            await self._until_outage()
            head_only = request.start.startswith("HEAD ")
            await self._answer(operation, fault, answer, head_only=head_only)

    def _now(self) -> dt.datetime:
        return dt.datetime.now(dt.UTC) + dt.timedelta(seconds=self.proxy.clock or 0)

    def _refused_for_its_time(self, operation: str, request: _Message) -> _Message | None:
        if self.proxy.clock is not None and "X-Amz-Expires=" in request.start:
            return self._refused_for_its_url(operation, request)
        signed = request.header("x-amz-date")
        if self.proxy.clock is None or signed is None:
            return None
        now, limit = self._now(), dt.timedelta(minutes=15 if operation.startswith("s3:") else 5)
        at = dt.datetime.strptime(signed, "%Y%m%dT%H%M%S%z")
        if abs(now - at) <= limit:
            return None
        return _made_up(operation, "skewed" if now > at else "skewed-ahead")

    def _refused_for_its_url(self, operation: str, request: _Message) -> _Message | None:
        """A presigned URL holds from when it was signed (as S3, give or take 15 minutes) for as long as it says."""
        query = urllib.parse.parse_qs(urllib.parse.urlsplit(request.start.split(" ")[1]).query)
        at = dt.datetime.strptime(query["X-Amz-Date"][0], "%Y%m%dT%H%M%S%z")
        if at - self._now() > dt.timedelta(minutes=15):
            message = "Request is not yet valid"
        elif self._now() >= at + dt.timedelta(seconds=int(query["X-Amz-Expires"][0])):
            message = "Request has expired"
        else:
            return None
        content_type, body = _aws_error(operation, "AccessDenied", message)
        return _Message("HTTP/1.1 403 Forbidden", [("Content-Type", content_type)], body)

    def _refused_for_its_key(self, operation: str, request: _Message) -> _Message | None:
        key = re.search(r"Credential=AKID\d+X(\d+)/", request.header("authorization") or "")
        if not self.proxy.expires or key is None or time.time() * 1000 <= int(key[1]):
            return None
        content_type, body = _aws_error(
            operation, "ExpiredToken", "The security token included in the request is expired"
        )
        return _Message("HTTP/1.1 403 Forbidden", [("Content-Type", content_type)], body)

    async def _forward(self, request: _Message) -> _Message:
        fresh = self.upstream is None
        if self.upstream is None:
            self.upstream = await asyncio.open_connection(*self.proxy._upstream, limit=2**21)
        reader, writer = self.upstream
        head = "".join(f"{name}: {value}\r\n" for name, value in request.headers)
        try:
            writer.write(f"{request.start}\r\n{head}\r\n".encode("latin-1") + request.body)
            await writer.drain()
            answer = await _read(reader, answers_head=request.start.startswith("HEAD "))
        except OSError:
            answer = None
        if answer is None:
            writer.close()
            self.upstream = None
            if fresh:
                raise _GoneError  # the emulator is gone
            return await self._forward(request)
        if (answer.header("connection") or "").lower() == "close":
            writer.close()
            self.upstream = None
        return answer

    async def _answer(self, operation: str, fault: Fault | None, answer: _Message | None, *, head_only: bool) -> None:
        kind = fault.kind if fault is not None else None
        if fault is not None and kind is not None:
            answer = _made_up(operation, kind) or answer
        match kind:
            case "close":
                raise _GoneError
            case "reset":
                _reset(self.writer)
                raise _GoneError
            case "hang":
                await self._silent()
            case "slow":
                assert fault is not None
                await asyncio.sleep(fault.delay)
        if answer is None:  # not applied, and nothing to say in its place
            answer = _Message("HTTP/1.1 503 Service Unavailable", [("Content-Type", "text/html")], HTML)
        body = answer.body
        if kind in ("batch-omits", "batch-twice", "batch-unknown"):
            body = _broken_batch(kind, answer)
        length = answer.header("content-length") if head_only else str(len(body))
        if kind == "length-too-long":
            length = str(len(body) + 100)
        elif kind == "length-too-short":
            length = str(len(body) // 2)
        headers = [
            (name, value)
            for name, value in answer.headers
            if name.lower() not in ("content-length", "transfer-encoding", "connection")
            and not (name.lower() == "date" and self.proxy.clock is not None)
        ]
        if self.proxy.clock is not None:
            headers.append(("Date", self._now().strftime("%a, %d %b %Y %H:%M:%S GMT")))
        head = "".join(f"{name}: {value}\r\n" for name, value in [*headers, ("Content-Length", length or "0")])
        start = f"{answer.start}\r\n{head}\r\n".encode("latin-1")
        if head_only:
            body = b""
        half = body[: len(body) // 2]
        match kind:
            case "cut-off":
                self.writer.write(start + half)
                await self.writer.drain()
                raise _GoneError
            case "reset-midway":
                self.writer.write(start + half)
                await self.writer.drain()
                await asyncio.sleep(0.02)  # or the client's kernel throws away what it has not read
                _reset(self.writer)
                raise _GoneError
            case "freeze":
                self.writer.write(start)
                await self._silent()
            case "trickle" | "trickle-body":
                assert fault is not None
                slowly = start + body
                if kind == "trickle-body":
                    self.writer.write(start)
                    slowly = body
                for byte in slowly:
                    self.writer.write(bytes([byte]))
                    await self.writer.drain()
                    await asyncio.sleep(fault.delay)
            case "length-too-short":
                self.writer.write(start + body)
                await self.writer.drain()
                raise _GoneError
            case _:
                self.writer.write(start + body)
                await self.writer.drain()
        if kind in ("idle-close", "idle-reset"):
            assert fault is not None
            await asyncio.sleep(fault.delay)
            if kind == "idle-reset":
                _reset(self.writer)
            raise _GoneError


def mixed(seed: int, chances: Mapping[str, float], kinds: list[Fault]) -> Plan:
    """Breaks a share of the calls (``chances`` by operation, or ``"*"``), each with one of ``kinds``."""

    def plan(operation: str, number: int) -> Fault | None:
        draw = random.Random(f"{seed}/{operation}/{number}")
        if draw.random() >= chances.get(operation, chances.get("*", 0.0)):
            return None
        return draw.choice(kinds)

    return plan
