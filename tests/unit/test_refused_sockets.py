"""The tests' own answer to Windows refusing ``socket.socketpair()`` (``tests/refused_sockets.py``, #561)."""

from __future__ import annotations

import asyncio
import socket
import sys
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest

from tests import refused_sockets

Pair = tuple[socket.socket, socket.socket]


@pytest.fixture(autouse=True)
def refusals(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Those of the test, which the run does not report."""
    found: list[str] = []
    monkeypatch.setattr(refused_sockets, "REFUSALS", found)
    return found


def refusing(errors: Iterator[OSError]) -> Callable[..., Pair]:
    """``socket.socketpair()``, which raises each of ``errors`` before it works."""
    real = socket.socketpair

    def socketpair(*args: Any) -> Pair:
        for error in errors:
            raise error
        return real(*args)

    return socketpair


def no_buffer_space() -> OSError:
    return OSError(refused_sockets.WSAENOBUFS, "lacked sufficient buffer space or because a queue was full")


@pytest.mark.parametrize("in_threads", [False, True])
def test_loops_are_made_although_windows_refuses_their_sockets_at_first(
    monkeypatch: pytest.MonkeyPatch, refusals: list[str], in_threads: bool
) -> None:
    refused = refusing(iter([no_buffer_space(), no_buffer_space()]))
    monkeypatch.setattr(socket, "socketpair", refused_sockets.patient(refused, pauses=(0.001,) * 3))

    def run() -> int:
        return asyncio.run(asyncio.sleep(0, 1))

    if in_threads:
        with ThreadPoolExecutor(4) as pool:
            assert sum(pool.map(lambda _: run(), range(8))) == 8
    else:
        assert run() == 1
    assert refusals
    assert all("test_loops_are_made" in line and "then made" in line for line in refusals)


def test_a_refusal_that_lasts_and_other_errors_are_raised(refusals: list[str]) -> None:
    lasting = refused_sockets.patient(refusing(no_buffer_space() for _ in range(9)), pauses=(0.001,) * 3)
    with pytest.raises(OSError, match="buffer space"):
        lasting()
    assert len(refusals) == 1
    assert "refused 3 times, tried once more" in refusals[0]

    other = refused_sockets.patient(refusing(iter([OSError(24, "too many open files")])))
    with pytest.raises(OSError, match="too many open files"):
        other()
    assert len(refusals) == 1


def test_a_refusal_is_reported_and_annotates_the_job_on_github() -> None:
    line = "socket.socketpair() was refused with WinError 10055 (#561) in a test: refused 1 times, then made"
    found = ["a test: refused 1 times, then made"]
    assert refused_sockets.report(found, on_github=False) == [line]
    assert refused_sockets.report(found, on_github=True) == [f"::warning title=WinError 10055::{line}"]
    assert refused_sockets.report([], on_github=True) == []


@pytest.mark.skipif(sys.platform != "win32", reason="only Windows refuses them")
def test_the_sockets_of_every_loop_are_tried_again_on_windows() -> None:
    assert socket.socketpair.__qualname__.startswith("patient.")
