"""Locks that a child process finds free after ``fork()``."""

from __future__ import annotations

import os
import threading
import weakref


class ForkSafeLock:
    """A ``threading.Lock`` (used as ``with lock:``) that a forked child finds released.

    ``fork()`` copies a lock as it is, held if another thread of the parent holds it then, but not the
    thread that would release it: the child would wait for it forever. The child may find what the lock
    protects half updated, so use it only for state that can stand that, such as counters.
    """

    __slots__ = ("__weakref__", "_lock")

    def __init__(self) -> None:
        self._lock = threading.Lock()
        _LOCKS.add(self)

    def __enter__(self) -> None:
        self._lock.acquire()

    def __exit__(self, *_: object) -> None:
        self._lock.release()


_LOCKS: weakref.WeakSet[ForkSafeLock] = weakref.WeakSet()


def _renew_locks() -> None:
    for lock in list(_LOCKS):
        lock._lock = threading.Lock()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_renew_locks)
