"""Windows refuses ``socket.socketpair()`` now and then with WinError 10055; the tests try again (#561).

An asyncio event loop makes such a pair as it is created. A runner refused it in 3 of some 250 CI runs, once each
time, for a cause nobody knows. ``conftest.py`` puts :func:`patient` around it on Windows, which covers the loops of
pytest-asyncio and those of ``asyncio.run()``, in any thread. What was refused is listed at the end of the run, and as
an annotation of the job on GitHub, so that it is counted. fanferro itself does nothing about it.
"""

from __future__ import annotations

import os
import time
from collections.abc import Callable

WSAENOBUFS = 10055
PAUSES = (0.1, 0.2, 0.4, 0.8, 1.6)
"""Seconds before each further try: about three in all."""

REFUSALS: list[str] = []
"""What was refused in this process: the test, and what came of it."""


def patient[**P, T](call: Callable[P, T], *, pauses: tuple[float, ...] = PAUSES) -> Callable[P, T]:
    """``call``, tried again after a pause while Windows refuses it with WinError 10055."""

    def attempt(*args: P.args, **kwargs: P.kwargs) -> T:
        test = os.environ.get("PYTEST_CURRENT_TEST", "no test")
        for refused, pause in enumerate(pauses):
            try:
                made = call(*args, **kwargs)
            except OSError as error:
                if error.errno != WSAENOBUFS:
                    raise
                time.sleep(pause)
            else:
                if refused:
                    REFUSALS.append(f"{test}: refused {refused} times, then made")
                return made
        REFUSALS.append(f"{test}: refused {len(pauses)} times, tried once more")
        return call(*args, **kwargs)

    return attempt


def report(refusals: list[str], *, on_github: bool) -> list[str]:
    """The lines that tell of them at the end of a run."""
    lines = [f"socket.socketpair() was refused with WinError 10055 (#561) in {refusal}" for refusal in refusals]
    return [f"::warning title=WinError 10055::{line}" for line in lines] if on_github else lines
