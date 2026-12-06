"""Virtual time for the runs in Chapter 14, cut down from sim.py in the companion runtime.

The loop reads the time from a counter, and when no callback is ready it moves the counter on to
the next timer instead of sleeping. A run with minutes of simulated model latency finishes at once,
and with a fixed seed it repeats exactly.
"""
from __future__ import annotations

import asyncio
import selectors
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Awaitable, Callable


class _VirtualSelector:
    """Polls the real selector without waiting and moves virtual time on in place of blocking."""

    def __init__(self, selector: selectors.BaseSelector, loop: VirtualTimeLoop):
        self._selector, self._loop = selector, loop

    def select(self, timeout: float | None = None):
        events = self._selector.select(0)
        if events or timeout is None:
            return events or self._selector.select(timeout)
        self._loop.advance(timeout)
        return []

    def __getattr__(self, name: str):
        return getattr(self._selector, name)


class VirtualTimeLoop(asyncio.SelectorEventLoop):
    def __init__(self) -> None:
        super().__init__()
        self._now = 0.0
        self._selector = _VirtualSelector(self._selector, self)

    def time(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += max(seconds, 0.0)


def now() -> float:
    return asyncio.get_running_loop().time()


def run(main: Callable[[], Awaitable[Any]]) -> Any:
    """Runs main() on virtual time in a fresh thread, which works in a script and in Jupyter."""

    def go() -> Any:
        with asyncio.Runner(loop_factory=VirtualTimeLoop) as runner:
            return runner.run(main())

    with ThreadPoolExecutor(1) as pool:
        return pool.submit(go).result()
