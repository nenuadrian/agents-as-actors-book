"""Virtual time for the experiments, cut down from sim.py in the companion runtime.

When no task is ready, the loop moves the clock straight to the next timer instead of sleeping, so a
ticket that takes minutes of model and tool latency runs in milliseconds and the times it prints are
identical on all machines. Runs happen on a worker thread, which lets a notebook use them as well.
"""
from __future__ import annotations

import asyncio
import selectors
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Awaitable, Callable


class _VirtualSelector:
    def __init__(self, selector: selectors.BaseSelector, loop: "VirtualTimeLoop"):
        self._selector, self._loop = selector, loop

    def select(self, timeout: float | None = None):
        events = self._selector.select(0)
        if events or timeout is None:
            return events or self._selector.select(timeout)
        self._loop.advance(timeout)  # no task is ready, so jump to the next timer
        return []

    def __getattr__(self, name: str) -> Any:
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


_worker = ThreadPoolExecutor(max_workers=1)


def run(main: Callable[[], Awaitable[Any]]) -> Any:
    """Runs main() to completion on a fresh virtual-time loop and returns the result."""

    def target() -> Any:
        loop = VirtualTimeLoop()
        try:
            return loop.run_until_complete(main())
        finally:
            loop.close()

    return _worker.submit(target).result()
