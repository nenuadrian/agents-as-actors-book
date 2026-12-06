"""An event loop with virtual time, cut down from sim.py in the companion runtime.

When no task is ready, the loop moves its clock straight to the next timer instead of sleeping, so a
run with seconds of model latency and backoff finishes at once and prints the same times on each run.
"""
from __future__ import annotations

import asyncio
import selectors
from typing import Any, Awaitable, Callable


class _VirtualSelector:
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


def run(main: Callable[[], Awaitable[Any]]) -> Any:
    """Runs main() on a fresh loop with virtual time, starting at 0.0."""
    loop = VirtualTimeLoop()
    try:
        return loop.run_until_complete(main())
    finally:
        loop.close()
