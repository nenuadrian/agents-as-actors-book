"""An event loop with virtual time, cut down from sim.py in the companion runtime.

When no task is ready, the loop jumps to the next timer, so minutes of model latency take a fraction
of a second, and two runs with a fixed seed give identical events in identical order.
"""
from __future__ import annotations

import asyncio
import selectors
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Awaitable, Callable


class _VirtualSelector:
    """Polls the real selector without waiting, and moves virtual time on in place of blocking."""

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


def simulate(main: Callable[[], Awaitable[Any]]) -> Any:
    """Runs main() to the end on a fresh loop with virtual time, in a thread apart from the caller,
    which also works inside Jupyter, where the main thread already runs a loop."""
    def go() -> Any:
        loop = VirtualTimeLoop()
        try:
            return loop.run_until_complete(main())
        finally:
            loop.close()

    with ThreadPoolExecutor(1) as pool:
        return pool.submit(go).result()
