"""Virtual time for the cluster simulations, cut down from sim.py in the companion runtime.

When no coroutine has work to do, the loop jumps to the next timer, so a ticket that waits minutes
on models, tools and people finishes in a fraction of a second, and a seed gives one run.
"""
from __future__ import annotations

import asyncio
import selectors
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Awaitable, Callable


class _VirtualSelector:
    """Moves virtual time on to the next timer in place of blocking. The simulations do no real I/O."""

    def __init__(self, selector: selectors.BaseSelector, loop: VirtualTimeLoop):
        self._selector, self._loop = selector, loop

    def select(self, timeout: float | None = None):
        if timeout is None:  # no timer is set, so wait for a real event, as at shutdown
            return self._selector.select(timeout)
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


def run(main: Callable[..., Awaitable[Any]], *args: Any) -> Any:
    """Runs main(*args) on a fresh loop with virtual time, in a worker thread so that it also runs in Jupyter."""
    def work() -> Any:
        with asyncio.Runner(loop_factory=VirtualTimeLoop) as runner:
            return runner.run(main(*args))

    with ThreadPoolExecutor(1) as pool:
        return pool.submit(work).result()
