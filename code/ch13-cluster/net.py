"""A simulated network between nodes and services, with delays, lost messages and partitions."""
from __future__ import annotations

import asyncio
import random
from typing import Any, Awaitable, Callable

Service = Callable[[str, Any], Awaitable[Any]]


class Network:
    """Delivers messages between endpoints after a short delay, and drops them across a cut link."""

    def __init__(self, seed: int = 0, delay: tuple[float, float] = (0.001, 0.010)):
        self.rng, self.delay = random.Random(seed), delay
        self.nodes: dict[str, Callable[[str, Any], None]] = {}
        self.services: dict[str, Service] = {}
        self.cut: set[frozenset[str]] = set()
        self.sent = 0
        self.last: dict[tuple[str, str], float] = {}  # arrival of the last message per pair, which keeps pairs in order
        self._tasks: set[asyncio.Task] = set()

    def linked(self, a: str, b: str) -> bool:
        return frozenset((a, b)) not in self.cut and (b in self.nodes or b in self.services)

    def partition(self, side: list[str], rest: list[str]) -> None:
        self.cut |= {frozenset((a, b)) for a in side for b in rest}

    def heal(self) -> None:
        self.cut.clear()

    def _later(self, src: str, dst: str, arrive: Callable[[], None]) -> None:
        """Delivers after a delay if the link holds both when the message leaves and when it lands."""
        if not self.linked(src, dst):
            return
        self.sent += 1
        loop = asyncio.get_running_loop()
        at = max(loop.time() + self.rng.uniform(*self.delay), self.last.get((src, dst), 0.0) + 1e-6)
        self.last[(src, dst)] = at
        loop.call_at(at, lambda: self.linked(src, dst) and arrive())

    def send(self, src: str, dst: str, message: Any) -> None:
        """A one-way message to a node, the network form of tell."""
        self._later(src, dst, lambda: self.nodes[dst](src, message))

    async def call(self, src: str, dst: str, request: Any, timeout: float = 2.0) -> Any:
        """A request to a service and the reply, the network form of ask. A cut link loses either one."""
        future = asyncio.get_running_loop().create_future()

        async def serve() -> None:
            value = await self.services[dst](src, request)
            self._later(dst, src, lambda: future.done() or future.set_result(value))

        def arrive() -> None:
            task = asyncio.ensure_future(serve())
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

        self._later(src, dst, arrive)
        return await asyncio.wait_for(future, timeout)
