"""A node of the simulated cluster, which runs the Chapter 2 kernel with a membership view and a region."""
from __future__ import annotations

import asyncio
import random
from typing import Any, Awaitable

from kernel import ActorSystem
from membership import Heartbeat, Membership, MembersChanged
from net import Network
from vtime import now


class Node:
    def __init__(self, name: str, net: Network, peers: list[str], seed: int = 0, pause: float = 3.0):
        self.name, self.net, self.peers = name, net, peers
        self.rng = random.Random(f"{seed}/{name}")
        self.paused_until = 0.0
        self.membership = Membership(self, peers, self.view_changed, pause=pause)
        self.region = None
        self.log: list[tuple[float, str]] = []
        self._tasks: set[asyncio.Task] = set()

    async def start(self, region_factory=None, heartbeats: bool = True) -> Node:
        self.system = await ActorSystem().start()
        if region_factory is not None:
            self.region = self.system.spawn(lambda: region_factory(self), "sessions")
        self.net.nodes[self.name] = self.deliver
        if heartbeats:
            self.background(self.membership.run())
        return self

    def now(self) -> float:
        return now()

    async def call(self, service: str, request: tuple, timeout: float = 2.0) -> Any:
        return await self.net.call(self.name, service, request, timeout)

    def note(self, text: str) -> None:
        self.log.append((now(), f"{self.name}: {text}"))

    def background(self, work: Awaitable[Any]) -> None:
        task = asyncio.ensure_future(work)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def sleep(self, seconds: float) -> None:
        """Waits, and waits longer while the node is paused, as a stalled process would."""
        await asyncio.sleep(seconds)
        while now() < self.paused_until:
            await asyncio.sleep(self.paused_until - now())

    def pause(self, seconds: float) -> None:
        self.paused_until = now() + seconds

    def deliver(self, src: str, message: Any) -> None:
        if now() < self.paused_until:
            asyncio.get_running_loop().call_at(self.paused_until, self.deliver, src, message)
        elif isinstance(message, Heartbeat):
            self.membership.heartbeat(src, now())
        elif self.region is not None:
            self.region.tell(message)

    def view_changed(self, view: set[str]) -> None:
        self.note(f"view {sorted(view)}")
        if self.region is not None:
            self.region.tell(MembersChanged(frozenset(view)))

    async def stop(self) -> None:
        """Stops the node at once, as a crash would, and sends no more messages."""
        self.net.nodes.pop(self.name, None)
        for task in list(self._tasks) + list(self.system._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, *self.system._tasks, return_exceptions=True)
