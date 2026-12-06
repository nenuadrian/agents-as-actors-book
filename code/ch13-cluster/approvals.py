"""Stands in for the people who approve deployments."""
from __future__ import annotations

import asyncio
import random

from net import Network
from region import Approved, Deliver


class Approvals:
    """Answers within the hour, through whichever node the person's browser reaches."""

    def __init__(self, net: Network, seed: int, within: tuple[float, float] = (60.0, 3600.0)):
        self.net, self.rng, self.within = net, random.Random(seed), within

    async def __call__(self, node: str, request: tuple) -> str:
        task = request[1]
        asyncio.get_running_loop().call_later(self.rng.uniform(*self.within), self.answer, task)
        return "ok"

    def answer(self, task: str) -> None:
        entry = self.rng.choice(sorted(self.net.nodes))
        self.net.send("approvals", entry, Deliver(task, Approved()))
