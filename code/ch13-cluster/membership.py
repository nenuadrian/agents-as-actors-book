"""Cluster membership from heartbeats, with a phi accrual failure detector per peer."""
from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass
from typing import Callable


@dataclass(frozen=True)
class Heartbeat:
    sender: str


@dataclass(frozen=True)
class MembersChanged:
    view: frozenset[str]


class PhiAccrual:
    """How strongly one peer is suspected, from the history of heartbeat intervals."""

    def __init__(self, pause: float = 3.0, min_std: float = 0.1, window: int = 100):
        # the names in Akka are acceptable-heartbeat-pause and min-std-deviation
        self.pause, self.min_std = pause, min_std
        self.intervals: deque[float] = deque(maxlen=window)
        self.last: float | None = None

    def heartbeat(self, at: float) -> None:
        if self.last is not None:
            self.intervals.append(at - self.last)
            n = len(self.intervals)
            self.mean = sum(self.intervals) / n
            self.std = math.sqrt(sum((x - self.mean) ** 2 for x in self.intervals) / n)
        self.last = at

    def phi(self, at: float) -> float:
        if not self.intervals:
            return 0.0
        mean, std = self.mean + self.pause, max(self.std, self.min_std)
        later = 0.5 * math.erfc((at - self.last - mean) / (std * math.sqrt(2)))
        return -math.log10(max(later, 1e-300))


class Membership:
    """One node's view of which nodes are up, kept from heartbeats sent and received."""

    def __init__(self, node, peers: list[str], on_change: Callable[[set[str]], None],
                 pause: float = 3.0, threshold: float = 8.0, interval: float = 1.0):
        self.node, self.peers, self.on_change = node, peers, on_change
        self.threshold, self.interval = threshold, interval
        self.detectors = {peer: PhiAccrual(pause) for peer in peers}
        self.view = {node.name, *peers}

    def heartbeat(self, sender: str, at: float) -> None:
        self.detectors[sender].heartbeat(at)
        if sender not in self.view:  # a peer that comes back joins the view again
            self.view.add(sender)
            self.on_change(set(self.view))

    async def run(self) -> None:
        while True:
            for peer in self.peers:
                self.node.net.send(self.node.name, peer, Heartbeat(self.node.name))
            for _ in range(4):  # checks four times per heartbeat interval
                await self.node.sleep(self.interval / 4)
                at = self.node.now()
                others = self.view - {self.node.name}
                down = {p for p in others if self.detectors[p].phi(at) > self.threshold}
                if down:
                    self.view -= down
                    self.on_change(set(self.view))
