"""A dynamic supervisor for the Chapter 2 kernel, cut down from kernel/supervisors.py in the runtime."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

from kernel import Actor


@dataclass(frozen=True)
class StartChild:
    factory: Callable[[], Actor]
    name: str


@dataclass(frozen=True)
class Refused:
    reason: str


class DynamicSupervisor(Actor):
    """Starts workers on request, max_running at once and max_started in all."""

    def __init__(self, max_running: int, max_started: int):
        self.max_running, self.max_started = max_running, max_started
        self.started_count = 0

    async def receive(self, message: Any) -> Any:
        if not isinstance(message, StartChild):
            return None
        if self.started_count >= self.max_started:
            return Refused(f"the quota of {self.max_started} workers is used up")
        if len(self.ctx.children) >= self.max_running:
            return Refused(f"{self.max_running} workers already run")
        self.started_count += 1
        return self.ctx.spawn(message.factory, message.name)
