"""A parent that starts named children, standing in for the supervisors of Chapter 8."""
from __future__ import annotations

from typing import Any, Callable

from kernel import Actor


class Group(Actor):
    def __init__(self, children: dict[str, Callable[[], Actor]]):
        self.factories = children

    async def started(self) -> None:
        self.refs = {name: self.ctx.spawn(f, name) for name, f in self.factories.items()}

    async def receive(self, message: Any) -> Any:
        if message == "refs":
            return dict(self.refs)
