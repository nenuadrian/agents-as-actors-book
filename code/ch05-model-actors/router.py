"""A static router over provider pools, which sessions reach at /models/main.

The router tries the pools in a fixed order and fails over to the next pool when one gives up on a
request, within the deadline that came with the request. Replacing a pool, as a credential rotation
does, starts the new pool beside the old one and lets the old one drain.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Callable

from kernel import Actor, ActorRef, PipeResult, remaining, tell_on_cancel
from messages import Cancel, Complete, CredentialError, RetryableModelError
from pool import Drain


@dataclass(frozen=True)
class Replace:
    """Start a new pool under the name and let the old one drain."""

    name: str
    factory: Callable[[], Actor]


@dataclass
class Routed:
    message: Complete
    reply: asyncio.Future | None
    deadline: float | None
    index: int = 0
    task: asyncio.Task | None = None


class ProviderRouter(Actor):
    """Tries provider pools in a fixed order, within the request deadline."""

    def __init__(self, pools: dict[str, Callable[[], Actor]]):
        self.factories = pools
        self.generation = 0

    async def started(self) -> None:
        self.pools: dict[str, ActorRef] = {
            name: self.ctx.spawn(make, name) for name, make in self.factories.items()}
        self.order = list(self.pools)
        self.routed: dict[str, Routed] = {}

    async def receive(self, message: Any) -> Any:
        if isinstance(message, Complete):
            routed = Routed(message, self.ctx.defer(), self.ctx.deadline)
            self.routed[message.request.id] = routed
            tell_on_cancel(routed.reply, self.ctx.self_ref, Cancel(message.request.id))
            self._forward(routed)
        elif isinstance(message, PipeResult):
            self._on_result(message)
        elif isinstance(message, Cancel):
            routed = self.routed.pop(message.request_id, None)
            if routed is not None:
                routed.task.cancel()
        elif isinstance(message, Replace):
            self._replace(message)

    def _forward(self, routed: Routed) -> None:
        name = self.order[routed.index]
        self.ctx.publish(f"{routed.message.request.id} goes to {name}")
        budget = remaining(routed.deadline)
        work = self.pools[name].ask(routed.message, timeout=budget)
        routed.task = self.ctx.pipe(work, (routed.message.request.id, routed.index))

    def _on_result(self, result: PipeResult) -> None:
        request_id, index = result.tag
        routed = self.routed.get(request_id)
        if routed is None or routed.index != index:
            return
        error, left = result.error, remaining(routed.deadline, float("inf"))
        failover = isinstance(error, (RetryableModelError, CredentialError))
        if failover and left > 0 and index + 1 < len(self.order):
            self.ctx.publish(f"{self.order[index]} gave up, failing over")
            routed.index += 1
            return self._forward(routed)
        self.routed.pop(request_id)
        if routed.reply is None or routed.reply.done():
            return
        if error is None:
            routed.reply.set_result(result.value)
        else:
            routed.reply.set_exception(error)

    def _replace(self, message: Replace) -> None:
        self.generation += 1
        name = f"{message.name}-{self.generation + 1}"
        old = self.pools[message.name]
        self.pools[message.name] = self.ctx.spawn(message.factory, name)
        self.ctx.publish(f"{message.name} now runs as {name}, the old pool drains")
        old.tell(Drain())
