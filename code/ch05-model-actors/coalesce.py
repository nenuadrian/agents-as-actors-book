"""An actor in front of a model actor that shares calls and keeps replies for a while.

Identical requests in flight share one call, as long as the running call's deadline covers the new
caller. The call is canceled once all the callers have given up. Replies are kept for ttl
seconds and answer a later identical request without a call.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
from dataclasses import dataclass, field
from typing import Any

from kernel import Actor, ActorRef, PipeResult, now, tell_on_cancel
from messages import Complete, ModelReply, ModelRequest


def request_key(request: ModelRequest) -> str:
    """Two requests with this key ask the model the same question."""
    body = [request.system, list(request.transcript), request.max_tokens]
    return hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()


def covers(running: float | None, wanted: float | None) -> bool:
    return running is None or (wanted is not None and wanted <= running)


@dataclass
class Flight:
    key: str
    deadline: float | None
    waiters: list[asyncio.Future] = field(default_factory=list)
    task: asyncio.Task | None = None


@dataclass(frozen=True)
class Left:
    flight: Flight


class Coalescer(Actor):
    """Shares one call among identical requests, and keeps replies ttl seconds."""

    def __init__(self, target: ActorRef, ttl: float = 0.0):
        self.target, self.ttl = target, ttl
        self.flights: dict[str, Flight] = {}
        self.kept: dict[str, tuple[float, ModelReply]] = {}

    async def receive(self, message: Any) -> Any:
        if isinstance(message, Complete):
            key = request_key(message.request)
            if key in self.kept and now() < self.kept[key][0]:
                return self.kept[key][1]
            flight = self.flights.get(key)
            if flight is None or not covers(flight.deadline, self.ctx.deadline):
                flight = self.flights[key] = Flight(key, self.ctx.deadline)
                flight.task = self.ctx.pipe(self.target.ask(message), flight)
            reply = self.ctx.defer()
            flight.waiters.append(reply)
            tell_on_cancel(reply, self.ctx.self_ref, Left(flight))
        elif isinstance(message, Left):
            flight = message.flight
            if flight.task.done() or not all(w.done() for w in flight.waiters):
                return
            flight.task.cancel()
            self._forget(flight)
            self.ctx.publish("all callers left, call canceled")
        elif isinstance(message, PipeResult):
            flight = message.tag
            self._forget(flight)
            if message.error is None and self.ttl > 0:
                self.kept[flight.key] = (now() + self.ttl, message.value)
            for waiter in flight.waiters:
                if waiter.done():
                    continue
                if message.error is None:
                    waiter.set_result(message.value)
                else:
                    waiter.set_exception(message.error)

    def _forget(self, flight: Flight) -> None:
        if self.flights.get(flight.key) is flight:
            del self.flights[flight.key]
