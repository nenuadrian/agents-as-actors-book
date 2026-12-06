"""A cut-down session for the chapter, with a scripted plan standing in for the model.

The session holds references to the tools it was granted and to no others. It runs the plan as piped
work, which leaves the mailbox free, so a Cancel or a Status question is handled while a tool call
or an approval is in flight.
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

from kernel import Actor, ActorRef, PipeResult
from tools import Invoke, ToolOutcome


@dataclass(frozen=True)
class RunTask:
    plan: tuple[tuple[str, dict], ...]


@dataclass(frozen=True)
class Cancel:
    reason: str = "canceled"


@dataclass(frozen=True)
class Status:
    pass


class Session(Actor):
    def __init__(self, task: str, tools: dict[str, ActorRef], log: list[str] | None = None,
                 clock: float | None = None, step_timeout: float = 120.0):
        self.task, self.tools, self.step_timeout = task, tools, step_timeout
        self.log = log if log is not None else []
        self.clock = time.monotonic() if clock is None else clock
        self.status, self.calls = "new", 0

    def note(self, text: str) -> None:
        self.log.append(f"{time.monotonic() - self.clock:4.1f}s  {self.task:<16} {text}")

    async def receive(self, message: Any) -> Any:
        if isinstance(message, RunTask):
            self.status = "running"
            self.work = self.ctx.pipe(self.run(message.plan), "plan")
        elif isinstance(message, Cancel) and self.status == "running":
            self.work.cancel()
            self.status = f"canceled, {message.reason}"
            self.note(self.status)
        elif isinstance(message, Status):
            return self.status
        elif isinstance(message, PipeResult):
            self.status = "failed" if message.error else "done"
            self.note(self.status)
        return None

    async def run(self, plan: tuple[tuple[str, dict], ...]) -> None:
        for name, arguments in plan:
            outcome = await self.call(name, arguments)
            first = outcome.content.splitlines()[0] if outcome.content else ""
            self.note(f"{name}: {'error, ' if outcome.is_error else ''}{first}")

    async def call(self, name: str, arguments: dict) -> ToolOutcome:
        self.calls += 1
        call_id, tool = f"c{self.calls}", self.tools.get(name)
        if tool is None:
            return ToolOutcome(call_id, f"{name} is not available to {self.task}", True)
        return await tool.ask(Invoke(call_id, arguments, self.task), timeout=self.step_timeout)
