"""The durable session of Chapter 10, which journals events and rebuilds the state by replay."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

from journal import Journal
from kernel import Actor, ActorRef
from state import VERSIONS, SessionState
from upcast import upcast
from world import Complete, Invoke

BEHAVIOR = "ticket@1"


@dataclass(frozen=True)
class RunTask:
    text: str


@dataclass(frozen=True)
class Step:
    pass


class DurableSession(Actor):
    def __init__(self, task_id: str, journal: Journal, model: ActorRef, titler: ActorRef,
                 tools: ActorRef, snapshot_every: int = 0):
        self.task_id, self.journal = task_id, journal
        self.model, self.titler, self.tools = model, titler, tools
        self.snapshot_every = snapshot_every

    async def started(self) -> None:
        self.replayed = 0
        after, saved = self.journal.latest_snapshot(self.task_id)
        self.state = SessionState(**saved) if saved else SessionState()
        for seq, kind, v, payload in self.journal.events(self.task_id, after):
            self.state.apply(kind, upcast(kind, v, payload))
            self.replayed += 1
        if self.state.status == "running":
            self.ctx.self_ref.tell(Step())

    def record(self, kind: str, payload: dict) -> None:
        seq = self.journal.append(self.task_id, kind, payload, VERSIONS.get(kind, 1))
        self.state.apply(kind, payload)
        if self.snapshot_every and self.state.events % self.snapshot_every == 0:
            self.journal.save_snapshot(self.task_id, seq, asdict(self.state))

    async def receive(self, message: Any) -> Any:
        if isinstance(message, RunTask) and self.state.status == "new":
            self.record("task", {"text": message.text, "behavior": BEHAVIOR})
            title = await self.titler.ask(Complete(self.state.transcript), timeout=5.0)
            self.record("title", title)
            self.ctx.self_ref.tell(Step())
        elif isinstance(message, Step) and self.state.status == "running":
            await self.step()
            if self.state.status == "running":
                self.ctx.self_ref.tell(Step())

    async def step(self) -> None:
        pending = self.state.pending_calls()
        if pending:
            for call in pending:
                result = await self.tools.ask(Invoke(call, self.task_id), timeout=5.0)
                self.record("tool_result", result)
            return
        request = Complete(list(self.state.transcript), self.state.behavior)
        reply = await self.model.ask(request, timeout=5.0)
        if "error" in reply:
            self.record("final", {"text": reply["error"], "status": "failed"})
            return
        self.record("model_reply", reply)
        if not reply["tool_calls"]:
            self.record("final", {"text": reply["text"]})
