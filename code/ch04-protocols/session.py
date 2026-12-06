"""The session of TICKET-42 as an explicit state machine, with a policy for mid-turn input."""
from __future__ import annotations

from typing import Any

from kernel import Actor, ActorRef
from messages import (Event, GetStatus, ModelReplied, Prompt, RunTask, RunTool, Steer,
                      TaskFinished, ToolFinished)


class Session(Actor):
    TRANSITIONS = {  # (state, message type) -> handler
        ("idle", RunTask): "start",
        ("thinking", ModelReplied): "on_reply",
        ("acting", ToolFinished): "on_tool",
    }

    def __init__(self, model: ActorRef, tools: dict[str, ActorRef],
                 policy: str = "steer", watcher: ActorRef | None = None):
        self.model, self.tools, self.policy = model, tools, policy
        self.watcher = watcher
        self.state, self.transcript, self.held = "idle", [], []
        self.pending: set[str] = set()  # ids of the requests still owed a reply
        self.rejected: list[tuple[str, str]] = []
        self.discarded = self.skipped = self.cut_off = 0

    async def receive(self, message: Any) -> Any:
        if isinstance(message, GetStatus):
            return self.state, len(self.transcript)
        if isinstance(message, Steer):
            return self.steer(message.text)
        handler = self.TRANSITIONS.get((self.state, type(message)))
        if handler is None or self.stale(message):
            self.reject(message)
            return None
        self.pending.discard(self.ctx.envelope.causation)
        getattr(self, handler)(message)
        return None

    def stale(self, message: Any) -> bool:
        """A reply is stale when it answers a request the session has stopped waiting for."""
        cause = self.ctx.envelope.causation
        return isinstance(message, Event) and cause not in self.pending

    def reject(self, message: Any) -> None:
        expected = (self.state, type(message)) in self.TRANSITIONS
        why = "stale" if expected else f"in state {self.state}"
        self.rejected.append((type(message).__name__, why))
        if isinstance(message, ModelReplied):
            self.discarded += 1
        if isinstance(message, ToolFinished):
            self.cut_off += 1

    def start(self, message: RunTask) -> None:
        self.transcript.append(f"user: {message.text}")
        self.prompt()

    def prompt(self) -> None:
        if self.policy == "steer":
            self.flush()  # a safe point, before the model sees the transcript
        reply_to = self.ctx.self_ref
        self.pending = {self.model.tell(Prompt(tuple(self.transcript), reply_to))}
        self.state = "thinking"

    def on_reply(self, reply: ModelReplied) -> None:
        self.transcript.append(f"model: {reply.text}")
        if reply.calls and self.policy == "steer" and self.held:
            for tool, _ in reply.calls:  # a safe point, before the calls start
                self.transcript.append(f"{tool}: not run, the user sent new input")
                self.skipped += 1
            return self.prompt()
        if reply.calls:
            reply_to = self.ctx.self_ref
            self.pending = {self.tools[tool].tell(RunTool(tool, argument, reply_to))
                            for tool, argument in reply.calls}
            self.state = "acting"
        elif self.held:  # the end of the turn, where queued input starts the next one
            self.flush()
            self.prompt()
        else:
            self.state = "done"
            if self.watcher is not None:
                self.watcher.tell(TaskFinished("done", reply.text))

    def on_tool(self, result: ToolFinished) -> None:
        self.transcript.append(f"{result.tool}: {result.result}")
        if not self.pending:
            self.prompt()  # the batch has settled

    def steer(self, text: str) -> str:
        if self.state in ("idle", "done"):
            return f"no turn is running, the session is {self.state}"
        if self.policy == "interrupt":
            self.pending.clear()  # replies still on their way are now stale
            self.transcript.append(f"user: {text}")
            self.prompt()
            return "interrupted the turn"
        self.held.append(text)  # for the next safe point, or the next turn
        return "held"

    def flush(self) -> None:
        self.transcript += [f"user: {text}" for text in self.held]
        self.held.clear()
