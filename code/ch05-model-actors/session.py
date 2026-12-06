"""A cut-down session for TICKET-42, enough to follow one model request.

The session asks the model with a deadline per step, shows the streamed text as it arrives and
interrupts the generation in flight when the user steers, which cancels the call down the tree.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from kernel import Actor, ActorRef, PipeResult
from messages import Complete, ModelRequest, Token

SYSTEM = "You are an engineering agent working on one ticket."


@dataclass(frozen=True)
class Steer:
    text: str


class Session(Actor):
    """Streams the reply of each step and interrupts it when the user steers."""

    def __init__(self, model: ActorRef, step_timeout: float = 30.0):
        self.model, self.step_timeout = model, step_timeout
        self.transcript: tuple[dict, ...] = ()
        self.step, self.task = 0, None
        self.shown: list[str] = []
        self.source: str | None = None
        self.dropped = 0
        self.outcomes: list[tuple[int, Any]] = []

    async def receive(self, message: Any) -> Any:
        if isinstance(message, Steer):
            if self.task is not None:
                self.task.cancel()  # interrupt the generation in flight
            self.transcript += ({"role": "user", "text": message.text},)
            self._ask()
        elif isinstance(message, Token):
            self._show(message)
        elif isinstance(message, PipeResult) and message.tag == self.step:
            self.task = None
            self.outcomes.append((self.step, message.error or message.value))
            self.ctx.publish(f"step {self.step}: {describe(message)}")
        elif message == "outcomes":
            return list(self.outcomes)

    def _ask(self) -> None:
        self.step += 1
        request = ModelRequest(f"TICKET-42/{self.step}", SYSTEM, self.transcript,
                               stream_to=self.ctx.self_ref)
        self.shown, self.source = [], None
        work = self.model.ask(Complete(request), timeout=self.step_timeout)
        self.task = self.ctx.pipe(work, self.step)

    def _show(self, token: Token) -> None:
        if token.request_id != f"TICKET-42/{self.step}":
            return  # text from a step the user has moved past
        if token.source != self.source:
            self.dropped += len(self.shown)  # a new attempt starts the text again
            self.shown, self.source = [], token.source
        self.shown.append(token.text)


def describe(result: PipeResult) -> str:
    if result.error is not None:
        return f"failed, {type(result.error).__name__}: {result.error}"
    return f"reply from {result.value.provider}, {len(result.value.text)} characters"
