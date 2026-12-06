"""The inbox of a person who approves tool calls, scripted to answer after a delay or not at all."""
from __future__ import annotations

import asyncio
import time
from typing import Any

from approvals import ApprovalRequest, Decide, Withdrawn
from kernel import Actor, ActorRef


class Person(Actor):
    def __init__(self, name: str, answer_after: float | None, log: list[str], clock: float):
        self.name, self.answer_after, self.log, self.clock = name, answer_after, log, clock
        self.approvals: ActorRef | None = None

    def note(self, text: str) -> None:
        self.log.append(f"{time.monotonic() - self.clock:4.1f}s  {self.name:<16} {text}")

    async def receive(self, message: Any) -> Any:
        if isinstance(message, ApprovalRequest):
            self.note(f"asked to approve {message.tool} for {message.task}")
            if self.answer_after is not None:
                self.ctx.pipe(self.answer(message), "answer")
        elif isinstance(message, Withdrawn):
            self.note(f"told that {message.task} withdrew {message.call_id}")

    async def answer(self, request: ApprovalRequest) -> None:
        await asyncio.sleep(self.answer_after)
        self.approvals.tell(Decide(request.task, request.call_id, True, self.name))


def spawn_people(system, answers: dict[str, float | None], log: list[str], clock: float):
    """Inboxes for the people, and the approvals actor that routes to them."""
    from approvals import Approvals

    people = {name: Person(name, after, log, clock) for name, after in answers.items()}
    inboxes = {name: system.spawn(lambda person=person: person, f"inbox-{name}")
               for name, person in people.items()}
    approvals = system.spawn(lambda: Approvals(inboxes), "approvals")
    for person in people.values():
        person.approvals = approvals
    return approvals
