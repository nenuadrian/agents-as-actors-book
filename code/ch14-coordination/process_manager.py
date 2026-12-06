"""A process manager that takes the TICKET-42 patch from review to the comment on the ticket."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

from kernel import Actor, ActorRef, ActorSystem
from vtime import now, run

TRANSITIONS = {
    ("new", "Submitted"): "review",
    ("review", "Approved"): "approve",
    ("review", "ChangesRequested"): "revise",
    ("revise", "Revised"): "review",
    ("approve", "Granted"): "deploy",
    ("approve", "Denied"): "stopped",
    ("deploy", "Deployed"): "comment",
    ("comment", "Commented"): "done",
}
COMMANDS = {"review": "reviewer", "revise": "coder", "approve": "approvals", "deploy": "staging",
            "comment": "tracker"}
LIMITS = {"review": 900.0, "revise": 1800.0, "approve": 3600.0, "deploy": 300.0, "comment": 60.0}


@dataclass(frozen=True)
class Command:
    process: str
    stage: str
    reply_to: ActorRef


@dataclass(frozen=True)
class Event:
    process: str
    kind: str
    note: str = ""


@dataclass(frozen=True)
class Timeout:
    stage: str
    entry: int


class ReleaseProcess(Actor):
    """Owns the state of one collaboration and tells participants when it is their turn."""

    def __init__(self, process: str, participants: dict[str, ActorRef], journal: list,
                 max_reviews: int = 3):
        self.process, self.participants, self.journal = process, participants, journal
        self.max_reviews, self.stage, self.entry, self.reviews = max_reviews, "new", 0, 0
        self.began = now()

    async def receive(self, message: Any) -> None:
        if isinstance(message, Timeout) and message.entry == self.entry:
            limit = LIMITS[message.stage]
            return self.enter("escalated", f"no answer within {limit:.0f}s")
        if not isinstance(message, Event) or message.process != self.process:
            return
        target = TRANSITIONS.get((self.stage, message.kind))
        if target is None:
            return self.record(self.stage, f"{message.kind} ignored")
        note = f" ({message.note})" if message.note else ""
        self.enter(target, message.kind + note)

    def enter(self, stage: str, why: str) -> None:
        if stage == "review":
            self.reviews += 1
            stage = "escalated" if self.reviews > self.max_reviews else stage
        self.record(stage, why)
        self.stage, self.entry = stage, self.entry + 1
        if stage in COMMANDS:
            command = Command(self.process, stage, self.ctx.self_ref)
            self.participants[COMMANDS[stage]].tell(command)
            timeout = Timeout(stage, self.entry)
            loop = asyncio.get_running_loop()
            loop.call_later(LIMITS[stage], self.ctx.self_ref.tell, timeout)

    def record(self, stage: str, why: str) -> None:
        at = now() - self.began
        self.journal.append((at, self.stage, stage, why))  # in Chapter 10, a journal on disk
        print(f"{at:7.1f}s  {self.stage:>7} -> {stage:<9} {why}")


class Participant(Actor):
    """A stand-in for an agent, a person or a tool, answering from a script after a delay."""

    def __init__(self, script: list[tuple[float, str, str]]):
        self.script = list(script)

    async def receive(self, command: Command) -> None:
        if not self.script:
            return  # silent from here on
        delay, kind, note = self.script.pop(0)
        await asyncio.sleep(delay)
        command.reply_to.tell(Event(command.process, kind, note))


async def release(approver: list[tuple[float, str, str]]) -> None:
    system = await ActorSystem().start()
    scripts = {"reviewer": [(180.0, "ChangesRequested", "add a test for a missing user"),
                            (150.0, "Approved", "")],
               "coder": [(240.0, "Revised", "")], "approvals": approver,
               "staging": [(45.0, "Deployed", "")], "tracker": [(2.0, "Commented", "")]}
    participants = {name: system.spawn(lambda s=s: Participant(s), name) for name, s in scripts.items()}
    journal: list = []
    process = system.spawn(lambda: ReleaseProcess("TICKET-42/release", participants, journal), "release")
    process.tell(Event("TICKET-42/release", "Submitted"))
    while not journal or journal[-1][2] not in ("done", "stopped", "escalated"):
        await asyncio.sleep(1.0)
    await system.shutdown()


async def main() -> None:
    await release([(1500.0, "Granted", "by the on-call engineer")])
    print()
    await release([])  # nobody answers the approval request


if __name__ == "__main__":
    run(main)
