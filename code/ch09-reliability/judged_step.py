"""The edit step of TICKET-42 under a supervisor that restarts the coder when the reviewer objects.

Runs on the Chapter 2 kernel, copied here as kernel.py. The coder and the reviewer are seeded stand-ins,
and a patch records whether it is right, so that the driver can score outcomes the supervisor cannot see.
"""
from __future__ import annotations

import asyncio
import random
import sys
from collections import Counter
from dataclasses import dataclass
from typing import Callable

from kernel import Actor, ActorRef, ActorSystem
import reliability as rel


@dataclass(frozen=True)
class Patch:
    text: str
    right: bool  # known to the driver, hidden from the supervisor


class Coder(Actor):
    """A stand-in for one model call that writes the patch, right with probability p."""

    def __init__(self, rng: random.Random, p: float):
        self.rng, self.p = rng, p

    async def receive(self, ticket: str) -> Patch:
        if self.rng.random() < self.p:
            return Patch("guard load_user against None before user.name", True)
        return Patch("guard load_user against None after user.name", False)


class Reviewer(Actor):
    """A stand-in judge that flags a wrong patch with probability delta."""

    def __init__(self, rng: random.Random, delta: float, phi: float = 0.0):
        self.rng, self.delta, self.phi = rng, delta, phi

    async def receive(self, patch: Patch) -> str:
        flag = self.rng.random() < (self.phi if patch.right else self.delta)
        return "Changes requested" if flag else "Approved"


class EditStep(Actor):
    """Supervises the edit step, restarting the coder up to k times."""

    def __init__(self, coder: Callable[[], Actor], reviewer: ActorRef, k: int):
        self.coder, self.reviewer, self.k = coder, reviewer, k

    async def receive(self, ticket: str) -> tuple[str, Patch | None]:
        for attempt in range(self.k + 1):
            coder = self.ctx.spawn(self.coder, f"coder-{attempt}")
            patch = await coder.ask(ticket, timeout=1.0)
            self.ctx.stop(coder)
            verdict = await self.reviewer.ask(patch, timeout=1.0)
            if verdict == "Approved":
                return "accepted", patch
        return "escalated", None


async def run(p: float, delta: float, k: int, tasks: int, seed: int) -> Counter:
    rng = random.Random(seed)
    system = await ActorSystem().start()
    reviewer = system.spawn(lambda: Reviewer(rng, delta), "reviewer")
    step = system.spawn(lambda: EditStep(lambda: Coder(rng, p), reviewer, k), "edit")
    outcomes: Counter = Counter()
    for number in range(42, 42 + tasks):
        verdict, patch = await step.ask(f"TICKET-{number}", timeout=5.0)
        if verdict == "escalated":
            outcomes["escalated"] += 1
        else:
            outcomes["success" if patch.right else "silent"] += 1
    await system.shutdown()
    return outcomes


async def main(tasks: int = 20_000) -> None:
    for delta in (1.0, 0.8):
        counts = await run(p=0.9, delta=delta, k=2, tasks=tasks, seed=9)
        closed = rel.outcomes(0.9, 2, delta)
        print(f"p 0.9, k 2, delta {delta}, {tasks:,} tasks")
        for name, value in zip(("success", "silent", "escalated"), closed):
            print(f"  {name:<10} {counts[name]:>6,}  measured {counts[name] / tasks:.4f}"
                  f"  closed form {value:.4f}")


if __name__ == "__main__":
    asyncio.run(main(*map(int, sys.argv[1:])))
