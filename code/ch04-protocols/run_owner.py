"""The coder and the reviewer of TICKET-42 spend one token budget, under three designs."""
from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass

import vclock
from kernel import Actor, ActorSystem
from messages import Command, Query, RunTask

LIMIT = 40_000


@dataclass(frozen=True)
class Remaining(Query):
    pass


@dataclass(frozen=True)
class Spend(Command):
    tokens: int


@dataclass(frozen=True)
class Reserve(Command):
    tokens: int


class Budget(Actor):
    """The one owner of the token budget of TICKET-42."""

    def __init__(self, limit: int):
        self.limit, self.spent = limit, 0

    async def receive(self, message):
        if isinstance(message, Remaining):
            return self.limit - self.spent
        if isinstance(message, Spend):
            self.spent += message.tokens
        if isinstance(message, Reserve):  # the check and the update in one handler
            if self.limit - self.spent < message.tokens:
                return False
            self.spent += message.tokens
            return True
        return None


class Agent(Actor):
    """The coder or the reviewer, which makes model calls until the budget runs out."""

    def __init__(self, seed: int, design: str, shared: dict, budget):
        self.rng, self.design = random.Random(seed), design
        self.shared, self.budget = shared, budget

    async def receive(self, message: RunTask) -> None:
        while True:
            tokens, latency = self.rng.randint(3000, 9000), self.rng.uniform(1, 6)
            if self.design == "shared record":
                if self.shared["limit"] - self.shared["spent"] < tokens:
                    return
                await asyncio.sleep(latency)  # the model call
                self.shared["spent"] += tokens
            elif self.design == "owner, ask then spend":
                if await self.budget.ask(Remaining(), timeout=5) < tokens:
                    return
                await asyncio.sleep(latency)
                self.budget.tell(Spend(tokens))
            else:
                if not await self.budget.ask(Reserve(tokens), timeout=5):
                    return
                await asyncio.sleep(latency)


async def run_once(seed: int, design: str) -> int:
    system = await ActorSystem().start()
    shared = {"limit": LIMIT, "spent": 0}
    budget = system.spawn(lambda: Budget(LIMIT), "budget")
    agents = [system.spawn(lambda s=s: Agent(s, design, shared, budget), name)
              for s, name in ((2 * seed, "coder"), (2 * seed + 1, "reviewer"))]
    await asyncio.gather(*(agent.ask(RunTask("spend"), timeout=600) for agent in agents))
    spent = shared["spent"] if design == "shared record" else LIMIT - await budget.ask(Remaining())
    await system.shutdown()
    return spent


if __name__ == "__main__":
    print(f"1000 seeds, a budget of {LIMIT} tokens shared by the coder and the reviewer")
    for design in ("shared record", "owner, ask then spend", "owner, reserve"):
        spent = [vclock.run(lambda: run_once(seed, design)) for seed in range(1000)]
        over = [s - LIMIT for s in spent if s > LIMIT]
        print(f"  {design:<22} over budget in {len(over):>3} runs, by up to {max(over, default=0):>5} tokens")
