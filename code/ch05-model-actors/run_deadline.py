"""A rate limit asks for 20 s of patience inside a 10 s step, with and without the deadline."""
from __future__ import annotations

import asyncio

from kernel import ActorSystem
from pool import ModelActor
from providers import ScriptedProvider
from router import ProviderRouter
from session import Session, Steer
from tree import Group
from vtime import run


class DeadlineBlind(ModelActor):
    """A pool that budgets with the timeout it was configured with."""

    def _left(self, call) -> float:
        return float("inf")


async def main(pool) -> None:
    anthropic = ScriptedProvider("anthropic", [("rate_limited", 20.0)])
    openai = ScriptedProvider("openai")
    router = lambda: ProviderRouter({"anthropic": lambda: pool(anthropic),
                                     "openai": lambda: pool(openai)})
    system = await ActorSystem().start()
    models = system.spawn(lambda: Group({"main": router}), "models")
    main_ref = (await models.ask("refs"))["main"]
    session = system.spawn(lambda: Session(main_ref, step_timeout=10.0), "TICKET-42")
    session.tell(Steer("Fix the missing null check in auth.py"))
    await asyncio.sleep(40.0)
    print("deadline-blind pool:" if pool is DeadlineBlind else "pool that keeps the deadline:")
    for at, path, text in system.log:
        print(f"  {at:5.2f}  {path:<23} {text}")
    await system.shutdown()


for pool in (DeadlineBlind, ModelActor):
    run(lambda: main(pool))
