"""One request from the TICKET-42 session, followed through the model actors."""
from __future__ import annotations

import asyncio

from kernel import ActorSystem
from pool import ModelActor
from providers import ScriptedProvider
from router import ProviderRouter
from session import Session, Steer
from tree import Group
from vtime import run


async def main() -> None:
    anthropic = ScriptedProvider("anthropic", [("rate_limited", 1.0), ("drop", 6), "overloaded"])
    openai = ScriptedProvider("openai")
    router = lambda: ProviderRouter({"anthropic": lambda: ModelActor(anthropic, seed=0),
                                     "openai": lambda: ModelActor(openai, seed=0)})
    system = await ActorSystem().start()
    models = system.spawn(lambda: Group({"main": router}), "models")
    main_ref = (await models.ask("refs"))["main"]
    session = system.spawn(lambda: Session(main_ref, step_timeout=30.0), "TICKET-42")
    session.tell(Steer("Fix the missing null check in auth.py"))
    await asyncio.sleep(40.0)
    for at, path, text in system.log:
        print(f"{at:5.2f}  {path:<23} {text}")
    state = session._cell.actor
    print(f"requests: anthropic {len(anthropic.calls)}, openai {len(openai.calls)}; "
          f"chunks shown {len(state.shown)}, dropped {state.dropped}")
    await system.shutdown()


run(main)
