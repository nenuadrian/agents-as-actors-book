"""Anthropic is overloaded for the whole run. How many requests reach it, with SDK retries on and off."""
from __future__ import annotations

import asyncio

from kernel import ActorSystem
from pool import ModelActor
from providers import ScriptedProvider, WithSDKRetries
from router import ProviderRouter
from session import Session, Steer
from tree import Group
from vtime import run


async def main(sdk_retries: int) -> None:
    anthropic = ScriptedProvider("anthropic", ["overloaded"] * 50)
    openai = ScriptedProvider("openai")
    router = lambda: ProviderRouter({
        "anthropic": lambda: ModelActor(WithSDKRetries(anthropic, sdk_retries)),
        "openai": lambda: ModelActor(WithSDKRetries(openai, sdk_retries))})
    system = await ActorSystem().start()
    models = system.spawn(lambda: Group({"main": router}), "models")
    main_ref = (await models.ask("refs"))["main"]
    session = system.spawn(lambda: Session(main_ref, step_timeout=60.0), "TICKET-42")
    session.tell(Steer("Fix the missing null check in auth.py"))
    await asyncio.sleep(90.0)
    attempts = sum(1 for _, path, text in system.log if text.startswith("attempt"))
    done = next(at for at, path, text in system.log if path == "/TICKET-42")
    print(f"SDK retries {sdk_retries}: anthropic received {len(anthropic.calls)} requests, "
          f"the pool saw {attempts} failed attempts, the reply came at {done:.2f} s")
    await system.shutdown()


for sdk_retries in (2, 0):
    run(lambda: main(sdk_retries))
