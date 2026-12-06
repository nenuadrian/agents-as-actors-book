"""A steer arrives while the model streams a long rewrite, with the two model actors."""
from __future__ import annotations

import asyncio

from blocking import BlockingModel
from kernel import ActorSystem
from pool import ModelActor
from providers import PATCH, ScriptedProvider
from session import Session, Steer
from tree import Group
from vtime import run

REWRITE = " ".join(["I will rewrite auth.py around a UserRepository class"] * 5)


def reply(request) -> str:
    return PATCH if len(request.transcript) > 1 else REWRITE


async def main(kind: str) -> None:
    provider = ScriptedProvider("anthropic", reply=reply)
    factory = {"blocking": lambda: BlockingModel(provider),
               "piped": lambda: ModelActor(provider)}[kind]
    system = await ActorSystem().start()
    models = system.spawn(lambda: Group({"main": factory}), "models")
    model = (await models.ask("refs"))["main"]
    session = system.spawn(lambda: Session(model), "TICKET-42")
    session.tell(Steer("Fix the missing null check in auth.py"))
    await asyncio.sleep(1.0)
    session.tell(Steer("Keep the change small"))
    await asyncio.sleep(20.0)
    late = sum(1 for at, rid in provider.chunks if rid == "TICKET-42/1" and at > 1.0)
    print(f"{kind}: {len(provider.chunks)} chunks generated, {late} of them after the steer")
    for at, path, text in system.log:
        print(f"  {at:5.2f}  {path:<13} {text}")
    await system.shutdown()


for kind in ("blocking", "piped"):
    run(lambda: main(kind))
