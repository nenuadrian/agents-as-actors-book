"""The anthropic key is rotated at 2.05 s while three requests stream, by draining or by restarting."""
from __future__ import annotations

import asyncio

from kernel import ActorSystem, now
from messages import Complete, ModelRequest
from pool import ModelActor
from providers import ScriptedProvider
from router import ProviderRouter, Replace
from tree import Group
from vtime import run


async def ask(main, n: int, delay: float, results: list) -> None:
    await asyncio.sleep(delay)
    request = ModelRequest(f"TICKET-{42 + n}/1", "You are an engineering agent.",
                           ({"role": "user", "text": "Fix the bug in the ticket."},))
    try:
        reply = await main.ask(Complete(request), timeout=30.0)
        results.append(f"  {now():5.2f}  {request.id} answered by {reply.provider}")
    except Exception as error:
        results.append(f"  {now():5.2f}  {request.id} failed, {type(error).__name__}")


async def main(how: str) -> None:
    old = ScriptedProvider("anthropic key-1", key="key-1", revoked_at=6.0)
    new = ScriptedProvider("anthropic key-2", key="key-2")
    router = lambda: ProviderRouter({"anthropic": lambda: ModelActor(old),
                                     "openai": lambda: ModelActor(ScriptedProvider("openai"))})
    system = await ActorSystem().start()
    models = system.spawn(lambda: Group({"main": router}), "models")
    main_ref = (await models.ask("refs"))["main"]
    results: list[str] = []
    asks = [ask(main_ref, n, delay, results) for n, delay in enumerate([0, 0.5, 1.0, 3.0, 7.0])]
    work = asyncio.gather(*asks)
    await asyncio.sleep(2.05)  # between two chunks, so no chunk ties with the rotation
    if how == "restart":
        system.stop(main_ref._cell.children["anthropic"].ref)
    main_ref.tell(Replace("anthropic", lambda: ModelActor(new)))
    await work
    print(f"{how}:")
    print("\n".join(sorted(results)))
    wasted = sum(1 for at, rid in old.chunks if at <= 2.05) if how == "restart" else 0
    print(f"  chunks thrown away: {wasted}, calls on key-1: {len(old.calls)}, "
          f"on key-2: {len(new.calls)}")
    await system.shutdown()


for how in ("drain", "restart"):
    run(lambda: main(how))
