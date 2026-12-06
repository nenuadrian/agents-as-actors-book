"""The session and the reviewer ask /models/small for the same summaries."""
from __future__ import annotations

import asyncio

from coalesce import Coalescer
from kernel import ActorSystem, now
from messages import Complete, ModelRequest
from pool import ModelActor
from providers import ScriptedProvider
from tree import Group
from vtime import run

SUMMARY = " ".join(["load_user reads a record and wraps it in User"] * 2)


def summary_of(path: str, who: str) -> ModelRequest:
    text = f"Summarize {path} at commit 4f2a9c1 in two sentences."
    return ModelRequest(f"{who}/summary", "You summarize source files.",
                        ({"role": "user", "text": text},), max_tokens=200)


async def ask(small, who: str, path: str, timeout: float, delay: float = 0.0,
              leave_after: float | None = None) -> None:
    await asyncio.sleep(delay)
    work = small.ask(Complete(summary_of(path, who)), timeout=timeout)
    if leave_after is not None:
        work = asyncio.wait_for(work, leave_after)  # the caller moves on before its deadline
    try:
        await work
        print(f"  {now():5.2f}  {who} has the summary of {path}")
    except TimeoutError:
        print(f"  {now():5.2f}  {who} gave up on {path}")


async def main() -> None:
    provider = ScriptedProvider("small", first_token=0.5, per_chunk=0.05,
                                reply=lambda request: SUMMARY)
    system = await ActorSystem().start()
    models = system.spawn(lambda: Group({"small-pool": lambda: ModelActor(provider)}), "models")
    pool = (await models.ask("refs"))["small-pool"]
    small = system._spawn(models._cell, lambda: Coalescer(pool, ttl=60.0), "small")
    print("two callers, one question")
    await asyncio.gather(ask(small, "TICKET-42", "auth.py", 10.0),
                         ask(small, "TICKET-42/reviewer", "auth.py", 5.0, delay=0.2))
    print("a third caller, later")
    await ask(small, "TICKET-43", "auth.py", 10.0, delay=3.0)
    print("the reviewer gives up early")
    await asyncio.gather(ask(small, "TICKET-42", "db.py", 10.0),
                         ask(small, "TICKET-42/reviewer", "db.py", 1.0, delay=0.2))
    print("both give up")
    await asyncio.gather(ask(small, "TICKET-42", "tests/test_auth.py", 10.0, leave_after=0.8),
                         ask(small, "TICKET-42/reviewer", "tests/test_auth.py", 0.4, delay=0.2))
    await asyncio.sleep(5.0)
    for at, path, text in system.log:
        print(f"  {at:5.2f}  {path:<13} {text}")
    print(f"the provider received {len(provider.calls)} calls for 7 asks")
    await system.shutdown()


run(main)
