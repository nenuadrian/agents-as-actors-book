"""Two sessions add notes to one shared memory under three protocols, over seeds 0 to 99."""
from __future__ import annotations

import asyncio
import random

from kernel import ActorSystem
from memory import Append, MemoryActor, Read, Remember, Stored

DOC = "facts/auth.py"


async def think(rng: random.Random) -> None:
    for _ in range(rng.randint(0, 3)):      # a model call, as a few turns of the event loop
        await asyncio.sleep(0)


async def overwrite(memory, task, line, rng) -> int:
    entry = await memory.ask(Read(DOC), timeout=1)
    await think(rng)
    write = Remember(DOC, f"{entry.text} {line}", "auth.py", task)
    await memory.ask(write, timeout=1)
    return 0


async def compare_and_set(memory, task, line, rng) -> int:
    retries = 0
    while True:
        entry = await memory.ask(Read(DOC), timeout=1)
        await think(rng)
        write = Remember(DOC, f"{entry.text} {line}", "auth.py", task,
                         expected=entry.version)
        if isinstance(await memory.ask(write, timeout=1), Stored):
            return retries
        retries += 1


async def operation(memory, task, line, rng) -> int:
    await think(rng)
    await memory.ask(Append(DOC, line, task), timeout=1)
    return 0


async def trial(protocol, seed: int) -> tuple[int, int]:
    system = await ActorSystem().start()
    memory = system.spawn(lambda: MemoryActor("semantic", shared=True), "semantic")
    await memory.ask(Remember(DOC, "auth.py notes.", "auth.py", "a person"), timeout=1)

    async def session(task: str) -> int:
        rng = random.Random(f"{seed}-{task}")
        return sum([await protocol(memory, task, f"[{task} note {i}]", rng) for i in range(5)])

    retries = sum(await asyncio.gather(session("TICKET-42"), session("TICKET-43")))
    kept = (await memory.ask(Read(DOC), timeout=1)).text.count("[TICKET-")
    await system.shutdown()
    return 10 - kept, retries


async def main() -> None:
    for protocol in (overwrite, compare_and_set, operation):
        results = [await trial(protocol, seed) for seed in range(100)]
        lost, retries = sum(r[0] for r in results), sum(r[1] for r in results)
        hit = sum(1 for r in results if r[0])
        print(f"{protocol.__name__:<16} lost {lost:>3} of 1000 notes, in {hit:>3} of 100 runs, {retries:>4} retries")


asyncio.run(main())
