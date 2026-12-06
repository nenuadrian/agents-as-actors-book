"""Six calls of 0.2 seconds to a pool of three workers, and a seventh whose caller gives up."""
from __future__ import annotations

import asyncio
import time

from kernel import ActorSystem
from pool import Pool
from tools import Invoke, Tool


async def main() -> None:
    async def slow(arguments: dict) -> str:
        await asyncio.sleep(0.2)
        return f"ran {arguments['n']}"

    system = await ActorSystem().start()
    pool = system.spawn(lambda: Pool(Tool("run_tests", slow), 3), "run_tests")
    start = time.monotonic()
    outcomes = await asyncio.gather(*(pool.ask(Invoke(f"c{n}", {"n": n}), timeout=5) for n in range(6)))
    print([outcome.content for outcome in outcomes], f"in {time.monotonic() - start:.1f}s")
    try:
        await pool.ask(Invoke("c6", {"n": 6}), timeout=0.05)
    except asyncio.TimeoutError:
        print("c6 timed out")
    outcome = await pool.ask(Invoke("c7", {"n": 7}), timeout=5)
    print(outcome.content, f"at {time.monotonic() - start:.1f}s")
    await system.shutdown()


asyncio.run(main())
