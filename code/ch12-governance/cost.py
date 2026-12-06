"""What the scheduler costs in real time on the machine at hand, against the Chapter 2 kernel.

    python cost.py
"""
from __future__ import annotations

import asyncio
import importlib.util
import platform
import sys
import time
from pathlib import Path
from typing import Any

import kernel as ch12

spec = importlib.util.spec_from_file_location("ch02", Path(__file__).parent.parent / "ch02-actor-model" / "kernel.py")
ch02 = sys.modules["ch02"] = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ch02)


def counter(base: type, total: int, done: asyncio.Event) -> type:
    class Counter(base):
        count = 0

        async def receive(self, message: Any) -> None:
            Counter.count += 1
            if Counter.count == total:
                done.set()
    return Counter


async def flood(module: Any, actors: int, per_actor: int, **options: Any) -> float:
    """Microseconds per message when all actors receive per_actor messages, sent in one burst."""
    system = await module.ActorSystem(**options).start()
    done = asyncio.Event()
    cls = counter(module.Actor, actors * per_actor, done)
    refs = [system.spawn(cls, f"a{i}") for i in range(actors)]
    await asyncio.sleep(0.01)
    start = time.process_time()  # CPU time, which other programs on the machine disturb less
    for _ in range(per_actor):
        for ref in refs:
            ref.tell("tick")
    await done.wait()
    elapsed = time.process_time() - start
    await system.shutdown()
    return elapsed / (actors * per_actor) * 1e6


async def overtaking(urgent: bool) -> int:
    """Messages handled before the one to TICKET-42, with 1,000 actors holding 20 messages apiece."""
    system = await ch12.ActorSystem(workers=4, throughput=5).start()
    seen: list[str] = []

    class Busy(ch12.Actor):
        async def receive(self, message: Any) -> None:
            seen.append(message)

    refs = [system.spawn(Busy, f"busy-{i}") for i in range(1000)]
    session = system.spawn(Busy, "TICKET-42")
    await asyncio.sleep(0.01)
    for ref in refs:
        for n in range(20):
            ref.tell("work")
    session.tell("steer", urgent=urgent)
    while "steer" not in seen:
        await asyncio.sleep(0.001)
    await system.shutdown()
    return seen.index("steer")


async def main() -> None:
    print(f"Python {platform.python_version()} on {platform.machine()}, CPU time, best of 5 runs")
    best = lambda runs: min(runs)
    print(f"{'kernel':<36}{'1 actor':>10}{'1,000 actors':>14}  (microseconds a message)")
    one = best([await flood(ch02, 1, 100_000) for _ in range(5)])
    many = best([await flood(ch02, 1000, 100) for _ in range(5)])
    print(f"{'Chapter 2, a task per actor':<36}{one:>10.2f}{many:>14.2f}")
    for throughput in (1, 5, 50):
        one = best([await flood(ch12, 1, 100_000, workers=4, throughput=throughput) for _ in range(5)])
        many = best([await flood(ch12, 1000, 100, workers=4, throughput=throughput) for _ in range(5)])
        print(f"{f'Chapter 12, 4 workers, throughput {throughput}':<36}{one:>10.2f}{many:>14.2f}")
    print(f"handled before the steer: {await overtaking(False):,} as a plain message, "
          f"{await overtaking(True):,} as an urgent one")


if __name__ == "__main__":
    asyncio.run(main())
