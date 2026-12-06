"""Fan-out to five search workers and three ways to fan in, measured on virtual time."""
from __future__ import annotations

import asyncio
import random
from typing import Any, Awaitable

from kernel import Actor, ActorRef, ActorSystem
from vtime import now, run

PACKAGES = ("api", "admin", "billing", "jobs", "cli")


class Searcher(Actor):
    """Takes a lognormal time to answer, and hangs now and then, as a model call can."""

    def __init__(self, rng: random.Random, hang: float):
        self.rng, self.hang = rng, hang

    async def receive(self, package: str) -> str:
        hangs = self.rng.random() < self.hang
        await asyncio.sleep(600.0 if hangs else self.rng.lognormvariate(1.6, 0.6))
        return f"callers in {package}"


async def fan_in(asks: list[Awaitable[Any]], need: int,
                 within: float) -> list[Any]:
    """Waits for `need` replies or `within` seconds, then cancels the rest."""
    deadline = now() + within
    pending = {asyncio.ensure_future(ask) for ask in asks}
    replies = []
    while pending and len(replies) < need:
        left = max(deadline - now(), 0)
        done, pending = await asyncio.wait(pending, timeout=left,
                                           return_when=asyncio.FIRST_COMPLETED)
        if not done:
            break  # the deadline passed
        replies += [t.result() for t in done if t.exception() is None]
    for task in pending:
        task.cancel()
    return replies


async def one(system: ActorSystem, seed: int, need: int, within: float, hang: float):
    rng = random.Random(seed)
    workers = [system.spawn(lambda: Searcher(rng, hang), f"s{seed}-{p}") for p in PACKAGES]
    start = now()
    replies = await fan_in([w.ask(p) for w, p in zip(workers, PACKAGES)], need, within)
    for worker in workers:
        system.stop(worker)  # a canceled ask leaves the worker running, so stop it too
    return now() - start, len(replies)


def percentile(values: list[float], q: float) -> float:
    ordered = sorted(values)
    return ordered[min(int(q * len(ordered)), len(ordered) - 1)]


async def main() -> None:
    policies = [("all five, 60 s deadline", 5, 60.0), ("first three of five", 3, 60.0),
                ("whatever is in at 10 s", 5, 10.0)]
    print(f"{'1,000 seeds, 5% of calls hang':<30}{'p50 s':>7}{'p95 s':>7}{'replies':>9}{'all five':>10}")
    for name, need, within in policies:
        system = await ActorSystem().start()
        runs = [await one(system, seed, need, within, hang=0.05) for seed in range(1000)]
        await system.shutdown()
        times = [t for t, _ in runs]
        mean_replies = sum(n for _, n in runs) / len(runs)
        complete = sum(n == 5 for _, n in runs) / len(runs)
        print(f"{name:<30}{percentile(times, 0.5):>7.1f}{percentile(times, 0.95):>7.1f}"
              f"{mean_replies:>9.2f}{complete:>10.3f}")


if __name__ == "__main__":
    run(main)
