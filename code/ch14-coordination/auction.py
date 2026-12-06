"""A contract-net auction among three worker agents, compared with round-robin assignment."""
from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass
from typing import Any

from kernel import Actor, ActorRef, ActorSystem
from vtime import now, run

SPEEDS = {"main-1": 1.0, "main-2": 1.5, "small": 2.5}  # seconds of work per unit of task size


@dataclass(frozen=True)
class Task:
    id: int
    size: float


@dataclass(frozen=True)
class CallForBids:
    task: int
    size: float
    reply_to: ActorRef


@dataclass(frozen=True)
class Bid:
    task: int
    finish_in: float  # seconds until the contractor expects to have finished the task
    contractor: ActorRef


@dataclass(frozen=True)
class Award:
    task: int
    size: float
    reply_to: ActorRef


@dataclass(frozen=True)
class Reject:
    task: int


@dataclass(frozen=True)
class Expired:
    task: int


@dataclass(frozen=True)
class Result:
    task: int


class Hands(Actor):
    """Does the awarded work one task at a time, so the mailbox is the contractor's queue."""

    def __init__(self, speed: float, rng: random.Random):
        self.speed, self.rng = speed, rng

    async def receive(self, award: Award) -> None:
        await asyncio.sleep(award.size * self.speed * self.rng.lognormvariate(0.0, 0.3))
        award.reply_to.tell(Result(award.task))


class Contractor(Actor):
    """Bids from the backlog it knows about and hands awarded work to a child."""

    def __init__(self, speed: float, rng: random.Random):
        self.speed, self.rng, self.free_at = speed, rng, 0.0

    async def started(self) -> None:
        self.hands = self.ctx.spawn(lambda: Hands(self.speed, self.rng), "hands")

    async def receive(self, message: Any) -> None:
        if isinstance(message, CallForBids):
            finish_in = max(self.free_at - now(), 0.0) + message.size * self.speed
            message.reply_to.tell(Bid(message.task, finish_in, self.ctx.self_ref))
        elif isinstance(message, Award):
            self.free_at = max(self.free_at, now()) + message.size * self.speed
            self.hands.tell(message)


class Manager(Actor):
    """Announces a task, collects bids until they expire and awards the earliest finish."""

    def __init__(self, contractors: list[ActorRef], expires: float = 1.0):
        self.contractors, self.expires = contractors, expires
        self.bids, self.sizes, self.arrived, self.latency, self.messages = {}, {}, {}, {}, 0

    async def receive(self, message: Any) -> None:
        if isinstance(message, Task):
            self.arrived[message.id] = now()
            self.sizes[message.id] = message.size
            self.bids[message.id] = []
            call = CallForBids(message.id, message.size, self.ctx.self_ref)
            for contractor in self.contractors:
                contractor.tell(call)
            self.messages += len(self.contractors)
            expired = Expired(message.id)
            loop = asyncio.get_running_loop()
            loop.call_later(self.expires, self.ctx.self_ref.tell, expired)
        elif isinstance(message, Bid) and message.task in self.bids:
            self.bids[message.task].append(message)
            self.messages += 1
        elif isinstance(message, Expired):
            bids = self.bids.pop(message.task)
            best = min(bids, key=lambda bid: bid.finish_in)
            size = self.sizes[message.task]
            best.contractor.tell(Award(message.task, size, self.ctx.self_ref))
            for bid in bids:
                if bid is not best:
                    bid.contractor.tell(Reject(message.task))
            self.messages += len(bids)
        elif isinstance(message, Result):
            self.latency[message.task] = now() - self.arrived[message.task]
            self.messages += 1


class RoundRobin(Manager):
    """Assigns tasks in turn, without asking the contractors."""

    async def receive(self, message: Any) -> None:
        if isinstance(message, Task):
            self.arrived[message.id] = now()
            contractor = self.contractors[message.id % len(self.contractors)]
            contractor.tell(Award(message.id, message.size, self.ctx.self_ref))
            self.messages += 1
        else:
            await super().receive(message)


async def one(seed: int, kind: type[Manager], tasks: int = 300) -> tuple[list[float], float]:
    work, noise = random.Random(seed), random.Random(1000 + seed)  # identical tasks for both managers
    system = await ActorSystem().start()
    contractors = [system.spawn(lambda s=s: Contractor(s, noise), name) for name, s in SPEEDS.items()]
    manager = system.spawn(lambda: kind(contractors), "manager")
    for task in range(tasks):
        await asyncio.sleep(work.expovariate(1 / 3.0))
        manager.tell(Task(task, work.expovariate(1 / 3.0)))
    actor = system.root.children["manager"].actor
    while len(actor.latency) < tasks:
        await asyncio.sleep(1.0)
    await system.shutdown()
    return list(actor.latency.values()), actor.messages / tasks


async def main() -> None:
    print(f"{'20 seeds of 300 tasks':<24}{'mean s':>8}{'p95 s':>8}{'messages per task':>19}")
    for name, kind in (("round-robin", RoundRobin), ("contract net", Manager)):
        latencies, messages = [], []
        for seed in range(20):
            values, per_task = await one(seed, kind)
            latencies += values
            messages.append(per_task)
        latencies.sort()
        print(f"{name:<24}{sum(latencies) / len(latencies):>8.1f}"
              f"{latencies[int(0.95 * len(latencies))]:>8.1f}{sum(messages) / len(messages):>19.1f}")


if __name__ == "__main__":
    run(main)
