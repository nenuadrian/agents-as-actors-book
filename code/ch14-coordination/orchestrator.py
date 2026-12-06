"""Orchestrator and workers as supervised decomposition, for the callers of load_user in TICKET-42."""
from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass
from typing import Any

from kernel import Actor, ActorRef, ActorSystem
from supervisor import DynamicSupervisor, Refused, StartChild
from vtime import now, run

CALLERS = {"api": ["login_view", "refresh_token"], "admin": ["impersonate"], "billing": [],
           "jobs": ["purge_inactive"], "cli": ["whoami"]}


@dataclass(frozen=True)
class Investigate:
    package: str
    attempt: int
    reply_to: ActorRef


@dataclass(frozen=True)
class Found:
    package: str
    attempt: int
    callers: tuple[str, ...]


@dataclass(frozen=True)
class Overdue:
    package: str
    attempt: int


def log(text: str) -> None:
    print(f"{now():5.1f}s  {text}")


class Worker(Actor):
    """A sub-agent that searches one package for callers of load_user. The first jobs worker crashes."""

    def __init__(self, rng: random.Random):
        self.rng = rng

    async def receive(self, message: Investigate) -> None:
        await asyncio.sleep(self.rng.lognormvariate(1.6, 0.4))
        if message.package == "jobs" and message.attempt == 1:
            raise RuntimeError("the sandbox ran out of memory")
        message.reply_to.tell(Found(message.package, message.attempt, tuple(CALLERS[message.package])))


class Orchestrator(Actor):
    """The session as lead agent, which starts workers and gathers results."""

    def __init__(self, supervisor: ActorRef, rng: random.Random,
                 done: asyncio.Future):
        self.supervisor, self.rng, self.done = supervisor, rng, done
        self.within = 20.0  # seconds before a worker counts as overdue
        self.queue, self.attempts, self.running, self.found = [], {}, {}, {}

    async def receive(self, message: Any) -> None:
        if isinstance(message, list):
            self.queue = [(package, 1) for package in message]
        elif (isinstance(message, (Found, Overdue))
              and message.package not in self.found
              and self.attempts.get(message.package) == message.attempt):
            package, attempt = message.package, message.attempt
            self.ctx.stop(self.running.pop(package))
            if isinstance(message, Found):
                self.found[package] = message.callers
                callers = ", ".join(message.callers) or "none"
                log(f"{package}, callers {callers}")
            else:
                log(f"{package} overdue, attempt {attempt} abandoned")
                self.queue.insert(0, (package, attempt + 1))
        await self.fill()

    async def fill(self) -> None:
        while self.queue:
            package, attempt = self.queue[0]
            name = f"worker-{package}-{attempt}"
            start = StartChild(lambda: Worker(self.rng), name)
            worker = await self.supervisor.ask(start, timeout=5.0)
            if isinstance(worker, Refused):
                log(f"{name} refused, {worker.reason}")
                break
            self.queue.pop(0)
            self.attempts[package], self.running[package] = attempt, worker
            worker.tell(Investigate(package, attempt, self.ctx.self_ref))
            overdue = Overdue(package, attempt)
            loop = asyncio.get_running_loop()
            loop.call_later(self.within, self.ctx.self_ref.tell, overdue)
            log(f"{name} started")
        if not self.running and not self.done.done():
            missing = [package for package, _ in self.queue]
            self.done.set_result((self.found, missing))


async def main() -> None:
    system = await ActorSystem().start()
    supervisor = system.spawn(lambda: DynamicSupervisor(max_running=3, max_started=6), "workers")
    done = asyncio.get_running_loop().create_future()
    lead = system.spawn(lambda: Orchestrator(supervisor, random.Random(7), done), "TICKET-42")
    lead.tell(list(CALLERS))
    found, missing = await done
    callers = sorted(c for cs in found.values() for c in cs)
    log(f"{len(found)} packages searched, {len(missing)} missing, callers {', '.join(callers)}")
    await system.shutdown()


if __name__ == "__main__":
    run(main)
