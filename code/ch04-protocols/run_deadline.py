"""A slow model, a 90-second budget and two ways of setting the timeouts of the asks that follow."""
from __future__ import annotations

import asyncio

import vclock
from kernel import Actor, ActorSystem, now
from messages import Command, RunTask
from ticket import GetChildren, Group

LATENCY = {"main": 55.0, "run_tests": 25.0, "deploy_to_staging": 20.0}


class Work(Command):
    """A request to a stand-in that takes as long as LATENCY says."""


class Worker(Actor):
    def __init__(self, name: str, staging: list):
        self.name, self.staging = name, staging

    async def receive(self, message: Work) -> str:
        needs, left = LATENCY[self.name], self.ctx.remaining()
        if left is not None and left < needs:
            return f"refused, needs {needs:.0f}s, {left:.0f}s left"
        await asyncio.sleep(needs)
        if self.name == "deploy_to_staging":
            self.staging.append(now())
        return "ok"


class Fixer(Actor):
    """A cut-down session that asks for the steps in turn, allowing up to 120 seconds a step."""

    def __init__(self, steps: dict, pass_on: bool):
        self.steps, self.pass_on = steps, pass_on

    async def receive(self, message: RunTask) -> str:
        for name in ("main", "run_tests", "deploy_to_staging"):
            timeout = min(120.0, self.ctx.remaining()) if self.pass_on else 120.0
            answer = await self.steps[name].ask(Work(), timeout=timeout)
            if answer != "ok":
                return f"{name} {answer}"
        return "deployed"


async def scenario(pass_on: bool) -> None:
    system = await ActorSystem().start()
    staging: list[float] = []
    make = lambda name: (lambda: Worker(name, staging))
    models = system.spawn(lambda: Group({"main": make("main")}), "models")
    tools = system.spawn(lambda: Group({n: make(n) for n in ("run_tests", "deploy_to_staging")}), "tools")
    steps = {**await models.ask(GetChildren()), **await tools.ask(GetChildren())}
    fixer = system.spawn(lambda: Fixer(steps, pass_on), "TICKET-42")
    try:
        answer = await fixer.ask(RunTask("fix auth.py"), timeout=90, correlation="TICKET-42")
        outcome = (now(), f"the gateway hears: {answer}")
    except TimeoutError as error:
        outcome = (now(), f"the gateway gives up: {error}")
    await asyncio.sleep(120)
    lines = [(at, f"{type(env.message).__name__:<7} to {path:<25} budget {env.deadline - at:5.1f}s")
             for at, path, env in system.log if env.correlation == "TICKET-42"]
    lines += [outcome] + [(at, "staging deploys the fix") for at in staging]
    for at, text in sorted(lines, key=lambda line: line[0]):
        print(f"  {at:5.1f}s  {text}")
    await system.shutdown()


if __name__ == "__main__":
    for pass_on in (False, True):
        print("the time left, passed on" if pass_on else "a fixed timeout per ask")
        vclock.run(lambda: scenario(pass_on))
