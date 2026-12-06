"""A corrupt sandbox image, intensity with backoff, and escalation."""
import asyncio

from kernel import (Actor, ActorSystem, ChildSpec, Directive, Escalated,
                    Strategy, Supervisor)

IMAGES = {"sandbox:v7": "ok"}  # the image cache of the container runtime


class Sandbox(Actor):
    def __init__(self, pull: bool = False):
        self.pull = pull

    async def started(self) -> None:
        if self.pull:
            IMAGES["sandbox:v7"] = "ok"  # a fresh pull from the registry
        if IMAGES["sandbox:v7"] != "ok":
            raise RuntimeError("image sandbox:v7 is corrupt")

    async def receive(self, message):
        if message == "oom":
            IMAGES["sandbox:v7"] = "corrupt"  # the kill cut a write short
            raise MemoryError("killed while applying the patch")
        return "patched auth.py"


class RunTests(Actor):
    async def receive(self, message):
        return "4 passed"


def tools(pull: bool = False) -> Supervisor:
    return Supervisor(
        [ChildSpec("sandbox", lambda: Sandbox(pull)),
         ChildSpec("run_tests", RunTests)],
        Strategy("rest_for_one", max_restarts=3, within=1.0,
                 backoff=0.05, max_backoff=0.4))


def remedy(error: Exception) -> Directive:
    """Replaces a tools supervisor that escalated with one that pulls."""
    if isinstance(error, Escalated):
        return Directive.REPLACE
    return Directive.RESTART


async def main() -> None:
    system = await ActorSystem(Strategy(decider=remedy)).start()
    await system.start_child(tools, "tools",
                             alternates=(lambda: tools(pull=True),))
    system.find("/tools/sandbox").tell("oom")
    await asyncio.sleep(1.0)
    sandbox = system.find("/tools/sandbox")  # a new cell, found by path
    print(f"{'':<20} {await sandbox.ask('apply')}")
    print("\n".join(system.tree()))
    await system.shutdown()


asyncio.run(main())
