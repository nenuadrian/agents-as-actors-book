"""The sandbox and the test runner of TICKET-42 under two strategies."""
import asyncio
from dataclasses import dataclass

from kernel import Actor, ActorSystem, ChildSpec, Strategy, Supervisor

DISK: dict[str, str] = {}  # worktree path to the state of auth.py


@dataclass(frozen=True)
class ApplyPatch:
    oom: bool = False  # the sandbox runs out of memory while patching


class Sandbox(Actor):
    """Owns the worktree of TICKET-42, checked out afresh per incarnation."""

    async def started(self) -> None:
        DISK.clear()
        self.path = f"/work/TICKET-42/{self.ctx.incarnation}"
        DISK[self.path] = "unpatched"

    async def receive(self, message):
        if message == "path":
            return self.path
        if isinstance(message, ApplyPatch):
            if message.oom:
                raise MemoryError("killed while applying the patch")
            DISK[self.path] = "patched"
            return f"patched auth.py in {self.path}"


class RunTests(Actor):
    """Runs the tests in the worktree the sandbox named at the start."""

    async def started(self) -> None:
        sandbox = self.ctx.sibling("sandbox")
        self.path = await sandbox.ask("path")  # the sandbox must be up

    async def receive(self, message):
        if self.path not in DISK:
            raise FileNotFoundError(self.path)
        if DISK[self.path] == "patched":
            return "4 passed"
        return "1 failed, 3 passed"


async def ticket(kind: str) -> None:
    print(kind)
    system = await ActorSystem().start()
    await system.start_child(lambda: Supervisor([
        ChildSpec("sandbox", Sandbox),
        ChildSpec("run_tests", RunTests),  # after the sandbox it needs
    ], Strategy(kind)), "tools")
    sandbox = system.find("/tools/sandbox")
    run_tests = system.find("/tools/run_tests")
    sandbox.tell(ApplyPatch(oom=True))
    print(f"{'':<20} {await sandbox.ask(ApplyPatch())}")  # waits it out
    for attempt in (1, 2):
        try:
            outcome = await run_tests.ask("run")
        except FileNotFoundError as error:
            outcome = f"no worktree at {error}"
        print(f"{'':<20} tests, attempt {attempt}: {outcome}")
        if outcome == "4 passed":
            break
        await asyncio.sleep(0.01)
    await system.shutdown()


async def main() -> None:
    for kind in ("one_for_one", "rest_for_one"):
        await ticket(kind)


asyncio.run(main())
