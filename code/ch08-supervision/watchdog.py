"""A watchdog that health-checks the session and watches the step count."""
import asyncio
from dataclasses import dataclass

from kernel import Actor, ActorSystem, ChildSpec, Supervisor


class Stalled(Exception):
    pass


@dataclass(frozen=True)
class Progress:
    pass


class Watchdog(Actor):
    """Checks that the session answers and that the step count moves."""

    def __init__(self, session, every: float = 0.1, patience: int = 5):
        self.session, self.every, self.patience = session, every, patience

    async def started(self) -> None:
        self.last, self.still = None, 0
        self.ctx.pipe(asyncio.sleep(self.every), "tick")

    async def receive(self, message) -> None:
        try:
            step = await self.session.ask(Progress(), timeout=self.every)
            if step == "done":
                return self.ctx.stop()  # a finished session is not stalled
        except asyncio.TimeoutError:  # the health check failed
            self.ctx.crash(self.session, Stalled("no answer to Progress"))
            step = None
        else:
            self.still = self.still + 1 if step == self.last else 0
            if self.still >= self.patience:
                why = f"no new step in {self.patience} checks"
                self.ctx.crash(self.session, Stalled(why))
                self.still = 0
        self.last = step
        self.ctx.pipe(asyncio.sleep(self.every), "tick")


class Tool(Actor):
    """Answers in 0.02 seconds, apart from a first call that takes 0.28."""

    async def started(self) -> None:
        self.calls: list[str] = []

    async def receive(self, step: str) -> str:
        self.calls.append(step)
        slow = step == "step 2" and self.calls.count(step) == 1
        await asyncio.sleep(0.28 if slow else 0.02)
        return "ok"


class Session(Actor):
    def __init__(self, tool, journal: list[int]):
        self.tool, self.journal = tool, journal

    async def started(self) -> None:
        self.step = len(self.journal)  # resume after the last step
        if self.step < 4:
            self.ctx.self_ref.tell("next")

    async def receive(self, message):
        if isinstance(message, Progress):
            return "done" if self.step == 4 else self.step
        self.step += 1
        await self.tool.ask(f"step {self.step}")  # held in the handler
        self.journal.append(self.step)
        if self.step < 4:
            self.ctx.self_ref.tell("next")


async def main() -> None:
    system = await ActorSystem().start()
    tool = system.spawn(Tool, "run_tests")
    journal: list[int] = []
    await system.start_child(lambda: Supervisor([
        ChildSpec("TICKET-42", lambda: Session(tool, journal))]), "sessions")
    session = system.find("/sessions/TICKET-42")
    system.spawn(lambda: Watchdog(session), "watchdog")
    await asyncio.sleep(1.0)
    print(f"{'':<20} journal {journal}")
    print(f"{'':<20} tool calls {tool._cell.actor.calls}")
    await system.shutdown()


asyncio.run(main())
