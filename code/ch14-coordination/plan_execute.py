"""Plan and execute as a protocol between a planner actor and an executor actor, on TICKET-42."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

from kernel import Actor, ActorRef, ActorSystem
from vtime import now, run


@dataclass(frozen=True)
class Plan:
    version: int
    steps: tuple[str, ...]


@dataclass(frozen=True)
class Next:
    version: int


@dataclass(frozen=True)
class StepFailed:
    version: int
    step: str
    error: str


@dataclass(frozen=True)
class Finished:
    version: int


@dataclass(frozen=True)
class Outcome:
    ok: bool
    text: str


def log(who: str, text: str) -> None:
    print(f"{now():5.1f}s  {who:<9}{text}")


def steps_for(notes: list[str]) -> tuple[str, ...]:
    """A stand-in for the planning call, which reads the task, the steering and the failures."""
    first = ("read_file auth.py",) if len(notes) == 1 else ()
    test = ("write_file test_auth.py",) if any("regression test" in n for n in notes) else ()
    fix = "write_file auth.py, returning None" if any("failed" in n for n in notes) else "write_file auth.py"
    return first + test + (fix, "run_tests", "request_review", "deploy_to_staging", "comment_on_ticket")


class Executor(Actor):
    """Runs one step per message, so a new plan can arrive between two steps."""

    def __init__(self, tools: ActorRef):
        self.tools, self.version, self.steps = tools, 0, []

    async def receive(self, message: Any) -> None:
        if isinstance(message, Plan) and message.version > self.version:
            self.version, self.steps = message.version, list(message.steps)
            self.ctx.self_ref.tell(Next(self.version))
        elif isinstance(message, Next) and message.version == self.version:
            if not self.steps:
                return self.ctx.parent.tell(Finished(self.version))
            step = self.steps.pop(0)
            outcome = await self.tools.ask(step, timeout=60.0)
            log("executor", f"v{self.version} {step}, {outcome.text}")
            if outcome.ok:
                self.ctx.self_ref.tell(Next(self.version))
            else:
                failed = StepFailed(self.version, step, outcome.text)
                self.ctx.parent.tell(failed)


class Planner(Actor):
    """Owns the plan and the notes it rests on, with up to max_plans plans."""

    def __init__(self, tools: ActorRef, result: asyncio.Future, max_plans: int = 3):
        self.tools, self.result, self.max_plans = tools, result, max_plans
        self.version, self.notes = 0, []

    async def started(self) -> None:
        self.executor = self.ctx.spawn(lambda: Executor(self.tools), "executor")

    async def receive(self, message: Any) -> None:
        if isinstance(message, str):  # the task, or steering from the user
            await self.replan(message)
        elif isinstance(message, StepFailed) and message.version == self.version:
            await self.replan(f"{message.step} failed, {message.error}")
        elif isinstance(message, Finished) and message.version == self.version:
            self.result.set_result(f"done after {self.version} plans")
        else:
            kind = type(message).__name__
            log("planner", f"dropped {kind} from plan v{message.version}")

    async def replan(self, note: str) -> None:
        self.notes.append(note)
        if self.version == self.max_plans:
            return self.result.set_result(f"failed after {self.version} plans")
        await asyncio.sleep(8.0)  # the planning call to /models/main
        self.version += 1
        steps = steps_for(self.notes)
        first = steps[0]
        log("planner", f"plan v{self.version}, {len(steps)} steps from {first}")
        self.executor.tell(Plan(self.version, steps))


class Tools(Actor):
    """Stand-ins for the tool actors. Until the plan says otherwise, the patch returns an empty string."""

    def __init__(self):
        self.patch = ""

    async def receive(self, step: str) -> Outcome:
        await asyncio.sleep(3.0)
        if step.startswith("write_file auth.py"):
            self.patch = "return None" if "None" in step else 'return ""'
            return Outcome(True, f"guard written, {self.patch}")
        if step == "run_tests" and self.patch != "return None":
            return Outcome(False, "test_missing_user_returns_none failed")
        return Outcome(True, "ok")


async def main() -> None:
    system = await ActorSystem().start()
    tools = system.spawn(Tools, "tools")
    result = asyncio.get_running_loop().create_future()
    planner = system.spawn(lambda: Planner(tools, result), "TICKET-42")
    planner.tell("Fix the missing null check in auth.py")
    await asyncio.sleep(4.0)
    planner.tell("Also add a regression test for a missing user")
    text = await result
    log("planner", text)
    await system.shutdown()


if __name__ == "__main__":
    run(main)
