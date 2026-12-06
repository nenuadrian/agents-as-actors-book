"""Detectors in the sub-agents of TICKET-42, with skip and replace."""
import asyncio
from dataclasses import dataclass

from kernel import (Actor, ActorSystem, ChildSpec, Directive,
                    DynamicSupervisor, StartChild, Strategy, SubtaskSkipped,
                    Supervisor)

SEARCH, EDIT = 'search_tickets("null check")', 'write_file("auth.py")'
SCRIPTS = {  # what a model and prompt do per subtask, standing in for calls
    "small/terse-v1": {
        "search similar tickets": [SEARCH] * 6, "edit auth.py": [EDIT],
        "run tests": ["tests passed"],
        "deploy to staging": ["deploy_to_staging()"]},
    "main/evidence-v2": {"run tests": ["run_tests()", "tests passed"]},
}
RESULTS = {"search_tickets": "TICKET-17", "write_file": "ok",
           "run_tests": "4 passed", "deploy_to_staging": "ok"}


class LoopDetected(Exception):
    def __init__(self, text: str, optional: bool):
        super().__init__(text)
        self.optional = optional


class Unsupported(Exception):
    """A claim that the evidence on record does not back."""


@dataclass(frozen=True)
class Entry:
    sender: str  # stamped by the runtime, out of reach of the model
    text: str


def loop_detector(transcript: list[Entry], repeats: int = 3) -> bool:
    calls = [e.text for e in transcript
             if e.sender == "model" and e.text.endswith(")")]
    return len(calls) >= repeats and len(set(calls[-repeats:])) == 1


def evidence_invariant(transcript: list[Entry]) -> bool:
    """Holds unless the model claims tests passed that run_tests did not
    report as passing."""
    claimed = any(e.sender == "model" and e.text == "tests passed"
                  for e in transcript)
    proven = any(e.sender == "/tools/run_tests" and e.text == "4 passed"
                 for e in transcript)
    return proven or not claimed


class Worker(Actor):
    """A sub-agent that runs a subtask and checks the transcript before
    it acts on a step."""

    def __init__(self, model: str, optional: bool = False):
        self.model, self.optional = model, optional

    async def receive(self, subtask: str) -> str:
        transcript: list[Entry] = []
        for step in SCRIPTS[self.model][subtask]:
            transcript.append(Entry("model", step))
            tool = step.split("(")[0]
            if loop_detector(transcript):
                raise LoopDetected(f"three identical calls to {tool}",
                                   self.optional)
            if not evidence_invariant(transcript):
                raise Unsupported(f"'{step}' with no test run on record")
            if step.endswith(")"):
                transcript.append(Entry(f"/tools/{tool}", RESULTS[tool]))
        return f"done by {self.model}"


def agent_decider(error: Exception) -> Directive:
    if isinstance(error, LoopDetected) and error.optional:
        return Directive.SKIP     # the plan goes on without the subtask
    if isinstance(error, (LoopDetected, Unsupported)):
        return Directive.REPLACE  # a fresh sample tends to repeat it
    return Directive.RESTART      # a crash, which a restart may clear


PLAN = [("search similar tickets", True), ("edit auth.py", False),
        ("run tests", False), ("deploy to staging", False)]


class Session(Actor):
    async def started(self) -> None:
        self.subagents = await self.ctx.start_child(
            lambda: DynamicSupervisor(
                max_children=1, max_spawns=4, budget=20_000,
                strategy=Strategy(decider=agent_decider)), "subagents")

    async def receive(self, message):
        for n, (subtask, optional) in enumerate(PLAN, 1):
            first = lambda o=optional: Worker("small/terse-v1", o)
            second = lambda o=optional: Worker("main/evidence-v2", o)
            worker = await self.subagents.ask(StartChild(
                first, f"worker-{n}", 5_000, alternates=(second,)))
            for attempt in (1, 2):
                try:
                    outcome = await worker.ask(subtask)
                except SubtaskSkipped:
                    outcome = "skipped"
                except (LoopDetected, Unsupported):
                    continue  # the supervisor replaced the worker, ask again
                print(f"{'':<20} {subtask}: {outcome}")
                break
            self.ctx.stop(worker)


async def main() -> None:
    system = await ActorSystem().start()
    await system.start_child(
        lambda: Supervisor([ChildSpec("TICKET-42", Session)]), "sessions")
    await system.find("/sessions/TICKET-42").ask("run")
    await system.shutdown()


asyncio.run(main())
