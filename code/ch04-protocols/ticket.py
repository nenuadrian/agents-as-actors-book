"""Stand-ins for the model and the tools of TICKET-42, with latencies drawn from a seed."""
from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass, field

from kernel import Actor, now
from messages import ModelReplied, Prompt, Query, RunTool, ToolFinished

PLAN = (("read_file", "auth.py"), ("write_file", "auth.py"), ("run_tests", "test_auth.py"),
        ("deploy_to_staging", "TICKET-42"), ("comment_on_ticket", "TICKET-42"))
TOOLS = tuple(tool for tool, _ in PLAN)
HOLD = "hold the deploy, staging is frozen today"


@dataclass
class World:
    """What the stand-ins did, for the experiments to count."""

    seed: int
    model_latency: list[float] = field(default_factory=list)
    tool_latency: dict[str, float] = field(default_factory=dict)
    prompts: list[tuple[float, tuple[str, ...]]] = field(default_factory=list)
    deploys: list[tuple[float, float]] = field(default_factory=list)

    def __post_init__(self) -> None:
        rng = random.Random(self.seed)
        self.model_latency = [rng.uniform(3, 9) for _ in range(20)]
        self.tool_latency = {"read_file": 0.2, "write_file": 0.3, "run_tests": rng.uniform(20, 40),
                             "deploy_to_staging": rng.uniform(30, 60), "comment_on_ticket": 0.5}


def decide(transcript: tuple[str, ...]) -> tuple[str, tuple[tuple[str, str], ...]]:
    """The scripted model, which follows the plan and holds the deploy when asked to."""
    done = {line.split(":")[0] for line in transcript if "not run" not in line}
    hold = any(line.startswith("user:") and HOLD in line for line in transcript)
    for tool, argument in PLAN:
        if tool in done or (hold and tool == "deploy_to_staging"):
            continue
        return f"calling {tool}", ((tool, argument),)
    return ("fixed the null check in load_user, " + ("deploy held" if hold else "deployed")), ()


class ScriptedModel(Actor):
    def __init__(self, world: World):
        self.world, self.calls = world, 0

    async def receive(self, message: Prompt) -> None:
        latency = self.world.model_latency[self.calls % 20]
        self.calls += 1
        self.world.prompts.append((now(), message.transcript))
        self.ctx.run(self.answer(message, latency))  # calls overlap, as provider calls do

    async def answer(self, message: Prompt, latency: float) -> None:
        await asyncio.sleep(latency)
        text, calls = decide(message.transcript)
        tokens = 800 + 60 * len(message.transcript)
        message.reply_to.tell(ModelReplied(text, calls, tokens))


class Tool(Actor):
    def __init__(self, world: World, name: str):
        self.world, self.name = world, name

    async def receive(self, message: RunTool) -> None:
        start = now()
        await asyncio.sleep(self.world.tool_latency[self.name])
        if self.name == "deploy_to_staging":
            self.world.deploys.append((start, now()))
        message.reply_to.tell(ToolFinished(self.name, f"{self.name} {message.argument} ok"))


@dataclass(frozen=True)
class GetChildren(Query):
    pass


class Group(Actor):
    """A plain parent, such as /models or /tools, that starts the children it is given."""

    def __init__(self, children: dict):
        self.factories = children

    async def started(self) -> None:
        self.refs = {name: self.ctx.spawn(factory, name) for name, factory in self.factories.items()}

    async def receive(self, message: GetChildren) -> dict:
        return dict(self.refs)


async def start_ticket_runtime(system, world: World, sessions: dict) -> dict:
    """Starts /models/main, /tools/... and /sessions/<ticket> and returns the session refs."""
    models = system.spawn(lambda: Group({"main": lambda: ScriptedModel(world)}), "models")
    tools = system.spawn(lambda: Group({name: (lambda n=name: Tool(world, n)) for name in TOOLS}), "tools")
    model = (await models.ask(GetChildren()))["main"]
    tool_refs = await tools.ask(GetChildren())
    group = system.spawn(lambda: Group({ticket: (lambda make=make: make(model, tool_refs))
                                        for ticket, make in sessions.items()}), "sessions")
    return await group.ask(GetChildren())
