"""The ticket agent of Chapter 3 as an ensemble, a session actor with a model actor and tool actors."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Callable

from kernel import Actor, ActorRef, ActorSystem


@dataclass(frozen=True)
class RunTask:
    text: str


@dataclass(frozen=True)
class Steer:
    text: str


@dataclass(frozen=True)
class Call:
    id: str
    tool: str
    arg: str


@dataclass(frozen=True)
class Prompt:
    transcript: tuple[str, ...]
    reply_to: ActorRef


@dataclass(frozen=True)
class Completion:
    text: str = ""
    calls: tuple[Call, ...] = ()


@dataclass(frozen=True)
class Invoke:
    call: Call
    reply_to: ActorRef


@dataclass(frozen=True)
class ToolResult:
    id: str
    text: str


@dataclass(frozen=True)
class ToolTimeout:
    id: str


@dataclass(frozen=True)
class GetTranscript:
    pass


class SandboxDied(Exception):
    """The process behind a tool went away halfway through a call."""


PLAN = [Call("c1", "read_file", "auth.py"), Call("c2", "write_file", "auth.py"), Call("c3", "run_tests", "tests/")]
TOOL_NAMES = tuple(call.tool for call in PLAN)


def decide(transcript: tuple[str, ...]) -> Completion:
    """The scripted model. It follows PLAN one tool call at a time and then answers."""
    last = transcript[-1]
    if "failed" in last:
        return Completion(f"Stopped, because {last.split(':')[0]} failed. The fix is written and untested.")
    done = sum(1 for line in transcript if line.startswith(TOOL_NAMES))
    if done < len(PLAN):
        return Completion(calls=(PLAN[done],))
    note = ", one line as asked" if any("small" in line for line in transcript) else ""
    return Completion(f"Added a None guard to load_user{note}, and the tests pass.")


def crash(_: str) -> str:
    raise SandboxDied("the test sandbox was killed")


TOOLS: dict[str, Callable[[str], str]] = {
    "read_file": lambda path: f"{path}, load_user returns user.name without a check",
    "write_file": lambda path: f"{path}, added 'if user is None: return None'",
    "run_tests": lambda path: f"{path}, 14 passed",
}


class Model(Actor):
    """A stand-in for /models/main, which answers a prompt by message."""

    async def receive(self, message: Prompt) -> None:
        await asyncio.sleep(0.05)  # the call to the provider
        message.reply_to.tell(decide(message.transcript))


class Tool(Actor):
    """A stand-in tool actor, such as /tools/run_tests, which answers by message."""

    def __init__(self, run: Callable[[str], str]):
        self.run = run

    async def receive(self, message: Invoke) -> None:
        await asyncio.sleep(0.02)
        text = self.run(message.call.arg)  # a SandboxDied raised here stops the tool actor
        message.reply_to.tell(ToolResult(message.call.id, text))


class Group(Actor):
    """A parent that starts named children, such as /models/main or /tools/run_tests."""

    def __init__(self, members: dict[str, Callable[[], Actor]]):
        self.members = members

    async def started(self) -> None:
        self.refs = {name: self.ctx.spawn(make, name) for name, make in self.members.items()}

    async def receive(self, name: str) -> ActorRef:
        return self.refs[name]


async def services(system: ActorSystem, broken: str = "") -> tuple[ActorRef, dict[str, ActorRef]]:
    """Starts /models/main and the three tool actors, with one tool broken on purpose if asked."""
    runs = {name: (crash if name == broken else run) for name, run in TOOLS.items()}
    models = system.spawn(lambda: Group({"main": Model}), "models")
    tools = system.spawn(lambda: Group({n: (lambda r=r: Tool(r)) for n, r in runs.items()}), "tools")
    model = await models.ask("main", timeout=1.0)
    return model, {name: await tools.ask(name, timeout=1.0) for name in TOOLS}


class TicketSession(Actor):
    """One agent session, where a message from the mailbox is one actor step."""

    def __init__(self, model: ActorRef, tools: dict[str, ActorRef],
                 tool_timeout: float = 0.2):
        self.model, self.tools, self.tool_timeout = model, tools, tool_timeout
        self.transcript: list[str] = []
        # tool calls in flight, by call id, with the tool name and the timer
        self.waiting: dict[str, tuple[str, asyncio.TimerHandle]] = {}
        self.trace: list[tuple[str, str, str]] = []

    async def receive(self, message: Any) -> Any:  # idle, between turns
        if isinstance(message, (RunTask, Steer)):
            self.transcript.append(f"user: {message.text}")
            return self.prompt("idle", message)
        return self.common("idle", message)

    async def thinking(self, message: Any) -> Any:  # a model call is in flight
        if not isinstance(message, Completion):
            return self.common("thinking", message)
        if not message.calls:
            self.transcript.append(f"model: {message.text}")
            self.ctx.become(self.receive)
            return self.note("thinking", message, "-")
        for call in message.calls:
            self.transcript.append(f"model: call {call.tool}({call.arg})")
            self.tools[call.tool].tell(Invoke(call, self.ctx.self_ref))
            timer = self.ctx.schedule(self.tool_timeout, ToolTimeout(call.id))
            self.waiting[call.id] = (call.tool, timer)
        self.ctx.become(self.acting)
        self.note("thinking", message, "Invoke -> " + self.tools[call.tool].path)

    async def acting(self, message: Any) -> Any:  # tool calls are in flight
        expected = isinstance(message, (ToolResult, ToolTimeout))
        if not expected or message.id not in self.waiting:
            return self.common("acting", message)
        tool, timer = self.waiting.pop(message.id)
        timer.cancel()
        if isinstance(message, ToolResult):
            self.transcript.append(f"{tool}: {message.text}")
        else:
            failure = f"failed, no reply within {self.tool_timeout}s"
            self.transcript.append(f"{tool}: {failure}")
        if self.waiting:
            return self.note("acting", message, "-")
        self.prompt("acting", message)

    def common(self, behavior: str, message: Any) -> Any:
        if isinstance(message, Steer):  # read by the next prompt
            self.transcript.append(f"user: {message.text}")
            self.note(behavior, message, "-")
        elif isinstance(message, GetTranscript):
            return list(self.transcript)

    def prompt(self, behavior: str, message: Any) -> None:
        self.model.tell(Prompt(tuple(self.transcript), self.ctx.self_ref))
        self.ctx.become(self.thinking)
        self.note(behavior, message, "Prompt -> " + self.model.path)

    def note(self, behavior: str, message: Any, sent: str) -> None:
        self.trace.append((behavior, type(message).__name__, sent))
