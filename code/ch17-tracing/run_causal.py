"""Two tickets on the grown kernel, where the deployment for TICKET-42 fails.

The traceback of the failure shows the tool handler and the mailbox loop. The
causal chain, rebuilt from the identifiers on the bus, shows the messages that
led there, across four actors. The deploy actor stops after the failure, so the
deployment of TICKET-43 becomes a dead letter.
"""
from __future__ import annotations

import asyncio
import random
import traceback
from dataclasses import dataclass

from kernel import Actor, ActorRef, ActorSystem, Event


@dataclass(frozen=True)
class RunTask:
    task: str


@dataclass(frozen=True)
class Prompt:
    task: str
    step: int
    reply_to: ActorRef


@dataclass(frozen=True)
class Completion:
    task: str
    step: int
    tool: str | None
    args: dict


@dataclass(frozen=True)
class Invoke:
    task: str
    args: dict
    reply_to: ActorRef


@dataclass(frozen=True)
class Result:
    task: str
    text: str


class Session(Actor):
    def __init__(self, task: str, model: ActorRef, tools: dict[str, ActorRef]):
        self.task, self.model, self.tools, self.step = task, model, tools, 0

    async def receive(self, message):
        if isinstance(message, (RunTask, Result)):
            self.model.tell(Prompt(self.task, self.step, self.ctx.self_ref))
            self.step += 1
        elif isinstance(message, Completion) and message.tool:
            tool = self.tools[message.tool]
            tool.tell(Invoke(self.task, message.args, self.ctx.self_ref))


class Model(Actor):
    """A stand-in model that patches auth.py and deploys, wrongly for TICKET-42."""

    def __init__(self, seed: int):
        self.random = random.Random(seed)

    async def receive(self, prompt: Prompt):
        await asyncio.sleep(self.random.uniform(0.01, 0.05))
        version = "v41" if prompt.task == "TICKET-42" else f"{prompt.task}-fix"
        plan = [("write_file", {"path": "auth.py"}),
                ("deploy_to_staging", {"version": version}), (None, {})]
        tool, args = plan[prompt.step]
        prompt.reply_to.tell(Completion(prompt.task, prompt.step, tool, args))


class WriteFile(Actor):
    async def receive(self, call: Invoke):
        call.reply_to.tell(Result(call.task, f"wrote {call.args['path']}"))


class Deploy(Actor):
    def __init__(self):
        self.running = "v41"

    async def receive(self, call: Invoke):
        if call.args["version"] == self.running:
            raise ValueError(f"staging already runs {self.running}")
        self.running = call.args["version"]
        call.reply_to.tell(Result(call.task, f"deployed {self.running}"))


class Tracer:
    """Keeps the messages sent, as the bus reports them, and what went wrong."""

    def __init__(self):
        self.sent: dict[str, Event] = {}
        self.failures: list[Event] = []
        self.dead_letters: list[Event] = []

    def __call__(self, event: Event) -> None:
        if event.kind == "sent":
            self.sent[event.data["id"]] = event
        elif event.kind == "failed":
            self.failures.append(event)
        elif event.kind == "dead_letter":
            self.dead_letters.append(event)

    def chain(self, last: str | None) -> list[Event]:
        """The causal chain of a message, from the message that started the work."""
        links = []
        while last is not None:
            links.append(self.sent[last])
            last = self.sent[last].data["causation"]
        return links[::-1]


def describe(message) -> str:
    args = getattr(message, "args", {})
    args = ", ".join(f"{key}={value!r}" for key, value in args.items())
    parts = (getattr(message, "tool", None), args)
    inside = ", ".join(part for part in parts if part)
    name = type(message).__name__
    return f"{name}({inside})" if inside else name


async def main() -> None:
    system = await ActorSystem().start()
    tracer = Tracer()
    system.events.subscribe(tracer)
    model = system.spawn(lambda: Model(seed=7), "model")
    tools = {"write_file": system.spawn(WriteFile, "write_file"),
             "deploy_to_staging": system.spawn(Deploy, "deploy_to_staging")}
    for task in ("TICKET-42", "TICKET-43"):
        session = system.spawn(lambda task=task: Session(task, model, tools), task)
        session.tell(RunTask(task))
    await asyncio.sleep(0.5)

    failure = tracer.failures[0]
    print(f"failed at {failure.path}: {failure.detail}")
    print("traceback:")
    for frame in traceback.extract_tb(failure.data["error"].__traceback__):
        print(f"  {frame.filename.split('/')[-1]}:{frame.lineno} in {frame.name}")
    last, correlation = failure.data["id"], failure.data["correlation"]
    print(f"causal chain of {last}, correlation {correlation}:")
    for event in tracer.chain(last):
        origin = event.data["from"] or "outside"
        message = describe(event.data["message"])
        print(f"  {event.data['id']:>4} {origin:>11} -> {event.path:<19} {message}")
    ticket = sum(e.data["correlation"] == correlation for e in tracer.sent.values())
    print(f"messages sent: {len(tracer.sent)}, of which {ticket} for TICKET-42")
    for letter in tracer.dead_letters:
        message = describe(tracer.sent[letter.data["id"]].data["message"])
        print(f"dead letter {letter.data['id']} to {letter.path}, correlation "
              f"{letter.data['correlation']}: {message}")
    await system.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
