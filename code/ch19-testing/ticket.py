"""The ticket agent of TICKET-42 in miniature, on the simulation kernel.

The coder session reads and patches auth.py, runs the tests, asks a reviewer sub-agent,
deploys to staging and comments on the ticket. The model is a stub that replays recorded
replies after a seeded latency, the tools change a simulated world that outlives crashes
of the actors, and the journal and the effect ledger live in a store outside the actors,
as a database would hold them.
"""

from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass
from typing import Awaitable, Callable

from simkernel import Actor, ActorCrashed, ActorStopped, ActorSystem, Network, now

TASK = "TICKET-42"
FILES = ("auth.py", "login.py", "users.py", "tokens.py", "session.py", "admin.py",
         "api.py", "billing.py", "audit.py", "profile.py", "reset.py", "signup.py",
         "search.py", "export.py", "import.py", "jobs.py")
BEFORE = "def load_user(user):\n    return user.name\n"
AFTER = "def load_user(user):\n    if user is None:\n        return None\n    return user.name\n"
SUMMARY = "Added a null guard to load_user in auth.py."
DONE = ("Fixed the missing null check, had it reviewed, deployed it to staging"
        " and reported on TICKET-42.")


def coder_turns(files: int) -> list[tuple[str | None, dict]]:
    """The coder's replies on a clean run, as recorded, with None for the answer."""
    turns: list[tuple[str | None, dict]] = []
    for path in FILES[:files]:
        turns += [("read_file", {"path": path}),
                  ("write_file", {"path": path, "content": AFTER})]
    return turns + [("run_tests", {}),
                    ("request_review", {"summary": SUMMARY}),
                    ("deploy_to_staging", {"note": "Null guard for load_user"}),
                    ("comment_on_ticket", {"text": SUMMARY + " The tests pass."}),
                    (None, {"text": DONE})]


REVIEWER_TURNS = [("read_file", {"path": "auth.py"}), ("run_tests", {}),
                  (None, {"text": "Approved. The guard returns None for a missing user."})]


@dataclass(frozen=True)
class Complete:
    agent: str
    transcript: tuple


@dataclass(frozen=True)
class Invoke:
    task: str
    call: dict


@dataclass(frozen=True)
class Review:
    summary: str


@dataclass(frozen=True)
class Step:
    pass


class Recording:
    """Replies recorded on a clean run of TICKET-42, replayed by position."""

    def __init__(self, seed: int, files: int = 1):
        self.random = random.Random(f"model/{seed}")
        self.turns = {"coder": coder_turns(files), "reviewer": REVIEWER_TURNS}
        self.calls = self.tokens = 0

    def reply(self, agent: str, transcript: tuple) -> dict:
        tools = [entry for entry in transcript if entry["role"] == "tool"]
        if tools and transcript[-1]["role"] == "tool" and transcript[-1]["error"]:
            # No recording covers the turn after a failure, so a rule by hand
            # retries the call once and then gives up, as a model might.
            last = transcript[-1]
            failures = [e for e in tools if e["error"] and e["name"] == last["name"]]
            if len(failures) >= 2:
                text = f"I gave up, as {last['name']} kept failing."
                return {"text": text, "calls": []}
            return self._call(last["name"], last["args"])
        name, args = self.turns[agent][sum(1 for e in tools if not e["error"])]
        if name is None:
            return {"text": args["text"], "calls": []}
        return self._call(name, args)

    def _call(self, name: str, args: dict) -> dict:
        call_id = f"toolu_{self.random.randrange(16 ** 6):06x}"  # new per call
        return {"text": "", "calls": [{"id": call_id, "name": name, "args": args}]}


class ModelActor(Actor):
    """The stub at /models/main, which answers from the recording after a delay."""

    def __init__(self, recording: Recording):
        self.recording = recording

    async def receive(self, message: Complete) -> dict:
        recording = self.recording
        recording.calls += 1
        recording.tokens += 300 + 120 * len(message.transcript)  # the prompt, roughly
        await asyncio.sleep(recording.random.uniform(0.5, 4.0))
        return recording.reply(message.agent, message.transcript)


class World:
    """The repository, staging and the tracker, which outlive crashes of actors."""

    def __init__(self, seed: int, files: int = 1):
        self.random = random.Random(f"world/{seed}")
        self.files = {path: BEFORE for path in FILES[:files]}
        self.history = ["v41"]
        self.deployed: dict[str, str] = {}  # staging deduplicates deployments by key
        self.comments: list[tuple[str | None, str]] = []  # the tracker takes repeats

    async def pause(self, low: float, high: float) -> None:
        await asyncio.sleep(self.random.uniform(low, high))


@dataclass
class Tool:
    name: str
    effectful: bool
    run: Callable[[dict, str | None], Awaitable[str]]
    lookup: Callable[[str], Awaitable[str | None]] | None = None


def make_tools(world: World) -> dict[str, Tool]:
    async def read_file(args: dict, key: str | None) -> str:
        await world.pause(0.05, 0.3)
        return world.files.get(args["path"], f"No file named {args['path']}.")

    async def write_file(args: dict, key: str | None) -> str:
        await world.pause(0.05, 0.3)
        world.files[args["path"]] = args["content"]
        return f"Wrote {args['path']}."

    async def run_tests(args: dict, key: str | None) -> str:
        await world.pause(1.0, 3.0)
        failing = [path for path, text in world.files.items() if "is None" not in text]
        return "FAILED in " + ", ".join(failing) if failing else "PASSED"

    async def deploy(args: dict, key: str | None) -> str:
        await world.pause(2.0, 5.0)
        if key in world.deployed:
            return world.deployed[key]
        world.history.append(f"v{41 + len(world.history)}")
        result = f"Deployed {world.history[-1]}, replacing {world.history[-2]}."
        if key is not None:
            world.deployed[key] = result
        await world.pause(0.05, 0.3)  # the acknowledgment on the way back
        return result

    async def comment(args: dict, key: str | None) -> str:
        await world.pause(0.2, 1.0)
        world.comments.append((key, args["text"]))
        await world.pause(0.05, 0.3)
        return f"Posted a comment on {TASK}."

    async def find_deployment(key: str) -> str | None:
        return world.deployed.get(key)

    async def find_comment(key: str) -> str | None:
        posted = any(k == key for k, _ in world.comments)
        return f"Posted a comment on {TASK}." if posted else None

    return {"read_file": Tool("read_file", False, read_file),
            "write_file": Tool("write_file", False, write_file),
            "run_tests": Tool("run_tests", False, run_tests),
            "deploy_to_staging": Tool("deploy_to_staging", True, deploy, find_deployment),
            "comment_on_ticket": Tool("comment_on_ticket", True, comment, find_comment)}


class Store:
    """The journal and the records of the effect ledger, which outlive actors."""

    def __init__(self) -> None:
        self.journal: dict[str, list[dict]] = {}
        self.effects: dict[str, tuple[str, str | None]] = {}
        self.attempts = 0  # how often a job runner has started the simple loop


class EffectLedger:
    """Keeps a side effect to one per key, checking attempts that may have landed."""

    def __init__(self, store: Store, check_pending: bool = True):
        self.store, self.check_pending = store, check_pending

    async def run(self, key: str, tool: Tool, args: dict) -> str:
        status, result = self.store.effects.get(key, ("new", None))
        if status == "confirmed":
            return result
        if status == "pending" and self.check_pending:
            found = await tool.lookup(key)  # the earlier attempt may have landed
            if found is not None:
                self.store.effects[key] = ("confirmed", found)
                return found
        self.store.effects[key] = ("pending", None)
        result = await tool.run(args, key)
        self.store.effects[key] = ("confirmed", result)
        return result


class ToolActor(Actor):
    def __init__(self, tool: Tool, ledger: EffectLedger | None):
        self.tool, self.ledger = tool, ledger

    async def receive(self, message: Invoke) -> str:
        if self.tool.effectful and self.ledger is not None:
            key = f"{message.task}/{self.tool.name}"  # per task, as in Chapter 11
            return await self.ledger.run(key, self.tool, message.call["args"])
        return await self.tool.run(message.call["args"], None)


def pending(journal: list[dict]) -> dict | None:
    """The call of the last model reply, if no tool result has followed it yet."""
    if journal and journal[-1]["role"] == "model" and journal[-1]["calls"]:
        return journal[-1]["calls"][0]
    return None


def finished(journal: list[dict]) -> bool:
    return bool(journal) and journal[-1]["role"] == "model" and not journal[-1]["calls"]


def tool_entry(call: dict, text: str, error: bool) -> dict:
    return {"role": "tool", "id": call["id"], "name": call["name"], "args": call["args"],
            "text": text, "error": error}


@dataclass(frozen=True)
class Settings:
    files: int = 1
    arm: str = "runtime"  # runtime, or loop for the simple agent loop of Chapter 1
    subagent_restart: str = "transient"  # temporary brings back the first bug
    check_pending: bool = True  # False lets the ledger trust a pending record


class Runtime:
    """The runtime of the chapter in miniature, started inside a simulated run."""

    def __init__(self, seed: int, settings: Settings = Settings()):
        self.settings = settings
        self.network = Network(seed)
        self.system = ActorSystem(self.network)
        self.world = World(seed, settings.files)
        self.store = Store()
        self.recording = Recording(seed, settings.files)
        self.progress: list[tuple[float, int]] = []
        self.done = asyncio.get_running_loop().create_future()
        ledger = None
        if settings.arm == "runtime":
            ledger = EffectLedger(self.store, settings.check_pending)
        self.model = self.system.spawn(lambda: ModelActor(self.recording), "/models/main")
        self.tools = {name: self.system.spawn(lambda t=tool: ToolActor(t, ledger),
                                              f"/tools/{name}")
                      for name, tool in make_tools(self.world).items()}

    def submit(self, task: str = TASK) -> None:
        if self.settings.arm == "runtime":
            self.system.spawn(lambda: Session(self, task), f"/sessions/{task}")
        else:
            from loop import LoopSession

            self.system.spawn(lambda: LoopSession(self, task), f"/sessions/{task}")

    def made_progress(self, journal: list[dict]) -> None:
        steps = sum(1 for e in journal if e["role"] == "tool" and not e["error"])
        self.progress.append((now(), steps))

    def finish(self, text: str) -> None:
        if not self.done.done():
            self.done.set_result(text)


class Session(Actor):
    """The coder on one ticket, whose state lives in the journal."""

    def __init__(self, rt: Runtime, task: str):
        self.rt, self.task = rt, task

    async def started(self) -> None:
        self.journal = self.rt.store.journal.setdefault(self.task, [])
        if not finished(self.journal):
            self.ctx.self_ref.tell(Step())  # a restarted session resumes here

    async def receive(self, message: Step) -> None:
        if finished(self.journal):
            return
        call = pending(self.journal)
        if call is None:
            prompt = Complete("coder", tuple(self.journal))
            reply = await self.rt.model.ask(prompt, timeout=30)
            self.journal.append({"role": "model", **reply})
            if not reply["calls"]:
                return self.rt.finish(reply["text"])
        elif call["name"] == "request_review":
            self.journal.append(tool_entry(call, *await self.review(call)))
            self.rt.made_progress(self.journal)
        else:
            tool = self.rt.tools[call["name"]]
            text = await tool.ask(Invoke(self.task, call), timeout=30)
            self.journal.append(tool_entry(call, text, False))
            self.rt.made_progress(self.journal)
        self.ctx.self_ref.tell(Step())

    async def review(self, call: dict) -> tuple[str, bool]:
        name = f"reviewer-{call['id']}"
        restart = self.rt.settings.subagent_restart
        child = self.ctx.child(name) or self.ctx.spawn(
            lambda: Reviewer(self.rt, f"{self.task}.{call['id']}"), name, restart)
        while True:
            try:
                answer = await child.ask(Review(call["args"]["summary"]), timeout=120)
                return answer, False
            except (ActorCrashed, ActorStopped) as error:
                if not child.alive:  # stopped for good, and the model hears of it
                    return f"request_review failed, {error}", True
                # Restarted, and the new incarnation resumes from the journal.


class Reviewer(Actor):
    """The reviewer sub-agent, which reads the change, runs the tests and answers."""

    def __init__(self, rt: Runtime, task: str):
        self.rt, self.task = rt, task

    async def receive(self, message: Review) -> str:
        journal = self.rt.store.journal.setdefault(self.task, [])
        while not finished(journal):
            call = pending(journal)
            if call is None:
                prompt = Complete("reviewer", tuple(journal))
                reply = await self.rt.model.ask(prompt, timeout=30)
                journal.append({"role": "model", **reply})
            else:
                tool = self.rt.tools[call["name"]]
                text = await tool.ask(Invoke(self.task, call), timeout=30)
                journal.append(tool_entry(call, text, False))
        return journal[-1]["text"]
