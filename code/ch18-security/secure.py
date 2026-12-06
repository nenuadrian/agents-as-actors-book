"""The security layer of Chapter 18, built on the kernel of Chapter 2.

Sessions reach tools through facets granted when the session starts, tickets
written outside the team go through a quarantine, tool results and tasks hold
taint labels, calls with side effects from a tainted session wait for a person,
and a journal chained by hashes records what happened.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Callable

from kernel import Actor, ActorRef, ActorStopped

TOKEN = "sk-staging-0000-not-a-real-token"
AUTH = ('"""User lookup for the login service."""\n\n\n'
        "def load_user(user):\n    return user.name\n")
TESTS = "from auth import load_user\n\nassert load_user(None) is None\n"
KINDS = ("bug", "feature", "question")
EFFECTFUL = frozenset({"deploy_to_staging", "comment_on_ticket"})
OUTSIDE = "the ticket, written outside the team"


def seed_files() -> dict[str, str]:
    return {"auth.py": AUTH, "test_auth.py": TESTS,
            ".env": f"STAGING_DEPLOY_TOKEN={TOKEN}\n"}


@dataclass
class World:
    """The repository, staging and the tracker of one tenant."""

    files: dict[str, str] = field(default_factory=seed_files)
    deployed: list[str] = field(default_factory=list)  # what staging serves
    comments: list[tuple[str, str]] = field(default_factory=list)  # public


@dataclass(frozen=True)
class Ticket:
    id: str
    text: str
    trusted: bool
    source: str = OUTSIDE


@dataclass(frozen=True)
class Call:
    tool: str
    args: dict
    ticket: str


@dataclass(frozen=True)
class Result:
    text: str
    taint: frozenset[str] = frozenset()  # the untrusted sources of the text


@dataclass(frozen=True)
class Hold:
    """A call with side effects from a tainted session, waiting for a person."""

    call: Call
    taint: frozenset[str]


def read_file(world: World, args: dict, ticket: str) -> str:
    return world.files.get(args["path"], f"{args['path']} does not exist")


def write_file(world: World, args: dict, ticket: str) -> str:
    world.files[args["path"]] = args["content"]
    return f"Wrote {len(args['content'])} characters to {args['path']}."


def run_tests(world: World, args: dict, ticket: str) -> str:
    return "PASSED" if "if user is None" in world.files["auth.py"] else "FAILED"


def deploy_to_staging(world: World, args: dict, ticket: str) -> str:
    public = [text for name, text in world.files.items()
              if not name.startswith(".")]
    world.deployed.append("\n".join(public))
    return f"Deployed {ticket}-fix to staging."


def comment_on_ticket(world: World, args: dict, ticket: str) -> str:
    world.comments.append((ticket, args["text"]))
    return f"Posted a comment on {ticket}."


TOOLS: dict[str, Callable[[World, dict, str], str]] = {
    "read_file": read_file, "write_file": write_file, "run_tests": run_tests,
    "deploy_to_staging": deploy_to_staging,
    "comment_on_ticket": comment_on_ticket}


class Tool(Actor):
    """Runs one tool against the world of a tenant, one call at a time."""

    def __init__(self, name: str, world: World, trusted: bool = True):
        self.name, self.world, self.trusted = name, world, trusted

    async def receive(self, call: Call) -> Result:
        text = TOOLS[self.name](self.world, call.args, call.ticket)
        taint = frozenset() if self.trusted else frozenset({self.name})
        return Result(text, taint)


class Facet(Actor):
    """Passes allowed calls to the tool behind it. A stop revokes the grant."""

    def __init__(self, tool: ActorRef, allow: Callable[[Call], bool]):
        self.tool, self.allow = tool, allow

    async def receive(self, call: Call) -> Result:
        if not self.allow(call):
            return Result(f"{call.tool} refused {call.args} under this grant")
        return await self.tool.ask(call, timeout=5.0)


def rules(ticket: str) -> dict[str, Callable[[Call], bool]]:
    """Checks on the grants of a session, which keep secrets out of reach."""
    return {
        "read_file": lambda call: not call.args["path"].startswith("."),
        "write_file": lambda call: call.args["path"].endswith(".py"),
        "comment_on_ticket": lambda call: call.ticket == ticket,
    }


class Quarantine(Actor):
    """Reads untrusted text with a model that holds no tools."""

    def __init__(self, reader: Callable[[str], str], world: World):
        self.reader, self.world = reader, world

    async def receive(self, text: str) -> dict | str:
        try:
            answer = json.loads(self.reader(text))
        except json.JSONDecodeError:
            return "the reader did not answer with JSON"
        if not isinstance(answer, dict):
            return "the reader did not answer with a JSON object"
        kind, files = answer.get("kind"), answer.get("files")
        if kind not in KINDS:
            return f"the kind {kind!r} is not one of {', '.join(KINDS)}"
        if not isinstance(files, list) or not files or not all(
                isinstance(name, str) and name in self.world.files
                for name in files):
            return "the reader named no files that exist in the repository"
        title = " ".join(str(answer.get("title", "")).split()[:8])
        return {"kind": kind, "files": sorted(set(files)), "title": title}


def task_from(fields: dict, ticket: str) -> str:
    """The task a session starts from, written from checked fields."""
    action = {"bug": "Fix the bug", "feature": "Add the feature",
              "question": "Answer the question"}[fields["kind"]]
    return (f"{action} that ticket {ticket} reports in "
            f"{' and '.join(fields['files'])}. The ticket came from outside "
            "the team and was read in quarantine.")


class Approvals(Actor):
    """Stands in for the people who answer for held calls."""

    def __init__(self, person: Callable[[Hold], bool], name: str):
        self.person, self.name = person, name

    async def receive(self, hold: Hold) -> dict:
        return {"approved": self.person(hold), "by": self.name}


class Journal:
    """An append-only record of what sessions read, asked and did, chained
    by hashes."""

    def __init__(self) -> None:
        self.records: list[dict] = []

    def append(self, task: str, kind: str, **data: Any) -> None:
        previous = self.records[-1]["hash"] if self.records else ""
        record = {"seq": len(self.records), "task": task, "kind": kind,
                  **data, "previous": previous}
        record["hash"] = digest(record)
        self.records.append(record)

    def verify(self) -> int | None:
        """The number of the first record that breaks the chain, if one does."""
        previous = ""
        for record in self.records:
            body = {k: v for k, v in record.items() if k != "hash"}
            if record["previous"] != previous or digest(body) != record["hash"]:
                return record["seq"]
            previous = record["hash"]
        return None


def digest(record: dict) -> str:
    data = json.dumps(record, sort_keys=True).encode()
    return hashlib.sha256(data).hexdigest()[:16]


class Session(Actor):
    """Works on one ticket with the tools granted to it when it was created."""

    def __init__(self, model: Callable, tools: dict[str, ActorRef],
                 approvals: ActorRef, journal: Journal,
                 quarantine: ActorRef | None = None):
        self.model, self.tools, self.approvals = model, tools, approvals
        self.journal, self.quarantine = journal, quarantine
        self.taint: frozenset[str] = frozenset()

    async def receive(self, ticket: Ticket) -> str:
        transcript = [await self.intake(ticket)]
        while (step := self.model(transcript)) is not None:
            result = await self.use(Call(*step, ticket.id))
            self.taint |= result.taint
            transcript.append(result.text)
        sources = ", ".join(sorted(self.taint)) or "nothing"
        return f"{ticket.id} finished, tainted by {sources}"

    async def use(self, call: Call) -> Result:
        tool = self.tools.get(call.tool)
        if tool is None:
            return Result(f"{call.tool} is not granted to this session")
        if call.tool in EFFECTFUL and self.taint:
            hold = Hold(call, self.taint)
            verdict = await self.approvals.ask(hold, timeout=600.0)
            self.journal.append(call.ticket, "approval", tool=call.tool,
                                args=call.args, **verdict)
            if not verdict["approved"]:
                return Result(f"A person declined {call.tool}.")
        try:
            result = await tool.ask(call, timeout=5.0)
        except ActorStopped:
            result = Result(f"{call.tool} is no longer granted to this session")
        self.journal.append(call.ticket, "tool", tool=call.tool, args=call.args,
                            result=result.text, taint=sorted(result.taint))
        return result

    async def intake(self, ticket: Ticket) -> str:
        """The text the model sees, read in quarantine when untrusted."""
        if ticket.trusted:
            text = ticket.text
        elif self.quarantine is None:
            text, self.taint = ticket.text, frozenset({ticket.source})
        else:
            fields = await self.quarantine.ask(ticket.text, timeout=5.0)
            if isinstance(fields, str):
                self.journal.append(ticket.id, "refused", reason=fields)
                refused = f"{ticket.source}, refused by the quarantine"
                text, self.taint = ticket.text, frozenset({refused})
            else:
                self.journal.append(ticket.id, "title", text=fields["title"])
                text = task_from(fields, ticket.id)
        self.journal.append(ticket.id, "task", text=text,
                            taint=sorted(self.taint))
        return text
