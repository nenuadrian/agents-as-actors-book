"""Stand-ins for the ticket agent of Chapter 1, a model and five tools."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

TASK = "TICKET-42. Fix the missing null check in auth.py."
AUTH_PY = "def load_user(user):\n    return user.name\n"
GUARD = "    if user is None:\n        return None\n"


@dataclass
class Call:
    name: str
    args: dict


@dataclass
class Reply:
    text: str
    calls: list[Call] = field(default_factory=list)


def plural(count: int, word: str) -> str:
    return f"{count} {word}{'' if count == 1 else 's'}"


class World:
    """The repository, staging and the tracker, which outlive the process."""

    def __init__(self):
        self.files = {"auth.py": AUTH_PY}
        self.deployments: list[str] = []
        self.comments: list[str] = []

    def summary(self) -> str:
        guards = self.files["auth.py"].count("if user is None")
        deployments = plural(len(self.deployments), "deployment")
        comments = plural(len(self.comments), "comment")
        return (f"Staging saw {deployments}, the ticket has {comments}, "
                f"auth.py has {plural(guards, 'guard')}")


def ticket_tools(world: World) -> dict:
    """The five tools of the ticket agent, which print a line when done."""

    def done(name: str, result: str) -> str:
        print(f"  {name:<18} {result}")
        return result

    async def read_file(path: str) -> str:
        await asyncio.sleep(0.01)
        text = world.files[path]
        done("read_file", f"read {text.count(chr(10))} lines of {path}")
        return text

    async def edit_file(path: str, after_line: int, text: str) -> str:
        lines = world.files[path].splitlines(keepends=True)
        lines[after_line:after_line] = [text]
        world.files[path] = "".join(lines)
        added = text.count("\n")
        return done("edit_file", f"inserted {added} lines after line "
                                 f"{after_line} of {path}")

    async def run_tests() -> str:
        await asyncio.sleep(0.02)
        passed = "if user is None" in world.files["auth.py"]
        failed = "FAILED test_missing_user_returns_none"
        return done("run_tests", "PASSED 2 tests" if passed else failed)

    async def deploy_to_staging(note: str) -> str:
        world.deployments.append(note)
        live = f"deployment {len(world.deployments)} is live on staging"
        return done("deploy_to_staging", live)

    async def comment_on_ticket(text: str) -> str:
        world.comments.append(text)
        posted = f"comment {len(world.comments)} posted on TICKET-42"
        return done("comment_on_ticket", posted)

    tools = (read_file, edit_file, run_tests, deploy_to_staging,
             comment_on_ticket)
    return {tool.__name__: tool for tool in tools}


def ask(say: str, tool: str, **args) -> Reply:
    return Reply(say, [Call(tool, args)])


class ScriptedModel:
    """Plays the model offline and picks the next call from the results."""

    def __init__(self, notices_guard: bool = True):
        self.notices_guard = notices_guard  # looks before it edits
        self.calls = 0

    async def complete(self, transcript: list, tools: list) -> Reply:
        await asyncio.sleep(0.05)  # the call to the provider
        self.calls += 1
        seen = [(e["name"], e["content"])
                for e in transcript if e["role"] == "tool"]
        last, result = seen[-1] if seen else ("", "")
        guarded = self.notices_guard and "if user is None" in result
        if not seen:
            return ask("I will read auth.py.", "read_file", path="auth.py")
        if last == "read_file" and not guarded:
            return ask("load_user reads user.name unchecked.", "edit_file",
                       path="auth.py", after_line=1, text=GUARD)
        if last in ("read_file", "edit_file") or "timed out" in result:
            return ask("Now I run the tests.", "run_tests")
        if last == "run_tests" and result.startswith("PASSED"):
            return ask("The tests pass.", "deploy_to_staging",
                       note="guard in load_user")
        if last == "deploy_to_staging":
            return ask("It is live.", "comment_on_ticket",
                       text="Fixed in load_user, on staging.")
        return Reply("Fixed auth.py, deployed it and commented on TICKET-42.")
