"""Stand-ins for the models, tools and search index of TICKET-42, and the world they change."""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import random
from dataclasses import dataclass, field
from typing import Callable

from kernel import Actor

TASK = "TICKET-42"
TICKET = "Fix the missing null check in auth.py"
PLAN = ["search_docs", "read_file", "write_file", "run_tests", "deploy_to_staging",
        "comment_on_ticket"]
PROVIDER_KEY = b"held by the provider, out of reach of the session"

AUTH_PY = "def load_user(uid):\n    user = db.get(uid)\n    return user.name\n"
GUARD = "    user = db.get(uid)\n"
PATCHES = {
    "a None guard in load_user":
        GUARD + "    if user is None:\n        raise UserNotFound(uid)\n",
    "an early return in load_user when the user is None":
        GUARD + "    if user is None:\n        return None\n",
    "a guard clause in load_user that logs the missing user":
        GUARD + "    if user is None:\n        log.warning('no user %s', uid)\n"
                "        raise UserNotFound(uid)\n",
}
TITLES = ["Fix the null check in load_user", "Guard load_user against a missing user",
          "Handle a None user in auth.py"]


def sign(model: str, thinking: str) -> str:
    return hmac.new(PROVIDER_KEY, f"{model}|{thinking}".encode(), hashlib.sha256).hexdigest()[:16]


@dataclass(frozen=True)
class Complete:
    transcript: list
    behavior: str = "ticket@1"


class Model(Actor):
    """A stand-in for /models/main, whose replies vary from call to call as sampled ones do."""

    def __init__(self, seed: int, name: str = "main-2026-11"):
        self.random, self.name, self.calls = random.Random(seed), name, 0

    async def receive(self, request: Complete) -> dict:
        self.calls += 1
        await asyncio.sleep(0.001)
        error = self.check_thinking(request.transcript)
        return {"error": error} if error else self.reply(request.transcript)

    def check_thinking(self, transcript: list[dict]) -> str:
        """Rejects a turn in progress whose thinking block is missing or altered."""
        last = next((e for e in reversed(transcript) if e["role"] == "assistant"), None)
        if last is None or not last["tool_calls"]:
            return ""
        blocks = [b for b in last.get("raw") or [] if b["type"] == "thinking"]
        if not blocks or blocks[0]["signature"] != sign(self.name, blocks[0]["thinking"]):
            return "400, the turn in progress lacks the thinking block that came with it"
        return ""

    def reply(self, transcript: list[dict]) -> dict:
        done = [e["name"] for e in transcript if e["role"] == "tool"]
        usage = {"input_tokens": len(json.dumps(transcript)) // 4,
                 "output_tokens": self.random.randint(40, 160)}
        if len(done) == len(PLAN):
            patch = next(c["input"]["patch"] for e in transcript if e["role"] == "assistant"
                         for c in e["tool_calls"] if c["name"] == "write_file")
            text = f"Fixed {TASK} with {patch}, deployed to staging and commented on the ticket."
            raw = [{"type": "text", "text": text}]
            return {"text": text, "tool_calls": [], "raw": raw, "model": self.name, "usage": usage}
        name = PLAN[len(done)]
        thinking = f"The next thing to do for {TASK} is {name}."
        call = {"id": f"toolu_{self.random.getrandbits(32):08x}", "name": name,
                "input": self.arguments(name, transcript)}
        raw = [{"type": "thinking", "thinking": thinking, "signature": sign(self.name, thinking)},
               {"type": "tool_use", **call}]
        return {"text": "", "tool_calls": [call], "raw": raw, "model": self.name, "usage": usage}

    def arguments(self, name: str, transcript: list[dict]) -> dict:
        if name == "search_docs":
            return {"query": "null check in load_user"}
        if name in ("read_file", "run_tests"):
            return {"path": "auth.py"}
        if name == "write_file":
            return {"path": "auth.py", "patch": self.random.choice(sorted(PATCHES))}
        if name == "deploy_to_staging":
            return {"service": "auth"}
        patch = next(c["input"]["patch"] for e in transcript if e["role"] == "assistant"
                     for c in e["tool_calls"] if c["name"] == "write_file")
        return {"ticket": TASK, "text": f"Added {patch}. Tests pass and staging has the fix."}


class Titler(Actor):
    """A stand-in for /models/small, which names the thread."""

    def __init__(self, seed: int):
        self.random = random.Random(seed)

    async def receive(self, request: Complete) -> dict:
        return {"text": self.random.choice(TITLES), "model": "small-2026-11"}


class Index:
    """A search index whose earlier versions stay readable after a rebuild."""

    def __init__(self):
        self.version = 7
        self.rankings = {7: ["auth.py#load_user", "docs/errors.md#none-checks"]}

    def search(self, query: str, k: int = 2) -> tuple[list[str], int]:
        return self.rankings[self.version][:k], self.version

    def rebuild(self) -> None:
        """A nightly rebuild adds a document that now ranks first."""
        self.version += 1
        self.rankings[self.version] = ["docs/auth-v2.md#sessions"] + self.rankings[7]


@dataclass
class World:
    """What lives outside the process and survives a crash of it."""

    files: dict = field(default_factory=lambda: {"auth.py": AUTH_PY})
    deploys: list = field(default_factory=list)
    comments: list = field(default_factory=list)
    index: Index = field(default_factory=Index)


@dataclass(frozen=True)
class Invoke:
    call: dict
    task: str


class Tools(Actor):
    """A stand-in for the tool actors under /tools, acting on the world."""

    def __init__(self, world: World, die_inside: str = "", died: Callable[[], None] | None = None):
        self.world, self.die_inside, self.died = world, die_inside, died

    async def receive(self, message: Invoke) -> dict:
        world, name, args = self.world, message.call["name"], message.call["input"]
        result = {"id": message.call["id"], "name": name}
        if name == "search_docs":
            docs, version = world.index.search(args["query"])
            return result | {"docs": docs, "index": version, "content": ", ".join(docs)}
        if name == "read_file":
            content = world.files[args["path"]]
        elif name == "write_file":
            body = world.files[args["path"]]
            world.files[args["path"]] = body.replace(GUARD, PATCHES[args["patch"]])
            content = f"wrote {args['path']}"
        elif name == "run_tests":
            content = "3 passed" if "None" in world.files["auth.py"] else "1 failed"
        elif name == "deploy_to_staging":
            world.deploys.append(world.files["auth.py"])
            content = f"build {len(world.deploys)} is on staging"
        else:
            world.comments.append(args["text"])
            content = f"comment {len(world.comments)} posted on {args['ticket']}"
        if name == self.die_inside and self.died is not None:
            self.died()  # the world has changed, and the process dies before the result returns
            await asyncio.Event().wait()
        return result | {"content": content}
