"""A cut-down task actor for Chapter 7, which assembles context from memory actors and compacts the transcript.

The transcript is the state of the session, and the journal holds the events that built it. The session
writes an event to the journal before applying it, so a fresh incarnation rebuilds the transcript by
replaying the journal, compactions included, without asking the summarizer again.
"""
from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from typing import Any

from kernel import Actor, ActorRef
from memory import Evidence, Recall

SUMMARY_HEADER = "Earlier work on the task, compacted. The journal keeps the full history."


def estimate(text: str) -> int:
    """The rough count of tokens the companion runtime uses, four characters to a token."""
    return max(1, len(text) // 4)


class Journal:
    """A list of events that grows by appending, a stand-in for the SQLite journal of the companion runtime."""

    def __init__(self):
        self.rows: list[tuple[int, str, str, dict]] = []

    def append(self, task: str, kind: str, payload: dict) -> int:
        self.rows.append((len(self.rows) + 1, task, kind, json.loads(json.dumps(payload))))
        return len(self.rows)

    def events(self, task: str, first: int = 1, last: int | None = None) -> list[tuple[int, str, dict]]:
        return [(seq, kind, payload) for seq, t, kind, payload in self.rows
                if t == task and seq >= first and (last is None or seq <= last)]


@dataclass(frozen=True)
class Observe:
    role: str                      # user, assistant or tool
    text: str


@dataclass(frozen=True)
class Prepare:
    query: str                     # what the next model call is about


@dataclass(frozen=True)
class Compact:
    pass


@dataclass(frozen=True)
class Summarize:
    text: str


class Summarizer(Actor):
    """A stand-in for the small model at /models/small, which writes compaction summaries."""

    def __init__(self):
        self.calls = 0

    async def receive(self, message: Summarize) -> str:
        self.calls += 1
        lines = message.text.splitlines()
        calls = [line.split(" called ", 1)[1] for line in lines if " called " in line]
        results = [line for line in lines if line.startswith("tool: ")]
        return (f"The agent called {', '.join(calls)}. The latest result was "
                f"{results[-1].removeprefix('tool: ')[:80].rstrip('.') if results else 'none'}.")


class Session(Actor):
    def __init__(self, task: str, journal: Journal, memories: list[ActorRef], summarizer: ActorRef,
                 system_prompt: str = "", budget: int = 1000, evidence_budget: int = 200,
                 recall_within: float = 0.1, keep_recent: int = 2):
        self.task, self.journal, self.memories, self.summarizer = task, journal, memories, summarizer
        self.system_prompt, self.budget, self.evidence_budget = system_prompt, budget, evidence_budget
        self.recall_within, self.keep_recent = recall_within, keep_recent

    async def started(self) -> None:
        self.transcript: list[dict] = []
        self.compactions = 0
        for seq, kind, payload in self.journal.events(self.task):
            self.apply(seq, kind, payload)

    async def receive(self, message: Any) -> Any:
        if isinstance(message, Observe):
            self.record(message.role, {"text": message.text})
        elif isinstance(message, Compact):
            await self.compact()
        elif isinstance(message, Prepare):
            return await self.assemble(message.query)
        elif message == "transcript":
            return list(self.transcript)

    def record(self, kind: str, payload: dict) -> None:
        seq = self.journal.append(self.task, kind, payload)
        self.apply(seq, kind, payload)

    def apply(self, seq: int, kind: str, payload: dict) -> None:
        if kind in ("user", "assistant", "tool"):
            self.transcript.append(
                {"role": kind, "text": payload["text"], "seq": seq})
        elif kind == "compacted":
            self.compactions += 1
            text = f"{SUMMARY_HEADER} {payload['summary']}"
            summary = {"role": "user", "text": text, "seq": seq,
                       "covers": payload["covers"]}
            self.transcript = [summary] + self.transcript[payload["upto"]:]

    def size(self) -> int:
        texts = [e["text"] for e in self.transcript]
        return estimate(self.system_prompt + json.dumps(texts))

    async def compact(self) -> None:
        turns = [i for i, e in enumerate(self.transcript)
                 if e["role"] == "assistant"]
        if len(turns) <= self.keep_recent:
            return
        cut = turns[-self.keep_recent]
        head = self.transcript[0]
        first = head.get("covers", [head["seq"]])[0]
        last = self.transcript[cut - 1]["seq"]
        text = "\n".join(f"{e['role']}: {e['text']}"
                         for e in self.transcript[:cut])
        summary = await self.summarizer.ask(Summarize(text), timeout=30)
        self.record("compacted", {"upto": cut, "summary": summary,
                                  "covers": [first, last]})

    def lineage(self, entry: dict) -> list[tuple[int, str, dict]]:
        """The journal events behind an entry, all of them for a summary."""
        first, last = entry.get("covers", [entry["seq"], entry["seq"]])
        return self.journal.events(self.task, first, last)

    async def assemble(self, query: str) -> dict:
        loop = asyncio.get_running_loop()
        recall = Recall(query, self.task, k=2,
                        deadline=loop.time() + self.recall_within)
        replies = await asyncio.gather(
            *(m.ask(recall, timeout=self.recall_within) for m in self.memories),
            return_exceptions=True)
        answered = [r for r in replies if isinstance(r, Evidence)]
        missed = [m.path for m, r in zip(self.memories, replies)
                  if not isinstance(r, Evidence)]
        ranked = sorted((i for r in answered for i in r.items),
                        key=lambda i: -i.score)
        shown, used = [], 0
        for item in ranked:
            if used + estimate(item.text) <= self.evidence_budget:
                shown.append(item)
                used += estimate(item.text)
        context = {"query": query, "missed": missed,
                   "tokens": self.size() + used,
                   "evidence": [[i.doc_id, i.score, i.version] for i in shown],
                   "versions": {r.memory: r.version for r in answered},
                   "flagged": [why for r in answered for why in r.flagged]}
        self.record("context", context)
        return {**context, "evidence": shown}
