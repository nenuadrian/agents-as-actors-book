"""Memory actors for Chapter 7, built on the Chapter 2 kernel.

A memory actor owns one store and is the single writer of it. Writes and reads arrive as messages,
and a read is a Recall with a deadline, answered with Evidence that names the documents, the scores
and the version of the store the answer came from.
"""
from __future__ import annotations

import asyncio
import hashlib
import math
import re
from dataclasses import dataclass, field, replace
from typing import Any, Callable

from kernel import Actor


def digest(text: str) -> str:
    """A short fingerprint of a source, kept with a memory to tell later whether the source changed."""
    return hashlib.sha256(text.encode()).hexdigest()[:8]


def words(text: str) -> set[str]:
    return set(re.findall(r"[a-z0-9_]+", text.lower()))


def score(query: str, text: str) -> float:
    """Cosine similarity of two bags of words, a stand-in for an embedding model."""
    q, d = words(query), words(text)
    return round(len(q & d) / math.sqrt(len(q) * len(d)), 2) if q and d else 0.0


@dataclass(frozen=True)
class Recall:
    query: str
    task: str
    k: int = 2
    deadline: float = math.inf  # loop time after which nobody waits


@dataclass(frozen=True)
class Item:
    doc_id: str
    text: str
    source: str       # the file, ticket or person the text came from
    digest: str       # fingerprint of the source at the write
    written_by: str   # the task that wrote the memory
    version: int = 0  # the store version at the write
    score: float = 0.0


@dataclass(frozen=True)
class Evidence:
    memory: str                    # path of the memory actor that answered
    items: tuple[Item, ...]
    version: int                   # store version the answer reflects
    flagged: tuple[str, ...] = ()  # items a check held back, and why


@dataclass(frozen=True)
class Remember:
    doc_id: str
    text: str
    source: str
    written_by: str
    digest: str = ""
    tainted: str = ""              # why the writer is untrusted, or ""
    expected: int | None = None    # entry version read, for compare-and-set


@dataclass(frozen=True)
class Read:
    doc_id: str


@dataclass(frozen=True)
class Append:
    """An operation for the owner to apply, in place of a value computed from an earlier read."""

    doc_id: str
    line: str
    written_by: str


@dataclass(frozen=True)
class Stored:
    doc_id: str
    version: int


@dataclass(frozen=True)
class Refused:
    doc_id: str
    reason: str
    version: int


Check = Callable[[Item], str]      # returns why an item should be held back, or an empty string


class MemoryActor(Actor):
    """Owns one store of memories and answers recalls before deadlines."""

    def __init__(self, kind: str, latency: float = 0.0,
                 shared: bool = False, checks: list[Check] = ()):
        self.kind, self.latency, self.shared = kind, latency, shared
        self.checks = list(checks)
        self.entries: dict[str, Item] = {}
        self.version = 0

    async def receive(self, message: Any) -> Any:
        if isinstance(message, Remember):
            return self.remember(message)
        if isinstance(message, Read):
            return self.entries.get(message.doc_id)
        if isinstance(message, Append):
            return self.append(message)
        if isinstance(message, Recall):
            return await self.recall(message)

    def remember(self, m: Remember) -> Stored | Refused:
        if self.shared and m.tainted:
            return Refused(m.doc_id, f"the writer is tainted by {m.tainted}",
                           self.version)
        current = self.entries.get(m.doc_id)
        seen = current.version if current else 0
        if m.expected is not None and m.expected != seen:
            return Refused(m.doc_id, "it changed after the writer read it",
                           self.version)
        self.version += 1
        self.entries[m.doc_id] = Item(m.doc_id, m.text, m.source, m.digest,
                                      m.written_by, self.version)
        return Stored(m.doc_id, self.version)

    def append(self, m: Append) -> Stored:
        current = self.entries.get(m.doc_id)
        text = f"{current.text} {m.line}" if current else m.line
        source = current.source if current else ""
        self.version += 1
        self.entries[m.doc_id] = Item(m.doc_id, text, source, "", m.written_by,
                                      self.version)
        return Stored(m.doc_id, self.version)

    async def recall(self, m: Recall) -> Evidence | None:
        if asyncio.get_running_loop().time() > m.deadline:
            return None                    # nobody waits, so skip the search
        await asyncio.sleep(self.latency)  # a vector search, in production
        ranked = sorted(self.entries.values(),
                        key=lambda e: score(m.query, e.text), reverse=True)
        items, flagged = [], []
        for entry in ranked:
            why = next((w for check in self.checks if (w := check(entry))), "")
            if why:
                flagged.append(f"{entry.doc_id}, {why}")
            elif len(items) < m.k and score(m.query, entry.text) > 0:
                items.append(replace(entry, score=score(m.query, entry.text)))
        path = self.ctx.self_ref.path
        return Evidence(path, tuple(items), self.version, tuple(flagged))
