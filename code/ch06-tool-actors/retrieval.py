"""Code and document search as retrieval tool actors, with a deadline per search.

A retriever asks the index actors in parallel and answers when the deadline passes, with the hits it
has and the names of the indexes that missed it. A slow index then costs the search the part of the
results it holds, and the session has an answer on time.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

from kernel import Actor, ActorRef
from tools import Tool, relay


@dataclass(frozen=True)
class Search:
    query: str
    deadline: float  # seconds the caller gives the search


@dataclass(frozen=True)
class Hits:
    hits: tuple[str, ...]
    missing: tuple[str, ...]


class Index(Actor):
    """Searches a set of documents line by line. The delay stands in for a slow store."""

    def __init__(self, name: str, documents: dict[str, str], delay: float = 0.0):
        self.name, self.documents, self.delay = name, documents, delay

    async def receive(self, message: Any) -> Any:
        if isinstance(message, Search):
            await asyncio.sleep(self.delay)
            words = message.query.lower().split()
            return [f"{self.name}:{document}:{number}: {line.strip()}"
                    for document, text in self.documents.items()
                    for number, line in enumerate(text.splitlines(), 1)
                    if all(word in line.lower() for word in words)]


class Retriever(Actor):
    def __init__(self, indexes: dict[str, ActorRef]):
        self.indexes = indexes

    async def receive(self, message: Any) -> Any:
        if isinstance(message, Search):
            await relay(self.ctx.defer(), self.gather(message))

    async def gather(self, search: Search) -> Hits:
        asks = {name: asyncio.ensure_future(index.ask(search))
                for name, index in self.indexes.items()}  # <1>
        await asyncio.wait(asks.values(), timeout=search.deadline)  # <2>
        hits, missing = [], []
        for name, ask in asks.items():
            if ask.done() and ask.exception() is None:
                hits.extend(ask.result())
            else:
                ask.cancel()  # <3>
                missing.append(name)
        return Hits(tuple(hits), tuple(missing))


def search_tool(retriever: ActorRef, deadline: float) -> Tool:
    async def run(arguments: dict) -> str:
        found = await retriever.ask(Search(arguments["query"], deadline))
        lines = list(found.hits) or [f"No results for {arguments['query']}."]
        if found.missing:
            names = ", ".join(found.missing)
            lines.append(f"Partial results, {names} did not answer "
                         f"within {deadline:g}s.")  # <4>
        return "\n".join(lines)
    return Tool("search", run, timeout=deadline + 5)
