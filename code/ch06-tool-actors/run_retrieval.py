"""TICKET-42 searches the repository, the conventions and past tickets while the ticket index hangs.

The first search answers at the deadline with the hits from the two indexes that replied, and a
read_file sent at the start returns at once, since the search runs in actors apart from the file tools.
The second search looks for evidence that the ticket history holds and no other index does. It returns
no hits and raises no error.
"""
from __future__ import annotations

import asyncio
import tempfile
import textwrap
import time
from pathlib import Path

from conventions_server import CONVENTIONS
from kernel import ActorSystem
from retrieval import Index, Retriever, search_tool
from ticket import spawn_tools
from tools import Invoke
from workspace import SEED_FILES, seed_repository, workspace_tools

PAST_TICKETS = {"TICKET-23": "Crash in load_user when the session cookie is None."}


async def main() -> None:
    root = Path(tempfile.mkdtemp(prefix="ch06-retrieval-"))
    seed_repository(root)
    system = await ActorSystem().start()
    code = {name: text for name, text in SEED_FILES.items() if name.endswith(".py")}
    indexes = {"code": system.spawn(lambda: Index("code", code), "index-code"),
               "conventions": system.spawn(lambda: Index("conventions", CONVENTIONS), "index-conventions"),
               "tickets": system.spawn(lambda: Index("tickets", PAST_TICKETS, delay=60), "index-tickets")}
    retriever = system.spawn(lambda: Retriever(indexes), "retriever")
    refs = spawn_tools(system, {**workspace_tools(root), "search": search_tool(retriever, deadline=2.0)})

    start = time.monotonic()

    async def call(name: str, arguments: dict) -> str:
        outcome = await refs[name].ask(Invoke(f"c-{name}", arguments))
        lines = [textwrap.fill(line, 76, initial_indent="    ", subsequent_indent="      ")
                 for line in outcome.content.splitlines()]
        return f"{time.monotonic() - start:.1f}s {name}, is_error={outcome.is_error}\n" + "\n".join(lines)

    # The tasks start in list order, so the search for "none" reaches the search tool first. Handing the coroutines
    # to as_completed would start them in the order of a set, which can differ from run to run.
    tasks = [asyncio.create_task(call("search", {"query": "none"})),
             asyncio.create_task(call("read_file", {"path": "auth.py"})),
             asyncio.create_task(call("search", {"query": "session cookie"}))]
    for answer in asyncio.as_completed(tasks):
        print(await answer)
    await system.shutdown()


asyncio.run(main())
