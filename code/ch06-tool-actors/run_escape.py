"""The reviewer holds one caretaker, and Python lets it walk from there to the deploy tool.

Capability discipline in Python is a convention of the code, since Python lets a module read the
private fields of a reference.
"""
from __future__ import annotations

import asyncio
import tempfile
from pathlib import Path

from capabilities import Caretaker, under
from kernel import ActorSystem
from ticket import spawn_tools, ticket_tools
from tools import Invoke
from workspace import seed_repository


async def main() -> None:
    root = Path(tempfile.mkdtemp(prefix="ch06-escape-"))
    seed_repository(root)
    system = await ActorSystem().start()
    refs = spawn_tools(system, ticket_tools(root))
    check = under("auth.py")
    granted = system.spawn(lambda: Caretaker(refs["read_file"], check),
                           "reviewer-read_file")

    tree = granted._cell.system.root.children  # <1>
    deploy = tree["deploy_to_staging"].ref
    call = Invoke("c1", {"note": "shipping it"}, "reviewer")
    outcome = await deploy.ask(call)  # <2>
    print(sorted(tree))
    print(outcome.content)
    await system.shutdown()


asyncio.run(main())
