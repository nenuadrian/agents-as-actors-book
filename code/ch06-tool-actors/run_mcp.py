"""Connects to the conventions server over stdio, calls the document search, kills the server, calls again.

The session goes on after the server dies, since the failure stays inside the MCP actor and comes
back to the session as an error result.
"""
from __future__ import annotations

import asyncio
import os
import signal
import sys
import tempfile
import textwrap
import time
from pathlib import Path

from kernel import ActorSystem
from mcp_actor import ListTools, McpServer, server_tools
from session import RunTask, Session
from tools import ToolActor
from workspace import seed_repository, workspace_tools

SEARCH = "mcp__conventions__search_conventions"


async def main() -> None:
    pidfile = Path(tempfile.mkdtemp(prefix="ch06-mcp-")) / "server.pid"
    command = [sys.executable, str(Path(__file__).with_name("conventions_server.py")),
               "--pidfile", str(pidfile)]
    log, clock = [], time.monotonic()
    system = await ActorSystem().start()
    server = system.spawn(lambda: McpServer(command), "mcp-conventions")
    listed = await server.ask(ListTools(), timeout=30)
    tools = server_tools("conventions", server, listed)
    for name, (tool, effect) in tools.items():
        print(f"{name:<40} {effect}")
    root = pidfile.parent / "workspace"
    seed_repository(root)
    every = {**{name: tool for name, (tool, effect) in tools.items()}, **workspace_tools(root)}
    refs = {name: system.spawn(lambda tool=tool: ToolActor(tool), name) for name, tool in every.items()}
    session = system.spawn(lambda: Session("TICKET-42", refs, log, clock), "TICKET-42")
    session.tell(RunTask(((SEARCH, {"topic": "missing values"}),)))
    await asyncio.sleep(1.0)
    os.kill(int(pidfile.read_text()), signal.SIGKILL)
    await asyncio.sleep(0.5)
    session.tell(RunTask(((SEARCH, {"topic": "tests"}), ("read_file", {"path": "auth.py"}))))
    await asyncio.sleep(1.0)
    print()
    for line in log:
        if not line.endswith("done"):
            name, content = line[24:].split(": ", 1)
            print(name + "\n" + textwrap.fill(content, 72, initial_indent="    ",
                                              subsequent_indent="    "))
    await system.shutdown()


asyncio.run(main())
