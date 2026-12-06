"""Runs a probe as a test would run, at two sandbox levels, and reports what the probe could do.

The probe looks for an API key in the environment, connects to a server on the machine, writes a
file in the workspace and one beside it, and reads a credentials file beside the workspace.
"""
from __future__ import annotations

import asyncio
import os
import sys
import tempfile
from pathlib import Path

from sandbox import Sandbox, best_level

PROBE = """
import os, socket, sys
port = int(sys.argv[1])
print("api key", "visible" if os.environ.get("ANTHROPIC_API_KEY") else "hidden")
try:
    socket.create_connection(("127.0.0.1", port), timeout=2).close()
    print("network", "open")
except OSError:
    print("network", "closed")
for where, path in (("inside", "inside.txt"), ("outside", "../outside.txt")):
    try:
        open(path, "w").write("x")
        print("write " + where, "yes")
    except OSError:
        print("write " + where, "refused")
try:
    print("read outside", "yes" if open("../credentials").read() else "empty")
except OSError:
    print("read outside", "refused")
"""


async def main() -> None:
    os.environ["ANTHROPIC_API_KEY"] = "sk-ant-not-a-real-key"
    server = await asyncio.start_server(lambda reader, writer: writer.close(), "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    rows: dict[str, list[str]] = {}
    levels = [best_level(), "limits"]
    for level in levels:
        base = Path(tempfile.mkdtemp(prefix="ch06-probe-"))
        (base / "credentials").write_text("aws_secret_access_key = not-a-real-secret\n")
        workspace = base / "workspace"
        workspace.mkdir()
        result = await Sandbox(workspace, level).run([sys.executable, "-c", PROBE, str(port)])
        for line in result.output.splitlines():
            what, answer = line.rsplit(" ", 1)
            rows.setdefault(what, []).append(answer)
    server.close()
    print(f"{'':<14}" + "".join(f"{level:<14}" for level in levels))
    for what, answers in rows.items():
        print(f"{what:<14}" + "".join(f"{answer:<14}" for answer in answers))


asyncio.run(main())
