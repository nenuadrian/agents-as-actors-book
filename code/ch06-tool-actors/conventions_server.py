"""A small MCP server with a team's coding conventions, adapted from the companion runtime for mcp 1.14.

The search tool is a document search with readOnlyHint set. A second tool, publish_convention, has no
annotations, so a client that follows the defaults of the specification treats it as destructive.
With --pidfile the server writes the process id to a file, which lets run_mcp.py kill it.
"""
import os
import sys

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations

CONVENTIONS = {
    "missing values": "Functions that look up a record return None when the record is missing, and "
                      "they check their input for None before reading from it.",
    "tests": "A fix comes with a test that failed before the fix, and the suite passes before review.",
    "deploys": "A change reaches staging once a reviewer approves it, with one deployment per ticket.",
}

server = FastMCP("conventions")


@server.tool(annotations=ToolAnnotations(readOnlyHint=True, openWorldHint=False))
def search_conventions(topic: str) -> str:
    """Look up the team's coding conventions on a topic, such as missing values, tests or deploys."""
    words = set(topic.lower().split())
    found = [text for name, text in CONVENTIONS.items() if words & set(name.split())]
    return "\n".join(found) or f"No convention covers {topic}."


@server.tool()
def publish_convention(topic: str, text: str) -> str:
    """Add or replace the team's convention on a topic."""
    CONVENTIONS[topic] = text
    return f"Published the convention on {topic}."


if __name__ == "__main__":
    if "--pidfile" in sys.argv:
        with open(sys.argv[sys.argv.index("--pidfile") + 1], "w") as out:
            out.write(str(os.getpid()))
    server.run()
