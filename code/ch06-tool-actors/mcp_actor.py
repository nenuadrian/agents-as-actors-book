"""An MCP server as a remote actor, cut down from the companion runtime and written for mcp 1.14.

The actor owns the connection to one server over stdio and serves tool calls one at a time. When the
connection ends, the actor fails, and the tool actors built on it answer with errors. The tools of
the server become ordinary tools, with an effect class read from the annotations of the server.
"""
from __future__ import annotations

import asyncio
import os
from dataclasses import dataclass
from typing import Any

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from kernel import Actor, ActorRef, PipeResult
from tools import Tool, ToolError


@dataclass(frozen=True)
class ListTools:
    pass


@dataclass(frozen=True)
class CallTool:
    name: str
    arguments: dict


class McpServer(Actor):
    def __init__(self, command: list[str]):
        self.command = command

    async def started(self) -> None:
        self.listed = asyncio.get_running_loop().create_future()
        self.calls: asyncio.Queue = asyncio.Queue()
        self.ctx.pipe(self.connect(), "connection")  # <1>

    async def receive(self, message: Any) -> Any:
        if isinstance(message, ListTools):
            return await asyncio.shield(self.listed)
        if isinstance(message, CallTool):
            self.calls.put_nowait((message, self.ctx.defer()))  # <2>
        elif isinstance(message, PipeResult):
            raise ConnectionError("the MCP server closed the connection")  # <3>

    async def connect(self) -> None:
        program, *args = self.command
        params = StdioServerParameters(command=program, args=args)
        quiet = open(os.devnull, "w")  # the server logs to stderr
        async with (stdio_client(params, quiet) as (read, write),
                    ClientSession(read, write) as session):
            await session.initialize()
            self.listed.set_result((await session.list_tools()).tools)
            while True:
                call, reply = await self.calls.get()
                result = await session.call_tool(call.name, call.arguments)  # <4>
                if not reply.done():
                    reply.set_result(result)


def effect_class(annotations) -> str:
    """Reads MCP's hints, taking the defaults of the specification when a hint is missing."""
    if annotations is None:
        return "irreversible"
    if annotations.readOnlyHint:
        return "pure"
    if annotations.idempotentHint:
        return "idempotent"
    return "compensable" if annotations.destructiveHint is False else "irreversible"


def server_tools(name: str, server: ActorRef, listed: list) -> dict[str, tuple[Tool, str]]:
    """The tools of one server, named mcp__<server>__<tool>, with their effect classes."""
    def runner(tool: str):
        async def run(arguments: dict) -> str:
            result = await server.ask(CallTool(tool, arguments))
            text = "\n".join(block.text for block in result.content if block.type == "text")
            if result.isError:
                raise ToolError(text)
            return text
        return run

    return {f"mcp__{name}__{spec.name}": (Tool(f"mcp__{name}__{spec.name}", runner(spec.name), 10.0),
                                          effect_class(spec.annotations))
            for spec in listed}
