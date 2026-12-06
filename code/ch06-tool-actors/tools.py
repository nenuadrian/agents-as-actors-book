"""Tool actors for the ticket agent, one actor per tool and one call at a time.

A call ends in one of four ways. The tool returns, the tool raises a ToolError, the tool runs past
the timeout set for it, or the caller gives up. In the last two cases the work is canceled, and a
tool that started a process kills the process group, so no process the call started keeps running.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from kernel import Actor


class ToolError(Exception):
    """An expected failure, which goes back to the model as an error result."""


@dataclass
class Tool:
    name: str
    run: Callable[[dict], Awaitable[str]]
    timeout: float = 30.0


@dataclass(frozen=True)
class Invoke:
    call_id: str
    arguments: dict
    task: str = "TICKET-42"


@dataclass(frozen=True)
class ToolOutcome:
    call_id: str
    content: str
    is_error: bool = False


async def relay(reply: asyncio.Future, work: Awaitable[Any]) -> None:
    """Answers a deferred reply, canceling the work when the caller gives up."""
    task = asyncio.ensure_future(work)
    reply.add_done_callback(lambda fut: fut.cancelled() and task.cancel())  # <1>
    try:
        result = await task  # <2>
    except asyncio.CancelledError:
        if reply.cancelled():
            return  # the caller gave up, and the work is gone
        raise  # the actor is stopping, which cancels the work too
    if not reply.done():
        reply.set_result(result)


class ToolActor(Actor):
    """Runs one tool, one call at a time, inside the timeout of the tool."""

    def __init__(self, tool: Tool):
        self.tool = tool

    async def receive(self, message: Any) -> Any:
        if isinstance(message, Invoke):
            await relay(self.ctx.defer(), self.run(message))  # <3>

    async def run(self, message: Invoke) -> ToolOutcome:
        tool, call = self.tool, message.call_id
        work = tool.run(message.arguments)
        try:
            content = await asyncio.wait_for(work, tool.timeout)  # <4>
        except ToolError as error:
            return ToolOutcome(call, str(error), True)
        except asyncio.TimeoutError:
            late = f"{tool.name} did not finish within {tool.timeout:g}s"
            return ToolOutcome(call, late, True)
        except Exception as error:  # <5>
            failure = f"{tool.name} failed, {type(error).__name__}: {error}"
            return ToolOutcome(call, failure, True)
        return ToolOutcome(call, content)
