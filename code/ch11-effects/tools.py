"""Tools with effect classes and keys, cut down from agent/tools.py."""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any, Awaitable, Callable

from kernel import Actor


class EffectClass(Enum):
    PURE = "pure"                  # leaves the world as it was
    IDEMPOTENT = "idempotent"      # a repeat leaves the result unchanged
    COMPENSABLE = "compensable"    # a later action can undo the change
    IRREVERSIBLE = "irreversible"  # no undo, so at most once per key


@dataclass
class Tool:
    name: str
    effect: EffectClass
    run: Callable[[dict, str | None], Awaitable[str]]
    lookup: Callable[[str], Awaitable[str | None]] | None = None
    key_scope: str = "call"       # "call" or "task", or "none" to compare
    key_by: tuple[str, ...] = ()  # arguments that a task key includes


class ToolError(Exception):
    """A definite failure, which goes back to the model as an error."""


class Unresolved(ToolError):
    """The change may have happened, and no lookup could settle it."""


class OutcomeUnknown(Exception):
    """The tool may or may not have changed the world, as after a lost reply."""


class Crash(Exception):
    """The worker died after the change and before it could report it."""


@dataclass(frozen=True)
class ToolCall:
    id: str  # chosen by the model, such as call_7_1
    name: str
    input: dict


@dataclass(frozen=True)
class Invoke:
    call: ToolCall
    task: str


@dataclass(frozen=True)
class ToolOutcome:
    id: str
    content: str
    is_error: bool = False


def effect_key(tool: Tool, task: str, call: ToolCall) -> str | None:
    if tool.key_scope == "task":
        values = [str(call.input.get(name, "")) for name in tool.key_by]
        return "/".join([task, tool.name, *values])
    if tool.key_scope == "call":
        return f"{task}/{call.id}"
    return None


async def invoke(tool: Tool, ledger, task: str, call: ToolCall) -> ToolOutcome:
    """Runs one call, through the ledger when it changes the world."""
    key = effect_key(tool, task, call)
    try:
        if tool.effect in (EffectClass.PURE, EffectClass.IDEMPOTENT):
            content = await tool.run(call.input, key)
        elif key is not None:
            content = await ledger.run(key, tool, call.input)
        else:
            content = await retry_blindly(tool, call.input)
    except ToolError as error:
        return ToolOutcome(call.id, str(error), True)
    return ToolOutcome(call.id, content)


async def retry_blindly(tool: Tool, arguments: dict, tries: int = 3) -> str:
    """What a runtime without keys does, which is to send the call again."""
    for _ in range(tries):
        try:
            return await tool.run(arguments, None)
        except OutcomeUnknown:
            continue
    raise ToolError(f"{tool.name} did not answer after {tries} tries")


class ToolActor(Actor):
    """Runs one tool, a call at a time. A Crash escapes, and it restarts."""

    def __init__(self, tool: Tool, ledger):
        self.tool, self.ledger = tool, ledger

    async def receive(self, message: Any) -> Any:
        if isinstance(message, Invoke):
            call, task = message.call, message.task
            return await invoke(self.tool, self.ledger, task, call)
        return None
