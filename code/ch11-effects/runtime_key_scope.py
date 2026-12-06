"""The prototype lesson on the companion runtime, with two key scopes.

The ticket agent runs with the scripted models, and the actor of a tool that
changes the world crashes once, after the service has made the change and
before the reply. The session sees the ask fail, and the scripted coder asks
again under a new call id, as a model does after an error.

Needs the companion runtime on the path, as after pip install -e runtime in
the companion repository.
"""
from __future__ import annotations

import asyncio
import tempfile
from pathlib import Path

from agents_as_actors import Runtime, RuntimeConfig
from agents_as_actors.examples.ticket import SAMPLE_TICKET, TicketAgent

EFFECTS = ("deploy_to_staging", "comment_on_ticket")


class CrashAfterEffect(TicketAgent):
    def __init__(self, scope: str):
        super().__init__()
        self.scope, self.crashed = scope, set()

    def tools(self, runtime: Runtime):
        tools = super().tools(runtime)
        for tool in tools:
            if tool.name in EFFECTS:
                tool.key_scope = self.scope
                tool.run = self.crashing(runtime, tool.name, tool.run)
        return tools

    def crashing(self, runtime: Runtime, name: str, run):
        async def wrapped(arguments: dict, key: str) -> str:
            result = await run(arguments, key)  # the change is made
            if name not in self.crashed:
                self.crashed.add(name)
                loop = asyncio.get_running_loop()
                loop.call_soon(runtime.system.crash, f"/tools/{name}", "crash")
                await asyncio.sleep(1)  # the crash lands before the reply
            return result
        return wrapped


def show(event) -> str | None:
    role, tool = event.data.get("role"), event.data.get("tool")
    if event.kind == "message" and tool in EFFECTS and role == "tool_call":
        return f"the coder asks for {tool} as {event.data['call_id']}"
    if event.kind == "message" and tool in EFFECTS and role == "tool_error":
        return f"{event.data['call_id']} failed, the tool actor crashed"
    if event.kind == "effect_confirmed":
        return f"ledger: {event.detail}"
    return None


async def main(scope: str) -> None:
    with tempfile.TemporaryDirectory() as state:
        app = CrashAfterEffect(scope)
        runtime = await Runtime(app, RuntimeConfig(Path(state))).start()
        task = await runtime.submit(SAMPLE_TICKET)
        event = await runtime.wait(task, timeout=60)
        print(f"key per {scope}")
        for line in filter(None, map(show, runtime.system.events.history)):
            print(f"  {line}")
        effects = app.effects(task).items()
        counts = ", ".join(f"{what} {n}" for what, n in effects)
        print(f"  {task} {event.data['status']}, {counts}")
        await runtime.stop()


for scope in ("call", "task"):
    asyncio.run(main(scope))
