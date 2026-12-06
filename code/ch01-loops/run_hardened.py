"""Runs the well-written loop through a 429, a hung test and two crashes."""
import asyncio
import random
import tempfile
from pathlib import Path

from faults import Crash, CrashOnCall, Limited, crash_after, hang_once
from hardened import run_agent
from ticket import TASK, ScriptedModel, World, ticket_tools


async def attempt(label: str, model, tools: dict, checkpoint: Path) -> None:
    print(label)
    try:
        await run_agent(TASK, model, tools, checkpoint, tool_timeout=0.2)
    except Crash as error:
        print(f"  {error}")


async def main() -> None:
    random.seed(1)
    restart = "restart from the checkpoint"
    with tempfile.TemporaryDirectory() as folder:
        checkpoint = Path(folder) / "TICKET-42.json"
        world = World()
        tools = ticket_tools(world)
        faulty = crash_after(tools, "deploy_to_staging")
        faulty = hang_once(faulty, "run_tests")
        model = Limited(ScriptedModel(), refusals=2)
        await attempt("crash between the deployment and the checkpoint",
                      model, faulty, checkpoint)
        await attempt(restart, ScriptedModel(), tools, checkpoint)
        print(world.summary())

        world = World()
        tools = ticket_tools(world)
        model = CrashOnCall(ScriptedModel(), call=5)
        await attempt("crash after the checkpoint", model, tools, checkpoint)
        await attempt(restart, ScriptedModel(), tools, checkpoint)
        print(world.summary())


asyncio.run(main())
