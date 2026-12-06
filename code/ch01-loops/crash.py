"""Kills the simple loop after the deployment and restarts it from the task."""
import asyncio

from faults import Crash, crash_after
from loop import run_agent
from ticket import TASK, ScriptedModel, World, ticket_tools


async def main() -> None:
    world = World()
    tools = ticket_tools(world)
    first, second = ScriptedModel(), ScriptedModel()
    print("attempt 1")
    try:
        await run_agent(TASK, first, crash_after(tools, "deploy_to_staging"))
    except Crash as error:
        print(f"  {error} and lost the transcript")
    print("attempt 2, from the task")
    await run_agent(TASK, second, tools)
    print(f"{first.calls + second.calls} model calls in all")
    print(world.summary())


asyncio.run(main())
