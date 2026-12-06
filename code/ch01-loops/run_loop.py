"""Runs the simple agent loop on TICKET-42 with the stand-in model."""
import asyncio

from loop import run_agent
from ticket import TASK, ScriptedModel, World, ticket_tools


async def main() -> None:
    world, model = World(), ScriptedModel()
    answer = await run_agent(TASK, model, ticket_tools(world))
    print(f"{model.calls} model calls. {answer}")
    print(world.files["auth.py"], end="")


asyncio.run(main())
