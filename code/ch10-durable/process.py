"""One process of the ticket agent, which runs until the task ends or the process dies."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass

from journal import Journal
from kernel import ActorSystem
from session import DurableSession, RunTask
from world import TASK, TICKET, Model, Titler, Tools, World


@dataclass
class Process:
    """What one run of the process left behind, for the printout."""

    model_calls: int
    replayed: int
    status: str
    session: DurableSession


async def run_process(journal: Journal, world: World, seed: int, task: str = TASK,
                      die_after: str = "", snapshot_every: int = 0,
                      die_inside: str = "") -> Process:
    """Runs the session for task until it finishes, or until the tool named die_after
    has a recorded result, when the process dies with the next model call in flight.
    With die_inside, the process dies inside the named tool, after the tool has changed
    the world and before the result returns to the session."""
    system = await ActorSystem().start()
    ended = asyncio.Event()
    model, titler, tools = Model(seed), Titler(seed), Tools(world, die_inside, ended.set)
    refs = [system.spawn(lambda a=actor: a, name)
            for actor, name in ((model, "model"), (titler, "titler"), (tools, "tools"))]
    session = DurableSession(task, journal, *refs, snapshot_every=snapshot_every)

    def watch(event_task: str, kind: str, payload: dict) -> None:
        if event_task == task and (kind == "final" or payload.get("name") == die_after):
            ended.set()

    journal.watchers.append(watch)
    ref = system.spawn(lambda: session, task)
    ref.tell(RunTask(TICKET))
    await asyncio.wait_for(ended.wait(), timeout=10.0)
    journal.watchers.remove(watch)
    await system.shutdown()
    return Process(model.calls, session.replayed, session.state.status, session)
