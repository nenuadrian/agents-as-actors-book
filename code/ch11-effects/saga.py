"""The last two steps of the ticket as a saga, which undoes the deployment
when the tracker refuses the comment."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Awaitable, Callable

from ledger import EffectLedger
from services import Staging, Tracker
from ticket import ticket_tools
from tools import ToolError, Unresolved


@dataclass(frozen=True)
class Step:
    tool: str
    arguments: dict
    undo: Callable[[], Awaitable[str]] | None = None  # None for the pivot


async def run_saga(task: str, steps: list[Step], tools: dict,
                   ledger: EffectLedger, log: list[str]) -> str:
    assert all(step.undo for step in steps[:-1]), "the pivot comes last"
    done: list[Step] = []
    for step in steps:
        try:
            key = f"{task}/{step.tool}"
            await ledger.run(key, tools[step.tool], step.arguments)
        except Unresolved:
            log.append(f"{step.tool} unknown")
            return "held for a person"  # the pivot may have happened
        except ToolError:
            log.append(f"{step.tool} refused")
            for earlier in reversed(done):
                try:
                    await earlier.undo()
                    log.append(f"{earlier.tool} undone")
                except ToolError as error:
                    log.append(f"undo refused, {error}")
                    return "held for a person"
            return "compensated"
        log.append(f"{step.tool} done")
        done.append(step)
    return "committed"


async def main() -> None:
    task, text = "TICKET-42", "Added a null guard to load_user in auth.py."
    cases = {"ticket open": ("ok", False, True),
             "ticket locked": ("ok", True, True),
             "reply lost": ("ack_lost", False, True),
             "reply lost, no lookup": ("ack_lost", False, False)}
    for case, (fault, locked, lookups) in cases.items():
        staging, tracker, log = Staging(), Tracker(), []
        faults = iter(["ok", fault, "ok"])
        staging.fault = tracker.fault = lambda: next(faults)
        if locked:
            tracker.locked.add(task)
        tools = ticket_tools(task, staging, tracker, "task", lookups)
        steps = [Step("deploy_to_staging", {"note": "Null guard"},
                      undo=lambda: staging.roll_back("v41", f"{task}-fix")),
                 Step("comment_on_ticket", {"text": text})]
        result = await run_saga(task, steps, tools, EffectLedger(), log)
        print(f"{case}: {result}, staging {staging.version}, "
              f"comments {len(tracker.comments)}")
        print("  " + ", ".join(log))


asyncio.run(main())
