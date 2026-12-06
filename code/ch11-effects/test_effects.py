"""A fault test at the effect boundary, on the kernel with restarts.

    python test_effects.py      or      pytest test_effects.py
"""
from __future__ import annotations

import asyncio

from ledger import EffectLedger
from services import Staging, Tracker
from supervised import RestartingSystem
from ticket import ticket_tools
from tools import Invoke, ToolActor, ToolCall

TEXT = {"text": "Added a null guard to load_user in auth.py."}


async def comments_after_crash(scope: str) -> int:
    staging, tracker, ledger = Staging(), Tracker(), EffectLedger()
    faults = iter(["crash"])
    tracker.fault = lambda: next(faults, "ok")  # one crash, after the change
    system = await RestartingSystem(log=lambda line: None).start()
    tool = ticket_tools("TICKET-42", staging, tracker, scope)
    actor = system.spawn(lambda: ToolActor(tool["comment_on_ticket"], ledger),
                         "comment_on_ticket")
    for call_id in ("call_7_1", "call_8_1"):  # asked again after the error
        call = ToolCall(call_id, "comment_on_ticket", TEXT)
        try:
            outcome = await actor.ask(Invoke(call, "TICKET-42"), timeout=1.0)
        except Exception:
            continue  # the actor crashed, so the ask failed
        if not outcome.is_error:
            break
    await system.shutdown()
    return len(tracker.comments)


def test_a_task_key_survives_a_new_call_id() -> None:
    assert asyncio.run(comments_after_crash("task")) == 1


def test_a_call_key_does_not() -> None:
    assert asyncio.run(comments_after_crash("call")) == 2


if __name__ == "__main__":
    test_a_task_key_survives_a_new_call_id()
    test_a_call_key_does_not()
    print("2 tests passed")
