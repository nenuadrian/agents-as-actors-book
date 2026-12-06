"""A fault-injection campaign over the two effects of the ticket agent.

Tasks draw faults from seeded streams of their own, so all strategies meet
the faults in one order. run_task stands in for the session and the model,
and it catches a Crash that escapes the tool, as the session sees the ask
fail when a tool actor dies. One ledger serves all tasks of a strategy, as
the journal of the runtime does.

    python campaign.py              10,000 tasks under seed 11
    python campaign.py 2000 7       2,000 tasks under seed 7
"""
from __future__ import annotations

import asyncio
import random
import sys
from collections import Counter

from ledger import EffectLedger
from services import Staging, Tracker
from ticket import ticket_tools
from tools import Crash, ToolCall, ToolOutcome, invoke

P_LOST, P_ACK, P_CRASH, P_AGAIN = 0.02, 0.10, 0.05, 0.02
TEXT = "Added a null guard to load_user in auth.py. The tests pass."

STRATEGIES = {  # name: (key scope, lookup)
    "retry, no key": ("none", "real"),
    "key per call": ("call", "real"),
    "key per task, blind retry": ("task", "says no"),
    "key per task, no lookup": ("task", "none"),
    "key per task, lookup": ("task", "real"),
}


async def says_no(key: str) -> None:
    return None  # a lookup that reports the change as absent


def fault_stream(rng: random.Random):
    def draw() -> str:
        x = rng.random()
        if x < P_LOST:
            return "request_lost"
        if x < P_LOST + P_ACK:
            return "ack_lost"
        return "crash" if x < P_LOST + P_ACK + P_CRASH else "ok"
    return draw


async def run_task(task: str, tools: dict, ledger: EffectLedger,
                   again: bool) -> None:
    """The last two steps of the coder, with a model that tries again."""
    ids = iter(range(1, 100))

    async def call(name: str, **arguments) -> bool:
        for _ in range(2):  # the model gives up after two errors
            c = ToolCall(f"call_{next(ids)}", name, arguments)
            try:
                outcome = await invoke(tools[name], ledger, task, c)
            except Crash:
                outcome = ToolOutcome(c.id, f"{name} crashed", True)
            if not outcome.is_error:
                return True
        return False

    if not await call("deploy_to_staging", note="Null guard for load_user"):
        return
    if await call("comment_on_ticket", text=TEXT) and again:
        await call("comment_on_ticket", text=TEXT)  # asked again after success


async def campaign(scope: str, lookup: str, tasks: int, seed: int) -> Counter:
    ledger, totals = EffectLedger(), Counter()
    for i in range(tasks):
        task, rng = f"TICKET-{42 + i}", random.Random(seed * 1_000_003 + i)
        again = rng.random() < P_AGAIN  # drawn first, so strategies agree
        staging, tracker = Staging(), Tracker()
        staging.fault = tracker.fault = fault_stream(rng)
        tools = ticket_tools(task, staging, tracker, scope, lookup != "none")
        if lookup == "says no":
            for tool in tools.values():
                tool.lookup = says_no
        await run_task(task, tools, ledger, again)
        totals["+deploys"] += max(staging.deploy_count - 1, 0)
        totals["+comments"] += max(len(tracker.comments) - 1, 0)
        totals["no comment"] += not tracker.comments
    totals["unsettled"] = len(ledger.unsettled())
    return totals


async def main(tasks: int, seed: int) -> None:
    print(f"{tasks:,} tasks, seed {seed}, P(lost, ack lost, crash, again) = "
          f"{P_LOST}, {P_ACK}, {P_CRASH}, {P_AGAIN}\n")
    columns = ("+deploys", "+comments", "no comment", "unsettled")
    print(f"{'strategy':<26}" + "".join(f"{c:>12}" for c in columns))
    for name, (scope, lookup) in STRATEGIES.items():
        totals = await campaign(scope, lookup, tasks, seed)
        cells = [f"{totals[c]:,}" for c in columns]
        if scope == "none":
            cells[-1] = "-"  # no ledger
        print(f"{name:<26}" + "".join(f"{cell:>12}" for cell in cells))


if __name__ == "__main__":
    args = [int(a) for a in sys.argv[1:]]
    asyncio.run(main(*(args + [10_000, 11][len(args):])))
