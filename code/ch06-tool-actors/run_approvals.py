"""Two tickets that need approval, one started by a person who answers and one by a person who is away.

Times are scaled down, with one second standing in for ten minutes, and the approval timeout is one
second. The log shows TICKET-43 answering a Status question while it waits, the call denied when
nobody answers, a late answer refused, and an answer from the wrong person refused.
"""
from __future__ import annotations

import asyncio
import tempfile
import time
from pathlib import Path

from approvals import Decide
from kernel import ActorSystem
from people import spawn_people
from session import RunTask, Session, Status
from ticket import grant, spawn_tools, ticket_tools
from workspace import FIXED_AUTH, seed_repository


async def main() -> None:
    root = Path(tempfile.mkdtemp(prefix="ch06-approvals-"))
    seed_repository(root)
    log, audit, clock = [], [], time.monotonic()
    system = await ActorSystem().start()
    refs = spawn_tools(system, ticket_tools(root))
    approvals = spawn_people(system, {"maria": 0.3, "sam": None}, log, clock)
    names = ("read_file", "write_file", "run_tests", "deploy_to_staging", "comment_on_ticket")

    def session(task: str, started_by: str):
        tools = grant(system, task, refs, names, audit, approvals, started_by, approval_timeout=1.0)
        return system.spawn(lambda: Session(task, tools, log, clock), task)

    t42, t43 = session("TICKET-42", "maria"), session("TICKET-43", "sam")
    t42.tell(RunTask((("read_file", {"path": "auth.py"}),
                      ("write_file", {"path": "auth.py", "content": FIXED_AUTH}),
                      ("deploy_to_staging", {"note": "None guard"}),
                      ("comment_on_ticket", {"text": "Fixed and deployed to staging."}))))
    t43.tell(RunTask((("deploy_to_staging", {"note": "docs"}),
                      ("comment_on_ticket", {"text": "Deployed."}))))
    await asyncio.sleep(0.5)
    log.append(f"{time.monotonic() - clock:4.1f}s  {'TICKET-43':<16} status "
               f"{await t43.ask(Status(), 0.1)}")
    answer = await approvals.ask(Decide("TICKET-43", "c1", True, "ben"), timeout=0.1)
    log.append(f"{time.monotonic() - clock:4.1f}s  {'ben':<16} approves TICKET-43 c1, {answer}")
    await asyncio.sleep(2.5)
    answer = await approvals.ask(Decide("TICKET-43", "c1", True, "sam"), timeout=0.1)
    log.append(f"{time.monotonic() - clock:4.1f}s  {'sam':<16} approves TICKET-43 c1, {answer}")
    await system.shutdown()
    print("\n".join(log))


asyncio.run(main())
