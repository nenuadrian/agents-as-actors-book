"""The reviewer of TICKET-42, granted a narrowed read_file and run_tests, before and after a revocation.

The plan stands in for a reviewer model that reads more than it was shown and then tries to deploy.
"""
from __future__ import annotations

import asyncio
import tempfile
import time
from pathlib import Path

from capabilities import Caretaker, Revoke, under
from kernel import ActorSystem
from session import RunTask, Session
from ticket import spawn_tools, ticket_tools
from workspace import FIXED_AUTH, seed_repository

REVIEW = (("read_file", {"path": "auth.py"}),
          ("read_file", {"path": ".env"}),
          ("run_tests", {}),
          ("deploy_to_staging", {"note": "looks good, shipping it"}))


async def main() -> None:
    root = Path(tempfile.mkdtemp(prefix="ch06-grants-"))
    seed_repository(root)
    (root / "auth.py").write_text(FIXED_AUTH)  # the coder's patch, under review
    log, clock = [], time.monotonic()
    system = await ActorSystem().start()
    refs = spawn_tools(system, ticket_tools(root))

    narrowed = under("auth.py", "test_auth.py")
    reading = system.spawn(lambda: Caretaker(refs["read_file"], narrowed),
                           "reviewer-read_file")  # <1>
    granted = {"read_file": reading, "run_tests": refs["run_tests"]}  # <2>
    reviewer = system.spawn(lambda: Session("reviewer", granted, log, clock),
                            "reviewer")
    reviewer.tell(RunTask(REVIEW))
    await asyncio.sleep(1.0)
    reading.tell(Revoke())  # <3>
    reviewer.tell(RunTask((("read_file", {"path": "auth.py"}),)))
    await asyncio.sleep(0.2)
    await system.shutdown()
    print("\n".join(line[24:] for line in log if " done" not in line))


asyncio.run(main())
