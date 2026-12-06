"""Two child agents of TICKET-42 try different patches at once, in separate worktrees and sandboxes.

The parent commits for both children, merges the branch whose tests pass and removes the worktrees.
The repository ignores .env, so the untracked token is not in either checkout.
"""
from __future__ import annotations

import asyncio
import tempfile
import time
from pathlib import Path

from kernel import ActorSystem
from session import RunTask, Session
from tools import ToolActor
from workspace import FIXED_AUTH, seed_repository, workspace_tools
from worktree import Worktrees, git

WRONG_AUTH = FIXED_AUTH.replace("    if user is None:\n        return None\n", "").replace(
    "return user.name", 'return user.name if user else ""')


async def main() -> None:
    base = Path(tempfile.mkdtemp(prefix="ch06-worktrees-")).resolve()
    repository = base / "repo"
    seed_repository(repository)
    (repository / ".gitignore").write_text(".env\n__pycache__/\n")
    await git("init", "-q", "-b", "main", cwd=repository)
    await git("add", "-A", cwd=repository)
    await git("commit", "-q", "-m", "TICKET-42 starting point", cwd=repository)

    log, clock = [], time.monotonic()
    system = await ActorSystem().start()
    worktrees = Worktrees(repository)
    patches = {"fix-a": FIXED_AUTH, "fix-b": WRONG_AUTH}
    for child, patch in patches.items():
        checkout = await worktrees.add(child)
        granted = {name: system.spawn(lambda tool=tool: ToolActor(tool), f"{child}-{name}")
                   for name, tool in workspace_tools(checkout).items()}
        session = system.spawn(lambda child=child, granted=granted: Session(child, granted, log, clock),
                               child)
        session.tell(RunTask((("read_file", {"path": ".env"}),
                              ("write_file", {"path": "auth.py", "content": patch}),
                              ("run_tests", {}))))
    while sum(line.endswith("done") for line in log) < len(patches):
        await asyncio.sleep(0.05)
    print("\n".join(line[7:] for line in log if not line.endswith("done")))

    for child in patches:
        await worktrees.commit(child, f"TICKET-42 patch from {child}")
    listing = await git("worktree", "list", cwd=repository)
    print("\n" + listing.replace(str(base) + "/", "").rstrip())
    await git("merge", "-q", "--ff-only", "agent/fix-a", cwd=repository)
    for child in patches:
        await worktrees.remove(child)
    print("\n" + (await git("log", "--oneline", "main", cwd=repository)).rstrip())
    print((await git("worktree", "list", cwd=repository)).replace(str(base) + "/", "").rstrip())
    await system.shutdown()


asyncio.run(main())
