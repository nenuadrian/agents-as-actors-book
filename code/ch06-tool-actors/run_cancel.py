"""Cancels a hanging run_tests call and counts the test processes left running afterward.

The test in the workspace starts a helper process and then hangs, as a test that starts a server
and waits for it might. We end the call three ways, by the caller giving up, by the tool timeout,
and by the caller giving up against a sandbox that kills the direct child instead of the group.
"""
from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import tempfile
from contextlib import suppress
from pathlib import Path

from kernel import ActorSystem
from sandbox import Sandbox, SandboxResult
from tools import Invoke, ToolActor
from workspace import seed_repository, workspace_tools

HANGING_TEST = '''import os, subprocess, sys, time, unittest


class HangTest(unittest.TestCase):
    def test_waits_for_a_helper(self):
        helper = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
        with open("pids.txt", "w") as out:
            out.write(f"{os.getpid()} {helper.pid}")
        time.sleep(60)
'''


class ChildOnlySandbox(Sandbox):
    """Kills the direct child on cancel and leaves the rest of the group running."""

    async def run(self, argv: list[str]) -> SandboxResult:
        process = await asyncio.create_subprocess_exec(
            *self.command(argv), cwd=self.workspace, env=self.environment(),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
            start_new_session=True)
        try:
            output, _ = await process.communicate()
        except asyncio.CancelledError:
            with suppress(ProcessLookupError):
                process.kill()
            await process.wait()
            raise
        return SandboxResult(process.returncode, output.decode(errors="replace"))


def alive(pid: int) -> bool:
    state = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True)
    return bool(state.stdout.strip()) and not state.stdout.strip().startswith("Z")


async def trial(label: str, sandbox_class, tool_timeout: float, ask_timeout: float | None) -> None:
    root = Path(tempfile.mkdtemp(prefix="ch06-cancel-"))
    seed_repository(root)
    (root / "test_hang.py").write_text(HANGING_TEST)
    tool = workspace_tools(root, sandbox_class(root))["run_tests"]
    tool.timeout = tool_timeout
    system = await ActorSystem().start()
    run_tests = system.spawn(lambda: ToolActor(tool), "run_tests")
    try:
        outcome = await run_tests.ask(Invoke("c1", {}), timeout=ask_timeout)
        ending = outcome.content
    except asyncio.TimeoutError:
        ending = f"the caller gave up after {ask_timeout:g}s"
    await asyncio.sleep(0.5)
    pids = [int(pid) for pid in (root / "pids.txt").read_text().split()]
    left = sum(alive(pid) for pid in pids)
    print(f"{label:<11} {ending:<38} {left} of {len(pids)} processes still running")
    for pid in pids:
        with suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)
    await asyncio.sleep(0.2)  # lets the pipes of the killed helper close
    await system.shutdown()


async def main() -> None:
    await trial("killpg", Sandbox, tool_timeout=60.0, ask_timeout=1.0)
    await trial("killpg", Sandbox, tool_timeout=1.0, ask_timeout=None)
    await trial("kill child", ChildOnlySandbox, tool_timeout=60.0, ask_timeout=1.0)


asyncio.run(main())
