"""Sandboxed processes for tools that run code the agent wrote, cut down from the companion runtime.

A command runs in a separate process group with a scrubbed environment and limits on CPU time, file
size and open files. On macOS it also runs under sandbox-exec with a profile that denies the network
and allows writes in the workspace and a scratch directory, and on Linux under bwrap with the
network unshared, when bwrap is installed. The level "limits" keeps the limits and drops the profile.
"""
from __future__ import annotations

import asyncio
import os
import shutil
import signal
import sys
import tempfile
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path

PROFILE = """(version 1)
(allow default)
(deny network*)
(deny file-write*)
(allow file-write* (subpath "{workspace}") (subpath "{scratch}")
                   (literal "/dev/null"))
"""


@dataclass(frozen=True)
class SandboxResult:
    code: int
    output: str


def best_level() -> str:
    if sys.platform == "darwin" and shutil.which("sandbox-exec"):
        return "sandbox-exec"
    if sys.platform.startswith("linux") and shutil.which("bwrap"):
        return "bwrap"
    return "limits"


class Sandbox:
    def __init__(self, workspace: Path, level: str | None = None, cpu_seconds: int = 30):
        self.workspace = Path(workspace).resolve()
        self.scratch = Path(tempfile.mkdtemp(prefix="ch06-sandbox-")).resolve()
        self.level = level or best_level()
        self.cpu_seconds = cpu_seconds

    def command(self, argv: list[str]) -> list[str]:
        here, scratch = str(self.workspace), str(self.scratch)
        if self.level == "sandbox-exec":
            profile = PROFILE.format(workspace=here, scratch=scratch)
            return ["sandbox-exec", "-p", profile, *argv]
        if self.level == "bwrap":
            return ["bwrap", "--ro-bind", "/", "/", "--dev", "/dev",
                    "--proc", "/proc", "--bind", here, here,
                    "--bind", scratch, scratch, "--unshare-net",
                    "--die-with-parent", "--chdir", here, *argv]
        return list(argv)

    def environment(self) -> dict[str, str]:
        keep = {name: os.environ[name] for name in ("PATH", "LANG")
                if name in os.environ}
        return {**keep, "HOME": str(self.workspace),
                "TMPDIR": str(self.scratch), "PYTHONDONTWRITEBYTECODE": "1"}

    def limit(self) -> None:
        import resource

        limits = ((resource.RLIMIT_CPU, self.cpu_seconds),
                  (resource.RLIMIT_FSIZE, 10_000_000),
                  (resource.RLIMIT_NOFILE, 256))
        for kind, value in limits:
            with suppress(ValueError, OSError):
                resource.setrlimit(kind, (value, value))

    async def run(self, argv: list[str]) -> SandboxResult:
        process = await asyncio.create_subprocess_exec(
            *self.command(argv), cwd=self.workspace,  # <1>
            env=self.environment(), stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
            start_new_session=True, preexec_fn=self.limit)  # <2>
        try:
            output, _ = await process.communicate()
        except asyncio.CancelledError:  # <3>
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)  # <4>
            await process.wait()
            raise
        text = output.decode(errors="replace")
        return SandboxResult(process.returncode, text)
