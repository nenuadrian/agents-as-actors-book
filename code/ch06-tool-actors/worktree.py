"""A git worktree per child agent, so that children editing code in parallel edit separate checkouts.

The worktrees share the object store of the repository, and the parent commits for a child, since a
sandboxed child may write in the worktree and not in the shared .git directory. Commits use a fixed
author and date, which makes the hashes repeat from run to run.
"""
from __future__ import annotations

import asyncio
import os
from pathlib import Path

FIXED = {"GIT_AUTHOR_NAME": "ticket agent", "GIT_AUTHOR_EMAIL": "agent@example.com",
         "GIT_COMMITTER_NAME": "ticket agent", "GIT_COMMITTER_EMAIL": "agent@example.com",
         "GIT_AUTHOR_DATE": "2026-12-05T12:00:00Z", "GIT_COMMITTER_DATE": "2026-12-05T12:00:00Z"}


async def git(*args: str, cwd: Path) -> str:
    process = await asyncio.create_subprocess_exec(
        "git", *args, cwd=cwd, env={**os.environ, **FIXED},
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
    output, _ = await process.communicate()
    if process.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed, {output.decode().strip()}")
    return output.decode()


class Worktrees:
    """Adds a worktree on a new branch for a child and removes it afterward."""

    def __init__(self, repository: Path):
        self.repository = Path(repository).resolve()
        self.root = self.repository.parent / f"{self.repository.name}-worktrees"

    async def add(self, child: str) -> Path:
        path = self.root / child
        branch = f"agent/{child}"
        await git("worktree", "add", "-q", "-b", branch, str(path), "HEAD",
                  cwd=self.repository)  # <1>
        return path

    async def commit(self, child: str, message: str) -> str:
        path = self.root / child
        await git("add", "-A", cwd=path)  # <2>
        await git("commit", "-q", "-m", message, cwd=path)
        return (await git("rev-parse", "--short", "HEAD", cwd=path)).strip()

    async def remove(self, child: str, keep_branch: bool = False) -> None:
        await git("worktree", "remove", "--force", str(self.root / child),
                  cwd=self.repository)  # <3>
        if not keep_branch:
            await git("branch", "-D", f"agent/{child}", cwd=self.repository)
