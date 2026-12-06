"""The effect ledger, cut down from agent/effects.py and agent/journal.py."""
from __future__ import annotations

import sqlite3

from tools import OutcomeUnknown, Tool, Unresolved


class EffectLedger:
    """Records effects by key as pending, confirmed or unknown, in SQLite."""

    def __init__(self, path: str = ":memory:", max_attempts: int = 3):
        self.db = sqlite3.connect(path, isolation_level=None)
        self.db.execute("CREATE TABLE IF NOT EXISTS effects"
                        " (key TEXT PRIMARY KEY, status TEXT, result TEXT)")
        self.max_attempts = max_attempts

    def status(self, key: str) -> tuple[str | None, str | None]:
        row = self.db.execute("SELECT status, result FROM effects"
                              " WHERE key = ?", (key,)).fetchone()
        return row or (None, None)

    def record(self, key: str, status: str, result: str | None = None) -> None:
        self.db.execute("INSERT OR REPLACE INTO effects VALUES (?, ?, ?)",
                        (key, status, result))

    def unsettled(self) -> list[tuple[str, str]]:
        return self.db.execute("SELECT key, status FROM effects"
                               " WHERE status != 'confirmed'").fetchall()

    async def run(self, key: str, tool: Tool, arguments: dict) -> str:
        status, result = self.status(key)
        if status == "confirmed":
            return result
        if status is not None:  # pending or unknown, from an earlier attempt
            found = await self.lookup(key, tool)
            if found is not None:
                return self.confirm(key, found)
        for _ in range(self.max_attempts):
            self.record(key, "pending")
            try:
                result = await tool.run(arguments, key)
            except OutcomeUnknown:
                self.record(key, "unknown")
                found = await self.lookup(key, tool)
                if found is not None:
                    return self.confirm(key, found)
                continue
            return self.confirm(key, result)
        tries = self.max_attempts
        raise Unresolved(f"{key} is still unknown after {tries} tries")

    async def lookup(self, key: str, tool: Tool) -> str | None:
        if tool.lookup is None:
            raise Unresolved(f"{key} may have happened, and {tool.name} has"
                             " no lookup, so a person checks it")
        return await tool.lookup(key)

    def confirm(self, key: str, result: str) -> str:
        self.record(key, "confirmed", result)
        return result
