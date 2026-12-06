"""The journal of Chapter 10, an append-only log of events per task in SQLite."""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Callable


class Journal:
    """The events of a task, in the order the session recorded them."""

    def __init__(self, path: str | Path):
        self.db = sqlite3.connect(str(path), isolation_level=None)  # autocommit
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("CREATE TABLE IF NOT EXISTS events (seq INTEGER PRIMARY KEY AUTOINCREMENT,"
                        " task TEXT NOT NULL, kind TEXT NOT NULL, v INTEGER NOT NULL,"
                        " payload TEXT NOT NULL)")
        self.db.execute("CREATE TABLE IF NOT EXISTS snapshots (task TEXT NOT NULL,"
                        " seq INTEGER NOT NULL, state TEXT NOT NULL, PRIMARY KEY (task, seq))")
        self.watchers: list[Callable[[str, str, dict], None]] = []
        self.bytes_read = 0

    def append(self, task: str, kind: str, payload: dict, v: int = 1) -> int:
        cursor = self.db.execute(
            "INSERT INTO events (task, kind, v, payload) VALUES (?, ?, ?, ?)",
            (task, kind, v, json.dumps(payload)))
        for watch in self.watchers:
            watch(task, kind, payload)
        return cursor.lastrowid

    def events(self, task: str, after: int = 0) -> list[tuple[int, str, int, dict]]:
        rows = self.db.execute("SELECT seq, kind, v, payload FROM events"
                               " WHERE task = ? AND seq > ? ORDER BY seq", (task, after))
        events = []
        for seq, kind, v, payload in rows:
            self.bytes_read += len(payload)
            events.append((seq, kind, v, json.loads(payload)))
        return events

    def save_snapshot(self, task: str, seq: int, state: dict) -> None:
        self.db.execute("INSERT OR REPLACE INTO snapshots VALUES (?, ?, ?)",
                        (task, seq, json.dumps(state)))

    def latest_snapshot(self, task: str) -> tuple[int, dict | None]:
        row = self.db.execute("SELECT seq, state FROM snapshots WHERE task = ?"
                              " ORDER BY seq DESC LIMIT 1", (task,)).fetchone()
        if row is None:
            return 0, None
        self.bytes_read += len(row[1])
        return row[0], json.loads(row[1])

    def fork(self, task: str, new_task: str, upto: int) -> None:
        """Starts new_task with the events of task up to and including seq upto."""
        self.append(new_task, "forked", {"from": task, "upto": upto})
        for seq, kind, v, payload in self.events(task):
            if seq > upto:
                break
            self.append(new_task, kind, payload, v)

    def close(self) -> None:
        self.db.close()
