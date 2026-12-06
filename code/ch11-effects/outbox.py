"""An outbox in the session database, an inbox in the tracker, and a crash.

    python outbox.py           the tracker keeps an inbox of processed keys
    python outbox.py plain     the tracker keeps no inbox
"""
from __future__ import annotations

import asyncio
import json
import sqlite3
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path

from tools import Crash


@contextmanager
def transaction(db: sqlite3.Connection):
    db.execute("BEGIN IMMEDIATE")
    try:
        yield db
    except BaseException:
        db.execute("ROLLBACK")
        raise
    db.execute("COMMIT")


def decide(db: sqlite3.Connection, task: str, reply: dict) -> None:
    """Journals a model reply and queues the effects it asks for, at once."""
    with transaction(db):
        db.execute("INSERT INTO events (task, kind, payload)"
                   " VALUES (?, 'model_reply', ?)", (task, json.dumps(reply)))
        for call in reply["tool_calls"]:
            db.execute("INSERT OR IGNORE INTO outbox (key, tool, input)"
                       " VALUES (?, ?, ?)", (f"{task}/{call['name']}",
                                             call["name"],
                                             json.dumps(call["input"])))


async def relay(db: sqlite3.Connection, tools: dict, crash: bool = False):
    """Sends the queued commands not yet marked sent, oldest first."""
    queued = db.execute("SELECT key, tool, input FROM outbox"
                        " WHERE sent = 0 ORDER BY rowid").fetchall()
    for key, tool, arguments in queued:
        await tools[tool](json.loads(arguments), key)
        print(f"relay: sent {key}")
        if crash:
            raise Crash(f"died before marking {key} sent")
        with transaction(db):
            db.execute("UPDATE outbox SET sent = 1 WHERE key = ?", (key,))


class InboxTracker:
    """A tracker that adds a comment and records the key in one transaction."""

    def __init__(self, inbox: bool = True):
        self.db = sqlite3.connect(":memory:", isolation_level=None)
        self.db.execute("CREATE TABLE comments (ticket TEXT, text TEXT)")
        self.db.execute("CREATE TABLE inbox"
                        " (key TEXT PRIMARY KEY, result TEXT)")
        self.inbox = inbox

    async def comment(self, arguments: dict, key: str) -> str:
        ticket = key.split("/")[0]
        with transaction(self.db):
            row = self.db.execute("SELECT result FROM inbox WHERE key = ?",
                                  (key,)).fetchone()
            if row and self.inbox:
                print(f"tracker: {key} is in the inbox, so no new comment")
                return row[0]
            self.db.execute("INSERT INTO comments VALUES (?, ?)",
                            (ticket, arguments["text"]))
            result = f"Posted a comment on {ticket}."
            self.db.execute("INSERT OR REPLACE INTO inbox VALUES (?, ?)",
                            (key, result))
        print(f"tracker: {result}")
        return result


async def main(inbox: bool) -> None:
    with tempfile.TemporaryDirectory() as state:
        db = sqlite3.connect(Path(state) / "session.db", isolation_level=None)
        db.execute("CREATE TABLE events (seq INTEGER PRIMARY KEY, task TEXT,"
                   " kind TEXT, payload TEXT)")
        db.execute("CREATE TABLE outbox (key TEXT PRIMARY KEY, tool TEXT,"
                   " input TEXT, sent INTEGER DEFAULT 0)")
        text = "Added a null guard to load_user in auth.py. The tests pass."
        call = {"id": "call_8_1", "name": "comment_on_ticket",
                "input": {"text": text}}
        decide(db, "TICKET-42", {"text": "I will report back on the ticket.",
                                 "tool_calls": [call]})
        print("session: journaled call_8_1 and queued the comment")
        tracker = InboxTracker(inbox)
        tools = {"comment_on_ticket": tracker.comment}
        try:
            await relay(db, tools, crash=True)
        except Crash as error:
            print(f"relay: crashed, {error}")
        await relay(db, tools)  # the restarted relay finds the command queued
        count = tracker.db.execute("SELECT COUNT(*) FROM comments").fetchone()
        print(f"tracker: TICKET-42 has {count[0]} comment(s)")


asyncio.run(main(sys.argv[1:] != ["plain"]))
