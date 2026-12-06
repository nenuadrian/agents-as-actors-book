"""Recording a long session with snapshots and compaction, and recovering it."""
from __future__ import annotations

import random
from dataclasses import asdict

from journal import Journal
from state import VERSIONS, SessionState
from upcast import upcast
from world import TICKET


def long_session(journal: Journal, task: str, steps: int, snapshot_every: int = 0,
                 compact_every: int = 0, seed: int = 0) -> SessionState:
    """Records a session of steps model replies and tool results, with seeded sizes."""
    rng, state = random.Random(seed), SessionState()

    def record(kind: str, payload: dict) -> None:
        seq = journal.append(task, kind, payload, VERSIONS.get(kind, 1))
        state.apply(kind, payload)
        if snapshot_every and state.events % snapshot_every == 0:
            journal.save_snapshot(task, seq, asdict(state))

    record("task", {"text": TICKET, "behavior": "ticket@1"})
    for step in range(1, steps + 1):
        call = {"id": f"call-{step}", "name": "read_file", "input": {"path": f"src/m{step}.py"}}
        thinking = {"type": "thinking", "thinking": "t" * rng.randint(400, 1200), "signature": "s"}
        record("model_reply", {"text": "", "tool_calls": [call], "raw": [thinking],
                               "model": "main-2026-11",
                               "usage": {"input_tokens": 0, "output_tokens": rng.randint(40, 160)}})
        record("tool_result", {"id": call["id"], "name": "read_file",
                               "content": "c" * rng.randint(500, 4000)})
        if compact_every and step % compact_every == 0:
            upto = len(state.transcript) - 6  # keeps the last three model turns
            record("compacted", {"upto": upto, "summary": "s" * 800})
    return state


def recover(journal: Journal, task: str) -> tuple[SessionState, int, int]:
    """Rebuilds the state from the latest snapshot and the events after it."""
    journal.bytes_read = 0
    after, saved = journal.latest_snapshot(task)
    state = SessionState(**saved) if saved else SessionState()
    events = journal.events(task, after)
    for seq, kind, v, payload in events:
        state.apply(kind, upcast(kind, v, payload))
    return state, len(events), journal.bytes_read
