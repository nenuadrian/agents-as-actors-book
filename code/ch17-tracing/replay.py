"""Debugs seed 13 of the call-key campaign, which posted two comments on TICKET-42.

The program runs the seed and keeps the journal, prints the end of the journal
as a timeline, rebuilds the session as the model saw it before the second
comment, and forks the run from the first comment call into a runtime with task
keys and lookups, under the fault that caused the duplicate.
"""
from __future__ import annotations

import asyncio
import sqlite3
import tempfile
import textwrap
from collections import Counter
from pathlib import Path

from agents_as_actors import Runtime, RuntimeConfig
from agents_as_actors.agent import AgentSession, Journal
from agents_as_actors.examples.ticket import TicketAgent
from agents_as_actors.sim import VirtualTimeLoop

from slis import CallKeys, play

TASK = "TICKET-42"


class Replayed(AgentSession):
    """A session rebuilt from the journal, outside the actor system."""

    def __init__(self, journal: Journal, task: str):
        super().__init__(None, journal, task)
        self.transcript, self.decisions, self.queued_steers = [], {}, []
        self.task_text = self.tainted = self.unread = self.source = self.final = ""
        self.status, self.step, self.tokens, self.compactions = "new", 0, 0, 0

    def replay(self, until=lambda kind, payload: False) -> int:
        """Applies journal events in order with the session code, up to a stop."""
        for seq, (kind, payload) in enumerate(self.journal.events(self.task_id), 1):
            if until(kind, payload):
                return seq - 1
            self._apply(kind, payload)
        return seq


def timeline(journal: Journal, start: int) -> None:
    events = journal.events(TASK)
    kinds = Counter(kind for kind, _ in events[:start - 1])
    counts = ", ".join(f"{count} {kind}" for kind, count in kinds.items())
    print(f"  1-{start - 1} {counts}")
    for seq, (kind, payload) in enumerate(events[start - 1:], start):
        if kind == "model_reply":
            calls = ", ".join(f"{call['id']} {call['name']}"
                              for call in payload["tool_calls"])
            print(f"  {seq:>4} model_reply   {calls or 'no tool call'}")
        elif kind == "tool_result":
            first = payload["content"].strip().splitlines()[0][:56]
            error = "error, " if payload["is_error"] else ""
            print(f"  {seq:>4} tool_result   {error}{first}")
        else:
            print(f"  {seq:>4} {kind}")


def calls_to(name: str):
    return lambda kind, payload: kind == "model_reply" and any(
        call["name"] == name for call in payload["tool_calls"])


async def fork(source: Path, upto: int, target: Path) -> tuple[int, int, str]:
    """Copies the first events of the task to a fresh state and resumes it there."""
    target.mkdir()
    journal = Journal(target / "journal.db")
    for kind, payload in Journal(source / "journal.db").events(TASK)[:upto]:
        journal.append(TASK, kind, payload)
    journal.close()
    config = RuntimeConfig(target, model="scripted", latency=(0.5, 4.0), seed=13,
                           tests="in-process")
    runtime = await Runtime(TicketAgent(), config).start()
    runtime.app.tracker.lose_next_ack = True  # the fault that hit the original run
    await runtime.resume()
    finished = await runtime.wait(TASK, timeout=600)
    calls = runtime.main_model.calls
    comments = runtime.app.effects(TASK)["ticket comments"]
    await runtime.stop()
    return calls, comments, finished.data["status"]


def main() -> None:
    with tempfile.TemporaryDirectory() as folder:
        state = Path(folder) / "run"
        state.mkdir()
        with asyncio.Runner(loop_factory=VirtualTimeLoop) as runner:
            run = runner.run(play(13, CallKeys(), state, faults=3))
        print(f"seed 13: {run.status}, {run.effects}")
        journal = Journal(state / "journal.db")
        print(f"journal of {TASK}:")
        timeline(journal, start=13)
        print("effect ledger:")
        rows = sqlite3.connect(state / "journal.db").execute(
            "SELECT key, status FROM effects ORDER BY updated")
        for key, status in rows:
            print(f"  {key:<34} {status}")

        first = Replayed(journal, TASK)
        upto = first.replay(until=calls_to("comment_on_ticket")) + 1
        second = Replayed(journal, TASK)
        second.replay(until=lambda kind, payload:
                      kind == "model_reply" and second.step > first.step)
        print(f"what the model read before step {second.step}:")
        said, results = second.transcript[-2], second.transcript[-1]["results"]
        print(f"  agent: {said['text']}")
        for result in results:
            print(textwrap.fill(f"{result['id']}: {result['content']}", 80,
                                initial_indent="  ", subsequent_indent="    "))

        with asyncio.Runner(loop_factory=VirtualTimeLoop) as runner:
            calls, comments, status = runner.run(
                fork(state, upto, Path(folder) / "fork"))
        print(f"fork from event {upto} with task keys and lookups: {status}, "
              f"model calls {calls}, comments {comments}")


if __name__ == "__main__":
    main()
