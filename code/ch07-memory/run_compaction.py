"""Compacts the TICKET-42 transcript, replays the journal in a fresh session and follows the lineage of the summary."""
from __future__ import annotations

import asyncio
import textwrap

from kernel import ActorSystem
from session import Compact, Journal, Observe, Session, Summarizer, estimate
from ticket import STEPS, SYSTEM


async def main() -> None:
    system = await ActorSystem().start()
    journal, summarizer = Journal(), Summarizer()
    small = system.spawn(lambda: summarizer, "small")

    def session() -> Session:
        return Session("TICKET-42", journal, [], small, SYSTEM)

    first = system.spawn(session, "TICKET-42")
    for role, text in STEPS:
        first.tell(Observe(role, text))
    before = await first.ask("transcript", timeout=1)
    first.tell(Compact())
    after = await first.ask("transcript", timeout=1)
    system.stop(first)

    second = system.spawn(session, "TICKET-42")                 # a fresh incarnation replays the journal
    replayed = await second.ask("transcript", timeout=1)
    size = lambda transcript: estimate(SYSTEM + "".join(e["text"] for e in transcript))
    print(f"before: {len(before)} entries, about {size(before)} tokens, journal events 1 to {before[-1]['seq']}")
    print(f"after:  {len(after)} entries, about {size(after)} tokens, the summary covers events "
          f"{after[0]['covers'][0]} to {after[0]['covers'][1]}")
    print(f"replay: {len(replayed)} entries, equal to the compacted ones: {replayed == after}")
    print(f"summarizer calls in all: {summarizer.calls}")
    print(textwrap.fill(f"summary: {after[0]['text']}", 88, subsequent_indent="  "))
    covered = [e for e in journal.events("TICKET-42", *after[0]["covers"]) if e[1] == "tool"]
    seq, kind, payload = covered[0]
    print(f"lineage: event {seq} ({kind}) holds auth.py as read, {payload['text'].splitlines()[3]!r}")
    await system.shutdown()


asyncio.run(main())
