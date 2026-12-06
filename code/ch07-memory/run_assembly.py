"""Assembles the context of the TICKET-42 session from three memory actors, with two recall deadlines."""
from __future__ import annotations

import asyncio

from kernel import Actor, ActorSystem
from memory import MemoryActor
from session import Journal, Observe, Prepare, Session, Summarizer
from ticket import EPISODES, FACTS, PROCEDURES, STEPS, SYSTEM


class Memory(Actor):
    """The parent of the memory actors, at /memory."""

    async def started(self) -> None:
        self.stores = {
            "episodic": self.ctx.spawn(lambda: MemoryActor("episodic", latency=0.25), "episodic"),
            "semantic": self.ctx.spawn(lambda: MemoryActor("semantic", latency=0.01, shared=True), "semantic"),
            "procedural": self.ctx.spawn(lambda: MemoryActor("procedural", latency=0.01, shared=True),
                                         "procedural")}

    async def receive(self, message):
        return self.stores


async def main() -> None:
    system = await ActorSystem().start()
    summarizer = system.spawn(Summarizer, "small")
    query = "load_user in auth.py reads user.name without a check for None"
    for within in (0.1, 0.4):
        memory = system.spawn(Memory, "memory")          # fresh memory actors for the run
        stores = await memory.ask("stores", timeout=1)
        for name, seeds in (("episodic", EPISODES), ("semantic", FACTS), ("procedural", PROCEDURES)):
            for remember in seeds:
                await stores[name].ask(remember, timeout=1)
        journal = Journal()
        session = system.spawn(lambda journal=journal, within=within: Session(
            "TICKET-42", journal, list(stores.values()), summarizer, SYSTEM, recall_within=within), "TICKET-42")
        for role, text in STEPS[:6]:
            session.tell(Observe(role, text))
        context = await session.ask(Prepare(query), timeout=1)
        print(f"recall within {within} s, missed {', '.join(context['missed']) or 'none'}")
        for item in context["evidence"]:
            print(f"  {item.score:.2f}  {item.doc_id}, version {item.version}, from {item.source}")
        seq, kind, payload = journal.events("TICKET-42")[-1]
        versions = ", ".join(f"{path.split('/')[-1]} {v}" for path, v in payload["versions"].items())
        print(f"  event {seq} ({kind}), {len(payload['evidence'])} documents, versions {versions}")
        system.stop(session)
        system.stop(memory)
        await asyncio.sleep(0.3)                          # lets the late search finish before the next run
    await system.shutdown()


asyncio.run(main())
