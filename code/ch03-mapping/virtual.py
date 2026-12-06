"""Mapping 3, many sessions hosted by one virtual-actor type that activates and passivates them."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Callable

from kernel import Actor, ActorRef, ActorSystem
from ticket import GetTranscript, RunTask, TicketSession, services


@dataclass(frozen=True)
class Passivate:
    generation: int


class VirtualRef:
    """A type and a key, which stay valid while activations come and go."""

    def __init__(self, kind: SessionType, key: str):
        self.kind, self.key = kind, key

    def tell(self, message: Any) -> None:
        self.kind.activation(self.key).tell(message)

    async def ask(self, message: Any, timeout: float | None = None) -> Any:
        return await self.kind.activation(self.key).ask(message, timeout)


class SessionType:
    """A virtual-actor type, which activates a session for a key on demand."""

    def __init__(self, system: ActorSystem, factory: Callable[[str], Actor]):
        self.system, self.factory = system, factory
        self.active: dict[str, ActorRef] = {}
        self.activations = 0

    def ref(self, key: str) -> VirtualRef:
        return VirtualRef(self, key)

    def activation(self, key: str) -> ActorRef:
        ref = self.active.get(key)
        if ref is None or not ref.alive:
            ref = self.system.spawn(lambda: self.factory(key), key)
            self.active[key] = ref
            self.activations += 1
        return ref


class HostedSession(TicketSession):
    """A TicketSession hosted by a SessionType. It loads the transcript when
    activated and passivates idle_after seconds after the last step."""

    def __init__(self, key: str, store: dict[str, list[str]], model: ActorRef,
                 tools: dict[str, ActorRef], idle_after: float):
        super().__init__(model, tools)
        self.key, self.store, self.idle_after = key, store, idle_after
        self.generation = 0  # counts steps, so a stale Passivate is ignored

    async def started(self) -> None:
        self.transcript = list(self.store.get(self.key, []))
        self.ctx.schedule(self.idle_after, Passivate(self.generation))

    def note(self, behavior: str, message: Any, sent: str) -> None:
        super().note(behavior, message, sent)
        self.generation += 1  # a step happened, so the idle clock starts again
        self.ctx.schedule(self.idle_after, Passivate(self.generation))

    def common(self, behavior: str, message: Any) -> Any:
        if not isinstance(message, Passivate):
            return super().common(behavior, message)
        quiet = message.generation == self.generation and self.ctx.pending == 0
        if behavior == "idle" and quiet:
            self.store[self.key] = list(self.transcript)
            self.ctx.stop()


async def main() -> None:
    system = await ActorSystem().start()
    model, tools = await services(system)
    store: dict[str, list[str]] = {}
    sessions = SessionType(system, lambda key: HostedSession(key, store, model, tools, idle_after=0.5))

    def report(when: str) -> None:
        active = [key for key, ref in sessions.active.items() if ref.alive] or ["none"]
        stored = list(store) or ["none"]
        print(f"{when:<19}  {', '.join(active):<20}  {', '.join(stored):<20}"
              f"  {sessions.activations:>11}")

    print(f"{'when':<19}  {'active':<20}  {'stored':<20}  activations")

    sessions.ref("TICKET-42").tell(RunTask("Fix the missing null check in auth.py"))
    sessions.ref("TICKET-43").tell(RunTask("Fix session expiry in sessions.py"))
    await asyncio.sleep(0.7)
    report("both answered")
    await asyncio.sleep(0.6)
    report("after 0.5 s idle")
    transcript = await sessions.ref("TICKET-42").ask(GetTranscript(), timeout=1.0)
    report(f"ask, {len(transcript)} entries back")
    print(transcript[-1])
    await system.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
