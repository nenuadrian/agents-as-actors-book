"""Coordination without a clock, with a deadlock, a review that does not end and a message storm."""
from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass
from typing import Any

from kernel import Actor, ActorRef, ActorSystem
from vtime import now, run


# A deadlock. The session asks the reviewer, and the reviewer asks the session back.

class Reviewer(Actor):
    async def receive(self, diff: str) -> str:
        transcript = await self.ctx.parent.ask("transcript", timeout=5.0)
        return f"approve, after reading {len(transcript)} lines"


class Session(Actor):
    async def started(self) -> None:
        self.reviewer, self.began = self.ctx.spawn(Reviewer, "reviewer"), now()

    async def receive(self, message: Any) -> Any:
        if message == "transcript":
            return ["user: fix the missing null check in auth.py"]
        try:
            return await self.reviewer.ask(message, timeout=30.0)
        except Exception as error:
            return f"{type(error).__name__} after {now() - self.began:.1f}s, {str(error) or 'no reply in time'}"


async def deadlock(detect: bool) -> None:
    system = await ActorSystem(detect=detect).start()
    session = system.spawn(Session, "TICKET-42")
    print(f"detect={detect}:", await session.ask("if user is None: return None", timeout=60.0))
    await system.shutdown()


# A review that does not end. The reviewer asks for one style and then the other, and the coder obliges.

@dataclass(frozen=True)
class Turn:
    patch: str
    turns_left: int | None  # None for a conversation without a budget
    reviewed: tuple[str, ...]


class Party(Actor):
    """The coder or the reviewer, talking through the conversation actor. A turn takes 20 seconds."""

    def __init__(self, role: str, ended: asyncio.Future, watch: bool):
        self.role, self.ended, self.watch, self.turns, self.began = role, ended, watch, 0, now()

    async def receive(self, turn: Turn) -> None:
        self.turns += 1
        if turn.turns_left == 0:
            return self.ended.set_result(f"budget spent at {now() - self.began:.0f}s, escalated to the session")
        if self.role == "reviewer" and self.watch and turn.patch in turn.reviewed:
            return self.ended.set_result(f"patch repeats at {now() - self.began:.0f}s, livelock reported")
        await asyncio.sleep(20.0)
        left = None if turn.turns_left is None else turn.turns_left - 1
        if self.role == "reviewer":  # asks for the other style
            self.ctx.parent.tell(("coder", Turn(turn.patch, left, turn.reviewed + (turn.patch,))))
        else:  # switches to the other style
            patch = "if not user" if turn.patch == "if user is None" else "if user is None"
            self.ctx.parent.tell(("reviewer", Turn(patch, left, turn.reviewed)))


class Conversation(Actor):
    def __init__(self, ended: asyncio.Future, watch: bool):
        self.ended, self.watch = ended, watch

    async def started(self) -> None:
        self.parties = {role: self.ctx.spawn(lambda r=role: Party(r, self.ended, self.watch), role)
                        for role in ("coder", "reviewer")}

    async def receive(self, message: tuple[str, Turn]) -> None:
        role, turn = message
        self.parties[role].tell(turn)


async def review(budget: int | None, watch: bool, horizon: float = 3600.0) -> None:
    system = await ActorSystem().start()
    ended = asyncio.get_running_loop().create_future()
    talk = system.spawn(lambda: Conversation(ended, watch), "review")
    talk.tell(("reviewer", Turn("if user is None", budget, ())))
    try:
        result = await asyncio.wait_for(ended, horizon)
    except asyncio.TimeoutError:
        result = f"still talking after {horizon:.0f}s"
    turns = sum(cell.actor.turns for cell in system.root.children["review"].children.values())
    print(f"budget={budget}, watch={watch}: {turns} turns, {result}")
    await system.shutdown()


# A message storm. Six agents share a channel, and an agent replies to all with probability 0.3.

@dataclass(frozen=True)
class Post:
    hops_left: int | None


class Member(Actor):
    def __init__(self, room: dict, rng: random.Random):
        self.room, self.rng = room, rng

    async def receive(self, post: Post) -> None:
        self.room["delivered"] += 1
        if post.hops_left != 0 and self.room["delivered"] < self.room["cap"]:
            await asyncio.sleep(1.0)
            if self.rng.random() < 0.3:
                hops = None if post.hops_left is None else post.hops_left - 1
                for member in self.room["members"]:
                    if member is not self.ctx.self_ref:
                        self.room["in_flight"] += 1
                        member.tell(Post(hops))
        self.room["in_flight"] -= 1  # counted after the replies, so the storm cannot look over too soon


async def storm(seed: int, hops: int | None, cap: int = 2000) -> int:
    system = await ActorSystem().start()
    room, rng = {"delivered": 0, "in_flight": 0, "cap": cap, "members": []}, random.Random(seed)
    room["members"] = [system.spawn(lambda: Member(room, rng), f"agent-{i}") for i in range(6)]
    for member in room["members"][1:]:
        room["in_flight"] += 1
        member.tell(Post(hops))
    while room["in_flight"] > 0 and room["delivered"] < cap:
        await asyncio.sleep(1.0)
    await system.shutdown()
    return room["delivered"]


async def main() -> None:
    await deadlock(detect=True)
    await deadlock(detect=False)
    print()
    await review(budget=None, watch=False)
    await review(budget=8, watch=False)
    await review(budget=None, watch=True)
    print()
    for hops in (None, 3):
        counts = [await storm(seed, hops) for seed in range(200)]
        capped = sum(count >= 2000 for count in counts) / len(counts)
        print(f"hops={hops}: mean {sum(counts) / len(counts):.0f} deliveries, "
              f"largest {max(counts)}, {capped:.0%} of 200 seeds hit the cap of 2,000")


if __name__ == "__main__":
    run(main)
