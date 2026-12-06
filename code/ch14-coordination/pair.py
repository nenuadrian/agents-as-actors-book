"""A generator and a verifier inside the TICKET-42 session, as System 1 and System 2 actors."""
from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass
from typing import Any

from kernel import Actor, ActorRef, ActorSystem
from vtime import now, run

P_DRAFT, DELTA, PHI = 0.6, 0.9, 0.05  # drafter success, verifier detection, verifier false alarm


@dataclass(frozen=True)
class Start:
    pass


@dataclass(frozen=True)
class Draft:
    feedback: str
    reply_to: ActorRef


@dataclass(frozen=True)
class Patch:
    text: str
    correct: bool  # known to the simulation, hidden from the session


@dataclass(frozen=True)
class Check:
    patch: Patch
    reply_to: ActorRef


@dataclass(frozen=True)
class Verdict:
    ok: bool
    reason: str


class Drafter(Actor):
    """System 1, a fast call to /models/small. With repeat set, a wrong draft tends to recur."""

    def __init__(self, rng: random.Random, repeat: bool = False):
        self.rng, self.repeat, self.wrong_before = rng, repeat, False

    async def receive(self, message: Draft) -> None:
        await asyncio.sleep(2.0)
        p_wrong = 0.8 if self.repeat and self.wrong_before else 1 - P_DRAFT
        wrong = self.rng.random() < p_wrong
        self.wrong_before = wrong
        text = "if user is None: return user.name" if wrong else "if user is None: return None"
        message.reply_to.tell(Patch(text, not wrong))


class Verifier(Actor):
    """System 2, a slow call to /models/main that also runs the tests on the patch."""

    def __init__(self, rng: random.Random):
        self.rng = rng

    async def receive(self, message: Check) -> None:
        await asyncio.sleep(9.0)
        reject = self.rng.random() < (PHI if message.patch.correct else DELTA)
        reason = "test_missing_user_returns_none fails" if reject else "tests pass"
        message.reply_to.tell(Verdict(not reject, reason))


class PatchPair(Actor):
    """Drafts with System 1 and checks with System 2, for max_rounds at most."""

    def __init__(self, drafter: ActorRef, verifier: ActorRef | None, max_rounds: int,
                 done: asyncio.Future):
        self.drafter, self.verifier = drafter, verifier
        self.max_rounds, self.done, self.round = max_rounds, done, 0

    async def receive(self, message: Any) -> None:  # idle
        if isinstance(message, Start):
            self.draft("")

    def draft(self, feedback: str) -> None:
        self.round += 1
        self.drafter.tell(Draft(feedback, self.ctx.self_ref))
        self.ctx.become(self.drafting)

    async def drafting(self, message: Any) -> None:
        if isinstance(message, Patch):
            self.patch = message
            if self.verifier is None:
                return self.finish("accepted")
            self.verifier.tell(Check(message, self.ctx.self_ref))
            self.ctx.become(self.checking)

    async def checking(self, message: Any) -> None:
        if isinstance(message, Verdict):
            if message.ok:
                self.finish("accepted")
            elif self.round == self.max_rounds:
                self.finish("escalated")
            else:
                self.draft(message.reason)

    def finish(self, outcome: str) -> None:
        self.ctx.become(self.receive)
        self.done.set_result((outcome, self.patch.correct, self.round))


async def trial(system: ActorSystem, seed: int, rounds: int, verify: bool, repeat: bool):
    rng, done = random.Random(seed), asyncio.get_running_loop().create_future()
    drafter = system.spawn(lambda: Drafter(rng, repeat), f"drafter-{seed}")
    verifier = system.spawn(lambda: Verifier(rng), f"verifier-{seed}") if verify else None
    pair = system.spawn(lambda: PatchPair(drafter, verifier, rounds, done), f"TICKET-42-{seed}")
    start = now()
    pair.tell(Start())
    outcome, correct, used = await done
    for ref in (pair, drafter, verifier):
        if ref is not None:
            system.stop(ref)
    return outcome, correct, used, now() - start


async def measure(rounds: int, verify: bool, repeat: bool = False, seeds: int = 4000) -> dict:
    system = await ActorSystem().start()
    runs = [await trial(system, seed, rounds, verify, repeat) for seed in range(seeds)]
    await system.shutdown()
    accepted = [r for r in runs if r[0] == "accepted"]
    return {"correct": sum(r[1] for r in accepted) / seeds,
            "wrong": sum(not r[1] for r in accepted) / seeds,
            "escalated": (seeds - len(accepted)) / seeds,
            "rounds": sum(r[2] for r in runs) / seeds,
            "seconds": sum(r[3] for r in runs) / seeds}


def predicted(rounds: int) -> dict:
    """The closed form of the property in the chapter, for independent rounds, with k + 1 = rounds."""
    p = P_DRAFT
    q = p * PHI + (1 - p) * DELTA  # the chance that a round ends in a rejection
    total = sum(q ** i for i in range(rounds))
    return {"correct": p * (1 - PHI) * total, "wrong": (1 - p) * (1 - DELTA) * total, "escalated": q ** rounds}


async def main() -> None:
    rows = [("drafter alone", await measure(1, verify=False))]
    for rounds in (1, 2, 3):
        rows.append((f"pair, {rounds} round{'s' * (rounds > 1)}", await measure(rounds, verify=True)))
    rows.append(("pair, 3 rounds, predicted", predicted(3)))
    rows.append(("pair, 3 rounds, repeating", await measure(3, verify=True, repeat=True)))
    print(f"{'4,000 seeds per row':<28}{'correct':>8}{'wrong':>7}{'escalated':>10}{'rounds':>7}{'seconds':>8}")
    for name, row in rows:
        extra = f"{row['rounds']:>7.2f}{row['seconds']:>8.1f}" if "rounds" in row else ""
        print(f"{name:<28}{row['correct']:>8.3f}{row['wrong']:>7.3f}{row['escalated']:>10.3f}{extra}")


if __name__ == "__main__":
    run(main)
