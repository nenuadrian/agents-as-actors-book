"""A property-based test of the effect-ledger protocol, with a generator and a shrinker."""

from __future__ import annotations

import asyncio
import random

from ticket import EffectLedger, Store, Tool

POINTS = ("before_effect", "after_effect", "lost_reply")  # where an attempt stops
POSTED = "Posted a comment on TICKET-42."


class Crash(Exception):
    """The tool actor died at the point the case names."""


async def attempts(points: list[str], check_pending: bool) -> tuple[int, str]:
    """Runs attempts that stop at the points given, then one the caller sees."""
    comments: list[str] = []
    stops = list(points) + [None]

    async def comment(args: dict, key: str) -> str:
        if stops[0] == "before_effect":
            raise Crash("before the comment")
        comments.append(key)
        if stops[0] == "after_effect":
            raise Crash("after the comment, before the ledger")
        return POSTED

    async def find(key: str) -> str | None:
        return POSTED if key in comments else None

    ledger = EffectLedger(Store(), check_pending)
    tool = Tool("comment_on_ticket", True, comment, find)
    key, args = "TICKET-42/comment_on_ticket", {"text": "Fixed."}
    for _ in points:
        try:
            await ledger.run(key, tool, args)  # the reply is lost on the way back
        except Crash:
            pass  # the caller times out and tries again
        stops.pop(0)
    result = await ledger.run(key, tool, args)
    return len(comments), result


def holds(points: list[str], check_pending: bool = True) -> bool:
    """One comment on the ticket, and the caller hears that it was posted."""
    return asyncio.run(attempts(points, check_pending)) == (1, POSTED)


def cases(runs: int = 1000, seed: int = 0):
    """Random cases of up to six attempts whose replies the caller missed."""
    rng = random.Random(seed)
    for _ in range(runs):
        yield [rng.choice(POINTS) for _ in range(rng.randint(0, 6))]


def forall(prop, runs: int = 1000, seed: int = 0):
    """Tries the property on random cases, and shrinks the first failure."""
    for tried, case in enumerate(cases(runs, seed), 1):
        if not prop(case):
            return tried, case, shrink(case, prop)
    return runs, None, None


def shrink(case: list[str], prop) -> list[str]:
    """Removes one point at a time while the property still fails."""
    for i in range(len(case)):
        smaller = case[:i] + case[i + 1 :]
        if not prop(smaller):
            return shrink(smaller, prop)
    return case


if __name__ == "__main__":
    for name, check in (("ledger as built", True), ("ledger trusting pending", False)):
        prop = lambda case: holds(case, check)
        tried, case, small = forall(prop)
        if case is None:
            print(f"{name:<24} {tried} cases hold")
            continue
        count, _ = asyncio.run(attempts(small, check))
        failing = sum(not prop(case) for case in cases())
        print(f"{name:<24} case {tried} fails, {failing} of 1000 cases fail")
        print(f"{'':<24} case {tried} shrinks to {small}, which posts {count} comments")
