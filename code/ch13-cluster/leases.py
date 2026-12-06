"""The lease store and the services that sessions write to, reached over the network."""
from __future__ import annotations

import asyncio
import itertools
import random
from collections import defaultdict
from dataclasses import dataclass, replace

from vtime import now


@dataclass(frozen=True)
class Lease:
    session: str
    holder: str
    token: int
    expires: float
    ttl: float


class LeaseStore:
    """One lease per session at a time, and a larger fencing token for a new holder."""

    def __init__(self, ttl: float = 10.0, exclusive: bool = True):
        self.ttl, self.exclusive = ttl, exclusive
        self.leases: dict[str, Lease] = {}
        self.tokens = itertools.count(1)

    async def __call__(self, node: str, request: tuple[str, str]) -> Lease | None:
        op, session = request
        lease, at = self.leases.get(session), now()
        live = lease is not None and lease.expires > at
        if op == "acquire" and live and lease.holder == node:
            op = "renew"
        if op == "acquire" and (not live or not self.exclusive):
            lease = Lease(session, node, next(self.tokens), at + self.ttl, self.ttl)
            self.leases[session] = lease
            return lease
        if op == "renew" and live and lease.holder == node:
            lease = self.leases[session] = replace(lease, expires=at + self.ttl)
            return lease
        if op == "release" and live and lease.holder == node:
            del self.leases[session]
        if op == "holder" and live:
            return lease
        return None


class Resource:
    """A service that sessions write to, such as the journal, staging or the tracker.

    With fencing on, it refuses a write whose token is lower than one it has accepted
    for the session.
    """

    def __init__(self, fenced: bool, work: tuple[float, float] = (0.001, 0.005),
                 seed: int = 0):
        self.fenced, self.work, self.rng = fenced, work, random.Random(seed)
        self.writes: dict[str, list[tuple[int, str, str]]] = defaultdict(list)
        self.highest: dict[str, int] = {}
        self.stale = self.refused = 0
        self.log: list[tuple[float, str, int, str, str]] = []

    async def __call__(self, node: str, request: tuple[str, str, int, str]) -> object:
        op, session, token, what = request
        if op == "read":
            return list(self.writes[session])
        await asyncio.sleep(self.rng.uniform(*self.work))  # a deploy takes a while
        older = token < self.highest.get(session, 0)
        verdict = "refused" if older and self.fenced else "ok"
        self.log.append((now(), node, token, what, verdict))
        if verdict == "refused":
            self.refused += 1
            return verdict
        self.stale += older  # from an older holder, after a newer holder wrote
        self.highest[session] = max(token, self.highest.get(session, 0))
        self.writes[session].append((token, node, what))
        return verdict
