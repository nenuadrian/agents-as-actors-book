"""Which node owns a session, from the session identifier and the view."""
from __future__ import annotations

import hashlib

SHARDS = 64


def stable_hash(text: str) -> int:
    """A hash that all processes agree on, unlike Python's hash() of a string."""
    return int.from_bytes(hashlib.sha256(text.encode()).digest()[:8], "big")


def shard_of(session: str, shards: int = SHARDS) -> int:
    return stable_hash(session) % shards


def owner_modulo(shard: int, nodes: list[str]) -> str:
    return sorted(nodes)[shard % len(nodes)]


def owner_rendezvous(shard: int, nodes: list[str]) -> str:
    """Highest random weight, after Thaler and Ravishankar. The top score wins."""
    return max(nodes, key=lambda node: stable_hash(f"{node}/{shard}"))


def owner(session: str, nodes: list[str] | set[str]) -> str:
    return owner_rendezvous(shard_of(session), sorted(nodes))
