"""Checks the closed forms of Chapter 9 against seeded Monte Carlo simulation.

The configurations run TRIALS times apiece under separate seeds, from 100 upward, and the z column is the
gap between simulation and closed form in binomial standard errors.
"""
from __future__ import annotations

import math
import random

import reliability as rel

TRIALS = 200_000


def sim_judged(rng: random.Random, p: float, k: int, delta: float, phi: float = 0.0) -> str:
    for _ in range(k + 1):
        right = rng.random() < p
        flagged = rng.random() < (phi if right else delta)
        if not flagged:
            return "success" if right else "silent"
    return "escalated"


def sim_tree(rng: random.Random, node) -> bool:
    if isinstance(node, float):
        return rng.random() < node
    k, children = node
    return any(all(sim_tree(rng, c) for c in children) for _ in range(k + 1))


def sim_pool_judged(rng: random.Random, p: float, m: int, delta: float) -> bool:
    """m members run at once, and the selector returns the first one the judge passes."""
    members = [rng.random() < p for _ in range(m)]
    verdicts = [right or rng.random() >= delta for right in members]  # True means passed
    return next((right for right, passed in zip(members, verdicts) if passed), False)


def sim_persistent(rng: random.Random, p: float, k: int, rho: float, delta: float = 1.0) -> bool:
    if rng.random() < p:
        return True
    if rng.random() >= delta:
        return False  # a silent failure
    if rng.random() < rho:
        return False  # the fault repeats on all retries
    return sim_judged(rng, p, k - 1, delta) == "success" if k > 0 else False


def sim_retrieval_redrawn(rng: random.Random, h: float, k: int, hit, miss) -> bool:
    for _ in range(k + 1):
        p, delta = hit if rng.random() < h else miss  # a rewritten query searches again
        right = rng.random() < p
        if right or rng.random() >= delta:
            return right
    return False


def sim_retrieval(rng: random.Random, h: float, k: int, hit, miss) -> bool:
    p, delta = hit if rng.random() < h else miss  # one retrieval, repeated by all retries
    return sim_judged(rng, p, k, delta) == "success"


def sim_session(rng: random.Random, steps, K: int, delta2: float = 0.0) -> bool:
    """Runs the chain of judged steps, restarting the session on an escalation or a flag."""
    for _ in range(K + 1):
        results = []
        for p, k, d in steps:
            results.append(sim_judged(rng, p, k, d))
            if results[-1] == "escalated":
                break
        if results[-1] == "escalated":
            continue
        if all(r == "success" for r in results):
            return True
        if rng.random() >= delta2:
            return False  # the session judge passed a wrong result
    return False


def sim_common_cause(rng: random.Random, shape: str, n: int) -> bool:
    """A hard ticket (probability 0.2) lowers all attempts to 0.8, and easy ones run at 0.9625."""
    p = 0.8 if rng.random() < 0.2 else 0.9625
    draws = [rng.random() < p for _ in range(n)]
    return all(draws) if shape == "chain" else any(draws)


TICKET = [(0.92, 2, 0.75), (0.85, 2, 0.80), (0.95, 2, 0.99), (0.97, 2, 0.97), (0.99, 2, 0.70)]
EASY, HARD = 0.9625, 0.8

CHECKS = [
    ("chain, 10 steps at 0.99", rel.chain([0.99] * 10),
     lambda g: all(g.random() < 0.99 for _ in range(10))),
    ("pool of 3 at 0.9", rel.pool([0.9] * 3),
     lambda g: any(g.random() < 0.9 for _ in range(3))),
    ("2-of-3 vote at 0.9", rel.vote(0.9, 3, 2),
     lambda g: sum(g.random() < 0.9 for _ in range(3)) >= 2),
    ("restarts, p 0.9, k 2", rel.restarts(0.9, 2),
     lambda g: sim_judged(g, 0.9, 2, 1.0) == "success"),
    ("hierarchy, p 0.6, k (2, 1)", rel.hierarchy(0.6, [2, 1]),
     lambda g: sim_tree(g, (2, [(1, [0.6])]))),
    ("5 steps at 0.9, k 2 per step", rel.tree((0, [(2, [0.9])] * 5)),
     lambda g: sim_tree(g, (0, [(2, [0.9])] * 5))),
    ("5 steps at 0.9, k 2 per session", rel.tree((2, [0.9] * 5)),
     lambda g: sim_tree(g, (2, [0.9] * 5))),
    ("judged, p 0.9, k 2, delta 0.8", rel.judged(0.9, 2, 0.8),
     lambda g: sim_judged(g, 0.9, 2, 0.8) == "success"),
    ("judged, p 0.9, k 2, delta 0.8, phi 0.05", rel.judged(0.9, 2, 0.8, 0.05),
     lambda g: sim_judged(g, 0.9, 2, 0.8, 0.05) == "success"),
    ("pool of 3 with judge 0.8", rel.judged(0.9, 2, 0.8),
     lambda g: sim_pool_judged(g, 0.9, 3, 0.8)),
    ("persistent, p 0.9, k 2, rho 0.2", rel.persistent(0.9, 2, 0.2),
     lambda g: sim_persistent(g, 0.9, 2, 0.2)),
    ("persistent and judged, rho 0.2, delta 0.8", rel.persistent_judged(0.9, 2, 0.8, 0.2),
     lambda g: sim_persistent(g, 0.9, 2, 0.2, 0.8)),
    ("retrieval, h 0.9, k 2", rel.retrieval(0.9, 2, (0.92, 0.8), (0.3, 0.2)),
     lambda g: sim_retrieval(g, 0.9, 2, (0.92, 0.8), (0.3, 0.2))),
    ("retrieval, loud misses, query rewritten", rel.retrieval_redrawn(0.9, 2, (0.92, 0.8), (0.3, 0.9)),
     lambda g: sim_retrieval_redrawn(g, 0.9, 2, (0.92, 0.8), (0.3, 0.9))),
    ("TICKET-42, session restarts K 1", rel.session(TICKET, 1),
     lambda g: sim_session(g, TICKET, 1)),
    ("TICKET-42, K 1, session judge 0.5", rel.session(TICKET, 1, 0.5),
     lambda g: sim_session(g, TICKET, 1, 0.5)),
    ("common cause, chain of 5", 0.2 * HARD**5 + 0.8 * EASY**5,
     lambda g: sim_common_cause(g, "chain", 5)),
    ("common cause, pool of 3", 1 - 0.2 * (1 - HARD) ** 3 - 0.8 * (1 - EASY) ** 3,
     lambda g: sim_common_cause(g, "pool", 3)),
]


def main() -> None:
    print(f"{'configuration':<44}{'closed':>9}{'simulated':>11}{'z':>7}")
    for seed, (name, closed, trial) in enumerate(CHECKS, start=100):
        rng = random.Random(seed)
        simulated = sum(bool(trial(rng)) for _ in range(TRIALS)) / TRIALS
        z = (simulated - closed) / math.sqrt(closed * (1 - closed) / TRIALS)
        print(f"{name:<44}{closed:>9.5f}{simulated:>11.5f}{z:>7.2f}")
    fs = [rel.ladder(0.9, 0.2, j) for j in range(1, 4)]
    assert abs(rel.from_ladder(fs) - rel.persistent(0.9, 2, 0.2)) < 1e-12
    assert abs(rel.judged(0.9, 2, 1.0) - rel.restarts(0.9, 2)) < 1e-12
    assert abs(rel.persistent_judged(0.9, 2, 0.8, 0.0) - rel.judged(0.9, 2, 0.8)) < 1e-12
    assert abs(rel.persistent_judged(0.9, 2, 1.0, 0.2) - rel.persistent(0.9, 2, 0.2)) < 1e-12
    print("ladder f_1..f_3 at p 0.9, rho 0.2:", ", ".join(f"{f:.4f}" for f in fs))


if __name__ == "__main__":
    main()
