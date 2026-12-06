"""Closed forms for the reliability of chains, pools, supervised restarts and hierarchies.

Notation follows Chapter 9. An attempt succeeds with probability p, a supervisor allows k restarts,
the detector flags a failed attempt with probability delta and a correct one with probability phi,
a failure persists across retries with probability rho, and a retriever finds the evidence with
probability h.
"""
from __future__ import annotations

import math
from math import comb, prod


def chain(ps: list[float]) -> float:
    """A chain succeeds when all steps succeed."""
    return prod(ps)


def pool(ps: list[float]) -> float:
    """A pool with a perfect selector succeeds when one member succeeds."""
    return 1 - prod(1 - p for p in ps)


def vote(p: float, m: int, t: int) -> float:
    """At least t of m independent members agree on the right answer."""
    return sum(comb(m, j) * p**j * (1 - p) ** (m - j) for j in range(t, m + 1))


def restarts(p: float, k: int) -> float:
    """A supervisor with perfect detection makes up to k + 1 attempts."""
    return 1 - (1 - p) ** (k + 1)


def hierarchy(p: float, ks: list[int]) -> float:
    """Level l restarts the subtree under it k_l times, so the attempts multiply."""
    return 1 - (1 - p) ** prod(k + 1 for k in ks)


def tree(node) -> float:
    """A leaf is a probability, and a node (k, children) needs all children to succeed."""
    if isinstance(node, float):
        return node
    k, children = node
    return 1 - (1 - prod(tree(c) for c in children)) ** (k + 1)


def judged(p: float, k: int, delta: float, phi: float = 0.0) -> float:
    """A detector catches a failure with probability delta and flags a correct attempt with
    probability phi. The supervisor restarts on a flag while the budget lasts."""
    accept_right = p * (1 - phi)
    q = p * phi + (1 - p) * delta  # the attempt is flagged and restarted
    return accept_right * (1 - q ** (k + 1)) / (1 - q)


def ceiling(p: float, delta: float, phi: float = 0.0) -> float:
    """The limit of judged() as k grows, the chance that an accepted attempt is right."""
    return p * (1 - phi) / (p * (1 - phi) + (1 - p) * (1 - delta))


def outcomes(p: float, k: int, delta: float) -> tuple[float, float, float]:
    """Probabilities of success, silent failure and escalation, with phi = 0."""
    q = (1 - p) * delta
    success = judged(p, k, delta)
    escalated = q ** (k + 1)
    return success, 1 - success - escalated, escalated


def session(steps: list[tuple[float, int, float]], K: int, delta2: float = 0.0) -> float:
    """A chain of judged steps (p, k, delta) under a session supervisor that restarts the run up to
    K times when a step escalates, or when a session judge with detection delta2 flags the result."""
    s = prod(judged(p, k, d) for p, k, d in steps)  # all steps right
    e = 1 - prod(1 - ((1 - p) * d) ** (k + 1) for p, k, d in steps)  # some step escalates
    z = 1 - s - e  # the run ends wrong and accepted
    restart = e + z * delta2
    return s * (1 - restart ** (K + 1)) / (1 - restart)


def attempts(p: float, k: int, delta: float = 1.0, phi: float = 0.0) -> float:
    """Expected attempts, since attempt j + 1 runs when the first j were flagged."""
    q = p * phi + (1 - p) * delta
    return (1 - q ** (k + 1)) / (1 - q)


def persistent(p: float, k: int, rho: float) -> float:
    """Perfect detection, and a failure that repeats on all retries with probability rho."""
    return 1 - (1 - p) * (rho + (1 - rho) * (1 - p) ** k)


def persistent_judged(p: float, k: int, delta: float, rho: float, phi: float = 0.0) -> float:
    """Imperfect detection and persistent failures together. A caught first failure persists with
    probability rho, and otherwise the retries are independent attempts."""
    if k == 0:
        return p * (1 - phi)
    fresh = p * phi + (1 - p) * delta * (1 - rho)  # flagged, and the retries start afresh
    return p * (1 - phi) + fresh * judged(p, k - 1, delta, phi)


def rho_from_retries(p: float, delta: float, phi: float, f2: float) -> float:
    """Solves for rho from f2, the share of second attempts that are wrong."""
    flagged_right, flagged_wrong = p * phi, (1 - p) * delta
    return (flagged_right + flagged_wrong) * (f2 - (1 - p)) / (flagged_wrong * p)


def ladder(p: float, rho: float, j: int) -> float:
    """f_j, the chance that attempt j fails when attempts 1 to j - 1 failed."""
    if j == 1:
        return 1 - p
    alive = lambda n: rho + (1 - rho) * (1 - p) ** n  # all of n retries fail, given a failure
    return alive(j - 1) / alive(j - 2)


def from_ladder(fs: list[float]) -> float:
    """Perfect detection and k + 1 attempts, with conditional failure probabilities f_1 ... f_k+1."""
    return 1 - prod(fs)


def retrieval(h: float, k: int, hit: tuple[float, float], miss: tuple[float, float]) -> float:
    """A retriever finds the evidence with probability h, and the retry sends the query to the index
    again, so a miss repeats. hit and miss are (p, delta) for the step in the two cases."""
    return h * judged(hit[0], k, hit[1]) + (1 - h) * judged(miss[0], k, miss[1])


def retrieval_redrawn(h: float, k: int, hit: tuple[float, float], miss: tuple[float, float]) -> float:
    """The retry rewrites the query, so retrieval is drawn again on all attempts."""
    p = h * hit[0] + (1 - h) * miss[0]
    q = h * (1 - hit[0]) * hit[1] + (1 - h) * (1 - miss[0]) * miss[1]
    return p * (1 - q ** (k + 1)) / (1 - q)


def retrieval_ceiling(h: float, hit: tuple[float, float], miss: tuple[float, float]) -> float:
    return h * ceiling(*hit) + (1 - h) * ceiling(*miss)


def restarts_to_reach(p: float, delta: float, eps: float) -> int:
    """The smallest k that brings judged() within eps of the ceiling, with phi = 0."""
    q = (1 - p) * delta
    return max(0, math.ceil(math.log(eps) / math.log(q)) - 1)


def wilson(hits: int, n: int, z: float = 1.96) -> tuple[float, float, float]:
    """The estimate hits / n with the Wilson score interval."""
    p = hits / n
    center = (p + z * z / (2 * n)) / (1 + z * z / n)
    half = z / (1 + z * z / n) * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return p, center - half, center + half
