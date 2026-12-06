"""Benchmarks the runtime against the simple agent loop on shared fault plans."""

from __future__ import annotations

import math
import random
from dataclasses import dataclass

from sim import KINDS, TARGETS, TOOLS, Fault, simulate
from ticket import TASK, Settings


@dataclass
class Trial:
    done: bool
    duplicated: bool
    consistent: bool
    seconds: float
    tokens: int
    recoveries: list[float]


def poisson_plan(seed: int, per_minute: float, until: float = 900.0) -> list[Fault]:
    """Faults at random moments, at a mean rate per virtual minute."""
    rng = random.Random(f"poisson/{seed}")
    faults, at = [], rng.expovariate(per_minute / 60)
    while at < until:
        kind = rng.choice(KINDS)
        target = {"crash_session": f"/sessions/{TASK}", "crash_model": "/models/main",
                  "crash_tool": f"/tools/{rng.choice(TOOLS)}"}.get(kind)
        faults.append(Fault(round(at, 1), kind, target or rng.choice(TARGETS)))
        at += rng.expovariate(per_minute / 60)
    return faults


def trial(seed: int, files: int, arm: str, per_minute: float) -> Trial:
    faults = poisson_plan(seed, per_minute)  # one plan, shared by both arms
    run = simulate(seed, faults, settings=Settings(files=files, arm=arm), check=False)
    done = run.status == "done"
    effects = (run.deployments, run.comments)
    consistent = effects == ((1, 1) if done else (0, 0))
    return Trial(done, max(effects) > 1, consistent, run.virtual_seconds, run.tokens,
                 recoveries(run, faults))


def recoveries(run, faults: list[Fault]) -> list[float]:
    """Seconds from a session crash until the task passes the earlier progress."""
    found = []
    for fault in faults:
        if fault.kind != "crash_session" or fault.at >= run.virtual_seconds:
            continue
        before = max([p for t, p in run.progress if t <= fault.at], default=0)
        later = [t for t, p in run.progress if t > fault.at and p > before]
        if later:
            found.append(later[0] - fault.at)
    return found


def wilson(successes: int, n: int, z: float = 1.96) -> tuple[float, float, float]:
    """The share with a Wilson score interval, which behaves near 0 and 1."""
    p = successes / n
    center = (p + z * z / (2 * n)) / (1 + z * z / n)
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    return p, max(0.0, center - half), min(1.0, center + half)


def bootstrap(values: list[float], statistic, resamples: int = 2000,
              seed: int = 0) -> tuple[float, float, float]:
    """A statistic with a percentile bootstrap interval over the trials."""
    rng = random.Random(seed)
    draws = sorted(statistic(rng.choices(values, k=len(values)))
                   for _ in range(resamples))
    low, high = draws[int(0.025 * resamples)], draws[int(0.975 * resamples) - 1]
    return statistic(values), low, high


def mean(values: list[float]) -> float:
    return sum(values) / len(values)


def median(values: list[float]) -> float:
    ordered, middle = sorted(values), len(values) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2
