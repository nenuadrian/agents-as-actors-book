"""Seeded runs of the ticket agent on virtual time, with fault plans, checks and shrinking."""

from __future__ import annotations

import asyncio
import functools
import hashlib
import random
import time
from dataclasses import dataclass, field

from simkernel import VirtualTimeLoop
from ticket import DONE, TASK, Runtime, Settings

KINDS = ("crash_session", "crash_model", "crash_tool", "lose_ack", "drop", "delay",
         "duplicate")
TOOLS = ("read_file", "write_file", "run_tests", "deploy_to_staging", "comment_on_ticket")
TARGETS = ("/models/main",) + tuple(f"/tools/{name}" for name in TOOLS)


@dataclass(frozen=True)
class Fault:
    at: float
    kind: str
    target: str

    def __str__(self) -> str:
        return f"{self.kind} {self.target} at {self.at:.1f}s"


def fault_plan(seed: int, count: int = 5, horizon: float = 60.0,
               kinds: tuple[str, ...] = KINDS) -> list[Fault]:
    rng = random.Random(f"plan/{seed}")
    faults = []
    for _ in range(count):
        kind = rng.choice(kinds)
        at = round(rng.uniform(1.0, horizon), 1)
        if kind == "crash_session":
            target = f"/sessions/{TASK}"
        elif kind == "crash_model":
            target = "/models/main"
        elif kind == "crash_tool":
            target = f"/tools/{rng.choice(TOOLS)}"
        else:
            target = rng.choice(TARGETS)
        faults.append(Fault(at, kind, target))
    return sorted(faults, key=lambda fault: fault.at)


def inject(rt: Runtime, fault: Fault) -> None:
    if fault.kind.startswith("crash"):
        rt.system.crash(fault.target, "crashed by the simulator")
    else:
        rt.network.arm(fault.kind, fault.target)


@dataclass
class Run:
    seed: int
    faults: list[Fault]
    status: str
    deployments: int
    comments: int
    transcript: list[tuple]
    escalations: int
    virtual_seconds: float
    real_seconds: float
    model_calls: int
    tokens: int
    progress: list[tuple[float, int]]
    trace: list[str]
    violations: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.violations

    @property
    def digest(self) -> str:
        return hashlib.sha256("\n".join(self.trace).encode()).hexdigest()[:16]


def shape(journal: list[dict]) -> list[tuple]:
    """A transcript without call ids, which a fresh model call draws anew."""
    def entry(e: dict) -> tuple:
        if e["role"] == "model":
            calls = tuple((c["name"], repr(c["args"])) for c in e["calls"])
            return e["role"], e["text"], calls
        return e["role"], e["name"], e["text"], e["error"]
    return [entry(e) for e in journal]


async def _run(seed: int, faults: list[Fault], settings: Settings, limit: float) -> Run:
    started = time.perf_counter()
    loop = asyncio.get_running_loop()
    rt = Runtime(seed, settings)
    for fault in faults:
        loop.call_at(fault.at, inject, rt, fault)
    rt.submit()
    timer = loop.call_later(limit, lambda: rt.done.done() or rt.done.set_result(None))
    text = await rt.done
    timer.cancel()
    status = "unfinished" if text is None else "done" if text == DONE else "gave up"
    elapsed, trace = loop.time(), list(rt.system.trace)
    await rt.system.shutdown()
    world, journal = rt.world, shape(rt.store.journal.get(TASK, []))
    return Run(seed, faults, status, len(world.history) - 1, len(world.comments), journal,
               rt.system.escalations, elapsed, time.perf_counter() - started,
               rt.recording.calls, rt.recording.tokens, rt.progress, trace)


def simulate(seed: int, faults: list[Fault] | None = None, count: int = 5,
             settings: Settings = Settings(), limit: float = 900.0,
             check: bool = True) -> Run:
    """Runs one seed on virtual time, under the faults given or a plan from the seed."""
    faults = fault_plan(seed, count) if faults is None else faults
    with asyncio.Runner(loop_factory=VirtualTimeLoop) as runner:
        run = runner.run(_run(seed, faults, settings, limit))
    if check:
        run.violations = violations(run, reference(settings), limit)
    return run


@functools.cache
def reference(settings: Settings) -> tuple:
    """The coder's transcript on a fault-free run, which recovery should keep."""
    return tuple(simulate(0, [], settings=settings, check=False).transcript)


def violations(run: Run, expected: tuple, limit: float) -> list[str]:
    found = []
    if run.status == "unfinished":
        found.append(f"the task did not finish within {limit:.0f} virtual seconds")
    elif run.status != "done":
        found.append(f"the task finished as {run.status}")
    for what, count in (("deployments", run.deployments), ("comments", run.comments)):
        if count > 1 or (run.status == "done" and count != 1):
            found.append(f"the task made {count} {what}, where it should make one")
    if run.escalations:
        found.append("a failure escalated past the supervisor")
    if run.status == "done" and tuple(run.transcript) != expected:
        pairs = zip(run.transcript + [None], expected + (None,))
        entry = next(i for i, (a, b) in enumerate(pairs) if a != b)
        found.append(f"the coder's transcript left the fault-free run at entry"
                     f" {entry}")
    return found


def campaign(seeds, count: int = 5, settings: Settings = Settings()) -> list[Run]:
    return [simulate(seed, count=count, settings=settings) for seed in seeds]


def shrink(seed: int, faults: list[Fault], settings: Settings = Settings()):
    """Drops faults one at a time while the run fails, leaving a 1-minimal plan."""
    current, changed = list(faults), True
    while changed:
        changed = False
        for fault in current:
            smaller = [f for f in current if f is not fault]
            if not simulate(seed, smaller, settings=settings).ok:
                current, changed = smaller, True
                break
    return current
