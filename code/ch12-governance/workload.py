"""Many ticket sessions sharing one model, run on the Chapter 12 kernel with virtual time.

A scenario starts sessions for TICKET-1 to TICKET-200, from two tenants, and runs them against a
simulated provider through a gate configured by the scenario. TICKET-42 belongs to the web team,
which has 20 tickets, and the data team has the other 180, a backfill started all at once.
"""
from __future__ import annotations

import asyncio
import random
import statistics
from dataclasses import dataclass, field
from typing import Any

from gate import Complete, Completion, ModelGate, Refused, SimProvider
from governance import (AGENT, BACKGROUND, INTERACTIVE, ArrivalQueue, Budget, CheckedBudget,
                        CircuitBreaker, FairQueue, TokenBucket)
from kernel import Actor, ActorRef, ActorSystem, MailboxFull, PipeResult
from vtime import now, simulate


@dataclass(frozen=True)
class Steer:
    text: str


class TicketSession(Actor):
    """A ticket agent cut down to the model calls it makes, with tool time in between."""

    def __init__(self, ticket: str, tenant: str, gate: ActorRef, steps: int, run: Run,
                 title_gate: ActorRef | None = None, fallback: ActorRef | None = None):
        self.ticket, self.tenant, self.gate, self.steps, self.run = ticket, tenant, gate, steps, run
        self.title_gate, self.fallback = title_gate, fallback

    async def started(self) -> None:
        self.step, self.attempt, self.call, self.status = 0, 0, "", "running"
        self.run.started[self.ticket] = now()
        if self.title_gate is not None:
            self.title_gate.tell(self._request("title", 400, 50, BACKGROUND))
        self._send()

    def _request(self, kind: str, input_tokens: int, max_tokens: int, priority: int) -> Complete:
        return Complete(f"{self.ticket}/{kind}", self.ticket, self.tenant, input_tokens, max_tokens,
                        now() + self.run.scenario.timeout, self.ctx.self_ref, priority, now())

    def _send(self, gate: ActorRef | None = None) -> None:
        self.attempt += 1
        request = self._request(f"{self.step}/{self.attempt}", 3000 + 1000 * self.step, 2000, AGENT)
        self.call = request.call
        try:
            (gate or self.gate).tell(request)
        except MailboxFull:
            return self._retry(5.0)
        self.ctx.pipe(asyncio.sleep(self.run.scenario.timeout), ("timeout", self.call))

    def _retry(self, after: float) -> None:
        jitter = 1 + random.Random(f"{self.ticket}:{self.attempt}").random()
        self.ctx.pipe(asyncio.sleep(after * jitter), ("retry", self.call))
        self.call = ""

    def _finish(self, status: str) -> None:
        self.status, self.call = status, ""
        self.run.finished[self.ticket] = (now(), status, self.step)
        if len(self.run.finished) == self.run.scenario.tickets:
            self.run.done.set()

    async def receive(self, message: Any) -> None:
        if self.status != "running":
            return
        if isinstance(message, Completion) and message.call.endswith("/steer"):
            self.run.steered = now()
        elif isinstance(message, Steer):
            self.run.steer_sent = now()
            self.gate.tell(self._request("steer", 3000 + 1000 * self.step, 500, INTERACTIVE))
        elif isinstance(message, Completion) and message.call.endswith("/title"):
            self.run.titled[self.ticket] = now()
        elif isinstance(message, Refused) and message.call.endswith(("/steer", "/title")):
            kind = message.call.rsplit("/", 1)[1]
            self.ctx.pipe(asyncio.sleep(max(message.retry_after, 2.0)), (kind,))
        elif isinstance(message, PipeResult) and message.tag == ("steer",):
            self.gate.tell(self._request("steer", 3000 + 1000 * self.step, 500, INTERACTIVE))
        elif isinstance(message, PipeResult) and message.tag == ("title",):
            self.title_gate.tell(self._request("title", 400, 50, BACKGROUND))
        elif isinstance(message, Completion) and message.call == self.call:
            self.step, self.attempt, self.call = self.step + 1, 0, ""
            self.run.first_step.setdefault(self.ticket, now())
            if self.step == self.steps:
                return self._finish("done")
            tool_time = random.Random(f"{self.ticket}:{self.step}").uniform(2.0, 10.0)
            self.ctx.pipe(asyncio.sleep(tool_time), ("tool", self.step))
        elif isinstance(message, Refused) and message.call == self.call:
            if message.reason == "budget":
                return self._finish("stopped")
            if message.reason in ("failed", "circuit open") and self.fallback is not None:
                self.run.fallbacks += 1
                return self._send(self.fallback)  # the small model takes the step
            self._retry(max(message.retry_after, 2.0))
        elif isinstance(message, PipeResult) and message.tag[0] == "tool":
            self._send()
        elif isinstance(message, PipeResult) and message.tag[0] == "retry" and not self.call:
            self._send()
        elif isinstance(message, PipeResult) and message.tag == ("timeout", self.call):
            self.run.timeouts += 1
            self._send()  # a simple agent loop sends the step again at once


class Intake(Actor):
    """The door to the runtime, which starts sessions as a token bucket admits them."""

    def __init__(self, run: Run, start: Any, rate: float, burst: float):
        self.run, self.start, self.rate, self.burst = run, start, rate, burst

    async def started(self) -> None:
        self.bucket = TokenBucket(self.rate, self.burst, now)
        self.waiting = list(self.run.tickets)
        self._admit()

    def _admit(self) -> None:
        while self.waiting and self.bucket.try_take(1):
            self.start(*self.waiting.pop(0))
        if self.waiting:
            self.ctx.pipe(asyncio.sleep(self.bucket.wait_time(1)), "wake")

    async def receive(self, message: Any) -> None:
        self._admit()


@dataclass
class Scenario:
    name: str = ""
    tickets: int = 200
    web: tuple[int, int] = (41, 60)        # the web team's tickets, TICKET-42 among them
    steps: int = 8
    varied_steps: bool = False             # 6 to 12 steps a ticket, for the budget runs
    timeout: float = 120.0                 # the step deadline, as in the companion runtime
    slots: int = 16
    queue: str = "fair"                    # fair, classes (first come by class) or fifo
    limit: int = 0                         # requests the first-come queue holds, 0 for no bound
    per_tenant: int = 0                    # requests the fair queue holds per tenant and class
    shed_expired: bool = True
    admission: tuple[float, float] | None = None   # (tickets a second, burst) at the door
    rpm: float = 10_000
    itpm: float = 10_000_000
    mirror: float | None = None            # local buckets at a share of the limits of the provider
    pause_on_429: bool = True
    breaker: type | None = None            # a breaker class, such as CircuitBreaker
    outages: tuple[tuple[float, float], ...] = ()
    call_timeout: float = 60.0
    titles: str = "none"                   # none, shared or separate
    fallback: bool = False                 # send failed steps to the small model
    budget: str = ""                       # reserve or check
    task_limit: int = 60_000
    tenant_limits: dict[str, int] = field(default_factory=dict)
    steer_at: float | None = None
    horizon: float = 7200.0
    seed: int = 0


@dataclass
class Run:
    scenario: Scenario
    tickets: list[tuple[str, str, int]] = field(default_factory=list)
    started: dict[str, float] = field(default_factory=dict)
    finished: dict[str, tuple[float, str, int]] = field(default_factory=dict)
    first_step: dict[str, float] = field(default_factory=dict)
    titled: dict[str, float] = field(default_factory=dict)
    done: asyncio.Event = field(default_factory=asyncio.Event)
    timeouts: int = 0
    fallbacks: int = 0
    steer_sent: float | None = None
    steered: float | None = None
    gate: Any = None
    titler: Any = None
    provider: Any = None
    budgets: dict[str, Budget] = field(default_factory=dict)
    end: float = 0.0


def _queue(s: Scenario) -> Any:
    if s.queue == "fair":
        return FairQueue(quantum=10_000, per_tenant=s.per_tenant)
    return ArrivalQueue(classes=s.queue == "classes", limit=s.limit)


def _gate(s: Scenario, run: Run, provider: SimProvider, slots: int) -> ModelGate:
    buckets = ()
    if s.mirror:
        share = s.mirror
        buckets = ((TokenBucket(s.rpm / 60 * share, s.rpm / 60 * 6 * share, now), lambda r: 1),
                   (TokenBucket(s.itpm / 60 * share, s.itpm / 60 * 6 * share, now), lambda r: r.input_tokens))
    budgets = None
    if s.budget:
        kind = Budget if s.budget == "reserve" else CheckedBudget
        tenants = {name: kind(limit) for name, limit in s.tenant_limits.items()}
        for ticket, tenant, _ in run.tickets:
            run.budgets[ticket] = kind(s.task_limit, tenants.get(tenant))
        run.budgets.update({f"tenant:{k}": v for k, v in tenants.items()})
        budgets = lambda request: run.budgets.get(request.task)
    breaker = s.breaker(now) if s.breaker else None
    return ModelGate(provider, _queue(s), slots=slots, buckets=buckets, budgets=budgets, breaker=breaker,
                     call_timeout=s.call_timeout, shed_expired=s.shed_expired, pause_on_429=s.pause_on_429)


def run(s: Scenario) -> Run:
    async def main() -> Run:
        result = Run(s)
        for n in range(1, s.tickets + 1):
            tenant = "web" if s.web[0] <= n <= s.web[1] else "data"
            steps = random.Random(f"{s.seed}:steps:{n}").randint(6, 12) if s.varied_steps else s.steps
            result.tickets.append((f"TICKET-{n}", tenant, steps))
        system = await ActorSystem(workers=4).start()
        result.provider = SimProvider(s.rpm, s.itpm, seed=s.seed, outages=s.outages)
        gate_ref = system.spawn(lambda: _gate(s, result, result.provider, s.slots), "models", priority=0)
        await asyncio.sleep(0)
        result.gate = gate_ref._cell.actor
        title_ref = gate_ref if s.titles == "shared" else None
        small_ref = None
        if s.titles == "separate" or s.fallback:
            small = SimProvider(10_000, 10_000_000, seed=s.seed + 1, tokens_per_second=120.0)
            small_ref = system.spawn(lambda: ModelGate(small, ArrivalQueue(), slots=4), "small", priority=0)
            await asyncio.sleep(0)
            result.titler = small_ref._cell.actor
        if s.titles == "separate":
            title_ref = small_ref
        fallback = small_ref if s.fallback else None

        def start(ticket: str, tenant: str, steps: int) -> ActorRef:
            return system.spawn(lambda: TicketSession(ticket, tenant, gate_ref, steps, result, title_ref,
                                                      fallback), ticket)

        refs: dict[str, ActorRef] = {}
        if s.admission:
            def admitted(ticket: str, tenant: str, steps: int) -> None:
                refs[ticket] = start(ticket, tenant, steps)
            system.spawn(lambda: Intake(result, admitted, *s.admission), "intake")
        else:
            for ticket, tenant, steps in result.tickets:
                refs[ticket] = start(ticket, tenant, steps)
        if s.steer_at is not None:
            await asyncio.sleep(s.steer_at)
            refs["TICKET-42"].tell(Steer("explain the patch before you deploy it"), urgent=True)
        try:
            await asyncio.wait_for(result.done.wait(), s.horizon - now())
        except asyncio.TimeoutError:
            pass
        result.end = now()
        await system.shutdown()
        return result

    return simulate(main)


def percentile(values: list[float], q: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(q * len(ordered)))] if ordered else float("nan")


def summary(r: Run) -> dict[str, Any]:
    done = {t: f for t, f in r.finished.items() if f[1] == "done"}
    durations = [done[t][0] - r.started[t] for t in done]
    g = r.gate.stats
    return {
        "done": len(done),
        "makespan_min": max((f[0] for f in done.values()), default=float("nan")) / 60,
        "median_min": statistics.median(durations) / 60 if durations else float("nan"),
        "p95_min": percentile(durations, 0.95) / 60,
        "ticket42_min": done["TICKET-42"][0] / 60 if "TICKET-42" in done else float("nan"),
        "calls": g["calls"], "completed": g["completed"], "wasted": g["wasted"],
        "rate_limited": g["rate_limited"], "refused": g["overloaded"] + g["expired"],
        "timeouts": r.timeouts,
    }
