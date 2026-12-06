"""The measurements of Chapter 12, all on virtual time with seed 0.

    python experiments.py              runs them all
    python experiments.py overload     runs one, by name
"""
from __future__ import annotations

import statistics
import sys
from typing import Any

from governance import CircuitBreaker
from workload import Scenario, percentile, run, summary

FAIR = dict(queue="fair", per_tenant=16)


def minutes(seconds: float) -> str:
    return f"{seconds / 60:.1f} min"


def overload() -> None:
    alone = run(Scenario(tickets=1, web=(1, 1)))
    latency = statistics.mean(f - d for (*_, d, f, _) in run(Scenario(queue="fifo", limit=32)).gate.log)
    print(f"one ticket alone: {minutes(alone.finished['TICKET-1'][0])}, mean call {latency:.1f} s, 16 slots")
    print(f"{'policy':<26}{'done':>5}{'last done':>11}{'median done':>13}{'median':>11}{'wasted calls':>19}")
    for name, s in [("unbounded queue", Scenario(queue="fifo", shed_expired=False)),
                    ("unbounded, expired shed", Scenario(queue="fifo")),
                    ("bounded queue of 32", Scenario(queue="fifo", limit=32)),
                    ("token bucket at the door", Scenario(queue="fifo", limit=32, admission=(0.18, 10)))]:
        d = summary(r := run(s))
        ends = [f[0] for f in r.finished.values() if f[1] == "done"]  # from the start of the backfill
        last = minutes(d["makespan_min"] * 60) if d["done"] else "-"
        middle = minutes(statistics.median(ends)) if d["done"] else "-"
        median = minutes(d["median_min"] * 60) if d["done"] else "-"  # from the start of the session
        print(f"{name:<26}{d['done']:>5}{last:>11}{middle:>13}{median:>11}{d['wasted']:>9,} of {d['completed']:>6,}")


def priority() -> None:
    for name, queue in [("first come, first served", "fifo"), ("priority classes", "classes")]:
        r = run(Scenario(queue=queue, limit=32, steer_at=120))
        print(f"{name:<26} the question on TICKET-42 answered after {r.steered - r.steer_sent:.1f} s")


def fairness() -> None:
    print(f"{'queue':<26}{'TICKET-42':>10}{'web done':>10}{'data done':>11}{'web share, first 5 min':>24}")
    for name, s in [("first come, bounded", Scenario(queue="fifo", limit=32)),
                    ("deficit round robin", Scenario(**FAIR))]:
        r = run(s)
        web = [f[0] for t, f in r.finished.items() if s.web[0] <= int(t.split("-")[1]) <= s.web[1]]
        data = [f[0] for t, f in r.finished.items() if not s.web[0] <= int(t.split("-")[1]) <= s.web[1]]
        early = [tenant for (_, tenant, _, _, _, finished, _) in r.gate.log if finished <= 300]
        share = early.count("web") / len(early)
        print(f"{name:<26}{minutes(r.finished['TICKET-42'][0]):>10}{minutes(max(web)):>10}"
              f"{minutes(max(data)):>11}{share:>23.0%}")


def budgets() -> None:
    print(f"{'budget':<26}{'over 60,000':>12}{'most over':>11}{'stopped':>9}{'web spent of 600,000':>22}")
    for name, kind in [("check what was spent", "check"), ("reserve the worst case", "reserve")]:
        r = run(Scenario(**FAIR, varied_steps=True, budget=kind, tenant_limits={"web": 600_000}))
        tasks = [b for t, b in r.budgets.items() if t.startswith("TICKET")]
        over = [b.spent - b.limit for b in tasks if b.spent > b.limit]
        stopped = sum(1 for f in r.finished.values() if f[1] == "stopped")
        print(f"{name:<26}{len(over):>12}{max(over, default=0):>11,}{stopped:>9}"
              f"{r.budgets['tenant:web'].spent:>22,}")


def rate_limits() -> None:
    print(f"{'on a 429':<30}{'429s':>8}{'calls':>8}{'last done':>11}{'TICKET-42':>11}")
    limits = dict(**FAIR, slots=32, rpm=120, itpm=400_000)
    for name, extra in [("retry the request", dict(pause_on_429=False)),
                        ("pause the gate", dict()),
                        ("pause, buckets at 95%", dict(mirror=0.95))]:
        d = summary(run(Scenario(**limits, **extra)))
        print(f"{name:<30}{d['rate_limited']:>8,}{d['calls']:>8,}{minutes(d['makespan_min'] * 60):>11}"
              f"{minutes(d['ticket42_min'] * 60):>11}")


class TracedBreaker(CircuitBreaker):
    """Records when the breaker changes state, for the trace that the chapter reports."""

    def __setattr__(self, name: str, value: Any) -> None:
        if name == "state" and value != getattr(self, "state", None):
            self.__dict__.setdefault("changes", []).append((self.clock(), value))
        super().__setattr__(name, value)


def breaker() -> None:
    print(f"{'outage from 5 to 10 min':<26}{'calls failed':>13}{'refused at once':>17}{'last done':>11}")
    outage = dict(**FAIR, outages=((300.0, 600.0),), call_timeout=30.0)
    traces = []
    for name, extra in [("no breaker", dict()), ("circuit breaker", dict(breaker=TracedBreaker))]:
        r = run(Scenario(**outage, **extra))
        stats = r.gate.stats
        print(f"{name:<26}{stats['failed']:>13}{stats['circuit open']:>17}"
              f"{minutes(summary(r)['makespan_min'] * 60):>11}")
        after = min(dispatched for (*_, dispatched, _, _) in r.gate.log if dispatched >= 600)
        traces.append(f"first call after the outage, {name}: {after:.1f} s")
    print(*traces, sep="\n")
    changes = [f"{state} at {t:.1f} s" for t, state in r.gate.breaker.changes[1:]]
    for i in range(0, len(changes), 4):
        print(f"{'breaker' if i == 0 else '':<8}" + ", ".join(changes[i:i + 4]))


def bulkheads() -> None:
    print(f"{'titles':<24}{'first step, mean':>17}{'titled in time':>16}{'title p95':>11}{'refused':>9}")
    for name, s in [("no titles", Scenario(queue="fifo", limit=64)),
                    ("on the main model", Scenario(queue="fifo", limit=64, titles="shared")),
                    ("main model, low class", Scenario(queue="classes", limit=64, titles="shared")),
                    ("on a model actor apart", Scenario(queue="fifo", limit=64, titles="separate"))]:
        r = run(s)
        first = statistics.mean(r.first_step[t] - r.started[t] for t in r.first_step)
        titles = [r.titled[t] - r.started[t] for t in r.titled]
        p95 = f"{percentile(titles, 0.95):.1f} s" if titles else "-"
        print(f"{name:<24}{first:>15.1f} s{len(titles):>9} of 200{p95:>11}{r.gate.stats['overloaded']:>9,}")


EXPERIMENTS = {"overload": overload, "priority": priority, "fairness": fairness, "budgets": budgets,
               "rate_limits": rate_limits, "breaker": breaker, "bulkheads": bulkheads}

if __name__ == "__main__":
    for name in sys.argv[1:] or EXPERIMENTS:
        print(f"== {name}")
        EXPERIMENTS[name]()
