"""Service level indicators for the ticket agent, over seeded fault campaigns.

A run plays TICKET-42 on virtual time under three faults drawn from the seed, as
the simulator does, placed in the first 25 seconds while the task still runs. A
watcher on the bus records disruptions and recoveries, a meter on the providers
counts tokens, and the services report the deployments and comments made. It
compares two designs, the runtime as shipped and a variant whose effect keys
come from the call ids the model issues and whose tools have no lookup.
"""
from __future__ import annotations

import asyncio
import math
import statistics
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

from agents_as_actors import Runtime, RuntimeConfig
from agents_as_actors.examples.ticket import SAMPLE_TICKET, TicketAgent
from agents_as_actors.sim import VirtualTimeLoop, _inject, fault_plan

NAMES = {"failed": "a crash", "model_retry": "a model retry",
         "tool_error": "a tool error"}


class CallKeys(TicketAgent):
    """The ticket agent with effects keyed by call id and no way to look one up."""

    def tools(self, runtime: Runtime):
        tools = super().tools(runtime)
        for tool in tools:
            if tool.name in ("deploy_to_staging", "comment_on_ticket"):
                tool.key_scope, tool.lookup = "call", None
        return tools


@dataclass
class Run:
    seed: int
    status: str = "unfinished"
    effects: dict = field(default_factory=dict)  # deployments and comments made
    tokens: int = 0  # as the providers bill them
    recoveries: list[tuple[str, float]] = field(default_factory=list)

    @property
    def success(self) -> bool:
        """Judged by the outcome in the world, beyond the status of the session."""
        return self.status == "done" and all(n == 1 for n in self.effects.values())

    @property
    def duplicated(self) -> bool:
        return any(n > 1 for n in self.effects.values())


async def play(seed: int, app: TicketAgent, state: Path, faults: int) -> Run:
    loop = asyncio.get_running_loop()
    config = RuntimeConfig(state, model="scripted", latency=(0.5, 4.0), seed=seed,
                           tests="in-process")
    runtime = await Runtime(app, config).start()
    run, broken = Run(seed), []  # the disruption still waiting for a recovery

    def watch(event) -> None:
        task, role = event.data.get("task", ""), event.data.get("role")
        if not (task.startswith("TICKET-42")
                or event.path.startswith("/sessions/TICKET-42")):
            return
        if event.kind in ("failed", "model_retry") or role == "tool_error":
            if not broken:  # a crash, a retried model call or a failed tool call
                broken.append((NAMES[role or event.kind], loop.time()))
        elif broken and (role == "tool_result" or event.kind == "model_reply"
                         and not event.data.get("error")):
            kind, at = broken.pop()  # the first step forward since then
            run.recoveries.append((kind, loop.time() - at))

    def inject(fault) -> None:
        if run.status == "unfinished":
            _inject(runtime, fault, "TICKET-42")

    def meter(provider) -> None:
        complete = provider.complete

        async def metered(*args, **kwargs):
            reply = await complete(*args, **kwargs)
            run.tokens += sum(reply.usage.values())
            return reply
        provider.complete = metered

    meter(runtime.main_model), meter(runtime.small_model)
    runtime.system.events.subscribe(watch)
    task = await runtime.submit(SAMPLE_TICKET)
    for fault in fault_plan(seed, list(runtime.tools), faults, horizon=25.0):
        loop.call_at(fault.at, inject, fault)
    try:
        run.status = (await runtime.wait(task, timeout=900)).data["status"]
    except asyncio.TimeoutError:
        pass
    run.effects = runtime.app.effects(task)
    await runtime.stop()
    return run


def campaign(app_class, seeds: range, faults: int = 3) -> list[Run]:
    runs = []
    for seed in seeds:
        with tempfile.TemporaryDirectory() as state:
            with asyncio.Runner(loop_factory=VirtualTimeLoop) as runner:
                runs.append(runner.run(play(seed, app_class(), Path(state), faults)))
    return runs


def wilson(successes: int, n: int, z: float = 1.96) -> tuple[float, float]:
    """The Wilson score interval for a proportion, at about 95 percent."""
    p = successes / n
    center = (p + z * z / (2 * n)) / (1 + z * z / n)
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    return center - half, center + half


def p95(values: list[float]) -> float:
    return sorted(values)[math.ceil(0.95 * len(values)) - 1]


def report(name: str, runs: list[Run], baseline_tokens: float) -> None:
    n, ok = len(runs), sum(run.success for run in runs)
    done = sum(run.status == "done" for run in runs)
    low, high = wilson(ok, n)
    duplicated = sum(run.duplicated for run in runs)
    recoveries = [seconds for run in runs for _, seconds in run.recoveries]
    cost = sum(run.tokens for run in runs) / max(ok, 1)
    print(name)
    print(f"  reported done        {done}/{n}")
    print(f"  task success         {ok}/{n} = {ok / n:.1%}  "
          f"(95% interval {low:.1%} to {high:.1%})")
    print(f"  duplicate effects    {duplicated}/{n} runs = {duplicated / n:.1%}")
    print(f"  time to recovery     median {statistics.median(recoveries):.1f}s, "
          f"p95 {p95(recoveries):.1f}s, over {len(recoveries)} disruptions")
    print(f"  tokens per success   {cost:,.0f}, against {baseline_tokens:,.0f} "
          f"with no faults")


def main(n: int = 200) -> None:
    calm = campaign(TicketAgent, range(n), faults=0)
    baseline = statistics.mean(run.tokens for run in calm)
    shipped = campaign(TicketAgent, range(n))
    report("runtime as shipped, effect keys per task with lookups", shipped,
           baseline)
    by_kind: dict[str, list[float]] = {}
    for run in shipped:
        for kind, seconds in run.recoveries:
            by_kind.setdefault(kind, []).append(seconds)
    for kind, values in sorted(by_kind.items()):
        print(f"    after {kind:<14} {len(values):>3} times, "
              f"median {statistics.median(values):.1f}s, p95 {p95(values):.1f}s")
    report("effect keys per call, no lookups", campaign(CallKeys, range(n)),
           baseline)


if __name__ == "__main__":
    main(*(int(arg) for arg in sys.argv[1:]))
