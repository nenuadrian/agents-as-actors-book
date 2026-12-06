"""The simulator of the companion runtime, under 200 seeded fault plans,
with keys per call and keys per task.

Needs the companion runtime on the path, as after pip install -e runtime in
the companion repository.
"""
from __future__ import annotations

import statistics
from collections import Counter

from agents_as_actors.examples import EXAMPLES
from agents_as_actors.examples.ticket import TicketAgent
from agents_as_actors.sim import simulate


def scoped(scope: str):
    class Scoped(TicketAgent):
        def tools(self, runtime):
            tools = super().tools(runtime)
            for tool in tools:
                if tool.name in ("deploy_to_staging", "comment_on_ticket"):
                    tool.key_scope = scope
            return tools
    return Scoped


for scope in ("call", "task"):
    EXAMPLES[f"ticket-{scope}"] = scoped(scope)
    results = [simulate(seed, example=f"ticket-{scope}") for seed in range(200)]
    kinds = Counter(f.kind for result in results for f in result.faults)
    failed = [result.seed for result in results if not result.ok]
    print(f"key per {scope}: {len(results)} seeds, {sum(kinds.values())} "
          f"faults, {len(failed)} seeds with a violation")
    print("  " + ", ".join(f"{kind} {n}" for kind, n in sorted(kinds.items())))
    inside = sum(f.at < r.virtual_seconds for r in results for f in r.faults)
    median = statistics.median(r.virtual_seconds for r in results)
    print(f"  {inside} faults fell inside a run, and the median run took "
          f"{median:.1f} s of virtual time")
