"""Shrinks the failing seeds of the campaign against the temporary reviewer and replays one."""

from collections import Counter

from sim import Fault, campaign, fault_plan, shrink, simulate
from test_units import BUGGY
from ticket import TASK, Settings


def short(line: str) -> str:
    """A trace line with the paths of the session and reviewers abbreviated for print."""
    return (
        line.strip()
        .replace(f"/sessions/{TASK}/reviewer-toolu_", "reviewer-")
        .replace(f"/sessions/{TASK}", "session")
    )


print("seed 0 shrinks to", ", ".join(str(f) for f in shrink(0, fault_plan(0), BUGGY)))
runs = campaign(range(300), count=5, settings=BUGGY)
plans = [shrink(run.seed, run.faults, BUGGY) for run in runs if not run.ok]
sizes = Counter(len(plan) for plan in plans)
print(
    f"{len(plans)} failing plans shrink to {sizes[1]} of one fault, {sizes[2]} of two"
    f" and {sizes[3]} of three"
)
kinds = Counter(plan[0].kind for plan in plans if len(plan) == 1)
print("single faults:", ", ".join(f"{kind} {n}" for kind, n in kinds.most_common()))

plan = [Fault(13.2, "crash_model", "/models/main")]
first, again = simulate(0, plan, settings=BUGGY), simulate(0, plan, settings=BUGGY)
print(f"replay of seed 0, trace {first.digest}, then {again.digest}")
for line in first.trace[20:29]:
    print(short(line))
fixed = simulate(0, plan, settings=Settings())
print("transient:", short(next(l for l in fixed.trace if "reviewer" in l and "incarnation" in l)))
