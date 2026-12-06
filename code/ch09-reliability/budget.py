"""The five steps of TICKET-42 as a budget problem, with the constraint that binds, step by step.

The success and detection rates are illustrative and follow the pattern of the chapter, in which steps where
the model reasons fail more often and sit behind judges, and tool steps sit behind exit codes and health checks.
"""
from __future__ import annotations

from math import prod

import reliability as rel

# step, tool, per-attempt success p, detector, detection delta
STEPS = [
    ("investigate", "read_file", 0.92, "judge on the findings", 0.75),
    ("edit", "write_file", 0.85, "reviewer sub-agent", 0.80),
    ("test", "run_tests", 0.95, "exit code", 0.99),
    ("deploy", "deploy_to_staging", 0.97, "health check", 0.97),
    ("report", "comment_on_ticket", 0.99, "judge on the comment", 0.70),
]
K = 2


def table() -> None:
    print(f"{'step':<12}{'detector':<23}{'p':>5}{'delta':>6}{'R_2':>8}{'ceiling':>9}{'k*':>4}  binds")
    cols = {"bare": [], "perfect": [], "judged": [], "ceiling": []}
    for name, _, p, detector, delta in STEPS:
        r_k, top = rel.judged(p, K, delta), rel.ceiling(p, delta)
        binds = "judge" if 1 - top > top - r_k else "budget"
        k_star = rel.restarts_to_reach(p, delta, 1e-4)
        print(f"{name:<12}{detector:<23}{p:>5.2f}{delta:>6.2f}{r_k:>8.4f}{top:>9.4f}{k_star:>4}  {binds}")
        for key, value in zip(cols, (p, rel.restarts(p, K), r_k, top)):
            cols[key].append(value)
    print(f"{'whole run':<40}{prod(cols['judged']):>14.4f}{prod(cols['ceiling']):>9.4f}")
    print(f"bare chain {prod(cols['bare']):.4f}, perfect detection at k 2 {prod(cols['perfect']):.4f}")


def options() -> None:
    """What one more restart buys against what a better judge buys, for the whole run."""
    base = [(p, K, d) for _, _, p, _, d in STEPS]
    run = lambda steps: prod(rel.judged(p, k, d) for p, k, d in steps)
    print(f"\n{'option':<42}{'run':>8}{'gain':>9}{'attempts':>10}")
    rows = [("baseline, k 2 on all steps", base)]
    rows.append(("k 5 on all steps", [(p, 5, d) for p, _, d in base]))
    for i, (name, *_rest) in enumerate(STEPS):
        if name in ("investigate", "edit", "report"):
            better = list(base)
            better[i] = (base[i][0], K, 0.95)
            rows.append((f"{name} judge at 0.95", better))
    all_better = [(p, K, 0.95 if d < 0.95 else d) for p, _, d in base]
    rows.append(("all three judges at 0.95", all_better))
    rows.append(("all three judges at 0.95, k 1", [(p, 1, d) for p, _, d in all_better]))
    for label, steps in rows:
        cost = sum(rel.attempts(p, k, d) for p, k, d in steps)
        print(f"{label:<42}{run(steps):>8.4f}{run(steps) - run(base):>+9.4f}{cost:>10.3f}")
    print(f"session restarts K 3 over the baseline: {rel.session(base, 3):.4f}")
    print(f"session judge at 0.5 over the baseline, K 1: {rel.session(base, 1, 0.5):.4f}")


if __name__ == "__main__":
    table()
    options()
