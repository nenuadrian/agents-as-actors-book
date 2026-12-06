"""Deploys ticket@2 while twelve sessions are mid-task on ticket@1, under three policies."""
import random

from state import SessionState
from versions import BEHAVIORS, behavior_for_step, step

TASKS = [f"TICKET-{n}" for n in range(42, 54)]

print(f"{'policy':<9}{'refused calls':>14}{'v1 replies':>12}{'v2 replies':>12}"
      f"{'v1 needed for':>15}")
for policy in ("pin", "boundary", "swap"):
    refused = v1_after = v2_after = v1_needed = 0
    for task in TASKS:
        rng, state, log = random.Random(task), SessionState(), []

        def record(kind: str, payload: dict) -> None:
            log.append((kind, payload))
            state.apply(kind, payload)

        record("task", {"text": "Fix the missing null check in auth.py", "behavior": "ticket@1"})
        for _ in range(rng.randint(1, 12)):  # progress made before the deployment
            step(state, record, BEHAVIORS["ticket@1"])
        deployed, rounds = len(log), 0
        while state.status == "running":
            version = behavior_for_step(state, "ticket@2", policy)
            if version != state.behavior:
                record("upgraded", {"from": state.behavior, "to": version})
            step(state, record, BEHAVIORS[version])
            rounds += 1
            if version == "ticket@1":
                v1_needed = max(v1_needed, rounds)
        after = log[deployed:]
        refused += sum(p.get("is_error", False) for k, p in after if k == "tool_result")
        v1_after += sum(p["behavior"] == "ticket@1" for k, p in after if k == "model_reply")
        v2_after += sum(p["behavior"] == "ticket@2" for k, p in after if k == "model_reply")
    print(f"{policy:<9}{refused:>14}{v1_after:>12}{v2_after:>12}{v1_needed:>9} steps")
