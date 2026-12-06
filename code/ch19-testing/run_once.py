"""Runs TICKET-42 without faults on virtual time, twice under one seed and once under another."""

from sim import simulate

print("seed  status  virtual s  real ms  model calls  trace")
for seed in (0, 0, 1):
    run = simulate(seed, [])
    print(
        f"{seed:>4}  {run.status:<6}  {run.virtual_seconds:>9.2f}  {1000 * run.real_seconds:>7.0f}"
        f"  {run.model_calls:>11}  {run.digest}"
    )
