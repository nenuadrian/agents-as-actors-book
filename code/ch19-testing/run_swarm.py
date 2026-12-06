"""Looks for the ledger that trusts a pending record with campaigns, mixed and swarm."""

import time

from sim import fault_plan, simulate
from ticket import Settings

TRUSTING = Settings(check_pending=False)
started = time.perf_counter()
for name, kinds in (("all seven kinds", None), ("crashes of tools", ("crash_tool",))):
    plans = {seed: fault_plan(seed, 5, kinds=kinds) if kinds else None for seed in range(3000)}
    failed = [
        seed for seed, plan in plans.items() if not simulate(seed, plan, settings=TRUSTING).ok
    ]
    print(f"{name:<19}{len(failed):>3} of 3000 seeds fail, the first {failed[:3]}")
print(f"6000 runs in {time.perf_counter() - started:.0f} real seconds")
