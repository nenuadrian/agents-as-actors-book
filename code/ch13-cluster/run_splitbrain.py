"""Runs the split-brain scenario under 200 seeds per design and counts stale writes."""
import statistics

from splitbrain import DESIGNS, scenario
from vtime import run

print(f"{'':<18}{'runs with':>12}{'stale writes':>15}{'runs with a':>14}{'refused':>10}{'finished':>10}")
print(f"{'':<18}{'two writers':>12}{'applied':>15}{'stale write':>14}{'writes':>10}{'runs':>10}")
takeover, where = {}, {}
for design in DESIGNS:
    results = [run(scenario, seed, design) for seed in range(200)]
    print(f"{design:<18}{sum(r['holders'] > 1 for r in results):>12}"
          f"{sum(r['stale'] for r in results):>15}{sum(r['stale'] > 0 for r in results):>14}"
          f"{sum(r['refused'] for r in results):>10}{sum(r['finished'] > 0 for r in results):>10}")
    takeover[design] = [t - r["cut"] for r in results for n in r["nodes"].values()
                        for t, line in n.log if "with token 2" in line]
    where[design] = sorted({name for r in results for name, s in r["services"].items()
                            if s.stale or s.refused})
delays = takeover["leases"]
print(f"with leases, a new holder started {statistics.fmean(delays):.1f} s after the cut "
      f"({min(delays):.1f} to {max(delays):.1f} s)")
print(f"services with stale or refused writes, leases: {', '.join(where['leases'])}, "
      f"fencing: {', '.join(where['leases and fencing'])}")
