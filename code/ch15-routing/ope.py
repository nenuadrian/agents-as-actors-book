import random, statistics, sys
sys.path.insert(0, '.')
import router as R
from sim import *

W = 0.1
def run(eps, n, seed, break_props=False):
    rng = random.Random(seed)
    train = log_with(lambda x: static_rule(x), eps, n, rng, W)
    test = log_with(lambda x: static_rule(x), eps, n, rng, W)
    target_models = fit(train)
    target = R.greedy_policy(target_models, W)
    # reward model fitted on the training half (cross-fitting keeps it independent of the test half)
    rm = lambda x, a: R.net_reward(target_models[a], x, W)
    if break_props:
        for r in test:  # recompute propensities as if the static rule had been deterministic
            r["propensity"] = 1.0 if r["arm"] == static_rule(r["context"]) else 1.0
    est = R.estimate_value(test, target, rm, W)
    dm = statistics.fmean(sum(p * rm(r["context"], a) for a, p in target(r["context"]).items()) for r in test)
    tv = true_value(target, W, n=20000, seed=seed + 1000)
    return est, dm, tv

for eps, brk in [(0.1, False), (0.3, False), (0.1, True), (0.0, False)]:
    rows = [run(eps, 2000, s, brk) for s in range(40)]
    errs = {k: [r[0][k] - r[2] for r in rows] for k in ("ips", "snips", "dr")}
    errs["dm"] = [r[1] - r[2] for r in rows]
    print(f"eps {eps} broken {brk}: true mean {statistics.fmean(r[2] for r in rows):.4f}  ess {statistics.fmean(r[0]['effective_n'] for r in rows):.0f}")
    for k, e in errs.items():
        print(f"   {k:6s} bias {statistics.fmean(e):+.4f}  sd {statistics.stdev(e):.4f}")
