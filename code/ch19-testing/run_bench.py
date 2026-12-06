"""The runtime against the simple agent loop at four horizons, 200 shared fault plans per horizon."""

import time
from math import comb

from bench import bootstrap, mean, median, trial, wilson

TRIALS, PER_MINUTE = 200, 2.0
started = time.perf_counter()
print(f"{'turns':>5} {'arm':<8}{'completed %':>19}{'duplicates %':>19}{'consistent %':>13}")
results, costs = {}, []
for files in (1, 4, 8, 16):
    for arm in ("runtime", "loop"):
        trials = results[files, arm] = [trial(s, files, arm, PER_MINUTE) for s in range(TRIALS)]
        done = [t for t in trials if t.done]
        p, low, high = wilson(len(done), TRIALS)
        d, dlow, dhigh = wilson(sum(t.duplicated for t in trials), TRIALS)
        consistent = sum(t.consistent for t in trials) / TRIALS
        print(
            f"{2 * files + 5:>5} {arm:<8}{100 * p:>6.1f} [{100 * low:4.1f}, {100 * high:5.1f}]"
            f"{100 * d:>6.1f} [{100 * dlow:4.1f}, {100 * dhigh:5.1f}]{100 * consistent:>13.1f}"
        )
        tokens = sum(t.tokens for t in trials) / len(done) / 1000  # per completed task
        recovered = mean([r for t in trials for r in t.recoveries])
        costs.append((2 * files + 5, arm, median([t.seconds for t in done]), tokens, recovered))
print(f"{'turns':>5} {'arm':<8}{'median s':>9}{'k tokens':>10}{'recovery s':>12}")
for turns, arm, seconds, tokens, recovered in costs:
    print(f"{turns:>5} {arm:<8}{seconds:>9.0f}{tokens:>10.1f}{recovered:>12.1f}")
paired = [r.done - l.done for r, l in zip(results[16, "runtime"], results[16, "loop"])]
gain, low, high = bootstrap(paired, mean)
print(
    f"completion gain at 37 turns, paired over seeds: {100 * gain:.1f} points [{100 * low:.1f}, {100 * high:.1f}]"
)
runtime = [r for t in results[16, "runtime"] for r in t.recoveries]
loop = [r for t in results[16, "loop"] for r in t.recoveries]
for arm, values in (("runtime", runtime), ("loop", loop)):
    value, low, high = bootstrap(values, mean)
    print(
        f"recovery at 37 turns, {arm}: {value:.1f} s [{low:.1f}, {high:.1f}] over {len(values)} session crashes"
    )
for arm in ("runtime", "loop"):
    done = sum(t.done for t in results[16, arm])
    print(f"pass^8 at 37 turns, {arm}: {comb(done, 8) / comb(TRIALS, 8):.3f}")
print(f"{8 * TRIALS} runs in {time.perf_counter() - started:.0f} real seconds")
