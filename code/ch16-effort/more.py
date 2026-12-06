import math, statistics as st
from collections import Counter, defaultdict
from experiments import *
from fitq import state_key

logs = logs_for(1)

def J(pol, lam):
    runs = net_rewards(pol, TEST); return sum(r - lam*t for r,t in runs)/len(runs)

print("price sweep")
for per in (50_000, 100_000, 200_000, 400_000, 1_000_000):
    lam = 1/per
    theta = tune_threshold(range(5_000), lam)
    q = fit_q(logs, lam)
    print(per, "theta", theta, "quick", round(J(always("quick"), lam),3), "delib", round(J(always("deliberate"), lam),3),
          "rule", round(J(escalation_rule, lam),3), "thr", round(J(threshold_policy(theta), lam),3), "table", round(J(greedy(q), lam),3))

def fit_q_shaped(episodes, lam, extra, gamma=1.0, sweeps=30):
    """extra(obs, option, next_obs, seconds) is added to the step's reward."""
    steps = []
    for reward, trace in episodes:
        for i, (obs, option, tokens, seconds) in enumerate(trace):
            nxt = trace[i + 1][0] if i + 1 < len(trace) else None
            after = state_key(nxt) if nxt else None
            steps.append((state_key(obs), option, lam * tokens - extra(obs, option, nxt, seconds, gamma), gamma ** seconds, after, reward))
    q = {}
    for _ in range(sweeps):
        best = {}
        for (state, _), value in q.items():
            best[state] = max(value, best.get(state, value))
        targets = defaultdict(list)
        for state, option, cost, discount, after, reward in steps:
            future = reward if after is None else best.get(after, 0.0)
            targets[state, option].append(-cost + discount * future)
        q = {pair: sum(v) / len(v) for pair, v in targets.items()}
    return q

def report(name, q):
    pol = greedy(q)
    c = compare(pol, escalation_rule, TEST, LAM)
    runs = [run_task(pol, s) for s in TEST]
    opts = Counter(o for r, tr in runs for _, o, _, _ in tr)
    print(name, {k: [round(x, 3) for x in v] for k, v in c.items()},
          "stopped", sum(r == 0 for r, _ in runs)/len(runs), "wrong", sum(r == -1 for r, _ in runs)/len(runs),
          "per task", {k: round(v/len(runs), 2) for k, v in opts.items()})

report("plain", fit_q(logs, LAM))
report("bonus 0.05", fit_q_shaped(logs, LAM, lambda o, opt, n, s, g: 0.05 if opt == "gather" else 0.0))
report("bonus 0.02", fit_q_shaped(logs, LAM, lambda o, opt, n, s, g: 0.02 if opt == "gather" else 0.0))
phi = lambda obs: 0.05 * obs["gathered"] if obs else 0.0
report("potential 0.05", fit_q_shaped(logs, LAM, lambda o, opt, n, s, g: g ** s * phi(n) - phi(o)))
for gamma in (0.999, 0.995):
    q = fit_q(logs, LAM, gamma=gamma)
    runs = [run_task(greedy(q), s) for s in TEST]
    opts = Counter(o for r, tr in runs for _, o, _, _ in tr)
    print("gamma", gamma, "success", sum(r==1 for r,_ in runs)/len(runs), "mean seconds", round(sum(sum(x[3] for x in tr) for _,tr in runs)/len(runs),1), {k: round(v/len(runs), 2) for k, v in opts.items()})
q = fit_q(logs, LAM)
runs = [run_task(greedy(q), s) for s in TEST]
print("gamma 1 mean seconds", round(sum(sum(x[3] for x in tr) for _,tr in runs)/len(runs),1))
a = [r - LAM*t for r, t in net_rewards(threshold_policy(0.5), TEST)]
b = [r - LAM*t for r, t in net_rewards(escalation_rule, TEST)]
d = [x - y for x, y in zip(a, b)]
n = len(d)
print("corr", round(st.correlation(a, b),3), "paired se", round(st.stdev(d)/math.sqrt(n),4), "unpaired se", round(math.sqrt(st.variance(a)/n + st.variance(b)/n),4),
      "sd a", round(st.stdev(a),3), "sd b", round(st.stdev(b),3), "sd d", round(st.stdev(d),3))
print("n paired", round(((1.96+0.84)*st.stdev(d)/0.05)**2), "n per arm unpaired", round((1.96+0.84)**2*(st.variance(a)+st.variance(b))/0.05**2))
q100 = fit_q(logs, LAM, sweeps=100)
loops = sum(state_key(a[0]) == state_key(b[0]) for _, tr in logs for a, b in zip(tr, tr[1:]))
print("transitions back to the same coarse state", loops, "of", sum(len(tr) - 1 for _, tr in logs),
      "largest change between 30 and 100 sweeps", f"{max(abs(q[k] - q100[k]) for k in q):.1e}")
print("returns per choice and state at sd 0.7", round(2 * ((1.96 + 0.84) * 0.7 / 0.05) ** 2))
