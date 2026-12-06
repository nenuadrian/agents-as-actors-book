import random
from collections import Counter

from compare import compare, net_rewards
from fitq import fit_q, greedy
from rules import escalation_rule, fit_budget, threshold_policy
from simulator import run_task

LAM = 1 / 200_000
TEST = range(200_000, 202_000)


def always(name):
    return lambda obs, allowed: (fit_budget(name, allowed), {})


def exploring(policy, epsilon, seed):
    """Wraps a deterministic policy, logging the chance of the option it returns."""
    rng = random.Random(seed)
    def behave(obs, allowed):
        explore = rng.random() < epsilon
        preferred, scores = policy(obs, allowed)
        choice = rng.choice(allowed) if explore else preferred
        chance = epsilon / len(allowed) + (1 - epsilon) * (choice == preferred)
        return choice, {**scores, "p": chance}
    return behave


def tune_threshold(seeds, lam):
    grid = [round(0.05 * i, 2) for i in range(4, 17)]
    def mean_net(theta):
        runs = net_rewards(threshold_policy(theta), seeds)
        return sum(r - lam * t for r, t in runs) / len(runs)
    scores = {theta: mean_net(theta) for theta in grid}
    return max(scores, key=scores.get)


def logs_for(seed, epsilon=0.3, n=5_000):
    behavior = exploring(escalation_rule, epsilon, seed)
    return [run_task(behavior, s) for s in range(100_000, 100_000 + n)]


if __name__ == "__main__":
    theta = tune_threshold(range(5_000), LAM)
    print("theta", theta)
    q = fit_q(logs_for(1), LAM)
    for name, pol in [("always quick", always("quick")), ("always deliberate", always("deliberate")),
                      ("escalation rule", escalation_rule), (f"threshold {theta}", threshold_policy(theta)),
                      ("SMDP table", greedy(q))]:
        c = compare(pol, escalation_rule, TEST, LAM)
        runs = net_rewards(pol, TEST)
        wrong = sum(r == -1 for r, _ in runs) / len(runs)
        stopped = sum(r == 0 for r, _ in runs) / len(runs)
        print(f"{name:18s}", {k: [round(x, 3) for x in v] for k, v in c.items()}, "wrong", wrong, "stopped", stopped)
    for seed in (7, 11):
        qs = fit_q(logs_for(seed), LAM)
        c = compare(greedy(qs), threshold_policy(theta), TEST, LAM)
        print("table seed", seed, "net", [round(x, 3) for x in c["net"]], "gain over threshold", [round(x, 3) for x in c["gain"]])
    c = compare(greedy(q), threshold_policy(theta), TEST, LAM)
    print("table seed 1 gain over threshold", [round(x, 3) for x in c["gain"]])
    q0 = fit_q(logs_for(1, epsilon=0.0), LAM)
    c0 = compare(greedy(q0), escalation_rule, TEST, LAM)
    print("eps 0: pairs", len(q0), "vs", len(q), {k: [round(x, 3) for x in v] for k, v in c0.items()})
