"""A synthetic routing world for checking the chapter's claims about learning and off-policy evaluation."""
import math, random, statistics, sys
sys.path.insert(0, '.')
import router as R

PRICES = {"small": (0.1, 0.4), "main": (1.0, 4.0)}   # per thousand tokens, made-up cost units
ARMS = ("main", "small")


def context(rng):
    reviewer = rng.random() < 0.25
    turns = rng.randint(0, 12)
    prompt = 0.6 + 0.5 * turns + rng.random()
    err = 1.0 if rng.random() < 0.15 else 0.0
    return [1.0, 0.0 if reviewer else 1.0, 1.0 if reviewer else 0.0, min(turns, 20) / 20, prompt, err]


def p_success(x, arm):
    reviewer, turns, err = x[2], x[3] * 20, x[5]
    if arm == "main":
        p = 0.95 - 0.004 * turns - 0.05 * err
    else:
        p = 0.92 - 0.035 * turns - 0.30 * err - 0.25 * reviewer
    return min(0.99, max(0.02, p))


def mean_cost(x, arm):
    pin, pout = PRICES[arm]
    return pin * x[4] + pout * 0.25


def outcome(rng, x, arm):
    q = 1.0 if rng.random() < p_success(x, arm) else 0.0
    out = max(0.02, rng.gauss(0.25, 0.08))
    pin, pout = PRICES[arm]
    return q, pin * x[4] + pout * out


def mu(x, arm, weight):
    return p_success(x, arm) - weight * mean_cost(x, arm)


def static_rule(x):
    return "main" if x[2] or x[3] * 20 >= 2 else "small"


def true_value(policy, weight, n=40000, seed=999):
    rng = random.Random(seed)
    xs = [context(rng) for _ in range(n)]
    return statistics.fmean(sum(p * mu(x, a, weight) for a, p in policy(x).items()) for x in xs)


def log_with(rule, eps, n, rng, weight):
    records = []
    for _ in range(n):
        x = context(rng)
        greedy = rule(x)
        probs = {a: eps / 2 + (1 - eps) * (a == greedy) for a in ARMS}
        arm = rng.choices(list(probs), list(probs.values()))[0]
        q, c = outcome(rng, x, arm)
        records.append({"context": x, "arm": arm, "propensity": probs[arm], "probabilities": probs, "quality": q, "cost": c})
    return records


def fit(records):
    models = {a: R.LinearArm(len(R.FEATURES)) for a in ARMS}
    for r in records:
        models[r["arm"]].update(r["context"], quality=r["quality"], cost=r["cost"])
    return models


def online(T, weight, eps, alpha, seed, mode="learned"):
    rng = random.Random(seed)
    models = {a: R.LinearArm(len(R.FEATURES)) for a in ARMS}
    regret = 0.0; reward = 0.0; cost = 0.0
    for t in range(T):
        x = context(rng)
        best = max(mu(x, a, weight) for a in ARMS)
        if mode == "learned":
            scores = {}
            for a in ARMS:
                est, w = models[a].predict(x)
                scores[a] = est["quality"] + alpha * w - weight * est["cost"]
            greedy = max(scores, key=scores.get)
        elif mode == "static":
            greedy = static_rule(x)
        else:
            greedy = mode
        probs = {a: eps / 2 + (1 - eps) * (a == greedy) for a in ARMS}
        arm = rng.choices(list(probs), list(probs.values()))[0]
        q, c = outcome(rng, x, arm)
        models[arm].update(x, quality=q, cost=c)
        regret += best - mu(x, arm, weight)
        reward += q - weight * c; cost += c
    return regret, reward / T, cost / T


if __name__ == "__main__":
    W = 0.1
    print("true values with weight", W)
    for name, pol in [("main", lambda x: {"main": 1.0}), ("small", lambda x: {"small": 1.0}),
                      ("static", lambda x: {static_rule(x): 1.0}),
                      ("oracle", lambda x: {max(ARMS, key=lambda a: mu(x, a, W)): 1.0})]:
        print(f"  {name:7s} {true_value(pol, W):.4f}")
    rng = random.Random(3)
    xs = [context(rng) for _ in range(20000)]
    print("  oracle picks small", sum(1 for x in xs if mu(x, "small", W) > mu(x, "main", W)) / len(xs))
    print("  mean cost main/small", statistics.fmean(mean_cost(x, 'main') for x in xs), statistics.fmean(mean_cost(x, 'small') for x in xs))
    # the mean loss of an arm drawn uniformly at random against the best arm, which exploration costs per draw
    gap = statistics.fmean(max(mu(x, a, W) for a in ARMS) - statistics.fmean(mu(x, a, W) for a in ARMS) for x in xs)
    print(f"  mean loss of a uniform arm {gap:.4f}, times epsilon 0.1 {0.1 * gap:.4f}")
    for mode, eps in [("learned", 0.0), ("learned", 0.05), ("learned", 0.1), ("static", 0.1), ("static", 0.0), ("main", 0.0)]:
        rs = [online(5000, W, eps, 0.5, s, mode) for s in range(5)]
        print(f"online {mode:7s} eps {eps}: regret {statistics.fmean(r[0] for r in rs):8.1f}  reward/step {statistics.fmean(r[1] for r in rs):.4f}  cost/step {statistics.fmean(r[2] for r in rs):.3f}")
    rs = [online(20000, W, 0.1, 0.5, s, "learned") for s in range(3)]
    print("learned eps .1 T=20000 regret", statistics.fmean(r[0] for r in rs))
    explored = statistics.fmean(r[0] for r in rs)
    rs = [online(20000, W, 0.0, 0.5, s, "learned") for s in range(3)]
    greedy = statistics.fmean(r[0] for r in rs)
    print("learned eps 0 T=20000 regret", greedy)
    print(f"regret that exploration adds per request {(explored - greedy) / 20000:.4f}")
