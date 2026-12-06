import math
import random

from simulator import run_task
#LISTING-START
def net_rewards(policy, seeds) -> list[tuple[float, int]]:
    runs = [run_task(policy, seed) for seed in seeds]  # <1>
    return [(reward, sum(step[2] for step in trace)) for reward, trace in runs]


def wilson(hits: int, n: int, z: float = 1.96) -> tuple[float, float]:
    center = (hits + z * z / 2) / (n + z * z)  # <2>
    spread = z * math.sqrt(hits * (n - hits) / n + z * z / 4) / (n + z * z)
    return center - spread, center + spread


def bootstrap(values: list[float], resamples: int = 2_000,
              seed: int = 0) -> tuple[float, float, float]:
    rng, n = random.Random(seed), len(values)
    means = sorted(sum(rng.choices(values, k=n)) / n for _ in range(resamples))
    low, high = means[int(0.025 * resamples)], means[int(0.975 * resamples)]
    return sum(values) / n, low, high


def compare(policy_a, policy_b, seeds, lam: float) -> dict:
    a, b = net_rewards(policy_a, seeds), net_rewards(policy_b, seeds)
    wins = sum(reward == 1.0 for reward, _ in a)
    net_a = [reward - lam * tokens for reward, tokens in a]
    net_b = [reward - lam * tokens for reward, tokens in b]
    return {"success": (wins / len(a), *wilson(wins, len(a))),  # <3>
            "tokens": bootstrap([tokens for _, tokens in a]),
            "net": bootstrap(net_a),
            "gain": bootstrap([x - y for x, y in zip(net_a, net_b)])}  # <4>
#LISTING-END
