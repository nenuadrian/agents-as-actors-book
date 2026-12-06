"""Estimates p, delta, phi and the persistence of failures for the edit step from traces and an audit.

The traces are simulated with hidden values TRUE. The estimators see the verdicts of the judge on all
tasks, and the right-or-wrong labels for the audited tasks.
"""
from __future__ import annotations

import random

import reliability as rel

TRUE = {"p": 0.86, "delta": 0.78, "phi": 0.04, "rho": 0.3}
K, TASKS, AUDITED = 2, 2_000, 400


def trace(rng: random.Random, p: float, delta: float, phi: float, rho: float, k: int) -> list[dict]:
    """One task of the edit step, as a list of attempts with the verdict and the hidden truth."""
    attempts, stuck = [], False
    for number in range(1, k + 2):
        right = not stuck and rng.random() < p
        flagged = rng.random() < (phi if right else delta)
        attempts.append({"attempt": number, "right": right, "flagged": flagged})
        if not flagged:
            break
        if number == 1 and not right:
            stuck = rng.random() < rho  # a fault from the prompt or the model repeats
    return attempts


def estimate(traces: list[list[dict]], audited: list[list[dict]]) -> dict:
    firsts = [t[0] for t in audited]
    wrong = [a for a in firsts if not a["right"]]
    right = [a for a in firsts if a["right"]]
    seconds = [t[1] for t in audited if len(t) > 1 and not t[0]["right"]]
    return {
        "p": rel.wilson(len(right), len(firsts)),
        "delta": rel.wilson(sum(a["flagged"] for a in wrong), len(wrong)),
        "phi": rel.wilson(sum(a["flagged"] for a in right), len(right)),
        "f2": rel.wilson(sum(not a["right"] for a in seconds), len(seconds)),
        "pass rate": rel.wilson(sum(not t[0]["flagged"] for t in traces), len(traces)),
        "R audited": rel.wilson(sum(t[-1]["right"] and not t[-1]["flagged"] for t in audited),
                                 len(audited)),
    }


def predictions(e: dict, k: int, delta: float | None = None) -> tuple[float, float]:
    """Reliability at budget k under independence and under persistent faults."""
    p, phi = e["p"][0], e["phi"][0]
    d = e["delta"][0] if delta is None else delta
    rho = max(0.0, rel.rho_from_retries(p, e["f2"][0]))
    return rel.judged(p, k, d, phi), rel.persistent_judged(p, k, d, rho, phi)


def posterior(e: dict, counts: dict, k: int, draws: int, rng: random.Random) -> tuple[float, float, float]:
    """A 95 percent interval for the persistent-fault prediction, from Beta posteriors."""
    values = []
    for _ in range(draws):
        p, d, phi, f2 = (rng.betavariate(1 + h, 1 + n - h) for h, n in counts.values())
        rho = min(1.0, max(0.0, rel.rho_from_retries(p, f2)))
        values.append(rel.persistent_judged(p, k, d, rho, phi))
    values.sort()
    return values[int(0.025 * draws)], values[draws // 2], values[int(0.975 * draws)]


def main() -> None:
    rng = random.Random(1010)
    traces = [trace(rng, **TRUE, k=K) for _ in range(TASKS)]
    audited = rng.sample(traces, AUDITED)
    e = estimate(traces, audited)
    truth = {"p": TRUE["p"], "delta": TRUE["delta"], "phi": TRUE["phi"],
             "f2": TRUE["rho"] + (1 - TRUE["rho"]) * (1 - TRUE["p"]),
             "pass rate": TRUE["p"] * (1 - TRUE["phi"]) + (1 - TRUE["p"]) * (1 - TRUE["delta"]),
             "R audited": rel.persistent_judged(TRUE["p"], K, TRUE["delta"], TRUE["rho"], TRUE["phi"])}
    print(f"{'quantity':<12}{'estimate':>9}{'95% interval':>18}{'true':>8}")
    for name, (point, low, high) in e.items():
        print(f"{name:<12}{point:>9.3f}{f'[{low:.3f}, {high:.3f}]':>18}{truth[name]:>8.3f}")
    p, d, phi = e["p"][0], e["delta"][0], e["phi"][0]
    print(f"rho from retries {rel.rho_from_retries(p, e['f2'][0]):.3f}, "
          f"p from the pass rate {(e['pass rate'][0] + d - 1) / (d - phi):.3f}")
    print(f"\n{'prediction':<26}{'independent':>12}{'persistent':>12}{'true':>8}")
    for label, k, delta in (("k 2, judge as measured", 2, None), ("k 5, judge as measured", 5, None),
                            ("k 2, judge at 0.95", 2, 0.95)):
        true = rel.persistent_judged(TRUE["p"], k, delta or TRUE["delta"], TRUE["rho"], TRUE["phi"])
        ind, per = predictions(e, k, delta)
        print(f"{label:<26}{ind:>12.4f}{per:>12.4f}{true:>8.4f}")
    firsts = [t[0] for t in audited]
    seconds = [t[1] for t in audited if len(t) > 1 and not t[0]["right"]]
    wrong = sum(not a["right"] for a in firsts)
    counts = {"p": (len(firsts) - wrong, len(firsts)),
              "delta": (sum(a["flagged"] for a in firsts if not a["right"]), wrong),
              "phi": (sum(a["flagged"] for a in firsts if a["right"]), len(firsts) - wrong),
              "f2": (sum(not a["right"] for a in seconds), len(seconds))}
    low, mid, high = posterior(e, counts, K, 20_000, rng)
    print(f"\npersistent-fault prediction at k 2, 20,000 posterior draws: {mid:.4f} [{low:.4f}, {high:.4f}]")
    print(f"audited failures {wrong}, second attempts after them {len(seconds)}")
    needed = 1.96**2 * d * (1 - d) / 0.05**2
    print(f"delta to within 0.05 needs about {needed:.0f} audited failures, "
          f"or {needed / (1 - p):,.0f} audited first attempts")


if __name__ == "__main__":
    main()
