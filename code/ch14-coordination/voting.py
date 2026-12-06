"""Majority votes among reviewers whose verdicts are sampled, with and without shared blind spots."""
from __future__ import annotations

import random

P = 0.7       # a reviewer is right 70% of the time
HARD = 0.25   # a quarter of the patches are hard for the whole model family
P_EASY, P_HARD = 0.8, 0.4  # 0.75 * 0.8 + 0.25 * 0.4 = 0.7, equal to P


def panel(rng: random.Random, n: int, shared: bool) -> tuple[bool, int]:
    """Asks up to n reviewers in turn and stops when a verdict has a majority."""
    hard = rng.random() < HARD
    p = (P_HARD if hard else P_EASY) if shared else P
    need, right, wrong = n // 2 + 1, 0, 0
    while right < need and wrong < need:
        if rng.random() < p:
            right += 1
        else:
            wrong += 1
    return right >= need, right + wrong


def accuracy(n: int, shared: bool, seeds: int = 20000) -> tuple[float, float]:
    runs = [panel(random.Random(seed), n, shared) for seed in range(seeds)]
    return sum(ok for ok, _ in runs) / seeds, sum(asked for _, asked in runs) / seeds


def main() -> None:
    print(f"{'20,000 seeds':<14}{'independent':>12}{'shared blind spot':>19}{'asked, shared':>15}")
    for n in (1, 3, 5, 9, 15):
        independent, _ = accuracy(n, shared=False)
        shared, asked = accuracy(n, shared=True)
        print(f"{f'{n} reviewer' + 's' * (n > 1):<14}{independent:>12.3f}{shared:>19.3f}{asked:>15.2f}")


if __name__ == "__main__":
    main()
