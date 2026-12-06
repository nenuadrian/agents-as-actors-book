from collections import defaultdict

from rules import escalation_rule
#LISTING-START
def state_key(obs: dict) -> tuple:
    """A coarse state, with the hint in thirds and the budget ample or low."""
    return (obs["phase"], obs["last_failed"], obs["gathered"],
            min(int(obs["hint"] * 3), 2), obs["remaining"] > 0.3)


def fit_q(episodes: list, lam: float, gamma: float = 1.0,
          sweeps: int = 30) -> dict:
    """Fits Q(s, o) to logged episodes, given as a final reward and a trace."""
    steps = []
    for reward, trace in episodes:
        for i, (obs, option, tokens, seconds) in enumerate(trace):
            after = state_key(trace[i + 1][0]) if i + 1 < len(trace) else None
            steps.append((state_key(obs), option, lam * tokens,
                          gamma ** seconds, after, reward))  # <1>
    q: dict = {}
    for _ in range(sweeps):
        best: dict = {}
        for (state, _), value in q.items():
            best[state] = max(value, best.get(state, value))
        targets = defaultdict(list)
        for state, option, cost, discount, after, reward in steps:
            future = reward if after is None else best.get(after, 0.0)  # <2>
            targets[state, option].append(-cost + discount * future)
        q = {pair: sum(v) / len(v) for pair, v in targets.items()}  # <3>
    return q


def greedy(q: dict, fallback=escalation_rule):
    def policy(obs: dict, allowed: list[str]) -> tuple[str, dict]:
        scores = {o: q[state_key(obs), o] for o in allowed
                  if (state_key(obs), o) in q}
        if not scores:  # <4>
            return fallback(obs, allowed)
        return max(scores, key=scores.get), scores
    return policy
#LISTING-END
