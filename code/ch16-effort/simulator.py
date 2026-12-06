import random
#LISTING-START
LEVELS = {"easy": 0.2, "medium": 0.5, "hard": 0.8}  # true difficulty scores
P_RIGHT = {"quick": {"easy": 0.95, "medium": 0.70, "hard": 0.35},
           "deliberate": {"easy": 0.97, "medium": 0.88, "hard": 0.65}}
TOKENS = {"quick": 3_000, "gather": 6_000, "deliberate": 15_000}  # means
SECONDS = {"quick": 8.0, "gather": 20.0, "deliberate": 45.0}
PHASES, CAUGHT, BUDGET = ("investigate", "edit", "report"), 0.8, 60_000


def run_task(policy, seed: int, budget: int = BUDGET) -> tuple[float, list]:
    """Runs one simulated ticket, returning the reward and the trace."""
    world, luck = random.Random(seed), random.Random(seed + 10**6)  # <1>
    level, phase, failures, spent = world.choice(list(LEVELS)), 0, 0, 0
    last_failed, gathered, reading, trace = False, False, None, []
    while phase < len(PHASES):
        here = level if PHASES[phase] != "report" else "easy"
        if reading is None:  # a noisy score, read once per phase  # <2>
            reading = min(1.0, max(0.0, world.gauss(LEVELS[here], 0.2)))
        obs = {"phase": PHASES[phase], "failures": failures,
               "last_failed": last_failed, "gathered": gathered,
               "hint": round(LEVELS[here] if gathered else reading, 2),
               "remaining": 1 - spent / budget}
        allowed = [name for name, mean in TOKENS.items()
                   if 1.4 * mean <= budget - spent]
        if not allowed:
            return 0.0, trace  # stopped, as no option fits the budget left
        option, _ = policy(obs, allowed)
        tokens = round(TOKENS[option] * luck.uniform(0.6, 1.4))
        seconds = SECONDS[option] * luck.uniform(0.6, 1.4)
        spent += tokens
        trace.append((obs, option, tokens, seconds))
        if option == "gather":  # <3>
            gathered = True
            continue
        boost = 0.1 if gathered else 0.0
        if luck.random() < min(0.99, P_RIGHT[option][here] + boost):
            phase, last_failed, gathered, reading = phase + 1, False, False, None
        elif luck.random() < CAUGHT:  # <4>
            failures, last_failed = failures + 1, True
        else:
            return -1.0, trace  # a wrong change reached staging
    return 1.0, trace
#LISTING-END
