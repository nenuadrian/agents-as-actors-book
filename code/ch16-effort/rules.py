from __future__ import annotations
#LISTING-START
def fit_budget(choice: str, allowed: list[str]) -> str:
    return choice if choice in allowed else allowed[0]  # cheapest first


def escalation_rule(observation: dict, allowed: list[str]) -> tuple[str, dict]:
    """Start quick, think harder after a failure, drop back after a success."""
    escalate = observation["last_failed"] or observation["failures"] >= 2  # <1>
    choice = "deliberate" if escalate else "quick"
    return fit_budget(choice, allowed), {"rule": "escalation"}


def threshold_policy(theta: float, band: float = 0.1):
    """Deliberates on a difficulty score of theta or more, and gathers first
    when the score is too close to theta to call."""

    def policy(observation: dict, allowed: list[str]) -> tuple[str, dict]:
        hint = observation["hint"]
        if not observation["gathered"] and abs(hint - theta) < band:  # <2>
            choice = "gather"
        elif observation["last_failed"] or hint >= theta:  # <3>
            choice = "deliberate"
        else:
            choice = "quick"
        return fit_budget(choice, allowed), {"theta": theta, "hint": hint}

    return policy
#LISTING-END
