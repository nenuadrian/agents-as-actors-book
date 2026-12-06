"""Two retrievers over the team conventions of the ticket example, and what a miss looks like in both.

CONVENTIONS is copied from examples/ticket/conventions_server.py in the companion runtime.
"""
from __future__ import annotations

CONVENTIONS = {
    "missing values": "Functions that look up a record return None when the record is missing, and they check "
                      "their input for None before reading from it.",
    "tests": "Each fix comes with a test that failed before the fix, and the whole suite passes before review.",
    "deploys": "A change reaches staging once a reviewer approves it, with one deployment for each ticket.",
}


def keyword_search(topic: str) -> str:
    """Matches words as the conventions server does, and says so when no topic matches."""
    words = set(topic.lower().split())
    found = [name for name in CONVENTIONS if words & set(name.split())]
    return ", ".join(found) or f"No convention covers {topic}."


def trigrams(text: str) -> set[str]:
    text = f"  {text.lower()} "
    return {text[i:i + 3] for i in range(len(text) - 2)}


def nearest_search(topic: str) -> tuple[str, float]:
    """A stand-in for an embedding index, which returns the closest entry and a score."""
    def score(name: str) -> float:
        query = trigrams(topic)
        return len(query & trigrams(f"{name} {CONVENTIONS[name]}")) / len(query)
    best = max(CONVENTIONS, key=score)
    return best, score(best)


if __name__ == "__main__":
    print(f"{'topic':<16}{'keyword search':<35}nearest search")
    for topic in ("missing values", "None checks", "null checks", "logging"):
        name, score = nearest_search(topic)
        print(f"{topic:<16}{keyword_search(topic):<35}{name}, {score:.2f}")
