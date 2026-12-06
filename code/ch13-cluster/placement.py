"""Placing a session near what it uses, with the hash owner as the fallback."""
from __future__ import annotations

from sharding import owner

# What lives beside the nodes, which a real cluster reads from node labels or an inventory
CHECKOUTS = {"TICKET-42": "node-b", "TICKET-43": "node-b", "TICKET-44": "node-a",
             "TICKET-45": "node-c", "TICKET-46": "node-b", "TICKET-47": "node-a",
             "TICKET-48": "node-c", "TICKET-49": "node-a"}
SANDBOXES = {"node-a", "node-b"}  # nodes that can run the tests in a container
MODELS = {"node-c"}  # nodes with a replica of the small model beside them


def locality(task: str, node: str) -> float:
    """What a session gains on a node, from the checkout, sandbox and model there."""
    checkout = 3.0 * (CHECKOUTS.get(task) == node)
    return checkout + 2.0 * (node in SANDBOXES) + 1.0 * (node in MODELS)


def place_near(task: str, view: set[str]) -> str:
    """The live node with the most beside it, and the hash owner when nodes tie."""
    default = owner(task, view)
    return max(sorted(view), key=lambda node: (locality(task, node), node == default))
