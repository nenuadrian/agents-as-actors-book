"""TICKET-42 on three nodes, with the node running it cut off from the others and the leases."""
import asyncio
import random

from leases import LeaseStore, Resource
from net import Network
from node import Node
from region import Activate, Region
from sharding import owner

NAMES = ["node-a", "node-b", "node-c"]
# exclusive leases, a lease check before writes, fenced services
DESIGNS = {"membership only": (False, False, False),
           "leases": (True, True, False),
           "leases and fencing": (True, True, True)}


async def scenario(seed: int, design: str, horizon: float = 400.0) -> dict:
    exclusive, check, fenced = DESIGNS[design]
    net = Network(seed)
    net.services["leases"] = LeaseStore(ttl=10.0, exclusive=exclusive)
    services = {"journal": Resource(fenced, seed=seed),
                "staging": Resource(fenced, (10.0, 60.0), seed),
                "tracker": Resource(fenced, (0.5, 2.0), seed)}
    net.services.update(services)
    nodes = {n: await Node(n, net, [p for p in NAMES if p != n], seed).start(
        lambda node: Region(node, ["TICKET-42"], check)) for n in NAMES}
    first = owner("TICKET-42", NAMES)
    nodes[first].region.tell(Activate("TICKET-42"))
    cut = random.Random(seed).uniform(5.0, 90.0)
    await asyncio.sleep(cut)
    net.partition([first], [n for n in NAMES if n != first] + ["leases"])
    await asyncio.sleep(horizon - cut)
    for node in nodes.values():
        await node.stop()
    writes = [w for s in services.values() for w in s.writes["TICKET-42"]]
    finished = [w for w in services["journal"].writes["TICKET-42"] if w[2] == "finished"]
    return {"stale": sum(s.stale for s in services.values()),
            "refused": sum(s.refused for s in services.values()),
            "holders": len({token for token, _, _ in writes}), "finished": len(finished),
            "services": services, "nodes": nodes, "first": first, "cut": cut}
