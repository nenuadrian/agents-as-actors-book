"""A hundred tickets on three nodes, waiting up to an hour for a person to approve."""
import asyncio
import random
import statistics
from collections import Counter

from approvals import Approvals
from leases import LeaseStore, Resource
from net import Network
from node import Node
from region import PLAN_WITH_APPROVAL, Deliver, Region, Steer
from vtime import run

NAMES = ["node-a", "node-b", "node-c"]
TICKETS = [f"TICKET-{n}" for n in range(42, 142)]


async def day(seed: int, passivate_after: float | None) -> dict:
    net = Network(seed)
    net.services.update(leases=LeaseStore(ttl=30.0), journal=Resource(True, seed=seed),
                        staging=Resource(True, (10.0, 60.0), seed),
                        tracker=Resource(True, (0.5, 2.0), seed), approvals=Approvals(net, seed))
    regions = lambda node: Region(node, [], plan=PLAN_WITH_APPROVAL,
                                  passivate_after=passivate_after, renew_every=10.0)
    nodes = [await Node(n, net, [p for p in NAMES if p != n], seed).start(regions, heartbeats=False)
             for n in NAMES]
    rng, loop = random.Random(seed), asyncio.get_running_loop()
    for task in TICKETS:  # tickets arrive through the first hour, at a node chosen at random
        steer = Deliver(task, Steer("Fix the missing null check in auth.py"))
        loop.call_later(rng.uniform(0.0, 3600.0), net.send, "client", rng.choice(NAMES), steer)
    resident = []
    for _ in range(3 * 360):  # three hours, sampled at intervals of ten seconds
        await asyncio.sleep(10.0)
        resident.append(sum(len(node.region._cell.actor.local) for node in nodes))
    stats = Counter()
    for node in nodes:
        stats.update(node.region._cell.actor.stats)
    journal = net.services["journal"].writes
    finished = sum(any(what == "finished" for _, _, what in journal[t]) for t in TICKETS)
    for node in nodes:
        await node.stop()
    return {"mean": statistics.fmean(resident), "peak": max(resident), "finished": finished,
            "activations": stats["activations"], "replayed": stats["replayed"], "series": resident}


print(f"{'passivate':<12}{'in memory':>11}{'in memory':>11}{'activations':>13}"
      f"{'events':>10}{'finished':>10}")
print(f"{'after':<12}{'on average':>11}{'at peak':>11}{'':>13}{'replayed':>10}{'tickets':>10}")
for after in (None, 900.0, 120.0, 30.0):
    r = run(day, 1, after)
    label = "never" if after is None else f"{after:g} s"
    print(f"{label:<12}{r['mean']:>11.1f}{r['peak']:>11}{r['activations']:>13}"
          f"{r['replayed']:>10}{r['finished']:>10}")
