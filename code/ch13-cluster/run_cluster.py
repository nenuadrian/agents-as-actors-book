"""Eight tickets on three nodes with the whole cluster layer on, and node-b crashing at 90 s."""
import asyncio
import random
from collections import Counter

from approvals import Approvals
from leases import LeaseStore, Resource
from net import Network
from node import Node
from placement import place_near
from region import PLAN_WITH_APPROVAL, Deliver, Region, Steer
from vtime import run

NAMES = ["node-a", "node-b", "node-c"]
TICKETS = [f"TICKET-{n}" for n in range(42, 50)]


async def cluster(seed: int) -> None:
    net = Network(seed)
    services = {"journal": Resource(True, seed=seed),
                "staging": Resource(True, (10.0, 60.0), seed),
                "tracker": Resource(True, (0.5, 2.0), seed)}
    net.services.update(leases=LeaseStore(ttl=10.0), approvals=Approvals(net, seed), **services)
    regions = lambda node: Region(node, TICKETS, plan=PLAN_WITH_APPROVAL, place=place_near,
                                  passivate_after=120.0)
    nodes = {n: await Node(n, net, [p for p in NAMES if p != n], seed).start(regions)
             for n in NAMES}
    rng, loop = random.Random(seed), asyncio.get_running_loop()
    for task in TICKETS:
        steer = Deliver(task, Steer("Fix the missing null check in auth.py"))
        loop.call_later(rng.uniform(0.0, 60.0), net.send, "client", rng.choice(NAMES), steer)
    await asyncio.sleep(90.0)
    await nodes["node-b"].stop()
    await asyncio.sleep(3600.0)
    activations = sorted((t, line) for n in nodes.values() for t, line in n.log
                         if "activated" in line)
    print(f"{'ticket':<11}{'activated on':<40}{'deploys':>8}{'comments':>9}{'finished':>9}")
    for task in TICKETS:
        hosts = [f"{line.split(':')[0]} {t:.0f} s" for t, line in activations if f"{task} " in line]
        writes = Counter(what for s in services.values() for _, _, what in s.writes[task])
        print(f"{task:<11}{', '.join(hosts):<40}{writes['deploy_to_staging']:>8}"
              f"{writes['comment_on_ticket']:>9}{writes['finished']:>9}")
    print(f"stale writes {sum(s.stale for s in services.values())}, "
          f"refused {sum(s.refused for s in services.values())}")
    for node in nodes.values():
        if node.name in net.nodes:
            await node.stop()


run(cluster, 7)
