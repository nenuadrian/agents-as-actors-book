"""Moves TICKET-42 from node-c to node-a while the user steers it through node-b."""
import asyncio
import random
import statistics

from leases import LeaseStore, Resource
from net import Network
from node import Node
from region import PLAN_WITH_APPROVAL, Activate, Deliver, Migrate, Region, Steer
from vtime import run

NAMES = ["node-a", "node-b", "node-c"]


async def move(seed: int) -> dict:
    net = Network(seed)
    net.services.update(leases=LeaseStore(), journal=Resource(True, seed=seed),
                        approvals=Resource(True, seed=seed),
                        staging=Resource(True, (10.0, 60.0), seed),
                        tracker=Resource(True, (0.5, 2.0), seed))
    regions = lambda node: Region(node, ["TICKET-42"], plan=PLAN_WITH_APPROVAL)
    nodes = {n: await Node(n, net, [p for p in NAMES if p != n], seed).start(
        regions, heartbeats=False) for n in NAMES}  # no one approves, so the ticket stays open
    nodes["node-c"].region.tell(Activate("TICKET-42"))
    rng, loop = random.Random(seed), asyncio.get_running_loop()
    at = rng.uniform(20.0, 60.0)
    loop.call_later(at, net.send, "operator", "node-c", Migrate("TICKET-42", "node-a"))
    sent = 0
    while loop.time() < at + 120.0:  # the user steers at intervals of a few seconds, via node-b
        await asyncio.sleep(rng.uniform(2.0, 6.0))
        sent += 1
        net.send("user", "node-b", Deliver("TICKET-42", Steer(str(sent))))
    await asyncio.sleep(300.0)
    log = {line.split(": ", 1)[1].split(",")[0]: t for n in nodes.values() for t, line in n.log}
    steers = [int(what.split()[1]) for _, _, what in net.services["journal"].writes["TICKET-42"]
              if what.startswith("steer")]
    for node in nodes.values():
        await node.stop()
    stopped, started = log["stopped TICKET-42"], log["activated TICKET-42 with token 2"]
    return {"wait": stopped - at, "transfer": started - stopped, "sent": sent,
            "lost": sent - len(set(steers)), "repeated": len(steers) - len(set(steers)),
            "overtaken": sum(a > b for a, b in zip(steers, steers[1:]))}


results = [run(move, seed) for seed in range(50)]
waits = [r["wait"] for r in results]
print(f"waited for the turn in progress {statistics.fmean(waits):.1f} s on average "
      f"({min(waits):.1f} to {max(waits):.1f} s)")
print(f"moved in {1000 * statistics.fmean(r['transfer'] for r in results):.0f} ms on average")
print(f"steering messages sent {sum(r['sent'] for r in results)}, "
      f"lost {sum(r['lost'] for r in results)}, repeated {sum(r['repeated'] for r in results)}, "
      f"overtaken {sum(r['overtaken'] for r in results)}")
