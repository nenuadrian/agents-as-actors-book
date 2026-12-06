"""Detection time after a crash, and false suspicions after a pause, for two settings of the detector."""
import asyncio
import random
import statistics

from net import Network
from node import Node
from vtime import run

NAMES = ["node-a", "node-b", "node-c"]


async def trial(seed: int, pause_margin: float, fault: str, length: float = 0.0):
    net = Network(seed)
    nodes = {n: await Node(n, net, [p for p in NAMES if p != n], seed, pause_margin).start() for n in NAMES}
    at = 30.0 + random.Random(seed).uniform(0.0, 1.0)  # half a minute of heartbeats gives the detectors a history
    await asyncio.sleep(at)
    if fault == "crash":
        await nodes["node-c"].stop()
    else:
        nodes["node-c"].pause(length)
    await asyncio.sleep(20.0)
    dropped = [t for t, text in nodes["node-a"].log if "node-c" not in text and t > at]
    for node in nodes.values():
        await node.stop()
    return dropped[0] - at if dropped else None


PAUSES = (0.5, 1.0, 2.0, 3.0, 4.0, 6.0)
print(f"{'':<32}runs of 20 in which a pause was taken for a crash")
print(f"{'margin':<8}{'crash noticed after':<24}" + "".join(f"{p:>5g} s" for p in PAUSES))
for margin in (0.0, 3.0):
    delays = [run(trial, seed, margin, "crash") for seed in range(20)]
    suspected = [sum(run(trial, seed, margin, "pause", p) is not None for seed in range(20)) for p in PAUSES]
    noticed = f"{statistics.fmean(delays):.1f} s ({min(delays):.1f} to {max(delays):.1f} s)"
    print(f"{margin:.0f} s".ljust(8) + noticed.ljust(24) + "".join(f"{n:>7}" for n in suspected))
