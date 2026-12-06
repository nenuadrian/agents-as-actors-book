"""Sends "hold the deploy" to TICKET-42 mid-turn under three policies and counts what happens."""
from __future__ import annotations

import asyncio
import random
import statistics

import vclock
from kernel import ActorSystem
from messages import RunTask, Steer
from session import Session
from ticket import HOLD, World, start_ticket_runtime

POLICIES = ("queue", "steer", "interrupt")


async def run_ticket(seed: int, policy: str, arrival: float | None) -> dict:
    system = await ActorSystem().start()
    world, made = World(seed), []
    make = lambda model, tools: made.append(Session(model, tools, policy)) or made[-1]
    session = (await start_ticket_runtime(system, world, {"TICKET-42": make}))["TICKET-42"]
    session.tell(RunTask("Fix the missing null check in auth.py"), correlation="TICKET-42")
    if arrival is not None:
        await asyncio.sleep(arrival)
        session.tell(Steer(HOLD), correlation="TICKET-42")
    await asyncio.sleep(1000)
    s = made[0]
    seen = [at for at, transcript in world.prompts if f"user: {HOLD}" in transcript]
    knows = any(line.startswith("deploy_to_staging: deploy") for line in s.transcript)
    result = {"seen": seen[0] - arrival if seen and arrival is not None else None,
              "deploy": world.deploys[0] if world.deploys else None,
              "unknown": bool(world.deploys) and not knows, "state": s.state,
              "discarded": s.discarded, "skipped": s.skipped, "cut_off": s.cut_off}
    await system.shutdown()
    return result


def experiment(seeds: range) -> dict:
    rows = {policy: [] for policy in POLICIES}
    for seed in seeds:
        base = vclock.run(lambda: run_ticket(seed, "steer", None))
        arrival = random.Random(10_000 + seed).uniform(0, base["deploy"][1])  # before the deploy ends
        for policy in POLICIES:
            result = vclock.run(lambda: run_ticket(seed, policy, arrival))
            result["arrival"], result["base"] = arrival, base["deploy"]
            rows[policy].append(result)
    return rows


def summary(rows: dict) -> None:
    print(f"{'policy':<10} {'seen after (s)':>15} {'deploys':>8} {'after':>6} {'unknown':>8}"
          f" {'replies':>8} {'skipped':>8} {'cut off':>8} {'done':>5}")
    for policy, results in rows.items():
        delays = sorted(r["seen"] for r in results)
        median, p90 = statistics.median(delays), delays[int(0.9 * len(delays))]
        deploys = sum(r["deploy"] is not None for r in results)
        after = sum(r["deploy"] is not None and r["deploy"][0] >= r["arrival"] for r in results)
        print(f"{policy:<10} {median:>7.1f} {p90:>7.1f} {deploys:>8} {after:>6}"
              f" {sum(r['unknown'] for r in results):>8} {sum(r['discarded'] for r in results):>8}"
              f" {sum(r['skipped'] for r in results):>8} {sum(r['cut_off'] for r in results):>8}"
              f" {sum(r['state'] == 'done' for r in results):>5}")


if __name__ == "__main__":
    rows = experiment(range(1000))
    before = sum(r["arrival"] < r["base"][0] for r in rows["steer"])
    print(f"1000 seeds, the instruction arrives before the deploy starts under {before} of them")
    summary(rows)
