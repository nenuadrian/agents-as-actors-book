"""Runs TICKET-42 and TICKET-43 side by side and rebuilds the causal tree of TICKET-42 from the ids."""
from __future__ import annotations

import asyncio
from collections import defaultdict

import vclock
from kernel import ActorSystem
from messages import RunTask, Steer
from session import Session
from ticket import World, start_ticket_runtime


def causal_tree(log, correlation: str) -> list[str]:
    """Rows of the tree of one ticket, rebuilt from the message and causation ids."""
    nodes = {env.id: (at, path, env) for at, path, env in log
             if env.correlation == correlation}
    children = defaultdict(list)
    for at, path, env in nodes.values():
        children[env.causation].append(env.id)
    rows = []

    def walk(message_id: str, depth: int) -> None:
        at, path, env = nodes[message_id]
        cause = f"<- {env.causation}" if env.causation else ""
        rows.append(f"{depth:>3} {at:6.1f}s  {env.id:<4} {cause:<7} "
                    f"{type(env.message).__name__:<13} {path}")
        for child in children[message_id]:
            walk(child, depth + 1)

    for root in children[None]:
        walk(root, 0)
    return rows


async def main() -> None:
    system = await ActorSystem().start()
    world = World(seed=7)
    make = lambda model, tools: Session(model, tools, policy="steer")
    sessions = await start_ticket_runtime(system, world, {"TICKET-42": make, "TICKET-43": make})
    sessions["TICKET-42"].tell(RunTask("Fix the missing null check in auth.py"), correlation="TICKET-42")
    await asyncio.sleep(2)
    sessions["TICKET-43"].tell(RunTask("Fix the session expiry in sessions.py"), correlation="TICKET-43")
    await asyncio.sleep(10)
    sessions["TICKET-42"].tell(Steer("keep the change small"), correlation="TICKET-42")
    await asyncio.sleep(600)
    tickets = [env.correlation for _, _, env in system.log if env.correlation != "-"]
    print("the first ten deliveries:", " ".join(t[-2:] for t in tickets[:10]))
    rows = causal_tree(system.log, "TICKET-42")
    print(f"TICKET-42: {len(rows)} messages, {sum(r.split()[0] == '0' for r in rows)} roots")
    print("  depth  sent    id   cause   message       to")
    for row in rows[:8] + ["          ..."] + rows[-4:]:
        print("  " + row)
    await system.shutdown()


if __name__ == "__main__":
    vclock.run(main)
