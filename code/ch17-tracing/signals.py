"""Operational signals from twelve tickets that share one runtime, under faults.

A watcher on the event bus counts dead letters and supervisor events, and a
sampler reads mailbox depths from the actor tree twice a virtual second. The
tools supervisor is crashed once while calls wait for the test runner, and the
main model is overloaded at 30 seconds. A second run adds a slow observer with a
bounded mailbox, to check that it loses events and leaves the tickets on time.
"""
from __future__ import annotations

import asyncio
import re
import tempfile
from collections import Counter
from pathlib import Path

from agents_as_actors import Runtime, RuntimeConfig
from agents_as_actors.examples.ticket import SAMPLE_TICKET, TicketAgent
from agents_as_actors.kernel import Actor, Event
from agents_as_actors.sim import VirtualTimeLoop

TICKETS = [f"TICKET-{number}" for number in range(42, 54)]
SUPERVISION = ("failed", "restarted", "escalated", "runtime_failed")


class SlowTests(TicketAgent):
    """The ticket agent with a test suite that takes two virtual seconds a run."""

    def tools(self, runtime: Runtime):
        tools = super().tools(runtime)
        for tool in tools:
            if tool.name == "run_tests":
                async def slow(arguments: dict, key: str, fast=tool.run) -> str:
                    await asyncio.sleep(2.0)
                    return await fast(arguments, key)
                tool.run = slow
        return tools


class SignalWatcher:
    """Counts the events that an operator watches, as a callback on the bus."""

    def __init__(self):
        self.dead_letters: Counter = Counter()  # by recipient and message type
        self.supervision: Counter = Counter()   # by kind and actor
        self.retries = 0
        self.unresolved: set[str] = set()  # effect keys that wait for a person

    def __call__(self, event: Event) -> None:
        if event.kind == "dead_letter":
            self.dead_letters[(event.path, event.detail)] += 1
        elif event.kind in SUPERVISION:
            self.supervision[(event.kind, event.path)] += 1
        elif event.kind == "model_retry":
            self.retries += 1
        elif event.kind == "effect_unknown":
            self.unresolved.add(event.data["key"])
        elif event.kind in ("effect_confirmed", "effect_skipped"):
            self.unresolved.discard(event.data["key"])


class SlowObserver(Actor):
    """An observer that spends a virtual second on an event, as a slow link might."""

    def __init__(self):
        self.seen = 0

    async def receive(self, message):
        await asyncio.sleep(1.0)
        self.seen += 1


async def sample(runtime: Runtime, peaks: Counter, waiting: list[int],
                 crashed: list[float]) -> None:
    loop = asyncio.get_running_loop()
    while True:
        for row in runtime.system.snapshot():
            peaks[row["path"]] = max(peaks[row["path"]], row["mailbox"])
            if row["path"] == "/models/main":
                queued = re.search(r"(\d+) waiting", row["note"]).group(1)
                waiting.append(int(queued))
            busy = row["path"] == "/tools/run_tests" and row["mailbox"] >= 3
            if busy and not crashed:
                crashed.append(loop.time())
                runtime.system.crash("/tools", "crashed by the operator")
        await asyncio.sleep(0.5)


async def run(state: Path, slow: bool) -> dict:
    loop = asyncio.get_running_loop()
    config = RuntimeConfig(state, model="scripted", latency=(0.5, 4.0), seed=1,
                           tests="in-process")
    runtime = await Runtime(SlowTests(), config).start()
    watcher, peaks, waiting, crashed = SignalWatcher(), Counter(), [], []
    runtime.system.events.subscribe(watcher)
    finished: dict[str, float] = {}

    def on_finish(event: Event) -> None:
        if event.kind == "task_finished" and "." not in event.data["task"]:
            finished[event.data["task"]] = loop.time()

    runtime.system.events.subscribe(on_finish)
    offered = Counter()
    if slow:
        observer = runtime.system.spawn(SlowObserver, "observer", mailbox_size=50)
        runtime.system.events.subscribe(observer)
        runtime.system.events.subscribe(
            lambda event: offered.update([event.path != "/observer"]))
    sampler = asyncio.ensure_future(sample(runtime, peaks, waiting, crashed))
    loop.call_at(30.0, setattr, runtime.main_model, "fail_next", 2)
    for task in TICKETS:
        await runtime.submit(SAMPLE_TICKET, task_id=task)
    for task in TICKETS:
        await runtime.wait(task, timeout=900)
    sampler.cancel()
    history = list(runtime.system.events.history)
    full = sum(event.kind == "mailbox_full" and event.path == "/observer"
               for event in history)
    result = {"watcher": watcher, "peaks": peaks, "waiting": waiting,
              "finished": finished, "crashed": crashed, "events": len(history),
              "offered": offered[True], "full": full}
    if slow:
        result["seen"] = runtime.system.find("/observer")._cell.actor.seen
    await runtime.stop()
    return result


def measure(slow: bool) -> dict:
    with tempfile.TemporaryDirectory() as state:
        with asyncio.Runner(loop_factory=VirtualTimeLoop) as runner:
            return runner.run(run(Path(state), slow))


def main() -> None:
    plain, observed = measure(slow=False), measure(slow=True)
    watcher = plain["watcher"]
    print(f"{len(TICKETS)} tickets, last finished at "
          f"{max(plain['finished'].values()):.1f}s, {plain['events']} events "
          f"on the bus, /tools crashed at {plain['crashed'][0]:.1f}s")
    print("dead letters:")
    for (path, kind), count in sorted(watcher.dead_letters.items()):
        print(f"  {count:>3} {kind:<12} to {path}")
    print("supervisor events:")
    for (kind, path), count in sorted(watcher.supervision.items()):
        print(f"  {count:>3} {kind:<12} {path}")
    print(f"model retries: {watcher.retries}, unresolved effect keys: "
          f"{len(watcher.unresolved)}")
    print("deepest mailboxes:")
    for path, depth in plain["peaks"].most_common(3):
        print(f"  {depth:>3} {path}")
    print(f"requests waiting inside /models/main: up to {max(plain['waiting'])}")
    same = plain["finished"] == observed["finished"]
    print(f"slow observer: offered {observed['offered']} events, handled "
          f"{observed['seen']}, found the mailbox full {observed['full']} times")
    print(f"tickets finished at the same times with the slow observer: {same}")


if __name__ == "__main__":
    main()
