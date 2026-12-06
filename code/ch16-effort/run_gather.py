"""Runs the ticket agent with the dispatcher on the scripted model, and once more after a crash mid-task."""
from __future__ import annotations

import asyncio
import sys
import tempfile
from pathlib import Path

from agents_as_actors import Runtime, RuntimeConfig
from agents_as_actors.examples.ticket import TicketAgent
from agents_as_actors.kernel import StartChild

from dispatcher import Dispatcher
from rules import escalation_rule
from session_ext import DispatchedSession, DispatchedSpec


def ticket_features(transcript: list[dict]) -> dict:
    calls = {c["id"]: c["name"] for e in transcript if e["role"] == "assistant" for c in e.get("tool_calls", [])}
    results = [(calls.get(r["id"]), r) for e in transcript if e["role"] == "tool" for r in e["results"]]
    failed = [r["is_error"] or r["content"].startswith("FAILED") for _, r in results]
    changed = any(name == "write_file" and not r["is_error"] for name, r in results)
    passed = changed and any(name == "run_tests" and r["content"].startswith("PASSED") for name, r in results)
    phase = "report" if passed else "edit" if changed else "investigate"
    return {"phase": phase, "failures": sum(failed), "last_failed": bool(failed) and failed[-1], "hint": 0.5}


class EffortTickets(TicketAgent):
    def coder_spec(self, runtime):
        base = super().coder_spec(runtime)
        return DispatchedSpec(base.name, base.system_prompt, base.model, base.tools, base.tool_specs,
                              base.subagents, base.title_model, max_subagents=base.max_subagents,
                              token_budget=60_000, dispatcher=runtime.system.address("/dispatcher"),
                              observe=ticket_features, pure_tools=frozenset({"read_file", "run_tests"}))


class EffortRuntime(Runtime):
    async def start(self):
        await super().start()
        self.system.spawn(lambda: Dispatcher(lambda o, a: ("gather", {}) if not o["gathered"] and o["phase"] == "investigate" else escalation_rule(o, a), "gather-first"), "dispatcher")
        for _ in range(100):
            if self.system.find("/dispatcher"):
                break
            await asyncio.sleep(0)
        return self

    async def _session(self, task_id):
        spec, journal = self.app.agent(self), self.journal
        return await self.system.address("/sessions").ask(
            StartChild(lambda: DispatchedSession(spec, journal, task_id), task_id, restart="permanent"), timeout=5)


async def main(crash: bool):
    with tempfile.TemporaryDirectory() as d:
        rt = await EffortRuntime(EffortTickets(), RuntimeConfig(Path(d))).start()
        decisions = []
        rt.system.events.subscribe(lambda e: decisions.append(e) if e.kind in (
            "effort_decision", "model_call", "task_finished", "resumed", "restarted", "failed") else None)
        task = await rt.submit("Fix the missing null check in auth.py")
        if crash:
            loop = asyncio.get_running_loop()
            fired = []
            def crash_on_deliberate(e):
                if e.kind == "model_call" and e.data.get("effort") == "high" and not fired:
                    fired.append(e)
                    loop.call_soon(rt.system.crash, f"/sessions/{task}", "crashed by the test")
            rt.system.events.subscribe(crash_on_deliberate)
        event = await rt.wait(task, 30)
        for e in decisions:
            if e.kind == "effort_decision":
                print(e.kind, e.detail, {k: e.data["observation"][k] for k in ("phase", "failures", "last_failed", "gathered")},
                      e.data["allowed"], e.data["remaining"])
            elif e.kind == "model_call":
                print("   ", e.kind, e.detail, e.data.get("effort"))
            else:
                print(e.kind, e.path, e.detail[:100])
        print(event.data["status"])
        kinds = [k for k, p in rt.journal.events(task)]
        print(kinds)
        await rt.stop()


asyncio.run(main("--crash" in sys.argv))
