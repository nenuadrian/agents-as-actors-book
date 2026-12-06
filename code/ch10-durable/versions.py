"""Versioned behaviors, and three ways to deploy a new one while sessions are mid-task."""
from __future__ import annotations

from dataclasses import dataclass

from state import SessionState


@dataclass(frozen=True)
class Behavior:
    version: str
    prompt: str
    model: str
    tools: tuple[str, ...]  # in the order the scripted model calls them


BEHAVIORS = {b.version: b for b in (
    Behavior("ticket@1", "prompts/ticket-1.md", "main-2026-11",
             ("search_docs", "read_file", "write_file", "run_tests", "deploy_to_staging",
              "comment_on_ticket")),
    Behavior("ticket@2", "prompts/ticket-2.md", "main-2026-11",
             ("search_docs", "read_file", "apply_patch", "run_tests", "deploy",
              "comment_on_ticket")),
)}


def behavior_for_step(state: SessionState, current: str, policy: str) -> str:
    """The version that takes the next step of a session, under a deployment policy."""
    if policy == "pin" or state.behavior == current:
        return state.behavior
    if policy == "swap" or not state.pending_calls():  # "boundary" waits for the tools
        return current
    return state.behavior


def step(state: SessionState, record, behavior: Behavior) -> None:
    """One step of the scripted session, a round of tool calls or a model reply."""
    pending = state.pending_calls()
    for call in pending:
        known = call["name"] in behavior.tools
        record("tool_result", {"id": call["id"], "name": call["name"], "is_error": not known,
                               "content": "ok" if known else f"{behavior.version} has no "
                                                             f"tool named {call['name']}"})
    if pending:
        return
    done = [e for e in state.transcript if e["role"] == "tool" and not e["is_error"]]
    reply = {"text": "", "tool_calls": [], "raw": None, "model": behavior.model,
             "behavior": behavior.version, "usage": {"output_tokens": 100}}
    if len(done) < len(behavior.tools):
        name = behavior.tools[len(done)]
        reply["tool_calls"] = [{"id": f"call-{state.events}", "name": name, "input": {}}]
    record("model_reply", reply)
    if not reply["tool_calls"]:
        record("final", {"text": "done"})
