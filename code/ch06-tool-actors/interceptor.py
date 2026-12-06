"""A permission interceptor, which stands between one session and one tool and checks the calls it forwards.

Rules say deny, ask or allow, and they are read in that order, so a deny rule wins over an allow
rule that also matches, as in Claude Code. A call that no rule allows is denied. A call marked ask
goes to the person who started the task, through the approvals actor, and is denied when nobody
answers in time. The interceptor writes all decisions to the audit log.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Callable

from approvals import ApprovalRequest
from kernel import Actor, ActorRef
from tools import Invoke, ToolOutcome, relay


@dataclass(frozen=True)
class Rule:
    verdict: str  # deny, ask or allow
    tool: str     # a tool name, or * for all of them
    when: Callable[[dict], bool] = lambda arguments: True
    why: str = ""


class Interceptor(Actor):
    def __init__(self, tool: str, target: ActorRef, rules: list[Rule], audit: list[str],
                 approvals: ActorRef | None = None, started_by: str = "",
                 approval_timeout: float = 600.0):
        self.tool, self.target, self.rules, self.audit = tool, target, rules, audit
        self.approvals, self.started_by = approvals, started_by
        self.approval_timeout = approval_timeout

    def decide(self, arguments: dict) -> tuple[str, str]:
        for verdict in ("deny", "ask", "allow"):  # <1>
            for rule in self.rules:
                if rule.verdict == verdict and rule.tool in (self.tool, "*") \
                        and rule.when(arguments):
                    return verdict, rule.why
        return "deny", "no rule allows it"  # <2>

    async def receive(self, message: Any) -> Any:
        if not isinstance(message, Invoke):
            return None
        verdict, why = self.decide(message.arguments)
        shown = ", ".join(f"{key}={str(value)[:16]!r}"
                          for key, value in message.arguments.items())
        entry = f"{verdict:<5} {message.task} {self.tool}({shown}) {why}"
        self.audit.append(entry.rstrip())  # <3>
        if verdict == "deny":
            return ToolOutcome(message.call_id, f"denied, {why}", True)
        await relay(self.ctx.defer(), self.forward(message, verdict))  # <4>

    async def forward(self, call: Invoke, verdict: str) -> ToolOutcome:
        if verdict == "ask":
            request = ApprovalRequest(call.task, self.started_by, call.call_id,
                                      self.tool, call.arguments)
            wait = self.approval_timeout
            try:
                approved = await self.approvals.ask(request, timeout=wait)
            except asyncio.TimeoutError:
                return ToolOutcome(call.call_id, f"denied, nobody answered "
                                   f"within {wait:g}s", True)
            if not approved:
                denial = f"denied by {self.started_by}"
                return ToolOutcome(call.call_id, denial, True)
        return await self.target.ask(call)
