from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

from agents_as_actors.agent.model import Complete, ToolCall
from agents_as_actors.agent.session import AgentSession, AgentSpec, Step
from agents_as_actors.agent.tools import ToolOutcome
from agents_as_actors.kernel import PipeResult

from dispatcher import OPTIONS, Decide
from effort import ModelRequest


@dataclass
class DispatchedSpec(AgentSpec):
    dispatcher: Any = None
    observe: Callable[[list[dict]], dict] = lambda transcript: {}
    pure_tools: frozenset = frozenset()
    call_tokens: int = 32_000


class DispatchedSession(AgentSession):
    async def started(self) -> None:
        self.option = None
        self.calls_left = 0
        await super().started()

    def _step(self) -> None:
        if self.status != "running" or self.in_flight:
            return
        if (self._pending_calls() or self.step >= self.spec.max_steps
                or self.tokens >= self.spec.token_budget):
            return super()._step()
        self._ask_model()

    def _on_result(self, result: PipeResult) -> None:
        if result.tag[0] != "dispatch":
            return super()._on_result(result)
        if result.tag[1] != self.step or self.in_flight != "dispatch":
            return
        self._on_decision(result)

    def _observe(self) -> dict:
        gathered = self.option is not None and self.option.name == "gather"
        return {**self.spec.observe(self.transcript), "gathered": gathered,
                "remaining": 1 - self.tokens / self.spec.token_budget}

    async def _run_tools(self, calls: list[ToolCall]) -> list[ToolOutcome]:
        if self.option is not None and self.option.pure_tools_only:
            refused = [ToolOutcome(c.id, f"{c.name} changes the world, and this stretch may only look", True)
                       for c in calls if c.name not in self.spec.pure_tools]
            if refused:
                allowed = [c for c in calls if c.name in self.spec.pure_tools]
                return refused + (await super()._run_tools(allowed) if allowed else [])
        return await super()._run_tools(calls)

#LISTING-START
    def _apply(self, kind: str, payload: dict) -> None:
        super()._apply(kind, payload)  # the events of earlier chapters
        if kind == "option":  # <1>
            self.option = OPTIONS[payload["name"]]
            self.calls_left = self.option.max_calls
        elif kind == "model_reply" and self.option is not None:
            self.calls_left = self.calls_left - 1 if payload["tool_calls"] else 0

    def _ask_model(self) -> None:
        if self.calls_left == 0:  # <2>
            self.in_flight = "dispatch"
            decide = Decide(self.task_id, self._observe(),
                            self.spec.token_budget - self.tokens)
            self.ctx.pipe(self.spec.dispatcher.ask(decide, timeout=5),
                          ("dispatch", self.step))
            return
        tools = self.spec.tool_specs + [
            sub.spec for sub in self.spec.subagents.values()]
        if self.option.pure_tools_only:  # <3>
            tools = [spec for spec in tools if spec.name in self.spec.pure_tools]
        request = ModelRequest(
            agent=self.spec.name, system=self.spec.system_prompt,
            transcript=list(self.transcript), tools=tools, task=self.task_id,
            effort=self.option.effort,  # <4>
            max_tokens=min(self.spec.call_tokens,
                           self.spec.token_budget - self.tokens))
        self.in_flight = "model"
        self.ctx.publish("model_call", f"step {self.step}", task=self.task_id,
                         agent=self.spec.name, effort=self.option.effort)
        asked = self.spec.model.ask(Complete(request),
                                    timeout=self.spec.step_timeout)
        self.ctx.pipe(asked, ("model", self.step))

    def _on_decision(self, result: PipeResult) -> None:
        self.in_flight = None
        if result.error is not None or result.value is None:  # <5>
            self._finish("stopped", "Stopped, as no option fits the budget left.")
            return
        self._record("option", {"name": result.value.name})  # <6>
        self.ctx.self_ref.tell(Step())
#LISTING-END
