"""A trace exporter for the runtime, cut down from agents_as_actors/telemetry.py.

It subscribes to the event bus and turns runtime events into OpenTelemetry spans
that follow the GenAI semantic conventions of semantic-conventions-genai v0.1.0,
which are in Development. Tasks become invoke_agent spans, model calls chat spans
and tool calls execute_tool spans. A sub-agent sits under the tool call that
started it, and failures, restarts and resumes become span events.
"""
from __future__ import annotations

import time
from typing import Callable

from opentelemetry import trace
from opentelemetry.trace import Span, SpanKind, Status, StatusCode

from agents_as_actors.kernel import Event

ANNOTATED = {"failed", "restarted", "resumed", "escalated", "model_retry",
             "effect_unknown", "effect_confirmed", "effect_skipped", "dead_letter",
             "compacted", "approval_requested"}


class TraceExporter:
    def __init__(self, provider, clock: Callable[[], float] = time.time):
        self.tracer = provider.get_tracer("agents_as_actors")
        self.clock = clock
        self.agents: dict[str, Span] = {}                  # by task
        self.models: dict[tuple[str, object], Span] = {}   # by task and step
        self.tools: dict[tuple[str, str], Span] = {}       # by task and call id
        self.paths: dict[str, str] = {}                    # actor path to task

    def __call__(self, event: Event) -> None:
        handler = getattr(self, f"_on_{event.kind}", None)
        if handler is not None:
            handler(event)
        if event.kind in ANNOTATED:
            self._annotate(event)

    def _start(self, name: str, parent: Span | None, kind: SpanKind,
               attributes: dict) -> Span:
        context = trace.set_span_in_context(parent) if parent is not None else None
        return self.tracer.start_span(name, context=context, kind=kind,
                                      attributes=attributes, start_time=self._now())

    def _now(self) -> int:
        return int(self.clock() * 1e9)

    def _on_task_started(self, event: Event, resumed: bool = False) -> None:
        task, agent = event.data["task"], event.data.get("agent", "agent")
        parent, nested = None, "." in task
        if nested:  # a sub-agent's task is the parent task and the call id
            parent_task, call_id = task.rsplit(".", 1)
            parent = self.tools.get((parent_task, call_id))
            if parent is not None:  # the agent-as-a-tool refinement
                parent.set_attributes({"gen_ai.transfer.mode": "return_to_caller",
                                       "gen_ai.transfer.target.name": agent})
            parent = parent or self.agents.get(parent_task)
        attributes = {"gen_ai.operation.name": "invoke_agent",
                      "gen_ai.agent.name": agent, "gen_ai.conversation.id": task,
                      "agents_as_actors.actor.path": event.path,
                      "agents_as_actors.resumed": resumed}
        if not nested:
            attributes["gen_ai.agent.invocation.root"] = True
        self.agents[task] = self._start(f"invoke_agent {agent}", parent,
                                        SpanKind.INTERNAL, attributes)
        self.paths[event.path] = task

    def _on_resumed(self, event: Event) -> None:
        if event.data["task"] not in self.agents:  # a new process took the task up
            self._on_task_started(event, resumed=True)

    def _on_model_call(self, event: Event) -> None:
        task = event.data["task"]
        self.models[(task, event.data["step"])] = self._start(
            "chat", self.agents.get(task), SpanKind.CLIENT,
            {"gen_ai.operation.name": "chat", "gen_ai.conversation.id": task})

    def _on_model_reply(self, event: Event) -> None:
        span = self.models.pop((event.data["task"], event.data["step"]), None)
        if span is None:
            return
        model = event.data.get("provider") or "unknown"
        usage = event.data.get("usage") or {}
        span.update_name(f"chat {model}")
        provider = model.split(":")[0]
        if provider.startswith("scripted"):
            provider = "scripted"
        span.set_attributes({
            "gen_ai.provider.name": provider, "gen_ai.request.model": model,
            "gen_ai.response.finish_reasons": [event.data.get("stop", "")],
            "gen_ai.usage.input_tokens": int(usage.get("input_tokens", 0)),
            "gen_ai.usage.output_tokens": int(usage.get("output_tokens", 0))})
        if event.data.get("error"):
            self._fail(span, "model_error", event.data["error"])
        span.end(end_time=self._now())

    def _on_message(self, event: Event) -> None:
        role, task = event.data.get("role"), event.data.get("task", "")
        call_id = event.data.get("call_id", "")
        if role == "tool_call":
            tool = event.data.get("tool", "")
            self.tools[(task, call_id)] = self._start(
                f"execute_tool {tool}", self.agents.get(task), SpanKind.INTERNAL,
                {"gen_ai.operation.name": "execute_tool", "gen_ai.tool.name": tool,
                 "gen_ai.tool.call.id": call_id, "gen_ai.tool.type": "function",
                 "gen_ai.conversation.id": task})
        elif role in ("tool_result", "tool_error"):
            span = self.tools.pop((task, call_id), None)
            if span is not None:
                if role == "tool_error":
                    self._fail(span, "tool_error", event.detail)
                span.end(end_time=self._now())

    def _on_task_finished(self, event: Event) -> None:
        span = self.agents.pop(event.data["task"], None)
        if span is not None:
            status = event.data.get("status", "")
            span.set_attribute("agents_as_actors.task.status", status)
            if status != "done":
                self._fail(span, status or "failed", event.detail)
            span.end(end_time=self._now())

    def _annotate(self, event: Event) -> None:
        key = event.data.get("key", "")  # effect events name the task in the key
        task = event.data.get("task") or key.split("/")[0]
        task = task or self.paths.get(event.path)
        span = self.agents.get(task) if task else None
        if span is None:
            return
        span.add_event(event.kind, {"agents_as_actors.actor.path": event.path,
                                    "agents_as_actors.detail": event.detail},
                       timestamp=self._now())
        if event.kind == "failed" and self.paths.get(event.path) == task:
            # the calls that the session had in flight died with it
            for key in [key for key in self.models if key[0] == task]:
                self._interrupt(self.models.pop(key), event)
            for key in [key for key in self.tools if key[0] == task]:
                self._interrupt(self.tools.pop(key), event)

    def _interrupt(self, span: Span, event: Event) -> None:
        self._fail(span, event.detail.split(":")[0], f"interrupted, {event.detail}")
        span.end(end_time=self._now())

    @staticmethod
    def _fail(span: Span, error_type: str, description: str) -> None:
        span.set_attribute("error.type", error_type)
        span.set_status(Status(StatusCode.ERROR, description[:200]))

    def close(self) -> None:
        """Ends the spans still open, as when the process stops mid-task."""
        for span in [*self.tools.values(), *self.models.values(),
                     *self.agents.values()]:
            self._fail(span, "interrupted", "interrupted before it finished")
            span.end(end_time=self._now())
        self.tools.clear(), self.models.clear(), self.agents.clear()
