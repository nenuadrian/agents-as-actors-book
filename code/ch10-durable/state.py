"""The state of a durable session, which apply rebuilds from the journal."""
from __future__ import annotations

from dataclasses import dataclass, field

VERSIONS = {"model_reply": 2, "tool_result": 2}  # the event versions the session writes


@dataclass
class SessionState:
    status: str = "new"
    behavior: str = ""
    title: str = ""
    transcript: list[dict] = field(default_factory=list)
    steps: int = 0
    tokens: int = 0
    events: int = 0
    final: str = ""

    def apply(self, kind: str, payload: dict) -> None:
        """Folds one event into the state, reading the event and making no calls."""
        self.events += 1
        if kind == "task":
            self.status, self.behavior = "running", payload["behavior"]
            self.transcript.append({"role": "user", "text": payload["text"]})
        elif kind == "title":
            self.title = payload["text"]
        elif kind == "model_reply":
            self.steps += 1
            self.tokens += sum(payload["usage"].values())
            self.transcript.append({"role": "assistant", **payload})
        elif kind == "tool_result":
            self.transcript.append({"role": "tool", **payload})
        elif kind == "compacted":
            summary = {"role": "user", "text": payload["summary"]}
            self.transcript = [summary] + self.transcript[payload["upto"]:]
        elif kind == "upgraded":
            self.behavior = payload["to"]
        elif kind == "final":
            self.status, self.final = payload.get("status", "done"), payload["text"]

    def pending_calls(self) -> list[dict]:
        """The tool calls of the last model reply that have no result yet."""
        for index in range(len(self.transcript) - 1, -1, -1):
            entry = self.transcript[index]
            if entry["role"] == "assistant":
                answered = {e["id"] for e in self.transcript[index + 1:] if e["role"] == "tool"}
                return [call for call in entry["tool_calls"] if call["id"] not in answered]
        return []
