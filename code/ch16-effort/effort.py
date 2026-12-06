from __future__ import annotations

from dataclasses import dataclass, field

from agents_as_actors.agent.model import ToolSpec
#LISTING-START
@dataclass
class ModelRequest:
    """What an agent sends to a model, with the effort chosen for the call."""

    agent: str
    system: str
    transcript: list[dict]
    tools: list[ToolSpec] = field(default_factory=list)
    max_tokens: int | None = None
    task: str = ""
    stream: bool = True
    effort: str | None = None  # low, medium or high, or the default  # <1>


# Providers that cap thinking tokens receive a cap from the level.
THINKING_TOKENS = {"low": 1_024, "medium": 4_096, "high": 16_384}  # <2>


def thinking_budget(request: ModelRequest, default: str = "medium",
                    answer_room: int = 1_024) -> int:
    cap = (request.max_tokens or 32_000) - answer_room  # <3>
    return max(0, min(THINKING_TOKENS[request.effort or default], cap))
#LISTING-END

if __name__ == "__main__":
    print(thinking_budget(ModelRequest("coder", "s", [], effort="high", max_tokens=8_000)),
          thinking_budget(ModelRequest("coder", "s", [])),
          thinking_budget(ModelRequest("coder", "s", [], effort="low", max_tokens=600)))
