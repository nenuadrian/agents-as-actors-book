from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

from agents_as_actors.kernel import Actor
#LISTING-START
@dataclass(frozen=True)
class Option:
    """A way to take the next stretch of a task, run until the option ends."""

    name: str
    effort: str            # the effort level of the model calls it makes
    pure_tools_only: bool  # gathering reads and runs tests, and changes none
    max_calls: int         # the calls it may make, ending early on a plain reply
    worst_tokens: int      # the most it can spend, checked against the budget


OPTIONS = {"quick": Option("quick", "low", False, 1, 8_000),
           "gather": Option("gather", "low", True, 3, 24_000),
           "deliberate": Option("deliberate", "high", False, 1, 40_000)}


@dataclass(frozen=True)
class Decide:
    task: str
    observation: dict  # the phase, the failures so far and the like
    remaining: int     # tokens left in the task's budget, from the journal


class Dispatcher(Actor):
    """Chooses the effort for the next stretch of a task, within the task budget."""

    def __init__(self, policy: Callable, version: str):
        self.policy, self.version = policy, version

    async def receive(self, message: Any) -> Any:
        if not isinstance(message, Decide):
            return None
        allowed = [name for name, option in OPTIONS.items()
                   if option.worst_tokens <= message.remaining]  # <1>
        if not allowed:
            return None
        name, scores = self.policy(message.observation, allowed)  # <2>
        self.ctx.publish("effort_decision", name, task=message.task,  # <3>
                         observation=message.observation, allowed=allowed,
                         scores=scores, remaining=message.remaining,
                         policy=self.version)
        return OPTIONS[name]
#LISTING-END
