"""Attenuating and revoking a granted tool with a forwarding actor, after Redell's caretaker.

A caretaker stands for a tool and forwards the calls that pass a check, until it is revoked. A
session that holds the caretaker and not the tool has the authority of the check and no more.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

from kernel import Actor, ActorRef
from tools import Invoke, ToolOutcome, relay


@dataclass(frozen=True)
class Revoke:
    pass


class Caretaker(Actor):
    """Forwards calls that pass the check to the target, until revoked."""

    def __init__(self, target: ActorRef,
                 check: Callable[[dict], str] = lambda arguments: ""):
        self.target, self.check, self.revoked = target, check, False

    async def receive(self, message: Any) -> Any:
        if isinstance(message, Revoke):
            self.revoked = True  # <1>
        elif isinstance(message, Invoke):
            arguments = message.arguments
            refusal = "revoked" if self.revoked else self.check(arguments)  # <2>
            if refusal:
                return ToolOutcome(message.call_id, f"refused, {refusal}", True)
            await relay(self.ctx.defer(), self.target.ask(message))  # <3>


def under(*allowed: str) -> Callable[[dict], str]:
    """A check that lets read_file open the named files and no others."""
    def check(arguments: dict) -> str:
        path = arguments.get("path")
        return "" if path in allowed else f"{path} is not shared"
    return check
