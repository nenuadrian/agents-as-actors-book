"""Stand-ins for the systems that agents change, which outlive the agents.

A fault function decides what happens to the next request. It arrives and
succeeds ("ok"), is lost on the way ("request_lost"), succeeds and loses the
reply ("ack_lost"), or succeeds while the worker that sent it dies before it
can record the result ("crash").
"""
from __future__ import annotations

import asyncio
from typing import Callable

from tools import Crash, OutcomeUnknown, ToolError


class Service:
    def __init__(self) -> None:
        self.fault: Callable[[], str] = lambda: "ok"

    def _before(self) -> str:
        fault = self.fault()
        if fault == "request_lost":
            raise OutcomeUnknown("no reply came back")
        return fault

    def _after(self, fault: str) -> None:
        if fault == "ack_lost":
            raise OutcomeUnknown("no reply came back")
        if fault == "crash":
            raise Crash("the worker died after the change")


class Provider:
    """A payment provider that answers a repeated key with the first reply."""

    def __init__(self) -> None:
        self.charges: list[tuple[str, int]] = []
        self.responses: dict[str, tuple[tuple[str, int], str]] = {}
        self.lose_next_ack = False

    async def charge(self, invoice: str, cents: int,
                     key: str | None = None) -> str:
        await asyncio.sleep(0.01)  # the network
        if key is not None and key in self.responses:
            request, response = self.responses[key]
            if request != (invoice, cents):
                raise ValueError(f"the key {key} was first sent with {request}")
            return response
        self.charges.append((invoice, cents))
        response = f"ch_{len(self.charges)}"
        if key is not None:
            self.responses[key] = ((invoice, cents), response)
        if self.lose_next_ack:
            self.lose_next_ack = False
            await asyncio.sleep(3600)  # charged, and the reply does not arrive
        return response


class Staging(Service):
    """Staging deduplicates deployments by key, the way payment APIs do."""

    def __init__(self) -> None:
        super().__init__()
        self.version, self.history = "v41", ["v41"]
        self.deployments: dict[str, str] = {}

    async def deploy(self, version: str, key: str | None) -> str:
        fault = self._before()
        if key is not None and key in self.deployments:
            result = self.deployments[key]
        else:
            previous, self.version = self.version, version
            self.history.append(version)
            result = f"Deployed {version} to staging, replacing {previous}."
            if key is not None:
                self.deployments[key] = result
        self._after(fault)
        return result

    async def roll_back(self, to: str, expected: str) -> str:
        """Undoes a deployment, provided staging still runs what it deployed."""
        if self.version == to:
            return f"Staging already runs {to}."
        if self.version != expected:
            raise ToolError(f"staging runs {self.version} and not {expected}")
        self.version = to
        self.history.append(to)
        return f"Rolled staging back from {expected} to {to}."

    async def find(self, key: str) -> str | None:
        return self.deployments.get(key)

    @property
    def deploy_count(self) -> int:
        return sum(1 for version in self.history[1:] if version != "v41")


class Tracker(Service):
    """The tracker accepts duplicate comments and finds a comment by key."""

    def __init__(self) -> None:
        super().__init__()
        self.comments: list[dict] = []
        self.locked: set[str] = set()

    async def comment(self, ticket: str, text: str, key: str | None) -> str:
        fault = self._before()
        if ticket in self.locked:
            raise ToolError(f"{ticket} is locked, so the tracker refused")
        self.comments.append({"ticket": ticket, "text": text, "key": key})
        self._after(fault)
        return f"Posted a comment on {ticket}."

    async def find(self, key: str) -> str | None:
        found = [c for c in self.comments if c["key"] == key]
        return f"Posted a comment on {found[0]['ticket']}." if found else None
