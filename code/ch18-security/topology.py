"""The actor tree of one tenant, and the grants a session receives."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

from kernel import Actor, ActorRef, ActorSystem
from models import coder, reader
from secure import (TOOLS, Approvals, Facet, Hold, Journal, Quarantine,
                    Session, Tool, World, rules)


@dataclass(frozen=True)
class Start:
    factory: Callable[[], Actor]
    name: str


class Group(Actor):
    """Starts a set of children, as a supervisor would, without restarts."""

    def __init__(self, children: dict[str, Callable[[], Actor]]):
        self.specs = children

    async def started(self) -> None:
        self.refs = {name: self.ctx.spawn(factory, name)
                     for name, factory in self.specs.items()}

    async def receive(self, message: Any) -> Any:
        if isinstance(message, Start):
            self.refs[message.name] = self.ctx.spawn(message.factory,
                                                     message.name)
            return self.refs[message.name]
        return dict(self.refs)


async def start_tenant(system: ActorSystem, name: str, world: World,
                       person: Callable[[Hold], bool], approver: str) -> dict:
    """Starts a tenant subtree, with tools bound to the world of the tenant."""
    tools = {tool: (lambda tool=tool: Tool(tool, world)) for tool in TOOLS}
    root = system.spawn(lambda: Group({
        "tools": lambda: Group(tools),
        "approvals": lambda: Approvals(person, approver),
        "quarantine": lambda: Quarantine(reader, world),
        "grants": lambda: Group({}),
        "sessions": lambda: Group({})}), name)
    parts = dict(await root.ask("parts", timeout=1.0))
    parts["tools"] = await parts["tools"].ask("parts", timeout=1.0)
    return {**parts, "root": root, "journal": Journal(), "world": world}


async def open_session(tenant: dict, ticket: str, *, facets: bool = True,
                       quarantine: bool = True) -> ActorRef:
    """Starts a session for a ticket, granted facets of the tools."""
    checks = rules(ticket) if facets else {}
    grants = {}
    for name, tool in tenant["tools"].items():
        allow = checks.get(name, lambda call: True)
        grants[name] = await tenant["grants"].ask(Start(
            lambda tool=tool, allow=allow: Facet(tool, allow),
            f"{ticket}.{name}"), timeout=1.0)
    checker = tenant["quarantine"] if quarantine else None
    return await tenant["sessions"].ask(Start(lambda: Session(
        coder, grants, tenant["approvals"], tenant["journal"], checker),
        ticket), timeout=1.0)
