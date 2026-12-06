"""Human approval as a protocol of messages between a session, the approvals actor and a person.

The approvals actor routes a request to the inbox of the person who started the task and keeps the
reply open until the person decides. It takes no decision from another person. A request whose
asker gave up is withdrawn, so a late answer has no effect and the person is told why.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

from kernel import Actor, ActorRef


@dataclass(frozen=True)
class ApprovalRequest:
    task: str
    started_by: str
    call_id: str
    tool: str
    arguments: dict


@dataclass(frozen=True)
class Decide:
    task: str
    call_id: str
    approved: bool
    by: str


@dataclass(frozen=True)
class Settled:
    key: tuple[str, str]
    withdrawn: bool


@dataclass(frozen=True)
class Withdrawn:
    task: str
    call_id: str


class Approvals(Actor):
    def __init__(self, inboxes: dict[str, ActorRef]):
        self.inboxes = inboxes
        self.waiting: dict[tuple, tuple[ApprovalRequest, asyncio.Future]] = {}

    async def receive(self, message: Any) -> Any:
        if isinstance(message, ApprovalRequest):
            inbox = self.inboxes.get(message.started_by)  # <1>
            if inbox is None:
                return False  # nobody to ask, so the call is denied
            key, reply = (message.task, message.call_id), self.ctx.defer()  # <2>
            self.waiting[key] = (message, reply)
            me = self.ctx.self_ref
            reply.add_done_callback(
                lambda fut: me.tell(Settled(key, fut.cancelled())))  # <3>
            inbox.tell(message)
        elif isinstance(message, Decide):
            key = (message.task, message.call_id)
            request, reply = self.waiting.get(key, (None, None))
            if reply is None or reply.done():
                return "withdrawn or unknown"  # <4>
            if message.by != request.started_by:
                return f"{message.by} did not start {request.task}"  # <5>
            reply.set_result(message.approved)
            return "recorded"
        elif isinstance(message, Settled):
            request, _ = self.waiting.pop(message.key)
            if message.withdrawn:
                notice = Withdrawn(request.task, request.call_id)
                self.inboxes[request.started_by].tell(notice)
        return None
