"""A pool of tool actors behind one address, for a tool whose calls can run side by side."""
from __future__ import annotations

from collections import deque
from typing import Any

from kernel import Actor, PipeResult
from tools import Invoke, Tool, ToolActor, relay


class Pool(Actor):
    """Hands calls to idle workers, one call per worker, and queues the rest."""

    def __init__(self, tool: Tool, size: int):
        self.tool, self.size = tool, size

    async def started(self) -> None:
        self.idle = [self.ctx.spawn(lambda: ToolActor(self.tool), f"worker-{n}")
                     for n in range(self.size)]  # <1>
        self.waiting: deque = deque()

    async def receive(self, message: Any) -> Any:
        if isinstance(message, Invoke):
            self.waiting.append((message, self.ctx.defer()))  # <2>
        elif isinstance(message, PipeResult):
            self.idle.append(message.tag)  # <3>
        while self.idle and self.waiting:
            call, reply = self.waiting.popleft()
            if reply.done():
                continue  # the caller gave up while the call waited
            worker = self.idle.pop()
            self.ctx.pipe(relay(reply, worker.ask(call)), worker)  # <4>
