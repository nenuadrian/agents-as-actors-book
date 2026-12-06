"""The first model actor one tends to write, which waits on the provider inside the handler."""
from __future__ import annotations

from typing import Any

from kernel import Actor, tell_on_cancel
from messages import Cancel, Complete
from pool import token_sender


class BlockingModel(Actor):
    """Awaits the provider inside receive, which holds the mailbox."""

    def __init__(self, provider):
        self.provider = provider

    async def receive(self, message: Any) -> Any:
        if isinstance(message, Complete):
            request, reply = message.request, self.ctx.defer()
            tell_on_cancel(reply, self.ctx.self_ref, Cancel(request.id))
            on_text = token_sender(request, f"{self.ctx.self_ref.path}#0")
            result = await self.provider.complete(request, 120.0, on_text)
            if not reply.done():
                reply.set_result(result)
        elif isinstance(message, Cancel):
            self.ctx.publish(f"Cancel for {message.request_id} handled")
