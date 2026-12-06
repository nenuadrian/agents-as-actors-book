"""Scripted providers that stand in for the model APIs, so the runs need no network or keys.

A provider plays a script of outcomes, one per call, and streams its reply a chunk at a time on the
event loop's clock. It counts the calls it received and the chunks it generated, with the time of each,
which is how the experiments see work that went on after nobody wanted it.
"""
from __future__ import annotations

import asyncio
import re
from typing import Callable

from kernel import now
from messages import CredentialError, ModelReply, ModelRequest, RetryableModelError

PATCH = (
    "I will add a None guard to load_user in auth.py. "
    "--- a/auth.py +++ b/auth.py @@ def load_user(user_id): "
    "record = db.find_user(user_id) + if record is None: + return None "
    "return User(record)"
)


def chunks_of(text: str) -> list[str]:
    return re.findall(r"\S+\s*", text)


class ScriptedProvider:
    def __init__(self, name: str, script: list | None = None, first_token: float = 0.5,
                 per_chunk: float = 0.1, reply: Callable[[ModelRequest], str] | None = None,
                 key: str = "key-1", revoked_at: float | None = None):
        self.name, self.script = name, list(script or [])
        self.first_token, self.per_chunk = first_token, per_chunk
        self.reply = reply or (lambda request: PATCH)
        self.key, self.revoked_at = key, revoked_at
        self.calls: list[tuple[float, str, str]] = []
        self.chunks: list[tuple[float, str]] = []

    async def complete(self, request: ModelRequest, timeout: float,
                       on_text: Callable[[str], None] | None = None) -> ModelReply:
        outcome = self.script.pop(0) if self.script else "ok"
        kind, arg = outcome if isinstance(outcome, tuple) else (outcome, None)
        self.calls.append((now(), request.id, kind))
        await asyncio.sleep(self.first_token)
        if self.revoked_at is not None and now() >= self.revoked_at:
            raise CredentialError(f"{self.name} rejected {self.key} (401)")
        if kind == "rate_limited":
            raise RetryableModelError(f"{self.name} rate limited (429)", retry_after=arg)
        if kind == "overloaded":
            raise RetryableModelError(f"{self.name} overloaded (529)")
        if kind == "hang":
            await asyncio.sleep(3600)
        parts = chunks_of(self.reply(request))
        for i, part in enumerate(parts):
            if kind == "drop" and i == arg:
                raise RetryableModelError(f"{self.name} dropped the stream")
            await asyncio.sleep(self.per_chunk)
            self.chunks.append((now(), request.id))
            if on_text is not None:
                on_text(part)
        raw = ({"type": "text", "text": "".join(parts)},)
        return ModelReply("".join(parts), self.name, raw)


class WithSDKRetries:
    """A stand-in for the retry loop inside a provider SDK, wrapped around a provider."""

    def __init__(self, provider: ScriptedProvider, max_retries: int = 2, delay: float = 0.5):
        self.provider, self.max_retries, self.delay = provider, max_retries, delay
        self.name = provider.name

    async def complete(self, request, timeout, on_text=None) -> ModelReply:
        for attempt in range(self.max_retries + 1):
            try:
                return await self.provider.complete(request, timeout, on_text)
            except RetryableModelError:
                if attempt == self.max_retries:
                    raise
                await asyncio.sleep(self.delay * 2 ** attempt)
