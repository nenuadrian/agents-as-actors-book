"""Faults for Chapter 1, a crash, a hanging tool and a rate-limited model."""
from __future__ import annotations

import asyncio

from hardened import RateLimited


class Crash(Exception):
    """Stands in for the process dying, from a deploy or an OOM kill."""


def crash_after(tools: dict, name: str) -> dict:
    """Makes the process die right after the tool has acted on the world."""

    async def crashing(**args):
        await tools[name](**args)
        raise Crash(f"the process died after {name}")

    return {**tools, name: crashing}


def hang_once(tools: dict, name: str) -> dict:
    """Makes the first call of the tool wait until a deadline cancels it."""
    hung = []

    async def hanging(**args):
        if not hung:
            hung.append(name)
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                print(f"  {name:<18} no answer, cancelled by the deadline")
                raise
        return await tools[name](**args)

    return {**tools, name: hanging}


class Limited:
    """A model whose first calls the provider refuses with HTTP 429."""

    def __init__(self, model, refusals: int):
        self.model, self.refusals = model, refusals

    async def complete(self, transcript, tools):
        if self.refusals:
            self.refusals -= 1
            print("  model              429, retry after 0.05s")
            raise RateLimited(0.05)
        return await self.model.complete(transcript, tools)


class CrashOnCall:
    """A model whose process dies on the given call, after a checkpoint."""

    def __init__(self, model, call: int):
        self.model, self.call, self.count = model, call, 0

    async def complete(self, transcript, tools):
        self.count += 1
        if self.count == self.call:
            raise Crash(f"the process died before model call {self.call}")
        return await self.model.complete(transcript, tools)
