"""The well-written loop of Chapter 1, with deadlines and a checkpoint."""
from __future__ import annotations

import asyncio
import json
import random
from dataclasses import asdict
from pathlib import Path


class RateLimited(Exception):
    """The provider answered HTTP 429, with a retry-after in seconds."""

    def __init__(self, retry_after: float):
        super().__init__(f"429, retry after {retry_after}s")
        self.retry_after = retry_after


async def call_model(model, transcript: list, tools: list, attempts: int = 5,
                     timeout: float = 60.0, backoff: float = 1.0):
    for attempt in range(attempts):
        try:
            async with asyncio.timeout(timeout):
                return await model.complete(transcript, tools)
        except (RateLimited, TimeoutError) as error:
            asked = getattr(error, "retry_after", 0.0)
            wait = max(asked, backoff * 2 ** attempt)
            if attempt + 1 < attempts:
                await asyncio.sleep(wait * random.uniform(1.0, 1.5))
    raise RuntimeError(f"the model failed {attempts} times in a row")


async def run_agent(task: str, model, tools: dict, checkpoint: Path,
                    max_steps: int = 20, tool_timeout: float = 120.0) -> str:
    if checkpoint.exists():
        transcript = json.loads(checkpoint.read_text())
    else:
        transcript = [{"role": "user", "content": task}]
    steps = sum(entry["role"] == "assistant" for entry in transcript)
    while steps < max_steps:
        steps += 1
        reply = await call_model(model, transcript, list(tools))
        calls = [asdict(call) for call in reply.calls]
        transcript.append({"role": "assistant", "content": reply.text,
                           "calls": calls})
        if not reply.calls:
            checkpoint.unlink(missing_ok=True)
            return reply.text
        for call in reply.calls:
            try:
                async with asyncio.timeout(tool_timeout):
                    result = await tools[call.name](**call.args)
            except TimeoutError:
                result = f"{call.name} timed out after {tool_timeout}s"
            transcript.append({"role": "tool", "name": call.name,
                               "content": result})
            checkpoint.write_text(json.dumps(transcript))
    raise RuntimeError(f"no answer after {max_steps} model calls")
