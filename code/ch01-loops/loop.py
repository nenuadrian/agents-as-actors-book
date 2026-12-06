"""The simple agent loop of Chapter 1."""
from __future__ import annotations


async def run_agent(task: str, model, tools: dict, max_steps: int = 20) -> str:
    transcript = [{"role": "user", "content": task}]
    for _ in range(max_steps):
        reply = await model.complete(transcript, list(tools))
        transcript.append({"role": "assistant", "content": reply.text,
                           "calls": reply.calls})
        if not reply.calls:
            return reply.text
        for call in reply.calls:
            result = await tools[call.name](**call.args)
            transcript.append({"role": "tool", "name": call.name,
                               "content": result})
    raise RuntimeError(f"no answer after {max_steps} model calls")
