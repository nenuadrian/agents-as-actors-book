"""The simple agent loop of Chapter 1, run in the simulator under the faults of the runtime."""

from __future__ import annotations

import asyncio

from simkernel import Actor, ActorCrashed, ActorStopped
from ticket import Complete, Invoke, Step, finished, pending, tool_entry


class LoopSession(Actor):
    """A simple agent loop that keeps the transcript in memory."""

    def __init__(self, rt, task: str):
        self.rt, self.task = rt, task

    async def started(self) -> None:
        self.rt.store.attempts += 1
        if self.rt.store.attempts > 4:
            return self.rt.finish("The job runner gave up after four attempts.")
        self.ctx.self_ref.tell(Step())

    async def receive(self, message: Step) -> None:
        transcript = await self.converse("coder", self.task)
        self.rt.finish(transcript[-1]["text"])

    async def converse(self, agent: str, task: str) -> list[dict]:
        transcript: list[dict] = []
        while not finished(transcript):
            call = pending(transcript)
            if call is None:
                prompt = Complete(agent, tuple(transcript))
                reply = await self.call(self.rt.model, prompt)
                transcript.append({"role": "model", **reply})
            elif call["name"] == "request_review":
                review = await self.converse("reviewer", f"{task}.review")
                transcript.append(tool_entry(call, review[-1]["text"], False))
            else:
                tool = self.rt.tools[call["name"]]
                text = await self.call(tool, Invoke(task, call))
                transcript.append(tool_entry(call, text, False))
            if agent == "coder" and transcript[-1]["role"] == "tool":
                self.rt.made_progress(transcript)
        return transcript

    async def call(self, ref, message):
        for attempt in range(3):
            try:
                return await ref.ask(message, timeout=30)
            except (asyncio.TimeoutError, ActorCrashed, ActorStopped):
                if attempt == 2:
                    raise
