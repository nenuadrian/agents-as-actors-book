"""The model actor for one provider, which we call a pool.

The actor starts provider calls with ctx.pipe and keeps the replies deferred, so the mailbox stays
open while a call runs. Results, backoff timers and cancellations all arrive as messages, and the
actor retries with backoff and jitter within the deadline of the request.
"""
from __future__ import annotations

import asyncio
import itertools
import random
from dataclasses import dataclass
from typing import Any

from kernel import Actor, DeadlineExceeded, PipeResult, remaining, tell_on_cancel
from messages import Cancel, Complete, ModelRequest, RetryableModelError, Token


@dataclass(frozen=True)
class Drain:
    """Finish the calls in flight, take no new ones, then stop."""


@dataclass
class Call:
    request: ModelRequest
    reply: asyncio.Future | None
    deadline: float | None
    attempt: int = 0
    task: asyncio.Task | None = None


def token_sender(request: ModelRequest, source: str):
    """Sends streamed text to request.stream_to, one Token message per piece."""
    if request.stream_to is None:
        return None
    seq = itertools.count()

    def send(text: str) -> None:
        request.stream_to.tell(Token(request.id, source, next(seq), text))
    return send


class ModelActor(Actor):
    """One provider behind an actor. Calls run outside the handler."""

    def __init__(self, provider, retries: int = 2, base_delay: float = 0.5,
                 call_timeout: float = 120.0, seed: int = 0):
        self.provider, self.retries = provider, retries
        self.base_delay, self.call_timeout = base_delay, call_timeout
        self.random = random.Random(seed)
        self.calls: dict[str, Call] = {}
        self.draining = False

    async def receive(self, message: Any) -> Any:
        if isinstance(message, Complete):
            call = Call(message.request, self.ctx.defer(), self.ctx.deadline)
            self.calls[call.request.id] = call
            tell_on_cancel(call.reply, self.ctx.self_ref, Cancel(call.request.id))
            self._start(call)
        elif isinstance(message, PipeResult):
            self._on_result(message)
        elif isinstance(message, Cancel):
            call = self.calls.pop(message.request_id, None)
            if call is not None:
                call.task.cancel()
                self.ctx.publish(f"canceled {message.request_id}")
                self._stop_if_drained()
        elif isinstance(message, Drain):
            self.draining = True
            self._stop_if_drained()

    def _left(self, call: Call) -> float:
        return remaining(call.deadline, float("inf"))

    def _start(self, call: Call) -> None:
        budget = min(self.call_timeout, self._left(call))
        if budget <= 0:
            return self._finish(call, DeadlineExceeded("the deadline passed"))
        source = f"{self.ctx.self_ref.path}#{call.attempt}"
        on_text = token_sender(call.request, source)
        work = asyncio.wait_for(
            self.provider.complete(call.request, budget, on_text), budget)
        call.task = self.ctx.pipe(work, ("call", call.request.id, call.attempt))

    def _on_result(self, result: PipeResult) -> None:
        kind, request_id, attempt = result.tag
        call = self.calls.get(request_id)
        if call is None or call.attempt != attempt:
            return  # canceled, or left over from an earlier attempt
        if kind == "backoff":
            return self._start(call)
        error = result.error
        if error is None:
            return self._finish(call, result.value)
        if isinstance(error, TimeoutError):
            error = RetryableModelError(f"{self.provider.name} timed out")
        self.ctx.publish(f"attempt {attempt} on {request_id}: {error}")
        if not isinstance(error, RetryableModelError) or attempt == self.retries:
            return self._finish(call, error)
        delay = error.retry_after or (
            self.base_delay * 2 ** attempt * (0.5 + self.random.random()))
        if delay >= self._left(call):
            return self._finish(call, error)
        call.attempt += 1
        call.task = self.ctx.pipe(asyncio.sleep(delay),
                                  ("backoff", request_id, call.attempt))

    def _finish(self, call: Call, outcome: Any) -> None:
        self.calls.pop(call.request.id, None)
        if call.reply is not None and not call.reply.done():
            if isinstance(outcome, BaseException):
                call.reply.set_exception(outcome)
            else:
                call.reply.set_result(outcome)
        self._stop_if_drained()

    def _stop_if_drained(self) -> None:
        if self.draining and not self.calls:
            self.ctx.publish("drained, stopping")
            self.ctx.stop()
