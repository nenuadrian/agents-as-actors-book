"""The gate in front of a model, and a simulated provider to put behind it.

Sessions tell the gate a Complete with a reply address, and the gate answers with a Completion or a
Refused. Between the two, the gate reserves token credits, keeps the request in a bounded queue and
picks the next request by class and tenant. It then waits for the token buckets that mirror the
limits of the provider, asks the circuit breaker and calls the provider in the background.
"""
from __future__ import annotations

import asyncio
import math
import random
from collections import Counter, deque
from dataclasses import dataclass
from typing import Any, Callable

from governance import AGENT, Budget, CircuitBreaker, TokenBucket
from kernel import Actor, ActorRef, PipeResult
from vtime import now


@dataclass(frozen=True, eq=False)
class Complete:
    call: str
    task: str
    tenant: str
    input_tokens: int
    max_tokens: int
    deadline: float
    reply_to: ActorRef
    priority: int = AGENT
    sent: float = 0.0

    @property
    def cost(self) -> int:
        return self.input_tokens + self.max_tokens


@dataclass(frozen=True)
class Completion:
    call: str
    output_tokens: int


@dataclass(frozen=True)
class Refused:
    call: str
    reason: str
    retry_after: float = 0.0


class RateLimited(Exception):
    def __init__(self, retry_after: float):
        super().__init__(f"rate limited, retry after {retry_after:g}s")
        self.retry_after = retry_after


class ProviderDown(Exception):
    pass


class ModelGate(Actor):
    """Shares one model among many sessions, admitting, ordering and pacing their requests."""

    def __init__(self, provider: Any, queue: Any, *, slots: int = 16,
                 buckets: tuple[tuple[TokenBucket, Callable[[Complete], float]], ...] = (),
                 budgets: Callable[[Complete], Budget | None] | None = None,
                 breaker: CircuitBreaker | None = None, call_timeout: float = 60.0,
                 shed_expired: bool = True, pause_on_429: bool = True, max_retries: int = 2):
        self.provider, self.queue, self.slots, self.buckets = provider, queue, slots, buckets
        self.budgets, self.breaker, self.call_timeout = budgets, breaker, call_timeout
        self.shed_expired, self.pause_on_429, self.max_retries = shed_expired, pause_on_429, max_retries
        self.first: deque[Complete] = deque()  # held or rate-limited requests, which go next
        self.in_flight, self.paused_until, self.waking = 0, 0.0, False
        self.stats: Counter = Counter()
        self.log: list[tuple] = []  # (call, tenant, priority, sent, dispatched, finished, deadline)

    async def receive(self, message: Any) -> None:
        if isinstance(message, Complete):
            self._admit(message)
        elif isinstance(message, PipeResult) and message.tag[0] == "call":
            self._finished(message.tag[1], message.tag[2], message)
        elif isinstance(message, PipeResult) and message.tag[0] == "retry":
            self._dispatch(message.tag[1], message.tag[2], message.tag[3])
        else:
            self.waking = False
        self._pump()

    def _admit(self, request: Complete) -> None:
        budget = self.budgets(request) if self.budgets else None
        if budget is not None and not budget.reserve(request.cost):
            return self._refuse(request, "budget", held=False)
        if not self.queue.push(request):
            return self._refuse(request, "overloaded", self._drain_time())
        self.stats["admitted"] += 1

    def _pump(self) -> None:
        while self.in_flight < self.slots:
            request = self.first.popleft() if self.first else self.queue.pop()
            if request is None:
                return
            if self.shed_expired and now() >= request.deadline:
                self._refuse(request, "expired")
                continue
            wait = max([self.paused_until - now()] +
                       [bucket.wait_time(amount(request)) for bucket, amount in self.buckets])
            if wait > 0:
                self.first.appendleft(request)
                return self._wake_in(wait)
            if self.breaker is not None and not self.breaker.allow():
                self._refuse(request, "circuit open", self.breaker.timeout)
                continue
            for bucket, amount in self.buckets:
                bucket.try_take(amount(request))
            self.in_flight += 1
            self._dispatch(request, now(), 0)

    def _dispatch(self, request: Complete, dispatched: float, attempt: int) -> None:
        self.stats["calls"] += 1
        work = asyncio.wait_for(self.provider.complete(request), self.call_timeout)
        self.ctx.pipe(work, ("call", request, (dispatched, attempt)))

    def _finished(self, request: Complete, started: tuple[float, int], result: PipeResult) -> None:
        dispatched, attempt = started
        error = result.error
        if isinstance(error, RateLimited):
            self.stats["rate_limited"] += 1
            if not self.pause_on_429 and attempt < self.max_retries:
                delay = error.retry_after * (1 + random.Random(request.call).random())
                self.ctx.pipe(asyncio.sleep(delay), ("retry", request, dispatched, attempt + 1))
                return  # the request keeps the slot while it waits, as a retry loop does
            self.in_flight -= 1
            if self.pause_on_429:
                self.paused_until = max(self.paused_until, now() + error.retry_after)
                self.first.append(request)  # the limit is shared, so the whole gate waits
                return
            return self._refuse(request, "rate limited", error.retry_after)
        self.in_flight -= 1
        if error is not None:
            if self.breaker is not None:
                self.breaker.failed()
            return self._refuse(request, "failed", 5.0)
        if self.breaker is not None:
            self.breaker.succeeded()
        budget = self.budgets(request) if self.budgets else None
        if budget is not None:
            budget.settle(request.cost, request.input_tokens + result.value)
        self.stats["completed"] += 1
        self.stats["output_tokens"] += result.value
        self.stats["input_tokens"] += request.input_tokens
        if now() > request.deadline:
            self.stats["wasted"] += 1  # the session gave up before the reply came
        self.log.append((request.call, request.tenant, request.priority, request.sent, dispatched,
                         now(), request.deadline))
        request.reply_to.tell(Completion(request.call, result.value))

    def _refuse(self, request: Complete, reason: str, retry_after: float = 0.0,
                held: bool = True) -> None:
        self.stats[reason] += 1
        budget = self.budgets(request) if self.budgets and held else None
        if budget is not None:
            budget.settle(request.cost, 0)
        request.reply_to.tell(Refused(request.call, reason, retry_after))

    def _drain_time(self) -> float:
        """A guess at how long the queue takes to drain, for the sender to wait before trying again."""
        return 5.0 + 10.0 * (self.queue.size + len(self.first)) / max(self.slots, 1)

    def _wake_in(self, seconds: float) -> None:
        if not self.waking:
            self.waking = True
            self.ctx.pipe(asyncio.sleep(seconds), ("wake",))


class SimProvider:
    """A model provider with token-bucket rate limits, a latency that grows with output, and outages."""

    def __init__(self, rpm: float, itpm: float, *, window: float = 6.0, seed: int = 0,
                 base: float = 1.0, tokens_per_second: float = 60.0,
                 outages: tuple[tuple[float, float], ...] = ()):
        self.rpm, self.itpm, self.window = rpm, itpm, window
        self.seed = seed
        self.base, self.speed, self.outages = base, tokens_per_second, outages
        self.requests: TokenBucket | None = None
        self.calls = self.refused = 0

    def _buckets(self) -> tuple[TokenBucket, TokenBucket]:
        if self.requests is None:  # built on first use, inside the loop whose clock they read
            self.requests = TokenBucket(self.rpm / 60, self.rpm / 60 * self.window, now)
            self.inputs = TokenBucket(self.itpm / 60, self.itpm / 60 * self.window, now)
        return self.requests, self.inputs

    async def complete(self, request: Complete) -> int:
        self.calls += 1
        if any(start <= now() < end for start, end in self.outages):
            await asyncio.sleep(3600)  # the call hangs until the caller times out
            raise ProviderDown("no answer")
        requests, inputs = self._buckets()
        wait = max(requests.wait_time(1), inputs.wait_time(request.input_tokens))
        if wait > 0:
            self.refused += 1
            await asyncio.sleep(0.2)
            raise RateLimited(math.ceil(wait))
        requests.try_take(1)
        inputs.try_take(request.input_tokens)
        step = request.call.rsplit("/", 1)[0]  # retries of a step receive an identical reply
        output = min(request.max_tokens, random.Random(f"{self.seed}:{step}").randint(200, 1000))
        await asyncio.sleep(self.base + output / self.speed)
        return output
