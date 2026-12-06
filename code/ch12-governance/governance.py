"""The parts that govern model capacity, kept free of actors so that tests and notebooks can use them directly.

A token bucket paces admission, and a fair queue orders waiting requests by class and shares a class
across tenants by deficit round robin. A budget holds token credits for a task and the tenant above
it, and a circuit breaker stops calls to a provider that keeps failing. The gate in gate.py puts them
together.
"""
from __future__ import annotations

from collections import deque
from typing import Any, Callable

INTERACTIVE, AGENT, BACKGROUND = 0, 1, 2  # priority classes, most urgent first


class TokenBucket:
    """Holds up to capacity tokens and refills at rate tokens a second."""

    def __init__(self, rate: float, capacity: float, clock: Callable[[], float]):
        self.rate, self.capacity, self.clock = rate, capacity, clock
        self.tokens, self.stamp = capacity, clock()

    def _refill(self) -> None:
        now = self.clock()
        self.tokens = min(self.capacity, self.tokens + (now - self.stamp) * self.rate)
        self.stamp = now

    def wait_time(self, amount: float) -> float:
        """Seconds until amount tokens are there, or infinity for more than the bucket holds."""
        if amount > self.capacity:
            return float("inf")
        self._refill()
        missing = amount - self.tokens
        return missing / self.rate if missing > 1e-9 else 0.0  # rounding is not a shortfall

    def try_take(self, amount: float) -> bool:
        if self.wait_time(amount) > 0:
            return False
        self.tokens -= amount
        return True


class FairQueue:
    """Waiting requests by priority class, shared within a class across tenants by deficit round robin."""

    def __init__(self, quantum: int, weights: dict[str, float] | None = None, per_tenant: int = 0):
        self.quantum, self.weights, self.per_tenant = quantum, weights or {}, per_tenant
        self.queues: dict[tuple[int, str], deque] = {}
        self.turns: dict[int, deque[str]] = {}  # tenants with requests waiting, per class
        self.deficit: dict[tuple[int, str], float] = {}
        self.size = 0

    def push(self, request: Any) -> bool:
        key = (request.priority, request.tenant)
        queue = self.queues.setdefault(key, deque())
        if self.per_tenant and len(queue) >= self.per_tenant:
            return False
        if not queue:
            self.turns.setdefault(request.priority, deque()).append(request.tenant)
            self.deficit[key] = 0.0
        queue.append(request)
        self.size += 1
        return True

    def pop(self) -> Any | None:
        for priority in sorted(p for p, turn in self.turns.items() if turn):
            turn = self.turns[priority]
            while True:
                tenant = turn[0]
                key = (priority, tenant)
                queue = self.queues[key]
                if self.deficit[key] < queue[0].cost:
                    self.deficit[key] += self.quantum * self.weights.get(tenant, 1.0)
                if self.deficit[key] < queue[0].cost:
                    turn.rotate(-1)  # the turn ends, and the deficit waits for the next one
                    continue
                request = queue.popleft()
                self.deficit[key] -= request.cost
                self.size -= 1
                if not queue:
                    turn.popleft()  # an idle tenant keeps no credit
                elif self.deficit[key] < queue[0].cost:
                    turn.rotate(-1)
                return request
        return None


class ArrivalQueue:
    """Waiting requests in order of arrival, by class when classes is True. The baseline for FairQueue."""

    def __init__(self, classes: bool = True, limit: int = 0):
        self.classes, self.limit = classes, limit
        self.lanes: dict[int, deque] = {}
        self.size = 0

    def push(self, request: Any) -> bool:
        if self.limit and self.size >= self.limit and (request.priority > INTERACTIVE or not self.classes):
            return False  # with classes, a person's request is not refused for room
        self.lanes.setdefault(request.priority if self.classes else 0, deque()).append(request)
        self.size += 1
        return True

    def pop(self) -> Any | None:
        for lane in sorted(k for k, q in self.lanes.items() if q):
            self.size -= 1
            return self.lanes[lane].popleft()
        return None


class Budget:
    """Credits of model tokens for a task or a tenant, held before a call and settled after it."""

    def __init__(self, limit: int, parent: Budget | None = None):
        self.limit, self.parent = limit, parent
        self.spent = self.held = 0

    def reserve(self, amount: int) -> bool:
        if self.spent + self.held + amount > self.limit:
            return False
        if self.parent is not None and not self.parent.reserve(amount):
            return False
        self.held += amount
        return True

    def settle(self, reserved: int, used: int) -> None:
        self.held -= reserved
        self.spent += used
        if self.parent is not None:
            self.parent.settle(reserved, used)


class CheckedBudget(Budget):
    """The check most harnesses make, that the tokens spent so far are under the limit."""

    def reserve(self, amount: int) -> bool:
        if self.spent >= self.limit:
            return False
        return self.parent is None or self.parent.reserve(amount)

    def settle(self, reserved: int, used: int) -> None:
        self.spent += used
        if self.parent is not None:
            self.parent.settle(reserved, used)


class CircuitBreaker:
    """Closed, open or half-open, like the breakers of Release It! and Akka."""

    def __init__(self, clock: Callable[[], float], max_failures: int = 5,
                 reset_timeout: float = 30.0, backoff: float = 2.0, max_timeout: float = 240.0):
        self.clock, self.max_failures = clock, max_failures
        self.reset_timeout, self.backoff, self.max_timeout = reset_timeout, backoff, max_timeout
        self.state, self.failures, self.timeout = "closed", 0, reset_timeout
        self.opened_at, self.trial = 0.0, False

    def allow(self) -> bool:
        if self.state == "open" and self.clock() - self.opened_at >= self.timeout:
            self.state, self.trial = "half-open", False
        if self.state == "closed":
            return True
        if self.state == "half-open" and not self.trial:
            self.trial = True
            return True
        return False

    def succeeded(self) -> None:
        if self.state != "open":
            self.state, self.failures, self.timeout = "closed", 0, self.reset_timeout

    def failed(self) -> None:
        if self.state == "half-open":
            self.timeout = min(self.timeout * self.backoff, self.max_timeout)
            self.state, self.opened_at = "open", self.clock()
        elif self.state == "closed":
            self.failures += 1
            if self.failures >= self.max_failures:
                self.state, self.opened_at = "open", self.clock()
