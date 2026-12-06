from __future__ import annotations

import asyncio
import json
import math
import random
import time
from collections import Counter
from dataclasses import asdict, dataclass, field
from typing import Any, Callable

from agents_as_actors.agent.model import Complete, ModelError, ModelReply, ModelRequest, estimate_tokens
from agents_as_actors.kernel import Actor, ActorCrashed, ActorStopped, Address, Event


class StaticRouter(Actor):
    """Sends a model request to the model actor that a fixed rule names."""

    def __init__(self, arms: dict[str, Address],
                 rule: Callable[[ModelRequest], str]):
        self.arms = arms
        self.rule = rule

    async def receive(self, message: Any) -> Any:
        if isinstance(message, Complete):
            arm = self.rule(message.request)
            self.ctx.publish("route", arm, task=message.request.task, arm=arm)
            reply = self.ctx.defer()
            self.ctx.background(self._forward(self.arms[arm], message, reply))
        return None

    async def _forward(self, target: Address, message: Complete,
                       reply: asyncio.Future | None) -> None:
        try:
            result = await target.ask(message)
        except Exception as error:
            if reply is not None and not reply.done():
                reply.set_exception(error)
            return
        if reply is not None and not reply.done():
            reply.set_result(result)


def ticket_rule(request: ModelRequest) -> str:
    """A hand-written rule, with the reviewer and later coder steps on main."""
    if request.agent == "reviewer":
        return "main"
    turns = sum(1 for entry in request.transcript if entry["role"] == "assistant")
    return "small" if turns < 2 else "main"


FEATURES = ("bias", "coder", "reviewer", "turns", "prompt_ktokens", "last_error")


def features(request: ModelRequest) -> list[float]:
    """The router's view of a request, built without calling a model."""
    turns = sum(1 for entry in request.transcript if entry["role"] == "assistant")
    results = [result for entry in request.transcript if entry["role"] == "tool"
               for result in entry["results"]]
    text = request.system + json.dumps(request.transcript, default=str)
    return [1.0,
            1.0 if request.agent == "coder" else 0.0,
            1.0 if request.agent == "reviewer" else 0.0,
            min(turns, 20) / 20,
            min(estimate_tokens(text), 32_000) / 1000,
            1.0 if results and results[-1]["is_error"] else 0.0]


def route_key(request: ModelRequest) -> str:
    """Names the step of a request by the journal step, which a retried step keeps."""
    return f"{request.task}/{request.agent}/{request.step}"


class LinearArm:
    """Ridge regressions of quality and cost on the context, for one arm."""

    def __init__(self, dimensions: int, ridge: float = 1.0,
                 targets: tuple[str, ...] = ("quality", "cost")):
        self.a_inv = [[1.0 / ridge if i == j else 0.0 for j in range(dimensions)]
                      for i in range(dimensions)]
        self.b = {target: [0.0] * dimensions for target in targets}
        self.n = 0

    def predict(self, x: list[float]) -> tuple[dict[str, float], float]:
        """The estimates of the targets at x, and the confidence width along x."""
        v = _mat_vec(self.a_inv, x)
        width = math.sqrt(max(_dot(x, v), 0.0))
        return {target: _dot(b, v) for target, b in self.b.items()}, width

    def update(self, x: list[float], **observed: float) -> None:
        v = _mat_vec(self.a_inv, x)
        scale = 1.0 + _dot(x, v)
        for i, row in enumerate(self.a_inv):
            for j in range(len(row)):
                row[j] -= v[i] * v[j] / scale
        for target, value in observed.items():
            self.b[target] = [b + value * xi for b, xi in zip(self.b[target], x)]
        self.n += 1


def _dot(u: list[float], v: list[float]) -> float:
    return sum(a * b for a, b in zip(u, v))


def _mat_vec(m: list[list[float]], v: list[float]) -> list[float]:
    return [_dot(row, v) for row in m]


@dataclass(frozen=True)


class Price:
    """A model actor's price per thousand tokens, in the runtime's cost units."""

    input: float
    output: float

    def of(self, reply: ModelReply) -> float:
        tokens_in = reply.usage.get("input_tokens", 0)
        tokens_out = reply.usage.get("output_tokens", 0)
        return (tokens_in * self.input + tokens_out * self.output) / 1000


class BudgetPacer:
    """Moves the weight on cost until the average cost of a step tracks a target."""

    def __init__(self, target: float, weight: float = 1.0, rate: float = 0.05,
                 bounds: tuple[float, float] = (0.01, 1000.0)):
        self.target = target
        self.weight = weight
        self.rate = rate
        self.bounds = bounds

    def observe(self, cost: float) -> None:
        step = self.rate * (cost - self.target) / self.target
        low, high = self.bounds
        self.weight = min(high, max(low, self.weight * math.exp(step)))


@dataclass(frozen=True)


class Baseline:
    """An off-policy estimate of the static rule, with the weight on cost it was made at."""

    value: float
    weight: float


class LearnedRouter(Actor):
    """Routes a request to the arm with the best optimistic reward net of cost."""

    def __init__(self, arms: dict[str, Address], prices: dict[str, Price],
                 pacer: BudgetPacer, *, rule: Callable[[ModelRequest], str],
                 fallback: str, pinned: dict[str, str] | None = None,
                 alpha: float = 0.5, epsilon: float = 0.1, explore_per_task: int = 3,
                 baseline: Baseline | None = None, margin: float = 0.3,
                 seed: int = 0):
        self.arms, self.prices, self.pacer = arms, prices, pacer
        self.rule, self.fallback, self.pinned = rule, fallback, pinned or {}
        self.alpha, self.epsilon, self.explore_per_task = alpha, epsilon, explore_per_task
        self.baseline, self.margin, self.seed = baseline, margin, seed

    def _choose(self, request: ModelRequest) -> RouteRecord:
        x, allowed = features(request), self._allowed(request)
        scores = {}
        for name in allowed:
            estimate, width = self.models[name].predict(x)
            scores[name] = (estimate["quality"] + self.alpha * width
                            - self.pacer.weight * estimate["cost"])
        greedy = max(scores, key=scores.get)
        if self.mode == "static" or not all(map(math.isfinite, scores.values())):
            rule = self.rule(request)
            greedy = rule if rule in allowed else allowed[0]
        budget_left = self.explored[request.task] < self.explore_per_task
        epsilon = self.epsilon if len(allowed) > 1 and budget_left else 0.0
        share = epsilon / len(allowed)
        probabilities = {name: share + (1 - epsilon) * (name == greedy)
                         for name in allowed}
        names, weights = list(probabilities), list(probabilities.values())
        arm = self.random.choices(names, weights)[0]
        self.explored[request.task] += arm != greedy
        return RouteRecord(route_key(request), x, arm, probabilities[arm],
                           probabilities, self.version, self.mode)

    async def started(self) -> None:
        self.models = {name: LinearArm(len(FEATURES)) for name in self.arms}
        self.open: dict[str, RouteRecord] = {}
        self.explored: Counter[str] = Counter()
        self.failures: Counter[str] = Counter()
        self.retry_at: dict[str, float] = {}
        self.random = random.Random(self.seed)
        self.version, self.mode = 0, "learned"
        self.recent = self.baseline.value if self.baseline else None

    async def receive(self, message: Any) -> Any:
        if isinstance(message, Complete):
            record = self._choose(message.request)
            if record.key in self.open:
                self.ctx.publish("route_superseded", record.key, key=record.key)
            self.open[record.key] = record
            self.ctx.publish("route", record.arm, key=record.key, arm=record.arm,
                             propensity=record.propensity)
            self.ctx.background(self._forward(message, record, self.ctx.defer()))
        elif isinstance(message, Outcome) and message.key in self.open:
            self._learn(self.open.pop(message.key), message.quality)
        return None

    def _learn(self, record: RouteRecord, quality: float) -> None:
        record.quality = quality
        model = self.models[record.arm]
        model.update(record.context, quality=quality, cost=record.cost)
        self.version += 1
        self.ctx.publish("route_outcome", record.key, **asdict(record))
        self._guard(record)

    def _allowed(self, request: ModelRequest) -> list[str]:
        now = time.monotonic()
        healthy = [name for name in self.arms
                   if self.failures[name] < 3 or now > self.retry_at[name]]
        if request.agent in self.pinned:
            healthy = [n for n in healthy if n == self.pinned[request.agent]]
        return healthy or [self.fallback]

    async def _forward(self, message: Complete, record: RouteRecord,
                       reply: asyncio.Future | None) -> None:
        arm = record.arm
        try:
            try:
                result = await self.arms[arm].ask(message)
            except (ModelError, TimeoutError, ActorStopped, ActorCrashed) as error:
                self.failures[arm] += 1
                self.retry_at[arm] = time.monotonic() + 30.0
                if arm == self.fallback:
                    raise
                record.fallback = f"{arm} failed with {type(error).__name__}"
                self.ctx.publish("route_fallback", record.fallback, key=record.key)
                arm = self.fallback
                result = await self.arms[arm].ask(message)
            self.failures[arm] = 0
            record.cost = self.prices[arm].of(result)
            self.pacer.observe(record.cost)
        except Exception as error:
            if reply is not None and not reply.done():
                reply.set_exception(error)
            return
        if reply is not None and not reply.done():
            reply.set_result(result)

    def _guard(self, record: RouteRecord) -> None:
        if self.baseline is None:
            return
        reward = record.quality - self.baseline.weight * record.cost
        self.recent = 0.98 * self.recent + 0.02 * reward
        floor = self.baseline.value - self.margin * abs(self.baseline.value)
        if self.mode == "learned" and self.recent < floor:
            self.mode = "static"
            self.ctx.publish("route_guard", f"{self.recent:.3f} < {floor:.3f}")


@dataclass


class RouteRecord:
    """One routing decision, kept open until the outcome of the step arrives."""

    key: str
    context: list[float]
    arm: str
    propensity: float
    probabilities: dict[str, float]
    version: int
    mode: str
    cost: float = 0.0
    quality: float | None = None
    fallback: str = ""


@dataclass(frozen=True)


class Outcome:
    """The quality of a routed step, between 0 and 1, once the runtime knows it."""

    key: str
    quality: float


class OutcomeWatcher(Actor):
    """Turns runtime events into an outcome per routed step."""

    def __init__(self, router: Address, share: float = 0.5):
        self.router = router
        self.share = share

    async def started(self) -> None:
        self.steps: dict[str, dict[str, list[bool]]] = {}
        self.ctx.system.events.subscribe(self.ctx.self_ref)

    async def stopped(self) -> None:
        self.ctx.system.events.unsubscribe(self.ctx.self_ref)

    async def receive(self, event: Any) -> Any:
        data = event.data
        task, step, role = data.get("task"), data.get("step"), data.get("role")
        if event.kind == "model_reply" and isinstance(step, int):
            key = f"{task}/{data.get('agent')}/{step}"
            self.steps.setdefault(task, {})[key] = []
        elif event.kind == "message" and role in ("tool_result", "tool_error"):
            if self.steps.get(task):
                latest = list(self.steps[task].values())[-1]
                latest.append(role == "tool_result")
        elif event.kind == "task_finished" and task in self.steps:
            done = 1.0 if data.get("status") == "done" else 0.0
            for key, results in self.steps.pop(task).items():
                own = sum(results) / len(results) if results else done
                quality = (1 - self.share) * own + self.share * done
                self.router.tell(Outcome(key, quality))
        return None


Policy = Callable[[list[float]], dict[str, float]]


def estimate_value(records: list[dict], target: Policy,
                   reward_model: Callable[[list[float], str], float],
                   weight: float) -> dict[str, float]:
    """IPS, self-normalized IPS and doubly robust estimates of a policy's value."""
    ips = dr = total = squares = 0.0
    for record in records:
        x, arm = record["context"], record["arm"]
        reward = record["quality"] - weight * record["cost"]
        chosen = target(x)
        w = chosen.get(arm, 0.0) / record["propensity"]
        direct = sum(p * reward_model(x, a) for a, p in chosen.items())
        ips += w * reward
        dr += direct + w * (reward - reward_model(x, arm))
        total += w
        squares += w * w
    n = len(records)
    return {"ips": ips / n, "dr": dr / n,
            "snips": ips / total if total else math.nan,
            "effective_n": total * total / squares if squares else 0.0}


def greedy_policy(models: dict[str, LinearArm], weight: float) -> Policy:
    """The policy a router would follow with the given models and exploration off."""

    def policy(x: list[float]) -> dict[str, float]:
        scores = {name: net_reward(m, x, weight) for name, m in models.items()}
        return {max(scores, key=scores.get): 1.0}

    return policy


def net_reward(model: LinearArm, x: list[float], weight: float) -> float:
    estimate, _ = model.predict(x)
    return estimate["quality"] - weight * estimate["cost"]
