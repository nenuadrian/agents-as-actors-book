"""The Chapter 2 kernel, grown for deterministic simulation.

A failed actor restarts in place and keeps the mailbox, as the supervisors of Chapter 8
arrange, and messages travel through a Network that delivers them after delays drawn
from a seed, keeping the order between a pair of actors. The network also drops, delays
and duplicates messages and loses replies when a fault plan arms it to. VirtualTimeLoop
moves the clock straight to the next timer whenever no actor has work, so minutes of
model latency pass in milliseconds.
"""

from __future__ import annotations

import asyncio
import contextvars
import random
from dataclasses import dataclass, replace
from typing import Any, Callable

# The path of the actor whose handler is running, which tells the network the sender.
sender_path: contextvars.ContextVar[str] = contextvars.ContextVar(
    "sender_path", default="/outside"
)


def now() -> float:
    return asyncio.get_running_loop().time()


class ActorStopped(Exception):
    """The actor a message was sent to has stopped."""


class ActorCrashed(Exception):
    """The actor failed or restarted before it replied."""


@dataclass
class Envelope:
    message: Any
    sender: str
    reply: asyncio.Future | None = None


class ActorRef:
    """The address of one actor. Messages sent through it go through the network."""

    __slots__ = ("_cell",)

    def __init__(self, cell: Cell):
        self._cell = cell

    @property
    def path(self) -> str:
        return self._cell.path

    @property
    def alive(self) -> bool:
        return self._cell.status != "stopped"

    def tell(self, message: Any) -> None:
        envelope = Envelope(message, sender_path.get())
        self._cell.system.network.send(self._cell, envelope)

    async def ask(self, message: Any, timeout: float) -> Any:
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        envelope = Envelope(message, sender_path.get(), future)
        self._cell.system.network.send(self._cell, envelope)
        # A timer on the loop, which behaves alike in Python 3.11 and 3.12.
        error = asyncio.TimeoutError(f"no reply from {self.path} within {timeout:g}s")
        timer = loop.call_later(timeout, _settle, future, error)
        try:
            return await future
        finally:
            timer.cancel()


class Actor:
    ctx: Context

    async def started(self) -> None:
        """Runs when an incarnation starts, including after a restart."""

    async def receive(self, message: Any) -> Any:
        return None


class Context:
    def __init__(self, cell: Cell):
        self._cell = cell

    @property
    def self_ref(self) -> ActorRef:
        return self._cell.ref

    def spawn(self, factory: Callable[[], Actor], name: str,
              restart: str = "permanent") -> ActorRef:
        return self._cell.system._spawn(self._cell, factory, name, restart)

    def child(self, name: str) -> ActorRef | None:
        cell = self._cell.children.get(name)
        return cell.ref if cell is not None and cell.status != "stopped" else None


class Cell:
    """The record of one actor, which keeps the mailbox while incarnations change."""

    def __init__(self, system: ActorSystem, factory: Callable[[], Actor], name: str,
                 parent: Cell | None, restart: str):
        self.system, self.factory, self.name, self.parent = system, factory, name, parent
        self.path = "/" if parent is None else f"{parent.path.rstrip('/')}/{name}"
        self.restart = restart  # permanent, transient or temporary, as in OTP
        self.mailbox: asyncio.Queue[Envelope] = asyncio.Queue()
        self.children: dict[str, Cell] = {}
        self.ref = ActorRef(self)
        self.current: Envelope | None = None
        self.status = "starting"
        self.restart_times: list[float] = []
        self.incarnation = 0

    def start(self) -> None:
        self.incarnation += 1
        self.task = self.system._task(self._run())

    async def _run(self) -> None:
        # A task copies the context variables of the code that created it, so the
        # sender is set afresh, or the actor would send as whoever started it.
        sender_path.set(self.path)
        try:
            self.actor = self.factory()
            self.actor.ctx = Context(self)
            self.status = "running"
            await self.actor.started()
            while True:
                envelope = self.current = await self.mailbox.get()
                result = await self.actor.receive(envelope.message)
                self.current = None
                if envelope.reply is not None:
                    self.system.network.reply(self, envelope, result)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            self.system._failed(self, error)


class ActorSystem:
    """Owns the actor tree, restarts actors that fail and records a trace."""

    def __init__(self, network: Network, max_restarts: int = 5, within: float = 10.0):
        self.network, self.max_restarts, self.within = network, max_restarts, within
        network.system = self
        self.trace: list[str] = []
        self.escalations = 0
        # A dict iterates in insertion order. A set of tasks would iterate in order
        # of memory addresses, which differ from run to run.
        self._tasks: dict[asyncio.Task, None] = {}
        self.root = Cell(self, Actor, "", None, "permanent")
        self.root.status = "running"

    def log(self, path: str, what: str) -> None:
        self.trace.append(f"{now():9.3f}  {path}  {what}")

    def spawn(self, factory: Callable[[], Actor], path: str,
              restart: str = "permanent") -> ActorRef:
        """Starts an actor at a path such as /models/main, with plain parents."""
        *parents, name = [part for part in path.split("/") if part]
        cell = self.root
        for part in parents:
            cell = cell.children.get(part) or self._spawn(cell, Actor, part, "permanent")._cell
        return self._spawn(cell, factory, name, restart)

    def find(self, path: str) -> Cell | None:
        cell = self.root
        for part in [part for part in path.split("/") if part]:
            cell = cell.children.get(part)
            if cell is None:
                return None
        return cell if cell.status != "stopped" else None

    def crash(self, path: str, reason: str) -> bool:
        """Fails an actor at once, as if the process it ran in had died."""
        cell = self.find(path)
        if cell is None or cell.status != "running":
            return False
        cell.task.cancel()
        self._failed(cell, ActorCrashed(reason))
        return True

    async def shutdown(self) -> None:
        for cell in list(self.root.children.values()):
            self.stop(cell, "shutdown")
        await asyncio.gather(*self._tasks, return_exceptions=True)

    def _spawn(self, parent: Cell, factory: Callable[[], Actor], name: str,
               restart: str) -> ActorRef:
        cell = Cell(self, factory, name, parent, restart)
        parent.children[name] = cell
        cell.start()
        return cell.ref

    def _task(self, work) -> asyncio.Task:
        task = asyncio.ensure_future(work)
        self._tasks[task] = None
        task.add_done_callback(lambda done: self._tasks.pop(done, None))
        return task

    def _enqueue(self, cell: Cell, envelope: Envelope) -> None:
        """Called by the network when a message arrives."""
        name = type(envelope.message).__name__
        if cell.status == "stopped":
            self.log(cell.path, f"dead letter {name}")
            _settle(envelope.reply, ActorStopped(f"{cell.path} has stopped"))
            return
        self.log(cell.path, f"<- {name} from {envelope.sender}")
        cell.mailbox.put_nowait(envelope)

    def _failed(self, cell: Cell, error: Exception) -> None:
        if cell.status == "stopped":
            return
        self.log(cell.path, f"failed, {type(error).__name__}: {error}")
        if cell.current is not None:
            _settle(cell.current.reply, ActorCrashed(f"{cell.path} failed, no reply"))
            cell.current = None
        for child in list(cell.children.values()):
            self.stop(child, "parent failed")
        at = now()
        recent = [t for t in cell.restart_times if at - t < self.within]
        cell.restart_times = recent + [at]
        if cell.restart == "temporary":
            self.stop(cell, "temporary, so not restarted")
        elif len(cell.restart_times) > self.max_restarts:
            self.escalations += 1
            limit = f"{self.max_restarts} restarts in {self.within:g}s"
            self.stop(cell, f"escalated after {limit}")
        else:
            cell.status = "restarting"
            cell.start()
            self.log(cell.path, f"restarted as incarnation {cell.incarnation}")

    def stop(self, cell: Cell, reason: str) -> None:
        if cell.status == "stopped":
            return
        for child in list(cell.children.values()):
            self.stop(child, "parent stopped")
        cell.status = "stopped"
        if cell.task is not asyncio.current_task():
            cell.task.cancel()
        error = ActorStopped(f"{cell.path} stopped, {reason}")
        if cell.current is not None:
            _settle(cell.current.reply, error)
        while not cell.mailbox.empty():
            _settle(cell.mailbox.get_nowait().reply, error)
        if cell.parent is not None and cell.parent.children.get(cell.name) is cell:
            del cell.parent.children[cell.name]
        self.log(cell.path, f"stopped, {reason}")


def _settle(future: asyncio.Future | None, outcome: Any) -> None:
    if future is None or future.done():
        return
    if isinstance(outcome, BaseException):
        future.set_exception(outcome)
    else:
        future.set_result(outcome)


class Network:
    """Delivers messages after seeded delays and applies armed faults."""

    def __init__(self, seed: int, jitter: float = 0.02, delay: float = 45.0):
        self.random = random.Random(f"network/{seed}")
        self.jitter, self.delay = jitter, delay
        self.last: dict[tuple[str, str], float] = {}
        self.armed: list[tuple[str, str]] = []  # (fault, target path) pairs
        self.system: ActorSystem | None = None

    def arm(self, fault: str, target: str) -> None:
        self.armed.append((fault, target))

    def send(self, cell: Cell, envelope: Envelope) -> None:
        fault = self._take(("drop", "delay", "duplicate"), cell.path)
        name, sender = type(envelope.message).__name__, envelope.sender
        if fault == "drop":
            self.system.log(cell.path, f"lost {name} from {sender}")
            return
        loop, enqueue = asyncio.get_running_loop(), self.system._enqueue
        extra = self.delay if fault == "delay" else 0.0
        loop.call_at(self._when(sender, cell.path, extra), enqueue, cell, envelope)
        if fault == "duplicate":
            copy = replace(envelope)
            loop.call_at(self._when(sender, cell.path), enqueue, cell, copy)
        if fault is not None:
            done = {"delay": "delayed", "duplicate": "duplicated"}[fault]
            self.system.log(cell.path, f"{done} {name} from {sender}")

    def reply(self, cell: Cell, envelope: Envelope, result: Any) -> None:
        if self._take(("lose_ack",), cell.path):
            name = type(envelope.message).__name__
            self.system.log(cell.path, f"lost the reply to {name}")
            return
        when = self._when(cell.path, envelope.sender)
        asyncio.get_running_loop().call_at(when, _settle, envelope.reply, result)

    def _when(self, sender: str, receiver: str, extra: float = 0.0) -> float:
        when = now() + self.random.uniform(0.001, self.jitter) + extra
        when = max(when, self.last.get((sender, receiver), 0.0))  # no overtaking
        self.last[(sender, receiver)] = when
        return when

    def _take(self, faults: tuple[str, ...], target: str) -> str | None:
        for item in self.armed:  # the first armed fault that matches is used up
            if item[0] in faults and item[1] == target:
                self.armed.remove(item)
                return item[0]
        return None


class _VirtualSelector:
    """Polls the real selector without waiting, and moves virtual time on."""

    def __init__(self, selector, loop: VirtualTimeLoop):
        self._selector, self._loop = selector, loop

    def select(self, timeout: float | None = None):
        events = self._selector.select(0)
        if events or timeout is None:
            return events or self._selector.select(timeout)
        self._loop.advance(timeout)
        return []

    def __getattr__(self, name: str):
        return getattr(self._selector, name)


class VirtualTimeLoop(asyncio.SelectorEventLoop):
    """An event loop whose clock jumps to the next timer when idle."""

    def __init__(self) -> None:
        super().__init__()
        self._now = 0.0
        self._selector = _VirtualSelector(self._selector, self)

    def time(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += max(seconds, 0.0)
