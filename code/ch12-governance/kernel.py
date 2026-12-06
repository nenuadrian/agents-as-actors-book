"""The Chapter 2 kernel grown for Chapter 12, with bounded mailboxes and a scheduler.

Cells keep a bounded mailbox and an urgent lane, and a scheduler runs them on a few workers, taking
the most urgent runnable actor from a priority run queue. A cell sits in the run queue or on a worker
at most once at a time, the rule that the flag enforces in the C++ sidebar of the chapter.
"""
from __future__ import annotations

import asyncio
import heapq
import itertools
import random
from collections import deque
from dataclasses import dataclass
from typing import Any, Awaitable, Callable


class ActorStopped(Exception):
    """The actor a message was sent to has stopped."""


class MailboxFull(Exception):
    """A bounded mailbox had no room, which tells the sender to slow down."""


@dataclass
class Envelope:
    message: Any
    sender: ActorRef | None = None
    reply: asyncio.Future | None = None


@dataclass(frozen=True)
class PipeResult:
    """The outcome of work started with Context.pipe, delivered back as a message."""

    tag: Any
    value: Any = None
    error: BaseException | None = None


START = object()  # the first message of an actor, which runs started()


class ActorRef:
    """The address of one actor. Messages sent through it reach the mailbox."""

    __slots__ = ("_cell",)

    def __init__(self, cell: Cell):
        self._cell = cell

    @property
    def path(self) -> str:
        return self._cell.path

    def tell(self, message: Any, sender: ActorRef | None = None, urgent: bool = False) -> None:
        self._cell.system._deliver(self._cell, Envelope(message, sender), urgent)

    async def ask(self, message: Any, timeout: float | None = None, urgent: bool = False) -> Any:
        future = asyncio.get_running_loop().create_future()
        self._cell.system._deliver(self._cell, Envelope(message, None, future), urgent)
        return await asyncio.wait_for(future, timeout)

    def __repr__(self) -> str:
        return f"<ActorRef {self.path}>"


class Actor:
    """Base class for actors, whose subclasses override receive and started."""

    ctx: Context

    async def started(self) -> None:
        """Runs once the kernel has set ctx, before the first message."""

    async def receive(self, message: Any) -> Any:
        """Handles one message. The return value answers an ask."""
        return None


class Context:
    """What an actor can do, given to it by the kernel as self.ctx."""

    def __init__(self, cell: Cell):
        self._cell = cell

    @property
    def self_ref(self) -> ActorRef:
        return self._cell.ref

    @property
    def parent(self) -> ActorRef | None:
        return self._cell.parent.ref if self._cell.parent else None

    def spawn(self, factory: Callable[[], Actor], name: str, **options: Any) -> ActorRef:
        return self._cell.system._spawn(self._cell, factory, name, **options)

    def become(self, behavior: Callable[[Any], Any]) -> None:
        """Sets the handler for the next message."""
        self._cell.behavior = behavior

    def stop(self, ref: ActorRef | None = None) -> None:
        self._cell.system.stop(ref or self._cell.ref)

    def pipe(self, work: Awaitable[Any], tag: Any) -> asyncio.Task:
        """Runs slow work outside the handler and delivers the outcome as a PipeResult."""
        cell = self._cell
        task = cell.system._task(work, f"{cell.path}:pipe")
        cell.pipes.add(task)

        def deliver(done: asyncio.Task) -> None:
            cell.pipes.discard(done)
            if done.cancelled() or cell.status == "stopped":
                return
            error = done.exception()
            result = PipeResult(tag, None if error else done.result(), error)
            cell.system._deliver(cell, Envelope(result), force=True)  # a reply to work already admitted

        task.add_done_callback(deliver)
        return task


class Cell:
    """The kernel's record of one actor, with a bounded mailbox and an urgent lane."""

    def __init__(self, system: ActorSystem, factory: Callable[[], Actor], name: str,
                 parent: Cell | None, capacity: int = 0, priority: int = 1,
                 overflow: str = "reject"):
        self.system, self.factory = system, factory
        self.name, self.parent = name, parent
        self.path = "/" if parent is None else f"{parent.path.rstrip('/')}/{name}"
        self.capacity, self.priority, self.overflow = capacity, priority, overflow
        self.mailbox: deque[Envelope] = deque()
        self.urgent: deque[Envelope] = deque()
        self.children: dict[str, Cell] = {}
        self.pipes: set[asyncio.Task] = set()
        self.ref = ActorRef(self)
        self.current: Envelope | None = None
        self.status = "starting"
        self.state, self.queued, self.ticket = "idle", 0, 0  # as the scheduler sees the cell

    def start(self) -> None:
        self.actor = self.factory()
        self.actor.ctx = Context(self)
        self.behavior = self.actor.receive
        self.status = "running"
        self.urgent.append(Envelope(START))
        self.system.scheduler.schedule(self, urgent=True)

    def offer(self, envelope: Envelope, urgent: bool, force: bool) -> bool:
        lane = self.urgent if urgent else self.mailbox
        if self.capacity and len(lane) >= self.capacity and not force:
            return False
        lane.append(envelope)
        return True

    def take(self) -> Envelope | None:
        lane = self.urgent or self.mailbox
        return lane.popleft() if lane else None

    def has_mail(self) -> bool:
        return bool(self.urgent or self.mailbox)

    async def handle(self, envelope: Envelope) -> None:
        self.current = envelope
        try:
            if envelope.message is START:
                result = await self.actor.started()
            else:
                result = await self.behavior(envelope.message)
        except Exception as error:
            if envelope.reply is not None and not envelope.reply.done():
                envelope.reply.set_exception(error)
            self.system._failed(self, error)
            return
        finally:
            self.current = None
        if envelope.reply is not None and not envelope.reply.done():
            envelope.reply.set_result(result)


class Scheduler:
    """Runs actors on a few workers, taking the most urgent runnable actor first."""

    def __init__(self, workers: int = 4, throughput: int = 5, seed: int | None = None):
        self.workers, self.throughput = workers, throughput
        self.run_queue: list[tuple[int, float, int, Cell]] = []
        self.tickets = itertools.count(1)
        self.random = random.Random(seed) if seed is not None else None  # Chapter 19 seeds the ties
        self.ready = asyncio.Event()
        self.handled = 0

    def start(self, system: ActorSystem) -> None:
        for i in range(self.workers):
            system._task(self._work(), f"worker-{i}")

    def schedule(self, cell: Cell, urgent: bool = False) -> None:
        priority = 0 if urgent else cell.priority
        if cell.state == "running" or (cell.state == "queued" and cell.queued <= priority):
            return
        cell.state, cell.queued, cell.ticket = "queued", priority, next(self.tickets)
        tie = self.random.random() if self.random else 0.0
        heapq.heappush(self.run_queue, (priority, tie, cell.ticket, cell))
        self.ready.set()

    async def _work(self) -> None:
        while True:
            if not self.run_queue:
                self.ready.clear()
                await self.ready.wait()
                continue
            _, _, ticket, cell = heapq.heappop(self.run_queue)
            if ticket != cell.ticket or cell.state != "queued":
                continue
            cell.state = "running"
            for _ in range(self.throughput):
                envelope = cell.take() if cell.status != "stopped" else None
                if envelope is None:
                    break
                await cell.handle(envelope)
                self.handled += 1
            cell.state = "idle"
            if cell.status != "stopped" and cell.has_mail():
                self.schedule(cell, urgent=bool(cell.urgent))


class ActorSystem:
    """Owns the actor tree, starts actors and delivers their messages."""

    def __init__(self, workers: int = 4, throughput: int = 5, seed: int | None = None):
        self.dead_letters: list[tuple[str, Any]] = []
        self._tasks: set[asyncio.Task] = set()
        self.scheduler = Scheduler(workers, throughput, seed)

    async def start(self) -> ActorSystem:
        self.root = Cell(self, Actor, "", None)
        self.root.status = "running"
        self.scheduler.start(self)
        return self

    def spawn(self, factory: Callable[[], Actor], name: str, **options: Any) -> ActorRef:
        """Starts a top-level actor under the root."""
        return self._spawn(self.root, factory, name, **options)

    def _spawn(self, parent: Cell, factory: Callable[[], Actor], name: str,
               **options: Any) -> ActorRef:
        if name in parent.children:
            raise ValueError(f"{name} already runs under {parent.path}")
        cell = Cell(self, factory, name, parent, **options)
        parent.children[name] = cell
        cell.start()
        return cell.ref

    def _task(self, work: Awaitable[Any], name: str) -> asyncio.Task:
        task = asyncio.ensure_future(work)
        task.set_name(name)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    def _deliver(self, cell: Cell, envelope: Envelope, urgent: bool = False,
                 force: bool = False) -> None:
        if cell.status == "stopped":
            self.dead_letters.append((cell.path, envelope.message))
            if envelope.reply is not None and not envelope.reply.done():
                envelope.reply.set_exception(ActorStopped(f"{cell.path} has stopped"))
            return
        if not cell.offer(envelope, urgent, force):
            error = MailboxFull(f"the mailbox of {cell.path} is full")
            if envelope.reply is not None:
                envelope.reply.set_exception(error)
            elif cell.overflow == "reject":
                raise error
            else:
                self.dead_letters.append((cell.path, envelope.message))
            return
        self.scheduler.schedule(cell, urgent)

    def _failed(self, cell: Cell, error: Exception) -> None:
        """Stops the actor, where Chapter 8 will pass the failure to a supervisor."""
        self.stop(cell.ref)

    def stop(self, ref: ActorRef) -> None:
        cell = ref._cell
        if cell.status == "stopped":
            return
        for child in list(cell.children.values()):
            self.stop(child.ref)
        cell.status = "stopped"
        for task in list(cell.pipes):
            task.cancel()
        reply = cell.current.reply if cell.current else None
        if reply is not None and not reply.done():
            reply.set_exception(ActorStopped(f"{cell.path} stopped"))
        for lane in (cell.urgent, cell.mailbox):
            while lane:
                self._deliver(cell, lane.popleft())
        if cell.parent is not None:
            cell.parent.children.pop(cell.name, None)

    async def shutdown(self) -> None:
        self.stop(self.root.ref)
        pending = [t for t in self._tasks if t is not asyncio.current_task()]
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
