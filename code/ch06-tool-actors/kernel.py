"""The Chapter 2 kernel with two additions from Chapter 5, defer and pipe.

defer takes over the reply to the ask being handled, so the actor can answer after the handler
returns, and pipe runs work outside the handler and delivers the outcome as a PipeResult message.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Awaitable, Callable


class ActorStopped(Exception):
    """The actor a message was sent to has stopped."""


@dataclass(frozen=True)
class PipeResult:
    """The outcome of work started with Context.pipe, delivered to the mailbox."""

    tag: Any
    value: Any = None
    error: BaseException | None = None


@dataclass
class Envelope:
    message: Any
    sender: ActorRef | None = None
    reply: asyncio.Future | None = None


class ActorRef:
    """The address of one actor. Messages sent through it reach the mailbox."""

    __slots__ = ("_cell",)

    def __init__(self, cell: Cell):
        self._cell = cell

    @property
    def path(self) -> str:
        return self._cell.path

    def tell(self, message: Any, sender: ActorRef | None = None) -> None:
        self._cell.system._deliver(self._cell, Envelope(message, sender))

    async def ask(self, message: Any, timeout: float | None = None) -> Any:
        future = asyncio.get_running_loop().create_future()
        self._cell.system._deliver(self._cell, Envelope(message, None, future))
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

    def spawn(self, factory: Callable[[], Actor], name: str) -> ActorRef:
        return self._cell.system._spawn(self._cell, factory, name)

    def become(self, behavior: Callable[[Any], Any]) -> None:
        """Sets the handler for the next message."""
        self._cell.behavior = behavior

    def stop(self, ref: ActorRef | None = None) -> None:
        self._cell.system.stop(ref or self._cell.ref)

    def defer(self) -> asyncio.Future | None:
        """Takes over the reply to the current ask, to be set later."""
        current = self._cell.current
        if current is None or current.reply is None:
            return None
        self._cell.deferred = True
        self._cell.waiting.add(current.reply)
        current.reply.add_done_callback(self._cell.waiting.discard)
        return current.reply

    def pipe(self, work: Awaitable[Any], tag: Any) -> asyncio.Task:
        """Runs work outside the handler and tells the outcome to the actor."""
        task = self._cell.system._task(work, f"{self._cell.path}:pipe")
        self._cell.pipes.add(task)

        def deliver(done: asyncio.Task) -> None:
            self._cell.pipes.discard(done)
            if done.cancelled() or self._cell.status == "stopped":
                return
            error = done.exception()
            value = None if error else done.result()
            self._cell.ref.tell(PipeResult(tag, value, error))

        task.add_done_callback(deliver)
        return task


class Cell:
    """The kernel's record of one actor. It owns the mailbox and runs the loop."""

    def __init__(self, system: ActorSystem, factory: Callable[[], Actor],
                 name: str, parent: Cell | None):
        self.system, self.factory = system, factory
        self.name, self.parent = name, parent
        self.path = "/" if parent is None else f"{parent.path.rstrip('/')}/{name}"
        self.mailbox: asyncio.Queue[Envelope] = asyncio.Queue()
        self.children: dict[str, Cell] = {}
        self.ref = ActorRef(self)
        self.current: Envelope | None = None
        self.deferred = False
        self.pipes: set[asyncio.Task] = set()
        self.waiting: set[asyncio.Future] = set()
        self.status = "starting"

    def start(self) -> None:
        self.task = self.system._task(self._run(), self.path)

    async def _run(self) -> None:
        try:
            self.actor = self.factory()
            self.actor.ctx = Context(self)
            self.behavior = self.actor.receive
            self.status = "running"
            await self.actor.started()
        except Exception as error:
            return self.system._failed(self, error)
        while self.status == "running":
            envelope = self.current = await self.mailbox.get()
            self.deferred = False
            try:
                result = await self.behavior(envelope.message)
            except Exception as error:
                if envelope.reply is not None and not envelope.reply.done():
                    envelope.reply.set_exception(error)
                return self.system._failed(self, error)
            finally:
                self.current = None
            if envelope.reply is not None and not envelope.reply.done() \
                    and not self.deferred:
                envelope.reply.set_result(result)


class ActorSystem:
    """Owns the actor tree, starts actors and delivers their messages."""

    def __init__(self):
        self.dead_letters: list[tuple[str, Any]] = []
        self._tasks: set[asyncio.Task] = set()

    async def start(self) -> ActorSystem:
        self.root = Cell(self, Actor, "", None)
        self.root.start()
        return self

    def spawn(self, factory: Callable[[], Actor], name: str) -> ActorRef:
        """Starts a top-level actor under the root."""
        return self._spawn(self.root, factory, name)

    def _spawn(self, parent: Cell, factory: Callable[[], Actor],
               name: str) -> ActorRef:
        if name in parent.children:
            raise ValueError(f"{name} already runs under {parent.path}")
        cell = Cell(self, factory, name, parent)
        parent.children[name] = cell
        cell.start()
        return cell.ref

    def _task(self, work, name: str) -> asyncio.Task:
        task = asyncio.create_task(work, name=name)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    def _deliver(self, cell: Cell, envelope: Envelope) -> None:
        if cell.status == "stopped":
            self.dead_letters.append((cell.path, envelope.message))
            if envelope.reply is not None and not envelope.reply.done():
                error = ActorStopped(f"{cell.path} has stopped")
                envelope.reply.set_exception(error)
            return
        cell.mailbox.put_nowait(envelope)

    def _failed(self, cell: Cell, error: Exception) -> None:
        """Chapter 8 passes the failure to a supervisor. For now the actor stops."""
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
        if cell.task is not asyncio.current_task():
            cell.task.cancel()
        reply = cell.current.reply if cell.current else None
        for waiting in [reply, *cell.waiting]:  # the asks it was handling or had deferred
            if waiting is not None and not waiting.done():
                waiting.set_exception(ActorStopped(f"{cell.path} stopped"))
        while not cell.mailbox.empty():
            self._deliver(cell, cell.mailbox.get_nowait())
        if cell.parent is not None:
            cell.parent.children.pop(cell.name, None)

    async def shutdown(self) -> None:
        self.stop(self.root.ref)
        pending = [t for t in self._tasks if t is not asyncio.current_task()]
        await asyncio.gather(*pending, return_exceptions=True)
