"""The kernel of Chapter 2 with the changes of Chapter 4.

An envelope now holds a message id, a correlation id, a causation id and a deadline. The kernel
stamps the ids on messages sent while a handler runs, a handler can read the time left on the
message in hand, and a cell drops a message whose deadline has passed before the actor sees it.
"""
from __future__ import annotations

import asyncio
import contextvars
import itertools
from dataclasses import dataclass
from typing import Any, Awaitable, Callable


class ActorStopped(Exception):
    """The actor a message was sent to has stopped."""


def now() -> float:
    return asyncio.get_running_loop().time()


@dataclass
class Envelope:
    message: Any
    id: str
    correlation: str
    causation: str | None = None
    deadline: float | None = None
    reply: asyncio.Future | None = None


# The envelope whose handler is running, which tasks started from the handler see too.
handling: contextvars.ContextVar[Envelope | None] = contextvars.ContextVar(
    "handling", default=None)


def stamp(message: Any, message_id: str, correlation: str | None, timeout: float | None,
          reply: asyncio.Future | None = None) -> Envelope:
    """Builds the envelope of a message sent now, from the message being handled."""
    cause = handling.get()
    if cause is not None:
        correlation = cause.correlation
    deadline = None if timeout is None else now() + timeout
    return Envelope(message, message_id, correlation or "-",
                    cause.id if cause else None, deadline, reply)


class ActorRef:
    """The address of one actor. Messages sent through it reach the mailbox."""

    __slots__ = ("_cell",)

    def __init__(self, cell: Cell):
        self._cell = cell

    @property
    def path(self) -> str:
        return self._cell.path

    def tell(self, message: Any, *, correlation: str | None = None,
             timeout: float | None = None) -> str:
        """Sends without waiting and returns the id the message was given."""
        return self._cell.system._send(self._cell, message, correlation, timeout).id

    async def ask(self, message: Any, timeout: float | None = None, *,
                  correlation: str | None = None) -> Any:
        future = asyncio.get_running_loop().create_future()
        system = self._cell.system
        envelope = system._send(self._cell, message, correlation, timeout, future)
        if envelope.deadline is None:
            return await future
        try:
            return await asyncio.wait_for(future, max(envelope.deadline - now(), 0))
        except TimeoutError:
            if not future.cancelled():
                raise  # the receiver dropped the message as expired
            raise TimeoutError(
                f"no reply from {self.path} by {envelope.deadline:.0f}s") from None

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

    @property
    def envelope(self) -> Envelope | None:
        """The envelope of the message being handled, with the ids and the deadline."""
        return self._cell.current

    def remaining(self) -> float | None:
        """Seconds left before the deadline of the message in hand, or None."""
        deadline = self._cell.current.deadline if self._cell.current else None
        return None if deadline is None else max(deadline - now(), 0.0)

    def spawn(self, factory: Callable[[], Actor], name: str) -> ActorRef:
        return self._cell.system._spawn(self._cell, factory, name)

    def become(self, behavior: Callable[[Any], Any]) -> None:
        """Sets the handler for the next message."""
        self._cell.behavior = behavior

    def run(self, work: Awaitable[Any]) -> asyncio.Task:
        """Runs slow work outside the handler. Sends from it keep the ids of the message."""
        return self._cell.system._task(work, f"{self._cell.path}:work")

    def stop(self, ref: ActorRef | None = None) -> None:
        self._cell.system.stop(ref or self._cell.ref)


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
        self.status = "starting"

    def start(self) -> None:
        self.task = self.system._task(self._run(), self.path)

    async def _run(self) -> None:
        handling.set(None)  # the task copied the context of whoever spawned the actor
        try:
            self.actor = self.factory()
            self.actor.ctx = Context(self)
            self.behavior = self.actor.receive
            self.status = "running"
            await self.actor.started()
        except Exception as error:
            return self.system._failed(self, error)
        while self.status == "running":
            envelope = await self.mailbox.get()
            if envelope.deadline is not None and now() >= envelope.deadline:
                self.system._expired(self, envelope)
                continue
            self.current = envelope
            token = handling.set(envelope)
            try:
                result = await self.behavior(envelope.message)
            except Exception as error:
                if envelope.reply is not None and not envelope.reply.done():
                    envelope.reply.set_exception(error)
                return self.system._failed(self, error)
            finally:
                handling.reset(token)
                self.current = None
            if envelope.reply is not None and not envelope.reply.done():
                envelope.reply.set_result(result)


class ActorSystem:
    """Owns the actor tree, starts actors and delivers their messages."""

    def __init__(self):
        self.dead_letters: list[tuple[str, Any, str]] = []
        self.log: list[tuple[float, str, Envelope]] = []
        self._ids = itertools.count(1)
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
        task = asyncio.ensure_future(work)
        task.set_name(name)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    def _send(self, cell: Cell, message: Any, correlation: str | None,
              timeout: float | None, reply: asyncio.Future | None = None) -> Envelope:
        envelope = stamp(message, f"m{next(self._ids)}", correlation, timeout, reply)
        self.log.append((now(), cell.path, envelope))
        self._deliver(cell, envelope)
        return envelope

    def _deliver(self, cell: Cell, envelope: Envelope) -> None:
        if cell.status == "stopped":
            self.dead_letters.append((cell.path, envelope.message, "stopped"))
            if envelope.reply is not None and not envelope.reply.done():
                envelope.reply.set_exception(ActorStopped(f"{cell.path} has stopped"))
            return
        cell.mailbox.put_nowait(envelope)

    def _expired(self, cell: Cell, envelope: Envelope) -> None:
        self.dead_letters.append((cell.path, envelope.message, "expired"))
        if envelope.reply is not None and not envelope.reply.done():
            error = TimeoutError(f"{envelope.id} expired at {cell.path}")
            envelope.reply.set_exception(error)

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
        if cell.task is not asyncio.current_task():
            cell.task.cancel()
        reply = cell.current.reply if cell.current else None
        if reply is not None and not reply.done():
            reply.set_exception(ActorStopped(f"{cell.path} stopped"))
        while not cell.mailbox.empty():
            self._deliver(cell, cell.mailbox.get_nowait())
        if cell.parent is not None:
            cell.parent.children.pop(cell.name, None)

    async def shutdown(self) -> None:
        self.stop(self.root.ref)
        pending = [t for t in self._tasks if t is not asyncio.current_task()]
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
