"""The Chapter 2 kernel, grown with message identifiers and an event bus.

Envelopes now hold an id, a correlation id and a causation id, which the kernel
stamps from the message being handled when the send happens. Sends, dead letters
and failures go out on an event bus, as Chapter 2 promised, so a console, a
tracer and the tests can watch them without the actors knowing.
"""
from __future__ import annotations

import asyncio
import contextvars
import itertools
from dataclasses import dataclass, field
from typing import Any, Callable


class ActorStopped(Exception):
    """The actor a message was sent to has stopped."""


# The envelope whose handler is running, which the sends it makes point back to.
handling: contextvars.ContextVar[Envelope | None] = contextvars.ContextVar(
    "handling", default=None)
_ids = itertools.count(1)


@dataclass
class Envelope:
    message: Any
    sender: ActorRef | None = None
    reply: asyncio.Future | None = None
    id: str = ""
    correlation: str = ""  # the message that started the work
    causation: str | None = None  # the message whose handler sent the envelope
    to: str = ""


def stamp(envelope: Envelope) -> Envelope:
    """Gives an envelope an id and links it to the message being handled."""
    cause = handling.get()  # None for a send from outside the actors
    envelope.id = f"m{next(_ids)}"
    envelope.correlation = cause.correlation if cause else envelope.id
    envelope.causation = cause.id if cause else None
    return envelope


@dataclass(frozen=True)
class Event:
    kind: str
    path: str
    detail: str = ""
    data: dict = field(default_factory=dict)


class EventBus:
    """Hands runtime events to the callbacks that subscribe."""

    def __init__(self):
        self.subscribers: list[Callable[[Event], None]] = []

    def subscribe(self, callback: Callable[[Event], None]) -> None:
        self.subscribers.append(callback)

    def publish(self, event: Event) -> None:
        for callback in list(self.subscribers):
            callback(event)


class ActorRef:
    """The address of one actor. Messages sent through it reach the mailbox."""

    __slots__ = ("_cell",)

    def __init__(self, cell: Cell):
        self._cell = cell

    @property
    def path(self) -> str:
        return self._cell.path

    def tell(self, message: Any, sender: ActorRef | None = None) -> None:
        self._cell.system._send(self._cell, Envelope(message, sender))

    async def ask(self, message: Any, timeout: float | None = None) -> Any:
        future = asyncio.get_running_loop().create_future()
        self._cell.system._send(self._cell, Envelope(message, None, future))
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
            token = handling.set(envelope)  # sends from the handler point here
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
    """Owns the actor tree, starts actors, delivers messages and publishes events."""

    def __init__(self):
        self.events = EventBus()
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

    def _send(self, cell: Cell, envelope: Envelope) -> None:
        cause = handling.get()
        stamp(envelope)
        self.events.publish(Event(
            "sent", cell.path, type(envelope.message).__name__,
            {"id": envelope.id, "correlation": envelope.correlation,
             "causation": envelope.causation, "from": cause.to if cause else None,
             "message": envelope.message}))
        envelope.to = cell.path
        self._deliver(cell, envelope)

    def _deliver(self, cell: Cell, envelope: Envelope) -> None:
        if cell.status == "stopped":
            self.events.publish(Event(
                "dead_letter", cell.path, type(envelope.message).__name__,
                {"id": envelope.id, "correlation": envelope.correlation}))
            if envelope.reply is not None and not envelope.reply.done():
                error = ActorStopped(f"{cell.path} has stopped")
                envelope.reply.set_exception(error)
            return
        cell.mailbox.put_nowait(envelope)

    def _failed(self, cell: Cell, error: Exception) -> None:
        """Chapter 8 passes failures to a supervisor. Here the actor stops."""
        envelope = cell.current
        self.events.publish(Event(
            "failed", cell.path, f"{type(error).__name__}: {error}",
            {"error": error, "id": envelope.id if envelope else None,
             "correlation": envelope.correlation if envelope else None}))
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
        await asyncio.gather(*pending, return_exceptions=True)
