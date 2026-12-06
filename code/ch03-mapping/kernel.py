"""The Chapter 2 kernel with three additions for Chapter 3, ActorRef.alive, Context.pending and
Context.schedule."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Callable


class ActorStopped(Exception):
    """The actor a message was sent to has stopped."""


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

    @property
    def alive(self) -> bool:
        """False once the actor has stopped, when sends become dead letters."""
        return self._cell.status != "stopped"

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

    @property
    def pending(self) -> int:
        """Messages waiting in the mailbox behind the one being handled."""
        return self._cell.mailbox.qsize()

    def schedule(self, delay: float, message: Any) -> asyncio.TimerHandle:
        """Sends the message to the calling actor after a delay."""
        loop = asyncio.get_running_loop()
        return loop.call_later(delay, self._cell.ref.tell, message)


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
            try:
                result = await self.behavior(envelope.message)
            except Exception as error:
                if envelope.reply is not None and not envelope.reply.done():
                    envelope.reply.set_exception(error)
                return self.system._failed(self, error)
            finally:
                self.current = None
            if envelope.reply is not None and not envelope.reply.done():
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
