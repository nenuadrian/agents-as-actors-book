"""The Chapter 2 kernel with what Chapter 5 adds to it.

Asks pass a deadline in the envelope, and asks made while a handler runs inherit the deadline of the
message being handled. A context can defer the reply to an ask, run slow work outside the handler with
pipe, which delivers the outcome to the mailbox as a PipeResult, and publish events to a log.
"""
from __future__ import annotations

import asyncio
import contextvars
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

# The deadline of the message being handled, which asks made by the handler inherit.
current_deadline: contextvars.ContextVar[float | None] = contextvars.ContextVar(
    "deadline", default=None)


def now() -> float:
    """The clock of the event loop, which the virtual-time loop replaces."""
    return asyncio.get_running_loop().time()


def remaining(deadline: float | None, default: float | None = None) -> float | None:
    return default if deadline is None else max(deadline - now(), 0.0)


def tell_on_cancel(reply: asyncio.Future | None, ref: ActorRef, message: Any) -> None:
    """Sends message to ref when the asker cancels the reply future."""
    def gone(done: asyncio.Future) -> None:
        if done.cancelled():
            ref.tell(message)
    if reply is not None:
        reply.add_done_callback(gone)


class ActorStopped(Exception):
    """The actor a message was sent to has stopped."""


class DeadlineExceeded(TimeoutError):
    """No reply came before the deadline of the ask."""


@dataclass
class Envelope:
    message: Any
    sender: ActorRef | None = None
    reply: asyncio.Future | None = None
    deadline: float | None = None


@dataclass(frozen=True)
class PipeResult:
    """The outcome of work started with ctx.pipe, delivered through the mailbox."""

    tag: Any
    value: Any = None
    error: BaseException | None = None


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
        deadline = None if timeout is None else now() + timeout
        inherited = current_deadline.get()
        if inherited is not None:
            deadline = inherited if deadline is None else min(deadline, inherited)
        future = asyncio.get_running_loop().create_future()
        envelope = Envelope(message, None, future, deadline)
        self._cell.system._deliver(self._cell, envelope)
        if deadline is None:
            return await future
        try:
            async with asyncio.timeout_at(deadline):
                return await future
        except TimeoutError:
            text = f"no reply from {self.path} by the deadline"
            raise DeadlineExceeded(text) from None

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

    def publish(self, text: str) -> None:
        self._cell.system.log.append((now(), self._cell.path, text))

    @property
    def deadline(self) -> float | None:
        """The deadline of the message being handled, if it has one."""
        current = self._cell.current
        return current.deadline if current else None

    def defer(self) -> asyncio.Future | None:
        """Takes over the reply to the current ask, to be set later."""
        self._cell.deferred = True
        reply = self._cell.current.reply
        if reply is not None:
            self._cell.waiting.add(reply)
            reply.add_done_callback(self._cell.waiting.discard)
        return reply

    def pipe(self, work: Awaitable[Any], tag: Any) -> asyncio.Task:
        """Runs work outside the handler and mails the outcome back."""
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
        self.status = "starting"
        self.pipes: set[asyncio.Task] = set()
        self.waiting: set[asyncio.Future] = set()
        self.deferred = False

    def start(self) -> None:
        self.task = self.system._task(self._run(), self.path)

    async def _run(self) -> None:
        current_deadline.set(None)  # the actor outlives the message that spawned it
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
            token = current_deadline.set(envelope.deadline)
            try:
                result = await self.behavior(envelope.message)
            except Exception as error:
                if envelope.reply is not None and not envelope.reply.done():
                    envelope.reply.set_exception(error)
                return self.system._failed(self, error)
            finally:
                current_deadline.reset(token)
                self.current = None
            reply = envelope.reply
            if reply is not None and not reply.done() and not self.deferred:
                reply.set_result(result)


class ActorSystem:
    """Owns the actor tree, starts actors and delivers their messages."""

    def __init__(self):
        self.dead_letters: list[tuple[str, Any]] = []
        self.log: list[tuple[float, str, str]] = []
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

    def _deliver(self, cell: Cell, envelope: Envelope) -> None:
        if cell.status == "stopped":
            self.dead_letters.append((cell.path, envelope.message))
            if envelope.reply is not None and not envelope.reply.done():
                error = ActorStopped(f"{cell.path} has stopped")
                envelope.reply.set_exception(error)
            return
        cell.mailbox.put_nowait(envelope)

    def _failed(self, cell: Cell, error: Exception) -> None:
        """Chapter 8 passes this to a supervisor. For now the actor stops."""
        self.log.append((now(), cell.path, f"failed with {type(error).__name__}: {error}"))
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
        error = ActorStopped(f"{cell.path} stopped")
        replies = list(cell.waiting) + ([cell.current.reply] if cell.current else [])
        for reply in replies:
            if reply is not None and not reply.done():
                reply.set_exception(error)
        while not cell.mailbox.empty():
            self._deliver(cell, cell.mailbox.get_nowait())
        if cell.parent is not None:
            cell.parent.children.pop(cell.name, None)

    async def shutdown(self) -> None:
        self.stop(self.root.ref)
        pending = [t for t in self._tasks if t is not asyncio.current_task()]
        await asyncio.gather(*pending, return_exceptions=True)
