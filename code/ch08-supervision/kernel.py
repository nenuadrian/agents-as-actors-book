"""The kernel of Chapter 2, grown with the supervision of Chapter 8."""
from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable


class ActorStopped(Exception):
    """The actor a message was sent to has stopped."""


class ActorCrashed(Exception):
    """The actor restarted before it replied."""


class SubtaskSkipped(Exception):
    """The supervisor dropped the subtask, and the asker goes on."""


class Escalated(Exception):
    """A child needed more restarts than the supervisor allows."""


class Directive(Enum):
    RESTART = "restart"    # a fresh actor from the factory, in the cell
    STOP = "stop"
    ESCALATE = "escalate"  # the supervisor fails, and the level above acts
    SKIP = "skip"          # stop the child, and the asker hears why
    REPLACE = "replace"    # restart from the next factory on the list


def always_restart(error: Exception) -> Directive:
    return Directive.RESTART


@dataclass(frozen=True)
class Strategy:
    """Which children restart together, how often, after what wait."""

    kind: str = "one_for_one"  # or one_for_all, or rest_for_one
    max_restarts: int = 3      # the intensity, 3 in Elixir and 1 in Erlang
    within: float = 5.0        # the period in seconds, as in both
    backoff: float = 0.0       # the first wait, doubled while it lasts
    max_backoff: float = 1.0
    decider: Callable[[Exception], Directive] = always_restart

    def targets(self, failed: Cell, children: list[Cell]) -> list[Cell]:
        if self.kind == "one_for_all":
            return list(children)
        if self.kind == "rest_for_one":
            return children[children.index(failed):]
        return [failed]

    def delay(self, recent: int) -> float:
        """The wait before a restart, with recent restarts in the period."""
        if self.backoff == 0:
            return 0.0
        return min(self.backoff * 2 ** (recent - 1), self.max_backoff)


@dataclass(frozen=True)
class PipeResult:
    """The outcome of work started with Context.pipe, as a message."""

    tag: Any
    value: Any = None
    error: Exception | None = None


@dataclass
class Envelope:
    message: Any
    sender: ActorRef | None = None
    reply: asyncio.Future | None = None


class ActorRef:
    """The address of one actor, valid across restarts."""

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
        envelope = Envelope(message, None, future)
        self._cell.system._deliver(self._cell, envelope)
        return await asyncio.wait_for(future, timeout)

    def __repr__(self) -> str:
        return f"<ActorRef {self.path}>"


class Actor:
    """Base class for actors, which override receive and started."""

    supervision = Strategy()  # how the actor treats children that fail
    ctx: Context

    async def started(self) -> None:
        """Runs when an incarnation starts, after a restart as well."""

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
    def incarnation(self) -> int:
        return self._cell.incarnation

    @property
    def children(self) -> list[ActorRef]:
        return [child.ref for child in self._cell.children.values()]

    def sibling(self, name: str) -> ActorRef:
        return self._cell.parent.children[name].ref

    def spawn(self, factory: Callable[[], Actor], name: str,
              alternates: tuple = ()) -> ActorRef:
        system = self._cell.system
        return system._spawn(self._cell, factory, name, alternates).ref

    async def start_child(self, factory: Callable[[], Actor], name: str,
                          alternates: tuple = ()) -> ActorRef:
        """Starts a child and waits for started to return, as start_link
        does in OTP."""
        system = self._cell.system
        cell = system._spawn(self._cell, factory, name, alternates)
        if not await cell.ready:
            raise ActorCrashed(f"{cell.path} failed to start")
        return cell.ref

    def become(self, behavior: Callable[[Any], Any]) -> None:
        """Sets the handler for the next message."""
        self._cell.behavior = behavior

    def pipe(self, work, tag: Any) -> None:
        """Runs work outside the handler and delivers a PipeResult."""
        async def run() -> None:
            try:
                result = PipeResult(tag, await work)
            except Exception as error:
                result = PipeResult(tag, error=error)
            self._cell.ref.tell(result)

        self._cell.system._task(run(), f"{self._cell.path}:pipe")

    def crash(self, ref: ActorRef, error: Exception) -> None:
        self._cell.system.crash(ref, error)

    def stop(self, ref: ActorRef | None = None) -> None:
        self._cell.system.stop(ref or self._cell.ref)


class Cell:
    """The kernel's record of one actor. It keeps the mailbox while
    incarnations of the actor come and go."""

    def __init__(self, system: ActorSystem, factory: Callable[[], Actor],
                 name: str, parent: Cell | None, alternates: tuple = ()):
        self.system, self.factory = system, factory
        self.alternates = list(alternates)
        self.name, self.parent = name, parent
        self.path = ("/" if parent is None
                     else f"{parent.path.rstrip('/')}/{name}")
        self.mailbox: asyncio.Queue[Envelope] = asyncio.Queue()
        self.children: dict[str, Cell] = {}
        self.ref = ActorRef(self)
        self.current: Envelope | None = None
        self.status = "starting"
        self.incarnation = 0
        self.restart_times: deque[float] = deque()  # as a supervisor

    def start(self) -> asyncio.Future:
        self.ready = asyncio.get_running_loop().create_future()
        self.task = self.system._task(self._run(), self.path)
        return self.ready

    async def _run(self) -> None:
        try:
            self.incarnation += 1
            self.actor = self.factory()
            self.actor.ctx = Context(self)
            self.behavior = self.actor.receive
            self.status = "running"
            await self.actor.started()
        except Exception as error:
            self.ready.set_result(False)
            return self.system._failed(self, error)
        self.ready.set_result(True)
        while self.status == "running":
            envelope = self.current = await self.mailbox.get()
            try:
                result = await self.behavior(envelope.message)
            except Exception as error:
                return self.system._failed(self, error)
            self.current = None
            if envelope.reply is not None and not envelope.reply.done():
                envelope.reply.set_result(result)


@dataclass(frozen=True)
class ChildSpec:
    name: str
    factory: Callable[[], Actor]
    alternates: tuple = ()  # factories to replace the child with


class Supervisor(Actor):
    """Starts a list of children in order and applies a strategy."""

    def __init__(self, children: list[ChildSpec],
                 strategy: Strategy | None = None):
        self.specs = list(children)
        self.supervision = strategy or Strategy()

    async def started(self) -> None:
        for spec in self.specs:  # one child is up before the next starts
            await self.ctx.start_child(spec.factory, spec.name,
                                       spec.alternates)


@dataclass(frozen=True)
class StartChild:
    factory: Callable[[], Actor]
    name: str
    budget: int = 0  # tokens the child may spend, reserved at the start
    alternates: tuple = ()


@dataclass(frozen=True)
class Refused:
    reason: str


class DynamicSupervisor(Supervisor):
    """Starts children on request, within quotas and a token budget."""

    def __init__(self, max_children: int = 2, max_spawns: int = 4,
                 budget: int = 60_000, strategy: Strategy | None = None):
        super().__init__([], strategy or Strategy(within=10.0))
        self.max_children, self.max_spawns = max_children, max_spawns
        self.budget, self.spawned = budget, 0

    async def receive(self, message: Any) -> Any:
        if not isinstance(message, StartChild):
            return None
        if len(self.ctx.children) >= self.max_children:
            return Refused(f"{self.max_children} sub-agents are running")
        if self.spawned >= self.max_spawns:
            return Refused(f"the task has started {self.spawned} sub-agents")
        if message.budget > self.budget:
            return Refused(f"{message.budget:,} tokens asked for, "
                           f"{self.budget:,} left")
        self.spawned += 1
        self.budget -= message.budget
        return await self.ctx.start_child(message.factory, message.name,
                                          message.alternates)


class ActorSystem:
    """Owns the actor tree, delivers messages and applies supervision."""

    def __init__(self, strategy: Strategy | None = None,
                 quiet: bool = False):
        self.dead_letters: list[tuple[str, Any]] = []
        self.strategy, self.quiet = strategy or Strategy(), quiet
        self._tasks: set[asyncio.Task] = set()

    async def start(self) -> ActorSystem:
        self.root = Cell(self, Actor, "", None)
        await self.root.start()
        self.root.actor.supervision = self.strategy  # for top-level actors
        return self

    def spawn(self, factory: Callable[[], Actor], name: str,
              alternates: tuple = ()) -> ActorRef:
        """Starts a top-level actor under the root."""
        return self._spawn(self.root, factory, name, alternates).ref

    async def start_child(self, factory: Callable[[], Actor], name: str,
                          alternates: tuple = ()) -> ActorRef:
        """Starts a top-level actor and waits until it has started."""
        context = self.root.actor.ctx
        return await context.start_child(factory, name, alternates)

    def find(self, path: str) -> ActorRef | None:
        """The actor at a path, a new cell if the parent has restarted."""
        cell = self.root
        for name in filter(None, path.split("/")):
            cell = cell.children.get(name)
            if cell is None:
                return None
        return cell.ref

    def note(self, path: str, text: str) -> None:
        if not self.quiet:
            line = f"{path:<20} {text}"
            print(line if len(line) <= 76 else f"{path}\n{'':<20} {text}")

    def _spawn(self, parent: Cell, factory: Callable[[], Actor], name: str,
               alternates: tuple = ()) -> Cell:
        if name in parent.children:
            raise ValueError(f"{name} already runs under {parent.path}")
        cell = Cell(self, factory, name, parent, alternates)
        parent.children[name] = cell
        cell.start()
        return cell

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
        cell.mailbox.put_nowait(envelope)  # kept while the cell restarts

    def _failed(self, cell: Cell, error: Exception) -> None:
        """Hands the failure of a child to the strategy of the parent."""
        supervisor = cell.parent
        strategy = supervisor.actor.supervision
        directive = strategy.decider(error)
        if directive is Directive.REPLACE and not cell.alternates:
            directive = Directive.ESCALATE  # no alternative is left
        if directive in (Directive.RESTART, Directive.REPLACE):
            if not self._within_intensity(supervisor, strategy):
                directive = Directive.ESCALATE
        skipped = directive is Directive.SKIP
        self._settle(cell, SubtaskSkipped(str(error)) if skipped else error)
        self.note(cell.path, f"{type(error).__name__}: {error}")
        if directive in (Directive.RESTART, Directive.REPLACE):
            if directive is Directive.REPLACE:
                cell.factory = cell.alternates.pop(0)
            siblings = list(supervisor.children.values())
            targets = strategy.targets(cell, siblings)
            delay = strategy.delay(len(supervisor.restart_times))
            self._restart(directive, targets, delay)
        elif directive is Directive.ESCALATE and supervisor.parent:
            self.note(supervisor.path, "escalate")
            limit = (f"{strategy.max_restarts} restarts "
                     f"in {strategy.within:g}s")
            reason = f"{cell.name} needed more than {limit}"
            self.crash(supervisor.ref, Escalated(reason))
        else:
            self.note(supervisor.path, f"{directive.value} {cell.name}")
            self.stop(cell.ref)

    def _within_intensity(self, supervisor: Cell,
                          strategy: Strategy) -> bool:
        now = asyncio.get_running_loop().time()
        times = supervisor.restart_times
        while times and now - times[0] >= strategy.within:
            times.popleft()  # older than the period, so it no longer counts
        if len(times) >= strategy.max_restarts:
            return False
        times.append(now)
        return True

    def _settle(self, cell: Cell, error: Exception) -> None:
        """Fails the ask that the cell was handling, if there was one."""
        reply = cell.current.reply if cell.current else None
        if reply is not None and not reply.done():
            reply.set_exception(error)
        cell.current = None

    def _restart(self, directive: Directive, targets: list[Cell],
                 delay: float) -> None:
        names = ", ".join(cell.name for cell in targets)
        wait = f" after {delay:.2f}s" if delay else ""
        self.note(targets[0].parent.path, f"{directive.value} {names}{wait}")
        for cell in reversed(targets):  # stopped in reverse start order
            cell.status = "restarting"
            if cell.task is not asyncio.current_task():
                cell.task.cancel()
            gone = ActorCrashed(f"{cell.path} restarted before it replied")
            self._settle(cell, gone)
            for child in list(cell.children.values()):
                self.stop(child.ref)
        self._task(self._start_in_order(targets, delay), "restart")

    async def _start_in_order(self, targets: list[Cell],
                              delay: float) -> None:
        await asyncio.sleep(delay)
        for cell in targets:  # a cell starts once the one before is up
            if cell.status != "restarting" or not await cell.start():
                return  # a failed start went back to the supervisor

    def crash(self, ref: ActorRef, error: Exception) -> None:
        """Fails a running actor from outside, as a detector does."""
        cell = ref._cell
        if cell.status != "running":
            return
        if cell.task is not asyncio.current_task():
            cell.task.cancel()
        self._failed(cell, error)

    def stop(self, ref: ActorRef) -> None:
        cell = ref._cell
        if cell.status == "stopped":
            return
        for child in list(cell.children.values()):
            self.stop(child.ref)
        cell.status = "stopped"
        if cell.task is not asyncio.current_task():
            cell.task.cancel()
        if not cell.ready.done():
            cell.ready.set_result(False)
        self._settle(cell, ActorStopped(f"{cell.path} stopped"))
        while not cell.mailbox.empty():
            self._deliver(cell, cell.mailbox.get_nowait())
        parent = cell.parent
        if parent is not None and parent.children.get(cell.name) is cell:
            del parent.children[cell.name]

    def tree(self, cell: Cell | None = None, depth: int = 0) -> list[str]:
        """The actor tree as indented lines, with incarnations."""
        cell = cell or self.root
        lines = [f"{'  ' * depth}{cell.name or '/'} "
                 f"(incarnation {cell.incarnation})"]
        for child in cell.children.values():
            lines += self.tree(child, depth + 1)
        return lines

    async def shutdown(self) -> None:
        self.stop(self.root.ref)
        pending = [t for t in self._tasks if t is not asyncio.current_task()]
        await asyncio.gather(*pending, return_exceptions=True)
