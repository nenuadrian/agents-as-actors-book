"""The region, which hosts the sessions a node holds leases on, and the ticket session."""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from typing import Any, Callable

from kernel import Actor, ActorRef
from leases import Lease
from membership import MembersChanged
from sharding import owner
from vtime import now

# The steps of the ticket, with the service a step writes to, or how long a local tool runs
PLAN = [("read_file", None, (0.1, 0.5)), ("write_file", None, (0.1, 0.5)),
        ("run_tests", None, (5.0, 30.0)), ("deploy_to_staging", "staging", None),
        ("comment_on_ticket", "tracker", None)]
PLAN_WITH_APPROVAL = PLAN[:3] + [("ask_approval", "approvals", None)] + PLAN[3:]


@dataclass(frozen=True)
class Deliver:
    """A message for a session, which a node routes to the node hosting the session."""
    session: str
    message: Any


@dataclass(frozen=True)
class Steer:
    text: str


@dataclass(frozen=True)
class Approved:
    pass


@dataclass(frozen=True)
class Activate:
    session: str


@dataclass(frozen=True)
class Lost:
    session: str
    reason: str


@dataclass(frozen=True)
class Idle:
    session: str


@dataclass(frozen=True)
class Migrate:
    session: str
    target: str


@dataclass(frozen=True)
class Drain:
    passivate: bool = False


@dataclass(frozen=True)
class Drained:
    session: str


@dataclass(frozen=True)
class Busy:
    session: str


@dataclass(frozen=True)
class Handoff:
    session: str
    messages: list


@dataclass(frozen=True)
class Tick:
    pass


@dataclass(frozen=True)
class Renewed:
    session: str
    lease: Lease
    sent: float


@dataclass(frozen=True)
class Step:
    pass


class Session(Actor):
    """The ticket session. It replays the journal on start and writes with a token."""

    def __init__(self, task: str, region: Region, lease: Lease):
        self.task, self.region, self.node, self.lease = task, region, region.node, lease
        self.plan = region.plan

    async def started(self) -> None:
        events = await self.node.call("journal", ("read", self.task, 0, ""))
        events = [what for _, _, what in events]
        self.region.stats["replayed"] += len(events)
        if "finished" in events:
            return self.ctx.parent.tell(Lost(self.task, "finished"))
        self.step = sum(what.startswith("done ") for what in events)
        self.waiting = "decided ask_approval" in events and "done ask_approval" not in events
        self.draining = False
        if self.waiting:
            self.ctx.parent.tell(Idle(self.task))
        else:
            self.ctx.self_ref.tell(Step())

    async def receive(self, message: object) -> None:
        if isinstance(message, Drain):  # handled between turns, as a turn is one message
            if message.passivate and not self.waiting:  # work is under way, so stay
                return self.ctx.parent.tell(Busy(self.task))
            self.draining = True
            self.ctx.parent.tell(Drained(self.task))
        elif isinstance(message, Steer):
            await self.write("journal", f"steer {message.text}")
        elif isinstance(message, Approved) and self.waiting:
            self.waiting = False
            if await self.write("journal", "done ask_approval"):
                self.step += 1
                self.ctx.self_ref.tell(Step())
        elif isinstance(message, Step) and not self.draining and not self.waiting:
            await self.take_step()

    async def take_step(self) -> None:
        if self.step == len(self.plan):
            if await self.write("journal", "finished"):
                self.ctx.parent.tell(Lost(self.task, "finished"))
            return
        tool, service, work = self.plan[self.step]
        thinking = self.node.rng.uniform(2.0, 20.0)  # the model call
        if self.region.blocking:  # a synchronous SDK call holds the event loop
            self.node.pause(thinking)
        await self.node.sleep(thinking)
        if not await self.write("journal", f"decided {tool}"):
            return
        if tool == "ask_approval":  # a person answers later, by a message
            await self.node.call("approvals", ("ask", self.task, self.lease.token, tool))
            self.waiting = True
            return self.ctx.parent.tell(Idle(self.task))
        if service is None:
            await self.node.sleep(self.node.rng.uniform(*work))  # a tool beside the checkout
        elif not await self.write(service, tool):
            return
        if await self.write("journal", f"done {tool}"):
            self.step += 1
            self.ctx.self_ref.tell(Step())

    async def write(self, service: str, what: str) -> bool:
        if self.region.check and not self.region.holds(self.task):
            self.ctx.parent.tell(Lost(self.task, "the lease ran out"))
            return False
        request = ("write", self.task, self.lease.token, what)
        try:
            reply = await self.node.call(service, request, timeout=120.0)
        except TimeoutError:
            reply = "no reply"
        if reply != "ok":
            reason = f"{service} answered {reply} to token {self.lease.token}"
            self.ctx.parent.tell(Lost(self.task, reason))
        return reply == "ok"


class Region(Actor):
    """Hosts the sessions of a node. A session runs here while the node holds the lease."""

    def __init__(self, node, catalog: list[str], check: bool = True, plan: list = PLAN,
                 place: Callable[[str, set[str]], str] = owner,
                 passivate_after: float | None = None, renew_every: float = 3.0,
                 blocking: bool = False):
        self.node, self.catalog, self.check, self.plan = node, catalog, check, plan
        self.place, self.passivate_after, self.renew_every = place, passivate_after, renew_every
        self.blocking = blocking

    async def started(self) -> None:
        self.view = {self.node.name, *self.node.peers}
        self.local: dict[str, ActorRef] = {}
        self.leases: dict[str, tuple[Lease, float]] = {}  # lease, and expiry by our clock
        self.finished: set[str] = set()
        self.pending: dict[str, list[Deliver]] = {}  # mail for sessions being activated
        self.moving: dict[str, tuple[str | None, list[Deliver]]] = {}  # target, held mail
        self.moved: dict[str, str] = {}
        self.idle: dict[str, float] = {}
        self.stats: Counter = Counter()
        self.node.background(self.tick())

    def holds(self, task: str) -> bool:
        return task in self.leases and self.leases[task][1] > now()

    async def receive(self, message: object) -> None:
        if isinstance(message, MembersChanged):
            self.view = set(message.view)
            for task in self.catalog:
                if self.place(task, self.view) == self.node.name and task not in self.local:
                    self.ctx.self_ref.tell(Activate(task))
        elif isinstance(message, Activate):
            await self.activate(message.session)
        elif isinstance(message, Deliver):
            await self.route(message)
        elif isinstance(message, Idle) and message.session in self.local:
            self.idle[message.session] = now()
        elif isinstance(message, Lost) and message.session in self.local:
            await self.drop(message.session, message.reason)
        elif isinstance(message, Migrate) and message.session in self.local:
            self.moving[message.session] = (message.target, [])
            self.local[message.session].tell(Drain())
            self.node.note(f"draining {message.session} for {message.target}")
        elif isinstance(message, Drained):
            await self.drained(message.session)
        elif isinstance(message, Busy):
            for held in self.moving.pop(message.session)[1]:
                self.local[message.session].tell(held.message)
        elif isinstance(message, Handoff):
            self.pending[message.session] = message.messages
            await self.activate(message.session)
        elif isinstance(message, Tick):
            await self.passivate_idle()
            self.node.background(self.renew(list(self.leases)))
        elif isinstance(message, Renewed) and message.session in self.leases:
            self.leases[message.session] = (message.lease, message.sent + message.lease.ttl)

    async def route(self, message: Deliver) -> None:
        task = message.session
        if task in self.finished:
            return self.node.note(f"dead letter for {task}")
        if task in self.moving:
            return self.moving[task][1].append(message)
        if task in self.local:
            self.idle.pop(task, None)
            return self.local[task].tell(message.message)
        lease = await self.node.call("leases", ("holder", task))
        if lease is not None:
            target = lease.holder
        else:
            target = self.moved.get(task) or self.place(task, self.view)
        if target != self.node.name:
            return self.node.net.send(self.node.name, target, message)
        self.pending.setdefault(task, []).append(message)
        await self.activate(task)

    async def activate(self, task: str) -> None:
        if task in self.local or task in self.finished:
            return
        sent = now()
        try:
            lease = await self.node.call("leases", ("acquire", task))
        except TimeoutError:
            lease = None
        if lease is None:  # another node holds it
            if self.place(task, self.view) == self.node.name:  # ours by the view, so wait
                return self.node.background(self.retry(task))
            for message in self.pending.pop(task, []):  # not ours, so pass the mail on
                await self.route(message)
            return
        self.leases[task] = (lease, sent + lease.ttl)
        self.local[task] = self.ctx.spawn(lambda: Session(task, self, lease), task)
        self.stats["activations"] += 1
        self.node.note(f"activated {task} with token {lease.token}")
        for message in self.pending.pop(task, []):
            await self.route(message)

    async def retry(self, task: str) -> None:
        await self.node.sleep(1.0)
        self.ctx.self_ref.tell(Activate(task))

    async def drop(self, task: str, reason: str, release: bool = False) -> None:
        self.ctx.stop(self.local.pop(task))
        self.leases.pop(task, None)
        self.idle.pop(task, None)
        self.node.note(f"stopped {task}, {reason}")
        if reason == "finished":
            self.finished.add(task)
        if release or reason == "finished":
            await self.node.call("leases", ("release", task))

    async def passivate_idle(self) -> None:
        for task, since in list(self.idle.items()):
            if self.passivate_after is not None and now() - since >= self.passivate_after:
                del self.idle[task]
                self.moving[task] = (None, [])  # mail waits here until the session stops
                self.local[task].tell(Drain(passivate=True))

    async def drained(self, task: str) -> None:
        target, held = self.moving.pop(task)
        reason = f"handed to {target}" if target else "passivated"
        await self.drop(task, reason, release=True)
        if target is None:
            self.stats["passivations"] += 1
            for message in held:  # mail that came in while it drained wakes it again
                await self.route(message)
        else:
            self.moved[task] = target
            self.node.net.send(self.node.name, target, Handoff(task, held))

    async def tick(self) -> None:
        while True:
            await self.node.sleep(self.renew_every)
            self.ctx.self_ref.tell(Tick())

    async def renew(self, tasks: list[str]) -> None:
        """Runs beside the mailbox, as Context.pipe does, and reports back by message."""
        for task in tasks:
            sent = now()
            try:
                lease = await self.node.call("leases", ("renew", task))
            except TimeoutError:
                continue
            if lease is not None:
                self.ctx.self_ref.tell(Renewed(task, lease, sent))
