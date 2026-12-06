"""Checks the kernel changes of Chapter 4. Run with python test_protocol.py or with pytest."""
from __future__ import annotations

import asyncio

import vclock
from kernel import Actor, ActorSystem, now
from messages import RunTask, Steer
from session import Session
from ticket import World, start_ticket_runtime


class Echo(Actor):
    async def receive(self, message):
        await asyncio.sleep(1)
        return self.ctx.envelope


class Relay(Actor):
    def __init__(self, target):
        self.target = target

    async def receive(self, message):
        return self.ctx.envelope, await self.target.ask(message, timeout=self.ctx.remaining())


async def ids_and_deadlines() -> None:
    system = await ActorSystem().start()
    echo = system.spawn(Echo, "echo")
    relay = system.spawn(lambda: Relay(echo), "relay")
    outer, inner = await relay.ask("hello", timeout=10, correlation="TICKET-42")
    assert inner.correlation == outer.correlation == "TICKET-42"
    assert inner.causation == outer.id and outer.causation is None
    assert inner.deadline == outer.deadline == 10.0  # the relay passed on the time left
    await system.shutdown()


async def expired_message_is_a_dead_letter() -> None:
    system = await ActorSystem().start()
    echo = system.spawn(Echo, "echo")
    echo.tell("first")  # holds the mailbox for one second
    try:
        await echo.ask("second", timeout=0.5)
        raise AssertionError("the ask should have timed out")
    except TimeoutError:
        pass
    await asyncio.sleep(2)
    assert system.dead_letters == [("/echo", "second", "expired")], system.dead_letters
    await system.shutdown()


async def causation_is_a_forest() -> None:
    system = await ActorSystem().start()
    make = lambda model, tools: Session(model, tools, "interrupt")
    session = (await start_ticket_runtime(system, World(3), {"TICKET-42": make}))["TICKET-42"]
    session.tell(RunTask("Fix the missing null check in auth.py"), correlation="TICKET-42")
    await asyncio.sleep(30)
    session.tell(Steer("keep the change small"), correlation="TICKET-42")
    await asyncio.sleep(600)
    sent = {env.id: (at, env) for at, _, env in system.log}
    for at, env in sent.values():
        if env.causation is not None:
            parent_at, parent = sent[env.causation]
            assert parent_at <= at and parent.correlation == env.correlation
    assert len(sent) == len(system.log)  # ids are unique
    await system.shutdown()


def test_ids_and_deadlines() -> None:
    vclock.run(ids_and_deadlines)


def test_expired_message_is_a_dead_letter() -> None:
    vclock.run(expired_message_is_a_dead_letter)


def test_causation_is_a_forest() -> None:
    vclock.run(causation_is_a_forest)


if __name__ == "__main__":
    for test in (test_ids_and_deadlines, test_expired_message_is_a_dead_letter, test_causation_is_a_forest):
        test()
        print(f"{test.__name__} passed")
