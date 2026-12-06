"""Tests of the Chapter 12 kernel. The Chapter 2 test still passes, and the new parts have tests too."""
from __future__ import annotations

import asyncio
from typing import Any

from kernel import Actor, ActorSystem, MailboxFull


class Log(Actor):
    """Reads the state, waits as a model call would, then writes it back."""

    async def started(self) -> None:
        self.seen: list[Any] = []

    async def receive(self, message: Any) -> Any:
        if message == "read":
            return list(self.seen)
        seen = self.seen
        await asyncio.sleep(0)  # yields, as a call to a model would
        self.seen = seen + [message]


async def test_one_writer_and_order_per_sender() -> None:
    system = await ActorSystem(workers=4).start()
    log = system.spawn(Log, "log")
    names = ("TICKET-42", "TICKET-43", "TICKET-44")

    async def sender(name: str) -> None:
        for i in range(50):
            log.tell((name, i))
            await asyncio.sleep(0)

    await asyncio.gather(*(sender(name) for name in names))
    seen = await log.ask("read", timeout=5.0)
    assert len(seen) == 150
    for name in names:
        assert [i for who, i in seen if who == name] == list(range(50))
    await system.shutdown()


class Slow(Actor):
    async def receive(self, message: Any) -> Any:
        await asyncio.sleep(0.01)
        return message


async def test_bounded_mailbox_rejects() -> None:
    system = await ActorSystem().start()
    slow = system.spawn(Slow, "slow", capacity=3)
    await asyncio.sleep(0)
    accepted = refused = 0
    for i in range(10):
        try:
            slow.tell(i)
            accepted += 1
        except MailboxFull:
            refused += 1
    assert (accepted, refused) == (3, 7), (accepted, refused)
    try:
        await slow.ask("one more", timeout=1.0)
        raise AssertionError("the ask should have failed")
    except MailboxFull:
        pass
    await asyncio.sleep(0.1)
    assert await slow.ask("now", timeout=1.0) == "now"
    await system.shutdown()


async def test_urgent_overtakes() -> None:
    """An urgent message to an actor waiting in the run queue promotes the actor."""
    system = await ActorSystem(workers=1, throughput=1).start()
    order: list[str] = []

    class Busy(Actor):
        async def receive(self, message: Any) -> None:
            order.append(message)

    actors = [system.spawn(Busy, f"busy-{i}") for i in range(20)]
    session = system.spawn(Busy, "TICKET-42")
    await asyncio.sleep(0.01)
    for ref in actors + [session]:
        for n in range(5):
            ref.tell(f"{ref.path}:{n}")
    session.tell("steer", urgent=True)
    await asyncio.sleep(0.05)
    assert order.index("steer") <= 1, order.index("steer")
    assert len(order) == 21 * 5 + 1
    await system.shutdown()


async def main() -> None:
    await test_one_writer_and_order_per_sender()
    await test_bounded_mailbox_rejects()
    await test_urgent_overtakes()
    print("3 tests passed")


if __name__ == "__main__":
    asyncio.run(main())
