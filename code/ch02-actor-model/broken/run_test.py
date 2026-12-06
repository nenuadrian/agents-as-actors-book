import asyncio, random
from typing import Any
from kernel import *

class Log(Actor):
    """Reads the state, waits as a model call would, then writes it back."""

    async def started(self) -> None:
        self.seen: list[tuple[str, int]] = []

    async def receive(self, message: Any) -> Any:
        if message == "read":
            return list(self.seen)
        seen = self.seen
        await asyncio.sleep(0)  # yields, as a call to a model would
        self.seen = seen + [message]


async def test_one_writer_and_order_per_sender() -> None:
    system = await ActorSystem().start()
    log = system.spawn(Log, "log")
    names = ("TICKET-42", "TICKET-43", "TICKET-44")

    async def sender(name: str) -> None:
        for i in range(50):
            log.tell((name, i))
            await asyncio.sleep(0)

    await asyncio.gather(*(sender(name) for name in names))
    seen = await log.ask("read", timeout=5.0)
    print(len(seen), {w for w, _ in seen})
    assert len(seen) == 150
    for name in names:
        assert [i for who, i in seen if who == name] == list(range(50))
    await system.shutdown()

asyncio.run(test_one_writer_and_order_per_sender()); print('test passed')
