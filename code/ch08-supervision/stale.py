"""Replies tagged with incarnation and step, and a model that crashes."""
import asyncio
from dataclasses import dataclass

from kernel import Actor, ActorSystem, ChildSpec, PipeResult, Supervisor


class Stalled(Exception):
    pass


class HealthCheckFailed(Exception):
    pass


@dataclass(frozen=True)
class Prompt:
    text: str


class Model(Actor):
    """A stand-in for /models/main, which takes 0.1 seconds per call."""

    async def receive(self, message: Prompt) -> str:
        await asyncio.sleep(0.1)
        return f"reply to {message.text}"


class Session(Actor):
    """The session of TICKET-42, which asks the model step by step."""

    def __init__(self, model, journal: list[str]):
        self.model, self.journal = model, journal  # a list, for now

    async def started(self) -> None:
        self.step = len(self.journal) + 1  # after the last recorded step
        self.ask_model()

    def ask_model(self) -> None:
        tag = (self.ctx.incarnation, self.step)
        call = self.model.ask(Prompt(f"step {self.step}"), timeout=1.0)
        self.ctx.pipe(call, tag)

    async def receive(self, message):
        if isinstance(message, PipeResult):
            if message.tag != (self.ctx.incarnation, self.step):
                print(f"{'':<20} dropped the reply tagged {message.tag}")
                return
            if message.error is not None:
                raise message.error  # let it crash, and ask again
            self.journal.append(message.value)
            print(f"{'':<20} {message.tag} {message.value}")
            if self.step < 3:
                self.step += 1
                self.ask_model()


async def main() -> None:
    system = await ActorSystem().start()
    await system.start_child(
        lambda: Supervisor([ChildSpec("main", Model)]), "models")
    model, journal = system.find("/models/main"), []
    await system.start_child(lambda: Supervisor([
        ChildSpec("TICKET-42", lambda: Session(model, journal))]), "sessions")
    await asyncio.sleep(0.05)
    session = system.find("/sessions/TICKET-42")
    system.crash(session, Stalled("crashed from outside mid-call"))
    await asyncio.sleep(0.30)
    system.crash(model, HealthCheckFailed("no answer to a health check"))
    await asyncio.sleep(0.30)
    await system.shutdown()


asyncio.run(main())
