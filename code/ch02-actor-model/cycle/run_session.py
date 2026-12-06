import random
from kernel import *
from kernel import Any

@dataclass(frozen=True)
class Steer:
    text: str


@dataclass(frozen=True)
class Prompt:
    text: str
    reply_to: ActorRef


@dataclass(frozen=True)
class Completion:
    text: str


@dataclass(frozen=True)
class GetTranscript:
    pass


class Model(Actor):
    """A stand-in for the model actor of Chapter 5."""

    async def receive(self, message: Prompt) -> None:
        await asyncio.sleep(0.05)  # the call to the provider
        message.reply_to.tell(Completion(f"a None guard in load_user, for '{message.text}'"))


class Reviewer(Actor):
    """A stand-in for the reviewer sub-agent."""

    async def receive(self, diff: str) -> str:
        await self.ctx.parent.ask(GetTranscript(), timeout=1.0)
        return "approve" if "None guard" in diff else "request changes"


class Session(Actor):
    """The ticket's session. The model answers it by message, the reviewer by ask."""

    def __init__(self, model: ActorRef):
        self.model, self.transcript, self.held = model, [], []

    async def started(self) -> None:
        self.reviewer = self.ctx.spawn(Reviewer, "reviewer")

    async def receive(self, message: Any) -> Any:  # idle
        if isinstance(message, Steer):
            self.transcript.append(f"user: {message.text}")
            self.model.tell(Prompt(message.text, reply_to=self.ctx.self_ref))
            self.ctx.become(self.thinking)
        elif isinstance(message, GetTranscript):
            return list(self.transcript)

    async def thinking(self, message: Any) -> Any:  # a model call is in flight
        if isinstance(message, Steer):
            self.held.append(message.text)
        elif isinstance(message, Completion):
            verdict = await self.reviewer.ask(message.text, timeout=5.0)
            self.transcript += [f"model: {message.text}", f"reviewer: {verdict}"]
            self.ctx.become(self.receive)
            if self.held:
                held, self.held = self.held, []
                await self.receive(Steer(" and ".join(held)))
        elif isinstance(message, GetTranscript):
            return list(self.transcript)


async def main() -> None:
    system = await ActorSystem().start()
    model = system.spawn(Model, "model")
    session = system.spawn(lambda: Session(model), "TICKET-42")
    session.tell(Steer("fix the missing null check in auth.py"))
    await asyncio.sleep(0.01)
    session.tell(Steer("keep the change small"))  # arrives while the model works
    await asyncio.sleep(1.5)
    try:
        print(await session.ask(GetTranscript(), timeout=1.0))
    except Exception as e:
        print(type(e).__name__, e)
    system.stop(session)
    session.tell(Steer("are you still there?"))
    print(system.dead_letters)
    await system.shutdown()


asyncio.run(main())
