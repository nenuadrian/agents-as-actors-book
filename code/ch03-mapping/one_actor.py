"""Mapping 1, the whole ticket agent inside one actor, run once healthy and once with run_tests crashing."""
import asyncio
from typing import Any, Callable

from kernel import Actor, ActorStopped, ActorSystem
from ticket import TOOLS, Completion, GetTranscript, RunTask, Steer, crash, decide


async def call_model(transcript: tuple[str, ...]) -> Completion:
    await asyncio.sleep(0.05)  # the call to the provider
    return decide(transcript)


class InlineSession(Actor):
    """One agent per actor. The model and the tools run inside the handler."""

    def __init__(self, tools: dict[str, Callable[[str], str]]):
        self.tools, self.transcript, self.model_calls = tools, [], 0

    async def receive(self, message: Any) -> Any:
        if isinstance(message, GetTranscript):
            return list(self.transcript)
        self.transcript.append(f"user: {message.text}")
        while True:  # the agent loop, inside one actor step
            completion = await call_model(tuple(self.transcript))
            self.model_calls += 1
            if not completion.calls:
                self.transcript.append(f"model: {completion.text}")
                return
            for call in completion.calls:
                self.transcript.append(f"model: call {call.tool}({call.arg})")
                await asyncio.sleep(0.02)
                # an exception from the tool ends the session
                result = self.tools[call.tool](call.arg)
                self.transcript.append(f"{call.tool}: {result}")


async def run(broken: str = "") -> None:
    system = await ActorSystem().start()
    tools = {name: (crash if name == broken else fn) for name, fn in TOOLS.items()}
    session = system.spawn(lambda: InlineSession(tools), "TICKET-42")
    session.tell(RunTask("Fix the missing null check in auth.py"))
    await asyncio.sleep(0.16)
    session.tell(Steer("keep the change small"))
    await asyncio.sleep(0.6)
    print(f"run_tests {'crashes' if broken else 'healthy'}, session alive: {session.alive}")
    try:
        transcript = await session.ask(GetTranscript(), timeout=1.0)
        actor = session._cell.actor
        print(f"  {actor.model_calls} model calls, {len(transcript)} transcript entries")
        for line in transcript[-3:]:
            print(f"  {line}")
    except ActorStopped as error:
        lost = len(session._cell.actor.transcript)  # read from the dead actor, for the measurement
        print(f"  {lost} transcript entries went with the actor, and the ask fails with")
        print(f"  {error!r}")
    print(f"  dead letters: {[type(m).__name__ for _, m in system.dead_letters]}")
    await system.shutdown()


asyncio.run(run())
asyncio.run(run(broken="run_tests"))
