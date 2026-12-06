"""Runs TICKET-42 as an ensemble and prints one line per actor step of the session."""
import asyncio

from kernel import ActorSystem
from ticket import GetTranscript, RunTask, Steer, TicketSession, services


async def main() -> None:
    system = await ActorSystem().start()
    model, tools = await services(system)
    session = system.spawn(lambda: TicketSession(model, tools), "TICKET-42")
    session.tell(RunTask("Fix the missing null check in auth.py"))
    await asyncio.sleep(0.16)  # write_file has answered, and the model is thinking
    session.tell(Steer("keep the change small"))
    await asyncio.sleep(0.5)
    actor = session._cell.actor
    print(f"{'step':>4}  {'behavior':<9} {'message':<11} sent")
    for number, (behavior, kind, sent) in enumerate(actor.trace, 1):
        print(f"{number:>4}  {behavior:<9} {kind:<11} {sent}")
    transcript = await session.ask(GetTranscript(), timeout=1.0)
    print(transcript[-1])
    await system.shutdown()


asyncio.run(main())
