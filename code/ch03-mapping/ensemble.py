"""Mapping 2, the ticket agent as an ensemble, run with the run_tests tool actor crashing."""
import asyncio

from kernel import ActorSystem
from ticket import Call, GetTranscript, Invoke, RunTask, Steer, TicketSession, services


async def main() -> None:
    system = await ActorSystem().start()
    model, tools = await services(system, broken="run_tests")
    session = system.spawn(lambda: TicketSession(model, tools), "TICKET-42")
    session.tell(RunTask("Fix the missing null check in auth.py"))
    await asyncio.sleep(0.16)
    session.tell(Steer("keep the change small"))
    await asyncio.sleep(0.6)
    transcript = await session.ask(GetTranscript(), timeout=1.0)
    print(f"session alive: {session.alive}, run_tests alive: {tools['run_tests'].alive}")
    print(f"{len(transcript)} transcript entries kept, the last three")
    for line in transcript[-3:]:
        print(f"  {line}")
    tools["run_tests"].tell(Invoke(Call("c4", "run_tests", "tests/"), session))  # a later call
    print(f"dead letters: {[(path, type(m).__name__) for path, m in system.dead_letters]}")
    await system.shutdown()


asyncio.run(main())
