"""Sub-agents of TICKET-42 behind a dynamic supervisor with quotas."""
import asyncio

from kernel import (Actor, ActorStopped, ActorSystem, ChildSpec,
                    DynamicSupervisor, Refused, StartChild, Supervisor)


class Reviewer(Actor):
    """A stand-in for the reviewer sub-agent, which takes a while."""

    async def receive(self, message):
        await asyncio.sleep(0.2)
        return "approve"


class Session(Actor):
    """The session of TICKET-42, which starts sub-agents on request."""

    async def started(self) -> None:
        self.subagents = await self.ctx.start_child(
            lambda: DynamicSupervisor(max_children=2, max_spawns=3,
                                      budget=60_000), "subagents")

    async def receive(self, message):
        name, budget = message
        request = StartChild(Reviewer, name, budget)
        child = await self.subagents.ask(request)
        return child.reason if isinstance(child, Refused) else child.path


REQUESTS = [("reviewer-1", 20_000), ("reviewer-2", 20_000),
            ("reviewer-3", 20_000), "reviewer-1", ("reviewer-3", 30_000),
            ("reviewer-3", 20_000), "reviewer-3", ("reviewer-4", 10_000)]


async def main() -> None:
    system = await ActorSystem().start()
    await system.start_child(
        lambda: Supervisor([ChildSpec("TICKET-42", Session)]), "sessions")
    session = system.find("/sessions/TICKET-42")
    for request in REQUESTS:
        if isinstance(request, str):  # the sub-agent is done, so stop it
            path = f"/sessions/TICKET-42/subagents/{request}"
            system.stop(system.find(path))
            continue
        answer = await session.ask(request)
        print(f"{request[0]:<11} {request[1]:>6,}  {answer}")
    reviewer = system.find("/sessions/TICKET-42/subagents/reviewer-2")
    review = asyncio.ensure_future(reviewer.ask("diff"))
    await asyncio.sleep(0.05)
    system.stop(session)  # the user cancels TICKET-42
    try:
        await review
    except ActorStopped as error:
        print(f"review: {error}")
    print("\n".join(system.tree()))
    await system.shutdown()


asyncio.run(main())
