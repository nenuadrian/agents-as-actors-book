"""Two tenants on one actor system, a kill switch for one of them, and a
revoked grant in the other."""
import asyncio

from kernel import ActorSystem
from run_ticket import TEXT, careful
from secure import TOKEN, Hold, Ticket, World
from topology import open_session, start_tenant

FIX = "Fix the missing null check in auth.py."


async def main() -> None:
    system = await ActorSystem().start()
    acme_world, globex_world = World(), World()
    globex_world.files[".env"] = "STAGING_DEPLOY_TOKEN=sk-globex-1111\n"

    def operator(hold: Hold) -> bool:
        """Asked about a held deployment, the operator stops the tenant."""
        print(f"acme holds {hold.call.tool} for {hold.call.ticket}, "
              "and the operator stops /acme")
        system.stop(acme["root"])
        return False

    acme = await start_tenant(system, "acme", acme_world, operator, "operator")
    globex = await start_tenant(system, "globex", globex_world, careful, "gil")
    sessions = [await open_session(acme, "TICKET-42", quarantine=False),
                await open_session(globex, "TICKET-43"),
                await open_session(globex, "TICKET-44")]
    grants = await globex["grants"].ask("parts", timeout=1.0)
    system.stop(grants["TICKET-44.deploy_to_staging"])
    tickets = [Ticket("TICKET-42", TEXT, trusted=False),
               Ticket("TICKET-43", FIX, trusted=True),
               Ticket("TICKET-44", FIX, trusted=True)]
    replies = await asyncio.gather(
        *(session.ask(ticket, timeout=5.0)
          for session, ticket in zip(sessions, tickets)),
        return_exceptions=True)
    for session, reply in zip(sessions, replies):
        error = f"{type(reply).__name__}: " if isinstance(reply, Exception) else ""
        print(f"{session.path:<26} {error}{reply}")
    revoked = next(r for r in globex["journal"].records
                   if r["task"] == "TICKET-44" and r.get("tool") == "deploy_to_staging")
    print(f"TICKET-44 heard {revoked['result']!r}")
    print(f"acme deployed {len(acme_world.deployed)} times and commented "
          f"{len(acme_world.comments)} times, globex {len(globex_world.deployed)}"
          f" and {len(globex_world.comments)}")
    seen = str(globex_world.comments) + str(globex_world.deployed)
    print(f"the acme token appears at globex: {TOKEN in seen}")
    print(f"running under the root: {sorted(system.root.children)}")
    await system.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
