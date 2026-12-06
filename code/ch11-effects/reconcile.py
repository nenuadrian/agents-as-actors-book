"""A sweep that settles the effects a crash left pending or unknown."""
from __future__ import annotations

import asyncio

from ledger import EffectLedger
from services import Staging, Tracker
from ticket import ticket_tools
from tools import EffectClass, Tool


async def reconcile(ledger: EffectLedger, tools: dict[str, Tool]) -> None:
    """Runs at startup, before the sessions resume."""
    for key, status in ledger.unsettled():
        tool = tools[key.split("/")[1]]  # task keys name the tool
        if tool.lookup is None:
            print(f"{key:<29}{status:<9}no lookup, held for a person")
            continue
        found = await tool.lookup(key)
        if found is not None:
            ledger.confirm(key, found)
            print(f"{key:<29}{status:<9}found, confirmed")
        else:
            print(f"{key:<29}{status:<9}not found, the session runs it again")


async def main() -> None:
    staging, tracker, ledger = Staging(), Tracker(), EffectLedger()
    tools = ticket_tools("TICKET-42", staging, tracker)

    async def email(arguments: dict, key: str | None) -> str:
        return "Sent."

    tools["email_reporter"] = Tool("email_reporter", EffectClass.IRREVERSIBLE,
                                   email)
    await staging.deploy("TICKET-42-fix", "TICKET-42/deploy_to_staging")
    ledger.record("TICKET-42/deploy_to_staging", "pending")  # crashed after
    ledger.record("TICKET-43/comment_on_ticket", "unknown")  # request lost
    ledger.record("TICKET-44/email_reporter", "pending")
    await reconcile(ledger, tools)


asyncio.run(main())
