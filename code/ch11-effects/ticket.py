"""The two tools of the ticket agent that change the world, as in app.py."""
from __future__ import annotations

from services import Staging, Tracker
from tools import EffectClass, Tool


def ticket_tools(task: str, staging: Staging, tracker: Tracker,
                 scope: str = "task", lookups: bool = True) -> dict[str, Tool]:
    async def deploy(arguments: dict, key: str | None) -> str:
        return await staging.deploy(f"{task}-fix", key)

    async def comment(arguments: dict, key: str | None) -> str:
        return await tracker.comment(task, arguments["text"], key)

    return {
        "deploy_to_staging": Tool(
            "deploy_to_staging", EffectClass.COMPENSABLE, deploy,
            lookup=staging.find if lookups else None, key_scope=scope),
        "comment_on_ticket": Tool(
            "comment_on_ticket", EffectClass.IRREVERSIBLE, comment,
            lookup=tracker.find if lookups else None, key_scope=scope),
    }
