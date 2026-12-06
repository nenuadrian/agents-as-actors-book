"""A deployment written as a move from a known version."""
from __future__ import annotations

import asyncio

from tools import ToolError


class VersionedStaging:
    """Staging that deploys provided it runs the version the caller expects."""

    def __init__(self) -> None:
        self.version, self.history = "v41", ["v41"]

    async def deploy(self, version: str, expected: str) -> str:
        if self.version == version:
            return f"Staging already runs {version}."
        if self.version != expected:
            raise ToolError(f"staging runs {self.version} and not {expected}")
        self.version = version
        self.history.append(version)
        return f"Deployed {version} to staging, replacing {expected}."


async def attempt(who: str, staging: VersionedStaging, version: str,
                  expected: str) -> None:
    try:
        print(f"{who:<17}{await staging.deploy(version, expected)}")
    except ToolError as error:
        print(f"{who:<17}refused, {error}")


async def main() -> None:
    staging = VersionedStaging()
    await attempt("TICKET-42", staging, "TICKET-42-fix", expected="v41")
    await attempt("TICKET-42 again", staging, "TICKET-42-fix", expected="v41")
    await attempt("TICKET-43", staging, "TICKET-43-fix", "TICKET-42-fix")
    await attempt("TICKET-42 undo", staging, "v41", expected="TICKET-42-fix")
    print(f"{'history':<17}{' -> '.join(staging.history)}")


asyncio.run(main())
