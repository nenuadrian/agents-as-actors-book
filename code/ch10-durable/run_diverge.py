"""Crashes TICKET-42 after the deployment under 100 seeds and resumes it in three ways."""
import asyncio
import tempfile
from pathlib import Path

from journal import Journal
from process import run_process
from world import TASK, World


def strip_raw(source: Journal, target: Journal) -> None:
    """Copies the journal, keeping text and tool calls of model replies and dropping raw blocks."""
    for seq, kind, v, payload in source.events(TASK):
        target.append(TASK, kind, payload | {"raw": None} if kind == "model_reply" else payload, v)


async def trial(seed: int, how: str) -> dict:
    folder = Path(tempfile.mkdtemp())
    world, journal = World(), Journal(folder / "journal.db")
    first = await run_process(journal, world, seed, die_after="deploy_to_staging")
    title = first.session.state.title
    patch = next(c["input"]["patch"] for e in first.session.state.transcript
                 if e["role"] == "assistant" for c in e["tool_calls"] if c["name"] == "write_file")
    world.index.rebuild()
    if how == "fresh":
        journal = Journal(folder / "fresh.db")  # a restart that forgets the session
    elif how == "no raw":
        stripped = Journal(folder / "stripped.db")
        strip_raw(journal, stripped)
        journal = stripped
    second = await run_process(journal, world, seed + 1000)
    state = second.session.state
    evidence = next(e["docs"] for e in state.transcript if e.get("name") == "search_docs")
    patches = [c["input"]["patch"] for e in state.transcript if e["role"] == "assistant"
               for c in e["tool_calls"] if c["name"] == "write_file"]
    return {"calls": second.model_calls, "failed": state.status == "failed",
            "deployed twice": len(world.deploys) > 1, "renamed": state.title != title,
            "new evidence": evidence[0] != "auth.py#load_user",
            "other patch": patches[0] != patch,
            "two guards": world.files["auth.py"].count("if user is None") > 1}


async def main() -> None:
    for how in ("journal", "no raw", "fresh"):
        runs = [await trial(seed, how) for seed in range(100)]
        calls = sum(r["calls"] for r in runs) / len(runs)
        keys = [key for key in runs[0] if key != "calls"]
        shown = ", ".join(f"{sum(r[key] for r in runs)} {key}" for key in keys)
        print(f"{how:>8}: {calls:.1f} model calls after the crash, {shown}")


asyncio.run(main())
