import asyncio
import tempfile
from pathlib import Path

from journal import Journal
from process import run_process
from world import TASK, World


async def main() -> None:
    path = Path(tempfile.mkdtemp()) / "journal.db"
    world = World()  # the files, staging, the tracker and the index outlive the process
    first = await run_process(Journal(path), world, seed=1, die_after="deploy_to_staging")
    print(f"process 1: {first.model_calls} model calls, then died after the deployment")
    world.index.rebuild()  # the index moves on while the session is down
    second = await run_process(Journal(path), world, seed=2)
    state = second.session.state
    print(f"process 2: replayed {second.replayed} events, {second.model_calls} model calls,"
          f" {state.status}")
    search = next(e for e in state.transcript if e.get("name") == "search_docs")
    print(f"evidence: {search['docs']} at index {search['index']},"
          f" the index is now at {world.index.version}")
    print(f"title: {state.title}")
    print(f"deploys: {len(world.deploys)}, comments: {len(world.comments)},"
          f" steps: {state.steps}, tokens: {state.tokens}")
    print(state.final)


asyncio.run(main())
