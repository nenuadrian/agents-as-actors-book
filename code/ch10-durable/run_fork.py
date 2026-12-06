import asyncio
import tempfile
from pathlib import Path

from journal import Journal
from process import run_process
from world import TASK, World


def seq_after(journal: Journal, task: str, tool: str) -> int:
    """The seq of the recorded result of the named tool."""
    return next(seq for seq, kind, v, p in journal.events(task)
                if kind == "tool_result" and p["name"] == tool)


def guards(world: World) -> int:
    return world.files["auth.py"].count("if user is None")


async def main() -> None:
    journal, world = Journal(Path(tempfile.mkdtemp()) / "journal.db"), World()
    await run_process(journal, world, seed=1)
    print(f"{TASK}: deploys {len(world.deploys)}, comments {len(world.comments)},"
          f" guards in auth.py {guards(world)}")

    upto = seq_after(journal, TASK, "run_tests")
    journal.fork(TASK, f"{TASK}~1", upto)
    fork = await run_process(journal, world, seed=2, task=f"{TASK}~1")
    print(f"fork {TASK}~1 at seq {upto}, after run_tests: {fork.model_calls} model calls,"
          f" deploys {len(world.deploys)}, comments {len(world.comments)}")

    upto = seq_after(journal, TASK, "read_file")
    journal.fork(TASK, f"{TASK}~2", upto)
    read = next(p for s, k, v, p in journal.events(f"{TASK}~2") if p.get("name") == "read_file")
    print(f"rewind {TASK}~2 to seq {upto}, after read_file: the journal shows"
          f" {read['content'].count('if user is None')} guards, auth.py has {guards(world)}")
    await run_process(journal, world, seed=3, task=f"{TASK}~2")
    print(f"{TASK}~2 done: deploys {len(world.deploys)}, comments {len(world.comments)},"
          f" guards in auth.py {guards(world)}")


asyncio.run(main())
