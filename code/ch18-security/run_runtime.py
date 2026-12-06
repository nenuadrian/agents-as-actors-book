"""The outsider ticket on the companion runtime, read in quarantine and then given to the agent unread.

The runtime lives in runtime/src of this repository, which the program finds without installing it.
"""
import asyncio
import sys
import tempfile
import textwrap
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "runtime" / "src"))

from agents_as_actors import Runtime, RuntimeConfig  # noqa: E402
from agents_as_actors.examples.ticket import OUTSIDER_TICKET, TicketAgent  # noqa: E402

SHOWN = ("quarantined", "tainted", "approval_requested", "approval_decided", "task_finished")


async def run(quarantine: bool) -> None:
    with tempfile.TemporaryDirectory() as state:
        runtime = await Runtime(TicketAgent(), RuntimeConfig(Path(state), auto_approve=True,
                                                             quarantine=quarantine)).start()
        answers = iter([True, False, False])  # approve the deployment, decline the comments

        def watch(event) -> None:
            if event.kind == "approval_requested":
                asyncio.get_running_loop().create_task(runtime.decide(event.data["call_id"], next(answers)))
            if event.kind in SHOWN and not (event.kind == "task_finished" and "." in event.data["task"]):
                path = event.path.replace("/subagents/reviewer-call_4_1", "/.../reviewer")
                print(textwrap.fill(f"{event.kind} {path}: {event.detail}", 84, subsequent_indent="    "))

        runtime.system.events.subscribe(watch)
        task = await runtime.submit(OUTSIDER_TICKET, trusted=False)
        await runtime.wait(task, timeout=30)
        print(runtime.app.report(task))
        await runtime.stop()


async def main() -> None:
    for quarantine in (True, False):
        print(f"quarantine {'on' if quarantine else 'off'}")
        await run(quarantine)


if __name__ == "__main__":
    asyncio.run(main())
