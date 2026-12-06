"""Runs TICKET-42 on the companion runtime with the scripted model, once straight through and once with a crash.

The runtime lives in runtime/src of this repository, which the program finds without installing it.
"""
from __future__ import annotations

import asyncio
import sys
import tempfile
import textwrap
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "runtime" / "src"))

from agents_as_actors import Runtime, RuntimeConfig  # noqa: E402
from agents_as_actors.examples.ticket import SAMPLE_TICKET, TicketAgent  # noqa: E402


async def run(crash: bool) -> None:
    with tempfile.TemporaryDirectory() as folder:
        runtime = await Runtime(TicketAgent(), RuntimeConfig(Path(folder), tests="inprocess")).start()

        def crash_after_deploy(event) -> None:
            if event.kind == "message" and event.data.get("tool") == "deploy_to_staging" \
                    and event.data.get("role") == "tool_result":
                asyncio.get_running_loop().call_soon(runtime.system.crash, "/sessions/TICKET-42", "a test crash")

        if crash:
            runtime.system.events.subscribe(crash_after_deploy)
        task = await runtime.submit(SAMPLE_TICKET)
        finished = await runtime.wait(task, timeout=60)
        history = list(runtime.system.events.history)
        kinds = [kind for kind, _ in runtime.journal.events(task)]
        await runtime.stop()
    calls = [e.data["agent"] for e in history if e.kind == "model_call" and e.path == "/sessions/TICKET-42"]
    compacted = [e for e in history if e.kind == "compacted"]
    print(f"{'with a crash after the deploy' if crash else 'straight through'}: {finished.data['status']}, "
          f"{calls.count('coder')} calls for the coder, {calls.count('compactor')} for the summary")
    for event in compacted:
        print(f"  {event.detail}")
    print(textwrap.fill(f"journal: {' '.join(kinds)}", 88, initial_indent="  ", subsequent_indent="    "))
    if crash:
        print(f"  resumed: {any(e.kind == 'resumed' for e in history)}, "
              f"compacted events in the journal: {kinds.count('compacted')}")


asyncio.run(run(crash=False))
asyncio.run(run(crash=True))
