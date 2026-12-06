"""Traces TICKET-42 on the companion runtime, with a crash and a lost acknowledgment.

The run uses the virtual clock of the simulator and the scripted models, so a
rerun prints an identical trace. Spans go to an in-memory exporter, and the
program prints them as a tree.
"""
from __future__ import annotations

import asyncio
import sys
import tempfile
from pathlib import Path

from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
    InMemorySpanExporter)

from agents_as_actors import Runtime, RuntimeConfig
from agents_as_actors.examples.ticket import SAMPLE_TICKET, TicketAgent
from agents_as_actors.sim import VirtualTimeLoop

from exporter import TraceExporter

SHOWN = ("gen_ai.usage.input_tokens", "gen_ai.tool.call.id", "gen_ai.transfer.mode",
         "error.type")


async def run(state: Path, spans: InMemorySpanExporter, seed: int) -> None:
    loop = asyncio.get_running_loop()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(spans))
    exporter = TraceExporter(provider, clock=loop.time)  # virtual seconds
    config = RuntimeConfig(state, model="scripted", latency=(0.5, 4.0), seed=seed,
                           tests="in-process")
    runtime = await Runtime(TicketAgent(), config).start()
    runtime.system.events.subscribe(exporter)  # one more subscriber to the bus

    def crash_after_deploy(event) -> None:
        if (event.data.get("tool") == "deploy_to_staging"
                and event.data.get("role") == "tool_result"):
            loop.call_soon(runtime.system.crash, "/sessions/TICKET-42",
                           "crashed after the deployment")

    runtime.system.events.subscribe(crash_after_deploy)
    runtime.app.tracker.lose_next_ack = True  # the comment lands, the reply is lost
    await runtime.wait(await runtime.submit(SAMPLE_TICKET), timeout=600)
    await runtime.stop()
    exporter.close()


def show(spans: list) -> None:
    children: dict = {}
    for span in spans:
        parent = span.parent.span_id if span.parent else None
        children.setdefault(parent, []).append(span)
    traces = len({span.context.trace_id for span in spans})
    print(f"{len(spans)} spans in {traces} trace")

    def walk(span, depth: int) -> None:
        start, end = span.start_time / 1e9, span.end_time / 1e9
        shown = ", ".join(f"{key.split('.')[-1]}={span.attributes[key]}"
                          for key in SHOWN if key in span.attributes)
        status = " ERROR" if span.status.status_code.name == "ERROR" else ""
        print(f"{'  ' * depth}{span.name:<{32 - 2 * depth}} {start:4.1f} {end:4.1f} "
              f"{span.kind.name.lower():<8}{status} {shown}".rstrip())
        for event in span.events:
            print(f"{'  ' * depth}  * {event.name} at {event.timestamp / 1e9:.1f}s")
        below = children.get(span.context.span_id, [])
        for child in sorted(below, key=lambda span: span.start_time):
            walk(child, depth + 1)

    for root in children[None]:
        walk(root, 0)


def main(seed: int = 3) -> None:
    spans = InMemorySpanExporter()
    with tempfile.TemporaryDirectory() as state:
        with asyncio.Runner(loop_factory=VirtualTimeLoop) as runner:
            runner.run(run(Path(state), spans, seed))
    show(list(spans.get_finished_spans()))


if __name__ == "__main__":
    main(*(int(arg) for arg in sys.argv[1:]))
