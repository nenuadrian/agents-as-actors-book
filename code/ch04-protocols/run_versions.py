"""Reads ToolFinished messages written by three versions of the tool workers."""
from __future__ import annotations

from dataclasses import fields

from messages import ToolFinished

CURRENT = {"ToolFinished": 2}
CLASSES = {"ToolFinished": ToolFinished}


def tool_finished_v1(wire: dict) -> dict:
    """Version 1 sent ok and log, where version 2 sends one result."""
    result = ("passed, " if wire["ok"] else "failed, ") + wire["log"]
    return {"type": "ToolFinished", "version": 2, "tool": wire["tool"],
            "result": result}


UPCASTERS = {("ToolFinished", 1): tool_finished_v1}


def decode(wire: dict, upcasters: dict = UPCASTERS):
    """Upcasts an older message one version at a time, then builds the current class."""
    while wire["version"] < CURRENT[wire["type"]]:
        step = upcasters.get((wire["type"], wire["version"]))
        if step is None:
            raise ValueError(f"no reader for {wire['type']} v{wire['version']}")
        wire = step(wire)
    cls = CLASSES[wire["type"]]
    known = {field.name for field in fields(cls)}
    return cls(**{name: value for name, value in wire.items() if name in known})


WIRE = [
    {"type": "ToolFinished", "version": 1, "tool": "run_tests", "ok": True, "log": "2 tests"},
    {"type": "ToolFinished", "version": 2, "tool": "run_tests", "result": "passed, 2 tests"},
    {"type": "ToolFinished", "version": 3, "tool": "run_tests", "result": "passed, 2 tests",
     "seconds": 31.5},
]

if __name__ == "__main__":
    for label, upcasters in (("without upcasters", {}), ("with upcasters", UPCASTERS)):
        print(label)
        for wire in WIRE:
            try:
                outcome = repr(decode(wire, upcasters))
            except ValueError as error:
                outcome = f"dead letter, {error}"
            print(f"  v{wire['version']}  {outcome}")
