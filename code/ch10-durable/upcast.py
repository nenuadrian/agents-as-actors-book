"""Upcasters, which bring events written by older code to the current version as they are read."""
from __future__ import annotations

from typing import Callable


def model_reply_1_to_2(payload: dict) -> dict:
    """Version 1 kept the text and tool calls. Version 2 adds raw blocks, the model and usage."""
    return {"raw": None, "model": "unknown", "usage": {}} | payload


def tool_result_1_to_2(payload: dict) -> dict:
    """Version 1 search results named the documents in the content and kept no index version."""
    if payload["name"] != "search_docs":
        return payload
    return payload | {"docs": payload["content"].split(", "), "index": None}


UPCASTERS: dict[tuple[str, int], Callable[[dict], dict]] = {
    ("model_reply", 1): model_reply_1_to_2,
    ("tool_result", 1): tool_result_1_to_2,
}


def upcast(kind: str, v: int, payload: dict) -> dict:
    while (kind, v) in UPCASTERS:
        payload, v = UPCASTERS[kind, v](payload), v + 1
    return payload
