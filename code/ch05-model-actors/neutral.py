"""The provider-neutral transcript, turned into Messages API messages for one provider.

Cut down from to_messages in agent/anthropic_model.py of the companion runtime. An assistant turn
that this provider produced goes back with the raw blocks it came with, thinking blocks included, and
a turn from another provider is rebuilt from the neutral text and tool calls.
"""
from __future__ import annotations


def to_messages(transcript: list[dict], provider: str) -> list[dict]:
    messages: list[dict] = []
    for entry in transcript:
        if entry["role"] == "user":
            messages.append({"role": "user", "content": entry["text"]})
        elif entry.get("raw") and entry.get("provider") == provider:
            messages.append({"role": "assistant", "content": entry["raw"]})
        else:
            blocks = [{"type": "text", "text": entry["text"]}] if entry["text"] else []
            blocks += [{"type": "tool_use", "id": call["id"], "name": call["name"],
                        "input": call["input"]} for call in entry["tool_calls"]]
            messages.append({"role": "assistant", "content": blocks})
    return messages


if __name__ == "__main__":
    turn = {"role": "assistant", "provider": "anthropic", "text": "",
            "tool_calls": [{"id": "t1", "name": "read_file", "input": {"path": "auth.py"}}],
            "raw": [{"type": "thinking", "thinking": "", "signature": "EosnCkYI..."},
                    {"type": "tool_use", "id": "t1", "name": "read_file",
                     "input": {"path": "auth.py"}}]}
    transcript = [{"role": "user", "text": "Fix the missing null check in auth.py"}, turn]
    for provider in ("anthropic", "openai"):
        kinds = [block["type"] for block in to_messages(transcript, provider)[1]["content"]]
        print(f"{provider}: {kinds}")
