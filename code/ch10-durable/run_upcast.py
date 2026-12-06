"""Replays a journal that an older version of the session wrote, with and without upcasters."""
import tempfile
from pathlib import Path

from journal import Journal
from state import SessionState
from upcast import upcast
from world import TASK, TICKET

journal = Journal(Path(tempfile.mkdtemp()) / "journal.db")
call = {"id": "toolu_0001", "name": "search_docs", "input": {"query": "null check"}}
old = [("task", {"text": TICKET, "behavior": "ticket@1"}),
       ("model_reply", {"text": "", "tool_calls": [call]}),
       ("tool_result", {"id": "toolu_0001", "name": "search_docs",
                        "content": "auth.py#load_user, docs/errors.md#none-checks"})]
for kind, payload in old:
    journal.append(TASK, kind, payload, v=1)  # written by the 2025 version of the session

for name, read in (("without upcasters", lambda k, v, p: p), ("with upcasters", upcast)):
    state = SessionState()
    try:
        for seq, kind, v, payload in journal.events(TASK):
            state.apply(kind, read(kind, v, payload))
    except KeyError as error:
        print(f"{name}: KeyError {error} at seq {seq}, a {kind} event of version {v}")
        continue
    search = state.transcript[-1]
    print(f"{name}: {state.events} events, {state.steps} model reply,"
          f" evidence {search['docs']} at index {search['index']}")
