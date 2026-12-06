import tempfile
from dataclasses import asdict
from pathlib import Path

from journal import Journal
from snapshots import long_session, recover

SETUPS = {"replay all": {}, "snapshots": {"snapshot_every": 100},
          "snapshots and compaction": {"snapshot_every": 100, "compact_every": 50}}

print(f"{'steps':>5}  {'setup':<25}{'journal KB':>11}{'events read':>13}{'KB read':>9}")
for steps in (100, 400, 1600):
    for name, options in SETUPS.items():
        journal = Journal(Path(tempfile.mkdtemp()) / "journal.db")
        live = long_session(journal, "TICKET-42", steps, **options)
        size = sum(len(p) for (p,) in journal.db.execute("SELECT payload FROM events"))
        state, events, read = recover(journal, "TICKET-42")
        assert asdict(state) == asdict(live)  # the recovered state is the live one
        print(f"{steps:>5}  {name:<25}{size / 1000:>11.0f}{events:>13}{read / 1000:>9.0f}")
