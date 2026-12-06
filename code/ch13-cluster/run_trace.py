"""Prints what happens to TICKET-42 under seed 42, with leases and with fencing as well."""
import sys

from splitbrain import scenario
from vtime import run

for design in sys.argv[1:] or ["leases", "leases and fencing"]:
    result = run(scenario, 42, design)
    print(f"{design}, {result['first']} cut off at {result['cut']:.1f} s")
    events = [(t, line) for node in result["nodes"].values() for t, line in node.log]
    for name, service in result["services"].items():
        events += [(t, f"{name} {verdict} {what} from {node}, token {token}")
                   for t, node, token, what, verdict in service.log
                   if what.startswith(("decided d", "deploy"))]
    for t, line in sorted(events):
        print(f"  {t:6.1f}  {line}")
