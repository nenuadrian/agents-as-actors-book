"""How many of 1,000 sessions change node when a node joins or leaves, for two placements."""
from collections import Counter

from sharding import owner_modulo, owner_rendezvous, shard_of

sessions = [f"TICKET-{n}" for n in range(42, 1042)]
four = ["node-a", "node-b", "node-c", "node-d"]
changes = {"node-e joins": (four, four + ["node-e"]),
           "node-c leaves": (four, ["node-a", "node-b", "node-d"])}

for name, place in (("modulo", owner_modulo), ("rendezvous", owner_rendezvous)):
    for change, (before, after) in changes.items():
        moved = sum(place(shard_of(s), before) != place(shard_of(s), after) for s in sessions)
        load = Counter(place(shard_of(s), after) for s in sessions)
        print(f"{name:<11} {change:<14} moved {moved:>4} of 1000, "
              f"sessions per node {min(load.values())} to {max(load.values())}")

shards = Counter(owner_rendezvous(k, four + ["node-e"]) for k in range(64))
sizes = Counter(shard_of(s) for s in sessions)
print(f"rendezvous gives node-e {shards['node-e']} of 64 shards, "
      f"and a shard holds {min(sizes.values())} to {max(sizes.values())} sessions")
