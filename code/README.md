# Code for the chapters

The folders hold the programs behind the listings and terminal boxes of *Agents as Actors*, a folder per chapter and a second folder for the C++ sidebar of Chapter 12. The listings in the book are cut down from the programs, and a program prints the output printed in the terminal box of the chapter. The workflow in [`.github/workflows/code.yml`](../.github/workflows/code.yml) runs them whenever the code or the runtime changes.

## Running the programs

The programs need Python 3.11 or later, since several use `asyncio.timeout` or `asyncio.timeout_at`. Most of them need no packages beyond the standard library. The programs marked *runtime* below import the runtime in [`runtime/`](../runtime), and `ch17-tracing/trace_ticket.py` also needs the OpenTelemetry SDK, so the simplest setup installs the runtime with that extra from the root of the repository.

```sh
python3 -m venv .venv && source .venv/bin/activate
pip install -e "runtime[otel]"
cd code/ch05-model-actors && python run_cancel.py
```

Run a program from inside the folder that holds it, because the programs import the modules beside them. From the root of the repository, `run_all.py` runs the programs of all chapters, or of the chapters you name, and reports the programs that fail.

```sh
python code/run_all.py --jobs 4
python code/run_all.py 11 12
```

Chapter 6 uses version 1.14.1 of the MCP Python SDK, while the runtime needs version 2 or later, so the programs of Chapter 6 run in a separate environment.

```sh
python3 -m venv .venv-mcp1 && .venv-mcp1/bin/pip install -r code/ch06-tool-actors/requirements.txt
.venv-mcp1/bin/python code/run_all.py 06
```

The C++ programs build with a compiler for C++20, such as `clang++ -std=c++20 -O2 -pthread actor_clean.cpp -o actor_clean`. The Elixir sidebars of Chapters 2 and 8 are in `ch02-actor-model/genserver.ex` and `ch08-supervision/tree.ex`, and neither has been run yet, since the workflow does not install Elixir.

## The folders

- `ch01-loops/` holds the simple agent loop for TICKET-42 with a scripted model (`loop.py`, `ticket.py`), the crash after the deployment (`crash.py`) and the hardened loop with deadlines, backoff and a checkpoint (`hardened.py`, `run_hardened.py`).
- `ch02-actor-model/` holds the minimal actor kernel (`kernel.py`), the session and the test it runs, the broken and cyclic variants that the exercises use, and the Elixir sidebar (`genserver.ex`).
- `ch03-mapping/` holds one turn of TICKET-42 as actor steps (`agent_step.py`) and the three mappings, one actor per agent, an ensemble and virtual sessions (`one_actor.py`, `ensemble.py`, `virtual.py`).
- `ch04-protocols/` holds the kernel with envelope identifiers and deadlines, the causal tree of a run (`run_trace.py`), deadlines passed down (`run_deadline.py`), the budget owner (`run_owner.py`), the three mid-turn policies (`run_midturn.py`), message versions and upcasters (`run_versions.py`) and the protocol tests.
- `ch05-model-actors/` holds the provider pools, the static router and the session on a virtual-time loop, with programs for cancellation, deadlines, SDK retries, request coalescing, key rotation and one request followed end to end.
- `ch06-tool-actors/` holds the tool actors, the worker pool, the retrieval actor, capabilities and caretakers, the permission interceptor, the approvals protocol, an MCP server as a remote actor, sandboxed execution and worktrees, with a `run_*.py` program per topic.
- `ch07-memory/` holds the memory actors, context assembly with a deadline, compaction recorded in the journal, consistency between two sessions and the checks for stale and poisoned memory. `run_runtime.py` (*runtime*) runs the compaction of the runtime.
- `ch08-supervision/` grows the kernel with restart strategies, intensity, backoff, escalation and a dynamic supervisor, with programs for the strategies, a crash loop, stale replies, sub-agents, detectors, a watchdog and a judge. `tree.ex` is the Elixir sidebar, and `port_driver.py` runs the Python worker through the framing that the Elixir port uses.
- `ch09-reliability/` holds the closed forms (`reliability.py`), their Monte Carlo checks (`check_formulas.py`), the judged edit step on the kernel, estimation from traces and the budget options.
- `ch10-durable/` holds the journal, the durable session and the processes that crash and resume, with programs for resuming, divergence without the journal, snapshots, forks and rewinds, upcasting and deploying while sessions run.
- `ch11-effects/` holds the effect ledger, the outbox and inbox, conditional writes, the saga and reconciliation, with the double charge (`double_charge.py`), the fault campaign (`campaign.py`) and the tests. `runtime_key_scope.py` and `runtime_campaign.py` are *runtime* programs.
- `ch12-governance/` holds the kernel with bounded mailboxes, an urgent lane and a priority run queue, the token buckets, fair queue, budgets and circuit breaker, and `experiments.py`, which reproduces the tables of the chapter. `cost.py` measures CPU time per message, which depends on the load of the machine.
- `ch12-scheduler/` holds the C++ programs behind the scheduler sidebar. `actor_clean.cpp` is the full program, and `actor_noflag.cpp` makes the one change to `tell` that the sidebar describes, which lost updates in 57 of 60 runs.
- `ch13-cluster/` holds the simulated cluster, with membership and failure detection, sharding, rebalancing, leases with fencing tokens, split-brain, passivation and migration, with a `run_*.py` program per topic.
- `ch14-coordination/` holds plan-execute, the generator-verifier pair, orchestrator and workers, fan-in, the contract-net auction, the process manager, voting and the hazards of coordinating without a clock.
- `ch15-routing/` holds the learned router (*runtime*), the reward actor, the off-policy estimators and the simulations behind the chapter.
- `ch16-effort/` holds the dispatcher, the session changes, the simulator, the policies, fitted Q-iteration and the paired comparison, with `experiments.py` and `more.py` reproducing the numbers of the chapter. `effort.py`, `run_gather.py`, `run_runtime.py` and `tokens_check.py` are *runtime* programs.
- `ch17-tracing/` holds the event bus and causal stamping (`run_causal.py`), and the *runtime* programs for the exporter to OpenTelemetry spans (`trace_ticket.py`), the operational signals (`signals.py`), the SLI campaign (`slis.py`) and replay from journals (`replay.py`).
- `ch18-security/` holds the facets, the quarantine, taint labels, the hash-chained journal and tenant stops, with the four runs of TICKET-42 (`run_ticket.py`), the campaign of 200 tickets and the tenant program. `run_runtime.py` is a *runtime* program.
- `ch19-testing/` holds the simulation kernel with virtual time and a seeded network, the miniature ticket agent, the fault campaign, shrinking, the property tests, swarm testing and the benchmark of the runtime against the simple agent loop.
