"""The unit tests and a fault campaign against the reviewer the prototype first had, then the fix."""

import time

import test_units
from bench import wilson
from sim import campaign
from ticket import Settings

tests = [getattr(test_units, name) for name in dir(test_units) if name.startswith("test_")]
for test in tests:
    test()
print(f"{len(tests)} unit tests passed")
started = time.perf_counter()
runs = campaign(range(300), count=5, settings=test_units.BUGGY)
failed = [run for run in runs if not run.ok]
virtual = sum(run.virtual_seconds for run in runs)
print(f"300 runs, {len(failed)} with violations, {virtual:.0f} virtual seconds in "
      f"{time.perf_counter() - started:.1f} real seconds")
for run in failed[:3]:
    print(f"seed {run.seed:<4} {run.violations[0]}")
quiet = sum(run.status == "done" and run.deployments == run.comments == 1 for run in failed)
gave_up = sum(run.status == "gave up" for run in failed)
print(f"{quiet} of the {len(failed)} ended with one deployment and one comment, "
      f"and {gave_up} gave up")
fixed = campaign(range(300), count=5, settings=Settings())
bad = sum(not run.ok for run in fixed)
print(f"with a transient reviewer, {bad} of 300 runs have violations")
print(f"a Wilson bound puts the rate below {100 * wilson(bad, 300)[2]:.1f}% at 95% confidence")
