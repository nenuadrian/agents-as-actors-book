import asyncio, sys
sys.path.insert(0, '.')
import router as R
from test_runtime import start, kinds

async def main():
    rt = await start({"epsilon": 0.0, "pinned": {"reviewer": "main", "coder": "small"}})
    rt.small_model.fail_next = 1000
    rt.system.find("/models/small")._cell.actor.base_delay = 0.001
    t = await rt.submit("Fix the missing null check in auth.py")
    ev = await rt.wait(t, 30)
    await asyncio.sleep(0.05)
    fb = kinds(rt, "route_fallback")
    print("fallback:", ev.data["status"], len(fb), fb[0].detail if fb else None)
    outs = kinds(rt, "route_outcome")
    print(" outcome arms", {e.data["arm"] for e in outs}, "fallback noted", sum(1 for e in outs if e.data["fallback"]))
    router = rt.system.find("/models/router")._cell.actor
    print(" failures", dict(router.failures))
    print(" retries published", len(kinds(rt, "model_retry")))
    await rt.stop()

asyncio.run(main())
