import asyncio, sys, tempfile, math
sys.path.insert(0, '.')
import router as R
from agents_as_actors import Runtime, RuntimeConfig
from agents_as_actors.examples.ticket import TicketAgent
from agents_as_actors.kernel import StartChild


class RoutedTickets(TicketAgent):
    route_to = "/models/router"

    def reviewer_spec(self, runtime):
        spec = super().reviewer_spec(runtime); spec.model = runtime.system.address(self.route_to); return spec

    def coder_spec(self, runtime):
        spec = super().coder_spec(runtime); spec.model = runtime.system.address(self.route_to); return spec


async def start(router_kwargs, static=False):
    rt = Runtime(RoutedTickets(), RuntimeConfig(state_dir=tempfile.mkdtemp()))
    await rt.start()
    s = rt.system
    arms = {"main": s.address("/models/main"), "small": s.address("/models/small")}
    prices = {"main": R.Price(1.0, 4.0), "small": R.Price(0.1, 0.4)}
    if static:
        factory = lambda: R.StaticRouter(arms, R.ticket_rule)
    else:
        kw = dict(rule=R.ticket_rule, fallback="main", pinned={"reviewer": "main"}, epsilon=0.2, seed=1)
        kw.update(router_kwargs)
        factory = lambda: R.LearnedRouter(arms, prices, R.BudgetPacer(target=0.3), **kw)
    await s.address("/models").ask(StartChild(factory, "router", restart="permanent"), timeout=5)
    await s.address("/models").ask(StartChild(lambda: R.OutcomeWatcher(s.address("/models/router")), "outcomes",
                                              restart="permanent"), timeout=5)
    await asyncio.sleep(0.01)
    return rt


def kinds(rt, *names):
    return [e for e in rt.system.events.history if e.kind in names]


async def test_static():
    rt = await start({}, static=True)
    t = await rt.submit(R.__dict__.get("SAMPLE", "Fix the missing null check in auth.py"))
    ev = await rt.wait(t, 20)
    print("static:", ev.data["status"], [(e.detail) for e in kinds(rt, "route")])
    await rt.stop()


async def test_learned():
    rt = await start({})
    for i in range(3):
        t = await rt.submit("Fix the missing null check in auth.py")
        ev = await rt.wait(t, 20)
        print("learned task", t, ev.data["status"])
    await asyncio.sleep(0.05)
    routes = kinds(rt, "route")
    outs = kinds(rt, "route_outcome")
    print(" routes", len(routes), [(e.data["key"], e.data["arm"], round(e.data["propensity"], 2)) for e in routes[:8]])
    print(" outcomes", len(outs), [(e.data["key"], e.data["arm"], round(e.data["quality"], 2), round(e.data["cost"], 3)) for e in outs[:8]])
    print(" all keys have outcome:", {e.data["key"] for e in routes} == {e.data["key"] for e in outs},
          "superseded", len(kinds(rt, "route_superseded")))
    router = rt.system.find("/models/router")._cell.actor
    print(" version", router.version, "weight", round(router.pacer.weight, 3), "open", len(router.open))
    await rt.stop()


async def test_fallback():
    rt = await start({"epsilon": 0.0})
    rt.small_model.fail_next = 1000
    for cell in [rt.system.find("/models/small")._cell]:
        cell.actor.base_delay = 0.001
    t = await rt.submit("Fix the missing null check in auth.py")
    ev = await rt.wait(t, 30)
    print("fallback:", ev.data["status"], len(kinds(rt, "route_fallback")), [e.detail for e in kinds(rt, "route_fallback")][:2])
    router = rt.system.find("/models/router")._cell.actor
    print(" failures", dict(router.failures), "allowed for coder", router._allowed(R.ModelRequest("coder", "", [])))
    await rt.stop()


async def test_guard():
    rt = await start({"baseline": R.Baseline(1.0, 1.0), "margin": 0.05})
    t = await rt.submit("Fix the missing null check in auth.py")
    ev = await rt.wait(t, 20)
    await asyncio.sleep(0.05)
    print("guard:", ev.data["status"], [e.detail for e in kinds(rt, "route_guard")])
    router = rt.system.find("/models/router")._cell.actor
    print(" mode", router.mode)
    await rt.stop()


async def test_crash():
    rt = await start({})
    rt.main_model.latency = (0.05, 0.05)
    rt.small_model.latency = (0.05, 0.05)
    t = await rt.submit("Fix the missing null check in auth.py")
    await rt.system.events.wait_for(lambda e: e.kind == "route" and e.data.get("key", "").endswith("/2"), 5)
    await asyncio.sleep(0.01)
    print("crash ok:", rt.system.crash("/models/router"))
    ev = await rt.wait(t, 20)
    await asyncio.sleep(0.05)
    for e in rt.system.events.history:
        if e.kind in ("failed", "restarted", "resumed", "route", "route_superseded", "route_outcome", "task_finished"):
            print("  ", e.kind, e.path, e.detail[:70])
    await rt.stop()


async def main():
    await test_static()
    await test_learned()
    await test_fallback()
    await test_guard()
    await test_crash()

asyncio.run(main())
