import asyncio, tempfile
from pathlib import Path
from run_runtime import EffortRuntime, EffortTickets, RuntimeConfig
async def main():
    with tempfile.TemporaryDirectory() as d:
        rt = await EffortRuntime(EffortTickets(), RuntimeConfig(Path(d))).start()
        task = await rt.submit("Fix the missing null check in auth.py")
        await rt.wait(task, 30)
        total = sum(sum(p.get("usage", {}).values()) for k, p in rt.journal.events(task) if k == "model_reply")
        print("coder tokens", total, "replies", sum(1 for k, p in rt.journal.events(task) if k == "model_reply"))
        await rt.stop()
asyncio.run(main())
