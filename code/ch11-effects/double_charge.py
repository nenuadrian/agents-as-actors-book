"""A charge that goes through, a reply that does not, and a supervisor.

    python double_charge.py           the worker sends no key
    python double_charge.py INV-1042  the worker sends the key INV-1042/charge
"""
from __future__ import annotations

import asyncio
import sys

from kernel import Actor
from services import Provider
from supervised import RestartingSystem


class ChargeWorker(Actor):
    """Charges one invoice when it starts, and restarts when it fails."""

    def __init__(self, provider: Provider, invoice: str, cents: int,
                 key: str | None):
        self.provider, self.invoice = provider, invoice
        self.cents, self.key = cents, key

    async def started(self) -> None:
        charge = self.provider.charge(self.invoice, self.cents, key=self.key)
        receipt = await asyncio.wait_for(charge, timeout=0.5)
        print(f"worker: charged {self.invoice}, receipt {receipt}")


async def main(invoice: str | None) -> None:
    provider = Provider()
    provider.lose_next_ack = True
    key = f"{invoice}/charge" if invoice else None
    system = await RestartingSystem(max_restarts=3).start()
    system.spawn(lambda: ChargeWorker(provider, "INV-1042", 2500, key),
                 "charge-INV-1042")
    await asyncio.sleep(1.0)
    print(f"provider: {provider.charges}")
    await system.shutdown()


asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else None))
