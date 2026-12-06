"""A one-for-one restart for the Chapter 2 kernel, in place of Chapter 8."""
from __future__ import annotations

from collections import Counter
from typing import Callable

from kernel import ActorSystem, Cell


class RestartingSystem(ActorSystem):
    """Restarts a failed actor from the factory and keeps the mailbox."""

    def __init__(self, max_restarts: int = 3,
                 log: Callable[[str], None] = print):
        super().__init__()
        self.max_restarts = max_restarts
        self.restarts: Counter[str] = Counter()
        self.log = log

    def _failed(self, cell: Cell, error: Exception) -> None:
        if self.restarts[cell.path] >= self.max_restarts:
            self.log(f"supervisor: {cell.path} failed too often and stops")
            return self.stop(cell.ref)
        self.restarts[cell.path] += 1
        name = type(error).__name__
        self.log(f"supervisor: {cell.path} failed with {name}, restarting it")
        cell.start()  # a new actor in the cell, which keeps the mailbox
