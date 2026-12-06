"""The message protocol of the ticket agent, in three kinds of message."""
from __future__ import annotations

from dataclasses import dataclass

from kernel import ActorRef


class Command:
    """Asks for a change. Named as an order, and the receiver may refuse it."""


class Event:
    """Reports a change that has happened. Named in the past tense, it cannot be refused."""


class Query:
    """Asks for information and leaves state as it was, so it is safe to repeat."""


@dataclass(frozen=True)
class RunTool(Command):
    tool: str
    argument: str
    reply_to: ActorRef


@dataclass(frozen=True)
class ToolFinished(Event):
    tool: str
    result: str


@dataclass(frozen=True)
class GetStatus(Query):
    pass


@dataclass(frozen=True)
class RunTask(Command):
    text: str


@dataclass(frozen=True)
class Steer(Command):
    text: str


@dataclass(frozen=True)
class Prompt(Command):
    transcript: tuple[str, ...]
    reply_to: ActorRef


@dataclass(frozen=True)
class ModelReplied(Event):
    text: str
    calls: tuple[tuple[str, str], ...]  # (tool, argument) pairs
    tokens: int


@dataclass(frozen=True)
class TaskFinished(Event):
    status: str
    summary: str
