"""The messages that sessions and model actors exchange, and the errors a provider raises."""
from __future__ import annotations

from dataclasses import dataclass

from kernel import ActorRef


@dataclass(frozen=True)
class ModelRequest:
    """What a session sends to a model, in a form that no provider owns."""

    id: str
    system: str
    transcript: tuple[dict, ...]
    max_tokens: int = 4096
    stream_to: ActorRef | None = None


@dataclass(frozen=True)
class ModelReply:
    text: str
    provider: str
    raw: tuple[dict, ...] = ()  # the provider's blocks, to send back as they came


@dataclass(frozen=True)
class Complete:
    request: ModelRequest


@dataclass(frozen=True)
class Cancel:
    request_id: str


@dataclass(frozen=True)
class Token:
    request_id: str
    source: str  # the pool and the attempt that produced the text
    seq: int
    text: str


class ModelError(Exception):
    """A failure that a repeat will not fix, such as a malformed request."""


class RetryableModelError(ModelError):
    """A failure that may pass on a later attempt, such as a rate limit."""

    def __init__(self, message: str, retry_after: float | None = None):
        super().__init__(message)
        self.retry_after = retry_after


class CredentialError(ModelError):
    """The provider refused the credential, which another pool may still hold."""
