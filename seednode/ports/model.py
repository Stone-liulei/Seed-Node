"""Replaceable model adapter contract. No provider implementation lives here."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, Protocol, runtime_checkable


@dataclass(frozen=True)
class ModelMessage:
    """A message passed to a model adapter."""

    role: str
    content: str


@dataclass(frozen=True)
class ModelRequest:
    """Provider-neutral model request."""

    messages: tuple[ModelMessage, ...]
    metadata: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ModelResponse:
    """Provider-neutral model response."""

    text: str
    metadata: Mapping[str, Any] = field(default_factory=dict)


@runtime_checkable
class ModelAdapter(Protocol):
    """Interface implemented by a future model provider adapter."""

    def complete(self, request: ModelRequest) -> ModelResponse:
        """Turn a model request into a model response."""


__all__ = ["ModelAdapter", "ModelMessage", "ModelRequest", "ModelResponse"]
