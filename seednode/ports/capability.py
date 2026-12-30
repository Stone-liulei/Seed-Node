"""Replaceable capability contract. No concrete capability lives here."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, Protocol, runtime_checkable


@dataclass(frozen=True)
class CapabilityCall:
    """Invocation arguments delivered to a capability."""

    name: str
    arguments: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class CapabilityResult:
    """Provider-neutral outcome of a capability invocation."""

    ok: bool
    value: Any = None
    error: str | None = None


@runtime_checkable
class Capability(Protocol):
    """Interface implemented by a future capability provider."""

    name: str

    def invoke(self, call: CapabilityCall) -> CapabilityResult:
        """Execute the capability and return its outcome."""


__all__ = ["Capability", "CapabilityCall", "CapabilityResult"]
