"""Process identity, lifecycle, and mutable internal state."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Mapping

LIFECYCLE_STATES = ("created", "active", "paused", "terminated")


def validate_lifecycle_state(value: str) -> None:
    """Reject values outside the lifecycle vocabulary known to this build."""
    if value not in LIFECYCLE_STATES:
        allowed = ", ".join(LIFECYCLE_STATES)
        raise ValueError(f"unknown lifecycle state {value!r}; expected one of: {allowed}")


@dataclass(frozen=True)
class Process:
    """Stable identity and lifecycle record of a process."""

    id: str
    name: str
    lifecycle_state: str
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class ProcessState:
    """Versioned, replaceable internal state of a process."""

    process_id: str
    state: Mapping[str, Any]
    version: int
    updated_at: datetime
