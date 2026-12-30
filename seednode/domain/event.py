"""Append-only process events with optional association and causality fields."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Mapping


@dataclass(frozen=True)
class Event:
    """A recorded fact about a process."""

    id: str
    process_id: str
    type: str
    payload: Mapping[str, Any]
    occurred_at: datetime
    source_type: str | None = None
    source_id: str | None = None
    input_id: str | None = None
    mechanism_id: str | None = None
    relation_id: str | None = None
    caused_by_event_id: str | None = None
