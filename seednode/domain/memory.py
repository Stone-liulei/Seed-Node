"""Node-owned memories with provenance and lifecycle metadata."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class Memory:
    """A memory record managed by Seed Node rather than by the harness."""

    id: str
    process_id: str
    kind: str
    content: str
    source_event_id: str | None
    status: str
    created_at: datetime
    updated_at: datetime
