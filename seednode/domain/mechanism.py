"""A participating mechanism record."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Mapping


@dataclass(frozen=True)
class Mechanism:
    """A replaceable functional participant associated with a process."""

    id: str
    process_id: str
    name: str
    kind: str
    version: str
    config: Mapping[str, Any]
    status: str
    created_at: datetime
    updated_at: datetime
