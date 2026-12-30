"""Generic process inputs. Task is one input kind, not a separate root."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Mapping

TASK_KIND = "task"


@dataclass(frozen=True)
class Input:
    """A unit accepted by a process from an external or internal source."""

    id: str
    process_id: str
    kind: str
    payload: Mapping[str, Any]
    source_type: str | None
    source_id: str | None
    received_at: datetime
