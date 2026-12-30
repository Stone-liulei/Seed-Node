"""Relationships between mechanisms and their append-only change history."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Mapping


@dataclass(frozen=True)
class Relation:
    """A relation with its own identity, type, attributes, and lifecycle."""

    id: str
    process_id: str
    kind: str
    attributes: Mapping[str, Any]
    status: str
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class RelationEndpoint:
    """A mechanism participating in a relation under an open role name."""

    id: str
    relation_id: str
    mechanism_id: str
    role: str
    active: bool
    created_at: datetime
    removed_at: datetime | None = None


@dataclass(frozen=True)
class RelationChange:
    """One append-only change to a relation."""

    id: str
    relation_id: str
    change_type: str
    payload: Mapping[str, Any]
    created_at: datetime
    event_id: str | None = None
