"""Runtime instance records for a running Seed Node process."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

RUNTIME_STATES = ("running", "stopping", "stopped", "lost")
ACTIVE_RUNTIME_STATES = ("running", "stopping")
TERMINAL_RUNTIME_STATES = ("stopped", "lost")

RUNTIME_STOP_REQUEST_KIND = "runtime.stop_request"
RUNTIME_STOP_REQUEST_INPUT_PREFIX = "runtime-stop:"
RUNTIME_STOP_REQUEST_READ = "runtime.stop_request.read"
RUNTIME_STOP_REQUEST_ACCEPTED = "runtime.stop_request.accepted"
RUNTIME_STOP_REQUEST_COMPLETED = "runtime.stop_request.completed"
RUNTIME_STOP_REQUEST_REJECTED = "runtime.stop_request.rejected"
RUNTIME_STOP_REQUEST_ABANDONED = "runtime.stop_request.abandoned"
RUNTIME_STOP_REQUEST_EVENT_TYPES = (
    RUNTIME_STOP_REQUEST_READ,
    RUNTIME_STOP_REQUEST_ACCEPTED,
    RUNTIME_STOP_REQUEST_COMPLETED,
    RUNTIME_STOP_REQUEST_REJECTED,
    RUNTIME_STOP_REQUEST_ABANDONED,
)
RUNTIME_STOP_REQUEST_STATES = (
    "submitted",
    "read",
    "accepted",
    "completed",
    "rejected",
    "abandoned",
    "conflict",
)
RUNTIME_STOP_REQUEST_PRE_EXIT_STATES = (
    "none",
    "submitted",
    "read",
    "accepted",
    "rejected",
)
RUNTIME_NORMAL_EXIT_EVENT = "runtime.instance.normal_exit"
RUNTIME_NORMAL_EXIT_SOURCE_TYPE = "node_runtime"
RUNTIME_STOP_REQUEST_PAYLOAD_SCHEMA = 1


def runtime_stop_request_input_id(run_id: str) -> str:
    return f"{RUNTIME_STOP_REQUEST_INPUT_PREFIX}{run_id}"


@dataclass(frozen=True)
class RuntimeStopRequest:
    """Read-only view of one stop request and its lifecycle events."""

    request_id: str
    process_id: str
    run_id: str
    state: str
    submitted_at: datetime
    reason: str | None
    read_at: datetime | None
    accepted_at: datetime | None
    completed_at: datetime | None
    rejected_at: datetime | None
    abandoned_at: datetime | None
    read_event_id: str | None
    accepted_event_id: str | None
    completed_event_id: str | None
    rejected_event_id: str | None
    abandoned_event_id: str | None
    normal_exit_event_id: str | None
    conflict_reasons: tuple[str, ...] = ()
    content_error: str | None = None
    payload_unreadable: bool = False


def _require_utc_datetime(value: object, field_name: str) -> datetime:
    if not isinstance(value, datetime):
        raise TypeError(f"{field_name} must be a datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware UTC")
    if value.utcoffset() != timedelta(0):
        raise ValueError(f"{field_name} must use UTC")
    return value


@dataclass(frozen=True)
class RuntimeInstance:
    """One recorded execution of a Process.

    The operating-system PID is optional and diagnostic only. Runtime identity
    is the immutable run_id, and liveness/single-instance coordination belongs
    outside this data model.
    """

    run_id: str
    process_id: str
    pid: int | None
    state: str
    started_at: datetime
    heartbeat_at: datetime
    stopped_at: datetime | None
    stop_reason: str | None

    def __post_init__(self) -> None:
        if not isinstance(self.run_id, str) or not self.run_id.strip():
            raise ValueError("run_id is required")
        if not isinstance(self.process_id, str) or not self.process_id.strip():
            raise ValueError("process_id is required")
        if self.pid is not None and (
            isinstance(self.pid, bool)
            or not isinstance(self.pid, int)
            or self.pid <= 0
        ):
            raise ValueError("pid must be None or a positive integer")
        if self.state not in RUNTIME_STATES:
            allowed = ", ".join(RUNTIME_STATES)
            raise ValueError(f"unknown runtime state {self.state!r}; expected one of: {allowed}")
        if self.stop_reason is not None and not isinstance(self.stop_reason, str):
            raise TypeError("stop_reason must be a string or None")

        started_at = _require_utc_datetime(self.started_at, "started_at")
        heartbeat_at = _require_utc_datetime(self.heartbeat_at, "heartbeat_at")
        if heartbeat_at < started_at:
            raise ValueError("heartbeat_at must not precede started_at")

        if self.state in ACTIVE_RUNTIME_STATES and self.stopped_at is not None:
            raise ValueError(f"stopped_at must be empty while state is {self.state!r}")
        if self.state in TERMINAL_RUNTIME_STATES:
            if self.stopped_at is None:
                raise ValueError(f"stopped_at is required while state is {self.state!r}")
            stopped_at = _require_utc_datetime(self.stopped_at, "stopped_at")
            if stopped_at < started_at:
                raise ValueError("stopped_at must not precede started_at")
        elif self.stopped_at is not None:
            raise ValueError(f"stopped_at must be empty while state is {self.state!r}")


__all__ = [
    "ACTIVE_RUNTIME_STATES",
    "RUNTIME_NORMAL_EXIT_EVENT",
    "RUNTIME_NORMAL_EXIT_SOURCE_TYPE",
    "RUNTIME_STATES",
    "RUNTIME_STOP_REQUEST_ABANDONED",
    "RUNTIME_STOP_REQUEST_ACCEPTED",
    "RUNTIME_STOP_REQUEST_COMPLETED",
    "RUNTIME_STOP_REQUEST_EVENT_TYPES",
    "RUNTIME_STOP_REQUEST_INPUT_PREFIX",
    "RUNTIME_STOP_REQUEST_KIND",
    "RUNTIME_STOP_REQUEST_PAYLOAD_SCHEMA",
    "RUNTIME_STOP_REQUEST_PRE_EXIT_STATES",
    "RUNTIME_STOP_REQUEST_READ",
    "RUNTIME_STOP_REQUEST_REJECTED",
    "RUNTIME_STOP_REQUEST_STATES",
    "RuntimeInstance",
    "RuntimeStopRequest",
    "TERMINAL_RUNTIME_STATES",
    "runtime_stop_request_input_id",
]
