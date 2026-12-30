"""SQLite persistence for Seed Node G1.

The store is intentionally small and explicit. It owns schema initialization,
schema-version checks, optimistic concurrency for ProcessState, and append-only
history for Relation changes. It never drops or rebuilds an existing database.
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Sequence

from ..cognition import COGNITION_INPUT_OBSERVED_EVENT_TYPE
from ..domain import (
    Event,
    Input,
    Mechanism,
    Memory,
    Process,
    ProcessState,
    Relation,
    RelationChange,
    RelationEndpoint,
    validate_lifecycle_state,
)
from ..domain.runtime import (
    RUNTIME_NORMAL_EXIT_EVENT,
    RUNTIME_NORMAL_EXIT_SOURCE_TYPE,
    RUNTIME_STOP_REQUEST_ABANDONED,
    RUNTIME_STOP_REQUEST_ACCEPTED,
    RUNTIME_STOP_REQUEST_COMPLETED,
    RUNTIME_STOP_REQUEST_EVENT_TYPES,
    RUNTIME_STOP_REQUEST_INPUT_PREFIX,
    RUNTIME_STOP_REQUEST_KIND,
    RUNTIME_STOP_REQUEST_PAYLOAD_SCHEMA,
    RUNTIME_STOP_REQUEST_PRE_EXIT_STATES,
    RUNTIME_STOP_REQUEST_READ,
    RUNTIME_STOP_REQUEST_REJECTED,
    RuntimeInstance,
    RuntimeStopRequest,
    runtime_stop_request_input_id,
)

SCHEMA_VERSION = 2
SCHEMA_FILE = Path(__file__).with_name("schema.sql")
MIGRATIONS_DIR = Path(__file__).with_name("migrations")
MIGRATION_1_TO_2 = MIGRATIONS_DIR / "0002_runtime_instance.sql"
MIGRATIONS = {1: (2, MIGRATION_1_TO_2)}
V1_TABLE_NAMES = (
    "processes",
    "process_states",
    "mechanisms",
    "relations",
    "relation_endpoints",
    "relation_changes",
    "inputs",
    "events",
    "memories",
)
TABLE_NAMES = V1_TABLE_NAMES + ("runtime_instances",)


class StorageError(Exception):
    """Base error for store operations."""


class StorageConnectionError(StorageError):
    """The database connection was invalidated after an unsafe transaction."""


class StorageCommitOutcomeUnknownError(StorageError):
    """COMMIT raised after the transaction was no longer active."""


class NotFoundError(StorageError):
    """A requested record does not exist."""


class StateVersionConflict(StorageError):
    """ProcessState was changed by another writer."""

    def __init__(self, process_id: str, expected_version: int, actual_version: int):
        self.process_id = process_id
        self.expected_version = expected_version
        self.actual_version = actual_version
        super().__init__(
            f"process state version conflict for {process_id}: "
            f"expected {expected_version}, actual {actual_version}"
        )


class StopRequestConflictError(StorageError):
    """A stop request conflicts with an existing record or lifecycle state."""


class ProcessTerminatedError(StorageError):
    """The target Process is terminated and runtime startup is refused."""


class RuntimeStopRequestConflict(StorageError):
    """Stop request lifecycle events or state do not form a legal chain."""


class SchemaError(StorageError):
    """The existing database does not match the expected schema."""


class SchemaVersionError(SchemaError):
    """The existing database uses an unsupported schema version."""

    def __init__(self, version: int):
        self.version = version
        if version == 1:
            detail = (
                "schema version 1 requires an explicit migration to version "
                f"{SCHEMA_VERSION}; run the migrate command"
            )
        else:
            detail = (
                f"unsupported database schema version {version}; "
                f"expected {SCHEMA_VERSION}; refusing to rebuild"
            )
        super().__init__(detail)


@dataclass(frozen=True)
class DatabaseStatus:
    """Read-only summary used by the CLI status command."""

    path: Path
    exists: bool
    schema_version: int | None
    counts: Mapping[str, int]
    runtime_instances: tuple[RuntimeInstance, ...] = ()
    stop_requests: tuple[RuntimeStopRequest, ...] = ()
    process_lifecycles: Mapping[str, str] = field(default_factory=dict)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _format_time(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamps must be timezone-aware UTC values")
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _parse_time(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise StorageError(f"stored timestamp is not timezone-aware: {value!r}")
    return parsed.astimezone(timezone.utc)


def _json_dump(value: Mapping[str, Any]) -> str:
    return json.dumps(dict(value), ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _json_load(value: str) -> dict[str, Any]:
    loaded = json.loads(value)
    if not isinstance(loaded, dict):
        raise StorageError("expected a JSON object")
    return loaded


def _new_id() -> str:
    return str(uuid.uuid4())


class SQLiteStore:
    """Single-process SQLite store with explicit transaction and schema checks."""

    def __init__(self, database: str | Path = ":memory:"):
        self.database = ":memory:" if str(database) == ":memory:" else str(Path(database))
        self._connection: sqlite3.Connection | None = None
        self._savepoint_seq = 0
        self._connection_invalid = False
        self._connection_invalid_reason: str | None = None

    @property
    def connection_invalid(self) -> bool:
        return self._connection_invalid

    @property
    def connection_invalid_reason(self) -> str | None:
        return self._connection_invalid_reason

    def _ensure_connection_usable(self) -> None:
        if self._connection_invalid:
            reason = self._connection_invalid_reason or "transaction state is uncertain"
            raise StorageConnectionError(
                f"database connection is no longer usable: {reason}"
            )

    def _connect(self) -> sqlite3.Connection:
        self._ensure_connection_usable()
        if self._connection is None:
            if self.database == ":memory:":
                connection = sqlite3.connect(":memory:", isolation_level=None)
            else:
                connection = sqlite3.connect(self.database, isolation_level=None)
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute("PRAGMA busy_timeout = 5000")
            self._connection = connection
        return self._connection

    def _require_connection(self) -> sqlite3.Connection:
        self._ensure_connection_usable()
        if self._connection is None:
            raise StorageError("store is not initialized")
        return self._connection

    @staticmethod
    def _user_tables(connection: sqlite3.Connection) -> set[str]:
        rows = connection.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
        ).fetchall()
        return {row["name"] for row in rows}

    @staticmethod
    def _read_schema_version(connection: sqlite3.Connection) -> int:
        return int(connection.execute("PRAGMA user_version").fetchone()[0])

    def _verify_tables(self, connection: sqlite3.Connection) -> None:
        missing = sorted(set(TABLE_NAMES) - self._user_tables(connection))
        if missing:
            raise SchemaError(f"schema version {SCHEMA_VERSION} is missing tables: {', '.join(missing)}")

    def _run_script_and_version(
        self,
        connection: sqlite3.Connection,
        sql: str,
        target_version: int,
    ) -> None:
        """Apply DDL and set user_version inside one explicit transaction."""
        try:
            connection.executescript("BEGIN IMMEDIATE;\n" + sql)
            self._verify_tables(connection)
            connection.execute(f"PRAGMA user_version = {target_version}")
            connection.commit()
        except BaseException:
            if connection.in_transaction:
                connection.rollback()
            raise

    def initialize(self) -> "SQLiteStore":
        """Create the current schema in a new database, or verify an existing one.

        Existing older databases are deliberately not migrated here. Migration
        is an explicit operation through ``migrate``.
        """
        if self.database != ":memory:":
            Path(self.database).parent.mkdir(parents=True, exist_ok=True)
        connection = self._connect()
        version = self._read_schema_version(connection)

        if version == 0:
            existing = self._user_tables(connection)
            if existing:
                raise SchemaError(
                    "existing tables were found without a recognized schema version; "
                    "refusing to rebuild"
                )
            schema = SCHEMA_FILE.read_text(encoding="utf-8")
            migration = MIGRATION_1_TO_2.read_text(encoding="utf-8")
            self._run_script_and_version(
                connection,
                schema + "\n" + migration,
                SCHEMA_VERSION,
            )
            version = self._read_schema_version(connection)

        if version != SCHEMA_VERSION:
            raise SchemaVersionError(version)
        self._verify_tables(connection)
        return self

    def migrate(self) -> int:
        """Explicitly migrate an existing database to the current schema version.

        Only known transitions are applied. New nodes and runtime entry points
        must not call this implicitly; startup should require the current
        version or ask the operator to run it explicitly.
        """
        if self.database != ":memory:" and not Path(self.database).exists():
            raise StorageError("database file does not exist; initialize it first")
        connection = self._connect()
        version = self._read_schema_version(connection)

        if version == SCHEMA_VERSION:
            self._verify_tables(connection)
            return version
        if version == 0:
            raise StorageError("database is not initialized; run init first")
        if version not in MIGRATIONS:
            raise SchemaVersionError(version)

        missing = sorted(set(V1_TABLE_NAMES) - self._user_tables(connection))
        if missing:
            raise SchemaError(
                f"schema version {version} is missing version 1 tables: {', '.join(missing)}"
            )
        if "runtime_instances" in self._user_tables(connection):
            raise SchemaError(
                "schema version 1 already contains runtime_instances; "
                "refusing an inconsistent migration"
            )

        target_version, migration_file = MIGRATIONS[version]
        if target_version != SCHEMA_VERSION:
            raise SchemaError(
                f"migration from version {version} ends at unsupported version {target_version}"
            )
        migration_sql = migration_file.read_text(encoding="utf-8")
        self._run_script_and_version(connection, migration_sql, target_version)
        return self._read_schema_version(connection)

    def open_existing(self) -> "SQLiteStore":
        """Open an existing current-version database without creating or migrating.

        The URI ``mode=rw`` prevents SQLite from creating a missing database.
        This method deliberately does not call ``initialize`` or ``migrate``.
        """
        self._ensure_connection_usable()
        if self.database == ":memory:":
            raise StorageError("open_existing requires an existing file database")
        if self._connection is not None:
            raise StorageError("store already has an open connection")
        path = Path(self.database)
        if not path.is_file():
            raise StorageError(
                "database file does not exist; open_existing never creates a database"
            )
        uri = path.resolve().as_uri() + "?mode=rw"
        connection = sqlite3.connect(uri, uri=True, isolation_level=None)
        try:
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute("PRAGMA busy_timeout = 5000")
            self._connection = connection
            version = self._read_schema_version(connection)
            if version != SCHEMA_VERSION:
                raise SchemaVersionError(version)
            self._verify_tables(connection)
        except BaseException:
            if self._connection is connection:
                self._connection = None
            if connection.in_transaction:
                connection.rollback()
            connection.close()
            raise
        return self

    def _invalidate_connection(self, reason: str) -> None:
        self._connection_invalid = True
        self._connection_invalid_reason = reason
        connection = self._connection
        self._connection = None
        if connection is not None:
            try:
                connection.close()
            except BaseException:
                pass

    def _rollback_outer_or_invalidate(
        self,
        connection: sqlite3.Connection,
        original_error: BaseException,
        reason: str,
    ) -> None:
        try:
            if connection.in_transaction:
                connection.rollback()
            if connection.in_transaction:
                raise RuntimeError("connection remained in a transaction after rollback")
        except BaseException:
            self._invalidate_connection(reason)
            raise StorageConnectionError(
                f"database connection invalidated: {reason}"
            ) from original_error

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Use an outer transaction, or a nested savepoint inside one."""
        connection = self._require_connection()
        if not connection.in_transaction:
            connection.execute("BEGIN IMMEDIATE")
            try:
                yield connection
            except BaseException as transaction_error:
                self._rollback_outer_or_invalidate(
                    connection,
                    transaction_error,
                    "rollback failed after transaction failure",
                )
                raise
            else:
                try:
                    if connection.in_transaction:
                        connection.commit()
                except BaseException as commit_error:
                    try:
                        still_in_transaction = connection.in_transaction
                    except BaseException:
                        self._invalidate_connection(
                            "connection state unreadable after commit failure"
                        )
                        raise StorageConnectionError(
                            "database connection invalidated after commit failure"
                        ) from commit_error
                    if still_in_transaction:
                        self._rollback_outer_or_invalidate(
                            connection,
                            commit_error,
                            "rollback failed after commit failure",
                        )
                        raise
                    raise StorageCommitOutcomeUnknownError(
                        "commit raised after the transaction was no longer active; "
                        "commit outcome is unknown"
                    ) from commit_error
        else:
            self._savepoint_seq += 1
            name = f"seednode_sp_{self._savepoint_seq}"
            connection.execute(f"SAVEPOINT {name}")
            try:
                yield connection
            except BaseException:
                if connection.in_transaction:
                    connection.execute(f"ROLLBACK TO SAVEPOINT {name}")
                    connection.execute(f"RELEASE SAVEPOINT {name}")
                raise
            else:
                connection.execute(f"RELEASE SAVEPOINT {name}")

    def close(self) -> None:
        if self._connection is not None:
            if self._connection.in_transaction:
                self._connection.rollback()
            self._connection.close()
            self._connection = None

    def __enter__(self) -> "SQLiteStore":
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()

    @property
    def schema_version(self) -> int:
        return self._read_schema_version(self._require_connection())

    def table_counts(self) -> dict[str, int]:
        connection = self._require_connection()
        return {
            table: int(connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])
            for table in TABLE_NAMES
        }

    # Process ---------------------------------------------------------------
    @staticmethod
    def _row_to_process(row: sqlite3.Row) -> Process:
        return Process(
            id=row["id"],
            name=row["name"],
            lifecycle_state=row["lifecycle_state"],
            created_at=_parse_time(row["created_at"]),
            updated_at=_parse_time(row["updated_at"]),
        )

    def create_process(
        self, name: str, state: Mapping[str, Any] | None = None
    ) -> Process:
        name = name.strip()
        if not name:
            raise ValueError("process name is required")
        validate_lifecycle_state("created")
        now = _utc_now()
        process_id = _new_id()
        initial_state = {} if state is None else dict(state)
        with self.transaction() as connection:
            connection.execute(
                "INSERT INTO processes (id, name, lifecycle_state, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (process_id, name, "created", _format_time(now), _format_time(now)),
            )
            connection.execute(
                "INSERT INTO process_states (process_id, state_json, version, updated_at) "
                "VALUES (?, ?, ?, ?)",
                (process_id, _json_dump(initial_state), 0, _format_time(now)),
            )
        return Process(
            id=process_id,
            name=name,
            lifecycle_state="created",
            created_at=now,
            updated_at=now,
        )

    def get_process(self, process_id: str) -> Process | None:
        row = self._require_connection().execute(
            "SELECT * FROM processes WHERE id = ?", (process_id,)
        ).fetchone()
        return None if row is None else self._row_to_process(row)

    def list_processes(self) -> list[Process]:
        rows = self._require_connection().execute(
            "SELECT * FROM processes ORDER BY created_at, id"
        ).fetchall()
        return [self._row_to_process(row) for row in rows]

    def set_process_lifecycle(self, process_id: str, lifecycle_state: str) -> Process:
        validate_lifecycle_state(lifecycle_state)
        now = _utc_now()
        with self.transaction() as connection:
            cursor = connection.execute(
                "UPDATE processes SET lifecycle_state = ?, updated_at = ? WHERE id = ?",
                (lifecycle_state, _format_time(now), process_id),
            )
            if cursor.rowcount != 1:
                raise NotFoundError(f"process not found: {process_id}")
            row = connection.execute(
                "SELECT * FROM processes WHERE id = ?", (process_id,)
            ).fetchone()
        return self._row_to_process(row)

    def get_process_state(self, process_id: str) -> ProcessState | None:
        row = self._require_connection().execute(
            "SELECT * FROM process_states WHERE process_id = ?", (process_id,)
        ).fetchone()
        return None if row is None else self._row_to_process_state(row)

    @staticmethod
    def _row_to_process_state(row: sqlite3.Row) -> ProcessState:
        return ProcessState(
            process_id=row["process_id"],
            state=_json_load(row["state_json"]),
            version=int(row["version"]),
            updated_at=_parse_time(row["updated_at"]),
        )

    def update_process_state(
        self, process_id: str, state: Mapping[str, Any], expected_version: int
    ) -> ProcessState:
        if expected_version < 0:
            raise ValueError("expected_version must be non-negative")
        now = _utc_now()
        serialized = _json_dump(dict(state))
        with self.transaction() as connection:
            row = connection.execute(
                "SELECT version FROM process_states WHERE process_id = ?", (process_id,)
            ).fetchone()
            if row is None:
                raise NotFoundError(f"process state not found: {process_id}")
            actual_version = int(row["version"])
            if actual_version != expected_version:
                raise StateVersionConflict(process_id, expected_version, actual_version)
            new_version = actual_version + 1
            cursor = connection.execute(
                "UPDATE process_states SET state_json = ?, version = ?, updated_at = ? "
                "WHERE process_id = ? AND version = ?",
                (
                    serialized,
                    new_version,
                    _format_time(now),
                    process_id,
                    actual_version,
                ),
            )
            if cursor.rowcount != 1:
                raise StateVersionConflict(process_id, expected_version, actual_version)
        return ProcessState(
            process_id=process_id,
            state=dict(state),
            version=new_version,
            updated_at=now,
        )

    # RuntimeInstance -------------------------------------------------------
    @staticmethod
    def _row_to_runtime_instance(row: sqlite3.Row) -> RuntimeInstance:
        return RuntimeInstance(
            run_id=row["run_id"],
            process_id=row["process_id"],
            pid=row["pid"],
            state=row["state"],
            started_at=_parse_time(row["started_at"]),
            heartbeat_at=_parse_time(row["heartbeat_at"]),
            stopped_at=None if row["stopped_at"] is None else _parse_time(row["stopped_at"]),
            stop_reason=row["stop_reason"],
        )

    @staticmethod
    def _insert_runtime_instance(
        connection: sqlite3.Connection,
        instance: RuntimeInstance,
    ) -> None:
        connection.execute(
            "INSERT INTO runtime_instances (run_id, process_id, pid, state, "
            "started_at, heartbeat_at, stopped_at, stop_reason) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                instance.run_id,
                instance.process_id,
                instance.pid,
                instance.state,
                _format_time(instance.started_at),
                _format_time(instance.heartbeat_at),
                None if instance.stopped_at is None else _format_time(instance.stopped_at),
                instance.stop_reason,
            ),
        )

    def add_runtime_instance(self, instance: RuntimeInstance) -> RuntimeInstance:
        """Persist a validated runtime-instance record."""
        if not isinstance(instance, RuntimeInstance):
            raise TypeError("instance must be a RuntimeInstance")
        with self.transaction() as connection:
            self._require_process(connection, instance.process_id)
            self._insert_runtime_instance(connection, instance)
        return instance

    @staticmethod
    def _stop_request_has_any_event(
        connection: sqlite3.Connection,
        request_id: str,
        *,
        allowed_event_ids: Iterable[str] = (),
    ) -> bool:
        allowed = set(allowed_event_ids)
        rows = connection.execute(
            "SELECT id FROM events WHERE input_id = ?",
            (request_id,),
        ).fetchall()
        return any(row["id"] not in allowed for row in rows)

    @staticmethod
    def _is_runtime_lifecycle_event_type(event_type: str) -> bool:
        return (
            event_type in RUNTIME_STOP_REQUEST_EVENT_TYPES
            or event_type == RUNTIME_NORMAL_EXIT_EVENT
            or event_type.startswith("runtime.")
        )

    @classmethod
    def _stop_request_has_run_lifecycle_event(
        cls,
        connection: sqlite3.Connection,
        process_id: str,
        run_id: str,
        request_id: str,
        *,
        allowed_event_ids: Iterable[str] = (),
    ) -> bool:
        allowed = set(allowed_event_ids)
        if cls._stop_request_has_any_event(
            connection,
            request_id,
            allowed_event_ids=allowed,
        ):
            return True
        rows = connection.execute(
            "SELECT * FROM events WHERE process_id = ?",
            (process_id,),
        ).fetchall()
        for row in rows:
            if row["id"] in allowed:
                continue
            if row["caused_by_event_id"] in allowed:
                return True
            if row["input_id"] == request_id:
                return True
            try:
                event = SQLiteStore._row_to_event(row)
            except Exception:
                if cls._is_runtime_lifecycle_event_type(row["type"]):
                    return True
                continue
            payload = event.payload if isinstance(event.payload, Mapping) else None
            event_run_id = payload.get("run_id") if payload is not None else None
            if event_run_id == run_id:
                return True
            if event_run_id is None and cls._is_runtime_lifecycle_event_type(event.type):
                return True
        return False

    @staticmethod
    def _content_rejection_is_isolated(view: RuntimeStopRequest) -> bool:
        return (
            view.content_error is not None
            and view.state == "conflict"
            and set(view.conflict_reasons) == {"invalid_stop_request_content"}
        )

    def _append_stop_request_abandoned(
        self,
        view: RuntimeStopRequest,
        *,
        trigger: str,
        cause_event_id: str | None,
    ) -> Event:
        if view.abandoned_event_id is not None:
            raise RuntimeStopRequestConflict(
                f"stop request already abandoned: {view.request_id}"
            )
        if view.payload_unreadable or view.state == "conflict":
            raise RuntimeStopRequestConflict(
                "cannot write abandoned for an invalid stop request chain"
            )
        return self.append_event(
            view.process_id,
            RUNTIME_STOP_REQUEST_ABANDONED,
            {
                "schema": RUNTIME_STOP_REQUEST_PAYLOAD_SCHEMA,
                "run_id": view.run_id,
                "trigger": trigger,
            },
            source_type=RUNTIME_NORMAL_EXIT_SOURCE_TYPE,
            source_id=view.run_id,
            input_id=view.request_id,
            caused_by_event_id=cause_event_id,
        )

    def _recover_active_runtime_for_start(
        self,
        connection: sqlite3.Connection,
        process_id: str,
        now: datetime,
    ) -> None:
        rows = connection.execute(
            "SELECT * FROM runtime_instances WHERE process_id = ? "
            "AND state IN ('running', 'stopping') "
            "ORDER BY started_at, run_id",
            (process_id,),
        ).fetchall()
        for row in rows:
            old = self._row_to_runtime_instance(row)
            view = self._get_stop_request_view_from_connection(connection, old.run_id)
            allowed_event_ids: set[str] = set()
            if view is not None:
                if view.payload_unreadable:
                    raise RuntimeStopRequestConflict(
                        f"old runtime {old.run_id} stop request payload is unreadable"
                    )
                if view.content_error is not None and view.state != "rejected":
                    raise RuntimeStopRequestConflict(
                        f"old runtime {old.run_id} stop request content is invalid"
                    )
                if view.state == "conflict":
                    raise RuntimeStopRequestConflict(
                        f"old runtime {old.run_id} stop request conflict: "
                        + ", ".join(view.conflict_reasons)
                    )
                if view.state in ("completed", "abandoned"):
                    raise RuntimeStopRequestConflict(
                        f"old runtime {old.run_id} stop request is already {view.state}"
                    )
                allowed_event_ids = {
                    event_id
                    for event_id in (
                        view.read_event_id,
                        view.accepted_event_id,
                        view.completed_event_id,
                        view.rejected_event_id,
                        view.abandoned_event_id,
                        view.normal_exit_event_id,
                    )
                    if event_id is not None
                }
            if self._stop_request_has_run_lifecycle_event(
                connection,
                process_id,
                old.run_id,
                runtime_stop_request_input_id(old.run_id),
                allowed_event_ids=allowed_event_ids,
            ):
                raise RuntimeStopRequestConflict(
                    f"old runtime {old.run_id} has additional run lifecycle events"
                )
            if view is not None and view.state in ("submitted", "read", "accepted"):
                cause_id = (
                    view.accepted_event_id
                    if view.state == "accepted"
                    else view.read_event_id
                    if view.state == "read"
                    else None
                )
                self._append_stop_request_abandoned(
                    view,
                    trigger="runtime_recovery",
                    cause_event_id=cause_id,
                )
            connection.execute(
                "UPDATE runtime_instances SET state = 'lost', stopped_at = ?, "
                "stop_reason = 'stale_runtime_instance' "
                "WHERE run_id = ? AND state IN ('running', 'stopping')",
                (_format_time(now), old.run_id),
            )

    def start_runtime_instance(
        self,
        process_id: str,
        pid: int | None,
    ) -> RuntimeInstance:
        """Recover active instances; create a new one unless Process is terminated.

        The caller must hold the single-runtime Windows file lock. The stale
        transition, abandoned stop requests and new instance share one
        transaction. For a terminated Process, cleanup commits and then startup
        is refused without creating a new RuntimeInstance.
        """
        terminated = False
        instance: RuntimeInstance | None = None
        with self.transaction() as connection:
            process_row = connection.execute(
                "SELECT * FROM processes WHERE id = ?", (process_id,)
            ).fetchone()
            if process_row is None:
                raise NotFoundError(f"process not found: {process_id}")
            now = _utc_now()
            self._recover_active_runtime_for_start(connection, process_id, now)
            if process_row["lifecycle_state"] == "terminated":
                terminated = True
            else:
                instance = RuntimeInstance(
                    run_id=_new_id(),
                    process_id=process_id,
                    pid=pid,
                    state="running",
                    started_at=now,
                    heartbeat_at=now,
                    stopped_at=None,
                    stop_reason=None,
                )
                self._insert_runtime_instance(connection, instance)
        if terminated:
            raise ProcessTerminatedError(
                f"process is terminated; runtime startup refused: {process_id}"
            )
        if instance is None:
            raise StorageError("runtime instance was not created")
        return instance

    def update_runtime_heartbeat(
        self,
        run_id: str,
        heartbeat_at: datetime,
    ) -> RuntimeInstance:
        """Update heartbeat_at for the current running runtime instance only."""
        with self.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM runtime_instances WHERE run_id = ?", (run_id,)
            ).fetchone()
            if row is None:
                raise NotFoundError(f"runtime instance not found: {run_id}")
            current = self._row_to_runtime_instance(row)
            if current.state != "running":
                raise StorageError(
                    f"runtime instance {run_id} is not running (state={current.state})"
                )
            updated = RuntimeInstance(
                run_id=current.run_id,
                process_id=current.process_id,
                pid=current.pid,
                state=current.state,
                started_at=current.started_at,
                heartbeat_at=heartbeat_at,
                stopped_at=current.stopped_at,
                stop_reason=current.stop_reason,
            )
            connection.execute(
                "UPDATE runtime_instances SET heartbeat_at = ? "
                "WHERE run_id = ? AND state = 'running'",
                (_format_time(updated.heartbeat_at), run_id),
            )
        return updated

    def finish_runtime_instance(
        self,
        run_id: str,
        state: str = "stopped",
        stop_reason: str | None = None,
    ) -> RuntimeInstance:
        """Mark the current active instance stopped on a normal exit.

        Only ``stopped`` is supported. Normal Ctrl+C records the
        ``runtime.instance.normal_exit`` event and, when needed, an
        ``abandoned`` event in the same transaction.
        """
        if state != "stopped":
            raise ValueError("finish_runtime_instance only supports state='stopped'")
        with self.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM runtime_instances WHERE run_id = ?", (run_id,)
            ).fetchone()
            if row is None:
                raise NotFoundError(f"runtime instance not found: {run_id}")
            current = self._row_to_runtime_instance(row)
            if current.state not in ("running", "stopping"):
                raise StorageError(
                    f"runtime instance {run_id} is not active (state={current.state})"
                )
            now = _utc_now()
            normal_state = "none"

            if stop_reason == "normal_exit":
                request_id = runtime_stop_request_input_id(run_id)
                input_row = connection.execute(
                    "SELECT * FROM inputs WHERE id = ?", (request_id,)
                ).fetchone()
                request_view: RuntimeStopRequest | None = None
                if input_row is not None:
                    request_view = self._build_runtime_stop_request_view(
                        connection, run_id, input_row
                    )
                    if request_view.payload_unreadable:
                        raise RuntimeStopRequestConflict(
                            "stop request payload is unreadable during normal exit"
                        )
                    if request_view.state == "conflict":
                        if (
                            self._content_rejection_is_isolated(request_view)
                            and not self._stop_request_has_run_lifecycle_event(
                                connection,
                                request_view.process_id,
                                request_view.run_id,
                                request_view.request_id,
                            )
                        ):
                            self.append_event(
                                request_view.process_id,
                                RUNTIME_STOP_REQUEST_REJECTED,
                                {
                                    "schema": RUNTIME_STOP_REQUEST_PAYLOAD_SCHEMA,
                                    "run_id": run_id,
                                    "reason": request_view.content_error,
                                },
                                source_type=RUNTIME_NORMAL_EXIT_SOURCE_TYPE,
                                source_id=run_id,
                                input_id=request_view.request_id,
                                caused_by_event_id=None,
                            )
                            request_view = self._build_runtime_stop_request_view(
                                connection, run_id, input_row
                            )
                        else:
                            raise RuntimeStopRequestConflict(
                                "stop request conflict during normal exit: "
                                + ", ".join(request_view.conflict_reasons)
                            )
                    if request_view.state == "rejected":
                        if request_view.rejected_event_id is None:
                            raise RuntimeStopRequestConflict(
                                "rejected stop request event is missing"
                            )
                        if self._stop_request_has_run_lifecycle_event(
                            connection,
                            request_view.process_id,
                            request_view.run_id,
                            request_view.request_id,
                            allowed_event_ids={request_view.rejected_event_id},
                        ):
                            raise RuntimeStopRequestConflict(
                                "rejected stop request has additional lifecycle events"
                            )
                        normal_state = "rejected"
                    elif request_view.state in ("submitted", "read", "accepted"):
                        normal_state = request_view.state
                    else:
                        raise RuntimeStopRequestConflict(
                            "normal exit cannot preserve stop request state "
                            f"{request_view.state!r}"
                        )

                normal_payload = {
                    "schema": RUNTIME_STOP_REQUEST_PAYLOAD_SCHEMA,
                    "run_id": run_id,
                    "stop_reason": "normal_exit",
                    "stopped_at": _format_time(now),
                    "stop_request_id": request_view.request_id
                    if request_view is not None
                    else None,
                    "stop_request_state": normal_state,
                }
                normal_event = self.append_event(
                    current.process_id,
                    RUNTIME_NORMAL_EXIT_EVENT,
                    normal_payload,
                    source_type=RUNTIME_NORMAL_EXIT_SOURCE_TYPE,
                    source_id=run_id,
                    input_id=request_view.request_id
                    if request_view is not None
                    else None,
                    caused_by_event_id=None,
                )
                if request_view is not None and request_view.state in (
                    "submitted",
                    "read",
                    "accepted",
                ):
                    self._append_stop_request_abandoned(
                        request_view,
                        trigger="normal_exit",
                        cause_event_id=normal_event.id,
                    )

            finished = RuntimeInstance(
                run_id=current.run_id,
                process_id=current.process_id,
                pid=current.pid,
                state="stopped",
                started_at=current.started_at,
                heartbeat_at=current.heartbeat_at,
                stopped_at=now,
                stop_reason=stop_reason,
            )
            cursor = connection.execute(
                "UPDATE runtime_instances SET state = ?, stopped_at = ?, stop_reason = ? "
                "WHERE run_id = ? AND state IN ('running', 'stopping')",
                (
                    finished.state,
                    _format_time(finished.stopped_at),
                    finished.stop_reason,
                    finished.run_id,
                ),
            )
            if cursor.rowcount != 1:
                raise StorageError(
                    f"runtime instance {run_id} was not active at final update"
                )
        return finished

    def get_runtime_instance(self, run_id: str) -> RuntimeInstance | None:
        row = self._require_connection().execute(
            "SELECT * FROM runtime_instances WHERE run_id = ?", (run_id,)
        ).fetchone()
        return None if row is None else self._row_to_runtime_instance(row)

    def list_runtime_instances(self, process_id: str) -> list[RuntimeInstance]:
        rows = self._require_connection().execute(
            "SELECT * FROM runtime_instances WHERE process_id = ? ORDER BY started_at, run_id",
            (process_id,),
        ).fetchall()
        return [self._row_to_runtime_instance(row) for row in rows]

    # Mechanism -------------------------------------------------------------
    @staticmethod
    def _row_to_mechanism(row: sqlite3.Row) -> Mechanism:
        return Mechanism(
            id=row["id"],
            process_id=row["process_id"],
            name=row["name"],
            kind=row["kind"],
            version=row["version"],
            config=_json_load(row["config_json"]),
            status=row["status"],
            created_at=_parse_time(row["created_at"]),
            updated_at=_parse_time(row["updated_at"]),
        )

    def add_mechanism(
        self,
        process_id: str,
        name: str,
        kind: str,
        version: str = "1",
        config: Mapping[str, Any] | None = None,
        status: str = "active",
    ) -> Mechanism:
        if not name.strip() or not kind.strip():
            raise ValueError("mechanism name and kind are required")
        mechanism_id = _new_id()
        now = _utc_now()
        config_data = {} if config is None else dict(config)
        with self.transaction() as connection:
            self._require_process(connection, process_id)
            connection.execute(
                "INSERT INTO mechanisms (id, process_id, name, kind, version, config_json, "
                "status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    mechanism_id,
                    process_id,
                    name,
                    kind,
                    version,
                    _json_dump(config_data),
                    status,
                    _format_time(now),
                    _format_time(now),
                ),
            )
        return Mechanism(
            id=mechanism_id,
            process_id=process_id,
            name=name,
            kind=kind,
            version=version,
            config=config_data,
            status=status,
            created_at=now,
            updated_at=now,
        )

    def get_mechanism(self, mechanism_id: str) -> Mechanism | None:
        row = self._require_connection().execute(
            "SELECT * FROM mechanisms WHERE id = ?", (mechanism_id,)
        ).fetchone()
        return None if row is None else self._row_to_mechanism(row)

    def list_mechanisms(self, process_id: str) -> list[Mechanism]:
        rows = self._require_connection().execute(
            "SELECT * FROM mechanisms WHERE process_id = ? ORDER BY created_at, id",
            (process_id,),
        ).fetchall()
        return [self._row_to_mechanism(row) for row in rows]

    # Relation --------------------------------------------------------------
    @staticmethod
    def _row_to_relation(row: sqlite3.Row) -> Relation:
        return Relation(
            id=row["id"],
            process_id=row["process_id"],
            kind=row["kind"],
            attributes=_json_load(row["attributes_json"]),
            status=row["status"],
            created_at=_parse_time(row["created_at"]),
            updated_at=_parse_time(row["updated_at"]),
        )

    @staticmethod
    def _row_to_endpoint(row: sqlite3.Row) -> RelationEndpoint:
        return RelationEndpoint(
            id=row["id"],
            relation_id=row["relation_id"],
            mechanism_id=row["mechanism_id"],
            role=row["role"],
            active=bool(row["active"]),
            created_at=_parse_time(row["created_at"]),
            removed_at=None if row["removed_at"] is None else _parse_time(row["removed_at"]),
        )

    @staticmethod
    def _row_to_relation_change(row: sqlite3.Row) -> RelationChange:
        return RelationChange(
            id=row["id"],
            relation_id=row["relation_id"],
            change_type=row["change_type"],
            payload=_json_load(row["payload_json"]),
            created_at=_parse_time(row["created_at"]),
            event_id=row["event_id"],
        )

    @staticmethod
    def _require_process(connection: sqlite3.Connection, process_id: str) -> None:
        row = connection.execute(
            "SELECT 1 FROM processes WHERE id = ?", (process_id,)
        ).fetchone()
        if row is None:
            raise NotFoundError(f"process not found: {process_id}")

    @staticmethod
    def _require_mechanism_in_process(
        connection: sqlite3.Connection, mechanism_id: str, process_id: str
    ) -> None:
        row = connection.execute(
            "SELECT process_id FROM mechanisms WHERE id = ?", (mechanism_id,)
        ).fetchone()
        if row is None:
            raise NotFoundError(f"mechanism not found: {mechanism_id}")
        if row["process_id"] != process_id:
            raise StorageError(
                f"mechanism {mechanism_id} does not belong to process {process_id}"
            )

    @staticmethod
    def _normalized_endpoints(
        endpoints: Iterable[tuple[str, str]],
    ) -> list[tuple[str, str]]:
        normalized = [(str(mechanism_id), str(role)) for mechanism_id, role in endpoints]
        if not normalized:
            raise ValueError("a relation requires at least one endpoint")
        if any(not mechanism_id or not role for mechanism_id, role in normalized):
            raise ValueError("endpoint mechanism and role are required")
        if len(set(normalized)) != len(normalized):
            raise ValueError("duplicate relation endpoint")
        return normalized

    @staticmethod
    def _insert_relation_change(
        connection: sqlite3.Connection,
        relation_id: str,
        change_type: str,
        payload: Mapping[str, Any],
        occurred_at: datetime,
        event_id: str | None = None,
    ) -> RelationChange:
        change_id = _new_id()
        connection.execute(
            "INSERT INTO relation_changes (id, relation_id, change_type, payload_json, "
            "created_at, event_id) VALUES (?, ?, ?, ?, ?, ?)",
            (
                change_id,
                relation_id,
                change_type,
                _json_dump(payload),
                _format_time(occurred_at),
                event_id,
            ),
        )
        return RelationChange(
            id=change_id,
            relation_id=relation_id,
            change_type=change_type,
            payload=dict(payload),
            created_at=occurred_at,
            event_id=event_id,
        )

    def create_relation(
        self,
        process_id: str,
        kind: str,
        endpoints: Sequence[tuple[str, str]],
        attributes: Mapping[str, Any] | None = None,
        status: str = "active",
    ) -> Relation:
        if not kind.strip():
            raise ValueError("relation kind is required")
        normalized = self._normalized_endpoints(endpoints)
        attributes_data = {} if attributes is None else dict(attributes)
        relation_id = _new_id()
        now = _utc_now()
        with self.transaction() as connection:
            self._require_process(connection, process_id)
            for mechanism_id, _role in normalized:
                self._require_mechanism_in_process(connection, mechanism_id, process_id)
            connection.execute(
                "INSERT INTO relations (id, process_id, kind, attributes_json, status, "
                "created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    relation_id,
                    process_id,
                    kind,
                    _json_dump(attributes_data),
                    status,
                    _format_time(now),
                    _format_time(now),
                ),
            )
            for mechanism_id, role in normalized:
                connection.execute(
                    "INSERT INTO relation_endpoints (id, relation_id, mechanism_id, role, "
                    "active, created_at, removed_at) VALUES (?, ?, ?, ?, 1, ?, NULL)",
                    (
                        _new_id(),
                        relation_id,
                        mechanism_id,
                        role,
                        _format_time(now),
                    ),
                )
            self._insert_relation_change(
                connection,
                relation_id,
                "created",
                {
                    "kind": kind,
                    "attributes": attributes_data,
                    "status": status,
                    "endpoints": [
                        {"mechanism_id": mechanism_id, "role": role}
                        for mechanism_id, role in normalized
                    ],
                },
                now,
            )
        return Relation(
            id=relation_id,
            process_id=process_id,
            kind=kind,
            attributes=attributes_data,
            status=status,
            created_at=now,
            updated_at=now,
        )

    def get_relation(self, relation_id: str) -> Relation | None:
        row = self._require_connection().execute(
            "SELECT * FROM relations WHERE id = ?", (relation_id,)
        ).fetchone()
        return None if row is None else self._row_to_relation(row)

    def list_relations(self, process_id: str) -> list[Relation]:
        rows = self._require_connection().execute(
            "SELECT * FROM relations WHERE process_id = ? ORDER BY created_at, id",
            (process_id,),
        ).fetchall()
        return [self._row_to_relation(row) for row in rows]

    def get_relation_endpoint(self, endpoint_id: str) -> RelationEndpoint | None:
        row = self._require_connection().execute(
            "SELECT * FROM relation_endpoints WHERE id = ?", (endpoint_id,)
        ).fetchone()
        return None if row is None else self._row_to_endpoint(row)

    def list_relation_endpoints(
        self, relation_id: str, include_inactive: bool = False
    ) -> list[RelationEndpoint]:
        query = "SELECT * FROM relation_endpoints WHERE relation_id = ?"
        params: tuple[Any, ...] = (relation_id,)
        if not include_inactive:
            query += " AND active = 1"
        query += " ORDER BY created_at, id"
        rows = self._require_connection().execute(query, params).fetchall()
        return [self._row_to_endpoint(row) for row in rows]

    def list_relation_changes(self, relation_id: str) -> list[RelationChange]:
        rows = self._require_connection().execute(
            "SELECT * FROM relation_changes WHERE relation_id = ? ORDER BY rowid",
            (relation_id,),
        ).fetchall()
        return [self._row_to_relation_change(row) for row in rows]

    def update_relation_attributes(
        self, relation_id: str, attributes: Mapping[str, Any]
    ) -> Relation:
        now = _utc_now()
        new_attributes = dict(attributes)
        with self.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM relations WHERE id = ?", (relation_id,)
            ).fetchone()
            if row is None:
                raise NotFoundError(f"relation not found: {relation_id}")
            old = self._row_to_relation(row)
            connection.execute(
                "UPDATE relations SET attributes_json = ?, updated_at = ? WHERE id = ?",
                (_json_dump(new_attributes), _format_time(now), relation_id),
            )
            self._insert_relation_change(
                connection,
                relation_id,
                "attributes_updated",
                {"before": dict(old.attributes), "after": new_attributes},
                now,
            )
            updated_row = connection.execute(
                "SELECT * FROM relations WHERE id = ?", (relation_id,)
            ).fetchone()
        return self._row_to_relation(updated_row)

    def set_relation_status(self, relation_id: str, status: str) -> Relation:
        now = _utc_now()
        with self.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM relations WHERE id = ?", (relation_id,)
            ).fetchone()
            if row is None:
                raise NotFoundError(f"relation not found: {relation_id}")
            old = self._row_to_relation(row)
            connection.execute(
                "UPDATE relations SET status = ?, updated_at = ? WHERE id = ?",
                (status, _format_time(now), relation_id),
            )
            self._insert_relation_change(
                connection,
                relation_id,
                "status_changed",
                {"before": old.status, "after": status},
                now,
            )
            updated_row = connection.execute(
                "SELECT * FROM relations WHERE id = ?", (relation_id,)
            ).fetchone()
        return self._row_to_relation(updated_row)

    def add_relation_endpoint(
        self, relation_id: str, mechanism_id: str, role: str
    ) -> RelationEndpoint:
        if not role:
            raise ValueError("endpoint role is required")
        endpoint_id = _new_id()
        now = _utc_now()
        with self.transaction() as connection:
            relation_row = connection.execute(
                "SELECT process_id FROM relations WHERE id = ?", (relation_id,)
            ).fetchone()
            if relation_row is None:
                raise NotFoundError(f"relation not found: {relation_id}")
            self._require_mechanism_in_process(
                connection, mechanism_id, relation_row["process_id"]
            )
            connection.execute(
                "INSERT INTO relation_endpoints (id, relation_id, mechanism_id, role, "
                "active, created_at, removed_at) VALUES (?, ?, ?, ?, 1, ?, NULL)",
                (
                    endpoint_id,
                    relation_id,
                    mechanism_id,
                    role,
                    _format_time(now),
                ),
            )
            self._insert_relation_change(
                connection,
                relation_id,
                "endpoint_added",
                {
                    "endpoint_id": endpoint_id,
                    "mechanism_id": mechanism_id,
                    "role": role,
                },
                now,
            )
        return RelationEndpoint(
            id=endpoint_id,
            relation_id=relation_id,
            mechanism_id=mechanism_id,
            role=role,
            active=True,
            created_at=now,
            removed_at=None,
        )

    def deactivate_relation_endpoint(self, endpoint_id: str) -> RelationEndpoint:
        now = _utc_now()
        with self.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM relation_endpoints WHERE id = ?", (endpoint_id,)
            ).fetchone()
            if row is None:
                raise NotFoundError(f"relation endpoint not found: {endpoint_id}")
            endpoint = self._row_to_endpoint(row)
            if not endpoint.active:
                raise StorageError(f"relation endpoint is already inactive: {endpoint_id}")
            connection.execute(
                "UPDATE relation_endpoints SET active = 0, removed_at = ? WHERE id = ?",
                (_format_time(now), endpoint_id),
            )
            self._insert_relation_change(
                connection,
                endpoint.relation_id,
                "endpoint_removed",
                {
                    "endpoint_id": endpoint.id,
                    "mechanism_id": endpoint.mechanism_id,
                    "role": endpoint.role,
                },
                now,
            )
        return RelationEndpoint(
            id=endpoint.id,
            relation_id=endpoint.relation_id,
            mechanism_id=endpoint.mechanism_id,
            role=endpoint.role,
            active=False,
            created_at=endpoint.created_at,
            removed_at=now,
        )

    # Input -----------------------------------------------------------------
    @staticmethod
    def _row_to_input(row: sqlite3.Row) -> Input:
        return Input(
            id=row["id"],
            process_id=row["process_id"],
            kind=row["kind"],
            payload=_json_load(row["payload_json"]),
            source_type=row["source_type"],
            source_id=row["source_id"],
            received_at=_parse_time(row["received_at"]),
        )

    def add_input(
        self,
        process_id: str,
        kind: str,
        payload: Mapping[str, Any] | None = None,
        source_type: str | None = None,
        source_id: str | None = None,
    ) -> Input:
        if not kind.strip():
            raise ValueError("input kind is required")
        input_id = _new_id()
        now = _utc_now()
        payload_data = {} if payload is None else dict(payload)
        with self.transaction() as connection:
            self._require_process(connection, process_id)
            connection.execute(
                "INSERT INTO inputs (id, process_id, kind, payload_json, source_type, "
                "source_id, received_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    input_id,
                    process_id,
                    kind,
                    _json_dump(payload_data),
                    source_type,
                    source_id,
                    _format_time(now),
                ),
            )
        return Input(
            id=input_id,
            process_id=process_id,
            kind=kind,
            payload=payload_data,
            source_type=source_type,
            source_id=source_id,
            received_at=now,
        )

    def get_input(self, input_id: str) -> Input | None:
        row = self._require_connection().execute(
            "SELECT * FROM inputs WHERE id = ?", (input_id,)
        ).fetchone()
        return None if row is None else self._row_to_input(row)

    def list_inputs(self, process_id: str) -> list[Input]:
        rows = self._require_connection().execute(
            "SELECT * FROM inputs WHERE process_id = ? ORDER BY received_at, id",
            (process_id,),
        ).fetchall()
        return [self._row_to_input(row) for row in rows]

    def list_pending_cognition_inputs(
        self,
        process_id: str,
        run_id: str,
    ) -> list[Input]:
        if not run_id.strip():
            raise ValueError("run_id is required")
        rows = self._require_connection().execute(
            "SELECT i.* FROM inputs AS i "
            "WHERE i.process_id = ? "
            "AND i.kind NOT LIKE 'runtime.%' "
            "AND i.id NOT LIKE ? "
            "AND i.id <> ? "
            "AND NOT EXISTS ("
            "SELECT 1 FROM events AS e "
            "WHERE e.input_id = i.id AND e.type = ?"
            ") "
            "ORDER BY i.received_at, i.id",
            (
                process_id,
                f"{RUNTIME_STOP_REQUEST_INPUT_PREFIX}%",
                runtime_stop_request_input_id(run_id),
                COGNITION_INPUT_OBSERVED_EVENT_TYPE,
            ),
        ).fetchall()
        return [self._row_to_input(row) for row in rows]

    # Event -----------------------------------------------------------------
    @staticmethod
    def _row_to_event(row: sqlite3.Row) -> Event:
        return Event(
            id=row["id"],
            process_id=row["process_id"],
            type=row["type"],
            payload=_json_load(row["payload_json"]),
            occurred_at=_parse_time(row["occurred_at"]),
            source_type=row["source_type"],
            source_id=row["source_id"],
            input_id=row["input_id"],
            mechanism_id=row["mechanism_id"],
            relation_id=row["relation_id"],
            caused_by_event_id=row["caused_by_event_id"],
        )

    def append_event(
        self,
        process_id: str,
        event_type: str,
        payload: Mapping[str, Any] | None = None,
        source_type: str | None = None,
        source_id: str | None = None,
        input_id: str | None = None,
        mechanism_id: str | None = None,
        relation_id: str | None = None,
        caused_by_event_id: str | None = None,
    ) -> Event:
        if not event_type.strip():
            raise ValueError("event type is required")
        event_id = _new_id()
        now = _utc_now()
        payload_data = {} if payload is None else dict(payload)
        with self.transaction() as connection:
            connection.execute(
                "INSERT INTO events (id, process_id, type, payload_json, occurred_at, "
                "source_type, source_id, input_id, mechanism_id, relation_id, "
                "caused_by_event_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    event_id,
                    process_id,
                    event_type,
                    _json_dump(payload_data),
                    _format_time(now),
                    source_type,
                    source_id,
                    input_id,
                    mechanism_id,
                    relation_id,
                    caused_by_event_id,
                ),
            )
        return Event(
            id=event_id,
            process_id=process_id,
            type=event_type,
            payload=payload_data,
            occurred_at=now,
            source_type=source_type,
            source_id=source_id,
            input_id=input_id,
            mechanism_id=mechanism_id,
            relation_id=relation_id,
            caused_by_event_id=caused_by_event_id,
        )

    def get_event(self, event_id: str) -> Event | None:
        row = self._require_connection().execute(
            "SELECT * FROM events WHERE id = ?", (event_id,)
        ).fetchone()
        return None if row is None else self._row_to_event(row)

    def list_events(self, process_id: str) -> list[Event]:
        rows = self._require_connection().execute(
            "SELECT * FROM events WHERE process_id = ? ORDER BY rowid", (process_id,)
        ).fetchall()
        return [self._row_to_event(row) for row in rows]

    @staticmethod
    def _build_runtime_stop_request_view(
        connection: sqlite3.Connection,
        run_id: str,
        input_row: sqlite3.Row,
    ) -> RuntimeStopRequest:
        """Derive a stop-request view without using rowid or wall-clock order."""
        request_id = runtime_stop_request_input_id(run_id)
        submitted_at = _parse_time(input_row["received_at"])
        conflicts: list[str] = []

        def add_conflict(reason: str) -> None:
            if reason not in conflicts:
                conflicts.append(reason)

        payload: dict[str, Any] | None = None
        payload_unreadable = False
        content_error: str | None = None
        reason: str | None = None
        try:
            loaded = json.loads(input_row["payload_json"])
            if not isinstance(loaded, dict):
                raise ValueError("stop request payload must be an object")
            payload = loaded
        except Exception:
            payload_unreadable = True
            content_error = "payload_unreadable"

        if payload is not None:
            reason_value = payload.get("reason")
            if reason_value is not None and not isinstance(reason_value, str):
                content_error = content_error or "reason_invalid"
            else:
                reason = reason_value
            if input_row["id"] != request_id:
                content_error = content_error or "input_id_mismatch"
            if input_row["kind"] != RUNTIME_STOP_REQUEST_KIND:
                content_error = content_error or "input_kind_invalid"
            schema = payload.get("schema")
            if (
                isinstance(schema, bool)
                or not isinstance(schema, int)
                or schema != RUNTIME_STOP_REQUEST_PAYLOAD_SCHEMA
            ):
                content_error = content_error or "payload_schema_invalid"
            if payload.get("run_id") != run_id:
                content_error = content_error or "payload_run_id_mismatch"
            if set(payload) - {"schema", "run_id", "reason"}:
                content_error = content_error or "payload_extra_fields"

        runtime_row = connection.execute(
            "SELECT * FROM runtime_instances WHERE run_id = ?", (run_id,)
        ).fetchone()
        runtime = (
            None
            if runtime_row is None
            else SQLiteStore._row_to_runtime_instance(runtime_row)
        )
        process_id = (
            runtime.process_id if runtime is not None else input_row["process_id"]
        )
        if input_row["process_id"] != process_id:
            content_error = content_error or "input_process_mismatch"

        event_rows = connection.execute(
            "SELECT * FROM events WHERE input_id = ?", (request_id,)
        ).fetchall()
        events: list[Event] = []
        event_payload_invalid = False
        for event_row in event_rows:
            try:
                events.append(SQLiteStore._row_to_event(event_row))
            except Exception:
                event_payload_invalid = True
        events_by_id = {event.id: event for event in events}
        request_events = [
            event for event in events if event.type in RUNTIME_STOP_REQUEST_EVENT_TYPES
        ]
        normal_events = [event for event in events if event.type == RUNTIME_NORMAL_EXIT_EVENT]
        normal_event_ids = {event.id for event in normal_events}
        normal_rows = connection.execute(
            "SELECT * FROM events WHERE process_id = ? AND type = ?",
            (process_id, RUNTIME_NORMAL_EXIT_EVENT),
        ).fetchall()
        for normal_row in normal_rows:
            try:
                normal_event = SQLiteStore._row_to_event(normal_row)
            except Exception:
                if normal_row["input_id"] == request_id:
                    event_payload_invalid = True
                continue
            normal_payload = (
                normal_event.payload
                if isinstance(normal_event.payload, Mapping)
                else None
            )
            if normal_event.input_id != request_id and (
                normal_payload is None or normal_payload.get("run_id") != run_id
            ):
                continue
            if normal_event.id not in normal_event_ids:
                normal_events.append(normal_event)
                normal_event_ids.add(normal_event.id)
        if event_payload_invalid:
            add_conflict("event_payload_invalid")
        for normal_event in normal_events:
            if normal_event.input_id != request_id:
                add_conflict("normal_exit_input_mismatch")
        if any(
            event.type.startswith("runtime.stop_request.")
            and event.type not in RUNTIME_STOP_REQUEST_EVENT_TYPES
            for event in events
        ):
            add_conflict("unknown_stop_request_event")

        counts: dict[str, int] = {}
        for event in request_events:
            counts[event.type] = counts.get(event.type, 0) + 1
            if counts[event.type] > 1:
                add_conflict("duplicate_event")

        def single(event_type: str) -> Event | None:
            matches = [event for event in request_events if event.type == event_type]
            return matches[0] if len(matches) == 1 else None

        read_event = single(RUNTIME_STOP_REQUEST_READ)
        accepted_event = single(RUNTIME_STOP_REQUEST_ACCEPTED)
        completed_event = single(RUNTIME_STOP_REQUEST_COMPLETED)
        rejected_event = single(RUNTIME_STOP_REQUEST_REJECTED)
        abandoned_event = single(RUNTIME_STOP_REQUEST_ABANDONED)
        normal_exit_event = normal_events[0] if len(normal_events) == 1 else None

        if len(normal_events) > 1:
            add_conflict("duplicate_event")

        terminals = [
            event
            for event in request_events
            if event.type
            in (
                RUNTIME_STOP_REQUEST_COMPLETED,
                RUNTIME_STOP_REQUEST_REJECTED,
                RUNTIME_STOP_REQUEST_ABANDONED,
            )
        ]
        if len(terminals) > 1:
            add_conflict("multiple_terminal_events")

        if rejected_event is not None and len(request_events) > 1:
            add_conflict("rejected_with_other_events")
        if accepted_event is not None and read_event is None:
            add_conflict("accepted_without_read")
        if completed_event is not None and accepted_event is None:
            add_conflict("completed_without_accepted")

        for event in request_events + normal_events:
            if event.process_id != process_id:
                add_conflict("event_process_mismatch")
            event_run_id = event.payload.get("run_id") if isinstance(event.payload, Mapping) else None
            if event_run_id != run_id:
                add_conflict("event_run_mismatch")

        # Every causal target must belong to the same request, process and run.
        for event in request_events + normal_events:
            cause_id = event.caused_by_event_id
            if cause_id is None:
                continue
            target = events_by_id.get(cause_id)
            if target is None:
                target_row = connection.execute(
                    "SELECT * FROM events WHERE id = ?", (cause_id,)
                ).fetchone()
                if target_row is None:
                    add_conflict("caused_by_missing")
                    continue
                try:
                    target = SQLiteStore._row_to_event(target_row)
                except Exception:
                    add_conflict("caused_by_invalid")
                    continue
            if target.process_id != process_id:
                add_conflict("caused_by_process_mismatch")
            if target.input_id != request_id:
                add_conflict("caused_by_request_mismatch")
            target_run_id = target.payload.get("run_id") if isinstance(target.payload, Mapping) else None
            if target_run_id != run_id:
                add_conflict("caused_by_run_mismatch")

        # Detect causal cycles among events belonging to this request.
        graph = {
            event.id: event.caused_by_event_id
            for event in events
            if event.caused_by_event_id is not None
        }
        visiting: set[str] = set()
        visited: set[str] = set()

        def has_cycle(node: str) -> bool:
            if node in visiting:
                return True
            if node in visited:
                return False
            visiting.add(node)
            parent = graph.get(node)
            if parent is not None and parent in graph and has_cycle(parent):
                return True
            visiting.remove(node)
            visited.add(node)
            return False

        if any(has_cycle(node) for node in list(graph)):
            add_conflict("caused_by_cycle")

        for event in normal_events:
            if event.caused_by_event_id is not None:
                add_conflict("normal_exit_has_cause")

        # Basic causal expectations for request events.
        if read_event is not None and read_event.caused_by_event_id is not None:
            add_conflict("read_has_cause")
        if rejected_event is not None and rejected_event.caused_by_event_id is not None:
            add_conflict("rejected_has_cause")
        if accepted_event is not None and accepted_event.caused_by_event_id != (
            read_event.id if read_event is not None else None
        ):
            add_conflict("accepted_cause_mismatch")
        if completed_event is not None and completed_event.caused_by_event_id != (
            accepted_event.id if accepted_event is not None else None
        ):
            add_conflict("completed_cause_mismatch")

        runtime_state = runtime.state if runtime is not None else None
        if runtime is None:
            add_conflict("runtime_missing")
        elif runtime.process_id != input_row["process_id"]:
            add_conflict("runtime_process_mismatch")

        if rejected_event is not None:
            pre_exit_stage = "rejected"
        elif completed_event is not None:
            pre_exit_stage = "completed"
        elif accepted_event is not None:
            pre_exit_stage = "accepted"
        elif read_event is not None:
            pre_exit_stage = "read"
        else:
            pre_exit_stage = "submitted"

        normal_required = (
            runtime is not None
            and runtime.state == "stopped"
            and runtime.stop_reason == "normal_exit"
        )

        if normal_exit_event is not None:
            if runtime_state != "stopped" or (
                runtime is not None and runtime.stop_reason != "normal_exit"
            ):
                add_conflict("normal_exit_runtime_mismatch")
            normal_payload = normal_exit_event.payload
            if normal_payload.get("stop_reason") != "normal_exit":
                add_conflict("normal_exit_payload_invalid")
            if normal_payload.get("stop_request_id") != request_id:
                add_conflict("normal_exit_request_mismatch")
            normal_state = normal_payload.get("stop_request_state")
            if normal_state != pre_exit_stage:
                add_conflict("normal_exit_state_mismatch")
            if normal_state not in RUNTIME_STOP_REQUEST_PRE_EXIT_STATES:
                add_conflict("normal_exit_state_invalid")
            if pre_exit_stage == "completed":
                add_conflict("normal_exit_after_completed")

        if normal_required and normal_exit_event is None:
            add_conflict("normal_exit_missing")

        if runtime_state == "lost":
            if normal_exit_event is not None:
                add_conflict("normal_exit_for_lost_runtime")
            if rejected_event is None:
                expected_abandoned_cause = (
                    accepted_event.id
                    if accepted_event is not None
                    else read_event.id
                    if read_event is not None
                    else None
                )
                if abandoned_event is None and pre_exit_stage in ("submitted", "read", "accepted"):
                    add_conflict("abandoned_missing")
                elif abandoned_event is not None and abandoned_event.caused_by_event_id != expected_abandoned_cause:
                    add_conflict("abandoned_cause_mismatch")
            elif abandoned_event is not None:
                add_conflict("abandoned_for_rejected")
            if completed_event is not None:
                add_conflict("completed_for_lost_runtime")

        if runtime_state == "stopped" and runtime is not None and runtime.stop_reason == "normal_exit":
            if rejected_event is None:
                if abandoned_event is None and pre_exit_stage in ("submitted", "read", "accepted"):
                    add_conflict("abandoned_missing")
                elif abandoned_event is not None and (
                    normal_exit_event is None
                    or abandoned_event.caused_by_event_id != normal_exit_event.id
                ):
                    add_conflict("abandoned_cause_mismatch")
            elif abandoned_event is not None:
                add_conflict("abandoned_for_rejected")
            if completed_event is not None:
                add_conflict("normal_exit_after_completed")
            if pre_exit_stage not in ("submitted", "read", "accepted", "rejected"):
                add_conflict("normal_exit_invalid_stage")

        if runtime_state == "stopped" and runtime is not None and runtime.stop_reason == "stop_requested":
            if completed_event is None:
                add_conflict("completed_missing")
            if abandoned_event is not None:
                add_conflict("abandoned_for_completed_runtime")
            if normal_exit_event is not None:
                add_conflict("normal_exit_for_completed_runtime")

        if runtime_state == "running":
            if accepted_event is not None:
                add_conflict("accepted_for_running_runtime")
            if completed_event is not None:
                add_conflict("completed_for_running_runtime")
            if abandoned_event is not None:
                add_conflict("abandoned_for_running_runtime")
            if normal_exit_event is not None:
                add_conflict("normal_exit_for_running_runtime")
            if rejected_event is None and pre_exit_stage == "accepted":
                add_conflict("runtime_running_after_accept")

        if runtime_state == "stopping":
            if accepted_event is None:
                add_conflict("stopping_without_accepted")
            if completed_event is not None:
                add_conflict("completed_while_stopping")
            if abandoned_event is not None:
                add_conflict("abandoned_while_stopping")
            if normal_exit_event is not None:
                add_conflict("normal_exit_while_stopping")

        if accepted_event is not None and runtime_state != "stopping":
            legal_completed = (
                completed_event is not None
                and runtime_state == "stopped"
                and runtime is not None
                and runtime.stop_reason == "stop_requested"
            )
            legal_abandoned = abandoned_event is not None and (
                runtime_state == "lost"
                or (
                    runtime_state == "stopped"
                    and runtime is not None
                    and runtime.stop_reason == "normal_exit"
                )
            )
            if not (legal_completed or legal_abandoned):
                add_conflict("accepted_runtime_mismatch")
        if completed_event is not None and not (
            runtime_state == "stopped"
            and runtime is not None
            and runtime.stop_reason == "stop_requested"
        ):
            add_conflict("completed_runtime_mismatch")
        if abandoned_event is not None and runtime_state not in ("lost",):
            if not (
                runtime_state == "stopped"
                and runtime is not None
                and runtime.stop_reason == "normal_exit"
            ):
                add_conflict("abandoned_runtime_mismatch")

        if runtime_state == "stopped" and runtime is not None and runtime.stop_reason not in (
            "normal_exit",
            "stop_requested",
        ):
            add_conflict("runtime_stop_reason_mismatch")

        if payload_unreadable:
            add_conflict("payload_unreadable")
        elif content_error is not None and rejected_event is None:
            add_conflict("invalid_stop_request_content")
        if rejected_event is not None and content_error is None:
            add_conflict("rejected_without_content_error")

        state = "conflict" if conflicts else (
            "rejected"
            if rejected_event is not None
            else "completed"
            if completed_event is not None
            else "abandoned"
            if abandoned_event is not None
            else "accepted"
            if accepted_event is not None
            else "read"
            if read_event is not None
            else "submitted"
        )

        def when(event: Event | None) -> datetime | None:
            return None if event is None else event.occurred_at

        def event_id(event: Event | None) -> str | None:
            return None if event is None else event.id

        return RuntimeStopRequest(
            request_id=request_id,
            process_id=input_row["process_id"],
            run_id=run_id,
            state=state,
            submitted_at=submitted_at,
            reason=reason,
            read_at=when(read_event),
            accepted_at=when(accepted_event),
            completed_at=when(completed_event),
            rejected_at=when(rejected_event),
            abandoned_at=when(abandoned_event),
            read_event_id=event_id(read_event),
            accepted_event_id=event_id(accepted_event),
            completed_event_id=event_id(completed_event),
            rejected_event_id=event_id(rejected_event),
            abandoned_event_id=event_id(abandoned_event),
            normal_exit_event_id=event_id(normal_exit_event),
            conflict_reasons=tuple(conflicts),
            content_error=content_error,
            payload_unreadable=payload_unreadable,
        )

    # Runtime stop requests -------------------------------------------------
    @staticmethod
    def _stop_request_payload(run_id: str, reason: str | None) -> dict[str, Any]:
        return {
            "schema": RUNTIME_STOP_REQUEST_PAYLOAD_SCHEMA,
            "run_id": run_id,
            "reason": reason,
        }

    @staticmethod
    def _stop_input_matches(
        row: sqlite3.Row,
        process_id: str,
        run_id: str,
        reason: str | None,
        source_type: str | None,
        source_id: str | None,
    ) -> bool:
        request_id = runtime_stop_request_input_id(run_id)
        if row["id"] != request_id:
            return False
        if row["process_id"] != process_id:
            return False
        if row["kind"] != RUNTIME_STOP_REQUEST_KIND:
            return False
        if row["source_type"] != source_type or row["source_id"] != source_id:
            return False
        try:
            payload = json.loads(row["payload_json"])
        except Exception:
            return False
        if not isinstance(payload, dict):
            return False
        if set(payload) - {"schema", "run_id", "reason"}:
            return False
        schema = payload.get("schema")
        if isinstance(schema, bool) or not isinstance(schema, int):
            return False
        if schema != RUNTIME_STOP_REQUEST_PAYLOAD_SCHEMA:
            return False
        if payload.get("run_id") != run_id:
            return False
        if payload.get("reason") != reason:
            return False
        return True

    @staticmethod
    def _get_stop_request_view_from_connection(
        connection: sqlite3.Connection,
        run_id: str,
    ) -> RuntimeStopRequest | None:
        request_id = runtime_stop_request_input_id(run_id)
        input_row = connection.execute(
            "SELECT * FROM inputs WHERE id = ?", (request_id,)
        ).fetchone()
        if input_row is None:
            return None
        return SQLiteStore._build_runtime_stop_request_view(
            connection, run_id, input_row
        )

    @staticmethod
    def _list_stop_request_views_from_connection(
        connection: sqlite3.Connection,
    ) -> list[RuntimeStopRequest]:
        rows = connection.execute(
            "SELECT * FROM inputs "
            "WHERE id LIKE ? OR kind = ? "
            "ORDER BY received_at, id",
            (f"{RUNTIME_STOP_REQUEST_INPUT_PREFIX}%", RUNTIME_STOP_REQUEST_KIND),
        ).fetchall()
        views: list[RuntimeStopRequest] = []
        for row in rows:
            input_id = row["id"]
            run_id = ""
            if input_id.startswith(RUNTIME_STOP_REQUEST_INPUT_PREFIX):
                run_id = input_id[len(RUNTIME_STOP_REQUEST_INPUT_PREFIX):]
            else:
                try:
                    payload = json.loads(row["payload_json"])
                except Exception:
                    payload = None
                if isinstance(payload, dict) and isinstance(payload.get("run_id"), str):
                    run_id = payload["run_id"]
            view = SQLiteStore._build_runtime_stop_request_view(
                connection, run_id, row
            )
            views.append(view)
        return views

    def get_runtime_stop_request(self, run_id: str) -> RuntimeStopRequest | None:
        return self._get_stop_request_view_from_connection(
            self._require_connection(), run_id
        )

    def list_runtime_stop_requests(self) -> list[RuntimeStopRequest]:
        return self._list_stop_request_views_from_connection(self._require_connection())

    def request_runtime_stop(
        self,
        process_id: str,
        run_id: str,
        reason: str | None = None,
        *,
        source_type: str | None = "harness",
        source_id: str | None = None,
    ) -> tuple[Input, bool]:
        if reason is not None and not isinstance(reason, str):
            raise ValueError("stop request reason must be a string or None")
        if source_type is not None and not isinstance(source_type, str):
            raise ValueError("source_type must be a string or None")
        if source_id is not None and not isinstance(source_id, str):
            raise ValueError("source_id must be a string or None")
        if not isinstance(process_id, str) or not process_id.strip():
            raise ValueError("process_id is required")
        if not isinstance(run_id, str) or not run_id.strip():
            raise ValueError("run_id is required")
        request_id = runtime_stop_request_input_id(run_id)
        payload = self._stop_request_payload(run_id, reason)
        with self.transaction() as connection:
            existing = connection.execute(
                "SELECT * FROM inputs WHERE id = ?", (request_id,)
            ).fetchone()
            if existing is not None:
                if not self._stop_input_matches(
                    existing,
                    process_id,
                    run_id,
                    reason,
                    source_type,
                    source_id,
                ):
                    raise StopRequestConflictError(
                        f"stop request already exists with different content: {request_id}"
                    )
                return self._row_to_input(existing), False

            self._require_process(connection, process_id)
            runtime_row = connection.execute(
                "SELECT * FROM runtime_instances WHERE run_id = ?", (run_id,)
            ).fetchone()
            if runtime_row is None:
                raise NotFoundError(f"runtime instance not found: {run_id}")
            if runtime_row["process_id"] != process_id:
                raise StopRequestConflictError(
                    f"runtime instance {run_id} does not belong to process {process_id}"
                )
            if runtime_row["state"] != "running":
                raise StorageError(
                    f"runtime instance {run_id} is not accepting stop requests "
                    f"(state={runtime_row['state']})"
                )
            now = _utc_now()
            connection.execute(
                "INSERT INTO inputs (id, process_id, kind, payload_json, source_type, "
                "source_id, received_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    request_id,
                    process_id,
                    RUNTIME_STOP_REQUEST_KIND,
                    _json_dump(payload),
                    source_type,
                    source_id,
                    _format_time(now),
                ),
            )
        return (
            Input(
                id=request_id,
                process_id=process_id,
                kind=RUNTIME_STOP_REQUEST_KIND,
                payload=payload,
                source_type=source_type,
                source_id=source_id,
                received_at=now,
            ),
            True,
        )

    def mark_runtime_stop_read(self, run_id: str) -> RuntimeStopRequest:
        with self.transaction() as connection:
            input_row = connection.execute(
                "SELECT * FROM inputs WHERE id = ?",
                (runtime_stop_request_input_id(run_id),),
            ).fetchone()
            if input_row is None:
                raise NotFoundError(f"stop request not found: {run_id}")
            view = self._build_runtime_stop_request_view(connection, run_id, input_row)
            if view.payload_unreadable:
                raise RuntimeStopRequestConflict("stop request payload is unreadable")
            if view.content_error is not None:
                raise RuntimeStopRequestConflict(
                    f"stop request content is invalid: {view.content_error}"
                )
            if view.state == "read":
                return view
            if view.state in ("accepted", "completed", "rejected", "abandoned"):
                return view
            if view.state != "submitted":
                raise RuntimeStopRequestConflict(
                    "stop request conflict: " + ", ".join(view.conflict_reasons)
                )
            self.append_event(
                view.process_id,
                RUNTIME_STOP_REQUEST_READ,
                {"schema": RUNTIME_STOP_REQUEST_PAYLOAD_SCHEMA, "run_id": run_id},
                source_type=RUNTIME_NORMAL_EXIT_SOURCE_TYPE,
                source_id=run_id,
                input_id=view.request_id,
                caused_by_event_id=None,
            )
            return self._build_runtime_stop_request_view(
                connection, run_id, input_row
            )

    def reject_runtime_stop(self, run_id: str) -> RuntimeStopRequest:
        with self.transaction() as connection:
            input_row = connection.execute(
                "SELECT * FROM inputs WHERE id = ?",
                (runtime_stop_request_input_id(run_id),),
            ).fetchone()
            if input_row is None:
                raise NotFoundError(f"stop request not found: {run_id}")
            view = self._build_runtime_stop_request_view(connection, run_id, input_row)
            if view.payload_unreadable:
                raise RuntimeStopRequestConflict("stop request payload is unreadable")
            if view.state == "rejected":
                if view.content_error is None:
                    raise RuntimeStopRequestConflict(
                        "rejected stop request has no content validation error"
                    )
                if view.rejected_event_id is None:
                    raise RuntimeStopRequestConflict(
                        "rejected stop request event is missing"
                    )
                allowed_event_ids = {view.rejected_event_id}
                if view.normal_exit_event_id is not None:
                    allowed_event_ids.add(view.normal_exit_event_id)
                if self._stop_request_has_run_lifecycle_event(
                    connection,
                    view.process_id,
                    view.run_id,
                    view.request_id,
                    allowed_event_ids=allowed_event_ids,
                ):
                    raise RuntimeStopRequestConflict(
                        "rejected stop request has additional lifecycle events"
                    )
                return view
            if view.content_error is None:
                if view.state == "conflict":
                    raise RuntimeStopRequestConflict(
                        "stop request conflict: " + ", ".join(view.conflict_reasons)
                    )
                raise StorageError("stop request is not a content validation failure")
            if not self._content_rejection_is_isolated(view):
                raise RuntimeStopRequestConflict(
                    "stop request conflict: " + ", ".join(view.conflict_reasons)
                )
            if self._stop_request_has_run_lifecycle_event(
                connection,
                view.process_id,
                view.run_id,
                view.request_id,
            ):
                raise RuntimeStopRequestConflict(
                    "stop request run has existing lifecycle events"
                )
            self.append_event(
                view.process_id,
                RUNTIME_STOP_REQUEST_REJECTED,
                {
                    "schema": RUNTIME_STOP_REQUEST_PAYLOAD_SCHEMA,
                    "run_id": run_id,
                    "reason": view.content_error,
                },
                source_type=RUNTIME_NORMAL_EXIT_SOURCE_TYPE,
                source_id=run_id,
                input_id=view.request_id,
                caused_by_event_id=None,
            )
            return self._build_runtime_stop_request_view(connection, run_id, input_row)

    def accept_runtime_stop(self, run_id: str) -> RuntimeStopRequest:
        with self.transaction() as connection:
            input_row = connection.execute(
                "SELECT * FROM inputs WHERE id = ?",
                (runtime_stop_request_input_id(run_id),),
            ).fetchone()
            if input_row is None:
                raise NotFoundError(f"stop request not found: {run_id}")
            view = self._build_runtime_stop_request_view(connection, run_id, input_row)
            if view.state == "accepted":
                return view
            if view.state in ("completed", "abandoned"):
                return view
            if view.state != "read":
                raise RuntimeStopRequestConflict(
                    "stop request cannot be accepted: "
                    + (", ".join(view.conflict_reasons) or view.state)
                )
            if view.read_event_id is None:
                raise RuntimeStopRequestConflict("stop request read event is missing")
            self.append_event(
                view.process_id,
                RUNTIME_STOP_REQUEST_ACCEPTED,
                {"schema": RUNTIME_STOP_REQUEST_PAYLOAD_SCHEMA, "run_id": run_id},
                source_type=RUNTIME_NORMAL_EXIT_SOURCE_TYPE,
                source_id=run_id,
                input_id=view.request_id,
                caused_by_event_id=view.read_event_id,
            )
            cursor = connection.execute(
                "UPDATE runtime_instances SET state = 'stopping' "
                "WHERE run_id = ? AND state = 'running'",
                (run_id,),
            )
            if cursor.rowcount != 1:
                raise RuntimeStopRequestConflict(
                    f"runtime instance {run_id} could not transition to stopping"
                )
            return self._build_runtime_stop_request_view(connection, run_id, input_row)

    def complete_runtime_stop(self, run_id: str) -> RuntimeInstance:
        with self.transaction() as connection:
            input_row = connection.execute(
                "SELECT * FROM inputs WHERE id = ?",
                (runtime_stop_request_input_id(run_id),),
            ).fetchone()
            if input_row is None:
                raise NotFoundError(f"stop request not found: {run_id}")
            view = self._build_runtime_stop_request_view(connection, run_id, input_row)
            runtime = self.get_runtime_instance(run_id)
            if runtime is None:
                raise NotFoundError(f"runtime instance not found: {run_id}")
            if view.state == "completed":
                return runtime
            if view.state != "accepted":
                raise RuntimeStopRequestConflict(
                    "stop request cannot be completed: "
                    + (", ".join(view.conflict_reasons) or view.state)
                )
            if view.accepted_event_id is None:
                raise RuntimeStopRequestConflict("stop request accepted event is missing")
            now = _utc_now()
            cursor = connection.execute(
                "UPDATE runtime_instances SET state = 'stopped', stopped_at = ?, "
                "stop_reason = 'stop_requested' WHERE run_id = ? AND state = 'stopping'",
                (_format_time(now), run_id),
            )
            if cursor.rowcount != 1:
                raise RuntimeStopRequestConflict(
                    f"runtime instance {run_id} could not transition to stopped"
                )
            self.append_event(
                view.process_id,
                RUNTIME_STOP_REQUEST_COMPLETED,
                {"schema": RUNTIME_STOP_REQUEST_PAYLOAD_SCHEMA, "run_id": run_id},
                source_type=RUNTIME_NORMAL_EXIT_SOURCE_TYPE,
                source_id=run_id,
                input_id=view.request_id,
                caused_by_event_id=view.accepted_event_id,
            )
            return self.get_runtime_instance(run_id)

    # Memory ----------------------------------------------------------------
    @staticmethod
    def _row_to_memory(row: sqlite3.Row) -> Memory:
        return Memory(
            id=row["id"],
            process_id=row["process_id"],
            kind=row["kind"],
            content=row["content"],
            source_event_id=row["source_event_id"],
            status=row["status"],
            created_at=_parse_time(row["created_at"]),
            updated_at=_parse_time(row["updated_at"]),
        )

    def add_memory(
        self,
        process_id: str,
        kind: str,
        content: str,
        source_event_id: str | None = None,
        status: str = "active",
    ) -> Memory:
        if not kind.strip():
            raise ValueError("memory kind is required")
        memory_id = _new_id()
        now = _utc_now()
        with self.transaction() as connection:
            self._require_process(connection, process_id)
            connection.execute(
                "INSERT INTO memories (id, process_id, kind, content, source_event_id, "
                "status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    memory_id,
                    process_id,
                    kind,
                    content,
                    source_event_id,
                    status,
                    _format_time(now),
                    _format_time(now),
                ),
            )
        return Memory(
            id=memory_id,
            process_id=process_id,
            kind=kind,
            content=content,
            source_event_id=source_event_id,
            status=status,
            created_at=now,
            updated_at=now,
        )

    def get_memory(self, memory_id: str) -> Memory | None:
        row = self._require_connection().execute(
            "SELECT * FROM memories WHERE id = ?", (memory_id,)
        ).fetchone()
        return None if row is None else self._row_to_memory(row)

    def list_memories(self, process_id: str) -> list[Memory]:
        rows = self._require_connection().execute(
            "SELECT * FROM memories WHERE process_id = ? ORDER BY created_at, id",
            (process_id,),
        ).fetchall()
        return [self._row_to_memory(row) for row in rows]

    def list_memories_by_source_event(
        self,
        process_id: str,
        source_event_id: str,
    ) -> list[Memory]:
        rows = self._require_connection().execute(
            "SELECT * FROM memories "
            "WHERE process_id = ? AND source_event_id = ? "
            "ORDER BY created_at, id",
            (process_id, source_event_id),
        ).fetchall()
        return [self._row_to_memory(row) for row in rows]

    def set_memory_status(self, memory_id: str, status: str) -> Memory:
        now = _utc_now()
        with self.transaction() as connection:
            cursor = connection.execute(
                "UPDATE memories SET status = ?, updated_at = ? WHERE id = ?",
                (status, _format_time(now), memory_id),
            )
            if cursor.rowcount != 1:
                raise NotFoundError(f"memory not found: {memory_id}")
            row = connection.execute(
                "SELECT * FROM memories WHERE id = ?", (memory_id,)
            ).fetchone()
        return self._row_to_memory(row)


def inspect_database(database: str | Path) -> DatabaseStatus:
    """Inspect an existing database in read-only mode without creating it."""
    path = Path(database)
    if not path.exists():
        return DatabaseStatus(path=path, exists=False, schema_version=None, counts={})
    uri = path.resolve().as_uri() + "?mode=ro"
    try:
        connection = sqlite3.connect(uri, uri=True)
        connection.row_factory = sqlite3.Row
        runtime_instances: tuple[RuntimeInstance, ...] = ()
        stop_requests: tuple[RuntimeStopRequest, ...] = ()
        process_lifecycles: dict[str, str] = {}
        try:
            version = int(connection.execute("PRAGMA user_version").fetchone()[0])
            counts: dict[str, int] = {}
            if version == SCHEMA_VERSION:
                counts = {
                    table: int(
                        connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                    )
                    for table in TABLE_NAMES
                }
                runtime_instances = tuple(
                    SQLiteStore._row_to_runtime_instance(row)
                    for row in connection.execute(
                        "SELECT * FROM runtime_instances "
                        "ORDER BY started_at, run_id"
                    )
                )
                stop_requests = tuple(
                    SQLiteStore._list_stop_request_views_from_connection(connection)
                )
                process_lifecycles = {
                    row["id"]: row["lifecycle_state"]
                    for row in connection.execute(
                        "SELECT id, lifecycle_state FROM processes ORDER BY id"
                    )
                }
        finally:
            connection.close()
    except sqlite3.DatabaseError as exc:
        raise StorageError(f"unable to inspect database {path}: {exc}") from exc
    return DatabaseStatus(
        path=path,
        exists=True,
        schema_version=version,
        counts=counts,
        runtime_instances=runtime_instances,
        stop_requests=stop_requests,
        process_lifecycles=process_lifecycles,
    )


__all__ = [
    "SCHEMA_VERSION",
    "DatabaseStatus",
    "NotFoundError",
    "ProcessTerminatedError",
    "RuntimeStopRequestConflict",
    "SQLiteStore",
    "SchemaError",
    "SchemaVersionError",
    "StateVersionConflict",
    "StopRequestConflictError",
    "StorageCommitOutcomeUnknownError",
    "StorageConnectionError",
    "StorageError",
    "TABLE_NAMES",
    "inspect_database",
]
