"""Command line entry point for the first-generation seed node skeleton."""

from __future__ import annotations

import argparse
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Sequence

from . import __version__
from .config import DEFAULT_DB_PATH, PROJECT_ROOT
from .storage import (
    SCHEMA_VERSION,
    TABLE_NAMES,
    SQLiteStore,
    StorageError,
    inspect_database,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="seednode",
        description="Seed Node G1 engineering skeleton and runtime control interfaces.",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    init_parser = subparsers.add_parser(
        "init",
        help="initialize a new SQLite database or verify an existing current-version database",
    )
    init_parser.add_argument(
        "--db",
        default=str(DEFAULT_DB_PATH),
        help="SQLite database path (default: var/seednode.db)",
    )

    migrate_parser = subparsers.add_parser(
        "migrate",
        help="explicitly migrate an existing database to the current schema version",
    )
    migrate_parser.add_argument(
        "--db",
        default=str(DEFAULT_DB_PATH),
        help="SQLite database path (default: var/seednode.db)",
    )

    status_parser = subparsers.add_parser(
        "status",
        help="read-only database status check; never creates or migrates a database",
    )
    status_parser.add_argument(
        "--db",
        default=str(DEFAULT_DB_PATH),
        help="SQLite database path (default: var/seednode.db)",
    )
    status_parser.add_argument(
        "--runtime",
        action="store_true",
        help="also show RuntimeInstances, stop requests and heartbeat age",
    )

    request_stop_parser = subparsers.add_parser(
        "request-stop",
        help="record a stop request for the current Run ID; does not change runtime state",
    )
    request_stop_parser.add_argument(
        "--process-id",
        required=True,
        help="target Process ID",
    )
    request_stop_parser.add_argument(
        "--run-id",
        required=True,
        help="target RuntimeInstance Run ID",
    )
    request_stop_parser.add_argument(
        "--reason",
        default=None,
        help="optional human-readable stop reason",
    )
    request_stop_parser.add_argument(
        "--source-type",
        default="harness",
        help="request source type (default: harness)",
    )
    request_stop_parser.add_argument(
        "--source-id",
        default=None,
        help="optional source identifier",
    )
    request_stop_parser.add_argument(
        "--db",
        default=str(DEFAULT_DB_PATH),
        help="SQLite database path (default: var/seednode.db)",
    )
    return parser


def _display_path(path: Path) -> str:
    try:
        return str(path.resolve().relative_to(PROJECT_ROOT))
    except ValueError:
        return str(path)


def _run_init(db: Path) -> int:
    store = SQLiteStore(db)
    try:
        store.initialize()
        print(f"Database ready: {_display_path(Path(store.database))}")
        print(f"Schema version: {store.schema_version}")
    except (StorageError, sqlite3.Error, OSError, ValueError) as exc:
        print(f"Initialization failed: {exc}", file=sys.stderr)
        return 1
    finally:
        store.close()
    return 0


def _run_migrate(db: Path) -> int:
    if not db.exists():
        print(f"Database does not exist: {_display_path(db)}", file=sys.stderr)
        return 1
    store = SQLiteStore(db)
    try:
        version = store.migrate()
        print(f"Schema version: {version}")
    except (StorageError, sqlite3.Error, OSError, ValueError) as exc:
        print(f"Migration failed: {exc}", file=sys.stderr)
        return 1
    finally:
        store.close()
    return 0


def _run_status(db: Path, show_runtime: bool = False) -> int:
    try:
        info = inspect_database(db)
    except (StorageError, OSError) as exc:
        print(f"Status check failed: {exc}", file=sys.stderr)
        return 1

    print(f"Database: {_display_path(info.path)}")
    if not info.exists:
        print("State: not initialized")
        return 0

    print("State: exists (read-only check)")
    version_text = "unknown" if info.schema_version is None else str(info.schema_version)
    print(f"Schema version: {version_text}")
    if info.schema_version == SCHEMA_VERSION:
        for table in TABLE_NAMES:
            print(f"  {table}: {info.counts.get(table, 0)}")
    else:
        print(f"Note: this tool supports schema {SCHEMA_VERSION}; the database was not modified.")

    if show_runtime and info.schema_version == SCHEMA_VERSION:
        instances = getattr(info, "runtime_instances", ())
        if not instances:
            print("Runtime instances: none")
        else:
            observed_at = datetime.now(timezone.utc)
            print("Runtime instances:")
            for index, instance in enumerate(instances):
                if index:
                    print()
                age = (observed_at - instance.heartbeat_at).total_seconds()
                lifecycle = info.process_lifecycles.get(instance.process_id, "unknown")
                print(f"  process_id: {instance.process_id}")
                print(f"  process_lifecycle: {lifecycle}")
                print(f"  run_id: {instance.run_id}")
                print(f"  pid: {instance.pid}")
                print(f"  state: {instance.state}")
                print(f"  started_at: {instance.started_at.isoformat()}")
                print(f"  heartbeat_at: {instance.heartbeat_at.isoformat()}")
                print(f"  stopped_at: {instance.stopped_at.isoformat() if instance.stopped_at else None}")
                print(f"  stop_reason: {instance.stop_reason}")
                print(f"  heartbeat_age_seconds: {age:.3f}")

        requests = getattr(info, "stop_requests", ())
        if not requests:
            print("Stop requests: none")
        else:
            print("Stop requests:")
            for index, request in enumerate(requests):
                if index:
                    print()
                print(f"  request_id: {request.request_id}")
                print(f"  process_id: {request.process_id}")
                print(f"  run_id: {request.run_id}")
                print(f"  state: {request.state}")
                print(f"  submitted_at: {request.submitted_at.isoformat()}")
                print(f"  read_at: {request.read_at.isoformat() if request.read_at else None}")
                print(f"  accepted_at: {request.accepted_at.isoformat() if request.accepted_at else None}")
                print(f"  completed_at: {request.completed_at.isoformat() if request.completed_at else None}")
                print(f"  rejected_at: {request.rejected_at.isoformat() if request.rejected_at else None}")
                print(f"  abandoned_at: {request.abandoned_at.isoformat() if request.abandoned_at else None}")
                print(f"  normal_exit_event_id: {request.normal_exit_event_id}")
                print(f"  reason: {request.reason}")
                print(f"  content_error: {request.content_error}")
                if request.conflict_reasons:
                    print(f"  conflict_reasons: {', '.join(request.conflict_reasons)}")
    return 0


def _run_request_stop(
    db: Path,
    process_id: str,
    run_id: str,
    reason: str | None,
    source_type: str,
    source_id: str | None,
) -> int:
    store = SQLiteStore(db)
    try:
        store.open_existing()
        input_record, created = store.request_runtime_stop(
            process_id,
            run_id,
            reason,
            source_type=source_type,
            source_id=source_id,
        )
        view = store.get_runtime_stop_request(run_id)
        if created:
            print(f"Stop request recorded: {input_record.id}")
        else:
            print(f"Stop request already exists: {input_record.id}")
        if view is not None:
            print(f"Stop request state: {view.state}")
        return 0
    except (StorageError, sqlite3.Error, OSError, ValueError) as exc:
        print(f"Stop request failed: {exc}", file=sys.stderr)
        return 1
    finally:
        store.close()


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    db_path = Path(args.db)
    if args.command == "init":
        return _run_init(db_path)
    if args.command == "migrate":
        return _run_migrate(db_path)
    if args.command == "status":
        return _run_status(db_path, args.runtime)
    if args.command == "request-stop":
        return _run_request_stop(
            db_path,
            args.process_id,
            args.run_id,
            args.reason,
            args.source_type,
            args.source_id,
        )
    parser.print_help()
    return 2


__all__ = ["build_parser", "main"]
