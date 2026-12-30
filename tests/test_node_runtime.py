"""RuntimeInstance domain and persistence tests. No real database is touched."""

from __future__ import annotations

import contextlib
import io
import json
import subprocess
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

from seednode import cli, node_runtime
from seednode.config import (
    DEFAULT_DATA_DIR,
    DEFAULT_HEARTBEAT_FAILURE_LIMIT,
    DEFAULT_HEARTBEAT_INTERVAL_SECONDS,
    DEFAULT_RUNTIME_LOCK_PATH,
    DEFAULT_STOP_CHECK_INTERVAL_SECONDS,
    DEFAULT_STOP_FAILURE_LIMIT,
    PROJECT_ROOT,
)
from seednode.domain.runtime import (
    RUNTIME_NORMAL_EXIT_EVENT,
    RUNTIME_STOP_REQUEST_ABANDONED,
    RUNTIME_STOP_REQUEST_ACCEPTED,
    RUNTIME_STOP_REQUEST_COMPLETED,
    RUNTIME_STOP_REQUEST_KIND,
    RUNTIME_STOP_REQUEST_READ,
    RUNTIME_STOP_REQUEST_REJECTED,
    RUNTIME_STATES,
    RuntimeInstance,
    runtime_stop_request_input_id,
)
from seednode.node_runtime import RuntimeFileLock, RuntimeLockError
from seednode.storage import (
    NotFoundError,
    SQLiteStore,
    SchemaError,
    SchemaVersionError,
    StorageError,
)
from seednode.storage.sqlite import (
    SCHEMA_FILE,
    ProcessTerminatedError,
    RuntimeStopRequestConflict,
    StopRequestConflictError,
)

BASE = datetime(2026, 12, 22, 8, 0, 0, tzinfo=timezone.utc)


def _create_v1_database(path: Path) -> None:
    connection = sqlite3.connect(path)
    try:
        connection.executescript(SCHEMA_FILE.read_text(encoding="utf-8"))
        connection.execute("PRAGMA user_version = 1")
        connection.commit()
    finally:
        connection.close()


class OpenExistingTests(unittest.TestCase):
    def test_open_existing_does_not_create_missing_database(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "missing.db"
            store = SQLiteStore(path)
            try:
                with self.assertRaises(StorageError):
                    store.open_existing()
            finally:
                store.close()
            self.assertFalse(path.exists())

    def test_open_existing_rejects_v1_without_migrating(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "v1.db"
            _create_v1_database(path)
            store = SQLiteStore(path)
            try:
                with self.assertRaises(SchemaVersionError):
                    store.open_existing()
            finally:
                store.close()
            connection = sqlite3.connect(path)
            try:
                self.assertEqual(
                    connection.execute("PRAGMA user_version").fetchone()[0],
                    1,
                )
                tables = {
                    row[0]
                    for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    )
                }
            finally:
                connection.close()
            self.assertNotIn("runtime_instances", tables)

    def test_open_existing_rejects_missing_required_table(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "v2.db"
            SQLiteStore(path).initialize().close()
            connection = sqlite3.connect(path)
            try:
                connection.execute("DROP TABLE runtime_instances")
                connection.commit()
            finally:
                connection.close()
            store = SQLiteStore(path)
            try:
                with self.assertRaises(SchemaError):
                    store.open_existing()
            finally:
                store.close()

    def test_open_existing_rejects_unknown_version(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "v2.db"
            SQLiteStore(path).initialize().close()
            connection = sqlite3.connect(path)
            try:
                connection.execute("PRAGMA user_version = 99")
                connection.commit()
            finally:
                connection.close()
            store = SQLiteStore(path)
            try:
                with self.assertRaises(SchemaVersionError):
                    store.open_existing()
            finally:
                store.close()

    def test_open_existing_opens_current_database_without_write(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "节点数据库.db"
            store = SQLiteStore(path).initialize()
            process = store.create_process("open-existing-node")
            store.close()

            reopened = SQLiteStore(path)
            try:
                self.assertIs(reopened.open_existing(), reopened)
                self.assertEqual(reopened.get_process(process.id), process)
                self.assertEqual(reopened.schema_version, 2)
            finally:
                reopened.close()


class RuntimeInstanceModelTests(unittest.TestCase):
    def _instance(self, state: str = "running", **overrides) -> RuntimeInstance:
        stopped_at = None
        if state in ("stopped", "lost"):
            stopped_at = BASE + timedelta(seconds=10)
        values = {
            "run_id": f"run-{state}",
            "process_id": "process-1",
            "pid": 12345,
            "state": state,
            "started_at": BASE,
            "heartbeat_at": BASE + timedelta(seconds=1),
            "stopped_at": stopped_at,
            "stop_reason": None,
        }
        values.update(overrides)
        return RuntimeInstance(**values)

    def test_all_declared_states_are_valid(self) -> None:
        self.assertEqual(RUNTIME_STATES, ("running", "stopping", "stopped", "lost"))
        for state in RUNTIME_STATES:
            instance = self._instance(state)
            self.assertEqual(instance.state, state)

    def test_invalid_state_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            self._instance("paused")

    def test_active_states_require_no_stopped_at(self) -> None:
        for state in ("running", "stopping"):
            with self.assertRaises(ValueError):
                self._instance(state, stopped_at=BASE + timedelta(seconds=2))

    def test_terminal_states_require_stopped_at(self) -> None:
        for state in ("stopped", "lost"):
            with self.assertRaises(ValueError):
                self._instance(state, stopped_at=None)

    def test_time_values_must_be_utc_and_ordered(self) -> None:
        with self.assertRaises(ValueError):
            self._instance(started_at=datetime(2026, 12, 22, 8, 0))
        with self.assertRaises(ValueError):
            self._instance(started_at=BASE, heartbeat_at=BASE - timedelta(seconds=1))
        with self.assertRaises(ValueError):
            self._instance(started_at=BASE, stopped_at=BASE - timedelta(seconds=1), state="stopped")
        plus_eight = timezone(timedelta(hours=8))
        with self.assertRaises(ValueError):
            self._instance(started_at=datetime(2026, 12, 22, 16, 0, tzinfo=plus_eight))

    def test_ids_and_pid_are_validated(self) -> None:
        with self.assertRaises(ValueError):
            self._instance(run_id="")
        with self.assertRaises(ValueError):
            self._instance(process_id="")
        self.assertIsNone(self._instance(pid=None).pid)
        self.assertEqual(self._instance(pid=1).pid, 1)
        for invalid_pid in (0, -1, True, False):
            with self.subTest(pid=invalid_pid):
                with self.assertRaises(ValueError):
                    self._instance(pid=invalid_pid)


class RuntimeInstancePersistenceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.store = SQLiteStore(":memory:").initialize()
        self.process = self.store.create_process("node-one")
        self.other_process = self.store.create_process("node-two")

    def tearDown(self) -> None:
        self.store.close()

    def _instance(
        self,
        *,
        run_id: str,
        process_id: str | None = None,
        state: str = "running",
        seconds: int = 0,
    ) -> RuntimeInstance:
        started_at = BASE + timedelta(seconds=seconds)
        heartbeat_at = started_at + timedelta(seconds=1)
        stopped_at = None
        if state in ("stopped", "lost"):
            stopped_at = started_at + timedelta(seconds=2)
        return RuntimeInstance(
            run_id=run_id,
            process_id=self.process.id if process_id is None else process_id,
            pid=40000 + seconds,
            state=state,
            started_at=started_at,
            heartbeat_at=heartbeat_at,
            stopped_at=stopped_at,
            stop_reason=None,
        )

    def test_start_runtime_instance_replaces_active_instance_atomically(self) -> None:
        old = self._instance(run_id="old-active")
        other = self._instance(
            run_id="other-active",
            process_id=self.other_process.id,
        )
        self.store.add_runtime_instance(old)
        self.store.add_runtime_instance(other)
        process_before = self.store.get_process(self.process.id)
        state_before = self.store.get_process_state(self.process.id)
        counts_before = self.store.table_counts()

        new = self.store.start_runtime_instance(self.process.id, 50001)

        self.assertNotEqual(new.run_id, old.run_id)
        self.assertEqual(new.process_id, self.process.id)
        self.assertEqual(new.pid, 50001)
        self.assertEqual(new.state, "running")
        self.assertEqual(new.heartbeat_at, new.started_at)
        self.assertIsNone(new.stopped_at)
        self.assertEqual(self.store.get_runtime_instance(new.run_id), new)

        stored_old = self.store.get_runtime_instance(old.run_id)
        self.assertEqual(stored_old.state, "lost")
        self.assertEqual(stored_old.stop_reason, "stale_runtime_instance")
        self.assertIsNotNone(stored_old.stopped_at)
        self.assertEqual(
            self.store.get_runtime_instance(other.run_id).state,
            "running",
        )
        self.assertEqual(self.store.get_process(self.process.id), process_before)
        self.assertEqual(self.store.get_process_state(self.process.id), state_before)

        counts_after = self.store.table_counts()
        self.assertEqual(
            counts_after["runtime_instances"],
            counts_before["runtime_instances"] + 1,
        )
        for table_name in counts_before:
            if table_name != "runtime_instances":
                self.assertEqual(counts_after[table_name], counts_before[table_name])

    def test_start_runtime_instance_marks_stopping_instance_lost(self) -> None:
        old = self._instance(run_id="old-stopping", state="stopping")
        self.store.add_runtime_instance(old)
        new = self.store.start_runtime_instance(self.process.id, None)
        stored_old = self.store.get_runtime_instance(old.run_id)
        self.assertEqual(stored_old.state, "lost")
        self.assertEqual(stored_old.stop_reason, "stale_runtime_instance")
        self.assertEqual(new.state, "running")
        self.assertIsNone(new.pid)

    def test_start_runtime_instance_rejects_missing_process(self) -> None:
        with self.assertRaises(NotFoundError):
            self.store.start_runtime_instance("missing-process", 12345)
        self.assertEqual(self.store.table_counts()["runtime_instances"], 0)

    def test_start_runtime_instance_rolls_back_if_insert_fails(self) -> None:
        old = self._instance(run_id="old-rollback")
        self.store.add_runtime_instance(old)
        self.store._require_connection().execute(
            "CREATE TRIGGER fail_runtime_insert BEFORE INSERT ON runtime_instances "
            "BEGIN SELECT RAISE(ABORT, 'forced runtime insert failure'); END"
        )
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.start_runtime_instance(self.process.id, 50002)
        self.assertEqual(self.store.get_runtime_instance(old.run_id), old)
        self.assertEqual(
            [item.run_id for item in self.store.list_runtime_instances(self.process.id)],
            [old.run_id],
        )

    def test_finish_runtime_instance_only_marks_current_active_instance_stopped(self) -> None:
        active = self._instance(run_id="finish-me")
        self.store.add_runtime_instance(active)
        process_before = self.store.get_process(self.process.id)
        state_before = self.store.get_process_state(self.process.id)
        counts_before = self.store.table_counts()

        with self.assertRaises(ValueError):
            self.store.finish_runtime_instance(active.run_id, "lost", "must-not-fake")
        self.assertEqual(
            self.store.get_runtime_instance(active.run_id).state,
            "running",
        )

        finished = self.store.finish_runtime_instance(
            active.run_id,
            "stopped",
            "normal_exit",
        )

        self.assertEqual(finished.state, "stopped")
        self.assertEqual(finished.stop_reason, "normal_exit")
        self.assertIsNotNone(finished.stopped_at)
        self.assertEqual(self.store.get_runtime_instance(active.run_id), finished)
        self.assertEqual(self.store.get_process(self.process.id), process_before)
        self.assertEqual(self.store.get_process_state(self.process.id), state_before)
        counts_after = self.store.table_counts()
        self.assertEqual(counts_after["events"], counts_before["events"] + 1)
        for table_name in counts_before:
            if table_name != "events":
                self.assertEqual(counts_after[table_name], counts_before[table_name])
        normal_events = [
            event
            for event in self.store.list_events(self.process.id)
            if event.type == "runtime.instance.normal_exit"
        ]
        self.assertEqual(len(normal_events), 1)
        self.assertIsNone(normal_events[0].caused_by_event_id)
        self.assertIsNone(normal_events[0].input_id)
        self.assertEqual(normal_events[0].payload["stop_request_state"], "none")

        with self.assertRaises(StorageError):
            self.store.finish_runtime_instance(active.run_id, "stopped", "again")
        with self.assertRaises(NotFoundError):
            self.store.finish_runtime_instance("missing-run", "stopped", "normal_exit")

    def test_update_runtime_heartbeat_changes_only_target_instance(self) -> None:
        first = self.store.start_runtime_instance(self.process.id, 111)
        second = self.store.start_runtime_instance(self.other_process.id, 222)
        process_before = self.store.get_process(self.process.id)
        state_before = self.store.get_process_state(self.process.id)
        counts_before = self.store.table_counts()

        new_heartbeat = first.heartbeat_at + timedelta(seconds=7)
        updated = self.store.update_runtime_heartbeat(first.run_id, new_heartbeat)

        expected = replace(first, heartbeat_at=new_heartbeat)
        self.assertEqual(updated, expected)
        self.assertEqual(self.store.get_runtime_instance(first.run_id), expected)
        self.assertEqual(self.store.get_runtime_instance(second.run_id), second)
        self.assertEqual(self.store.get_process(self.process.id), process_before)
        self.assertEqual(self.store.get_process_state(self.process.id), state_before)
        self.assertEqual(self.store.table_counts(), counts_before)

    def test_update_runtime_heartbeat_rejects_non_running_states(self) -> None:
        for state in ("stopping", "stopped", "lost"):
            process = self.store.create_process(f"heartbeat-{state}")
            instance = self._instance(
                run_id=f"state-{state}",
                process_id=process.id,
                state=state,
            )
            self.store.add_runtime_instance(instance)
            with self.subTest(state=state):
                with self.assertRaises(StorageError):
                    self.store.update_runtime_heartbeat(
                        instance.run_id,
                        instance.heartbeat_at + timedelta(seconds=1),
                    )
                self.assertEqual(
                    self.store.get_runtime_instance(instance.run_id),
                    instance,
                )
        with self.assertRaises(NotFoundError):
            self.store.update_runtime_heartbeat("missing-runtime", BASE)

    def test_update_runtime_heartbeat_rejects_invalid_times(self) -> None:
        active = self.store.start_runtime_instance(self.process.id, 123)
        with self.subTest("naive"):
            with self.assertRaises(ValueError):
                self.store.update_runtime_heartbeat(
                    active.run_id,
                    datetime(2026, 12, 22, 8, 0),
                )
        with self.subTest("before-start"):
            with self.assertRaises(ValueError):
                self.store.update_runtime_heartbeat(
                    active.run_id,
                    active.started_at - timedelta(seconds=1),
                )
        self.assertEqual(self.store.get_runtime_instance(active.run_id), active)

    def test_update_runtime_heartbeat_rolls_back_on_update_failure(self) -> None:
        active = self.store.start_runtime_instance(self.process.id, 123)
        self.store._require_connection().execute(
            "CREATE TRIGGER fail_heartbeat_update BEFORE UPDATE OF heartbeat_at "
            "ON runtime_instances BEGIN SELECT RAISE(ABORT, 'forced heartbeat failure'); END"
        )
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.update_runtime_heartbeat(
                active.run_id,
                active.heartbeat_at + timedelta(seconds=1),
            )
        self.assertEqual(self.store.get_runtime_instance(active.run_id), active)

    def test_table_structure_contains_exact_runtime_fields(self) -> None:
        connection = self.store._require_connection()
        columns = [
            row["name"]
            for row in connection.execute("PRAGMA table_info(runtime_instances)")
        ]
        self.assertEqual(
            columns,
            [
                "run_id",
                "process_id",
                "pid",
                "state",
                "started_at",
                "heartbeat_at",
                "stopped_at",
                "stop_reason",
            ],
        )
        pid_column = next(
            row
            for row in connection.execute("PRAGMA table_info(runtime_instances)")
            if row["name"] == "pid"
        )
        self.assertEqual(pid_column["notnull"], 0)
        table_sql = connection.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?",
            ("runtime_instances",),
        ).fetchone()["sql"]
        self.assertIn("pid IS NULL OR pid > 0", table_sql)
        indexes = {
            row["name"]: row
            for row in connection.execute("PRAGMA index_list(runtime_instances)")
        }
        self.assertIn("idx_runtime_instances_process_id", indexes)
        self.assertIn("idx_runtime_instances_started_at", indexes)
        self.assertIn("uq_runtime_instances_active", indexes)
        self.assertEqual(indexes["idx_runtime_instances_process_id"]["unique"], 0)
        self.assertEqual(indexes["idx_runtime_instances_started_at"]["unique"], 0)
        self.assertEqual(indexes["uq_runtime_instances_active"]["unique"], 1)
        index_sql = connection.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?",
            ("uq_runtime_instances_active",),
        ).fetchone()["sql"]
        self.assertIn("WHERE state IN", index_sql)
        self.assertIn("'running'", index_sql)
        self.assertIn("'stopping'", index_sql)
        foreign_keys = connection.execute(
            "PRAGMA foreign_key_list(runtime_instances)"
        ).fetchall()
        self.assertEqual(len(foreign_keys), 1)
        self.assertEqual(foreign_keys[0]["from"], "process_id")
        self.assertEqual(foreign_keys[0]["table"], "processes")
        self.assertEqual(foreign_keys[0]["on_delete"], "RESTRICT")

    def test_add_get_and_list_runtime_instances(self) -> None:
        process_state_before = self.store.get_process_state(self.process.id)
        first = self._instance(run_id="run-1", seconds=0)
        second = self._instance(run_id="run-2", seconds=10, state="stopped")
        self.store.add_runtime_instance(first)
        self.store.add_runtime_instance(second)

        self.assertEqual(self.store.get_runtime_instance("run-1"), first)
        self.assertEqual(
            self.store.list_runtime_instances(self.process.id),
            [first, second],
        )
        self.assertIsNone(self.store.get_runtime_instance("missing-run"))
        self.assertEqual(self.store.get_process_state(self.process.id), process_state_before)

    def test_nullable_pid_round_trips_through_add_get_and_list(self) -> None:
        null_pid = replace(self._instance(run_id="null-pid", seconds=0), pid=None)
        one_pid = replace(
            self._instance(run_id="one-pid", state="stopped", seconds=10),
            pid=1,
        )
        self.store.add_runtime_instance(null_pid)
        self.store.add_runtime_instance(one_pid)

        self.assertEqual(self.store.get_runtime_instance("null-pid"), null_pid)
        self.assertIsNone(self.store.get_runtime_instance("null-pid").pid)
        listed = self.store.list_runtime_instances(self.process.id)
        self.assertEqual([item.run_id for item in listed], ["null-pid", "one-pid"])
        self.assertEqual([item.pid for item in listed], [None, 1])

    def test_same_process_cannot_have_two_active_instances(self) -> None:
        self.store.add_runtime_instance(
            replace(self._instance(run_id="active-running"), pid=None)
        )
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.add_runtime_instance(
                self._instance(run_id="active-stopping", state="stopping")
            )

    def test_terminal_instances_are_historical_and_allowed(self) -> None:
        self.store.add_runtime_instance(self._instance(run_id="active"))
        stopped = self._instance(run_id="finished", state="stopped", seconds=10)
        lost = self._instance(run_id="crashed", state="lost", seconds=20)
        self.store.add_runtime_instance(stopped)
        self.store.add_runtime_instance(lost)
        self.assertEqual(
            [item.run_id for item in self.store.list_runtime_instances(self.process.id)],
            ["active", "finished", "crashed"],
        )

    def test_different_processes_may_each_have_an_active_instance(self) -> None:
        self.store.add_runtime_instance(self._instance(run_id="one"))
        self.store.add_runtime_instance(
            self._instance(run_id="two", process_id=self.other_process.id)
        )
        self.assertEqual(len(self.store.list_runtime_instances(self.process.id)), 1)
        self.assertEqual(len(self.store.list_runtime_instances(self.other_process.id)), 1)

    def test_missing_process_is_rejected(self) -> None:
        with self.assertRaises(NotFoundError):
            self.store.add_runtime_instance(
                self._instance(run_id="orphan", process_id="missing-process")
            )
        connection = self.store._require_connection()
        with self.assertRaises(sqlite3.IntegrityError):
            connection.execute(
                "INSERT INTO runtime_instances (run_id, process_id, pid, state, "
                "started_at, heartbeat_at, stopped_at, stop_reason) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    "orphan-raw",
                    "missing-process",
                    1,
                    "running",
                    "2026-12-22T08:00:00.000000+00:00",
                    "2026-12-22T08:00:01.000000+00:00",
                    None,
                    None,
                ),
            )

    def test_database_rejects_invalid_state_and_inconsistent_stopped_at(self) -> None:
        connection = self.store._require_connection()
        base_sql = (
            "INSERT INTO runtime_instances (run_id, process_id, pid, state, "
            "started_at, heartbeat_at, stopped_at, stop_reason) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
        )
        with self.assertRaises(sqlite3.IntegrityError):
            connection.execute(
                base_sql,
                (
                    "bad-state",
                    self.process.id,
                    1,
                    "paused",
                    "2026-12-22T08:00:00.000000+00:00",
                    "2026-12-22T08:00:01.000000+00:00",
                    None,
                    None,
                ),
            )
        with self.assertRaises(sqlite3.IntegrityError):
            connection.execute(
                base_sql,
                (
                    "missing-stop-time",
                    self.process.id,
                    1,
                    "stopped",
                    "2026-12-22T08:00:00.000000+00:00",
                    "2026-12-22T08:00:01.000000+00:00",
                    None,
                    None,
                ),
            )
        with self.assertRaises(sqlite3.IntegrityError):
            connection.execute(
                base_sql,
                (
                    "unexpected-stop-time",
                    self.process.id,
                    1,
                    "running",
                    "2026-12-22T08:00:00.000000+00:00",
                    "2026-12-22T08:00:01.000000+00:00",
                    "2026-12-22T08:00:02.000000+00:00",
                    None,
                ),
            )
        self.assertEqual(self.store.list_runtime_instances(self.process.id), [])

    def test_database_rejects_nonpositive_pid(self) -> None:
        connection = self.store._require_connection()
        base_sql = (
            "INSERT INTO runtime_instances (run_id, process_id, pid, state, "
            "started_at, heartbeat_at, stopped_at, stop_reason) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
        )
        for invalid_pid in (0, -1):
            with self.subTest(pid=invalid_pid):
                with self.assertRaises(sqlite3.IntegrityError):
                    connection.execute(
                        base_sql,
                        (
                            f"bad-pid-{invalid_pid}",
                            self.process.id,
                            invalid_pid,
                            "running",
                            "2026-12-22T08:00:00.000000+00:00",
                            "2026-12-22T08:00:01.000000+00:00",
                            None,
                            None,
                        ),
                    )
        self.assertEqual(self.store.list_runtime_instances(self.process.id), [])

    def test_run_id_is_unique(self) -> None:
        self.store.add_runtime_instance(self._instance(run_id="duplicate"))
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.add_runtime_instance(
                self._instance(run_id="duplicate", state="stopped", seconds=10)
            )

    def test_runtime_timestamps_round_trip_as_utc(self) -> None:
        instance = self._instance(run_id="utc-check")
        self.store.add_runtime_instance(instance)
        loaded = self.store.get_runtime_instance("utc-check")
        self.assertEqual(loaded.started_at.utcoffset(), timedelta(0))
        self.assertEqual(loaded.heartbeat_at.utcoffset(), timedelta(0))
        self.assertEqual(loaded, instance)


class RuntimeStopRequestPersistenceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.store = SQLiteStore(":memory:").initialize()
        self.process = self.store.create_process("stop-node")
        self.runtime = self.store.start_runtime_instance(self.process.id, 1001)

    def _event(self, event_type: str) -> list:
        return [
            event
            for event in self.store.list_events(self.process.id)
            if event.type == event_type
        ]

    def _snapshot(self):
        connection = self.store._require_connection()
        return {
            table: [
                tuple(row)
                for row in connection.execute(
                    f"SELECT * FROM {table} ORDER BY rowid"
                )
            ]
            for table in sorted(self.store.table_counts())
        }

    def _insert_invalid_request(
        self,
        payload_json: str = '{"schema":999,"run_id":"wrong","reason":7}',
    ) -> str:
        request_id = runtime_stop_request_input_id(self.runtime.run_id)
        self.store._require_connection().execute(
            "INSERT INTO inputs (id, process_id, kind, payload_json, source_type, "
            "source_id, received_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                request_id,
                self.process.id,
                RUNTIME_STOP_REQUEST_KIND,
                payload_json,
                "test",
                None,
                datetime.now(timezone.utc).isoformat(timespec="microseconds"),
            ),
        )
        return request_id

    def _insert_unparseable_event(
        self,
        event_type: str,
        *,
        input_id: str | None = None,
        cause_event_id: str | None = None,
    ) -> str:
        event_id = f"unparseable-{time.time_ns()}"
        self.store._require_connection().execute(
            "INSERT INTO events (id, process_id, type, payload_json, occurred_at, "
            "source_type, source_id, input_id, mechanism_id, relation_id, "
            "caused_by_event_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                event_id,
                self.process.id,
                event_type,
                "{not-json",
                datetime.now(timezone.utc).isoformat(timespec="microseconds"),
                "test",
                None,
                input_id,
                None,
                None,
                cause_event_id,
            ),
        )
        return event_id

    def _add_other_input(self) -> str:
        return self.store.add_input(
            self.process.id,
            "task",
            {"purpose": "d1-run-boundary"},
            source_type="test",
        ).id

    def _add_cross_process_input_event(self, request_id: str) -> None:
        other_process = self.store.create_process("cross-process-event")
        self.store.append_event(
            other_process.id,
            "other.event",
            {},
            input_id=request_id,
            caused_by_event_id=None,
        )

    def _force_runtime_state(
        self,
        state: str,
        stop_reason: str | None = None,
    ) -> None:
        stopped_at = (
            datetime.now(timezone.utc).isoformat(timespec="microseconds")
            if state in ("stopped", "lost")
            else None
        )
        self.store._require_connection().execute(
            "UPDATE runtime_instances SET state = ?, stopped_at = ?, "
            "stop_reason = ? WHERE run_id = ?",
            (state, stopped_at, stop_reason, self.runtime.run_id),
        )

    def test_request_stop_writes_only_input_and_is_idempotent(self) -> None:
        events_before = self.store.table_counts()["events"]
        runtime_before = self.store.get_runtime_instance(self.runtime.run_id)

        submitted, created = self.store.request_runtime_stop(
            self.process.id,
            self.runtime.run_id,
            "requested by test",
            source_type="harness",
            source_id="test-1",
        )

        self.assertTrue(created)
        self.assertEqual(submitted.id, runtime_stop_request_input_id(self.runtime.run_id))
        self.assertEqual(self.store.table_counts()["events"], events_before)
        self.assertEqual(
            self.store.get_runtime_instance(self.runtime.run_id),
            runtime_before,
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "submitted")
        self.assertIsNone(view.content_error)
        self.assertEqual(view.reason, "requested by test")

        same, created_again = self.store.request_runtime_stop(
            self.process.id,
            self.runtime.run_id,
            "requested by test",
            source_type="harness",
            source_id="test-1",
        )
        self.assertFalse(created_again)
        self.assertEqual(same.id, submitted.id)
        self.assertEqual(self.store.table_counts()["inputs"], 1)
        self.assertEqual(self.store.table_counts()["events"], events_before)

        with self.assertRaises(StopRequestConflictError):
            self.store.request_runtime_stop(
                self.process.id,
                self.runtime.run_id,
                "different reason",
                source_type="harness",
                source_id="test-1",
            )
        with self.assertRaises(StopRequestConflictError):
            self.store.request_runtime_stop(
                self.process.id,
                self.runtime.run_id,
                "requested by test",
                source_type="harness",
                source_id="other-source",
            )
        self.assertEqual(self.store.table_counts()["inputs"], 1)

    def test_request_stop_requires_running_target_and_correct_process(self) -> None:
        other_process = self.store.create_process("other-node")
        other_runtime = self.store.start_runtime_instance(other_process.id, 2002)
        self.store.finish_runtime_instance(
            other_runtime.run_id,
            "stopped",
            "normal_exit",
        )
        with self.assertRaises(StorageError):
            self.store.request_runtime_stop(
                other_process.id,
                other_runtime.run_id,
                None,
            )
        with self.assertRaises(StorageError):
            self.store.request_runtime_stop(
                other_process.id,
                self.runtime.run_id,
                None,
            )
        self.assertEqual(self.store.table_counts()["inputs"], 0)

    def test_stop_lifecycle_events_have_explicit_causes(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        read = self.store.mark_runtime_stop_read(self.runtime.run_id)
        read_events = self._event(RUNTIME_STOP_REQUEST_READ)
        self.assertEqual(len(read_events), 1)
        self.assertIsNone(read_events[0].caused_by_event_id)
        self.assertEqual(read_events[0].input_id, read.request_id)
        self.assertEqual(read.state, "read")

        accepted = self.store.accept_runtime_stop(self.runtime.run_id)
        accepted_events = self._event(RUNTIME_STOP_REQUEST_ACCEPTED)
        self.assertEqual(len(accepted_events), 1)
        self.assertEqual(accepted_events[0].caused_by_event_id, read_events[0].id)
        self.assertEqual(self.store.get_runtime_instance(self.runtime.run_id).state, "stopping")
        self.assertEqual(accepted.state, "accepted")

        stopped = self.store.complete_runtime_stop(self.runtime.run_id)
        completed_events = self._event(RUNTIME_STOP_REQUEST_COMPLETED)
        self.assertEqual(len(completed_events), 1)
        self.assertEqual(
            completed_events[0].caused_by_event_id,
            accepted_events[0].id,
        )
        self.assertEqual(stopped.state, "stopped")
        self.assertEqual(stopped.stop_reason, "stop_requested")
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "completed")
        self.assertEqual(view.conflict_reasons, ())

        self.store.mark_runtime_stop_read(self.runtime.run_id)
        self.store.accept_runtime_stop(self.runtime.run_id)
        self.store.complete_runtime_stop(self.runtime.run_id)
        self.assertEqual(len(self._event(RUNTIME_STOP_REQUEST_READ)), 1)
        self.assertEqual(len(self._event(RUNTIME_STOP_REQUEST_ACCEPTED)), 1)
        self.assertEqual(len(self._event(RUNTIME_STOP_REQUEST_COMPLETED)), 1)

    def test_invalid_request_is_rejected_without_read_or_state_change(self) -> None:
        request_id = runtime_stop_request_input_id(self.runtime.run_id)
        self.store._require_connection().execute(
            "INSERT INTO inputs (id, process_id, kind, payload_json, source_type, "
            "source_id, received_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                request_id,
                self.process.id,
                RUNTIME_STOP_REQUEST_KIND,
                '{"schema":999,"run_id":"wrong","reason":7}',
                "test",
                None,
                datetime.now(timezone.utc).isoformat(timespec="microseconds"),
            ),
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertIsNotNone(view.content_error)
        rejected = self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(rejected.state, "rejected")
        rejected_events = self._event(RUNTIME_STOP_REQUEST_REJECTED)
        self.assertEqual(len(rejected_events), 1)
        self.assertIsNone(rejected_events[0].caused_by_event_id)
        self.assertEqual(self.store.get_runtime_instance(self.runtime.run_id).state, "running")
        self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(len(self._event(RUNTIME_STOP_REQUEST_REJECTED)), 1)

    def test_unreadable_request_payload_is_not_rejected(self) -> None:
        request_id = runtime_stop_request_input_id(self.runtime.run_id)
        self.store._require_connection().execute(
            "INSERT INTO inputs (id, process_id, kind, payload_json, source_type, "
            "source_id, received_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                request_id,
                self.process.id,
                RUNTIME_STOP_REQUEST_KIND,
                "{not-json",
                "test",
                None,
                datetime.now(timezone.utc).isoformat(timespec="microseconds"),
            ),
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertTrue(view.payload_unreadable)
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)

    def test_reject_runtime_stop_allows_isolated_content_failure(self) -> None:
        request_id = self._insert_invalid_request()
        rejected = self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(rejected.state, "rejected")
        events = self._event(RUNTIME_STOP_REQUEST_REJECTED)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].input_id, request_id)
        self.assertIsNone(events[0].caused_by_event_id)
        self.assertEqual(
            self.store.get_runtime_instance(self.runtime.run_id).state,
            "running",
        )

    def test_reject_runtime_stop_is_idempotent_after_rejected(self) -> None:
        request_id = self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        before = self._snapshot()
        repeated = self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(repeated.state, "rejected")
        self.assertEqual(repeated.request_id, request_id)
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(len(self._event(RUNTIME_STOP_REQUEST_REJECTED)), 1)

    def test_reject_runtime_stop_blocks_unknown_event_without_write(self) -> None:
        request_id = self._insert_invalid_request()
        self.store.append_event(
            self.process.id,
            "runtime.stop_request.unknown",
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=request_id,
            caused_by_event_id=None,
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(self._event(RUNTIME_STOP_REQUEST_REJECTED), [])

    def test_reject_runtime_stop_blocks_unparseable_event_without_write(self) -> None:
        request_id = self._insert_invalid_request()
        self.store._require_connection().execute(
            "INSERT INTO events (id, process_id, type, payload_json, occurred_at, "
            "source_type, source_id, input_id, mechanism_id, relation_id, "
            "caused_by_event_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "unparseable-stop-event",
                self.process.id,
                RUNTIME_STOP_REQUEST_READ,
                "{not-json",
                datetime.now(timezone.utc).isoformat(timespec="microseconds"),
                "test",
                None,
                request_id,
                None,
                None,
                None,
            ),
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)
        rejected_count = self.store._require_connection().execute(
            "SELECT COUNT(*) FROM events WHERE type = ?",
            (RUNTIME_STOP_REQUEST_REJECTED,),
        ).fetchone()[0]
        self.assertEqual(rejected_count, 0)

    def test_reject_runtime_stop_blocks_duplicate_event_without_write(self) -> None:
        request_id = self._insert_invalid_request()
        for _ in range(2):
            self.store.append_event(
                self.process.id,
                RUNTIME_STOP_REQUEST_READ,
                {"schema": 1, "run_id": self.runtime.run_id},
                input_id=request_id,
                caused_by_event_id=None,
            )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(self._event(RUNTIME_STOP_REQUEST_REJECTED), [])

    def test_reject_runtime_stop_blocks_wrong_cause_without_write(self) -> None:
        request_id = self._insert_invalid_request()
        self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_ACCEPTED,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=request_id,
            caused_by_event_id=None,
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(self._event(RUNTIME_STOP_REQUEST_REJECTED), [])

    def test_reject_runtime_stop_blocks_unrelated_event_without_write(self) -> None:
        request_id = self._insert_invalid_request()
        self.store.append_event(
            self.process.id,
            "other.event",
            {"run_id": self.runtime.run_id},
            input_id=request_id,
            caused_by_event_id=None,
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertEqual(
            view.conflict_reasons,
            ("invalid_stop_request_content",),
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(self._event(RUNTIME_STOP_REQUEST_REJECTED), [])

    def test_read_stop_phase_does_not_write_when_rejection_conflicts(self) -> None:
        request_id = self._insert_invalid_request()
        self.store.append_event(
            self.process.id,
            "runtime.stop_request.unknown",
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=request_id,
            caused_by_event_id=None,
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            node_runtime._read_stop_phase(self.store, self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(self._event(RUNTIME_STOP_REQUEST_REJECTED), [])

    def test_reject_runtime_stop_blocks_unlinked_read_for_same_run(self) -> None:
        self._insert_invalid_request()
        self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_READ,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=None,
            caused_by_event_id=None,
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertEqual(
            view.conflict_reasons,
            ("invalid_stop_request_content",),
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(self._event(RUNTIME_STOP_REQUEST_REJECTED), [])

    def test_reject_runtime_stop_blocks_other_input_accepted_for_same_run(self) -> None:
        self._insert_invalid_request()
        other_input_id = self._add_other_input()
        self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_ACCEPTED,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=other_input_id,
            caused_by_event_id=None,
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertEqual(
            view.conflict_reasons,
            ("invalid_stop_request_content",),
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(self._event(RUNTIME_STOP_REQUEST_REJECTED), [])

    def test_reject_runtime_stop_blocks_unlinked_unknown_lifecycle_for_same_run(self) -> None:
        self._insert_invalid_request()
        self.store.append_event(
            self.process.id,
            "runtime.lifecycle.unknown",
            {"run_id": self.runtime.run_id},
            input_id=None,
            caused_by_event_id=None,
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertEqual(
            view.conflict_reasons,
            ("invalid_stop_request_content",),
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)

    def test_reject_runtime_stop_blocks_other_input_unknown_lifecycle_for_same_run(self) -> None:
        self._insert_invalid_request()
        other_input_id = self._add_other_input()
        self.store.append_event(
            self.process.id,
            "runtime.lifecycle.unknown",
            {"run_id": self.runtime.run_id},
            input_id=other_input_id,
            caused_by_event_id=None,
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertEqual(
            view.conflict_reasons,
            ("invalid_stop_request_content",),
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)

    def test_reject_runtime_stop_blocks_unparsed_unlinked_lifecycle_for_same_run(self) -> None:
        self._insert_invalid_request()
        self._insert_unparseable_event(RUNTIME_STOP_REQUEST_READ)
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertEqual(
            view.conflict_reasons,
            ("invalid_stop_request_content",),
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)

    def test_reject_runtime_stop_blocks_residual_caused_by_rejected(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        rejected = self._event(RUNTIME_STOP_REQUEST_REJECTED)[0]
        self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_ACCEPTED,
            {"schema": 1, "run_id": "other-run"},
            input_id=None,
            caused_by_event_id=rejected.id,
        )
        self.assertEqual(
            self.store.get_runtime_stop_request(self.runtime.run_id).state,
            "rejected",
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(len(self._event(RUNTIME_STOP_REQUEST_REJECTED)), 1)

    def test_reject_runtime_stop_allows_other_run_lifecycle_event(self) -> None:
        self._insert_invalid_request()
        self.store.append_event(
            self.process.id,
            RUNTIME_NORMAL_EXIT_EVENT,
            {
                "schema": 1,
                "run_id": "other-run",
                "stop_reason": "normal_exit",
                "stopped_at": datetime.now(timezone.utc).isoformat(),
                "stop_request_id": None,
                "stop_request_state": "none",
            },
            input_id=None,
            caused_by_event_id=None,
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(
            view.conflict_reasons,
            ("invalid_stop_request_content",),
        )
        rejected = self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(rejected.state, "rejected")
        self.assertEqual(len(self._event(RUNTIME_STOP_REQUEST_REJECTED)), 1)
        self.assertEqual(len(self._event(RUNTIME_NORMAL_EXIT_EVENT)), 1)

    def test_reject_runtime_stop_allows_other_process_lifecycle_event(self) -> None:
        self._insert_invalid_request()
        other_process = self.store.create_process("other-d1-process")
        self.store.append_event(
            other_process.id,
            RUNTIME_STOP_REQUEST_READ,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=None,
            caused_by_event_id=None,
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(
            view.conflict_reasons,
            ("invalid_stop_request_content",),
        )
        rejected = self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(rejected.state, "rejected")
        self.assertEqual(len(self._event(RUNTIME_STOP_REQUEST_REJECTED)), 1)

    def test_reject_runtime_stop_blocks_after_same_run_normal_exit(self) -> None:
        self._insert_invalid_request()
        self.store.append_event(
            self.process.id,
            RUNTIME_NORMAL_EXIT_EVENT,
            {
                "schema": 1,
                "run_id": self.runtime.run_id,
                "stop_reason": "normal_exit",
                "stopped_at": datetime.now(timezone.utc).isoformat(),
                "stop_request_id": None,
                "stop_request_state": "none",
            },
            input_id=None,
            caused_by_event_id=None,
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(self._event(RUNTIME_STOP_REQUEST_REJECTED), [])

    def test_finish_content_invalid_blocks_unlinked_run_lifecycle_event(self) -> None:
        self._insert_invalid_request()
        self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_READ,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=None,
            caused_by_event_id=None,
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.finish_runtime_instance(
                self.runtime.run_id,
                "stopped",
                "normal_exit",
            )
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(
            self.store.get_runtime_instance(self.runtime.run_id).state,
            "running",
        )
        self.assertEqual(self._event(RUNTIME_STOP_REQUEST_REJECTED), [])
        self.assertEqual(self._event(RUNTIME_NORMAL_EXIT_EVENT), [])

    def test_reject_after_rejected_and_normal_exit_is_idempotent(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        self.store.finish_runtime_instance(
            self.runtime.run_id,
            "stopped",
            "normal_exit",
        )
        before = self._snapshot()
        repeated = self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(repeated.state, "rejected")
        self.assertIsNotNone(repeated.normal_exit_event_id)
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(len(self._event(RUNTIME_STOP_REQUEST_REJECTED)), 1)
        self.assertEqual(len(self._event(RUNTIME_NORMAL_EXIT_EVENT)), 1)

    def test_node_read_rejected_does_not_bypass_unlinked_run_event(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_READ,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=None,
            caused_by_event_id=None,
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            node_runtime._read_stop_phase(self.store, self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)

    def test_finish_rejected_state_does_not_bypass_unlinked_run_event(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_READ,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=None,
            caused_by_event_id=None,
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.finish_runtime_instance(
                self.runtime.run_id,
                "stopped",
                "normal_exit",
            )
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(self._event(RUNTIME_NORMAL_EXIT_EVENT), [])

    def test_reject_after_rejected_blocks_unparseable_nonruntime_cause_rejected(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        rejected = self._event(RUNTIME_STOP_REQUEST_REJECTED)[0]
        self._insert_unparseable_event("other.event", cause_event_id=rejected.id)
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)

    def test_reject_after_rejected_blocks_unparseable_runtime_cause_rejected(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        rejected = self._event(RUNTIME_STOP_REQUEST_REJECTED)[0]
        self._insert_unparseable_event(
            RUNTIME_STOP_REQUEST_READ,
            cause_event_id=rejected.id,
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)

    def test_reject_after_rejected_and_normal_blocks_unparseable_cause_rejected(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        self.store.finish_runtime_instance(
            self.runtime.run_id,
            "stopped",
            "normal_exit",
        )
        rejected = self._event(RUNTIME_STOP_REQUEST_REJECTED)[0]
        self._insert_unparseable_event("other.event", cause_event_id=rejected.id)
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)

    def test_reject_after_rejected_and_normal_blocks_unparseable_cause_normal(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        self.store.finish_runtime_instance(
            self.runtime.run_id,
            "stopped",
            "normal_exit",
        )
        normal_event = self._event(RUNTIME_NORMAL_EXIT_EVENT)[0]
        self._insert_unparseable_event("other.event", cause_event_id=normal_event.id)
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)

    def test_finish_rejected_blocks_unparseable_cause_rejected(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        rejected = self._event(RUNTIME_STOP_REQUEST_REJECTED)[0]
        self._insert_unparseable_event("other.event", cause_event_id=rejected.id)
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.finish_runtime_instance(
                self.runtime.run_id,
                "stopped",
                "normal_exit",
            )
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(
            self.store.get_runtime_instance(self.runtime.run_id).state,
            "running",
        )

    def test_node_read_rejected_blocks_unparseable_cause_rejected(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        rejected = self._event(RUNTIME_STOP_REQUEST_REJECTED)[0]
        self._insert_unparseable_event("other.event", cause_event_id=rejected.id)
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            node_runtime._read_stop_phase(self.store, self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)

    def test_reject_after_rejected_ignores_unparseable_cause_other_run(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        other_run_event = self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_READ,
            {"schema": 1, "run_id": "other-run"},
            input_id=None,
            caused_by_event_id=None,
        )
        self._insert_unparseable_event(
            "other.event",
            cause_event_id=other_run_event.id,
        )
        before = self._snapshot()
        repeated = self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(repeated.state, "rejected")
        self.assertEqual(self._snapshot(), before)

    def test_reject_idempotent_blocks_cross_process_input_event(self) -> None:
        request_id = self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        self._add_cross_process_input_event(request_id)
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)

    def test_reject_idempotent_blocks_cross_process_input_event_after_normal(self) -> None:
        request_id = self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        self.store.finish_runtime_instance(
            self.runtime.run_id,
            "stopped",
            "normal_exit",
        )
        self._add_cross_process_input_event(request_id)
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)

    def test_finish_rejected_blocks_cross_process_input_event(self) -> None:
        request_id = self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        self._add_cross_process_input_event(request_id)
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.finish_runtime_instance(
                self.runtime.run_id,
                "stopped",
                "normal_exit",
            )
        self.assertEqual(self._snapshot(), before)

    def test_node_read_rejected_blocks_cross_process_input_event(self) -> None:
        request_id = self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        self._add_cross_process_input_event(request_id)
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            node_runtime._read_stop_phase(self.store, self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)

    def test_reject_idempotent_ignores_other_process_event_without_input(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        other_process = self.store.create_process("other-process-no-input")
        self.store.append_event(
            other_process.id,
            RUNTIME_STOP_REQUEST_READ,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=None,
            caused_by_event_id=None,
        )
        before = self._snapshot()
        repeated = self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(repeated.state, "rejected")
        self.assertEqual(self._snapshot(), before)

    def test_recovery_blocks_unlinked_read_for_submitted_request(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_READ,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=None,
            caused_by_event_id=None,
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.start_runtime_instance(self.process.id, 2001)
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(
            self.store.get_runtime_instance(self.runtime.run_id).state,
            "running",
        )

    def test_recovery_blocks_unlinked_unknown_lifecycle_event(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.append_event(
            self.process.id,
            "runtime.lifecycle.unknown",
            {"run_id": self.runtime.run_id},
            input_id=None,
            caused_by_event_id=None,
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.start_runtime_instance(self.process.id, 2002)
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(
            self.store.get_runtime_instance(self.runtime.run_id).state,
            "running",
        )

    def test_recovery_allows_validated_read_and_accepted(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        read = self.store.mark_runtime_stop_read(self.runtime.run_id)
        new_read = self.store.start_runtime_instance(self.process.id, 2003)
        self.assertEqual(
            self.store.get_runtime_instance(self.runtime.run_id).state,
            "lost",
        )
        read_view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(read_view.state, "abandoned")
        abandoned_read = self._event(RUNTIME_STOP_REQUEST_ABANDONED)
        self.assertEqual(abandoned_read[-1].caused_by_event_id, read.read_event_id)
        self.assertNotEqual(new_read.run_id, self.runtime.run_id)

        second_process = self.store.create_process("recovery-accepted")
        second_runtime = self.store.start_runtime_instance(second_process.id, 2004)
        self.store.request_runtime_stop(second_process.id, second_runtime.run_id, None)
        self.store.mark_runtime_stop_read(second_runtime.run_id)
        accepted = self.store.accept_runtime_stop(second_runtime.run_id)
        new_accepted = self.store.start_runtime_instance(second_process.id, 2005)
        self.assertEqual(
            self.store.get_runtime_instance(second_runtime.run_id).state,
            "lost",
        )
        accepted_view = self.store.get_runtime_stop_request(second_runtime.run_id)
        self.assertEqual(accepted_view.state, "abandoned")
        abandoned = [
            event
            for event in self.store.list_events(second_process.id)
            if event.type == RUNTIME_STOP_REQUEST_ABANDONED
        ]
        self.assertEqual(abandoned[-1].caused_by_event_id, accepted.accepted_event_id)
        self.assertNotEqual(new_accepted.run_id, second_runtime.run_id)

    def test_recovery_blocks_extra_event_caused_by_valid_read(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.mark_runtime_stop_read(self.runtime.run_id)
        read_event = self._event(RUNTIME_STOP_REQUEST_READ)[0]
        self.store.append_event(
            self.process.id,
            "other.event",
            {},
            input_id=None,
            caused_by_event_id=read_event.id,
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.start_runtime_instance(self.process.id, 2006)
        self.assertEqual(self._snapshot(), before)

    def test_recovery_blocks_extra_event_caused_by_valid_accepted(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.mark_runtime_stop_read(self.runtime.run_id)
        self.store.accept_runtime_stop(self.runtime.run_id)
        accepted_event = self._event(RUNTIME_STOP_REQUEST_ACCEPTED)[0]
        self.store.append_event(
            self.process.id,
            "other.event",
            {},
            input_id=None,
            caused_by_event_id=accepted_event.id,
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.start_runtime_instance(self.process.id, 2007)
        self.assertEqual(self._snapshot(), before)

    def test_terminated_recovery_blocks_unlinked_read(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_READ,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=None,
            caused_by_event_id=None,
        )
        self.store.set_process_lifecycle(self.process.id, "terminated")
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.start_runtime_instance(self.process.id, 2008)
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(
            self.store.get_runtime_instance(self.runtime.run_id).state,
            "running",
        )

    def test_recovery_ignores_other_run_and_process_events(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_READ,
            {"schema": 1, "run_id": "other-run"},
            input_id=None,
            caused_by_event_id=None,
        )
        other_process = self.store.create_process("recovery-other-process")
        self.store.append_event(
            other_process.id,
            RUNTIME_STOP_REQUEST_READ,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=None,
            caused_by_event_id=None,
        )
        new = self.store.start_runtime_instance(self.process.id, 2009)
        self.assertEqual(
            self.store.get_runtime_instance(self.runtime.run_id).state,
            "lost",
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "abandoned")
        self.assertNotEqual(new.run_id, self.runtime.run_id)

    def test_recovery_blocks_hidden_normal_exit_without_request(self) -> None:
        self.store.append_event(
            self.process.id,
            RUNTIME_NORMAL_EXIT_EVENT,
            {
                "schema": 1,
                "run_id": self.runtime.run_id,
                "stop_reason": "normal_exit",
                "stopped_at": datetime.now(timezone.utc).isoformat(),
                "stop_request_id": None,
                "stop_request_state": "none",
            },
            input_id=None,
            caused_by_event_id=None,
        )
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.start_runtime_instance(self.process.id, 2010)
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(
            self.store.get_runtime_instance(self.runtime.run_id).state,
            "running",
        )

    def test_rejected_event_with_valid_content_is_conflict(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_REJECTED,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=runtime_stop_request_input_id(self.runtime.run_id),
            caused_by_event_id=None,
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertIn("rejected_without_content_error", view.conflict_reasons)
        before = self._snapshot()
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.reject_runtime_stop(self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)
        with self.assertRaises(RuntimeStopRequestConflict):
            node_runtime._read_stop_phase(self.store, self.runtime.run_id)
        self.assertEqual(self._snapshot(), before)

    def test_invalid_content_with_rejected_event_is_legal(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "rejected")
        self.assertEqual(view.conflict_reasons, ())
        self.assertIsNotNone(view.content_error)
        self.assertIsNotNone(view.rejected_event_id)

    def test_rejected_with_stopping_runtime_is_conflict(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        self._force_runtime_state("stopping")
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertIn("stopping_without_accepted", view.conflict_reasons)

    def test_rejected_with_stopped_stop_requested_is_conflict(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        self._force_runtime_state("stopped", "stop_requested")
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertIn("completed_missing", view.conflict_reasons)

    def test_rejected_with_unknown_stop_reason_is_conflict(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        self._force_runtime_state("stopped", "unexpected_reason")
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertIn("runtime_stop_reason_mismatch", view.conflict_reasons)

    def test_rejected_with_lost_runtime_is_legal(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        self._force_runtime_state("lost", "stale_runtime_instance")
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "rejected")
        self.assertEqual(view.conflict_reasons, ())
        self.assertEqual(self._event(RUNTIME_STOP_REQUEST_ABANDONED), [])

    def test_rejected_with_normal_exit_is_legal(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        self.store.finish_runtime_instance(
            self.runtime.run_id,
            "stopped",
            "normal_exit",
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        normal_events = self._event(RUNTIME_NORMAL_EXIT_EVENT)
        self.assertEqual(view.state, "rejected")
        self.assertEqual(view.conflict_reasons, ())
        self.assertEqual(len(normal_events), 1)
        self.assertEqual(view.normal_exit_event_id, normal_events[0].id)
        self.assertEqual(
            normal_events[0].payload["stop_request_state"],
            "rejected",
        )
        self.assertEqual(self._event(RUNTIME_STOP_REQUEST_ABANDONED), [])

    def test_rejected_normal_exit_prestate_mismatch_is_conflict(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        self.store.finish_runtime_instance(
            self.runtime.run_id,
            "stopped",
            "normal_exit",
        )
        normal_event = self._event(RUNTIME_NORMAL_EXIT_EVENT)[0]
        payload = json.loads(json.dumps(normal_event.payload))
        payload["stop_request_state"] = "read"
        self.store._require_connection().execute(
            "UPDATE events SET payload_json = ? WHERE id = ?",
            (json.dumps(payload), normal_event.id),
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertIn("normal_exit_state_mismatch", view.conflict_reasons)

    def test_duplicate_normal_exit_for_same_run_is_conflict(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        self.store.finish_runtime_instance(
            self.runtime.run_id,
            "stopped",
            "normal_exit",
        )
        linked = self._event(RUNTIME_NORMAL_EXIT_EVENT)[0]
        self.store.append_event(
            self.process.id,
            RUNTIME_NORMAL_EXIT_EVENT,
            dict(linked.payload),
            input_id=None,
            caused_by_event_id=None,
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertIn("duplicate_event", view.conflict_reasons)
        self.assertIn("normal_exit_input_mismatch", view.conflict_reasons)
        self.assertEqual(len(self._event(RUNTIME_NORMAL_EXIT_EVENT)), 2)

    def test_normal_exit_without_request_link_is_conflict(self) -> None:
        self._insert_invalid_request()
        self.store.reject_runtime_stop(self.runtime.run_id)
        self.store.finish_runtime_instance(
            self.runtime.run_id,
            "stopped",
            "normal_exit",
        )
        normal_event = self._event(RUNTIME_NORMAL_EXIT_EVENT)[0]
        self.store._require_connection().execute(
            "UPDATE events SET input_id = NULL WHERE id = ?",
            (normal_event.id,),
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertIn("normal_exit_input_mismatch", view.conflict_reasons)
        self.assertEqual(view.normal_exit_event_id, normal_event.id)

    def test_normal_exit_for_other_run_or_process_is_not_associated(self) -> None:
        now = datetime.now(timezone.utc)
        self.store.add_runtime_instance(
            RuntimeInstance(
                run_id="old-run",
                process_id=self.process.id,
                pid=1002,
                state="stopped",
                started_at=now,
                heartbeat_at=now,
                stopped_at=now,
                stop_reason="normal_exit",
            )
        )
        self.store.append_event(
            self.process.id,
            RUNTIME_NORMAL_EXIT_EVENT,
            {
                "schema": 1,
                "run_id": "old-run",
                "stop_reason": "normal_exit",
                "stopped_at": now.isoformat(),
                "stop_request_id": None,
                "stop_request_state": "none",
            },
            input_id=None,
            caused_by_event_id=None,
        )
        other_process = self.store.create_process("other-normal-node")
        self.store.append_event(
            other_process.id,
            RUNTIME_NORMAL_EXIT_EVENT,
            {
                "schema": 1,
                "run_id": "other-run",
                "stop_reason": "normal_exit",
                "stopped_at": now.isoformat(),
                "stop_request_id": None,
                "stop_request_state": "none",
            },
            input_id=None,
            caused_by_event_id=None,
        )
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "submitted")
        self.assertEqual(view.conflict_reasons, ())
        self.assertIsNone(view.normal_exit_event_id)

    def test_normal_exit_without_stop_request_remains_legal(self) -> None:
        process = self.store.create_process("normal-without-request")
        runtime = self.store.start_runtime_instance(process.id, 1100)
        self.store.finish_runtime_instance(
            runtime.run_id,
            "stopped",
            "normal_exit",
        )
        normal_events = [
            event
            for event in self.store.list_events(process.id)
            if event.type == RUNTIME_NORMAL_EXIT_EVENT
        ]
        self.assertEqual(len(normal_events), 1)
        self.assertIsNone(normal_events[0].input_id)
        self.assertIsNone(self.store.get_runtime_stop_request(runtime.run_id))

    def test_normal_exit_abandons_pending_request_and_records_pre_exit_state(self) -> None:
        cases = []
        for expected in ("submitted", "read", "accepted"):
            process = self.store.create_process(f"normal-{expected}")
            runtime = self.store.start_runtime_instance(process.id, 3003)
            self.store.request_runtime_stop(process.id, runtime.run_id, None)
            if expected in ("read", "accepted"):
                self.store.mark_runtime_stop_read(runtime.run_id)
            if expected == "accepted":
                self.store.accept_runtime_stop(runtime.run_id)
            before_view = self.store.get_runtime_stop_request(runtime.run_id)
            finished = self.store.finish_runtime_instance(
                runtime.run_id,
                "stopped",
                "normal_exit",
            )
            after_view = self.store.get_runtime_stop_request(runtime.run_id)
            normal_events = [
                event
                for event in self.store.list_events(process.id)
                if event.type == RUNTIME_NORMAL_EXIT_EVENT
            ]
            abandoned_events = [
                event
                for event in self.store.list_events(process.id)
                if event.type == RUNTIME_STOP_REQUEST_ABANDONED
            ]
            self.assertEqual(finished.state, "stopped")
            self.assertEqual(finished.stop_reason, "normal_exit")
            self.assertEqual(after_view.state, "abandoned")
            self.assertEqual(after_view.conflict_reasons, ())
            self.assertEqual(after_view.normal_exit_event_id, normal_events[0].id)
            self.assertEqual(len(normal_events), 1)
            self.assertEqual(normal_events[0].caused_by_event_id, None)
            self.assertEqual(normal_events[0].input_id, after_view.request_id)
            self.assertEqual(
                normal_events[0].payload["stop_request_state"],
                expected,
            )
            self.assertEqual(len(abandoned_events), 1)
            self.assertEqual(
                abandoned_events[0].caused_by_event_id,
                normal_events[0].id,
            )
            self.assertEqual(abandoned_events[0].input_id, after_view.request_id)
            before_expected = before_view.read_event_id if expected == "read" else (
                before_view.accepted_event_id if expected == "accepted" else None
            )
            if expected in ("read", "accepted"):
                self.assertIsNotNone(before_expected)
            cases.append((expected, after_view.state))
        self.assertEqual(len(cases), 3)

    def test_normal_exit_abandoned_and_state_roll_back_together(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.mark_runtime_stop_read(self.runtime.run_id)
        self.store._require_connection().execute(
            "CREATE TRIGGER fail_abandoned_event BEFORE INSERT ON events "
            "WHEN NEW.type = 'runtime.stop_request.abandoned' "
            "BEGIN SELECT RAISE(ABORT, 'forced abandoned failure'); END"
        )
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.finish_runtime_instance(
                self.runtime.run_id,
                "stopped",
                "normal_exit",
            )
        self.assertEqual(
            self.store.get_runtime_instance(self.runtime.run_id).state,
            "running",
        )
        self.assertEqual(len(self._event(RUNTIME_NORMAL_EXIT_EVENT)), 0)
        self.assertEqual(len(self._event(RUNTIME_STOP_REQUEST_ABANDONED)), 0)
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "read")

    def test_normal_exit_does_not_overwrite_completed_request(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.mark_runtime_stop_read(self.runtime.run_id)
        self.store.accept_runtime_stop(self.runtime.run_id)
        self.store.complete_runtime_stop(self.runtime.run_id)
        events_before = self.store.table_counts()["events"]
        with self.assertRaises(StorageError):
            self.store.finish_runtime_instance(
                self.runtime.run_id,
                "stopped",
                "normal_exit",
            )
        self.assertEqual(len(self._event(RUNTIME_NORMAL_EXIT_EVENT)), 0)
        self.assertEqual(self.store.table_counts()["events"], events_before)
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "completed")

    def test_normal_exit_rejects_invalid_content_and_keeps_chain_legal(self) -> None:
        request_id = runtime_stop_request_input_id(self.runtime.run_id)
        self.store._require_connection().execute(
            "INSERT INTO inputs (id, process_id, kind, payload_json, source_type, "
            "source_id, received_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                request_id,
                self.process.id,
                RUNTIME_STOP_REQUEST_KIND,
                '{"schema":1,"run_id":"wrong"}',
                "test",
                None,
                datetime.now(timezone.utc).isoformat(timespec="microseconds"),
            ),
        )
        self.store.finish_runtime_instance(
            self.runtime.run_id,
            "stopped",
            "normal_exit",
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "rejected")
        self.assertEqual(len(self._event(RUNTIME_STOP_REQUEST_REJECTED)), 1)
        self.assertEqual(len(self._event(RUNTIME_NORMAL_EXIT_EVENT)), 1)
        self.assertEqual(len(self._event(RUNTIME_STOP_REQUEST_ABANDONED)), 0)
        self.assertEqual(
            self._event(RUNTIME_NORMAL_EXIT_EVENT)[0].payload["stop_request_state"],
            "rejected",
        )

    def test_recovery_marks_lost_and_abandons_with_latest_cause(self) -> None:
        cases = []
        for expected in ("submitted", "read", "accepted"):
            process = self.store.create_process(f"recover-{expected}")
            runtime = self.store.start_runtime_instance(process.id, 4004)
            self.store.request_runtime_stop(process.id, runtime.run_id, None)
            if expected in ("read", "accepted"):
                self.store.mark_runtime_stop_read(runtime.run_id)
            if expected == "accepted":
                self.store.accept_runtime_stop(runtime.run_id)
            before = self.store.get_runtime_stop_request(runtime.run_id)
            new = self.store.start_runtime_instance(process.id, 5005)
            old = self.store.get_runtime_instance(runtime.run_id)
            after = self.store.get_runtime_stop_request(runtime.run_id)
            self.assertEqual(old.state, "lost")
            self.assertEqual(old.stop_reason, "stale_runtime_instance")
            self.assertEqual(after.state, "abandoned")
            self.assertEqual(after.conflict_reasons, ())
            expected_cause = None
            if expected == "read":
                expected_cause = before.read_event_id
            elif expected == "accepted":
                expected_cause = before.accepted_event_id
            abandoned = [
                event
                for event in self.store.list_events(process.id)
                if event.type == RUNTIME_STOP_REQUEST_ABANDONED
            ]
            self.assertEqual(len(abandoned), 1)
            self.assertEqual(abandoned[0].caused_by_event_id, expected_cause)
            self.assertNotEqual(new.run_id, runtime.run_id)
            cases.append(expected)
        self.assertEqual(len(cases), 3)

    def test_recovery_with_conflicting_request_chain_rolls_back(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_ACCEPTED,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=runtime_stop_request_input_id(self.runtime.run_id),
            caused_by_event_id=None,
        )
        events_before = self.store.table_counts()["events"]
        runtime_count_before = self.store.table_counts()["runtime_instances"]
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.start_runtime_instance(self.process.id, 6006)
        self.assertEqual(self.store.get_runtime_instance(self.runtime.run_id).state, "running")
        self.assertEqual(self.store.table_counts()["runtime_instances"], runtime_count_before)
        self.assertEqual(self.store.table_counts()["events"], events_before)
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertIn("accepted_without_read", view.conflict_reasons)

    def test_terminated_process_with_active_request_is_cleaned_then_refused(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.mark_runtime_stop_read(self.runtime.run_id)
        self.store.set_process_lifecycle(self.process.id, "terminated")
        process_before = self.store.get_process(self.process.id)
        state_before = self.store.get_process_state(self.process.id)
        events_before = self.store.table_counts()["events"]
        with self.assertRaises(ProcessTerminatedError):
            self.store.start_runtime_instance(self.process.id, 7007)
        old = self.store.get_runtime_instance(self.runtime.run_id)
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(old.state, "lost")
        self.assertEqual(view.state, "abandoned")
        self.assertEqual(view.conflict_reasons, ())
        self.assertEqual(len(self._event(RUNTIME_STOP_REQUEST_ABANDONED)), 1)
        self.assertEqual(len(self._event(RUNTIME_NORMAL_EXIT_EVENT)), 0)
        self.assertEqual(self.store.table_counts()["runtime_instances"], 1)
        self.assertEqual(self.store.table_counts()["events"], events_before + 1)
        self.assertEqual(self.store.get_process(self.process.id), process_before)
        self.assertEqual(self.store.get_process_state(self.process.id), state_before)
        with self.assertRaises(ProcessTerminatedError):
            self.store.start_runtime_instance(self.process.id, 7008)
        self.assertEqual(self.store.table_counts()["runtime_instances"], 1)
        self.assertEqual(len(self._event(RUNTIME_STOP_REQUEST_ABANDONED)), 1)

    def test_terminated_process_with_accepted_request_abandons_with_accepted_cause(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.mark_runtime_stop_read(self.runtime.run_id)
        accepted = self.store.accept_runtime_stop(self.runtime.run_id)
        self.store.set_process_lifecycle(self.process.id, "terminated")
        with self.assertRaises(ProcessTerminatedError):
            self.store.start_runtime_instance(self.process.id, 7011)
        old = self.store.get_runtime_instance(self.runtime.run_id)
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(old.state, "lost")
        self.assertEqual(view.state, "abandoned")
        self.assertEqual(view.conflict_reasons, ())
        abandoned = self._event(RUNTIME_STOP_REQUEST_ABANDONED)
        self.assertEqual(len(abandoned), 1)
        self.assertEqual(abandoned[0].caused_by_event_id, accepted.accepted_event_id)
        self.assertEqual(self.store.table_counts()["runtime_instances"], 1)

    def test_terminated_process_without_active_instance_is_refused(self) -> None:
        self.store.finish_runtime_instance(self.runtime.run_id, "stopped", "normal_exit")
        self.store.set_process_lifecycle(self.process.id, "terminated")
        before = self.store.table_counts()
        with self.assertRaises(ProcessTerminatedError):
            self.store.start_runtime_instance(self.process.id, 7009)
        after = self.store.table_counts()
        self.assertEqual(after["runtime_instances"], before["runtime_instances"])
        self.assertEqual(after["events"], before["events"])

    def test_terminated_process_conflicting_request_chain_is_not_modified(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_ACCEPTED,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=runtime_stop_request_input_id(self.runtime.run_id),
            caused_by_event_id=None,
        )
        self.store.set_process_lifecycle(self.process.id, "terminated")
        before = _runtime_state(self.store, self.runtime.run_id)
        events_before = self.store.table_counts()["events"]
        with self.assertRaises(RuntimeStopRequestConflict):
            self.store.start_runtime_instance(self.process.id, 7010)
        self.assertEqual(self.store.get_runtime_instance(self.runtime.run_id), before)
        self.assertEqual(self.store.table_counts()["events"], events_before)
        self.assertEqual(self.store.table_counts()["runtime_instances"], 1)

    def test_completed_event_and_state_roll_back_together(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.mark_runtime_stop_read(self.runtime.run_id)
        self.store.accept_runtime_stop(self.runtime.run_id)
        self.store._require_connection().execute(
            "CREATE TRIGGER fail_completed_event BEFORE INSERT ON events "
            "WHEN NEW.type = 'runtime.stop_request.completed' "
            "BEGIN SELECT RAISE(ABORT, 'forced completed event failure'); END"
        )
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.complete_runtime_stop(self.runtime.run_id)
        self.assertEqual(self.store.get_runtime_instance(self.runtime.run_id).state, "stopping")
        self.assertEqual(len(self._event(RUNTIME_STOP_REQUEST_COMPLETED)), 0)
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "accepted")

    def test_accept_state_and_event_roll_back_together(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.mark_runtime_stop_read(self.runtime.run_id)
        self.store._require_connection().execute(
            "CREATE TRIGGER fail_stopping_state BEFORE UPDATE OF state ON runtime_instances "
            "WHEN NEW.state = 'stopping' BEGIN SELECT RAISE(ABORT, 'forced stopping failure'); END"
        )
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.accept_runtime_stop(self.runtime.run_id)
        self.assertEqual(self.store.get_runtime_instance(self.runtime.run_id).state, "running")
        self.assertEqual(len(self._event(RUNTIME_STOP_REQUEST_ACCEPTED)), 0)
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "read")

    def test_request_stop_rejects_stopping_and_accepts_terminal_duplicate(self) -> None:
        process = self.store.create_process("stopping-node")
        now = datetime.now(timezone.utc)
        self.store.add_runtime_instance(
            RuntimeInstance(
                run_id="stopping-only",
                process_id=process.id,
                pid=1234,
                state="stopping",
                started_at=now,
                heartbeat_at=now,
                stopped_at=None,
                stop_reason=None,
            )
        )
        with self.assertRaises(StorageError):
            self.store.request_runtime_stop(process.id, "stopping-only", None)

        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, "first")
        self.store.mark_runtime_stop_read(self.runtime.run_id)
        self.store.accept_runtime_stop(self.runtime.run_id)
        self.store.complete_runtime_stop(self.runtime.run_id)
        same, created = self.store.request_runtime_stop(
            self.process.id,
            self.runtime.run_id,
            "first",
        )
        self.assertTrue(same.id.startswith("runtime-stop:"))
        self.assertFalse(created)
        self.assertEqual(
            self.store.get_runtime_instance(self.runtime.run_id).state,
            "stopped",
        )

    def test_unknown_stop_request_event_type_is_conflict(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.append_event(
            self.process.id,
            "runtime.stop_request.unknown",
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=runtime_stop_request_input_id(self.runtime.run_id),
            caused_by_event_id=None,
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertIn("unknown_stop_request_event", view.conflict_reasons)

    def test_duplicate_terminal_and_rejected_mixtures_are_conflicts(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.mark_runtime_stop_read(self.runtime.run_id)
        accepted = self.store.accept_runtime_stop(self.runtime.run_id)
        self.store.complete_runtime_stop(self.runtime.run_id)
        self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_COMPLETED,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=runtime_stop_request_input_id(self.runtime.run_id),
            caused_by_event_id=accepted.accepted_event_id,
        )
        duplicate_view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(duplicate_view.state, "conflict")
        self.assertIn("duplicate_event", duplicate_view.conflict_reasons)
        self.assertIn("multiple_terminal_events", duplicate_view.conflict_reasons)

        process = self.store.create_process("rejected-mix")
        runtime = self.store.start_runtime_instance(process.id, 8008)
        request_id = runtime_stop_request_input_id(runtime.run_id)
        self.store.request_runtime_stop(process.id, runtime.run_id, None)
        self.store.append_event(
            process.id,
            RUNTIME_STOP_REQUEST_REJECTED,
            {"schema": 1, "run_id": runtime.run_id},
            input_id=request_id,
            caused_by_event_id=None,
        )
        self.store.append_event(
            process.id,
            RUNTIME_STOP_REQUEST_ACCEPTED,
            {"schema": 1, "run_id": runtime.run_id},
            input_id=request_id,
            caused_by_event_id=None,
        )
        mixed_view = self.store.get_runtime_stop_request(runtime.run_id)
        self.assertEqual(mixed_view.state, "conflict")
        self.assertIn("rejected_with_other_events", mixed_view.conflict_reasons)
        self.assertIn("accepted_without_read", mixed_view.conflict_reasons)

    def test_cause_from_another_process_is_conflict(self) -> None:
        other_process = self.store.create_process("cause-source")
        other_event = self.store.append_event(
            other_process.id,
            RUNTIME_STOP_REQUEST_READ,
            {"schema": 1, "run_id": "other-run"},
            input_id=None,
            caused_by_event_id=None,
        )
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_ACCEPTED,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=runtime_stop_request_input_id(self.runtime.run_id),
            caused_by_event_id=other_event.id,
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertIn("caused_by_process_mismatch", view.conflict_reasons)

    def test_causal_cycle_and_orphan_acceptance_are_conflicts(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        read = self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_READ,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=runtime_stop_request_input_id(self.runtime.run_id),
            caused_by_event_id=None,
        )
        accepted = self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_ACCEPTED,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=runtime_stop_request_input_id(self.runtime.run_id),
            caused_by_event_id=read.id,
        )
        self.store._require_connection().execute(
            "UPDATE events SET caused_by_event_id = ? WHERE id = ?",
            (accepted.id, read.id),
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertIn("caused_by_cycle", view.conflict_reasons)
        self.assertIn("read_has_cause", view.conflict_reasons)

    def test_completed_request_with_wrong_runtime_state_is_conflict(self) -> None:
        self.store.request_runtime_stop(self.process.id, self.runtime.run_id, None)
        self.store.mark_runtime_stop_read(self.runtime.run_id)
        accepted = self.store.accept_runtime_stop(self.runtime.run_id)
        self.store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_COMPLETED,
            {"schema": 1, "run_id": self.runtime.run_id},
            input_id=runtime_stop_request_input_id(self.runtime.run_id),
            caused_by_event_id=accepted.accepted_event_id,
        )
        view = self.store.get_runtime_stop_request(self.runtime.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertIn("completed_runtime_mismatch", view.conflict_reasons)


def _runtime_state(store: SQLiteStore, run_id: str) -> RuntimeInstance:
    value = store.get_runtime_instance(run_id)
    assert value is not None
    return value


class SqliteLockClassificationTests(unittest.TestCase):
    def test_real_busy_and_locked_errors_are_classified_distinctly_from_constraints(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)

            busy_path = root / "busy.db"
            writer = sqlite3.connect(busy_path, isolation_level=None)
            contender = sqlite3.connect(busy_path, timeout=0, isolation_level=None)
            try:
                writer.execute("CREATE TABLE t (x INTEGER)")
                writer.execute("BEGIN IMMEDIATE")
                with self.assertRaises(sqlite3.OperationalError) as busy_context:
                    contender.execute("BEGIN IMMEDIATE")
            finally:
                if writer.in_transaction:
                    writer.execute("ROLLBACK")
                writer.close()
                contender.close()

            self.assertEqual(getattr(busy_context.exception, "sqlite_errorcode", None) & 0xFF, 5)
            self.assertTrue(
                node_runtime._is_transient_heartbeat_error(busy_context.exception)
            )

            shared_path = root / "shared.db"
            uri = shared_path.resolve().as_uri() + "?cache=shared"
            reader = sqlite3.connect(uri, uri=True, timeout=0, isolation_level=None)
            shared_writer = sqlite3.connect(uri, uri=True, timeout=0, isolation_level=None)
            cursor = None
            try:
                reader.execute("CREATE TABLE u (x INTEGER)")
                reader.executemany("INSERT INTO u VALUES (?)", [(1,), (2,), (3,)])
                reader.commit()
                reader.execute("BEGIN")
                cursor = reader.execute("SELECT * FROM u")
                self.assertEqual(cursor.fetchone(), (1,))
                with self.assertRaises(sqlite3.OperationalError) as locked_context:
                    shared_writer.execute("INSERT INTO u VALUES (4)")
            finally:
                if cursor is not None:
                    cursor.close()
                if reader.in_transaction:
                    reader.execute("ROLLBACK")
                reader.close()
                shared_writer.close()

            locked_code = getattr(locked_context.exception, "sqlite_errorcode", None)
            self.assertEqual(locked_code & 0xFF, 6)
            self.assertTrue(
                node_runtime._is_transient_heartbeat_error(locked_context.exception)
            )

            constraint = sqlite3.connect(":memory:")
            try:
                constraint.execute("CREATE TABLE c (x INTEGER UNIQUE)")
                constraint.execute("INSERT INTO c VALUES (1)")
                with self.assertRaises(sqlite3.IntegrityError) as integrity_context:
                    constraint.execute("INSERT INTO c VALUES (1)")
            finally:
                constraint.close()

            self.assertFalse(
                node_runtime._is_transient_heartbeat_error(integrity_context.exception)
            )
            self.assertFalse(
                node_runtime._is_transient_heartbeat_error(
                    sqlite3.OperationalError("generic sqlite failure")
                )
            )
            self.assertFalse(
                node_runtime._is_transient_heartbeat_error(
                    RuntimeError("unknown failure")
                )
            )


LOCK_HOLDER_CODE = r'''
import sys
from seednode.node_runtime import RuntimeFileLock

lock = RuntimeFileLock(sys.argv[1])
lock.acquire()
print("LOCK_READY", flush=True)
sys.stdin.readline()
lock.release()
print("LOCK_RELEASED", flush=True)
'''

LOCK_ATTEMPT_CODE = r'''
import sys
from seednode.node_runtime import RuntimeFileLock, RuntimeLockError

try:
    lock = RuntimeFileLock(sys.argv[1])
    lock.acquire()
except RuntimeLockError:
    raise SystemExit(3)
except Exception as exc:
    print(f"unexpected lock error: {exc}", file=sys.stderr)
    raise SystemExit(4)
lock.release()
print("LOCK_ACQUIRED", flush=True)
'''

ENTRY_CODE = r'''
import sys
import seednode.node_runtime as runtime

kwargs = {}
if len(sys.argv) > 4:
    kwargs["heartbeat_interval_seconds"] = float(sys.argv[4])
if len(sys.argv) > 5:
    kwargs["stop_check_interval_seconds"] = float(sys.argv[5])
if len(sys.argv) > 6:
    kwargs["stop_failure_limit"] = int(sys.argv[6])
raise SystemExit(
    runtime.run(
        sys.argv[1],
        db_path=sys.argv[2],
        lock_path=sys.argv[3],
        **kwargs,
    )
)
'''

ENTRY_NORMAL_EXIT_CODE = r'''
import sys
import sqlite3
import threading
import time
import _thread
from pathlib import Path
import seednode.node_runtime as runtime

def _wait_for_heartbeat():
    uri = Path(sys.argv[2]).resolve().as_uri() + "?mode=ro"
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        try:
            connection = sqlite3.connect(uri, uri=True)
            row = connection.execute(
                "SELECT started_at, heartbeat_at FROM runtime_instances "
                "WHERE process_id = ? AND state = 'running' "
                "ORDER BY started_at DESC LIMIT 1",
                (sys.argv[1],),
            ).fetchone()
            connection.close()
            if row is not None and row[1] != row[0]:
                _thread.interrupt_main()
                return
        except Exception:
            pass
        time.sleep(0.01)
    _thread.interrupt_main()

threading.Thread(target=_wait_for_heartbeat, daemon=True).start()
raise SystemExit(
    runtime.run(
        sys.argv[1],
        db_path=sys.argv[2],
        lock_path=sys.argv[3],
        heartbeat_interval_seconds=float(sys.argv[4]),
    )
)
'''

ENTRY_ALWAYS_BUSY_HEARTBEAT_CODE = r'''
import sys
import sqlite3
import seednode.node_runtime as runtime

class BusyError(sqlite3.OperationalError):
    sqlite_errorcode = 5
    sqlite_errorname = "SQLITE_BUSY"

class AlwaysBusyStore(runtime.SQLiteStore):
    def update_runtime_heartbeat(self, run_id, heartbeat_at):
        raise BusyError("database is locked")

runtime.SQLiteStore = AlwaysBusyStore
raise SystemExit(
    runtime.run(
        sys.argv[1],
        db_path=sys.argv[2],
        lock_path=sys.argv[3],
        heartbeat_interval_seconds=float(sys.argv[4]),
    )
)
'''

ENTRY_RESETTING_HEARTBEAT_CODE = r'''
import sys
import sqlite3
import threading
import time
import _thread
import seednode.node_runtime as runtime

class BusyError(sqlite3.OperationalError):
    sqlite_errorcode = 5
    sqlite_errorname = "SQLITE_BUSY"

class ResettingStore(runtime.SQLiteStore):
    successes = 0

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.calls = 0

    def update_runtime_heartbeat(self, run_id, heartbeat_at):
        self.calls += 1
        if self.calls in (1, 2, 4, 5, 7, 8):
            raise BusyError("database is locked")
        result = super().update_runtime_heartbeat(run_id, heartbeat_at)
        type(self).successes += 1
        return result

runtime.SQLiteStore = ResettingStore

def _wait_for_successes():
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if ResettingStore.successes >= 2:
            _thread.interrupt_main()
            return
        time.sleep(0.01)
    _thread.interrupt_main()

threading.Thread(target=_wait_for_successes, daemon=True).start()
raise SystemExit(
    runtime.run(
        sys.argv[1],
        db_path=sys.argv[2],
        lock_path=sys.argv[3],
        heartbeat_interval_seconds=float(sys.argv[4]),
    )
)
'''

ENTRY_CLOCK_ROLLBACK_CODE = r'''
import sys
from datetime import datetime, timezone
import seednode.node_runtime as runtime

runtime._utc_now = lambda: datetime(2000, 1, 1, tzinfo=timezone.utc)
raise SystemExit(
    runtime.run(
        sys.argv[1],
        db_path=sys.argv[2],
        lock_path=sys.argv[3],
        heartbeat_interval_seconds=float(sys.argv[4]),
    )
)
'''

ENTRY_STOP_FAILURE_CODE = r'''
import sys
import sqlite3
import seednode.node_runtime as runtime
from seednode.domain.runtime import runtime_stop_request_input_id

MODE = sys.argv[6]

class BusyError(sqlite3.OperationalError):
    sqlite_errorcode = 5
    sqlite_errorname = "SQLITE_BUSY"

class FailingStopStore(runtime.SQLiteStore):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.get_calls = 0
        self.heartbeat_calls = 0
        self.accept_calls = 0
        self.complete_calls = 0
        self.request_read_failures = 0

    def _stop_request_exists(self, run_id):
        row = self._require_connection().execute(
            "SELECT 1 FROM inputs WHERE id = ?",
            (runtime_stop_request_input_id(run_id),),
        ).fetchone()
        return row is not None

    def get_runtime_stop_request(self, run_id):
        if MODE == "read_after_request":
            if self._stop_request_exists(run_id):
                self.request_read_failures += 1
                if self.request_read_failures <= 3:
                    raise BusyError("database is locked")
        elif MODE == "read_reset":
            self.get_calls += 1
            if self.get_calls in (1, 2) or self.get_calls >= 4:
                raise BusyError("database is locked")
        elif MODE == "independent":
            self.get_calls += 1
            if self.get_calls <= 2:
                raise BusyError("database is locked")
        return super().get_runtime_stop_request(run_id)

    def accept_runtime_stop(self, run_id):
        if MODE == "accept":
            self.accept_calls += 1
            if self.accept_calls <= 3:
                raise BusyError("database is locked")
        result = super().accept_runtime_stop(run_id)
        if MODE == "interrupt_after_accept":
            raise KeyboardInterrupt()
        return result

    def complete_runtime_stop(self, run_id):
        if MODE == "complete":
            self.complete_calls += 1
            if self.complete_calls <= 3:
                raise BusyError("database is locked")
        result = super().complete_runtime_stop(run_id)
        if MODE == "interrupt_after_complete":
            raise KeyboardInterrupt()
        return result

    def update_runtime_heartbeat(self, run_id, heartbeat_at):
        if MODE == "independent":
            self.heartbeat_calls += 1
            if self.heartbeat_calls <= 2:
                raise BusyError("database is locked")
        return super().update_runtime_heartbeat(run_id, heartbeat_at)

runtime.SQLiteStore = FailingStopStore
raise SystemExit(
    runtime.run(
        sys.argv[1],
        db_path=sys.argv[2],
        lock_path=sys.argv[3],
        heartbeat_interval_seconds=float(sys.argv[4]),
        stop_check_interval_seconds=float(sys.argv[5]),
    )
)
'''


def _read_line_with_timeout(stream, timeout: float) -> str:
    result: list[str] = []

    def read() -> None:
        try:
            result.append(stream.readline())
        except Exception:
            result.append("")

    thread = threading.Thread(target=read, daemon=True)
    thread.start()
    thread.join(timeout)
    if thread.is_alive():
        raise TimeoutError("timed out waiting for child process output")
    return result[0] if result else ""


def _readonly_uri(path: Path) -> str:
    return path.resolve().as_uri() + "?mode=ro"


def _latest_runtime_row(db_path: Path, process_id: str):
    connection = sqlite3.connect(_readonly_uri(db_path), uri=True)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("PRAGMA query_only = ON")
        row = connection.execute(
            "SELECT * FROM runtime_instances WHERE process_id = ? "
            "ORDER BY started_at DESC, run_id DESC LIMIT 1",
            (process_id,),
        ).fetchone()
        return None if row is None else dict(row)
    finally:
        connection.close()


def _runtime_row(db_path: Path, run_id: str):
    connection = sqlite3.connect(_readonly_uri(db_path), uri=True)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("PRAGMA query_only = ON")
        row = connection.execute(
            "SELECT * FROM runtime_instances WHERE run_id = ?",
            (run_id,),
        ).fetchone()
        return None if row is None else dict(row)
    finally:
        connection.close()


def _stop_input_row(db_path: Path, run_id: str):
    connection = sqlite3.connect(_readonly_uri(db_path), uri=True)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("PRAGMA query_only = ON")
        row = connection.execute(
            "SELECT * FROM inputs WHERE id = ?",
            (runtime_stop_request_input_id(run_id),),
        ).fetchone()
        return None if row is None else dict(row)
    finally:
        connection.close()


def _stop_event_rows(db_path: Path, run_id: str):
    connection = sqlite3.connect(_readonly_uri(db_path), uri=True)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("PRAGMA query_only = ON")
        rows = connection.execute(
            "SELECT * FROM events WHERE input_id = ?",
            (runtime_stop_request_input_id(run_id),),
        ).fetchall()
        return [dict(row) for row in rows]
    finally:
        connection.close()


def _normal_exit_rows(db_path: Path, process_id: str):
    connection = sqlite3.connect(_readonly_uri(db_path), uri=True)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("PRAGMA query_only = ON")
        rows = connection.execute(
            "SELECT * FROM events WHERE process_id = ? AND type = ?",
            (process_id, RUNTIME_NORMAL_EXIT_EVENT),
        ).fetchall()
        return [dict(row) for row in rows]
    finally:
        connection.close()


def _insert_raw_stop_input(
    db_path: Path,
    process_id: str,
    run_id: str,
    *,
    kind: str = RUNTIME_STOP_REQUEST_KIND,
    payload_json: str | None = None,
) -> str:
    if payload_json is None:
        import json

        payload_json = json.dumps(
            {"schema": 1, "run_id": run_id, "reason": None},
            separators=(",", ":"),
        )
    request_id = runtime_stop_request_input_id(run_id)
    connection = sqlite3.connect(db_path)
    try:
        connection.execute(
            "INSERT INTO inputs (id, process_id, kind, payload_json, source_type, "
            "source_id, received_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                request_id,
                process_id,
                kind,
                payload_json,
                "test",
                None,
                datetime.now(timezone.utc).isoformat(timespec="microseconds"),
            ),
        )
        connection.commit()
    finally:
        connection.close()
    return request_id


def _database_snapshot(db_path: Path):
    connection = sqlite3.connect(_readonly_uri(db_path), uri=True)
    try:
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only = ON")
        tables = [
            row["name"]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table' "
                "AND name NOT LIKE 'sqlite_%' ORDER BY name"
            )
        ]
        schema = [
            tuple(row)
            for row in connection.execute(
                "SELECT type, name, tbl_name, sql FROM sqlite_master "
                "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
            )
        ]
        rows = {
            table: [
                tuple(row)
                for row in connection.execute(f"SELECT * FROM {table} ORDER BY rowid")
            ]
            for table in tables
        }
        version = connection.execute("PRAGMA user_version").fetchone()[0]
        return version, schema, rows
    finally:
        connection.close()


class _ProcessTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self._temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self._temp_dir.cleanup)
        self.temp_path = Path(self._temp_dir.name)
        self._children: list[subprocess.Popen[str]] = []
        self.addCleanup(self._cleanup_children)

    def _cleanup_children(self) -> None:
        for child in self._children:
            if child.poll() is None:
                child.kill()
        for child in self._children:
            try:
                child.wait(timeout=5)
            except Exception:
                pass
            for stream in (child.stdin, child.stdout, child.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except Exception:
                        pass
        self._children.clear()

    def _popen(self, code: str, *args: object) -> subprocess.Popen[str]:
        child = subprocess.Popen(
            [sys.executable, "-B", "-c", code, *(str(arg) for arg in args)],
            cwd=str(PROJECT_ROOT),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self._children.append(child)
        return child

    def _run_child(self, code: str, *args: object, timeout: float = 15.0):
        return subprocess.run(
            [sys.executable, "-B", "-c", code, *(str(arg) for arg in args)],
            cwd=str(PROJECT_ROOT),
            capture_output=True,
            text=True,
            timeout=timeout,
        )

    def _run_cli(self, *args: object, timeout: float = 15.0):
        return subprocess.run(
            [sys.executable, "-B", "-m", "seednode", *(str(arg) for arg in args)],
            cwd=str(PROJECT_ROOT),
            capture_output=True,
            text=True,
            timeout=timeout,
        )

    def _readline(self, child: subprocess.Popen[str], timeout: float = 10.0) -> str:
        try:
            line = _read_line_with_timeout(child.stdout, timeout)
        except TimeoutError as exc:
            self.fail(str(exc))
        if not line:
            stderr = ""
            try:
                stderr = child.stderr.read()
            except Exception:
                pass
            self.fail(f"child exited before output; stderr={stderr!r}")
        return line

    def _attempt_lock(self, lock_path: Path):
        return self._run_child(LOCK_ATTEMPT_CODE, lock_path, timeout=10.0)

    def _start_lock_holder(self, lock_path: Path) -> subprocess.Popen[str]:
        child = self._popen(LOCK_HOLDER_CODE, lock_path)
        self.assertEqual(self._readline(child).strip(), "LOCK_READY")
        return child

    def _wait_for_runtime_state(
        self,
        db_path: Path,
        process_id: str,
        state: str,
        *,
        exclude_run_id: str | None = None,
        timeout: float = 10.0,
    ):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                last = _latest_runtime_row(db_path, process_id)
            except sqlite3.Error:
                last = None
            if last is not None and last["state"] == state:
                if exclude_run_id is None or last["run_id"] != exclude_run_id:
                    return last
            time.sleep(0.05)
        self.fail(
            f"runtime instance did not enter {state!r}; "
            f"last observed row={last!r}"
        )

    def _wait_for_heartbeat_updates(
        self,
        db_path: Path,
        process_id: str,
        *,
        minimum: int = 1,
        timeout: float = 10.0,
    ):
        deadline = time.monotonic() + timeout
        baseline: str | None = None
        changed: list[str] = []
        last = None
        while time.monotonic() < deadline:
            try:
                last = _latest_runtime_row(db_path, process_id)
            except sqlite3.Error:
                last = None
            if last is not None and last["state"] == "running":
                if baseline is None:
                    baseline = last["heartbeat_at"]
                elif last["heartbeat_at"] != baseline:
                    if last["heartbeat_at"] not in changed:
                        changed.append(last["heartbeat_at"])
                        if len(changed) >= minimum:
                            return last
            time.sleep(0.01)
        self.fail(
            f"runtime heartbeat did not update {minimum} time(s); "
            f"changed={changed!r}, last={last!r}"
        )

    def _wait_for_stop_event(
        self,
        db_path: Path,
        run_id: str,
        event_type: str,
        *,
        timeout: float = 10.0,
    ):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                rows = _stop_event_rows(db_path, run_id)
            except sqlite3.Error:
                rows = []
            matches = [row for row in rows if row["type"] == event_type]
            if matches:
                return matches[0]
            last = rows
            time.sleep(0.02)
        self.fail(
            f"stop event {event_type!r} did not appear; events={last!r}"
        )


class RuntimeFileLockProcessTests(_ProcessTestBase):
    def setUp(self) -> None:
        super().setUp()
        self.lock_path = self.temp_path / "node-runtime.lock"

    def test_default_lock_path_is_data_dir_lock(self) -> None:
        self.assertEqual(
            DEFAULT_RUNTIME_LOCK_PATH,
            DEFAULT_DATA_DIR / "node-runtime.lock",
        )

    def test_same_process_duplicate_lock_is_rejected(self) -> None:
        first = RuntimeFileLock(self.lock_path)
        first.acquire()
        try:
            with self.assertRaises(RuntimeLockError):
                first.acquire()
            with self.assertRaises(RuntimeLockError):
                RuntimeFileLock(self.lock_path).acquire()
        finally:
            first.release()

        self.assertTrue(self.lock_path.exists())
        replacement = RuntimeFileLock(self.lock_path)
        replacement.acquire()
        replacement.release()

    def test_existing_unlocked_lock_file_is_reusable(self) -> None:
        self.lock_path.touch()
        result = self._attempt_lock(self.lock_path)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_independent_processes_compete_and_normal_exit_releases(self) -> None:
        holder = self._start_lock_holder(self.lock_path)
        conflict = self._attempt_lock(self.lock_path)
        self.assertEqual(conflict.returncode, 3, conflict.stderr)

        stdout, stderr = holder.communicate(input="exit\n", timeout=10)
        self.assertEqual(holder.returncode, 0, stderr)
        self.assertIn("LOCK_RELEASED", stdout)
        self.assertTrue(self.lock_path.exists())

        released = self._attempt_lock(self.lock_path)
        self.assertEqual(released.returncode, 0, released.stderr)

    def test_abnormal_termination_releases_lock(self) -> None:
        holder = self._start_lock_holder(self.lock_path)
        holder.kill()
        holder.communicate(timeout=10)
        self.assertTrue(self.lock_path.exists())

        result = self._attempt_lock(self.lock_path)
        self.assertEqual(result.returncode, 0, result.stderr)


class NodeRuntimeEntryTests(_ProcessTestBase):
    def setUp(self) -> None:
        super().setUp()
        self.db_path = self.temp_path / "seednode.db"
        self.lock_path = self.temp_path / "node-runtime.lock"
        store = SQLiteStore(self.db_path).initialize()
        self.process = store.create_process("runtime-entry-node")
        store.close()

    def _run_entry(
        self,
        process_id: str,
        *,
        db_path: Path | None = None,
        lock_path: Path | None = None,
        heartbeat_interval_seconds: float | None = None,
    ):
        args: list[object] = [
            process_id,
            db_path or self.db_path,
            lock_path or self.lock_path,
        ]
        if heartbeat_interval_seconds is not None:
            args.append(heartbeat_interval_seconds)
        return self._run_child(ENTRY_CODE, *args, timeout=15.0)

    def _start_stop_node(
        self,
        *,
        heartbeat: float = 0.05,
        stop_check: float = 0.02,
        stop_limit: int | None = None,
        code: str = ENTRY_CODE,
        extra_args: tuple[object, ...] = (),
    ) -> subprocess.Popen[str]:
        args: list[object] = [
            self.process.id,
            self.db_path,
            self.lock_path,
            heartbeat,
            stop_check,
        ]
        if code == ENTRY_STOP_FAILURE_CODE:
            args.append(extra_args[0])
        elif stop_limit is not None:
            args.append(stop_limit)
        return self._popen(code, *args)

    def _submit_stop(
        self,
        run_id: str,
        *,
        reason: str | None = None,
        source_id: str | None = None,
    ):
        args: list[object] = [
            "request-stop",
            "--process-id",
            self.process.id,
            "--run-id",
            run_id,
            "--db",
            self.db_path,
        ]
        if reason is not None:
            args.extend(["--reason", reason])
        if source_id is not None:
            args.extend(["--source-id", source_id])
        return self._run_cli(*args)

    def _stop_view(self, run_id: str):
        store = SQLiteStore(self.db_path).open_existing()
        try:
            return store.get_runtime_stop_request(run_id)
        finally:
            store.close()

    def test_second_process_lock_failure_leaves_database_unchanged(self) -> None:
        holder = self._popen(
            ENTRY_CODE,
            self.process.id,
            self.db_path,
            self.lock_path,
            3600.0,
        )
        self._wait_for_runtime_state(self.db_path, self.process.id, "running")
        before = _database_snapshot(self.db_path)

        result = self._run_entry(self.process.id)

        self.assertEqual(result.returncode, 1)
        self.assertIn("lock unavailable", result.stderr.lower())
        self.assertEqual(_database_snapshot(self.db_path), before)
        self.assertEqual(
            _latest_runtime_row(self.db_path, self.process.id)["state"],
            "running",
        )
        self.assertIsNone(holder.poll())

    def test_normal_exit_marks_current_instance_stopped(self) -> None:
        store = SQLiteStore(self.db_path).open_existing()
        other = store.create_process("other-runtime-process")
        other_active = store.start_runtime_instance(other.id, 23456)
        store.close()

        result = self._run_child(
            ENTRY_NORMAL_EXIT_CODE,
            self.process.id,
            self.db_path,
            self.lock_path,
            0.05,
            timeout=15.0,
        )
        self.assertEqual(result.returncode, 0, result.stderr)

        row = _latest_runtime_row(self.db_path, self.process.id)
        self.assertEqual(row["state"], "stopped")
        self.assertEqual(row["stop_reason"], "normal_exit")
        self.assertIsNotNone(row["stopped_at"])
        self.assertNotEqual(row["heartbeat_at"], row["started_at"])
        self.assertEqual(
            _runtime_row(self.db_path, other_active.run_id)["state"],
            "running",
        )
        normal = _normal_exit_rows(self.db_path, self.process.id)
        self.assertEqual(len(normal), 1)
        self.assertIsNone(normal[0]["caused_by_event_id"])
        self.assertIsNone(normal[0]["input_id"])
        self.assertIn('"stop_request_state":"none"', normal[0]["payload_json"])
        self.assertTrue(self.lock_path.exists())
        self.assertEqual(self._attempt_lock(self.lock_path).returncode, 0)

    def test_abnormal_termination_does_not_fake_stopped(self) -> None:
        holder = self._popen(
            ENTRY_CODE,
            self.process.id,
            self.db_path,
            self.lock_path,
            0.05,
        )
        self._wait_for_runtime_state(self.db_path, self.process.id, "running")
        self._wait_for_heartbeat_updates(
            self.db_path,
            self.process.id,
            minimum=1,
        )
        holder.kill()
        holder.communicate(timeout=10)

        row = _latest_runtime_row(self.db_path, self.process.id)
        self.assertEqual(row["state"], "running")
        self.assertIsNone(row["stopped_at"])
        self.assertIsNone(row["stop_reason"])
        self.assertEqual(self._attempt_lock(self.lock_path).returncode, 0)

    def test_stale_instance_is_recovered_only_after_lock(self) -> None:
        store = SQLiteStore(self.db_path).open_existing()
        old = store.start_runtime_instance(self.process.id, 12345)
        store.close()

        holder = self._start_lock_holder(self.lock_path)
        before = _database_snapshot(self.db_path)
        blocked = self._run_entry(self.process.id)
        self.assertEqual(blocked.returncode, 1)
        self.assertIn("lock unavailable", blocked.stderr.lower())
        self.assertEqual(_database_snapshot(self.db_path), before)
        self.assertEqual(_runtime_row(self.db_path, old.run_id)["state"], "running")

        holder.communicate(input="exit\n", timeout=10)
        self.assertEqual(holder.returncode, 0)

        runtime = self._popen(ENTRY_CODE, self.process.id, self.db_path, self.lock_path)
        new_row = self._wait_for_runtime_state(
            self.db_path,
            self.process.id,
            "running",
            exclude_run_id=old.run_id,
        )
        old_row = _runtime_row(self.db_path, old.run_id)
        self.assertEqual(old_row["state"], "lost")
        self.assertEqual(old_row["stop_reason"], "stale_runtime_instance")
        self.assertIsNotNone(old_row["stopped_at"])
        self.assertNotEqual(new_row["run_id"], old.run_id)

        runtime.kill()
        runtime.communicate(timeout=10)

    def test_missing_database_fails_without_creating_file(self) -> None:
        missing = self.temp_path / "missing.db"
        result = self._run_entry(self.process.id, db_path=missing)
        self.assertEqual(result.returncode, 1)
        self.assertIn("does not exist", result.stderr.lower())
        self.assertFalse(missing.exists())

    def test_schema_mismatch_fails_without_migration(self) -> None:
        v1_path = self.temp_path / "v1.db"
        _create_v1_database(v1_path)
        result = self._run_entry(self.process.id, db_path=v1_path)
        self.assertEqual(result.returncode, 1)
        self.assertIn("schema version", result.stderr.lower())
        connection = sqlite3.connect(v1_path)
        try:
            self.assertEqual(
                connection.execute("PRAGMA user_version").fetchone()[0],
                1,
            )
            tables = {
                row[0]
                for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
        finally:
            connection.close()
        self.assertNotIn("runtime_instances", tables)

    def test_missing_process_fails_without_runtime_instance(self) -> None:
        result = self._run_entry("missing-process")
        self.assertEqual(result.returncode, 1)
        self.assertIn("process not found", result.stderr.lower())
        store = SQLiteStore(self.db_path).open_existing()
        try:
            self.assertEqual(store.table_counts()["runtime_instances"], 0)
        finally:
            store.close()

    def test_lock_failure_does_not_open_database(self) -> None:
        holder = self._start_lock_holder(self.lock_path)
        missing = self.temp_path / "not-created.db"
        result = self._run_entry(self.process.id, db_path=missing)
        self.assertEqual(result.returncode, 1)
        self.assertIn("lock unavailable", result.stderr.lower())
        self.assertFalse(missing.exists())
        holder.communicate(input="exit\n", timeout=10)

    def test_default_heartbeat_configuration(self) -> None:
        self.assertEqual(DEFAULT_HEARTBEAT_INTERVAL_SECONDS, 5.0)
        self.assertEqual(DEFAULT_HEARTBEAT_FAILURE_LIMIT, 3)
        self.assertEqual(DEFAULT_STOP_CHECK_INTERVAL_SECONDS, 0.5)
        self.assertEqual(DEFAULT_STOP_FAILURE_LIMIT, 3)

    def test_transient_classification_uses_sqlite_error_code_only(self) -> None:
        path = self.temp_path / "busy-classification.db"
        first = sqlite3.connect(path, isolation_level=None)
        second = None
        try:
            first.execute("CREATE TABLE t (x INTEGER)")
            first.execute("BEGIN IMMEDIATE")
            second = sqlite3.connect(path, timeout=0, isolation_level=None)
            with self.assertRaises(sqlite3.OperationalError) as context:
                second.execute("BEGIN IMMEDIATE")
        finally:
            if first.in_transaction:
                first.execute("ROLLBACK")
            first.close()
            if second is not None:
                second.close()

        self.assertTrue(
            node_runtime._is_transient_heartbeat_error(context.exception)
        )
        self.assertFalse(
            node_runtime._is_transient_heartbeat_error(
                sqlite3.OperationalError("generic sqlite error")
            )
        )
        self.assertFalse(
            node_runtime._is_transient_heartbeat_error(
                RuntimeError("unknown heartbeat error")
            )
        )

        class LockedError(sqlite3.OperationalError):
            sqlite_errorcode = 6
            sqlite_errorname = "SQLITE_LOCKED"

        self.assertTrue(
            node_runtime._is_transient_heartbeat_error(
                LockedError("database table is locked")
            )
        )

    def test_continuous_heartbeat_idle_and_lock_hold(self) -> None:
        before = _database_snapshot(self.db_path)
        child = self._popen(
            ENTRY_CODE,
            self.process.id,
            self.db_path,
            self.lock_path,
            0.05,
        )
        initial = self._wait_for_runtime_state(
            self.db_path,
            self.process.id,
            "running",
        )
        updated = self._wait_for_heartbeat_updates(
            self.db_path,
            self.process.id,
            minimum=2,
        )
        after = _database_snapshot(self.db_path)

        self.assertIsNone(child.poll())
        self.assertEqual(updated["run_id"], initial["run_id"])
        self.assertIsInstance(updated["pid"], int)
        self.assertGreater(updated["pid"], 0)
        self.assertEqual(updated["process_id"], self.process.id)
        self.assertEqual(updated["state"], "running")
        self.assertEqual(len(after[2]["runtime_instances"]), 1)
        self.assertEqual(after[1], before[1])
        self.assertEqual(set(after[2]), set(before[2]))
        for table_name in before[2]:
            if table_name != "runtime_instances":
                self.assertEqual(after[2][table_name], before[2][table_name])
        self.assertEqual(self._attempt_lock(self.lock_path).returncode, 3)

        child.kill()
        child.communicate(timeout=10)

    def test_three_transient_heartbeat_failures_exit_without_stopped(self) -> None:
        result = self._run_child(
            ENTRY_ALWAYS_BUSY_HEARTBEAT_CODE,
            self.process.id,
            self.db_path,
            self.lock_path,
            0.02,
            timeout=20.0,
        )
        self.assertEqual(result.returncode, 1)
        self.assertIn("3 consecutive", result.stderr.lower())
        row = _latest_runtime_row(self.db_path, self.process.id)
        self.assertEqual(row["state"], "running")
        self.assertIsNone(row["stopped_at"])
        self.assertIsNone(row["stop_reason"])
        self.assertEqual(row["heartbeat_at"], row["started_at"])
        self.assertEqual(self._attempt_lock(self.lock_path).returncode, 0)

    def test_heartbeat_failure_count_resets_after_success(self) -> None:
        result = self._run_child(
            ENTRY_RESETTING_HEARTBEAT_CODE,
            self.process.id,
            self.db_path,
            self.lock_path,
            0.02,
            timeout=20.0,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Heartbeat temporarily failed", result.stderr)
        self.assertNotIn("3 consecutive", result.stderr.lower())

        row = _latest_runtime_row(self.db_path, self.process.id)
        self.assertEqual(row["state"], "stopped")
        self.assertEqual(row["stop_reason"], "normal_exit")
        self.assertNotEqual(row["heartbeat_at"], row["started_at"])
        self.assertEqual(self._attempt_lock(self.lock_path).returncode, 0)

    def test_unrecoverable_heartbeat_error_exits_without_stopped(self) -> None:
        connection = sqlite3.connect(self.db_path)
        try:
            connection.execute(
                "CREATE TRIGGER fail_heartbeat BEFORE UPDATE OF heartbeat_at "
                "ON runtime_instances BEGIN SELECT RAISE(ABORT, 'forced heartbeat failure'); END"
            )
            connection.commit()
        finally:
            connection.close()

        result = self._run_child(
            ENTRY_CODE,
            self.process.id,
            self.db_path,
            self.lock_path,
            0.02,
            timeout=15.0,
        )
        self.assertEqual(result.returncode, 1)
        self.assertIn("forced heartbeat failure", result.stderr.lower())
        row = _latest_runtime_row(self.db_path, self.process.id)
        self.assertEqual(row["state"], "running")
        self.assertIsNone(row["stopped_at"])
        self.assertEqual(row["heartbeat_at"], row["started_at"])
        self.assertEqual(self._attempt_lock(self.lock_path).returncode, 0)

    def test_normal_exit_failure_is_reported_without_stopped(self) -> None:
        connection = sqlite3.connect(self.db_path)
        try:
            connection.execute(
                "CREATE TRIGGER fail_stop BEFORE UPDATE OF state ON runtime_instances "
                "WHEN NEW.state = 'stopped' BEGIN SELECT RAISE(ABORT, 'forced stop failure'); END"
            )
            connection.commit()
        finally:
            connection.close()

        result = self._run_child(
            ENTRY_NORMAL_EXIT_CODE,
            self.process.id,
            self.db_path,
            self.lock_path,
            0.05,
            timeout=15.0,
        )
        self.assertEqual(result.returncode, 1)
        self.assertIn("Failed to mark runtime instance stopped", result.stderr)
        row = _latest_runtime_row(self.db_path, self.process.id)
        self.assertEqual(row["state"], "running")
        self.assertIsNone(row["stopped_at"])
        self.assertEqual(self._attempt_lock(self.lock_path).returncode, 0)

    def test_heartbeat_domain_time_failure_exits_without_forging(self) -> None:
        result = self._run_child(
            ENTRY_CLOCK_ROLLBACK_CODE,
            self.process.id,
            self.db_path,
            self.lock_path,
            0.02,
            timeout=15.0,
        )
        self.assertEqual(result.returncode, 1)
        self.assertIn("must not precede", result.stderr.lower())
        row = _latest_runtime_row(self.db_path, self.process.id)
        self.assertEqual(row["state"], "running")
        self.assertIsNone(row["stopped_at"])
        self.assertEqual(row["heartbeat_at"], row["started_at"])
        self.assertEqual(self._attempt_lock(self.lock_path).returncode, 0)

    def test_stop_request_cli_is_processed_by_runtime(self) -> None:
        child = self._start_stop_node()
        initial = self._wait_for_runtime_state(self.db_path, self.process.id, "running")
        run_id = initial["run_id"]
        result = self._submit_stop(run_id, reason="safe stop", source_id="suite")
        self.assertEqual(result.returncode, 0, result.stderr)
        output, stderr = child.communicate(timeout=10)
        self.assertEqual(child.returncode, 0, stderr)
        self.assertIn("Runtime instance stopped", output)

        runtime = _runtime_row(self.db_path, run_id)
        self.assertEqual(runtime["state"], "stopped")
        self.assertEqual(runtime["stop_reason"], "stop_requested")
        view = self._stop_view(run_id)
        self.assertEqual(view.state, "completed")
        self.assertEqual(view.conflict_reasons, ())
        events = {row["type"]: row for row in _stop_event_rows(self.db_path, run_id)}
        self.assertEqual(
            set(events),
            {
                RUNTIME_STOP_REQUEST_READ,
                RUNTIME_STOP_REQUEST_ACCEPTED,
                RUNTIME_STOP_REQUEST_COMPLETED,
            },
        )
        self.assertIsNone(events[RUNTIME_STOP_REQUEST_READ]["caused_by_event_id"])
        self.assertEqual(
            events[RUNTIME_STOP_REQUEST_ACCEPTED]["caused_by_event_id"],
            events[RUNTIME_STOP_REQUEST_READ]["id"],
        )
        self.assertEqual(
            events[RUNTIME_STOP_REQUEST_COMPLETED]["caused_by_event_id"],
            events[RUNTIME_STOP_REQUEST_ACCEPTED]["id"],
        )
        self.assertEqual(self._attempt_lock(self.lock_path).returncode, 0)
        input_row = _stop_input_row(self.db_path, run_id)
        self.assertEqual(input_row["kind"], RUNTIME_STOP_REQUEST_KIND)
        self.assertIn("safe stop", input_row["payload_json"])

    def test_request_stop_cli_is_idempotent_and_reports_content_conflict(self) -> None:
        child = self._start_stop_node(heartbeat=1.0, stop_check=60.0)
        initial = self._wait_for_runtime_state(self.db_path, self.process.id, "running")
        run_id = initial["run_id"]

        first = self._submit_stop(run_id, reason="same", source_id="one")
        self.assertEqual(first.returncode, 0, first.stderr)
        second = self._submit_stop(run_id, reason="same", source_id="one")
        self.assertEqual(second.returncode, 0, second.stderr)
        self.assertIn("already exists", second.stdout)
        different = self._submit_stop(run_id, reason="different", source_id="one")
        self.assertEqual(different.returncode, 1)
        self.assertIn("different content", different.stderr)

        input_row = _stop_input_row(self.db_path, run_id)
        self.assertIsNotNone(input_row)
        self.assertEqual(self.store_counts_after_children()["inputs"], 1)
        self.assertEqual(_stop_event_rows(self.db_path, run_id), [])
        self.assertEqual(
            _runtime_row(self.db_path, run_id)["state"],
            "running",
        )
        child.kill()
        child.communicate(timeout=10)

    def store_counts_after_children(self):
        store = SQLiteStore(self.db_path).open_existing()
        try:
            return store.table_counts()
        finally:
            store.close()

    def test_node_rejects_invalid_request_content_and_keeps_running(self) -> None:
        child = self._start_stop_node()
        initial = self._wait_for_runtime_state(self.db_path, self.process.id, "running")
        _insert_raw_stop_input(
            self.db_path,
            self.process.id,
            initial["run_id"],
            payload_json='{"schema":999,"run_id":"wrong","reason":7}',
        )
        event = self._wait_for_stop_event(
            self.db_path,
            initial["run_id"],
            RUNTIME_STOP_REQUEST_REJECTED,
        )
        self.assertIsNone(event["caused_by_event_id"])
        self.assertIsNone(child.poll())
        self.assertEqual(_runtime_row(self.db_path, initial["run_id"])["state"], "running")
        view = self._stop_view(initial["run_id"])
        self.assertEqual(view.state, "rejected")
        self.assertEqual(_stop_event_rows(self.db_path, initial["run_id"]), [event])
        child.kill()
        child.communicate(timeout=10)

    def test_node_does_not_reject_unreadable_request_payload(self) -> None:
        child = self._start_stop_node()
        initial = self._wait_for_runtime_state(self.db_path, self.process.id, "running")
        _insert_raw_stop_input(
            self.db_path,
            self.process.id,
            initial["run_id"],
            payload_json="{not-json",
        )
        _, stderr = child.communicate(timeout=10)
        self.assertEqual(child.returncode, 1)
        self.assertIn("unreadable", stderr.lower())
        self.assertEqual(_runtime_row(self.db_path, initial["run_id"])["state"], "running")
        self.assertEqual(
            _stop_event_rows(self.db_path, initial["run_id"]),
            [],
        )
        self.assertEqual(self._attempt_lock(self.lock_path).returncode, 0)

    def test_node_stop_read_failure_exits_and_preserves_input(self) -> None:
        child = self._start_stop_node(
            code=ENTRY_STOP_FAILURE_CODE,
            extra_args=("read_after_request",),
        )
        initial = self._wait_for_runtime_state(self.db_path, self.process.id, "running")
        result = self._submit_stop(initial["run_id"])
        self.assertEqual(result.returncode, 0, result.stderr)
        _, stderr = child.communicate(timeout=10)
        self.assertEqual(child.returncode, 1)
        self.assertIn("read failed 3 consecutive times", stderr.lower())
        runtime = _runtime_row(self.db_path, initial["run_id"])
        self.assertEqual(runtime["state"], "running")
        self.assertIsNone(runtime["stopped_at"])
        self.assertIsNotNone(_stop_input_row(self.db_path, initial["run_id"]))
        self.assertEqual(_stop_event_rows(self.db_path, initial["run_id"]), [])
        view = self._stop_view(initial["run_id"])
        self.assertEqual(view.state, "submitted")
        self.assertEqual(self._attempt_lock(self.lock_path).returncode, 0)

    def test_node_stop_acceptance_failure_keeps_read(self) -> None:
        child = self._start_stop_node(
            code=ENTRY_STOP_FAILURE_CODE,
            extra_args=("accept",),
        )
        initial = self._wait_for_runtime_state(self.db_path, self.process.id, "running")
        result = self._submit_stop(initial["run_id"])
        self.assertEqual(result.returncode, 0, result.stderr)
        _, stderr = child.communicate(timeout=10)
        self.assertEqual(child.returncode, 1)
        self.assertIn("acceptance failed 3 consecutive times", stderr.lower())
        self.assertEqual(_runtime_row(self.db_path, initial["run_id"])["state"], "running")
        rows = _stop_event_rows(self.db_path, initial["run_id"])
        types = [row["type"] for row in rows]
        self.assertEqual(types, [RUNTIME_STOP_REQUEST_READ])
        view = self._stop_view(initial["run_id"])
        self.assertEqual(view.state, "read")
        self.assertEqual(self._attempt_lock(self.lock_path).returncode, 0)

    def test_node_stop_completion_failure_keeps_accepted(self) -> None:
        child = self._start_stop_node(
            code=ENTRY_STOP_FAILURE_CODE,
            extra_args=("complete",),
        )
        initial = self._wait_for_runtime_state(self.db_path, self.process.id, "running")
        result = self._submit_stop(initial["run_id"])
        self.assertEqual(result.returncode, 0, result.stderr)
        _, stderr = child.communicate(timeout=10)
        self.assertEqual(child.returncode, 1)
        self.assertIn("stop completion failed 3 consecutive times", stderr.lower())
        runtime = _runtime_row(self.db_path, initial["run_id"])
        self.assertEqual(runtime["state"], "stopping")
        self.assertIsNone(runtime["stopped_at"])
        rows = _stop_event_rows(self.db_path, initial["run_id"])
        types = {row["type"] for row in rows}
        self.assertEqual(
            types,
            {RUNTIME_STOP_REQUEST_READ, RUNTIME_STOP_REQUEST_ACCEPTED},
        )
        view = self._stop_view(initial["run_id"])
        self.assertEqual(view.state, "accepted")
        self.assertEqual(self._attempt_lock(self.lock_path).returncode, 0)

    def test_stop_read_failure_count_resets_after_success(self) -> None:
        child = self._start_stop_node(
            code=ENTRY_STOP_FAILURE_CODE,
            extra_args=("read_reset",),
        )
        _, stderr = child.communicate(timeout=10)
        self.assertEqual(child.returncode, 1)
        self.assertIn("read failed 3 consecutive times", stderr.lower())
        self.assertEqual(
            stderr.count("Stop request read temporarily failed (1/3)"),
            2,
        )
        runtime = _latest_runtime_row(self.db_path, self.process.id)
        self.assertEqual(runtime["state"], "running")
        self.assertEqual(self._attempt_lock(self.lock_path).returncode, 0)

    def test_stop_and_heartbeat_failure_counters_are_independent(self) -> None:
        child = self._start_stop_node(
            heartbeat=0.02,
            stop_check=0.1,
            code=ENTRY_STOP_FAILURE_CODE,
            extra_args=("independent",),
        )
        initial = self._wait_for_runtime_state(self.db_path, self.process.id, "running")
        result = self._submit_stop(initial["run_id"])
        self.assertEqual(result.returncode, 0, result.stderr)
        _, stderr = child.communicate(timeout=10)
        self.assertEqual(child.returncode, 0, stderr)
        self.assertIn("Heartbeat temporarily failed (1/3)", stderr)
        self.assertIn("Stop request read temporarily failed (1/3)", stderr)
        self.assertEqual(_runtime_row(self.db_path, initial["run_id"])["state"], "stopped")
        view = self._stop_view(initial["run_id"])
        self.assertEqual(view.state, "completed")
        self.assertEqual(self._attempt_lock(self.lock_path).returncode, 0)

    def test_interrupt_after_accept_gives_ctrl_c_priority(self) -> None:
        child = self._start_stop_node(
            code=ENTRY_STOP_FAILURE_CODE,
            extra_args=("interrupt_after_accept",),
        )
        initial = self._wait_for_runtime_state(self.db_path, self.process.id, "running")
        result = self._submit_stop(initial["run_id"])
        self.assertEqual(result.returncode, 0, result.stderr)
        _, stderr = child.communicate(timeout=10)
        self.assertEqual(child.returncode, 0, stderr)
        runtime = _runtime_row(self.db_path, initial["run_id"])
        self.assertEqual(runtime["state"], "stopped")
        self.assertEqual(runtime["stop_reason"], "normal_exit")
        view = self._stop_view(initial["run_id"])
        self.assertEqual(view.state, "abandoned")
        self.assertEqual(view.conflict_reasons, ())
        normal = _normal_exit_rows(self.db_path, self.process.id)
        abandoned = [
            row
            for row in _stop_event_rows(self.db_path, initial["run_id"])
            if row["type"] == RUNTIME_STOP_REQUEST_ABANDONED
        ]
        self.assertEqual(len(normal), 1)
        self.assertEqual(normal[0]["payload_json"].count("accepted"), 1)
        self.assertEqual(len(abandoned), 1)
        self.assertEqual(abandoned[0]["caused_by_event_id"], normal[0]["id"])
        self.assertEqual(self._attempt_lock(self.lock_path).returncode, 0)

    def test_interrupt_after_complete_does_not_overwrite_completed(self) -> None:
        child = self._start_stop_node(
            code=ENTRY_STOP_FAILURE_CODE,
            extra_args=("interrupt_after_complete",),
        )
        initial = self._wait_for_runtime_state(self.db_path, self.process.id, "running")
        result = self._submit_stop(initial["run_id"])
        self.assertEqual(result.returncode, 0, result.stderr)
        _, stderr = child.communicate(timeout=10)
        self.assertEqual(child.returncode, 0, stderr)
        runtime = _runtime_row(self.db_path, initial["run_id"])
        self.assertEqual(runtime["state"], "stopped")
        self.assertEqual(runtime["stop_reason"], "stop_requested")
        view = self._stop_view(initial["run_id"])
        self.assertEqual(view.state, "completed")
        self.assertEqual(view.conflict_reasons, ())
        self.assertEqual(_normal_exit_rows(self.db_path, self.process.id), [])
        abandoned = [
            row
            for row in _stop_event_rows(self.db_path, initial["run_id"])
            if row["type"] == RUNTIME_STOP_REQUEST_ABANDONED
        ]
        self.assertEqual(abandoned, [])
        self.assertEqual(self._attempt_lock(self.lock_path).returncode, 0)

    def test_node_terminated_process_cleanup_child(self) -> None:
        store = SQLiteStore(self.db_path).open_existing()
        old = store.start_runtime_instance(self.process.id, 7100)
        store.request_runtime_stop(self.process.id, old.run_id, None)
        store.mark_runtime_stop_read(old.run_id)
        process_before = store.get_process(self.process.id)
        state_before = store.get_process_state(self.process.id)
        store.set_process_lifecycle(self.process.id, "terminated")
        store.close()
        store = SQLiteStore(self.db_path).open_existing()
        process_terminated = store.get_process(self.process.id)
        store.close()

        result = self._run_child(
            ENTRY_CODE,
            self.process.id,
            self.db_path,
            self.lock_path,
            0.05,
            timeout=15.0,
        )
        self.assertEqual(result.returncode, 1)
        self.assertIn("startup refused", result.stderr.lower())
        self.assertEqual(_runtime_row(self.db_path, old.run_id)["state"], "lost")
        view = self._stop_view(old.run_id)
        self.assertEqual(view.state, "abandoned")
        self.assertEqual(view.conflict_reasons, ())
        self.assertEqual(self.store_counts_after_children()["runtime_instances"], 1)
        self.assertEqual(self.store_counts_after_children()["processes"], 1)
        store = SQLiteStore(self.db_path).open_existing()
        self.assertEqual(store.get_process(self.process.id), process_terminated)
        self.assertEqual(store.get_process_state(self.process.id), state_before)
        self.assertEqual(store.get_process(self.process.id).lifecycle_state, "terminated")
        store.close()
        self.assertNotEqual(process_before.lifecycle_state, "terminated")
        self.assertIsNotNone(process_terminated)
        self.assertEqual(self._attempt_lock(self.lock_path).returncode, 0)

    def test_node_terminated_process_cleanup_requires_lock(self) -> None:
        store = SQLiteStore(self.db_path).open_existing()
        old = store.start_runtime_instance(self.process.id, 7200)
        store.request_runtime_stop(self.process.id, old.run_id, None)
        store.mark_runtime_stop_read(old.run_id)
        store.set_process_lifecycle(self.process.id, "terminated")
        store.close()
        holder = self._start_lock_holder(self.lock_path)
        before = _database_snapshot(self.db_path)
        result = self._run_entry(self.process.id)
        self.assertEqual(result.returncode, 1)
        self.assertIn("lock unavailable", result.stderr.lower())
        self.assertEqual(_database_snapshot(self.db_path), before)
        self.assertEqual(_runtime_row(self.db_path, old.run_id)["state"], "running")
        holder.communicate(input="exit\n", timeout=10)
        self.assertEqual(holder.returncode, 0)

    def test_node_recovery_with_accepted_request_child(self) -> None:
        store = SQLiteStore(self.db_path).open_existing()
        old = store.start_runtime_instance(self.process.id, 7300)
        store.request_runtime_stop(self.process.id, old.run_id, None)
        store.mark_runtime_stop_read(old.run_id)
        accepted = store.accept_runtime_stop(old.run_id)
        store.close()

        child = self._popen(
            ENTRY_CODE,
            self.process.id,
            self.db_path,
            self.lock_path,
            0.05,
            0.02,
        )
        new_row = self._wait_for_runtime_state(
            self.db_path,
            self.process.id,
            "running",
            exclude_run_id=old.run_id,
        )
        self.assertEqual(_runtime_row(self.db_path, old.run_id)["state"], "lost")
        view = self._stop_view(old.run_id)
        self.assertEqual(view.state, "abandoned")
        self.assertEqual(view.conflict_reasons, ())
        abandoned = [
            row
            for row in _stop_event_rows(self.db_path, old.run_id)
            if row["type"] == RUNTIME_STOP_REQUEST_ABANDONED
        ]
        self.assertEqual(len(abandoned), 1)
        self.assertEqual(abandoned[0]["caused_by_event_id"], accepted.accepted_event_id)
        self.assertNotEqual(new_row["run_id"], old.run_id)
        self.assertEqual(self.store_counts_after_children()["processes"], 1)
        self.assertEqual(child.poll(), None)
        self._wait_for_heartbeat_updates(
            self.db_path,
            self.process.id,
            minimum=1,
        )
        child.kill()
        child.communicate(timeout=10)

    def test_node_recovery_with_conflicting_request_chain_child(self) -> None:
        store = SQLiteStore(self.db_path).open_existing()
        old = store.start_runtime_instance(self.process.id, 7400)
        store.request_runtime_stop(self.process.id, old.run_id, None)
        store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_ACCEPTED,
            {"schema": 1, "run_id": old.run_id},
            input_id=runtime_stop_request_input_id(old.run_id),
            caused_by_event_id=None,
        )
        store.close()
        runtime_count = self.store_counts_after_children()["runtime_instances"]
        result = self._run_entry(self.process.id)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(_runtime_row(self.db_path, old.run_id)["state"], "running")
        self.assertEqual(self.store_counts_after_children()["runtime_instances"], runtime_count)
        view = self._stop_view(old.run_id)
        self.assertEqual(view.state, "conflict")
        self.assertIn("accepted_without_read", view.conflict_reasons)

    def test_status_runtime_shows_running_stopped_and_lost_instances(self) -> None:
        store = SQLiteStore(self.db_path).open_existing()
        first = store.start_runtime_instance(self.process.id, 4320)
        store.finish_runtime_instance(first.run_id, "stopped", "normal_exit")
        second = store.start_runtime_instance(self.process.id, 4321)
        third = store.start_runtime_instance(self.process.id, 4322)
        store.close()
        before = _database_snapshot(self.db_path)
        output = io.StringIO()
        error = io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(error):
            code = cli.main(["status", "--db", str(self.db_path), "--runtime"])
        self.assertEqual(code, 0, error.getvalue())
        text = output.getvalue()
        self.assertIn(f"run_id: {first.run_id}", text)
        self.assertIn(f"run_id: {second.run_id}", text)
        self.assertIn(f"run_id: {third.run_id}", text)
        self.assertIn("state: stopped", text)
        self.assertIn("state: lost", text)
        self.assertIn("state: running", text)
        self.assertEqual(_database_snapshot(self.db_path), before)

    def test_status_runtime_shows_stop_requests_and_conflict_read_only(self) -> None:
        store = SQLiteStore(self.db_path).open_existing()
        active = store.start_runtime_instance(self.process.id, 43210)
        store.request_runtime_stop(self.process.id, active.run_id, "inspect")
        store.append_event(
            self.process.id,
            RUNTIME_STOP_REQUEST_ACCEPTED,
            {"schema": 1, "run_id": active.run_id},
            input_id=runtime_stop_request_input_id(active.run_id),
            caused_by_event_id=None,
        )
        store.close()
        before = _database_snapshot(self.db_path)

        output = io.StringIO()
        error = io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(error):
            code = cli.main(["status", "--db", str(self.db_path), "--runtime"])
        self.assertEqual(code, 0, error.getvalue())
        text = output.getvalue()
        self.assertIn("Runtime instances:", text)
        self.assertIn("process_lifecycle:", text)
        self.assertIn("Stop requests:", text)
        self.assertIn(f"run_id: {active.run_id}", text)
        self.assertIn("state: conflict", text)
        self.assertIn("accepted_without_read", text)
        self.assertIn("normal_exit_event_id:", text)
        self.assertEqual(_database_snapshot(self.db_path), before)

    def test_status_runtime_is_read_only_and_shows_active_fields(self) -> None:
        store = SQLiteStore(self.db_path).open_existing()
        active = store.start_runtime_instance(self.process.id, 43210)
        store.close()
        before = _database_snapshot(self.db_path)

        default_stdout = io.StringIO()
        default_stderr = io.StringIO()
        with contextlib.redirect_stdout(default_stdout), contextlib.redirect_stderr(default_stderr):
            default_code = cli.main(["status", "--db", str(self.db_path)])
        self.assertEqual(default_code, 0, default_stderr.getvalue())
        self.assertNotIn("Runtime instances:", default_stdout.getvalue())

        runtime_stdout = io.StringIO()
        runtime_stderr = io.StringIO()
        with contextlib.redirect_stdout(runtime_stdout), contextlib.redirect_stderr(runtime_stderr):
            runtime_code = cli.main(
                ["status", "--db", str(self.db_path), "--runtime"]
            )
        self.assertEqual(runtime_code, 0, runtime_stderr.getvalue())
        output = runtime_stdout.getvalue()
        self.assertIn("Runtime instances:", output)
        self.assertIn(f"process_id: {active.process_id}", output)
        self.assertIn(f"run_id: {active.run_id}", output)
        self.assertIn(f"pid: {active.pid}", output)
        self.assertIn(f"state: {active.state}", output)
        self.assertIn("started_at:", output)
        self.assertIn("heartbeat_at:", output)
        self.assertRegex(output, r"heartbeat_age_seconds: -?\d+\.\d+")
        self.assertEqual(_database_snapshot(self.db_path), before)

    def test_public_parser_requires_process_id(self) -> None:
        parser = node_runtime.build_parser()
        args = parser.parse_args(["--process-id", self.process.id])
        self.assertEqual(args.process_id, self.process.id)
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                parser.parse_args([])


if __name__ == "__main__":
    unittest.main()
