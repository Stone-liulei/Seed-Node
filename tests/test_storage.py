"""Persistence tests. Every test uses its own in-memory SQLite database."""

from __future__ import annotations

import contextlib
import io
import sqlite3
import tempfile
import unittest
from datetime import timezone
from pathlib import Path

from seednode import cli
from seednode.cognition import COGNITION_INPUT_OBSERVED_EVENT_TYPE
from seednode.domain.runtime import runtime_stop_request_input_id
from seednode.storage import (
    SCHEMA_VERSION,
    NotFoundError,
    SQLiteStore,
    SchemaVersionError,
    StateVersionConflict,
)
from seednode.storage.sqlite import (
    SCHEMA_FILE,
    TABLE_NAMES,
    V1_TABLE_NAMES,
    StorageCommitOutcomeUnknownError,
    StorageConnectionError,
)


class _CommitFailingConnection:
    """Delegate SQLite operations but fail the outer commit."""

    def __init__(
        self,
        inner: sqlite3.Connection,
        *,
        fail_commit: bool = True,
        fail_rollback: bool = False,
        fail_close: bool = False,
        commit_then_raise: bool = False,
        rollback_noop: bool = False,
    ):
        self._inner = inner
        self.fail_commit = fail_commit
        self.fail_rollback = fail_rollback
        self.fail_close = fail_close
        self.commit_then_raise = commit_then_raise
        self.rollback_noop = rollback_noop

    @property
    def in_transaction(self) -> bool:
        return self._inner.in_transaction

    def execute(self, *args, **kwargs):
        return self._inner.execute(*args, **kwargs)

    def commit(self) -> None:
        if self.commit_then_raise:
            self._inner.commit()
            raise sqlite3.OperationalError("simulated post-commit failure")
        if self.fail_commit:
            raise sqlite3.OperationalError("simulated commit failure")
        self._inner.commit()

    def rollback(self) -> None:
        if self.fail_rollback:
            raise sqlite3.OperationalError("simulated rollback failure")
        if self.rollback_noop:
            return
        self._inner.rollback()

    def close(self) -> None:
        if self.fail_close:
            raise sqlite3.OperationalError("simulated close failure")
        self._inner.close()


class SQLiteStoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.store = SQLiteStore(":memory:").initialize()

    def tearDown(self) -> None:
        self.store.close()

    def _process_with_mechanisms(self, count: int = 2):
        process = self.store.create_process("process")
        mechanisms = [
            self.store.add_mechanism(
                process.id,
                f"mechanism-{index}",
                "counter",
                config={"index": index},
            )
            for index in range(count)
        ]
        return process, mechanisms

    def _insert_input(
        self,
        process_id: str,
        input_id: str,
        kind: str,
        received_at: str,
        payload_json: str = "{}",
    ) -> None:
        self.store._require_connection().execute(
            "INSERT INTO inputs (id, process_id, kind, payload_json, source_type, "
            "source_id, received_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                input_id,
                process_id,
                kind,
                payload_json,
                "test",
                input_id,
                received_at,
            ),
        )

    def test_schema_version_and_required_tables(self) -> None:
        self.assertEqual(self.store.schema_version, SCHEMA_VERSION)
        self.assertEqual(set(self.store.table_counts()), set(TABLE_NAMES))
        self.assertIn("runtime_instances", self.store.table_counts())
        self.assertNotIn("tasks", self.store.table_counts())
        self.store.initialize()
        self.assertEqual(self.store.schema_version, SCHEMA_VERSION)

    def test_unknown_schema_version_is_rejected_without_rebuild(self) -> None:
        process = self.store.create_process("preserve-me")
        self.store._require_connection().execute("PRAGMA user_version = 99")
        with self.assertRaises(SchemaVersionError):
            self.store.initialize()
        self.assertEqual(self.store.schema_version, 99)
        self.assertIsNotNone(self.store.get_process(process.id))

    def test_process_state_version_conflict_and_utc(self) -> None:
        process = self.store.create_process("stateful", {"stage": 0})
        initial_state = self.store.get_process_state(process.id)
        self.assertEqual(initial_state.version, 0)
        self.assertEqual(initial_state.updated_at.utcoffset(), timezone.utc.utcoffset(None))
        self.assertEqual(process.updated_at.utcoffset(), timezone.utc.utcoffset(None))

        updated = self.store.update_process_state(
            process.id, {"stage": 1}, expected_version=0
        )
        self.assertEqual(updated.version, 1)
        self.assertEqual(updated.state, {"stage": 1})
        self.assertEqual(self.store.get_process(process.id).updated_at, process.updated_at)

        with self.assertRaises(StateVersionConflict):
            self.store.update_process_state(process.id, {"stage": 2}, expected_version=0)
        current = self.store.get_process_state(process.id)
        self.assertEqual(current.version, 1)
        self.assertEqual(current.state, {"stage": 1})

    def test_foreign_keys_are_enforced(self) -> None:
        with self.assertRaises(NotFoundError):
            self.store.add_mechanism("missing-process", "m", "counter")
        process = self.store.create_process("fk-check")
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.append_event(
                process.id,
                "invalid-association",
                input_id="missing-input",
            )

    def test_relation_identity_endpoints_and_append_history(self) -> None:
        process, mechanisms = self._process_with_mechanisms(3)
        relation = self.store.create_relation(
            process.id,
            "depends_on",
            [
                (mechanisms[0].id, "source"),
                (mechanisms[1].id, "target"),
            ],
            attributes={"weight": 1},
            status="active",
        )
        self.assertEqual(
            [change.change_type for change in self.store.list_relation_changes(relation.id)],
            ["created"],
        )
        self.assertEqual(len(self.store.list_relation_endpoints(relation.id)), 2)

        updated = self.store.update_relation_attributes(relation.id, {"weight": 2})
        self.assertEqual(updated.attributes, {"weight": 2})
        status_updated = self.store.set_relation_status(relation.id, "paused")
        self.assertEqual(status_updated.status, "paused")

        added = self.store.add_relation_endpoint(
            relation.id, mechanisms[2].id, "observer"
        )
        self.assertEqual(len(self.store.list_relation_endpoints(relation.id)), 3)
        removed = self.store.deactivate_relation_endpoint(added.id)
        self.assertFalse(removed.active)
        self.assertIsNotNone(removed.removed_at)

        active = self.store.list_relation_endpoints(relation.id)
        self.assertEqual(len(active), 2)
        all_endpoints = self.store.list_relation_endpoints(
            relation.id, include_inactive=True
        )
        self.assertEqual(len(all_endpoints), 3)

        changes = self.store.list_relation_changes(relation.id)
        self.assertEqual(
            [change.change_type for change in changes],
            [
                "created",
                "attributes_updated",
                "status_changed",
                "endpoint_added",
                "endpoint_removed",
            ],
        )
        before, after = changes[1].payload["before"], changes[1].payload["after"]
        self.assertEqual(before, {"weight": 1})
        self.assertEqual(after, {"weight": 2})
        self.assertEqual(changes[2].payload, {"before": "active", "after": "paused"})
        self.assertTrue(all(change.event_id is None for change in changes))

    def test_event_links_and_memory_lifecycle(self) -> None:
        process, mechanisms = self._process_with_mechanisms(2)
        relation = self.store.create_relation(
            process.id,
            "rel",
            [(mechanisms[0].id, "left"), (mechanisms[1].id, "right")],
        )
        input_record = self.store.add_input(
            process.id,
            "task",
            {"goal": "observe"},
            source_type="client",
            source_id="input-1",
        )
        first_event = self.store.append_event(
            process.id,
            "observation",
            {"value": 1},
            source_type="input",
            source_id=input_record.id,
            input_id=input_record.id,
            mechanism_id=mechanisms[0].id,
            relation_id=relation.id,
        )
        second_event = self.store.append_event(
            process.id,
            "feedback",
            {"value": 2},
            caused_by_event_id=first_event.id,
        )
        self.assertEqual(second_event.caused_by_event_id, first_event.id)

        memory = self.store.add_memory(
            process.id,
            "episodic",
            "observed feedback",
            source_event_id=second_event.id,
        )
        self.assertEqual(memory.source_event_id, second_event.id)
        self.assertEqual(memory.status, "active")
        changed = self.store.set_memory_status(memory.id, "superseded")
        self.assertEqual(changed.status, "superseded")
        self.assertGreaterEqual(changed.updated_at, memory.updated_at)
        self.assertEqual(len(self.store.list_events(process.id)), 2)
        self.assertEqual(len(self.store.list_memories(process.id)), 1)

    def test_event_causal_reference_round_trip_and_delete_restriction(self) -> None:
        process = self.store.create_process("causal-node")
        first = self.store.append_event(process.id, "runtime.event", {"n": 1})
        second = self.store.append_event(
            process.id,
            "runtime.event",
            {"n": 2},
            caused_by_event_id=first.id,
        )
        loaded = {event.id: event for event in self.store.list_events(process.id)}
        self.assertEqual(loaded[second.id].caused_by_event_id, first.id)
        self.assertIsNone(loaded[first.id].caused_by_event_id)
        with self.assertRaises(sqlite3.IntegrityError):
            self.store._require_connection().execute(
                "DELETE FROM events WHERE id = ?", (first.id,)
            )
        stored = {event.id for event in self.store.list_events(process.id)}
        self.assertEqual(stored, {first.id, second.id})

    def test_transaction_rolls_back_relation_event_and_change(self) -> None:
        process, mechanisms = self._process_with_mechanisms(2)
        before = self.store.table_counts()
        with self.assertRaises(sqlite3.IntegrityError):
            with self.store.transaction():
                relation = self.store.create_relation(
                    process.id,
                    "transaction-check",
                    [(mechanisms[0].id, "a"), (mechanisms[1].id, "b")],
                )
                self.store.append_event(
                    process.id,
                    "should-fail",
                    relation_id=relation.id,
                    caused_by_event_id="missing-event",
                )
        after = self.store.table_counts()
        self.assertEqual(before, after)
        self.assertEqual(self.store.list_relations(process.id), [])

    def test_pending_cognition_inputs_filters_and_orders(self) -> None:
        process = self.store.create_process("cognition-pending")
        other = self.store.create_process("other")
        self._insert_input(
            process.id,
            "input-late",
            "task",
            "2026-12-23T00:00:02.000000+00:00",
        )
        self._insert_input(
            process.id,
            "input-early",
            "task",
            "2026-12-23T00:00:01.000000+00:00",
        )
        stop_id = runtime_stop_request_input_id("run-1")
        self._insert_input(
            process.id,
            stop_id,
            "task",
            "2026-12-23T00:00:00.000000+00:00",
        )
        self.store.add_input(process.id, "runtime.stop_request", {"stop": True})
        self.store.add_input(
            other.id,
            "task",
            {"other_process": True},
        )
        observed = self.store.add_input(process.id, "task", {"observed": True})
        self.store.append_event(
            process.id,
            COGNITION_INPUT_OBSERVED_EVENT_TYPE,
            {"input_id": observed.id},
            input_id=observed.id,
        )
        before = self.store.table_counts()

        pending = self.store.list_pending_cognition_inputs(process.id, "run-1")

        self.assertEqual([item.id for item in pending], ["input-early", "input-late"])
        self.assertNotIn(stop_id, {item.id for item in pending})
        self.assertNotIn(observed.id, {item.id for item in pending})
        self.assertEqual(before, self.store.table_counts())

    def test_pending_cognition_inputs_excludes_all_runtime_stop_prefixes(self) -> None:
        process = self.store.create_process("cognition-stop-prefix")
        other = self.store.create_process("other-stop-prefix")
        prefix_cases = (
            ("runtime-stop", "2026-12-23T00:00:01.000000+00:00"),
            ("runtime-stopX:abc", "2026-12-23T00:00:02.000000+00:00"),
            ("xruntime-stop:abc", "2026-12-23T00:00:03.000000+00:00"),
            ("runtime-stopper:abc", "2026-12-23T00:00:04.000000+00:00"),
        )
        for input_id, received_at in prefix_cases:
            self._insert_input(process.id, input_id, "task", received_at)
        self._insert_input(
            process.id,
            "input-normal",
            "task",
            "2026-12-23T00:00:05.000000+00:00",
        )
        self._insert_input(
            process.id,
            runtime_stop_request_input_id("old-run"),
            "task",
            "2026-12-23T00:00:06.000000+00:00",
        )
        self._insert_input(
            process.id,
            runtime_stop_request_input_id("other-run"),
            "runtime.stop_request",
            "2026-12-23T00:00:07.000000+00:00",
        )
        self._insert_input(
            process.id,
            "runtime-stop:",
            "task",
            "2026-12-23T00:00:08.000000+00:00",
        )
        self._insert_input(
            process.id,
            runtime_stop_request_input_id("current-run"),
            "task",
            "2026-12-23T00:00:09.000000+00:00",
        )
        self._insert_input(
            process.id,
            "runtime-other-kind",
            "runtime.other",
            "2026-12-23T00:00:10.000000+00:00",
        )
        self._insert_input(
            other.id,
            "input-other-process",
            "task",
            "2026-12-23T00:00:11.000000+00:00",
        )

        pending = self.store.list_pending_cognition_inputs(process.id, "current-run")

        self.assertEqual(
            [item.id for item in pending],
            [
                "runtime-stop",
                "runtime-stopX:abc",
                "xruntime-stop:abc",
                "runtime-stopper:abc",
                "input-normal",
            ],
        )

    def test_pending_cognition_inputs_has_no_fixed_limit(self) -> None:
        process = self.store.create_process("cognition-many")
        for index in range(70):
            self.store.add_input(process.id, "task", {"index": index})

        pending = self.store.list_pending_cognition_inputs(process.id, "run-1")

        self.assertEqual(len(pending), 70)

    def test_memories_by_source_event_filters_and_returns_all_statuses(self) -> None:
        process = self.store.create_process("memory-source")
        other = self.store.create_process("memory-other")
        first_event = self.store.append_event(
            process.id,
            "cognition.representation.formed",
            {"value": 1},
        )
        second_event = self.store.append_event(
            process.id,
            "cognition.representation.formed",
            {"value": 2},
        )
        other_event = self.store.append_event(
            other.id,
            "cognition.representation.formed",
            {"value": 3},
        )
        first = self.store.add_memory(
            process.id,
            "cognition.representation",
            "first",
            source_event_id=first_event.id,
        )
        second = self.store.add_memory(
            process.id,
            "cognition.representation",
            "second",
            source_event_id=first_event.id,
            status="superseded",
        )
        self.store.add_memory(
            process.id,
            "cognition.representation",
            "unrelated",
            source_event_id=second_event.id,
        )
        self.store.add_memory(
            other.id,
            "cognition.representation",
            "other process",
            source_event_id=other_event.id,
        )
        before = self.store.table_counts()

        found = self.store.list_memories_by_source_event(
            process.id,
            first_event.id,
        )

        self.assertEqual({memory.id for memory in found}, {first.id, second.id})
        self.assertEqual({memory.status for memory in found}, {"active", "superseded"})
        self.assertEqual(before, self.store.table_counts())

    def test_outer_commit_failure_rolls_back_and_clears_transaction(self) -> None:
        process = self.store.create_process("commit-failure")
        original = self.store._connection
        proxy = _CommitFailingConnection(original)
        self.store._connection = proxy
        try:
            with self.assertRaises(sqlite3.OperationalError):
                with self.store.transaction():
                    self.store.append_event(
                        process.id,
                        "transaction-check",
                        {"n": 1},
                    )
            self.assertFalse(proxy.in_transaction)
            self.assertFalse(self.store.connection_invalid)
            self.assertEqual(self.store.list_events(process.id), [])
            proxy.fail_commit = False
            after = self.store.append_event(process.id, "after-rollback", {"n": 2})
            self.assertEqual(
                [event.id for event in self.store.list_events(process.id)],
                [after.id],
            )
        finally:
            self.store._connection = original

    def test_rollback_failure_invalidates_connection_and_rejects_reuse(self) -> None:
        failing_store = SQLiteStore(":memory:").initialize()
        try:
            process = failing_store.create_process("commit-rollback-failure")
            inner = failing_store._connection
            proxy = _CommitFailingConnection(inner, fail_rollback=True)
            failing_store._connection = proxy
            with self.assertRaises(StorageConnectionError) as raised:
                with failing_store.transaction():
                    failing_store.append_event(
                        process.id,
                        "transaction-check",
                        {"n": 1},
                    )
            self.assertTrue(failing_store.connection_invalid)
            self.assertIsInstance(raised.exception.__cause__, sqlite3.OperationalError)
            self.assertIn("commit", str(raised.exception.__cause__))
            with self.assertRaises(StorageConnectionError):
                failing_store.list_events(process.id)
            with self.assertRaises(StorageConnectionError):
                failing_store.append_event(process.id, "after", {"n": 2})
            with self.assertRaises(StorageConnectionError):
                with failing_store.transaction():
                    pass
            with self.assertRaises(StorageConnectionError):
                failing_store.create_process("after-invalid")
            with self.assertRaises(StorageConnectionError):
                failing_store.initialize()
            with self.assertRaises(StorageConnectionError):
                failing_store.open_existing()
        finally:
            failing_store.close()

    def test_rollback_that_leaves_transaction_open_invalidates_connection(self) -> None:
        failing_store = SQLiteStore(":memory:").initialize()
        try:
            process = failing_store.create_process("rollback-still-open")
            inner = failing_store._connection
            proxy = _CommitFailingConnection(inner, rollback_noop=True)
            failing_store._connection = proxy
            with self.assertRaises(StorageConnectionError) as raised:
                with failing_store.transaction():
                    failing_store.append_event(
                        process.id,
                        "transaction-check",
                        {"n": 1},
                    )
            self.assertIsInstance(raised.exception.__cause__, sqlite3.OperationalError)
            self.assertTrue(failing_store.connection_invalid)
            with self.assertRaises(StorageConnectionError):
                failing_store.list_events(process.id)
        finally:
            failing_store.close()

    def test_connection_invalid_survives_close_failure(self) -> None:
        failing_store = SQLiteStore(":memory:").initialize()
        inner = failing_store._connection
        try:
            process = failing_store.create_process("close-failure")
            proxy = _CommitFailingConnection(
                inner,
                fail_rollback=True,
                fail_close=True,
            )
            failing_store._connection = proxy
            with self.assertRaises(StorageConnectionError) as raised:
                with failing_store.transaction():
                    failing_store.append_event(
                        process.id,
                        "transaction-check",
                        {"n": 1},
                    )
            self.assertIsInstance(raised.exception.__cause__, sqlite3.OperationalError)
            self.assertTrue(failing_store.connection_invalid)
            failing_store.close()
            self.assertTrue(failing_store.connection_invalid)
            with self.assertRaises(StorageConnectionError):
                failing_store.list_events(process.id)
        finally:
            try:
                inner.close()
            except sqlite3.Error:
                pass

    def test_commit_outcome_unknown_keeps_connection_usable(self) -> None:
        process = self.store.create_process("commit-outcome-unknown")
        original = self.store._connection
        proxy = _CommitFailingConnection(original, commit_then_raise=True)
        self.store._connection = proxy
        try:
            with self.assertRaises(StorageCommitOutcomeUnknownError) as raised:
                with self.store.transaction():
                    event = self.store.append_event(
                        process.id,
                        "transaction-check",
                        {"n": 1},
                    )
            self.assertIsInstance(raised.exception.__cause__, sqlite3.OperationalError)
            self.assertFalse(self.store.connection_invalid)
            self.assertFalse(proxy.in_transaction)
            self.assertEqual(
                [item.id for item in self.store.list_events(process.id)],
                [event.id],
            )
            proxy.commit_then_raise = False
            proxy.fail_commit = False
            after = self.store.append_event(process.id, "after-unknown", {"n": 2})
            self.assertEqual(len(self.store.list_events(process.id)), 2)
            self.assertEqual(self.store.get_event(after.id).id, after.id)
        finally:
            self.store._connection = original


V1_FIXTURE_TIME = "2026-12-22T08:00:00.000000+00:00"


def _create_v1_database(path: Path) -> None:
    connection = sqlite3.connect(path)
    try:
        connection.executescript(SCHEMA_FILE.read_text(encoding="utf-8"))
        connection.execute("PRAGMA user_version = 1")
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute(
            "INSERT INTO processes (id, name, lifecycle_state, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?)",
            ("p1", "legacy-node", "active", V1_FIXTURE_TIME, V1_FIXTURE_TIME),
        )
        connection.execute(
            "INSERT INTO process_states (process_id, state_json, version, updated_at) "
            "VALUES (?, ?, ?, ?)",
            ("p1", '{"stage":"legacy"}', 0, V1_FIXTURE_TIME),
        )
        connection.execute(
            "INSERT INTO mechanisms (id, process_id, name, kind, version, config_json, "
            "status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("m1", "p1", "legacy-mechanism", "legacy", "1", "{}", "active",
             V1_FIXTURE_TIME, V1_FIXTURE_TIME),
        )
        connection.execute(
            "INSERT INTO relations (id, process_id, kind, attributes_json, status, "
            "created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            ("r1", "p1", "legacy-relation", '{"weight":1}', "active",
             V1_FIXTURE_TIME, V1_FIXTURE_TIME),
        )
        connection.execute(
            "INSERT INTO relation_endpoints (id, relation_id, mechanism_id, role, "
            "active, created_at, removed_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            ("e1", "r1", "m1", "legacy-role", 1, V1_FIXTURE_TIME, None),
        )
        connection.execute(
            "INSERT INTO relation_changes (id, relation_id, change_type, payload_json, "
            "created_at, event_id) VALUES (?, ?, ?, ?, ?, ?)",
            ("c1", "r1", "created", "{}", V1_FIXTURE_TIME, None),
        )
        connection.execute(
            "INSERT INTO inputs (id, process_id, kind, payload_json, source_type, "
            "source_id, received_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            ("i1", "p1", "task", "{}", "legacy", "input-1", V1_FIXTURE_TIME),
        )
        connection.execute(
            "INSERT INTO events (id, process_id, type, payload_json, occurred_at, "
            "source_type, source_id, input_id, mechanism_id, relation_id, "
            "caused_by_event_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("ev1", "p1", "legacy.event", "{}", V1_FIXTURE_TIME, "legacy",
             "input-1", "i1", "m1", "r1", None),
        )
        connection.execute(
            "INSERT INTO memories (id, process_id, kind, content, source_event_id, "
            "status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            ("mem1", "p1", "note", "legacy memory", "ev1", "active",
             V1_FIXTURE_TIME, V1_FIXTURE_TIME),
        )
        connection.commit()
    finally:
        connection.close()


def _schema_objects(path: Path, table_names: tuple[str, ...] | None = None):
    connection = sqlite3.connect(path)
    try:
        connection.row_factory = sqlite3.Row
        query = (
            "SELECT type, name, tbl_name, sql FROM sqlite_master "
            "WHERE name NOT LIKE 'sqlite_%'"
        )
        params: list[str] = []
        if table_names is not None:
            placeholders = ", ".join("?" for _ in table_names)
            query += f" AND tbl_name IN ({placeholders})"
            params.extend(table_names)
        query += " ORDER BY type, name"
        return [tuple(row) for row in connection.execute(query, params)]
    finally:
        connection.close()


def _table_data(path: Path, table_names: tuple[str, ...]):
    connection = sqlite3.connect(path)
    try:
        connection.row_factory = sqlite3.Row
        return {
            table_name: [
                tuple(row) for row in connection.execute(
                    f"SELECT * FROM {table_name} ORDER BY rowid"
                )
            ]
            for table_name in table_names
        }
    finally:
        connection.close()


def _database_version(path: Path) -> int:
    connection = sqlite3.connect(path)
    try:
        return int(connection.execute("PRAGMA user_version").fetchone()[0])
    finally:
        connection.close()


def _migrate_database(path: Path) -> int:
    store = SQLiteStore(path)
    try:
        return store.migrate()
    finally:
        store.close()


class SchemaMigrationTests(unittest.TestCase):
    def test_migrate_v1_to_v2_preserves_schema_data_and_integrity(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "v1.db"
            _create_v1_database(path)
            old_schema = _schema_objects(path, V1_TABLE_NAMES)
            old_data = _table_data(path, V1_TABLE_NAMES)
            self.assertEqual(_database_version(path), 1)

            self.assertEqual(_migrate_database(path), SCHEMA_VERSION)
            self.assertEqual(_database_version(path), 2)

            self.assertEqual(_schema_objects(path, V1_TABLE_NAMES), old_schema)
            self.assertEqual(_table_data(path, V1_TABLE_NAMES), old_data)

            connection = sqlite3.connect(path)
            try:
                tables = {
                    row[0]
                    for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='table' "
                        "AND name NOT LIKE 'sqlite_%'"
                    )
                }
                self.assertIn("runtime_instances", tables)
                self.assertEqual(
                    connection.execute(
                        "SELECT COUNT(*) FROM runtime_instances"
                    ).fetchone()[0],
                    0,
                )
                self.assertEqual(
                    [row[0] for row in connection.execute("PRAGMA integrity_check")],
                    ["ok"],
                )
                self.assertEqual(
                    len(connection.execute("PRAGMA foreign_key_check").fetchall()),
                    0,
                )
            finally:
                connection.close()

    def test_migrated_v2_accepts_null_pid(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "v1.db"
            _create_v1_database(path)
            self.assertEqual(_migrate_database(path), 2)
            connection = sqlite3.connect(path)
            try:
                pid_column = next(
                    row
                    for row in connection.execute("PRAGMA table_info(runtime_instances)")
                    if row[1] == "pid"
                )
                self.assertEqual(pid_column[2], "INTEGER")
                self.assertEqual(pid_column[3], 0)
                connection.execute("PRAGMA foreign_keys = ON")
                connection.execute(
                    "INSERT INTO runtime_instances (run_id, process_id, pid, state, "
                    "started_at, heartbeat_at, stopped_at, stop_reason) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        "migrated-null-pid",
                        "p1",
                        None,
                        "running",
                        V1_FIXTURE_TIME,
                        V1_FIXTURE_TIME,
                        None,
                        None,
                    ),
                )
                connection.commit()
                row = connection.execute(
                    "SELECT pid FROM runtime_instances WHERE run_id = ?",
                    ("migrated-null-pid",),
                ).fetchone()
                self.assertIsNone(row[0])
                self.assertEqual(
                    [item[0] for item in connection.execute("PRAGMA integrity_check")],
                    ["ok"],
                )
                self.assertEqual(
                    len(connection.execute("PRAGMA foreign_key_check").fetchall()),
                    0,
                )
            finally:
                connection.close()

    def test_migrate_is_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "v1.db"
            _create_v1_database(path)
            self.assertEqual(_migrate_database(path), 2)
            schema_before = _schema_objects(path)
            data_before = _table_data(path, V1_TABLE_NAMES)
            self.assertEqual(_migrate_database(path), 2)
            self.assertEqual(_database_version(path), 2)
            self.assertEqual(_schema_objects(path), schema_before)
            self.assertEqual(_table_data(path, V1_TABLE_NAMES), data_before)

    def test_failed_migration_rolls_back(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "v1.db"
            _create_v1_database(path)
            connection = sqlite3.connect(path)
            try:
                connection.execute(
                    "CREATE INDEX idx_runtime_instances_process_id "
                    "ON processes(name)"
                )
                connection.commit()
            finally:
                connection.close()
            schema_before = _schema_objects(path)
            data_before = _table_data(path, V1_TABLE_NAMES)
            with self.assertRaises(sqlite3.DatabaseError):
                _migrate_database(path)
            self.assertEqual(_database_version(path), 1)
            self.assertEqual(_schema_objects(path), schema_before)
            self.assertEqual(_table_data(path, V1_TABLE_NAMES), data_before)
            connection = sqlite3.connect(path)
            try:
                tables = {
                    row[0]
                    for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    )
                }
            finally:
                connection.close()
            self.assertNotIn("runtime_instances", tables)

    def test_unknown_schema_version_is_rejected_by_migration(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "v1.db"
            _create_v1_database(path)
            connection = sqlite3.connect(path)
            try:
                connection.execute("PRAGMA user_version = 99")
                connection.commit()
            finally:
                connection.close()
            with self.assertRaises(SchemaVersionError):
                _migrate_database(path)
            self.assertEqual(_database_version(path), 99)
            connection = sqlite3.connect(path)
            try:
                tables = {
                    row[0]
                    for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    )
                }
            finally:
                connection.close()
            self.assertNotIn("runtime_instances", tables)

    def test_initialize_does_not_auto_migrate_v1(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "v1.db"
            _create_v1_database(path)
            store = SQLiteStore(path)
            try:
                with self.assertRaises(SchemaVersionError):
                    store.initialize()
            finally:
                store.close()
            self.assertEqual(_database_version(path), 1)
            connection = sqlite3.connect(path)
            try:
                tables = [
                    row[0]
                    for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='table' "
                        "AND name='runtime_instances'"
                    )
                ]
            finally:
                connection.close()
            self.assertEqual(tables, [])

    def test_new_database_matches_migrated_v2_schema(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            new_path = Path(tmp) / "new.db"
            migrated_path = Path(tmp) / "migrated.db"
            _create_v1_database(migrated_path)
            new_store = SQLiteStore(new_path)
            try:
                new_store.initialize()
            finally:
                new_store.close()
            self.assertEqual(_migrate_database(migrated_path), 2)
            self.assertEqual(_schema_objects(new_path), _schema_objects(migrated_path))
            self.assertEqual(_database_version(new_path), 2)
            self.assertEqual(_database_version(migrated_path), 2)

    def test_cli_migrate_command(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "v1.db"
            _create_v1_database(path)
            stdout = io.StringIO()
            stderr = io.StringIO()
            with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                exit_code = cli.main(["migrate", "--db", str(path)])
            self.assertEqual(exit_code, 0)
            self.assertEqual(_database_version(path), 2)
            self.assertIn("Schema version: 2", stdout.getvalue())

    def test_cli_migrate_does_not_create_missing_database(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "missing.db"
            stdout = io.StringIO()
            stderr = io.StringIO()
            with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
                exit_code = cli.main(["migrate", "--db", str(path)])
            self.assertEqual(exit_code, 1)
            self.assertFalse(path.exists())
            self.assertIn("does not exist", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
