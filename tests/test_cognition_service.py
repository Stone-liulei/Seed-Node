"""Tests for the first-generation CognitionService."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import unittest
from dataclasses import replace
from datetime import datetime, timezone
from unittest.mock import patch

from seednode.cognition import (
    COGNITION_INPUT_OBSERVED_EVENT_TYPE,
    COGNITION_MECHANISM_KIND,
    COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
    COGNITION_PROCESSOR_SCHEMA_VERSION,
    COGNITION_REPRESENTATION_FORMED_EVENT_TYPE,
    COGNITION_REPRESENTATION_MEMORY_KIND,
    COGNITION_RESULT_SCHEMA_VERSION,
    UNDERSTANDING_STATUS_NOT_ATTEMPTED,
    CognitionContractError,
    CognitionProcessor,
    ProcessorIdentity,
    Representation,
    canonical_json,
    sha256_digest,
    validate_representation,
)
from seednode.cognition_service import (
    CognitionRecoveryView,
    CognitionService,
    CognitionServiceError,
    RecoveredCognitionResult,
    _validate_observation_and_content,
    build_cognition_processor,
    select_cognition_mechanism,
)
from seednode.domain.runtime import runtime_stop_request_input_id
from seednode.local_minimal_processor import LocalMinimalProcessor
from seednode.storage import SQLiteStore, StorageError
from seednode.storage.sqlite import StorageConnectionError


class _FakeMonotonicClock:
    def __init__(self, value: float = 0.0) -> None:
        self.value = value

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


class _FakeWallClock:
    def __init__(self, value: datetime | None = None) -> None:
        self.value = value or datetime(2026, 12, 23, 2, 0, tzinfo=timezone.utc)

    def __call__(self) -> datetime:
        return self.value


class _RaisingProcessor:
    def __init__(self, identity: ProcessorIdentity) -> None:
        self._identity = identity
        self.calls = 0

    @property
    def identity(self) -> ProcessorIdentity:
        return self._identity

    def represent(self, observation, input_content) -> Representation:
        self.calls += 1
        raise RuntimeError("processor implementation failure")


class _RecordingProcessor:
    def __init__(self, identity: ProcessorIdentity) -> None:
        self._identity = identity
        self.calls = 0
        self._delegate = LocalMinimalProcessor(identity=identity)

    @property
    def identity(self) -> ProcessorIdentity:
        return self._identity

    def represent(self, observation, input_content) -> Representation:
        self.calls += 1
        return self._delegate.represent(observation, input_content)


class _CommitFailingConnection:
    def __init__(
        self,
        inner: sqlite3.Connection,
        *,
        fail_rollback: bool = False,
        fail_close: bool = False,
        commit_then_raise: bool = False,
    ) -> None:
        self._inner = inner
        self.fail_rollback = fail_rollback
        self.fail_close = fail_close
        self.commit_then_raise = commit_then_raise

    @property
    def in_transaction(self) -> bool:
        return self._inner.in_transaction

    def execute(self, *args, **kwargs):
        return self._inner.execute(*args, **kwargs)

    def commit(self) -> None:
        if self.commit_then_raise:
            self._inner.commit()
            raise sqlite3.OperationalError("simulated post-commit failure")
        raise sqlite3.OperationalError("simulated commit failure")

    def rollback(self) -> None:
        if self.fail_rollback:
            raise sqlite3.OperationalError("simulated rollback failure")
        self._inner.rollback()

    def close(self) -> None:
        if self.fail_close:
            raise sqlite3.OperationalError("simulated close failure")
        self._inner.close()


class _MechanismMutatingProcessor:
    def __init__(self, identity: ProcessorIdentity, store, process_id: str) -> None:
        self._identity = identity
        self._store = store
        self._process_id = process_id
        self._delegate = LocalMinimalProcessor(identity=identity)

    @property
    def identity(self) -> ProcessorIdentity:
        return self._identity

    def represent(self, observation, input_content) -> Representation:
        result = self._delegate.represent(observation, input_content)
        self._store.add_mechanism(
            self._process_id,
            "added-during-represent",
            COGNITION_MECHANISM_KIND,
            config={
                "processor": COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
                "processor_schema": COGNITION_PROCESSOR_SCHEMA_VERSION,
                "result_schema": COGNITION_RESULT_SCHEMA_VERSION,
            },
        )
        return result


class _InputMutatingProcessor:
    def __init__(self, identity: ProcessorIdentity, store, input_id: str) -> None:
        self._identity = identity
        self._store = store
        self._input_id = input_id
        self._delegate = LocalMinimalProcessor(identity=identity)

    @property
    def identity(self) -> ProcessorIdentity:
        return self._identity

    def represent(self, observation, input_content) -> Representation:
        result = self._delegate.represent(observation, input_content)
        self._store._require_connection().execute(
            "UPDATE inputs SET payload_json = ? WHERE id = ?",
            (canonical_json({"changed": True}), self._input_id),
        )
        return result


class CognitionServiceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.store = SQLiteStore(":memory:").initialize()
        self.process = self.store.create_process("cognition-service")
        self.store.set_process_lifecycle(self.process.id, "active")
        self.mechanism = self.store.add_mechanism(
            self.process.id,
            "cognition",
            COGNITION_MECHANISM_KIND,
            version="1",
            config={
                "processor": COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
                "processor_schema": COGNITION_PROCESSOR_SCHEMA_VERSION,
                "result_schema": COGNITION_RESULT_SCHEMA_VERSION,
            },
        )
        self.run_id = "run-1"
        self.monotonic = _FakeMonotonicClock()
        self.wall = _FakeWallClock()

    def tearDown(self) -> None:
        self.store.close()

    def _expected_identity(self) -> ProcessorIdentity:
        return ProcessorIdentity(
            mechanism_id=self.mechanism.id,
            name=self.mechanism.name,
            version=self.mechanism.version,
            processor_kind=COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
            processor_schema=COGNITION_PROCESSOR_SCHEMA_VERSION,
            result_schema=COGNITION_RESULT_SCHEMA_VERSION,
            config_digest=sha256_digest(self.mechanism.config),
        )

    def _service(
        self,
        *,
        run_id: str | None = None,
        processor_factory=None,
        active_mechanism=None,
    ) -> CognitionService:
        mechanism = active_mechanism or self.mechanism
        return CognitionService(
            self.store,
            self.process.id,
            run_id or self.run_id,
            mechanism.id,
            monotonic_clock=self.monotonic,
            wall_clock=self.wall,
            processor_factory=processor_factory,
        )

    def _add_input(
        self,
        payload: dict,
        *,
        kind: str = "task",
        process_id: str | None = None,
    ):
        return self.store.add_input(
            process_id or self.process.id,
            kind,
            payload,
        )

    def _insert_stop_input(self, input_id: str, kind: str = "task") -> None:
        self.store._require_connection().execute(
            "INSERT INTO inputs (id, process_id, kind, payload_json, source_type, "
            "source_id, received_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                input_id,
                self.process.id,
                kind,
                '{"stop":true}',
                "test",
                input_id,
                "2026-12-23T00:00:00.000000+00:00",
            ),
        )

    def _complete_input(self, payload: dict | None = None):
        input_record = self._add_input(payload or {"text": "hello"})
        service = self._service()
        self.assertTrue(service.tick())
        events = self.store.list_events(self.process.id)
        observation = next(
            event
            for event in events
            if event.type == COGNITION_INPUT_OBSERVED_EVENT_TYPE
            and event.input_id == input_record.id
        )
        representation_event = next(
            event
            for event in events
            if event.type == COGNITION_REPRESENTATION_FORMED_EVENT_TYPE
            and event.input_id == input_record.id
        )
        memories = self.store.list_memories(self.process.id)
        memory = next(
            item
            for item in memories
            if item.source_event_id == representation_event.id
        )
        return input_record, service, observation, representation_event, memory

    def test_select_mechanism_and_build_processor(self) -> None:
        selected = select_cognition_mechanism(self.store, self.process.id)
        self.assertEqual(selected, self.mechanism)

        identity = self._expected_identity()
        processor = build_cognition_processor(self.mechanism, identity)
        self.assertIsInstance(processor, CognitionProcessor)
        self.assertEqual(processor.identity, identity)
        self.assertIsInstance(processor, LocalMinimalProcessor)

    def test_constructor_rejects_ambiguous_active_mechanisms(self) -> None:
        self.store.add_mechanism(
            self.process.id,
            "second-cognition",
            COGNITION_MECHANISM_KIND,
            config={
                "processor": COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
                "processor_schema": COGNITION_PROCESSOR_SCHEMA_VERSION,
                "result_schema": COGNITION_RESULT_SCHEMA_VERSION,
            },
        )
        self.assertIsNone(select_cognition_mechanism(self.store, self.process.id))
        with self.assertRaises(CognitionServiceError):
            self._service()

    def test_constructor_rejects_unsupported_mechanism_config(self) -> None:
        wrong_process = self.store.create_process("bad-config")
        self.store.set_process_lifecycle(wrong_process.id, "active")
        wrong_mechanism = self.store.add_mechanism(
            wrong_process.id,
            "bad-cognition",
            COGNITION_MECHANISM_KIND,
            config={
                "processor": COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
                "processor_schema": 1,
                "result_schema": 1,
                "unexpected": True,
            },
        )
        identity = ProcessorIdentity(
            mechanism_id=wrong_mechanism.id,
            name=wrong_mechanism.name,
            version=wrong_mechanism.version,
            processor_kind=COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
            processor_schema=COGNITION_PROCESSOR_SCHEMA_VERSION,
            result_schema=COGNITION_RESULT_SCHEMA_VERSION,
            config_digest=sha256_digest(wrong_mechanism.config),
        )
        with self.assertRaises(CognitionServiceError):
            build_cognition_processor(wrong_mechanism, identity)
        with self.assertRaises(CognitionServiceError):
            self._service(active_mechanism=wrong_mechanism)

    def test_service_identity_matches_selected_mechanism(self) -> None:
        service = self._service()
        identity = service.identity
        self.assertEqual(identity, self._expected_identity())
        self.assertEqual(identity.mechanism_id, self.mechanism.id)
        self.assertEqual(identity.name, self.mechanism.name)
        self.assertEqual(identity.version, self.mechanism.version)
        self.assertEqual(identity.processor_kind, COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL)
        self.assertEqual(identity.processor_schema, 1)
        self.assertEqual(identity.result_schema, 1)
        self.assertEqual(identity.config_digest, sha256_digest(self.mechanism.config))
        self.assertFalse(service.disabled)

    def test_processor_is_constructed_once_and_mechanism_change_disables(self) -> None:
        factory_calls: list[ProcessorIdentity] = []

        def factory(mechanism, identity):
            factory_calls.append(identity)
            return LocalMinimalProcessor(identity=identity)

        service = self._service(processor_factory=factory)
        input_record = self._add_input({"text": "hello"})
        self.store.add_mechanism(
            self.process.id,
            "second-cognition",
            COGNITION_MECHANISM_KIND,
            config={
                "processor": COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
                "processor_schema": COGNITION_PROCESSOR_SCHEMA_VERSION,
                "result_schema": COGNITION_RESULT_SCHEMA_VERSION,
            },
        )

        self.assertFalse(service.tick())
        self.assertTrue(service.disabled)
        self.assertIn("mechanism", service.disabled_reason)
        self.assertEqual(len(factory_calls), 1)
        self.assertEqual(service.input_attempts, {})
        self.assertEqual(self.store.list_events(self.process.id), [])
        self.assertIsNone(select_cognition_mechanism(self.store, self.process.id))
        self.assertEqual(self.store.get_input(input_record.id).id, input_record.id)

    def test_normal_tick_persists_observation_representation_and_memory(self) -> None:
        input_record = self._add_input(
            {
                "text": "hello",
                "count": 2,
                "items": [1, 2],
            }
        )
        service = self._service()
        self.assertTrue(service.tick())

        events = self.store.list_events(self.process.id)
        observation_events = [
            event
            for event in events
            if event.type == COGNITION_INPUT_OBSERVED_EVENT_TYPE
        ]
        representation_events = [
            event
            for event in events
            if event.type == COGNITION_REPRESENTATION_FORMED_EVENT_TYPE
        ]
        self.assertEqual(len(observation_events), 1)
        self.assertEqual(len(representation_events), 1)
        observation_event = observation_events[0]
        representation_event = representation_events[0]

        self.assertEqual(observation_event.source_type, "node_runtime")
        self.assertEqual(observation_event.source_id, self.run_id)
        self.assertEqual(observation_event.input_id, input_record.id)
        self.assertEqual(observation_event.mechanism_id, self.mechanism.id)
        self.assertIsNone(observation_event.caused_by_event_id)
        self.assertNotIn("run_id", observation_event.payload)
        self.assertEqual(observation_event.payload["observed_at"], "2026-12-23T02:00:00.000000+00:00")
        self.assertEqual(
            observation_event.payload["input_shape"],
            {"top_level_type": "object", "field_count": 3},
        )
        self.assertEqual(
            observation_event.payload["producer"],
            {
                "mechanism_id": self.mechanism.id,
                "mechanism_name": self.mechanism.name,
                "mechanism_version": self.mechanism.version,
                "runtime_instance_id": self.run_id,
            },
        )

        self.assertEqual(representation_event.source_type, "node_runtime")
        self.assertEqual(representation_event.source_id, self.run_id)
        self.assertEqual(representation_event.input_id, input_record.id)
        self.assertEqual(representation_event.mechanism_id, self.mechanism.id)
        self.assertEqual(representation_event.caused_by_event_id, observation_event.id)
        self.assertEqual(
            representation_event.payload["processor"],
            service.identity.to_dict(),
        )
        self.assertEqual(
            representation_event.payload["memory_kind"],
            COGNITION_REPRESENTATION_MEMORY_KIND,
        )
        self.assertNotIn("run_id", representation_event.payload)

        memories = self.store.list_memories(self.process.id)
        self.assertEqual(len(memories), 1)
        memory = memories[0]
        self.assertEqual(memory.kind, COGNITION_REPRESENTATION_MEMORY_KIND)
        self.assertEqual(memory.source_event_id, representation_event.id)
        self.assertEqual(memory.status, "active")
        self.assertEqual(
            memory.content,
            validate_representation(json.loads(memory.content)).to_json(),
        )
        self.assertEqual(
            representation_event.payload["result_digest"],
            "sha256:" + hashlib.sha256(memory.content.encode("utf-8")).hexdigest(),
        )
        representation = validate_representation(json.loads(memory.content))
        self.assertEqual(representation.input_id, input_record.id)
        self.assertEqual(representation.understanding["status"], UNDERSTANDING_STATUS_NOT_ATTEMPTED)
        self.assertEqual(representation.processor, service.identity)

        self.assertEqual(self.store.list_pending_cognition_inputs(self.process.id, self.run_id), [])
        self.assertFalse(service.tick())
        self.assertEqual(len(self.store.list_events(self.process.id)), 2)
        self.assertEqual(len(self.store.list_memories(self.process.id)), 1)

    def test_tick_processes_at_most_one_input(self) -> None:
        self._add_input({"index": 1})
        self._add_input({"index": 2})
        pending = self.store.list_pending_cognition_inputs(self.process.id, self.run_id)
        expected_ids = [item.id for item in pending]
        self.assertEqual(len(expected_ids), 2)
        service = self._service()

        self.assertTrue(service.tick())
        events = self.store.list_events(self.process.id)
        self.assertEqual(
            [event.input_id for event in events if event.type == COGNITION_INPUT_OBSERVED_EVENT_TYPE],
            [expected_ids[0]],
        )
        self.assertTrue(service.tick())
        events = self.store.list_events(self.process.id)
        self.assertEqual(
            [event.input_id for event in events if event.type == COGNITION_INPUT_OBSERVED_EVENT_TYPE],
            expected_ids,
        )
        self.assertFalse(service.tick())

    def test_input_filter_excludes_runtime_stop_other_process_and_observed(self) -> None:
        normal = self._add_input({"normal": True})
        self._add_input({"runtime": True}, kind="runtime.stop_request")
        stop_id = runtime_stop_request_input_id(self.run_id)
        self._insert_stop_input(stop_id, kind="task")
        other_process = self.store.create_process("other")
        self._add_input({"other": True}, process_id=other_process.id)
        observed = self._add_input({"observed": True})
        manual_event = self.store.append_event(
            self.process.id,
            COGNITION_INPUT_OBSERVED_EVENT_TYPE,
            {"observation": observed.id},
            input_id=observed.id,
        )
        service = self._service()
        self.assertTrue(service.tick())
        observed_ids = [
            event.input_id
            for event in self.store.list_events(self.process.id)
            if event.type == COGNITION_INPUT_OBSERVED_EVENT_TYPE
            and event.id != manual_event.id
        ]
        self.assertEqual(observed_ids, [normal.id])
        self.assertNotIn(stop_id, observed_ids)
        self.assertNotIn(observed.id, observed_ids)

    def test_tick_and_recover_exclude_historical_runtime_stop_prefix(self) -> None:
        normal = self._add_input({"text": "hello"})
        historical_stop = runtime_stop_request_input_id("historical-run")
        self._insert_stop_input(historical_stop, kind="task")
        self._insert_stop_input("runtime-stop:", kind="task")
        self._insert_stop_input(runtime_stop_request_input_id(self.run_id), kind="task")

        service = self._service()
        before = service.recover()
        self.assertEqual(before.unprocessed_input_ids, (normal.id,))
        self.assertEqual(before.results, ())

        self.assertTrue(service.tick())
        observed_ids = [
            event.input_id
            for event in self.store.list_events(self.process.id)
            if event.type == COGNITION_INPUT_OBSERVED_EVENT_TYPE
        ]
        self.assertEqual(observed_ids, [normal.id])

        after = service.recover()
        self.assertEqual(after.unprocessed_input_ids, ())
        self.assertEqual([result.input_id for result in after.results], [normal.id])

    def test_input_failure_retries_five_times_with_backoff_and_does_not_block_next(self) -> None:
        huge = self._add_input({"text": "x" * 70_000})
        service = self._service()
        now = 0.0

        self.assertFalse(service.tick())
        self.assertEqual(service.input_attempts[huge.id], 1)
        self.monotonic.advance(0.5)
        self.assertFalse(service.tick())
        self.assertEqual(service.input_attempts[huge.id], 1)

        for expected_attempt, delay in ((2, 1.0), (3, 2.0), (4, 4.0), (5, 8.0)):
            self.monotonic.advance(delay)
            self.assertFalse(service.tick())
            self.assertEqual(service.input_attempts[huge.id], expected_attempt)

        self.assertTrue(service.disabled is False)
        self.assertEqual(self.store.list_events(self.process.id), [])
        self.assertEqual(self.store.list_pending_cognition_inputs(self.process.id, self.run_id)[0].id, huge.id)

        valid = self._add_input({"text": "valid"})
        self.assertTrue(service.tick())
        observed_ids = [
            event.input_id
            for event in self.store.list_events(self.process.id)
            if event.type == COGNITION_INPUT_OBSERVED_EVENT_TYPE
        ]
        self.assertEqual(observed_ids, [valid.id])

    def test_tick_skips_representation_only_chain_and_processes_next(self) -> None:
        _, service, observation, representation_event, memory = self._complete_input(
            {"text": "complete"}
        )
        orphan = self._add_input({"text": "orphan"})
        self.store.append_event(
            self.process.id,
            COGNITION_REPRESENTATION_FORMED_EVENT_TYPE,
            dict(representation_event.payload),
            source_type="node_runtime",
            source_id=self.run_id,
            input_id=orphan.id,
            mechanism_id=self.mechanism.id,
            caused_by_event_id=None,
        )
        next_input = self._add_input({"text": "next"})

        self.assertTrue(service.tick())
        observed_ids = [
            event.input_id
            for event in self.store.list_events(self.process.id)
            if event.type == COGNITION_INPUT_OBSERVED_EVENT_TYPE
        ]
        self.assertIn(next_input.id, observed_ids)
        self.assertNotIn(orphan.id, observed_ids)
        self.assertEqual(service.input_attempts, {})

    def test_database_failure_retries_five_times_then_disables(self) -> None:
        input_record = self._add_input({"text": "hello"})
        service = self._service()
        with patch.object(
            self.store,
            "add_memory",
            side_effect=StorageError("simulated database failure"),
        ):
            self.assertFalse(service.tick())
            self.assertEqual(service.database_failure_count, 1)
            for expected in (2, 3, 4, 5):
                self.monotonic.advance((1, 2, 4, 8)[expected - 2])
                self.assertFalse(service.tick())
                self.assertEqual(service.database_failure_count, expected)
            self.assertTrue(service.disabled)
            self.assertIn("database", service.disabled_reason)
            self.assertEqual(self.store.list_events(self.process.id), [])
            self.assertEqual(self.store.list_memories(self.process.id), [])
            self.assertEqual(service.input_attempts, {})
        self.assertEqual(
            self.store.list_pending_cognition_inputs(self.process.id, self.run_id)[0].id,
            input_record.id,
        )

    def test_transaction_body_failure_rolls_back_entire_chain(self) -> None:
        self._add_input({"text": "hello"})
        service = self._service()
        original = self.store.add_memory

        def fail_after_insert(*args, **kwargs):
            original(*args, **kwargs)
            raise StorageError("late transaction failure")

        with patch.object(self.store, "add_memory", side_effect=fail_after_insert):
            self.assertFalse(service.tick())

        self.assertEqual(service.database_failure_count, 1)
        self.assertEqual(self.store.list_events(self.process.id), [])
        self.assertEqual(self.store.list_memories(self.process.id), [])
        self.assertEqual(service.input_attempts, {})
        self.assertFalse(service.disabled)

    def test_precommit_mechanism_change_disables_without_writes(self) -> None:
        input_record = self._add_input({"text": "hello"})

        def factory(mechanism, identity):
            return _MechanismMutatingProcessor(identity, self.store, self.process.id)

        service = self._service(processor_factory=factory)
        self.assertFalse(service.tick())
        self.assertTrue(service.disabled)
        self.assertIn("mechanism", service.disabled_reason)
        self.assertEqual(service.input_attempts, {})
        self.assertEqual(self.store.list_events(self.process.id), [])
        self.assertEqual(self.store.list_memories(self.process.id), [])
        self.assertEqual(
            self.store.list_pending_cognition_inputs(self.process.id, self.run_id)[0].id,
            input_record.id,
        )

    def test_precommit_input_change_counts_as_input_failure(self) -> None:
        input_record = self._add_input({"text": "hello"})

        def factory(mechanism, identity):
            return _InputMutatingProcessor(identity, self.store, input_record.id)

        service = self._service(processor_factory=factory)
        self.assertFalse(service.tick())
        self.assertFalse(service.disabled)
        self.assertEqual(service.input_attempts[input_record.id], 1)
        self.assertEqual(self.store.list_events(self.process.id), [])
        self.assertEqual(self.store.list_memories(self.process.id), [])

    def test_commit_failure_rolls_back_and_clears_transaction(self) -> None:
        input_record = self._add_input({"text": "hello"})
        service = self._service()
        original = self.store._connection
        proxy = _CommitFailingConnection(original)
        self.store._connection = proxy
        try:
            self.assertFalse(service.tick())
            self.assertFalse(proxy.in_transaction)
        finally:
            self.store._connection = original

        self.assertEqual(service.database_failure_count, 1)
        self.assertFalse(service.disabled)
        self.assertEqual(self.store.list_events(self.process.id), [])
        self.assertEqual(self.store.list_memories(self.process.id), [])
        self.assertEqual(
            self.store.list_pending_cognition_inputs(self.process.id, self.run_id)[0].id,
            input_record.id,
        )

    def test_rollback_failure_invalidates_storage_and_stops_cognition(self) -> None:
        self._add_input({"text": "first"})
        self._add_input({"text": "second"})
        processors: list[_RecordingProcessor] = []

        def factory(mechanism, identity):
            processor = _RecordingProcessor(identity)
            processors.append(processor)
            return processor

        service = self._service(processor_factory=factory)
        original = self.store._connection
        proxy = _CommitFailingConnection(original, fail_rollback=True)
        self.store._connection = proxy
        try:
            self.assertFalse(service.tick())
            self.assertTrue(service.disabled)
            self.assertIn("connection", service.disabled_reason)
            self.assertTrue(self.store.connection_invalid)
            self.assertEqual(service.database_failure_count, 0)
            self.assertEqual(len(processors), 1)
            self.assertEqual(processors[0].calls, 1)
            self.assertFalse(service.tick())
            self.assertEqual(processors[0].calls, 1)
            with self.assertRaises(StorageConnectionError):
                self.store.list_pending_cognition_inputs(self.process.id, self.run_id)
        finally:
            if not self.store.connection_invalid:
                self.store._connection = original

    def test_connection_invalidation_does_not_reset_database_failure_count(self) -> None:
        self._add_input({"text": "first"})
        self._add_input({"text": "second"})
        service = self._service()
        original = self.store._connection
        proxy = _CommitFailingConnection(original)
        self.store._connection = proxy
        try:
            self.assertFalse(service.tick())
            self.assertEqual(service.database_failure_count, 1)
            self.assertFalse(self.store.connection_invalid)
            self.monotonic.advance(1.0)
            proxy.fail_rollback = True
            self.assertFalse(service.tick())
            self.assertTrue(service.disabled)
            self.assertTrue(self.store.connection_invalid)
            self.assertEqual(service.database_failure_count, 1)
            self.assertFalse(service.tick())
            self.assertEqual(service.database_failure_count, 1)
        finally:
            if not self.store.connection_invalid:
                self.store._connection = original

    def test_commit_outcome_unknown_stops_without_reprocessing(self) -> None:
        input_record = self._add_input({"text": "ambiguous"})
        processors: list[_RecordingProcessor] = []

        def factory(mechanism, identity):
            processor = _RecordingProcessor(identity)
            processors.append(processor)
            return processor

        service = self._service(processor_factory=factory)
        original = self.store._connection
        proxy = _CommitFailingConnection(original, commit_then_raise=True)
        self.store._connection = proxy
        try:
            self.assertFalse(service.tick())
            self.assertTrue(service.disabled)
            self.assertIn("outcome", service.disabled_reason)
            self.assertFalse(self.store.connection_invalid)
            self.assertEqual(service.database_failure_count, 0)
            self.assertEqual(processors[0].calls, 1)
            events = self.store.list_events(self.process.id)
            self.assertEqual(len(events), 2)
            self.assertEqual(
                self.store.list_pending_cognition_inputs(self.process.id, self.run_id),
                [],
            )
            self.assertFalse(service.tick())
            self.assertEqual(processors[0].calls, 1)
            self.assertEqual(len(self.store.list_events(self.process.id)), 2)
            view = service.recover()
            self.assertEqual([result.input_id for result in view.results], [input_record.id])
            self.assertEqual(processors[0].calls, 1)
        finally:
            if not self.store.connection_invalid:
                self.store._connection = original

    def test_restart_clears_in_memory_database_failure_state(self) -> None:
        self._add_input({"text": "hello"})
        first_service = self._service()
        with patch.object(
            self.store,
            "add_memory",
            side_effect=StorageError("simulated database failure"),
        ):
            for index in range(5):
                if index:
                    self.monotonic.advance((1, 2, 4, 8)[index - 1])
                self.assertFalse(first_service.tick())
            self.assertTrue(first_service.disabled)

        restarted = self._service()
        self.assertFalse(restarted.disabled)
        self.assertTrue(restarted.tick())
        self.assertEqual(len(self.store.list_memories(self.process.id)), 1)

    def test_processor_implementation_exception_disables_without_input_failure(self) -> None:
        input_record = self._add_input({"text": "hello"})
        factory_calls: list[ProcessorIdentity] = []

        def factory(mechanism, identity):
            factory_calls.append(identity)
            return _RaisingProcessor(identity)

        service = self._service(processor_factory=factory)
        self.assertFalse(service.tick())
        self.assertTrue(service.disabled)
        self.assertIn("processor", service.disabled_reason)
        self.assertEqual(service.input_attempts, {})
        self.assertEqual(len(factory_calls), 1)
        self.assertEqual(self.store.list_events(self.process.id), [])
        self.assertEqual(self.store.list_memories(self.process.id), [])
        self.assertFalse(service.tick())
        self.assertEqual(len(factory_calls), 1)
        self.assertEqual(
            self.store.list_pending_cognition_inputs(self.process.id, self.run_id)[0].id,
            input_record.id,
        )

    def test_process_inactive_skips_without_disabling(self) -> None:
        self._add_input({"text": "hello"})
        service = self._service()
        self.store.set_process_lifecycle(self.process.id, "paused")

        self.assertFalse(service.tick())
        self.assertFalse(service.disabled)
        self.assertEqual(self.store.list_events(self.process.id), [])
        self.assertEqual(self.store.list_memories(self.process.id), [])

    def test_input_shape_and_binding_validation_is_enforced(self) -> None:
        input_record = self._add_input({"text": "hello"})
        service = self._service()
        content, snapshot, observation = service._build_input_objects(
            input_record,
            self.mechanism,
        )
        self.assertEqual(observation.input_id, input_record.id)
        self.assertEqual(snapshot.input_id, input_record.id)
        _validate_observation_and_content(observation, content)

        wrong_shape = replace(
            observation,
            input_shape={"top_level_type": "array", "field_count": 1},
        )
        with self.assertRaises(CognitionContractError):
            _validate_observation_and_content(wrong_shape, content)
        wrong_id = replace(observation, input_id="another-input")
        with self.assertRaises(CognitionContractError):
            _validate_observation_and_content(wrong_id, content)
        wrong_digest = replace(observation, input_digest="sha256:" + "0" * 64)
        with self.assertRaises(CognitionContractError):
            _validate_observation_and_content(wrong_digest, content)

    def test_clock_injection_uses_wall_clock_for_observed_at(self) -> None:
        input_record = self._add_input({"text": "hello"})
        service = self._service()
        self.assertTrue(service.tick())
        observation = next(
            event
            for event in self.store.list_events(self.process.id)
            if event.type == COGNITION_INPUT_OBSERVED_EVENT_TYPE
        )
        self.assertEqual(
            observation.payload["observed_at"],
            "2026-12-23T02:00:00.000000+00:00",
        )
        self.assertEqual(input_record.id, observation.input_id)

    def test_naive_wall_clock_is_rejected(self) -> None:
        with self.assertRaises(CognitionServiceError):
            CognitionService(
                self.store,
                self.process.id,
                self.run_id,
                self.mechanism.id,
                monotonic_clock=self.monotonic,
                wall_clock=lambda: datetime(2026, 12, 23, 2, 0),
            )

    def test_recover_complete_chain_is_read_only_and_does_not_call_processor(self) -> None:
        factory_calls: list[_RecordingProcessor] = []

        def factory(mechanism, identity):
            processor = _RecordingProcessor(identity)
            factory_calls.append(processor)
            return processor

        input_record = self._add_input({"text": "hello"})
        service = self._service(processor_factory=factory)
        self.assertTrue(service.tick())
        self.assertEqual(len(factory_calls), 1)
        self.assertEqual(factory_calls[0].calls, 1)
        before = self.store.table_counts()

        view = service.recover()

        self.assertEqual(before, self.store.table_counts())
        self.assertEqual(factory_calls[0].calls, 1)
        self.assertIsInstance(view, CognitionRecoveryView)
        self.assertEqual(len(view.results), 1)
        result = view.results[0]
        self.assertIsInstance(result, RecoveredCognitionResult)
        self.assertEqual(result.input_id, input_record.id)
        self.assertEqual(view.unprocessed_input_ids, ())
        self.assertEqual(view.chain_conflicts, ())
        self.assertIn(result.memory.id, [memory.id for memory in self.store.list_memories(self.process.id)])

    def test_recover_includes_historical_run_chain(self) -> None:
        input_record = self._add_input({"text": "history"})
        first = self._service()
        self.assertTrue(first.tick())

        second = self._service(run_id="run-2")
        view = second.recover()
        self.assertEqual([result.input_id for result in view.results], [input_record.id])
        self.assertEqual(view.unprocessed_input_ids, ())
        self.assertEqual(view.chain_conflicts, ())

    def test_recover_reports_unprocessed_and_representation_only_conflict(self) -> None:
        complete_input, service, observation, representation_event, memory = self._complete_input(
            {"text": "complete"}
        )
        orphan_input = self._add_input({"text": "orphan"})
        self.store.append_event(
            self.process.id,
            COGNITION_REPRESENTATION_FORMED_EVENT_TYPE,
            dict(representation_event.payload),
            source_type="node_runtime",
            source_id=self.run_id,
            input_id=orphan_input.id,
            mechanism_id=self.mechanism.id,
            caused_by_event_id=None,
        )
        pending_input = self._add_input({"text": "pending"})

        view = service.recover()

        self.assertEqual(view.unprocessed_input_ids, (pending_input.id,))
        self.assertIn(
            orphan_input.id,
            {conflict.input_id for conflict in view.chain_conflicts},
        )
        self.assertEqual(service.input_attempts, {})
        self.assertEqual(len(self.store.list_memories(self.process.id)), 1)

    def test_recover_detects_missing_duplicate_and_wrong_cause_chain(self) -> None:
        input_record, service, observation, representation_event, memory = self._complete_input(
            {"text": "chain"}
        )
        self.store._require_connection().execute(
            "UPDATE events SET caused_by_event_id = NULL WHERE id = ?",
            (representation_event.id,),
        )
        self.store._require_connection().execute(
            "DELETE FROM memories WHERE id = ?",
            (memory.id,),
        )
        self.store.add_memory(
            self.process.id,
            COGNITION_REPRESENTATION_MEMORY_KIND,
            memory.content,
            source_event_id=representation_event.id,
        )
        self.store.add_memory(
            self.process.id,
            COGNITION_REPRESENTATION_MEMORY_KIND,
            memory.content,
            source_event_id=representation_event.id,
        )

        view = service.recover()

        self.assertEqual(view.results, ())
        self.assertIn(
            input_record.id,
            {conflict.input_id for conflict in view.chain_conflicts},
        )
        self.assertTrue(
            any(
                "duplicate" in conflict.reason
                or "cause" in conflict.reason
                or "memory" in conflict.reason
                for conflict in view.chain_conflicts
            )
        )

    def test_recover_detects_wrong_event_cause(self) -> None:
        input_record, service, observation, representation_event, memory = self._complete_input(
            {"text": "wrong-cause"}
        )
        self.store._require_connection().execute(
            "UPDATE events SET caused_by_event_id = NULL WHERE id = ?",
            (representation_event.id,),
        )

        view = service.recover()

        self.assertEqual(view.results, ())
        self.assertIn(
            input_record.id,
            {conflict.input_id for conflict in view.chain_conflicts},
        )
        self.assertTrue(
            any("cause" in conflict.reason for conflict in view.chain_conflicts)
        )

    def test_recover_detects_missing_memory(self) -> None:
        input_record, service, observation, representation_event, memory = self._complete_input(
            {"text": "missing-memory"}
        )
        self.store._require_connection().execute(
            "DELETE FROM memories WHERE id = ?",
            (memory.id,),
        )

        view = service.recover()

        self.assertEqual(view.results, ())
        self.assertIn(
            input_record.id,
            {conflict.input_id for conflict in view.chain_conflicts},
        )
        self.assertTrue(
            any("memory" in conflict.reason for conflict in view.chain_conflicts)
        )

    def test_recover_detects_memory_content_digest_mismatch(self) -> None:
        input_record, service, observation, representation_event, memory = self._complete_input(
            {"text": "digest"}
        )
        self.store._require_connection().execute(
            "UPDATE memories SET content = ? WHERE id = ?",
            (memory.content + " ", memory.id),
        )

        view = service.recover()

        self.assertEqual(view.results, ())
        self.assertTrue(
            any(
                conflict.input_id == input_record.id and "digest" in conflict.reason
                for conflict in view.chain_conflicts
            )
        )

    def test_recover_detects_processor_identity_mismatch(self) -> None:
        input_record, service, observation, representation_event, memory = self._complete_input(
            {"text": "identity"}
        )
        payload = dict(representation_event.payload)
        processor = dict(payload["processor"])
        processor["name"] = "not-the-selected-processor"
        payload["processor"] = processor
        self.store._require_connection().execute(
            "UPDATE events SET payload_json = ? WHERE id = ?",
            (
                json.dumps(
                    payload,
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                ),
                representation_event.id,
            ),
        )

        view = service.recover()

        self.assertEqual(view.results, ())
        self.assertTrue(
            any(
                conflict.input_id == input_record.id
                and "processor" in conflict.reason
                for conflict in view.chain_conflicts
            )
        )

    def test_recover_reports_cross_process_memory_source(self) -> None:
        input_record, service, observation, representation_event, memory = self._complete_input(
            {"text": "cross-process"}
        )
        other = self.store.create_process("other-process")
        other_event = self.store.append_event(
            other.id,
            COGNITION_REPRESENTATION_FORMED_EVENT_TYPE,
            {"unrelated": True},
        )
        self.store.add_memory(
            self.process.id,
            COGNITION_REPRESENTATION_MEMORY_KIND,
            memory.content,
            source_event_id=other_event.id,
        )

        view = service.recover()

        self.assertEqual(len(view.results), 1)
        self.assertTrue(
            any(
                conflict.input_id is None
                and "source_event_id" in conflict.reason
                for conflict in view.chain_conflicts
            )
        )

    def test_recover_separates_memory_status_from_chain_integrity(self) -> None:
        input_record, service, observation, representation_event, memory = self._complete_input(
            {"text": "status"}
        )
        self.store.set_memory_status(memory.id, "superseded")

        view = service.recover()

        self.assertEqual(len(view.results), 1)
        self.assertEqual(view.results[0].memory.status, "superseded")
        self.assertIn(memory.id, view.memory_status_anomalies)
        self.assertEqual(view.chain_conflicts, ())
        self.assertEqual(view.unprocessed_input_ids, ())

    def test_recover_read_only_does_not_change_event_memory_or_input(self) -> None:
        self._complete_input({"text": "immutable"})
        service = self._service()
        before = self.store.table_counts()
        view = service.recover()
        after = self.store.table_counts()
        self.assertEqual(before, after)
        self.assertEqual(view.results[0].representation.input_id, self.store.list_inputs(self.process.id)[0].id)
        self.assertEqual(self.store.list_events(self.process.id)[0].type, COGNITION_INPUT_OBSERVED_EVENT_TYPE)


if __name__ == "__main__":
    unittest.main()
