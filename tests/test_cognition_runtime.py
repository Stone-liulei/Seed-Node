"""Task B tests for the recover-gated cognition runtime adapter.

These tests use temporary databases and Real Service/Store instances without
starting Node Runtime.  Worker tests use the private Task A protocol directly.
"""

from __future__ import annotations

import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from seednode.cognition import (
    COGNITION_MECHANISM_KIND,
    COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
    COGNITION_PROCESSOR_SCHEMA_VERSION,
    COGNITION_REPRESENTATION_FORMED_EVENT_TYPE,
    COGNITION_RESULT_SCHEMA_VERSION,
)
from seednode.cognition_runtime import CognitionRuntime
from seednode.cognition_service import (
    CognitionChainConflict,
    CognitionRecoveryView,
    CognitionService,
    CognitionServiceError,
)
from seednode.node_runtime import (
    _PHASE_RUNNING,
    _PHASE_STARTING,
    _CognitionWorker,
)
from seednode.storage import SQLiteStore, StorageError


class _RecoverFailure(RuntimeError):
    pass


class _CloseFailure(RuntimeError):
    pass


class _BlockingRuntime:
    def __init__(self) -> None:
        self.initialize_entered = threading.Event()
        self.initialize_release = threading.Event()
        self.tick_calls = 0

    def initialize(self) -> None:
        self.initialize_entered.set()
        self.initialize_release.wait()

    def tick_once(self) -> bool:
        self.tick_calls += 1
        return False

    def close(self) -> None:
        pass


def _blocking_service_class():
    class BlockingService:
        entered = threading.Event()
        release = threading.Event()
        tick_calls = 0

        def __init__(self, *args, **kwargs) -> None:
            pass

        def recover(self) -> CognitionRecoveryView:
            type(self).entered.set()
            type(self).release.wait(2.0)
            return CognitionRecoveryView((), (), (), ())

        def tick(self) -> bool:
            type(self).tick_calls += 1
            return False

    return BlockingService


def _static_service_class(view: CognitionRecoveryView):
    class StaticService:
        def __init__(self, *args, **kwargs) -> None:
            pass

        def recover(self) -> CognitionRecoveryView:
            return view

        def tick(self) -> bool:
            return False

    return StaticService


def _failing_service_class(error: BaseException):
    class FailingService:
        def __init__(self, *args, **kwargs) -> None:
            pass

        def recover(self) -> CognitionRecoveryView:
            raise error

        def tick(self) -> bool:
            return False

    return FailingService


class CognitionRuntimeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.database = Path(self.tempdir.name) / "seednode.db"
        self.store = SQLiteStore(self.database).initialize()
        self.process = self.store.create_process("cognition-runtime")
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
        self._setup_store_closed = False

    def tearDown(self) -> None:
        if not self._setup_store_closed:
            self.store.close()
            self._setup_store_closed = True

    def _close_setup_store(self) -> None:
        if not self._setup_store_closed:
            self.store.close()
            self._setup_store_closed = True

    def _runtime(self, database: str | Path | None = None) -> CognitionRuntime:
        runtime = CognitionRuntime(
            self.database if database is None else database,
            self.process.id,
            self.run_id,
        )
        self.addCleanup(self._cleanup_runtime, runtime)
        return runtime

    def _cleanup_runtime(self, runtime: CognitionRuntime) -> None:
        if (
            runtime.store_opened
            and not runtime.store_closed
            and runtime._store_thread == threading.get_ident()
        ):
            try:
                runtime.close()
            except BaseException:
                pass

    def _complete_chain(self):
        self.store.add_input(self.process.id, "task", {"text": "hello"})
        service = CognitionService(
            self.store,
            self.process.id,
            "seed-run",
            self.mechanism.id,
        )
        self.assertTrue(service.tick())
        events = self.store.list_events(self.process.id)
        representation = next(
            event
            for event in events
            if event.type == COGNITION_REPRESENTATION_FORMED_EVENT_TYPE
        )
        return representation

    def test_initialize_with_no_conflicts_succeeds(self) -> None:
        self._close_setup_store()
        runtime = self._runtime()

        runtime.initialize()

        self.assertTrue(runtime.initialized)
        self.assertTrue(runtime.store_opened)
        self.assertFalse(runtime.store_closed)
        self.assertIsNotNone(runtime.store)
        self.assertIsNotNone(runtime.service)
        self.assertIsInstance(runtime.recovery_view, CognitionRecoveryView)
        self.assertEqual(runtime.recovery_view.results, ())
        self.assertEqual(runtime.recovery_view.unprocessed_input_ids, ())
        self.assertEqual(runtime.chain_conflicts, ())
        self.assertEqual(runtime.memory_status_anomalies, ())
        self.assertIsNone(runtime.cleanup_error)

    def test_any_chain_conflict_blocks_initialization(self) -> None:
        conflict = CognitionChainConflict(None, "global conflict for Task B")
        view = CognitionRecoveryView((), (), (conflict,), ())
        static_service = _static_service_class(view)
        self._close_setup_store()
        runtime = self._runtime()

        with patch(
            "seednode.cognition_runtime.CognitionService",
            static_service,
        ):
            with self.assertRaises(RuntimeError) as context:
                runtime.initialize()

        self.assertIn("blocking chain conflicts", str(context.exception))
        self.assertFalse(runtime.initialized)
        self.assertTrue(runtime.store_opened)
        self.assertTrue(runtime.store_closed)
        self.assertIs(runtime.recovery_view, view)
        self.assertEqual(runtime.chain_conflicts, (conflict,))
        self.assertIsNone(runtime.cleanup_error)

    def test_representation_only_conflict_blocks_initialization(self) -> None:
        representation_event = self._complete_chain()
        orphan_input = self.store.add_input(self.process.id, "task", {"text": "orphan"})
        self.store.append_event(
            self.process.id,
            COGNITION_REPRESENTATION_FORMED_EVENT_TYPE,
            dict(representation_event.payload),
            source_type=representation_event.source_type,
            source_id=representation_event.source_id,
            input_id=orphan_input.id,
            mechanism_id=self.mechanism.id,
            caused_by_event_id=None,
        )
        self._close_setup_store()
        runtime = self._runtime()

        with self.assertRaises(RuntimeError) as context:
            runtime.initialize()

        self.assertIn("blocking chain conflicts", str(context.exception))
        self.assertFalse(runtime.initialized)
        self.assertTrue(runtime.store_closed)
        self.assertEqual(
            {conflict.input_id for conflict in runtime.chain_conflicts},
            {orphan_input.id},
        )
        self.assertTrue(
            any(
                "representation" in conflict.reason
                for conflict in runtime.chain_conflicts
            )
        )

    def test_memory_status_anomalies_are_preserved_without_repair(self) -> None:
        self._complete_chain()
        memory = self.store.list_memories(self.process.id)[0]
        self.store.set_memory_status(memory.id, "superseded")
        self._close_setup_store()
        runtime = self._runtime()

        runtime.initialize()

        self.assertTrue(runtime.initialized)
        self.assertEqual(runtime.chain_conflicts, ())
        self.assertEqual(runtime.memory_status_anomalies, (memory.id,))
        self.assertEqual(runtime.recovery_view.results[0].memory.id, memory.id)
        self.assertEqual(
            runtime.store.list_memories(self.process.id)[0].status,
            "superseded",
        )

    def test_recover_exception_closes_store(self) -> None:
        primary = _RecoverFailure("recover failed")
        failing_service = _failing_service_class(primary)
        self._close_setup_store()
        runtime = self._runtime()

        with patch(
            "seednode.cognition_runtime.CognitionService",
            failing_service,
        ):
            with self.assertRaises(_RecoverFailure) as context:
                runtime.initialize()

        self.assertIs(context.exception, primary)
        self.assertFalse(runtime.initialized)
        self.assertTrue(runtime.store_opened)
        self.assertTrue(runtime.store_closed)
        self.assertIsNone(runtime.cleanup_error)

    def test_recover_base_exception_closes_store(self) -> None:
        primary = SystemExit("recover interrupted")
        failing_service = _failing_service_class(primary)
        self._close_setup_store()
        runtime = self._runtime()

        with patch(
            "seednode.cognition_runtime.CognitionService",
            failing_service,
        ):
            with self.assertRaises(SystemExit) as context:
                runtime.initialize()

        self.assertIs(context.exception, primary)
        self.assertFalse(runtime.initialized)
        self.assertTrue(runtime.store_opened)
        self.assertTrue(runtime.store_closed)
        self.assertIsNone(runtime.cleanup_error)

    def test_missing_mechanism_fails(self) -> None:
        self.store._require_connection().execute(
            "DELETE FROM mechanisms WHERE process_id = ?",
            (self.process.id,),
        )
        self._close_setup_store()
        runtime = self._runtime()

        with self.assertRaises(RuntimeError) as context:
            runtime.initialize()

        self.assertIn("no unique active cognition mechanism", str(context.exception))
        self.assertIsNone(runtime.service)
        self.assertFalse(runtime.initialized)
        self.assertTrue(runtime.store_closed)

    def test_non_unique_mechanism_fails(self) -> None:
        self.store.add_mechanism(
            self.process.id,
            "cognition-2",
            COGNITION_MECHANISM_KIND,
            version="1",
            config={
                "processor": COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
                "processor_schema": COGNITION_PROCESSOR_SCHEMA_VERSION,
                "result_schema": COGNITION_RESULT_SCHEMA_VERSION,
            },
        )
        self._close_setup_store()
        runtime = self._runtime()

        with self.assertRaises(RuntimeError) as context:
            runtime.initialize()

        self.assertIn("no unique active cognition mechanism", str(context.exception))
        self.assertIsNone(runtime.service)
        self.assertFalse(runtime.initialized)
        self.assertTrue(runtime.store_closed)

    def test_service_construction_failure_closes_store(self) -> None:
        self.store._require_connection().execute(
            "DELETE FROM mechanisms WHERE process_id = ?",
            (self.process.id,),
        )
        self.store.add_mechanism(
            self.process.id,
            "invalid-cognition",
            COGNITION_MECHANISM_KIND,
            version="1",
            config={},
        )
        self._close_setup_store()
        runtime = self._runtime()

        with self.assertRaises(CognitionServiceError):
            runtime.initialize()

        self.assertIsNone(runtime.service)
        self.assertFalse(runtime.initialized)
        self.assertTrue(runtime.store_opened)
        self.assertTrue(runtime.store_closed)
        self.assertIsNone(runtime.cleanup_error)

    def test_store_open_failure_does_not_claim_closed(self) -> None:
        self._close_setup_store()
        missing = self.database.with_name("missing.db")
        runtime = self._runtime(missing)

        with self.assertRaises(StorageError):
            runtime.initialize()

        self.assertFalse(runtime.initialized)
        self.assertFalse(runtime.store_opened)
        self.assertFalse(runtime.store_closed)
        self.assertIsNone(runtime.cleanup_error)
        runtime.close()
        self.assertFalse(runtime.store_closed)

    def test_store_close_failure_preserves_primary_exception(self) -> None:
        primary = _RecoverFailure("primary initialization failure")
        cleanup = _CloseFailure("store cleanup failure")
        failing_service = _failing_service_class(primary)
        self._close_setup_store()
        runtime = self._runtime()

        with patch.object(SQLiteStore, "close", side_effect=cleanup):
            with patch(
                "seednode.cognition_runtime.CognitionService",
                failing_service,
            ):
                with self.assertRaises(_RecoverFailure) as context:
                    runtime.initialize()

        self.assertIs(context.exception, primary)
        self.assertIs(runtime.cleanup_error, cleanup)
        self.assertFalse(runtime.initialized)
        self.assertTrue(runtime.store_opened)
        self.assertFalse(runtime.store_closed)
        self.assertIn(
            "close also failed",
            " ".join(getattr(primary, "__notes__", ())),
        )
        runtime.close()
        self.assertTrue(runtime.store_closed)

    def test_successful_initialize_keeps_store_open_for_tick(self) -> None:
        self._close_setup_store()
        runtime = self._runtime()

        runtime.initialize()

        self.assertTrue(runtime.store_opened)
        self.assertFalse(runtime.store_closed)
        self.assertFalse(runtime.tick_once())
        self.assertFalse(runtime.store_closed)

    def test_tick_once_uses_service_created_during_initialize(self) -> None:
        self._close_setup_store()
        runtime = self._runtime()
        runtime.initialize()
        service = runtime.service

        with patch.object(service, "tick", return_value=True) as tick:
            self.assertTrue(runtime.tick_once())

        self.assertIs(runtime.service, service)
        tick.assert_called_once_with()

    def test_tick_before_initialize_fails(self) -> None:
        runtime = self._runtime()

        with self.assertRaises(RuntimeError):
            runtime.tick_once()

    def test_tick_after_initialization_failure_fails(self) -> None:
        self.store._require_connection().execute(
            "DELETE FROM mechanisms WHERE process_id = ?",
            (self.process.id,),
        )
        self._close_setup_store()
        runtime = self._runtime()

        with self.assertRaises(RuntimeError):
            runtime.initialize()

        with self.assertRaises(RuntimeError):
            runtime.tick_once()

        self.assertFalse(runtime.initialized)
        self.assertTrue(runtime.store_closed)

    def test_worker_does_not_issue_permit_while_initialize_blocks(self) -> None:
        blocking_service = _blocking_service_class()
        self._close_setup_store()
        runtime = self._runtime()
        worker_holder: list[_CognitionWorker] = []
        initialized = threading.Event()

        def after_initialize_success() -> None:
            runtime.close()
            worker_holder[0].request_stop()
            initialized.set()

        with patch(
            "seednode.cognition_runtime.CognitionService",
            blocking_service,
        ):
            worker = _CognitionWorker(
                runtime,
                _test_after_initialize_success=after_initialize_success,
            )
            worker_holder.append(worker)

            def cleanup() -> None:
                blocking_service.release.set()
                worker.request_stop()
                worker.join(2.0)

            self.addCleanup(cleanup)
            worker.start()
            self.assertTrue(blocking_service.entered.wait(2.0))

            snapshot = worker.snapshot()
            self.assertEqual(snapshot.phase, _PHASE_STARTING)
            self.assertFalse(worker.try_issue_tick())

            blocking_service.release.set()
            self.assertTrue(initialized.wait(2.0))
            self.assertTrue(worker.join(2.0))

        self.assertTrue(runtime.store_closed)
        self.assertEqual(blocking_service.tick_calls, 0)

    def test_stop_during_initialize_does_not_enter_running(self) -> None:
        runtime = _BlockingRuntime()
        worker = _CognitionWorker(runtime)

        def cleanup() -> None:
            runtime.initialize_release.set()
            worker.request_stop()
            worker.join(2.0)

        self.addCleanup(cleanup)
        worker.start()
        self.assertTrue(runtime.initialize_entered.wait(2.0))

        worker.request_stop()
        runtime.initialize_release.set()
        self.assertTrue(worker.join(2.0))

        snapshot = worker.snapshot()
        self.assertNotEqual(snapshot.phase, _PHASE_RUNNING)
        self.assertFalse(snapshot.permit_pending)
        self.assertEqual(runtime.tick_calls, 0)

    def test_close_closes_store(self) -> None:
        self._close_setup_store()
        runtime = self._runtime()
        runtime.initialize()

        runtime.close()

        self.assertTrue(runtime.store_opened)
        self.assertTrue(runtime.store_closed)

    def test_close_failure_is_not_reported_as_closed(self) -> None:
        cleanup = _CloseFailure("close failed")
        self._close_setup_store()
        runtime = self._runtime()
        runtime.initialize()

        with patch.object(SQLiteStore, "close", side_effect=cleanup):
            with self.assertRaises(_CloseFailure) as context:
                runtime.close()

        self.assertIs(context.exception, cleanup)
        self.assertTrue(runtime.store_opened)
        self.assertFalse(runtime.store_closed)
        self.assertIs(runtime.cleanup_error, cleanup)
        runtime.close()
        self.assertTrue(runtime.store_closed)

    def test_close_is_idempotent(self) -> None:
        self._close_setup_store()
        runtime = self._runtime()
        runtime.initialize()

        runtime.close()
        runtime.close()

        self.assertTrue(runtime.store_closed)

    def test_store_is_opened_and_closed_in_worker_thread(self) -> None:
        self._close_setup_store()
        runtime = self._runtime()
        worker_holder: list[_CognitionWorker] = []
        store_ready = threading.Event()
        allow_close = threading.Event()
        closed = threading.Event()
        worker_thread_ids: list[int] = []

        def after_initialize_success() -> None:
            worker_thread_ids.append(threading.get_ident())
            store_ready.set()
            allow_close.wait(2.0)
            runtime.close()
            worker_holder[0].request_stop()
            closed.set()

        worker = _CognitionWorker(
            runtime,
            _test_after_initialize_success=after_initialize_success,
        )
        worker_holder.append(worker)

        def cleanup() -> None:
            allow_close.set()
            worker.request_stop()
            worker.join(2.0)

        self.addCleanup(cleanup)
        worker.start()
        self.assertTrue(store_ready.wait(2.0))
        self.assertTrue(runtime.store_opened)
        self.assertFalse(runtime.store_closed)
        self.assertEqual(runtime._store_thread, worker_thread_ids[0])

        with self.assertRaises(RuntimeError):
            runtime.close()

        allow_close.set()
        self.assertTrue(closed.wait(2.0))
        self.assertTrue(worker.join(2.0))
        self.assertTrue(runtime.store_closed)


if __name__ == "__main__":
    unittest.main()
