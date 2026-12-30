"""Task A tests for the private cognition worker protocol.

These tests do not construct CognitionService, open SQLiteStore, start the Node
Runtime, or touch the real database.  Fake threads exercise deterministic
failure paths; real non-daemon threads exercise the threading protocol.
"""

from __future__ import annotations

import threading
import unittest

from seednode.node_runtime import (
    _CONSTRUCTION_ATTEMPTING,
    _CONSTRUCTION_COMPLETE,
    _CONSTRUCTION_FAILED,
    _CONSTRUCTION_NOT_STARTED,
    _CognitionWorker,
    _EXIT_NO_THREAD,
    _EXIT_THREAD_EXITED,
    _GATE_ABANDONED,
    _GATE_OPEN,
    _GATE_WAITING,
    _PHASE_FAILED,
    _PHASE_RUNNING,
    _PHASE_STARTING,
    _PHASE_STOPPED,
    _PHASE_STOPPING,
    _START_ATTEMPTING,
    _START_CONFIRMED,
    _START_NOT_ATTEMPTED,
    _START_UNCERTAIN,
)


class _ControlledRuntime:
    def __init__(
        self,
        *,
        initialize_error=None,
        tick_error=None,
        close_error=None,
    ) -> None:
        self.initialize_calls = 0
        self.tick_calls = 0
        self.close_calls = 0
        self.initialize_entered = threading.Event()
        self.initialize_release = threading.Event()
        self.initialize_release.set()
        self.tick_entered = threading.Event()
        self.tick_release = threading.Event()
        self.tick_release.set()
        self.close_entered = threading.Event()
        self.close_release = threading.Event()
        self.close_release.set()
        self.close_thread_ids: list[int] = []
        self.initialize_error = initialize_error
        self.tick_error = tick_error
        self.close_error = close_error

    def initialize(self) -> None:
        self.initialize_calls += 1
        self.initialize_entered.set()
        self.initialize_release.wait()
        if self.initialize_error is not None:
            raise self.initialize_error

    def tick_once(self) -> bool:
        self.tick_calls += 1
        self.tick_entered.set()
        self.tick_release.wait()
        if self.tick_error is not None:
            raise self.tick_error
        return True

    def close(self) -> None:
        self.close_calls += 1
        self.close_thread_ids.append(threading.get_ident())
        self.close_entered.set()
        self.close_release.wait()
        if self.close_error is not None:
            raise self.close_error


class _FakeThread:
    def __init__(self, *, daemon: bool = False, ident: int | None = None) -> None:
        self.daemon = daemon
        self.ident = ident
        self.alive = False
        self.start_calls = 0
        self.join_calls = 0
        self.is_alive_calls = 0
        self.start_error: BaseException | None = None
        self.join_error: BaseException | None = None
        self.is_alive_error: BaseException | None = None

    def start(self) -> None:
        self.start_calls += 1
        if self.start_error is not None:
            raise self.start_error
        self.ident = 1
        self.alive = True

    def join(self, timeout: float | None = None) -> None:
        self.join_calls += 1
        if self.join_error is not None:
            raise self.join_error
        self.alive = False

    def is_alive(self) -> bool:
        self.is_alive_calls += 1
        if self.is_alive_error is not None:
            raise self.is_alive_error
        return self.alive


class _CapturingThread(threading.Thread):
    def __init__(self, target, captured: list[BaseException]) -> None:
        super().__init__(target=None, daemon=False)
        self._worker_target = target
        self._captured = captured

    def run(self) -> None:
        try:
            self._worker_target()
        except BaseException as exc:
            self._captured.append(exc)


class CognitionWorkerTests(unittest.TestCase):
    def _add_cleanup(
        self,
        worker: _CognitionWorker,
        *events: threading.Event,
    ) -> None:
        def cleanup() -> None:
            for event in events:
                event.set()
            worker.request_stop()
            worker.join(2.0)

        self.addCleanup(cleanup)

    def _start_thread(self, worker: _CognitionWorker) -> threading.Thread:
        thread = threading.Thread(target=worker.start, daemon=True)
        thread.start()
        return thread

    def test_factory_exception_is_fail_closed(self) -> None:
        runtime = _ControlledRuntime()
        calls: list[object] = []

        def factory(target) -> _FakeThread:
            calls.append(target)
            raise RuntimeError("factory failed")

        worker = _CognitionWorker(runtime, thread_factory=factory)
        worker.start()

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_FAILED)
        self.assertEqual(snapshot.construction_state, _CONSTRUCTION_FAILED)
        self.assertEqual(snapshot.start_result, _START_NOT_ATTEMPTED)
        self.assertEqual(snapshot.gate_state, _GATE_ABANDONED)
        self.assertEqual(snapshot.gate_abandon_reason, "startup_failure")
        self.assertTrue(snapshot.factory_attempted)
        self.assertFalse(snapshot.handle_installed)
        self.assertFalse(snapshot.start_call_invoked)
        self.assertFalse(snapshot.resource_safe)
        self.assertIsNone(snapshot.exit_evidence)
        self.assertIn("RuntimeError", snapshot.primary_error or "")
        self.assertEqual(len(calls), 1)
        self.assertFalse(worker.join(0.1))

        with self.assertRaises(RuntimeError):
            worker.start()
        self.assertEqual(len(calls), 1)

    def test_factory_base_exception_preserves_not_attempted(self) -> None:
        runtime = _ControlledRuntime()

        def factory(target) -> _FakeThread:
            raise SystemExit("factory interrupted")

        worker = _CognitionWorker(runtime, thread_factory=factory)
        with self.assertRaises(SystemExit):
            worker.start()

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_FAILED)
        self.assertEqual(snapshot.construction_state, _CONSTRUCTION_FAILED)
        self.assertEqual(snapshot.start_result, _START_NOT_ATTEMPTED)
        self.assertEqual(snapshot.gate_state, _GATE_ABANDONED)
        self.assertTrue(snapshot.factory_attempted)
        self.assertFalse(snapshot.handle_installed)
        self.assertFalse(snapshot.start_call_invoked)
        self.assertFalse(snapshot.resource_safe)
        self.assertIsNone(snapshot.exit_evidence)
        self.assertIn("SystemExit", snapshot.primary_error or "")

    def test_construction_attempting_visible_before_factory_returns(self) -> None:
        runtime = _ControlledRuntime()
        fake = _FakeThread()
        entered = threading.Event()
        release = threading.Event()

        def factory(target) -> _FakeThread:
            entered.set()
            release.wait()
            return fake

        worker = _CognitionWorker(runtime, thread_factory=factory)
        self._add_cleanup(worker, release)
        starter = self._start_thread(worker)
        self.assertTrue(entered.wait(2.0))

        snapshot = worker.snapshot()
        self.assertEqual(
            snapshot.construction_state,
            _CONSTRUCTION_ATTEMPTING,
        )
        self.assertEqual(snapshot.start_result, _START_NOT_ATTEMPTED)
        self.assertEqual(snapshot.gate_state, _GATE_WAITING)
        self.assertFalse(snapshot.handle_installed)
        self.assertFalse(snapshot.start_call_invoked)
        self.assertFalse(snapshot.resource_safe)
        self.assertIsNone(snapshot.exit_evidence)

        release.set()
        starter.join(2.0)
        self.assertFalse(starter.is_alive())
        self.assertTrue(worker.join(0.1))

    def test_factory_success_sets_construction_complete_before_handle(self) -> None:
        runtime = _ControlledRuntime()
        fake = _FakeThread()
        entered = threading.Event()
        release = threading.Event()
        worker = _CognitionWorker(
            runtime,
            thread_factory=lambda target: fake,
            _test_after_factory=lambda: (
                entered.set(),
                release.wait(),
            ),
        )
        self._add_cleanup(worker, release)
        starter = self._start_thread(worker)
        self.assertTrue(entered.wait(2.0))

        snapshot = worker.snapshot()
        self.assertEqual(
            snapshot.construction_state,
            _CONSTRUCTION_COMPLETE,
        )
        self.assertEqual(snapshot.start_result, _START_NOT_ATTEMPTED)
        self.assertFalse(snapshot.handle_installed)
        self.assertFalse(snapshot.start_call_invoked)

        release.set()
        starter.join(2.0)
        self.assertFalse(starter.is_alive())
        self.assertTrue(worker.join(0.1))

    def test_handle_installed_before_start_remains_not_attempted(self) -> None:
        runtime = _ControlledRuntime()
        fake = _FakeThread()
        entered = threading.Event()
        release = threading.Event()
        worker = _CognitionWorker(
            runtime,
            thread_factory=lambda target: fake,
            _test_after_handle_install=lambda: (
                entered.set(),
                release.wait(),
            ),
        )
        self._add_cleanup(worker, release)
        starter = self._start_thread(worker)
        self.assertTrue(entered.wait(2.0))

        snapshot = worker.snapshot()
        self.assertEqual(
            snapshot.construction_state,
            _CONSTRUCTION_COMPLETE,
        )
        self.assertEqual(snapshot.start_result, _START_NOT_ATTEMPTED)
        self.assertTrue(snapshot.handle_installed)
        self.assertFalse(snapshot.start_call_invoked)
        self.assertFalse(worker.is_alive())
        self.assertFalse(worker.join(0.1))
        self.assertFalse(worker.snapshot().resource_safe)
        self.assertIsNone(worker.snapshot().exit_evidence)

        release.set()
        starter.join(2.0)
        self.assertFalse(starter.is_alive())
        self.assertTrue(worker.join(0.1))

    def test_handle_install_failure_does_not_start_thread(self) -> None:
        cases = (
            _FakeThread(daemon=True),
            _FakeThread(ident=1),
        )
        for fake in cases:
            with self.subTest(daemon=fake.daemon, ident=fake.ident):
                runtime = _ControlledRuntime()
                worker = _CognitionWorker(
                    runtime,
                    thread_factory=lambda target, fake=fake: fake,
                )
                worker.start()

                snapshot = worker.snapshot()
                self.assertEqual(snapshot.phase, _PHASE_FAILED)
                self.assertEqual(
                    snapshot.construction_state,
                    _CONSTRUCTION_COMPLETE,
                )
                self.assertEqual(snapshot.start_result, _START_NOT_ATTEMPTED)
                self.assertEqual(snapshot.gate_state, _GATE_ABANDONED)
                self.assertFalse(snapshot.handle_installed)
                self.assertFalse(snapshot.start_call_invoked)
                self.assertEqual(fake.start_calls, 0)
                self.assertFalse(snapshot.resource_safe)
                self.assertIsNone(snapshot.exit_evidence)

    def test_start_returns_normally_and_runs_non_daemon_worker(self) -> None:
        runtime = _ControlledRuntime()
        ready = threading.Event()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            _test_after_initialize_success=ready.set,
        )
        self._add_cleanup(worker)

        worker.start()
        self.assertTrue(ready.wait(2.0))
        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_RUNNING)
        self.assertEqual(
            snapshot.construction_state,
            _CONSTRUCTION_COMPLETE,
        )
        self.assertEqual(snapshot.start_result, _START_CONFIRMED)
        self.assertEqual(snapshot.gate_state, _GATE_OPEN)
        self.assertTrue(snapshot.handle_installed)
        self.assertTrue(snapshot.start_call_invoked)
        self.assertTrue(snapshot.initialize_admitted)
        self.assertTrue(snapshot.initialize_succeeded)
        self.assertEqual(runtime.initialize_calls, 1)
        thread = worker._thread
        self.assertIsNotNone(thread)
        self.assertFalse(thread.daemon)
        self.assertTrue(worker.is_alive())

        worker.request_stop()
        self.assertEqual(worker.snapshot().phase, _PHASE_STOPPING)
        self.assertEqual(worker.snapshot().gate_state, _GATE_OPEN)
        self.assertTrue(worker.join(2.0))
        self.assertFalse(worker.is_alive())
        final = worker.snapshot()
        self.assertEqual(final.phase, _PHASE_STOPPED)
        self.assertEqual(final.exit_evidence, _EXIT_THREAD_EXITED)
        self.assertTrue(final.thread_exit_confirmed)
        self.assertTrue(final.resource_safe)
        self.assertTrue(final.worker_exit_reported)

    def test_start_exception_is_uncertain_and_not_retried(self) -> None:
        fake = _FakeThread()
        fake.start_error = RuntimeError("start failed")
        runtime = _ControlledRuntime()
        calls: list[object] = []

        def factory(target) -> _FakeThread:
            calls.append(target)
            return fake

        worker = _CognitionWorker(runtime, thread_factory=factory)
        worker.start()

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_FAILED)
        self.assertEqual(
            snapshot.construction_state,
            _CONSTRUCTION_COMPLETE,
        )
        self.assertEqual(snapshot.start_result, _START_UNCERTAIN)
        self.assertEqual(snapshot.gate_state, _GATE_ABANDONED)
        self.assertTrue(snapshot.handle_installed)
        self.assertTrue(snapshot.start_call_invoked)
        self.assertFalse(snapshot.resource_safe)
        self.assertIsNone(snapshot.exit_evidence)
        self.assertEqual(fake.start_calls, 1)
        self.assertEqual(len(calls), 1)

        with self.assertRaises(RuntimeError):
            worker.start()
        self.assertEqual(fake.start_calls, 1)
        self.assertEqual(len(calls), 1)

    def test_start_base_exception_is_reraised_and_not_retried(self) -> None:
        fake = _FakeThread()
        fake.start_error = SystemExit("interrupted start")
        runtime = _ControlledRuntime()
        calls: list[object] = []

        def factory(target) -> _FakeThread:
            calls.append(target)
            return fake

        worker = _CognitionWorker(runtime, thread_factory=factory)
        with self.assertRaises(SystemExit):
            worker.start()

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_FAILED)
        self.assertEqual(
            snapshot.construction_state,
            _CONSTRUCTION_COMPLETE,
        )
        self.assertEqual(snapshot.start_result, _START_UNCERTAIN)
        self.assertEqual(snapshot.gate_state, _GATE_ABANDONED)
        self.assertTrue(snapshot.handle_installed)
        self.assertTrue(snapshot.start_call_invoked)
        self.assertFalse(snapshot.resource_safe)
        self.assertIsNone(snapshot.exit_evidence)
        self.assertEqual(fake.start_calls, 1)
        self.assertEqual(len(calls), 1)

        with self.assertRaises(RuntimeError):
            worker.start()
        self.assertEqual(fake.start_calls, 1)

    def test_base_exception_after_attempting_before_start(self) -> None:
        runtime = _ControlledRuntime()
        fake = _FakeThread()
        worker = _CognitionWorker(
            runtime,
            thread_factory=lambda target: fake,
            _test_after_attempting=lambda: (_ for _ in ()).throw(
                SystemExit("interrupted before thread.start")
            ),
        )
        self._add_cleanup(worker)

        with self.assertRaises(SystemExit):
            worker.start()

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_FAILED)
        self.assertEqual(
            snapshot.construction_state,
            _CONSTRUCTION_COMPLETE,
        )
        self.assertEqual(snapshot.start_result, _START_UNCERTAIN)
        self.assertEqual(snapshot.gate_state, _GATE_ABANDONED)
        self.assertTrue(snapshot.handle_installed)
        self.assertTrue(snapshot.start_call_invoked)
        self.assertEqual(fake.start_calls, 0)
        self.assertFalse(snapshot.resource_safe)
        self.assertIsNone(snapshot.exit_evidence)

        with self.assertRaises(RuntimeError):
            worker.start()
        self.assertEqual(fake.start_calls, 0)

    def test_second_start_does_not_replace_handle(self) -> None:
        fake = _FakeThread()
        runtime = _ControlledRuntime()
        calls: list[object] = []

        def factory(target) -> _FakeThread:
            calls.append(target)
            return fake

        worker = _CognitionWorker(runtime, thread_factory=factory)
        self._add_cleanup(worker)
        worker.start()
        self.assertIs(worker._thread, fake)

        with self.assertRaises(RuntimeError):
            worker.start()

        self.assertIs(worker._thread, fake)
        self.assertEqual(len(calls), 1)
        self.assertEqual(fake.start_calls, 1)

    def test_stop_before_start_uses_no_thread_evidence(self) -> None:
        runtime = _ControlledRuntime()
        worker = _CognitionWorker(runtime)
        worker.request_stop()

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_STOPPED)
        self.assertEqual(
            snapshot.construction_state,
            _CONSTRUCTION_NOT_STARTED,
        )
        self.assertEqual(snapshot.start_result, _START_NOT_ATTEMPTED)
        self.assertEqual(snapshot.gate_state, _GATE_ABANDONED)
        self.assertTrue(snapshot.stop_requested)
        self.assertFalse(snapshot.factory_attempted)
        self.assertFalse(snapshot.handle_installed)
        self.assertFalse(snapshot.start_call_invoked)
        self.assertFalse(snapshot.thread_exit_confirmed)
        self.assertTrue(snapshot.resource_safe)
        self.assertEqual(snapshot.exit_evidence, _EXIT_NO_THREAD)
        self.assertTrue(worker.join(0.1))
        self.assertFalse(worker.is_alive())
        with self.assertRaises(RuntimeError):
            worker.start()
        self.assertEqual(runtime.initialize_calls, 0)
        self.assertEqual(runtime.tick_calls, 0)

    def test_stop_during_construction_does_not_use_no_thread(self) -> None:
        runtime = _ControlledRuntime()
        fake = _FakeThread()
        entered = threading.Event()
        release = threading.Event()

        def factory(target) -> _FakeThread:
            entered.set()
            release.wait()
            return fake

        worker = _CognitionWorker(runtime, thread_factory=factory)
        self._add_cleanup(worker, release)
        starter = self._start_thread(worker)
        self.assertTrue(entered.wait(2.0))

        snapshot = worker.snapshot()
        self.assertEqual(
            snapshot.construction_state,
            _CONSTRUCTION_ATTEMPTING,
        )
        self.assertEqual(snapshot.start_result, _START_NOT_ATTEMPTED)
        self.assertEqual(snapshot.gate_state, _GATE_WAITING)
        self.assertFalse(snapshot.handle_installed)

        worker.request_stop()
        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_STOPPING)
        self.assertEqual(
            snapshot.construction_state,
            _CONSTRUCTION_ATTEMPTING,
        )
        self.assertEqual(snapshot.start_result, _START_NOT_ATTEMPTED)
        self.assertEqual(snapshot.gate_state, _GATE_ABANDONED)
        self.assertFalse(snapshot.resource_safe)
        self.assertIsNone(snapshot.exit_evidence)

        release.set()
        starter.join(2.0)
        self.assertFalse(starter.is_alive())
        snapshot = worker.snapshot()
        self.assertEqual(
            snapshot.construction_state,
            _CONSTRUCTION_COMPLETE,
        )
        self.assertEqual(snapshot.start_result, _START_CONFIRMED)
        self.assertEqual(fake.start_calls, 1)
        self.assertEqual(runtime.initialize_calls, 0)
        self.assertTrue(worker.join(0.1))
        self.assertEqual(worker.snapshot().exit_evidence, _EXIT_THREAD_EXITED)

    def test_stop_after_handle_install_still_starts(self) -> None:
        runtime = _ControlledRuntime()
        fake = _FakeThread()
        entered = threading.Event()
        release = threading.Event()
        worker = _CognitionWorker(
            runtime,
            thread_factory=lambda target: fake,
            _test_after_handle_install=lambda: (
                entered.set(),
                release.wait(),
            ),
        )
        self._add_cleanup(worker, release)
        starter = self._start_thread(worker)
        self.assertTrue(entered.wait(2.0))

        snapshot = worker.snapshot()
        self.assertEqual(
            snapshot.construction_state,
            _CONSTRUCTION_COMPLETE,
        )
        self.assertEqual(snapshot.start_result, _START_NOT_ATTEMPTED)
        self.assertTrue(snapshot.handle_installed)
        self.assertFalse(snapshot.start_call_invoked)

        worker.request_stop()
        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_STOPPING)
        self.assertEqual(snapshot.start_result, _START_NOT_ATTEMPTED)
        self.assertEqual(snapshot.gate_state, _GATE_ABANDONED)

        release.set()
        starter.join(2.0)
        self.assertFalse(starter.is_alive())
        snapshot = worker.snapshot()
        self.assertEqual(snapshot.start_result, _START_CONFIRMED)
        self.assertEqual(snapshot.gate_state, _GATE_ABANDONED)
        self.assertEqual(fake.start_calls, 1)
        self.assertTrue(worker.join(0.1))
        self.assertEqual(worker.snapshot().phase, _PHASE_STOPPED)

    def test_stop_after_attempting_still_calls_start(self) -> None:
        runtime = _ControlledRuntime()
        fake = _FakeThread()
        entered = threading.Event()
        release = threading.Event()
        worker = _CognitionWorker(
            runtime,
            thread_factory=lambda target: fake,
            _test_after_attempting=lambda: (
                entered.set(),
                release.wait(),
            ),
        )
        self._add_cleanup(worker, release)
        starter = self._start_thread(worker)
        self.assertTrue(entered.wait(2.0))

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_STARTING)
        self.assertEqual(
            snapshot.construction_state,
            _CONSTRUCTION_COMPLETE,
        )
        self.assertEqual(snapshot.start_result, _START_ATTEMPTING)
        self.assertEqual(snapshot.gate_state, _GATE_WAITING)
        self.assertTrue(snapshot.handle_installed)
        self.assertTrue(snapshot.start_call_invoked)
        self.assertEqual(fake.start_calls, 0)

        worker.request_stop()
        self.assertEqual(worker.snapshot().gate_state, _GATE_ABANDONED)

        release.set()
        starter.join(2.0)
        self.assertFalse(starter.is_alive())

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.start_result, _START_CONFIRMED)
        self.assertEqual(snapshot.gate_state, _GATE_ABANDONED)
        self.assertTrue(snapshot.start_call_invoked)
        self.assertEqual(fake.start_calls, 1)
        self.assertEqual(runtime.initialize_calls, 0)
        self.assertTrue(worker.join(0.1))
        self.assertEqual(worker.snapshot().phase, _PHASE_STOPPED)
        self.assertEqual(worker.snapshot().exit_evidence, _EXIT_THREAD_EXITED)

    def test_start_gate_stays_waiting_until_start_confirmed(self) -> None:
        runtime = _ControlledRuntime()
        entered = threading.Event()
        release = threading.Event()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=2.0,
            _test_after_start_return=lambda: (
                entered.set(),
                release.wait(),
            ),
        )
        self._add_cleanup(worker, release)

        starter = self._start_thread(worker)
        self.assertTrue(entered.wait(2.0))

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.start_result, _START_ATTEMPTING)
        self.assertEqual(snapshot.gate_state, _GATE_WAITING)
        self.assertEqual(snapshot.phase, _PHASE_STARTING)
        self.assertTrue(worker.is_alive())
        self.assertEqual(runtime.initialize_calls, 0)

        release.set()
        starter.join(2.0)
        self.assertFalse(starter.is_alive())
        self.assertTrue(runtime.initialize_entered.wait(2.0))
        worker.request_stop()
        self.assertTrue(worker.join(2.0))

    def test_stop_before_gate_open_abandons_gate(self) -> None:
        runtime = _ControlledRuntime()
        entered = threading.Event()
        release = threading.Event()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=2.0,
            _test_before_gate_open=lambda: (
                entered.set(),
                release.wait(),
            ),
        )
        self._add_cleanup(worker, release)
        starter = self._start_thread(worker)
        self.assertTrue(entered.wait(2.0))

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.start_result, _START_CONFIRMED)
        self.assertEqual(snapshot.gate_state, _GATE_WAITING)

        worker.request_stop()
        self.assertEqual(worker.snapshot().gate_state, _GATE_ABANDONED)
        self.assertEqual(worker.snapshot().phase, _PHASE_STOPPING)

        release.set()
        starter.join(2.0)
        self.assertFalse(starter.is_alive())
        self.assertTrue(worker.join(2.0))
        self.assertEqual(worker.snapshot().phase, _PHASE_STOPPED)
        self.assertEqual(worker.snapshot().exit_evidence, _EXIT_THREAD_EXITED)
        self.assertEqual(runtime.initialize_calls, 0)

    def test_gate_timeout_exits_real_worker_without_initialize(self) -> None:
        runtime = _ControlledRuntime()
        entered = threading.Event()
        release = threading.Event()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=0.05,
            _test_before_gate_open=lambda: (
                entered.set(),
                release.wait(),
            ),
        )
        self._add_cleanup(worker, release)
        starter = self._start_thread(worker)
        self.assertTrue(entered.wait(2.0))
        self.assertEqual(worker.snapshot().gate_state, _GATE_WAITING)

        self.assertTrue(worker.join(2.0))
        snapshot = worker.snapshot()
        self.assertEqual(snapshot.gate_state, _GATE_ABANDONED)
        self.assertEqual(snapshot.gate_abandon_reason, "timeout")
        self.assertEqual(snapshot.start_result, _START_CONFIRMED)
        self.assertEqual(snapshot.phase, _PHASE_STOPPED)
        self.assertEqual(snapshot.exit_evidence, _EXIT_THREAD_EXITED)
        self.assertEqual(snapshot.primary_error, None)
        self.assertEqual(runtime.initialize_calls, 0)

        release.set()
        starter.join(2.0)
        self.assertFalse(starter.is_alive())
        self.assertEqual(worker.snapshot().gate_state, _GATE_ABANDONED)

    def test_stop_after_gate_open_is_not_abandoned(self) -> None:
        runtime = _ControlledRuntime()
        ready = threading.Event()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            _test_after_initialize_success=ready.set,
        )
        self._add_cleanup(worker)
        worker.start()
        self.assertTrue(ready.wait(2.0))
        self.assertEqual(worker.snapshot().gate_state, _GATE_OPEN)

        worker.request_stop()
        self.assertEqual(worker.snapshot().gate_state, _GATE_OPEN)
        self.assertTrue(worker.join(2.0))
        self.assertEqual(worker.snapshot().phase, _PHASE_STOPPED)

    def test_stop_before_initialize_admission_prevents_initialize(self) -> None:
        runtime = _ControlledRuntime()
        entered = threading.Event()
        release = threading.Event()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            _test_before_gate_admission=lambda: (
                entered.set(),
                release.wait(),
            ),
        )
        self._add_cleanup(worker, release)
        worker.start()
        self.assertTrue(entered.wait(2.0))
        self.assertEqual(worker.snapshot().gate_state, _GATE_OPEN)

        worker.request_stop()
        release.set()
        self.assertTrue(worker.join(2.0))
        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_STOPPED)
        self.assertEqual(snapshot.gate_state, _GATE_OPEN)
        self.assertFalse(snapshot.initialize_admitted)
        self.assertEqual(runtime.initialize_calls, 0)

    def test_stop_after_initialize_admission_allows_initialize(self) -> None:
        runtime = _ControlledRuntime()
        entered = threading.Event()
        release = threading.Event()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            _test_after_gate_admission=lambda: (
                entered.set(),
                release.wait(),
            ),
        )
        self._add_cleanup(worker, release)
        worker.start()
        self.assertTrue(entered.wait(2.0))
        snapshot = worker.snapshot()
        self.assertTrue(snapshot.initialize_admitted)
        self.assertEqual(snapshot.phase, _PHASE_STARTING)

        worker.request_stop()
        release.set()
        self.assertTrue(worker.join(2.0))
        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_STOPPED)
        self.assertEqual(snapshot.gate_state, _GATE_OPEN)
        self.assertEqual(runtime.initialize_calls, 1)
        self.assertEqual(runtime.tick_calls, 0)

    def test_stop_clears_pending_permit_before_work_loop(self) -> None:
        runtime = _ControlledRuntime()
        entered = threading.Event()
        release = threading.Event()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            _test_after_initialize_success=lambda: (
                entered.set(),
                release.wait(),
            ),
        )
        self._add_cleanup(worker, release)
        worker.start()
        self.assertTrue(entered.wait(2.0))
        self.assertEqual(worker.snapshot().phase, _PHASE_RUNNING)

        self.assertTrue(worker.try_issue_tick())
        self.assertTrue(worker.snapshot().permit_pending)
        worker.request_stop()
        self.assertFalse(worker.snapshot().permit_pending)
        release.set()
        self.assertTrue(worker.join(2.0))
        self.assertEqual(runtime.tick_calls, 0)
        self.assertEqual(worker.snapshot().phase, _PHASE_STOPPED)

    def test_consumed_permit_runs_after_stop(self) -> None:
        runtime = _ControlledRuntime()
        runtime.tick_release.clear()
        ready = threading.Event()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            _test_after_initialize_success=ready.set,
        )
        self._add_cleanup(worker, runtime.tick_release)
        worker.start()
        self.assertTrue(ready.wait(2.0))

        self.assertTrue(worker.try_issue_tick())
        self.assertTrue(runtime.tick_entered.wait(2.0))
        self.assertTrue(worker.snapshot().busy)
        self.assertFalse(worker.try_issue_tick())

        worker.request_stop()
        self.assertEqual(worker.snapshot().phase, _PHASE_STOPPING)
        self.assertTrue(worker.snapshot().busy)
        runtime.tick_release.set()
        self.assertTrue(worker.join(2.0))
        self.assertEqual(runtime.tick_calls, 1)
        self.assertEqual(worker.snapshot().phase, _PHASE_STOPPED)
        self.assertEqual(worker.snapshot().exit_evidence, _EXIT_THREAD_EXITED)

    def test_join_timeout_does_not_confirm_exit(self) -> None:
        runtime = _ControlledRuntime()
        ready = threading.Event()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            _test_after_initialize_success=ready.set,
        )
        self._add_cleanup(worker)
        worker.start()
        self.assertTrue(ready.wait(2.0))

        self.assertFalse(worker.join(0.05))
        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_RUNNING)
        self.assertTrue(snapshot.join_completed)
        self.assertFalse(snapshot.thread_exit_confirmed)
        self.assertFalse(snapshot.resource_safe)
        self.assertIsNone(snapshot.exit_evidence)
        self.assertTrue(worker.is_alive())

        worker.request_stop()
        self.assertTrue(worker.join(2.0))
        self.assertEqual(worker.snapshot().phase, _PHASE_STOPPED)

    def test_join_timeout_then_exit_before_is_alive_confirms_exit(self) -> None:
        runtime = _ControlledRuntime()
        ready = threading.Event()
        exited = threading.Event()
        worker_ref: list[_CognitionWorker | None] = [None]

        def factory(target) -> threading.Thread:
            def wrapped() -> None:
                try:
                    target()
                finally:
                    exited.set()

            return threading.Thread(
                target=wrapped,
                name="seednode-worker-test",
                daemon=False,
            )

        def after_join() -> None:
            worker_ref[0].request_stop()
            self.assertTrue(exited.wait(2.0))
            worker_ref[0]._thread.join(2.0)
            self.assertFalse(worker_ref[0]._thread.is_alive())

        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            thread_factory=factory,
            _test_after_initialize_success=ready.set,
            _test_after_join_return=after_join,
        )
        worker_ref[0] = worker
        self._add_cleanup(worker)
        worker.start()
        self.assertTrue(ready.wait(2.0))

        self.assertTrue(worker.join(0.01))
        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_STOPPED)
        self.assertEqual(snapshot.exit_evidence, _EXIT_THREAD_EXITED)
        self.assertTrue(snapshot.thread_exit_confirmed)
        self.assertTrue(snapshot.resource_safe)

    def test_join_requires_finite_timeout(self) -> None:
        fake = _FakeThread()
        runtime = _ControlledRuntime()
        worker = _CognitionWorker(runtime, thread_factory=lambda target: fake)
        self._add_cleanup(worker)
        worker.start()

        with self.assertRaises(ValueError):
            worker.join()
        self.assertEqual(fake.join_calls, 0)
        self.assertFalse(worker.snapshot().resource_safe)
        self.assertIsNone(worker.snapshot().exit_evidence)

    def test_join_and_is_alive_exceptions_do_not_confirm_exit(self) -> None:
        fake = _FakeThread()
        runtime = _ControlledRuntime()
        worker = _CognitionWorker(runtime, thread_factory=lambda target: fake)
        self._add_cleanup(worker)
        worker.start()

        fake.join_error = RuntimeError("join failed")
        with self.assertRaises(RuntimeError):
            worker.join(0.1)
        snapshot = worker.snapshot()
        self.assertFalse(snapshot.join_completed)
        self.assertFalse(snapshot.thread_exit_confirmed)
        self.assertFalse(snapshot.resource_safe)
        self.assertIsNone(snapshot.exit_evidence)

        fake.join_error = None
        fake.is_alive_error = RuntimeError("is_alive failed")
        with self.assertRaises(RuntimeError):
            worker.join(0.1)
        snapshot = worker.snapshot()
        self.assertTrue(snapshot.join_completed)
        self.assertFalse(snapshot.thread_exit_confirmed)
        self.assertFalse(snapshot.resource_safe)
        self.assertIsNone(snapshot.exit_evidence)

        fake.is_alive_error = None
        fake.alive = False
        self.assertTrue(worker.join(0.1))
        snapshot = worker.snapshot()
        self.assertTrue(snapshot.thread_exit_confirmed)
        self.assertTrue(snapshot.resource_safe)
        self.assertEqual(snapshot.exit_evidence, _EXIT_THREAD_EXITED)
        self.assertEqual(snapshot.phase, _PHASE_STOPPED)

    def test_join_base_exception_preserves_join_fact(self) -> None:
        fake = _FakeThread()
        runtime = _ControlledRuntime()

        def after_join() -> None:
            raise SystemExit("interrupted join observation")

        worker = _CognitionWorker(
            runtime,
            thread_factory=lambda target: fake,
            _test_after_join_return=after_join,
        )
        self._add_cleanup(worker)
        worker.start()

        with self.assertRaises(SystemExit):
            worker.join(0.1)
        snapshot = worker.snapshot()
        self.assertTrue(snapshot.join_completed)
        self.assertFalse(snapshot.thread_exit_confirmed)
        self.assertFalse(snapshot.resource_safe)
        self.assertIsNone(snapshot.exit_evidence)

        worker._test_after_join_return = None
        self.assertTrue(worker.join(0.1))
        self.assertEqual(worker.snapshot().exit_evidence, _EXIT_THREAD_EXITED)

    def test_base_exception_before_start_confirmation_never_opens_gate(self) -> None:
        runtime = _ControlledRuntime()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            _test_after_start_return=lambda: (_ for _ in ()).throw(
                SystemExit("interrupted before confirmation")
            ),
        )
        self._add_cleanup(worker)

        with self.assertRaises(SystemExit):
            worker.start()

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.start_result, _START_UNCERTAIN)
        self.assertEqual(
            snapshot.construction_state,
            _CONSTRUCTION_COMPLETE,
        )
        self.assertEqual(snapshot.gate_state, _GATE_ABANDONED)
        self.assertEqual(snapshot.phase, _PHASE_FAILED)
        self.assertTrue(snapshot.handle_installed)
        self.assertFalse(snapshot.resource_safe)
        self.assertEqual(runtime.initialize_calls, 0)

        self.assertTrue(worker.join(2.0))
        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_FAILED)
        self.assertEqual(snapshot.exit_evidence, _EXIT_THREAD_EXITED)
        self.assertTrue(snapshot.resource_safe)
        self.assertEqual(runtime.initialize_calls, 0)

    def test_base_exception_after_confirmation_abandons_gate(self) -> None:
        runtime = _ControlledRuntime()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            _test_before_gate_open=lambda: (_ for _ in ()).throw(
                SystemExit("interrupted before gate open")
            ),
        )
        self._add_cleanup(worker)

        with self.assertRaises(SystemExit):
            worker.start()

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.start_result, _START_CONFIRMED)
        self.assertEqual(
            snapshot.construction_state,
            _CONSTRUCTION_COMPLETE,
        )
        self.assertEqual(snapshot.gate_state, _GATE_ABANDONED)
        self.assertEqual(snapshot.phase, _PHASE_FAILED)
        self.assertEqual(runtime.initialize_calls, 0)

        self.assertTrue(worker.join(2.0))
        self.assertEqual(worker.snapshot().exit_evidence, _EXIT_THREAD_EXITED)

    def test_worker_base_exception_fails_but_exit_is_confirmed(self) -> None:
        runtime = _ControlledRuntime(initialize_error=SystemExit("worker interrupt"))
        worker = _CognitionWorker(runtime, gate_timeout=1.0)
        self._add_cleanup(worker)
        worker.start()
        self.assertTrue(worker.join(2.0))

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_FAILED)
        self.assertEqual(
            snapshot.construction_state,
            _CONSTRUCTION_COMPLETE,
        )
        self.assertEqual(snapshot.exit_evidence, _EXIT_THREAD_EXITED)
        self.assertTrue(snapshot.resource_safe)
        self.assertTrue(snapshot.worker_exit_reported)
        self.assertEqual(runtime.initialize_calls, 1)
        self.assertEqual(runtime.tick_calls, 0)
        self.assertIn("SystemExit", snapshot.primary_error or "")

    def test_tick_exception_fails_worker(self) -> None:
        runtime = _ControlledRuntime(tick_error=RuntimeError("tick failed"))
        ready = threading.Event()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            _test_after_initialize_success=ready.set,
        )
        self._add_cleanup(worker)
        worker.start()
        self.assertTrue(ready.wait(2.0))
        self.assertTrue(worker.try_issue_tick())
        self.assertTrue(worker.join(2.0))

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_FAILED)
        self.assertEqual(
            snapshot.construction_state,
            _CONSTRUCTION_COMPLETE,
        )
        self.assertEqual(snapshot.exit_evidence, _EXIT_THREAD_EXITED)
        self.assertTrue(snapshot.resource_safe)
        self.assertEqual(runtime.tick_calls, 1)
        self.assertIn("RuntimeError", snapshot.primary_error or "")

    def test_initialize_admission_establishes_cleanup_required(self) -> None:
        runtime = _ControlledRuntime()
        runtime.initialize_release.clear()
        worker = _CognitionWorker(runtime)
        self._add_cleanup(worker, runtime.initialize_release)

        worker.start()
        self.assertTrue(runtime.initialize_entered.wait(2.0))
        snapshot = worker.snapshot()
        self.assertTrue(snapshot.cleanup_required)
        self.assertFalse(snapshot.cleanup_attempted)
        self.assertFalse(snapshot.cleanup_succeeded)
        self.assertEqual(runtime.close_calls, 0)

        runtime.initialize_release.set()
        worker.request_stop()
        self.assertTrue(worker.join(2.0))
        self.assertEqual(runtime.close_calls, 1)

    def test_stop_before_initialize_admission_does_not_call_close(self) -> None:
        runtime = _ControlledRuntime()
        entered = threading.Event()
        release = threading.Event()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            _test_before_gate_admission=lambda: (
                entered.set(),
                release.wait(),
            ),
        )
        self._add_cleanup(worker, release)

        worker.start()
        self.assertTrue(entered.wait(2.0))
        worker.request_stop()
        release.set()
        self.assertTrue(worker.join(2.0))

        snapshot = worker.snapshot()
        self.assertFalse(snapshot.cleanup_required)
        self.assertFalse(snapshot.cleanup_attempted)
        self.assertFalse(snapshot.cleanup_succeeded)
        self.assertIsNone(snapshot.cleanup_error)
        self.assertEqual(runtime.initialize_calls, 0)
        self.assertEqual(runtime.close_calls, 0)
        self.assertTrue(snapshot.resource_safe)

    def test_normal_stop_closes_runtime_in_worker_thread(self) -> None:
        runtime = _ControlledRuntime()
        ready = threading.Event()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            _test_after_initialize_success=ready.set,
        )
        self._add_cleanup(worker)

        worker.start()
        self.assertTrue(ready.wait(2.0))
        worker.request_stop()
        self.assertTrue(worker.join(2.0))

        snapshot = worker.snapshot()
        self.assertTrue(snapshot.cleanup_required)
        self.assertTrue(snapshot.cleanup_attempted)
        self.assertTrue(snapshot.cleanup_succeeded)
        self.assertIsNone(snapshot.cleanup_error)
        self.assertTrue(snapshot.resource_safe)
        self.assertEqual(runtime.close_calls, 1)
        self.assertEqual(
            runtime.close_thread_ids,
            [worker._thread.ident],
        )

    def test_initialize_exception_still_closes_runtime(self) -> None:
        runtime = _ControlledRuntime(
            initialize_error=RuntimeError("initialize failed")
        )
        worker = _CognitionWorker(runtime)
        self._add_cleanup(worker)

        worker.start()
        self.assertTrue(worker.join(2.0))

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_FAILED)
        self.assertTrue(snapshot.cleanup_required)
        self.assertTrue(snapshot.cleanup_attempted)
        self.assertTrue(snapshot.cleanup_succeeded)
        self.assertIsNone(snapshot.cleanup_error)
        self.assertTrue(snapshot.resource_safe)
        self.assertIn("RuntimeError", snapshot.primary_error or "")
        self.assertEqual(runtime.close_calls, 1)

    def test_initialize_base_exception_still_closes_runtime(self) -> None:
        primary = SystemExit("initialize interrupted")
        runtime = _ControlledRuntime(initialize_error=primary)
        captured: list[BaseException] = []
        worker = _CognitionWorker(
            runtime,
            thread_factory=lambda target: _CapturingThread(target, captured),
        )
        self._add_cleanup(worker)

        worker.start()
        self.assertTrue(worker.join(2.0))

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_FAILED)
        self.assertTrue(snapshot.cleanup_required)
        self.assertTrue(snapshot.cleanup_attempted)
        self.assertTrue(snapshot.cleanup_succeeded)
        self.assertEqual(captured, [primary])
        self.assertIn("SystemExit", snapshot.primary_error or "")
        self.assertEqual(runtime.close_calls, 1)

    def test_tick_exception_still_closes_runtime(self) -> None:
        runtime = _ControlledRuntime(tick_error=RuntimeError("tick failed"))
        ready = threading.Event()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            _test_after_initialize_success=ready.set,
        )
        self._add_cleanup(worker)

        worker.start()
        self.assertTrue(ready.wait(2.0))
        self.assertTrue(worker.try_issue_tick())
        self.assertTrue(worker.join(2.0))

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_FAILED)
        self.assertTrue(snapshot.cleanup_required)
        self.assertTrue(snapshot.cleanup_attempted)
        self.assertTrue(snapshot.cleanup_succeeded)
        self.assertTrue(snapshot.resource_safe)
        self.assertIn("RuntimeError", snapshot.primary_error or "")
        self.assertEqual(runtime.close_calls, 1)

    def test_tick_base_exception_still_closes_runtime(self) -> None:
        primary = SystemExit("tick interrupted")
        runtime = _ControlledRuntime(tick_error=primary)
        ready = threading.Event()
        captured: list[BaseException] = []
        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            thread_factory=lambda target: _CapturingThread(target, captured),
            _test_after_initialize_success=ready.set,
        )
        self._add_cleanup(worker)

        worker.start()
        self.assertTrue(ready.wait(2.0))
        self.assertTrue(worker.try_issue_tick())
        self.assertTrue(worker.join(2.0))

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_FAILED)
        self.assertTrue(snapshot.cleanup_required)
        self.assertTrue(snapshot.cleanup_attempted)
        self.assertTrue(snapshot.cleanup_succeeded)
        self.assertEqual(captured, [primary])
        self.assertIn("SystemExit", snapshot.primary_error or "")
        self.assertEqual(runtime.close_calls, 1)

    def test_close_exception_records_cleanup_error_without_primary(self) -> None:
        runtime = _ControlledRuntime(
            close_error=RuntimeError("close failed")
        )
        ready = threading.Event()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            _test_after_initialize_success=ready.set,
        )
        self._add_cleanup(worker)

        worker.start()
        self.assertTrue(ready.wait(2.0))
        worker.request_stop()
        self.assertTrue(worker.join(2.0))

        snapshot = worker.snapshot()
        self.assertIsNone(snapshot.primary_error)
        self.assertTrue(snapshot.cleanup_required)
        self.assertTrue(snapshot.cleanup_attempted)
        self.assertFalse(snapshot.cleanup_succeeded)
        self.assertIn("RuntimeError", snapshot.cleanup_error or "")
        self.assertFalse(snapshot.resource_safe)
        self.assertTrue(snapshot.worker_exit_reported)
        self.assertEqual(runtime.close_calls, 1)

    def test_close_base_exception_propagates_without_original(self) -> None:
        close_error = SystemExit("close interrupted")
        runtime = _ControlledRuntime(close_error=close_error)
        ready = threading.Event()
        captured: list[BaseException] = []
        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            thread_factory=lambda target: _CapturingThread(target, captured),
            _test_after_initialize_success=ready.set,
        )
        self._add_cleanup(worker)

        worker.start()
        self.assertTrue(ready.wait(2.0))
        worker.request_stop()
        self.assertTrue(worker.join(2.0))

        snapshot = worker.snapshot()
        self.assertIsNone(snapshot.primary_error)
        self.assertFalse(snapshot.cleanup_succeeded)
        self.assertIn("SystemExit", snapshot.cleanup_error or "")
        self.assertEqual(captured, [close_error])
        self.assertTrue(snapshot.worker_exit_reported)
        self.assertFalse(snapshot.resource_safe)
        self.assertEqual(runtime.close_calls, 1)

    def test_original_base_exception_wins_over_close_base_exception(self) -> None:
        work_error = SystemExit("work interrupted")
        close_error = SystemExit("close interrupted")
        runtime = _ControlledRuntime(
            initialize_error=work_error,
            close_error=close_error,
        )
        captured: list[BaseException] = []
        worker = _CognitionWorker(
            runtime,
            thread_factory=lambda target: _CapturingThread(target, captured),
        )
        self._add_cleanup(worker)

        worker.start()
        self.assertTrue(worker.join(2.0))

        snapshot = worker.snapshot()
        self.assertEqual(captured, [work_error])
        self.assertIn("SystemExit", snapshot.primary_error or "")
        self.assertIn("SystemExit", snapshot.cleanup_error or "")
        self.assertFalse(snapshot.cleanup_succeeded)
        self.assertFalse(snapshot.resource_safe)
        self.assertTrue(snapshot.worker_exit_reported)
        self.assertEqual(runtime.close_calls, 1)

    def test_ordinary_work_exception_propagates_close_base_exception(self) -> None:
        work_error = RuntimeError("work failed")
        close_error = SystemExit("close interrupted")
        runtime = _ControlledRuntime(
            initialize_error=work_error,
            close_error=close_error,
        )
        captured: list[BaseException] = []
        worker = _CognitionWorker(
            runtime,
            thread_factory=lambda target: _CapturingThread(target, captured),
        )
        self._add_cleanup(worker)

        worker.start()
        self.assertTrue(worker.join(2.0))

        snapshot = worker.snapshot()
        self.assertEqual(captured, [close_error])
        self.assertIn("RuntimeError", snapshot.primary_error or "")
        self.assertIn("SystemExit", snapshot.cleanup_error or "")
        self.assertFalse(snapshot.cleanup_succeeded)
        self.assertFalse(snapshot.resource_safe)
        self.assertTrue(snapshot.worker_exit_reported)
        self.assertEqual(runtime.close_calls, 1)

    def test_tick_exception_and_close_exception_are_both_retained(self) -> None:
        runtime = _ControlledRuntime(
            tick_error=RuntimeError("tick failed"),
            close_error=RuntimeError("close failed"),
        )
        ready = threading.Event()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            _test_after_initialize_success=ready.set,
        )
        self._add_cleanup(worker)

        worker.start()
        self.assertTrue(ready.wait(2.0))
        self.assertTrue(worker.try_issue_tick())
        self.assertTrue(worker.join(2.0))

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_FAILED)
        self.assertIn("RuntimeError", snapshot.primary_error or "")
        self.assertIn("RuntimeError", snapshot.cleanup_error or "")
        self.assertFalse(snapshot.cleanup_succeeded)
        self.assertFalse(snapshot.resource_safe)
        self.assertTrue(snapshot.worker_exit_reported)
        self.assertEqual(runtime.close_calls, 1)

    def test_cleanup_attempted_is_published_before_blocked_close(self) -> None:
        runtime = _ControlledRuntime()
        runtime.close_release.clear()
        ready = threading.Event()
        worker = _CognitionWorker(
            runtime,
            gate_timeout=1.0,
            _test_after_initialize_success=ready.set,
        )
        self._add_cleanup(worker, runtime.close_release)

        worker.start()
        self.assertTrue(ready.wait(2.0))
        worker.request_stop()
        self.assertTrue(runtime.close_entered.wait(2.0))

        snapshots: list[object] = []
        snapshot_done = threading.Event()

        def take_snapshot() -> None:
            snapshots.append(worker.snapshot())
            snapshot_done.set()

        reader = threading.Thread(target=take_snapshot, daemon=True)
        reader.start()
        self.assertTrue(snapshot_done.wait(2.0))
        reader.join(2.0)
        snapshot = snapshots[0]
        self.assertEqual(snapshot.cleanup_required, True)
        self.assertEqual(snapshot.cleanup_attempted, True)
        self.assertEqual(snapshot.cleanup_succeeded, False)
        self.assertIsNone(snapshot.cleanup_error)
        self.assertFalse(snapshot.worker_exit_reported)
        self.assertFalse(snapshot.thread_exit_confirmed)
        self.assertFalse(snapshot.resource_safe)
        self.assertFalse(worker.join(0.05))

        runtime.close_release.set()
        self.assertTrue(worker.join(2.0))
        final = worker.snapshot()
        self.assertTrue(final.cleanup_succeeded)
        self.assertTrue(final.thread_exit_confirmed)
        self.assertTrue(final.resource_safe)

    def test_fake_thread_does_not_create_cleanup_obligation(self) -> None:
        runtime = _ControlledRuntime()
        fake = _FakeThread()
        worker = _CognitionWorker(runtime, thread_factory=lambda target: fake)
        self._add_cleanup(worker)

        worker.start()
        self.assertTrue(worker.join(0.1))

        snapshot = worker.snapshot()
        self.assertFalse(snapshot.cleanup_required)
        self.assertFalse(snapshot.cleanup_attempted)
        self.assertFalse(snapshot.cleanup_succeeded)
        self.assertIsNone(snapshot.cleanup_error)
        self.assertEqual(runtime.close_calls, 0)
        self.assertTrue(snapshot.resource_safe)
        self.assertEqual(snapshot.exit_evidence, _EXIT_THREAD_EXITED)

    def test_no_thread_stop_keeps_resource_safe_without_cleanup(self) -> None:
        runtime = _ControlledRuntime()
        worker = _CognitionWorker(runtime)

        worker.request_stop()
        snapshot = worker.snapshot()

        self.assertFalse(snapshot.cleanup_required)
        self.assertFalse(snapshot.cleanup_attempted)
        self.assertFalse(snapshot.cleanup_succeeded)
        self.assertIsNone(snapshot.cleanup_error)
        self.assertEqual(runtime.close_calls, 0)
        self.assertTrue(snapshot.resource_safe)
        self.assertEqual(snapshot.exit_evidence, _EXIT_NO_THREAD)

    def test_stop_during_initialize_still_closes_runtime(self) -> None:
        runtime = _ControlledRuntime()
        runtime.initialize_release.clear()
        worker = _CognitionWorker(runtime)
        self._add_cleanup(worker, runtime.initialize_release)

        worker.start()
        self.assertTrue(runtime.initialize_entered.wait(2.0))
        worker.request_stop()
        runtime.initialize_release.set()
        self.assertTrue(worker.join(2.0))

        snapshot = worker.snapshot()
        self.assertEqual(snapshot.phase, _PHASE_STOPPED)
        self.assertTrue(snapshot.cleanup_required)
        self.assertTrue(snapshot.cleanup_attempted)
        self.assertTrue(snapshot.cleanup_succeeded)
        self.assertIsNone(snapshot.cleanup_error)
        self.assertTrue(snapshot.resource_safe)
        self.assertEqual(runtime.close_calls, 1)


if __name__ == "__main__":
    unittest.main()
