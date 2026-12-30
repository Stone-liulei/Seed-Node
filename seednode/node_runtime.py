"""Independent Seed Node runtime entry.

This runtime step owns the Windows single-instance file lock, strict opening
of the existing V2 database, stale runtime-instance recovery, new
runtime-instance creation, continuous heartbeat maintenance, safe stop-request
processing, and normal exit recording. It does not implement model calls,
general input consumption, cognition, or task scheduling.
"""

from __future__ import annotations

import argparse
import math
import msvcrt
import os
import sqlite3
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Protocol, Sequence

from .config import (
    DEFAULT_DB_PATH,
    DEFAULT_HEARTBEAT_FAILURE_LIMIT,
    DEFAULT_HEARTBEAT_INTERVAL_SECONDS,
    DEFAULT_RUNTIME_LOCK_PATH,
    DEFAULT_STOP_CHECK_INTERVAL_SECONDS,
    DEFAULT_STOP_FAILURE_LIMIT,
)
from .domain.runtime import RuntimeInstance, RuntimeStopRequest
from .storage import SQLiteStore, StorageError
from .storage.sqlite import ProcessTerminatedError, RuntimeStopRequestConflict


class RuntimeLockError(RuntimeError):
    """Raised when the Windows runtime file lock cannot be acquired."""


class RuntimeHeartbeatError(RuntimeError):
    """Raised when heartbeat maintenance can no longer continue."""


class RuntimeStopError(RuntimeError):
    """Raised when stop-request processing can no longer continue."""


_LOCK_REGISTRY_GUARD = threading.Lock()
_HELD_LOCK_PATHS: set[str] = set()


def _lock_key(path: Path) -> str:
    return os.path.normcase(str(path.resolve(strict=False)))


class RuntimeFileLock:
    """Process-lived Windows byte-range lock for the Node Runtime."""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._key = _lock_key(self.path)
        self._fd: int | None = None

    @property
    def held(self) -> bool:
        return self._fd is not None

    def acquire(self) -> "RuntimeFileLock":
        if self._fd is not None:
            raise RuntimeLockError(f"runtime lock already held by this object: {self.path}")
        with _LOCK_REGISTRY_GUARD:
            if self._key in _HELD_LOCK_PATHS:
                raise RuntimeLockError(
                    f"runtime lock already held by this process: {self.path}"
                )
            fd: int | None = None
            try:
                fd = os.open(
                    self.path,
                    os.O_RDWR | os.O_CREAT | getattr(os, "O_BINARY", 0),
                    0o600,
                )
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            except OSError as exc:
                if fd is not None:
                    os.close(fd)
                raise RuntimeLockError(
                    f"runtime lock unavailable: {self.path}"
                ) from exc
            self._fd = fd
            _HELD_LOCK_PATHS.add(self._key)
        return self

    def release(self) -> None:
        fd = self._fd
        if fd is None:
            return
        self._fd = None
        try:
            try:
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            finally:
                os.close(fd)
        finally:
            with _LOCK_REGISTRY_GUARD:
                _HELD_LOCK_PATHS.discard(self._key)

    def __enter__(self) -> "RuntimeFileLock":
        self.acquire()
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.release()


class _CognitionRuntime(Protocol):
    """Private runtime protocol used by the Task A worker tests."""

    def initialize(self) -> None:
        ...

    def tick_once(self) -> bool:
        ...

    def close(self) -> None:
        ...


_PHASE_NEW = "NEW"
_PHASE_STARTING = "STARTING"
_PHASE_RUNNING = "RUNNING"
_PHASE_STOPPING = "STOPPING"
_PHASE_STOPPED = "STOPPED"
_PHASE_FAILED = "FAILED"

_START_NOT_ATTEMPTED = "NOT_ATTEMPTED"
_START_ATTEMPTING = "ATTEMPTING"
_START_CONFIRMED = "CONFIRMED"
_START_UNCERTAIN = "UNCERTAIN"

_CONSTRUCTION_NOT_STARTED = "NOT_STARTED"
_CONSTRUCTION_ATTEMPTING = "CONSTRUCTION_ATTEMPTING"
_CONSTRUCTION_COMPLETE = "CONSTRUCTION_COMPLETE"
_CONSTRUCTION_FAILED = "CONSTRUCTION_FAILED"

_GATE_WAITING = "WAITING"
_GATE_OPEN = "OPEN"
_GATE_ABANDONED = "ABANDONED"

_EXIT_NO_THREAD = "NO_THREAD"
_EXIT_THREAD_EXITED = "THREAD_EXITED"

_DEFAULT_COGNITION_START_GATE_TIMEOUT = 5.0


def _default_cognition_thread_factory(target: Callable[[], None]) -> threading.Thread:
    return threading.Thread(
        target=target,
        name="seednode-cognition-worker",
        daemon=False,
    )


@dataclass(frozen=True)
class _CognitionWorkerSnapshot:
    phase: str
    construction_state: str
    start_result: str
    gate_state: str
    gate_abandon_reason: str | None
    stop_requested: bool
    permit_pending: bool
    busy: bool
    factory_attempted: bool
    handle_installed: bool
    start_call_invoked: bool
    initialize_admitted: bool
    initialize_succeeded: bool
    cleanup_required: bool
    cleanup_attempted: bool
    cleanup_succeeded: bool
    cleanup_error: str | None
    worker_exit_reported: bool
    join_completed: bool
    thread_exit_confirmed: bool
    resource_safe: bool
    exit_evidence: str | None
    primary_error: str | None


class _CognitionWorker:
    """Private Task A worker lifecycle and one-shot permission protocol.

    The worker consumes permits issued by the Node Runtime control thread.  It
    never starts, schedules, or retries work by itself.  Thread lifecycle facts
    and resource-release evidence are kept separate from the displayed phase.
    """

    def __init__(
        self,
        runtime: _CognitionRuntime,
        *,
        thread_factory: Callable[[Callable[[], None]], Any] | None = None,
        gate_timeout: float = _DEFAULT_COGNITION_START_GATE_TIMEOUT,
        _test_after_factory: Callable[[], None] | None = None,
        _test_after_handle_install: Callable[[], None] | None = None,
        _test_after_attempting: Callable[[], None] | None = None,
        _test_after_start_return: Callable[[], None] | None = None,
        _test_before_gate_open: Callable[[], None] | None = None,
        _test_before_gate_admission: Callable[[], None] | None = None,
        _test_after_gate_admission: Callable[[], None] | None = None,
        _test_after_initialize_success: Callable[[], None] | None = None,
        _test_after_permit_consumed: Callable[[], None] | None = None,
        _test_after_join_return: Callable[[], None] | None = None,
    ) -> None:
        if not isinstance(gate_timeout, (int, float)) or gate_timeout <= 0:
            raise ValueError("gate_timeout must be positive")
        if thread_factory is not None and not callable(thread_factory):
            raise TypeError("thread_factory must be callable")
        for hook in (
            _test_after_factory,
            _test_after_handle_install,
            _test_after_attempting,
            _test_after_start_return,
            _test_before_gate_open,
            _test_before_gate_admission,
            _test_after_gate_admission,
            _test_after_initialize_success,
            _test_after_permit_consumed,
            _test_after_join_return,
        ):
            if hook is not None and not callable(hook):
                raise TypeError("test hooks must be callable")

        self._runtime = runtime
        self._thread_factory = (
            _default_cognition_thread_factory
            if thread_factory is None
            else thread_factory
        )
        self._gate_timeout = float(gate_timeout)

        self._test_after_factory = _test_after_factory
        self._test_after_handle_install = _test_after_handle_install
        self._test_after_attempting = _test_after_attempting
        self._test_after_start_return = _test_after_start_return
        self._test_before_gate_open = _test_before_gate_open
        self._test_before_gate_admission = _test_before_gate_admission
        self._test_after_gate_admission = _test_after_gate_admission
        self._test_after_initialize_success = _test_after_initialize_success
        self._test_after_permit_consumed = _test_after_permit_consumed
        self._test_after_join_return = _test_after_join_return

        self._lock = threading.Lock()
        self._condition = threading.Condition(self._lock)
        self._thread: Any | None = None

        self._phase = _PHASE_NEW
        self._construction_state = _CONSTRUCTION_NOT_STARTED
        self._start_result = _START_NOT_ATTEMPTED
        self._gate_state = _GATE_WAITING
        self._gate_abandon_reason: str | None = None

        self._stop_requested = False
        self._permit_pending = False
        self._busy = False

        self._factory_attempted = False
        self._handle_installed = False
        self._start_call_invoked = False
        self._initialize_admitted = False
        self._initialize_succeeded = False
        self._cleanup_required = False
        self._cleanup_attempted = False
        self._cleanup_succeeded = False
        self._cleanup_error: str | None = None

        self._worker_exit_reported = False
        self._join_completed = False
        self._thread_exit_confirmed = False
        self._resource_safe = False
        self._exit_evidence: str | None = None
        self._primary_error: str | None = None

    def snapshot(self) -> _CognitionWorkerSnapshot:
        with self._condition:
            return _CognitionWorkerSnapshot(
                phase=self._phase,
                construction_state=self._construction_state,
                start_result=self._start_result,
                gate_state=self._gate_state,
                gate_abandon_reason=self._gate_abandon_reason,
                stop_requested=self._stop_requested,
                permit_pending=self._permit_pending,
                busy=self._busy,
                factory_attempted=self._factory_attempted,
                handle_installed=self._handle_installed,
                start_call_invoked=self._start_call_invoked,
                initialize_admitted=self._initialize_admitted,
                initialize_succeeded=self._initialize_succeeded,
                cleanup_required=self._cleanup_required,
                cleanup_attempted=self._cleanup_attempted,
                cleanup_succeeded=self._cleanup_succeeded,
                cleanup_error=self._cleanup_error,
                worker_exit_reported=self._worker_exit_reported,
                join_completed=self._join_completed,
                thread_exit_confirmed=self._thread_exit_confirmed,
                resource_safe=self._resource_safe,
                exit_evidence=self._exit_evidence,
                primary_error=self._primary_error,
            )

    @staticmethod
    def _exception_text(exc: BaseException) -> str:
        return f"{type(exc).__name__}: {exc}"

    def _record_cleanup_error(self, exc: BaseException) -> None:
        with self._condition:
            self._cleanup_error = self._exception_text(exc)
            self._cleanup_succeeded = False
            self._condition.notify_all()

    def _mark_startup_failure(self, exc: BaseException) -> None:
        message = self._exception_text(exc)
        with self._condition:
            if self._primary_error is None:
                self._primary_error = message
            if self._construction_state == _CONSTRUCTION_ATTEMPTING:
                self._construction_state = _CONSTRUCTION_FAILED
            if self._start_result == _START_ATTEMPTING:
                self._start_result = _START_UNCERTAIN
            if self._gate_state == _GATE_WAITING:
                self._gate_state = _GATE_ABANDONED
                self._gate_abandon_reason = "startup_failure"
            self._phase = _PHASE_FAILED
            self._permit_pending = False
            self._condition.notify_all()

    def _mark_worker_failure(self, exc: BaseException) -> None:
        message = self._exception_text(exc)
        with self._condition:
            if self._primary_error is None:
                self._primary_error = message
            self._phase = _PHASE_FAILED
            if self._gate_state == _GATE_WAITING:
                self._gate_state = _GATE_ABANDONED
                self._gate_abandon_reason = "worker_failure"
            self._permit_pending = False
            self._busy = False
            self._condition.notify_all()

    def _install_handle_locked(self, thread: Any) -> None:
        if self._handle_installed or self._thread is not None:
            raise RuntimeError("a worker thread handle is already installed")
        if (
            not callable(getattr(thread, "start", None))
            or not callable(getattr(thread, "join", None))
            or not callable(getattr(thread, "is_alive", None))
            or getattr(thread, "daemon", None) is not False
            or getattr(thread, "ident", 0) is not None
        ):
            raise RuntimeError(
                "thread factory must return an unstarted non-daemon thread"
            )
        self._thread = thread
        self._handle_installed = True

    def start(self) -> None:
        with self._condition:
            if (
                self._phase != _PHASE_NEW
                or self._construction_state != _CONSTRUCTION_NOT_STARTED
                or self._start_result != _START_NOT_ATTEMPTED
                or self._factory_attempted
                or self._handle_installed
                or self._start_call_invoked
            ):
                raise RuntimeError("a worker can only be started once")
            if self._stop_requested:
                self._gate_state = _GATE_ABANDONED
                self._gate_abandon_reason = "stop"
                self._phase = _PHASE_STOPPED
                self._resource_safe = True
                self._exit_evidence = _EXIT_NO_THREAD
                self._condition.notify_all()
                return
            self._phase = _PHASE_STARTING
            self._construction_state = _CONSTRUCTION_ATTEMPTING
            self._factory_attempted = True
            self._gate_state = _GATE_WAITING
            self._gate_abandon_reason = None
            self._condition.notify_all()

        try:
            thread = self._thread_factory(self._run)
            with self._condition:
                self._construction_state = _CONSTRUCTION_COMPLETE
                self._condition.notify_all()
            if self._test_after_factory is not None:
                self._test_after_factory()
            with self._condition:
                self._install_handle_locked(thread)
            if self._test_after_handle_install is not None:
                self._test_after_handle_install()
            with self._condition:
                self._start_call_invoked = True
                self._start_result = _START_ATTEMPTING
                self._condition.notify_all()
            if self._test_after_attempting is not None:
                self._test_after_attempting()
            thread.start()
            if self._test_after_start_return is not None:
                self._test_after_start_return()
            with self._condition:
                if self._start_result == _START_ATTEMPTING:
                    self._start_result = _START_CONFIRMED
                self._condition.notify_all()
            if self._test_before_gate_open is not None:
                self._test_before_gate_open()
            with self._condition:
                if self._gate_state == _GATE_WAITING:
                    if (
                        self._start_result == _START_CONFIRMED
                        and not self._stop_requested
                    ):
                        self._gate_state = _GATE_OPEN
                        self._gate_abandon_reason = None
                    else:
                        self._gate_state = _GATE_ABANDONED
                        self._gate_abandon_reason = (
                            "stop" if self._stop_requested else "start_abandoned"
                        )
                self._condition.notify_all()
        except Exception as exc:
            self._mark_startup_failure(exc)
        except BaseException as exc:
            self._mark_startup_failure(exc)
            raise

    def _wait_for_initialize_admission(self) -> bool:
        if self._test_before_gate_admission is not None:
            self._test_before_gate_admission()
        deadline = time.monotonic() + self._gate_timeout
        admitted = False
        with self._condition:
            while True:
                if self._gate_state == _GATE_OPEN:
                    if (
                        self._stop_requested
                        or self._phase in (_PHASE_FAILED, _PHASE_STOPPED)
                        or self._start_result != _START_CONFIRMED
                    ):
                        return False
                    self._initialize_admitted = True
                    admitted = True
                    self._condition.notify_all()
                    break
                if self._gate_state == _GATE_ABANDONED:
                    return False
                if self._stop_requested:
                    if self._gate_state == _GATE_WAITING:
                        self._gate_state = _GATE_ABANDONED
                        self._gate_abandon_reason = "stop"
                    self._condition.notify_all()
                    return False
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    if self._gate_state == _GATE_WAITING:
                        self._gate_state = _GATE_ABANDONED
                        self._gate_abandon_reason = "timeout"
                    self._condition.notify_all()
                    return False
                self._condition.wait(remaining)
        if admitted and self._test_after_gate_admission is not None:
            self._test_after_gate_admission()
        return admitted

    def _work_loop(self) -> None:
        while True:
            with self._condition:
                while (
                    self._phase == _PHASE_RUNNING
                    and not self._stop_requested
                    and not self._permit_pending
                    and not self._busy
                ):
                    self._condition.wait()
                if (
                    self._stop_requested
                    or self._phase in (_PHASE_STOPPING, _PHASE_FAILED, _PHASE_STOPPED)
                ):
                    return
                if self._phase != _PHASE_RUNNING or self._busy:
                    return
                if not self._permit_pending:
                    continue
                self._permit_pending = False
                self._busy = True
            try:
                if self._test_after_permit_consumed is not None:
                    self._test_after_permit_consumed()
                self._runtime.tick_once()
            except Exception as exc:
                self._mark_worker_failure(exc)
                return
            except BaseException as exc:
                self._mark_worker_failure(exc)
                raise
            with self._condition:
                self._busy = False
                if self._stop_requested or self._phase != _PHASE_RUNNING:
                    self._condition.notify_all()
                    return
                self._condition.notify_all()

    def _run(self) -> None:
        work_base_error: BaseException | None = None
        try:
            if not self._wait_for_initialize_admission():
                return
            with self._condition:
                self._cleanup_required = True
                self._condition.notify_all()
            self._runtime.initialize()
            with self._condition:
                self._initialize_succeeded = True
                if self._stop_requested or self._phase in (
                    _PHASE_STOPPING,
                    _PHASE_FAILED,
                    _PHASE_STOPPED,
                ):
                    if self._phase == _PHASE_STARTING:
                        self._phase = _PHASE_STOPPING
                    self._condition.notify_all()
                    return
                if self._phase == _PHASE_STARTING:
                    self._phase = _PHASE_RUNNING
                self._condition.notify_all()
            if self._test_after_initialize_success is not None:
                self._test_after_initialize_success()
            self._work_loop()
        except Exception as exc:
            self._mark_worker_failure(exc)
        except BaseException as exc:
            self._mark_worker_failure(exc)
            work_base_error = exc
            raise
        finally:
            cleanup_to_raise: BaseException | None = None
            if self._cleanup_required:
                with self._condition:
                    self._cleanup_attempted = True
                    self._condition.notify_all()
                try:
                    self._runtime.close()
                except Exception as cleanup:
                    self._record_cleanup_error(cleanup)
                except BaseException as cleanup:
                    self._record_cleanup_error(cleanup)
                    cleanup_to_raise = cleanup
                else:
                    with self._condition:
                        self._cleanup_succeeded = True
                        self._cleanup_error = None
                        self._condition.notify_all()
            with self._condition:
                self._worker_exit_reported = True
                self._condition.notify_all()
            if work_base_error is None and cleanup_to_raise is not None:
                raise cleanup_to_raise

    def try_issue_tick(self) -> bool:
        with self._condition:
            if (
                self._phase != _PHASE_RUNNING
                or self._gate_state != _GATE_OPEN
                or self._stop_requested
                or self._permit_pending
                or self._busy
            ):
                return False
            self._permit_pending = True
            self._condition.notify_all()
            return True

    def request_stop(self) -> None:
        with self._condition:
            if self._phase in (_PHASE_STOPPED, _PHASE_FAILED):
                self._stop_requested = True
                self._permit_pending = False
                self._condition.notify_all()
                return
            self._stop_requested = True
            self._permit_pending = False
            if self._phase == _PHASE_NEW:
                if (
                    self._construction_state == _CONSTRUCTION_NOT_STARTED
                    and not self._factory_attempted
                    and self._start_result == _START_NOT_ATTEMPTED
                    and not self._handle_installed
                    and not self._start_call_invoked
                ):
                    self._gate_state = _GATE_ABANDONED
                    self._gate_abandon_reason = "stop"
                    self._phase = _PHASE_STOPPED
                    self._resource_safe = True
                    self._exit_evidence = _EXIT_NO_THREAD
                else:
                    self._phase = _PHASE_STOPPING
            else:
                self._phase = _PHASE_STOPPING
            if self._gate_state == _GATE_WAITING:
                self._gate_state = _GATE_ABANDONED
                self._gate_abandon_reason = "stop"
            self._condition.notify_all()

    def join(self, timeout: float | None = None) -> bool:
        if (
            timeout is None
            or isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout < 0
        ):
            raise ValueError("join timeout must be a finite non-negative number")
        with self._condition:
            if self._exit_evidence == _EXIT_NO_THREAD:
                return True
            if self._thread_exit_confirmed:
                return True
            thread = self._thread
            if thread is None or not self._start_call_invoked:
                return False

        thread.join(timeout)
        with self._condition:
            self._join_completed = True
            self._condition.notify_all()
        if self._test_after_join_return is not None:
            self._test_after_join_return()
        alive = thread.is_alive()
        if alive:
            return False
        with self._condition:
            self._thread_exit_confirmed = True
            self._resource_safe = (
                self._thread_exit_confirmed
                and (
                    (
                        not self._cleanup_required
                        and not self._cleanup_attempted
                    )
                    or (
                        self._cleanup_required
                        and self._cleanup_attempted
                        and self._cleanup_succeeded
                    )
                )
            )
            self._exit_evidence = _EXIT_THREAD_EXITED
            if self._phase in (_PHASE_STARTING, _PHASE_STOPPING, _PHASE_RUNNING):
                self._phase = _PHASE_STOPPED
            self._condition.notify_all()
        return True

    def is_alive(self) -> bool:
        with self._condition:
            thread = self._thread
        if thread is None:
            return False
        return bool(thread.is_alive())


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _is_transient_heartbeat_error(exc: BaseException) -> bool:
    """Return True only for explicit SQLite busy/locked lock conflicts."""
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    code = getattr(exc, "sqlite_errorcode", None)
    if code is None:
        return False
    try:
        primary_code = int(code) & 0xFF
    except (TypeError, ValueError):
        return False
    return primary_code in (5, 6)


def _read_stop_phase(
    store: SQLiteStore,
    run_id: str,
) -> RuntimeStopRequest | None:
    """Read or reject one request; return the request view for the next phase."""
    view = store.get_runtime_stop_request(run_id)
    if view is None:
        return None
    if view.payload_unreadable:
        raise RuntimeStopRequestConflict("stop request payload is unreadable")
    if view.content_error is not None:
        if view.state == "rejected":
            return store.reject_runtime_stop(run_id)
        if view.state == "conflict":
            return store.reject_runtime_stop(run_id)
        raise RuntimeStopRequestConflict(
            "stop request content conflict: " + ", ".join(view.conflict_reasons)
        )
    if view.state == "conflict":
        raise RuntimeStopRequestConflict(
            "stop request lifecycle conflict: " + ", ".join(view.conflict_reasons)
        )
    if view.state == "submitted":
        return store.mark_runtime_stop_read(run_id)
    return view


def _complete_runtime_stop(
    store: SQLiteStore,
    run_id: str,
    failure_limit: int = DEFAULT_STOP_FAILURE_LIMIT,
) -> RuntimeInstance:
    failure_count = 0
    while True:
        try:
            return store.complete_runtime_stop(run_id)
        except Exception as exc:
            if not _is_transient_heartbeat_error(exc):
                raise
            failure_count += 1
            if failure_count >= failure_limit:
                raise RuntimeStopError(
                    f"stop completion failed {failure_count} consecutive times: {exc}"
                ) from exc
            print(
                f"Stop completion temporarily failed "
                f"({failure_count}/{failure_limit}): {exc}",
                file=sys.stderr,
            )


def _maintain_runtime(
    store: SQLiteStore,
    run_id: str,
    heartbeat_interval: float,
    stop_check_interval: float = DEFAULT_STOP_CHECK_INTERVAL_SECONDS,
    heartbeat_failure_limit: int = DEFAULT_HEARTBEAT_FAILURE_LIMIT,
    stop_failure_limit: int = DEFAULT_STOP_FAILURE_LIMIT,
) -> str | None:
    """Maintain one running instance until it accepts a stop request.

    Heartbeat and stop-request phases have independent consecutive-failure
    counters. Stop order is established only by explicit Event types and
    caused_by_event_id relationships, never by rowid, occurred_at or UUID.
    """
    heartbeat_failures = 0
    read_failures = 0
    accept_failures = 0
    wait_event = threading.Event()
    next_heartbeat = time.monotonic() + heartbeat_interval
    next_stop = time.monotonic()

    while True:
        if time.monotonic() >= next_stop:
            next_stop = time.monotonic() + stop_check_interval
            try:
                view = _read_stop_phase(store, run_id)
            except Exception as exc:
                if not _is_transient_heartbeat_error(exc):
                    raise
                read_failures += 1
                if read_failures >= stop_failure_limit:
                    raise RuntimeStopError(
                        f"stop request read failed {read_failures} consecutive times: {exc}"
                    ) from exc
                print(
                    f"Stop request read temporarily failed "
                    f"({read_failures}/{stop_failure_limit}): {exc}",
                    file=sys.stderr,
                )
            else:
                read_failures = 0
                if view is None or view.state == "rejected":
                    accept_failures = 0
                elif view.state == "accepted":
                    return view.request_id
                elif view.state == "read":
                    try:
                        accepted = store.accept_runtime_stop(run_id)
                    except Exception as exc:
                        if not _is_transient_heartbeat_error(exc):
                            raise
                        accept_failures += 1
                        if accept_failures >= stop_failure_limit:
                            raise RuntimeStopError(
                                "stop request acceptance failed "
                                f"{accept_failures} consecutive times: {exc}"
                            ) from exc
                        print(
                            f"Stop request acceptance temporarily failed "
                            f"({accept_failures}/{stop_failure_limit}): {exc}",
                            file=sys.stderr,
                        )
                    else:
                        if accepted.state != "accepted":
                            raise RuntimeStopError(
                                f"stop request entered unexpected state: {accepted.state}"
                            )
                        return accepted.request_id
                else:
                    raise RuntimeStopError(
                        f"stop request entered unexpected state: {view.state}"
                    )

        if time.monotonic() >= next_heartbeat:
            next_heartbeat = time.monotonic() + heartbeat_interval
            try:
                store.update_runtime_heartbeat(run_id, _utc_now())
            except Exception as exc:
                if not _is_transient_heartbeat_error(exc):
                    raise
                heartbeat_failures += 1
                if heartbeat_failures >= heartbeat_failure_limit:
                    raise RuntimeHeartbeatError(
                        f"heartbeat failed {heartbeat_failures} consecutive times: {exc}"
                    ) from exc
                print(
                    f"Heartbeat temporarily failed "
                    f"({heartbeat_failures}/{heartbeat_failure_limit}): {exc}",
                    file=sys.stderr,
                )
            else:
                heartbeat_failures = 0

        now = time.monotonic()
        remaining = min(next_stop, next_heartbeat) - now
        wait_event.wait(min(0.5, max(0.0, remaining)))


def run(
    process_id: str,
    *,
    db_path: str | Path | None = None,
    lock_path: str | Path | None = None,
    heartbeat_interval_seconds: float | None = None,
    stop_check_interval_seconds: float | None = None,
    stop_failure_limit: int | None = None,
) -> int:
    """Acquire the lock, validate V2, create the instance, and maintain it.

    The path and interval arguments exist for isolated process tests. The
    public entry point always uses the project defaults.
    """
    database = Path(db_path) if db_path is not None else DEFAULT_DB_PATH
    lock_file = Path(lock_path) if lock_path is not None else DEFAULT_RUNTIME_LOCK_PATH
    heartbeat_interval = (
        DEFAULT_HEARTBEAT_INTERVAL_SECONDS
        if heartbeat_interval_seconds is None
        else float(heartbeat_interval_seconds)
    )
    stop_interval = (
        DEFAULT_STOP_CHECK_INTERVAL_SECONDS
        if stop_check_interval_seconds is None
        else float(stop_check_interval_seconds)
    )
    stop_limit = (
        DEFAULT_STOP_FAILURE_LIMIT
        if stop_failure_limit is None
        else int(stop_failure_limit)
    )
    if heartbeat_interval <= 0:
        raise ValueError("heartbeat_interval_seconds must be positive")
    if stop_interval <= 0:
        raise ValueError("stop_check_interval_seconds must be positive")
    if stop_limit < 1:
        raise ValueError("stop_failure_limit must be at least 1")
    lock = RuntimeFileLock(lock_file)

    try:
        lock.acquire()
    except RuntimeLockError as exc:
        print(f"Node runtime lock unavailable: {exc}", file=sys.stderr)
        return 1

    store: SQLiteStore | None = None
    runtime_instance: RuntimeInstance | None = None
    normal_exit = False
    stop_request_id: str | None = None
    exit_code = 1
    try:
        store = SQLiteStore(database)
        store.open_existing()
        process = store.get_process(process_id)
        if process is None:
            print(f"Process not found: {process_id}", file=sys.stderr)
            return 1
        runtime_instance = store.start_runtime_instance(process.id, os.getpid())
        print(f"Runtime instance started: {runtime_instance.run_id}")
        print(f"Process: {runtime_instance.process_id}")
        print(f"PID: {runtime_instance.pid}")
        sys.stdout.flush()
        stop_request_id = _maintain_runtime(
            store,
            runtime_instance.run_id,
            heartbeat_interval,
            stop_interval,
            stop_failure_limit=stop_limit,
        )
        if stop_request_id is None:
            raise RuntimeStopError("runtime loop exited without an accepted stop request")
        stopped = _complete_runtime_stop(
            store,
            runtime_instance.run_id,
            failure_limit=stop_limit,
        )
        print(f"Runtime instance stopped: {stopped.run_id}")
        sys.stdout.flush()
        exit_code = 0
    except KeyboardInterrupt:
        if runtime_instance is None:
            print(
                "Node runtime interrupted before a runtime instance was created.",
                file=sys.stderr,
            )
            exit_code = 1
        else:
            normal_exit = True
            exit_code = 0
    except ProcessTerminatedError as exc:
        print(f"Node runtime startup refused: {exc}", file=sys.stderr)
        exit_code = 1
    except RuntimeStopError as exc:
        print(f"Node runtime failed: {exc}", file=sys.stderr)
        exit_code = 1
    except (StorageError, sqlite3.Error, OSError) as exc:
        print(f"Node runtime failed: {exc}", file=sys.stderr)
        exit_code = 1
    except Exception as exc:
        print(f"Node runtime failed: {exc}", file=sys.stderr)
        exit_code = 1
    finally:
        if normal_exit and runtime_instance is not None and store is not None:
            try:
                current = store.get_runtime_instance(runtime_instance.run_id)
                request_view = store.get_runtime_stop_request(runtime_instance.run_id)
                completed = (
                    current is not None
                    and current.state == "stopped"
                    and current.stop_reason == "stop_requested"
                    and request_view is not None
                    and request_view.completed_event_id is not None
                )
                if completed:
                    print(
                        "Runtime instance already stopped by stop request: "
                        f"{runtime_instance.run_id}"
                    )
                    sys.stdout.flush()
                    exit_code = 0
                else:
                    stopped = store.finish_runtime_instance(
                        runtime_instance.run_id,
                        "stopped",
                        "normal_exit",
                    )
                    print(f"Runtime instance stopped: {stopped.run_id}")
                    sys.stdout.flush()
            except Exception as exc:
                print(
                    f"Failed to mark runtime instance stopped: {exc}",
                    file=sys.stderr,
                )
                exit_code = 1
        if store is not None:
            try:
                store.close()
            except Exception as exc:
                print(f"Failed to close database: {exc}", file=sys.stderr)
                exit_code = 1
        try:
            lock.release()
        except Exception as exc:
            print(f"Failed to release runtime lock: {exc}", file=sys.stderr)
            exit_code = 1
    return exit_code


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m seednode.node_runtime",
        description=(
            "Seed Node runtime entry: Windows file lock, V2 validation, "
            "runtime-instance maintenance, heartbeat and safe stop processing."
        ),
    )
    parser.add_argument("--process-id", required=True, help="existing Process ID")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return run(args.process_id)


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "RuntimeFileLock",
    "RuntimeHeartbeatError",
    "RuntimeLockError",
    "RuntimeStopError",
    "build_parser",
    "main",
    "run",
]
