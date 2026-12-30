"""Task B runtime adapter for recover-gated cognition initialization."""

from __future__ import annotations

import threading
from pathlib import Path

from seednode.cognition_service import (
    CognitionChainConflict,
    CognitionRecoveryView,
    CognitionService,
    select_cognition_mechanism,
)
from seednode.storage.sqlite import SQLiteStore


class CognitionRuntime:
    """Own one worker-thread Store and Service behind the Task A protocol."""

    def __init__(
        self,
        database: str | Path,
        process_id: str,
        run_id: str,
    ) -> None:
        self.database = database
        self.process_id = process_id
        self.run_id = run_id
        self.store: SQLiteStore | None = None
        self.service: CognitionService | None = None
        self.recovery_view: CognitionRecoveryView | None = None
        self.chain_conflicts: tuple[CognitionChainConflict, ...] = ()
        self.memory_status_anomalies: tuple[str, ...] = ()
        self.store_opened = False
        self.store_closed = False
        self.cleanup_error: BaseException | None = None
        self.initialized = False
        self._store_thread: int | None = None

    def initialize(self) -> None:
        """Open a worker Store, recover, and block on any chain conflict."""

        if self.initialized:
            return
        if self.store_opened:
            raise RuntimeError("CognitionRuntime already has an opened Store")

        self.store = None
        self.service = None
        self.recovery_view = None
        self.chain_conflicts = ()
        self.memory_status_anomalies = ()
        self.store_opened = False
        self.store_closed = False
        self.cleanup_error = None
        self._store_thread = None

        store = SQLiteStore(self.database)
        self.store = store
        # Failure here is the Store's own cleanup boundary.  The frozen Task B
        # design intentionally preserves that boundary and does not claim that
        # the Adapter closed a Store it never successfully opened.
        store.open_existing()
        self.store_opened = True
        self._store_thread = threading.get_ident()

        try:
            mechanism = select_cognition_mechanism(store, self.process_id)
            if mechanism is None:
                raise RuntimeError(
                    f"no unique active cognition mechanism for process "
                    f"{self.process_id!r}"
                )

            service = CognitionService(
                store,
                self.process_id,
                self.run_id,
                mechanism.id,
            )
            self.service = service

            view = service.recover()
            self.recovery_view = view
            self.chain_conflicts = view.chain_conflicts
            self.memory_status_anomalies = view.memory_status_anomalies

            if view.chain_conflicts:
                first = view.chain_conflicts[0]
                raise RuntimeError(
                    "cognition recovery found blocking chain conflicts "
                    f"({len(view.chain_conflicts)}): {first}"
                )

            self.initialized = True
        except BaseException as exc:
            self._close_store_after_initialize_failure(exc)
            raise

    def tick_once(self) -> bool:
        """Delegate one tick to the Service created during initialize()."""

        if not self.initialized or self.service is None:
            raise RuntimeError("CognitionRuntime is not initialized")
        if self.store_closed:
            raise RuntimeError("CognitionRuntime is closed")
        return self.service.tick()

    def close(self) -> None:
        """Close the worker Store in its owning thread.

        Task D owns the call site on the successful stop path.  Task B exposes
        the interface and preserves the Adapter's lifecycle flags.
        """

        if (
            self.store is None
            or not self.store_opened
            or self.store_closed
        ):
            return
        if self._store_thread != threading.get_ident():
            raise RuntimeError(
                "CognitionRuntime Store must be closed in the thread that "
                "opened it"
            )
        try:
            self.store.close()
        except BaseException as exc:
            self.cleanup_error = exc
            self.store_closed = False
            raise
        self.store_closed = True

    def _close_store_after_initialize_failure(
        self,
        primary: BaseException,
    ) -> None:
        if not self.store_opened or self.store is None:
            return
        try:
            self.store.close()
        except BaseException as cleanup:
            self.cleanup_error = cleanup
            self.store_closed = False
            try:
                primary.add_note(
                    "CognitionRuntime Store close also failed during "
                    f"initialization cleanup: {type(cleanup).__name__}: "
                    f"{cleanup}"
                )
            except BaseException:
                pass
        else:
            self.store_closed = True


__all__ = ["CognitionRuntime"]
