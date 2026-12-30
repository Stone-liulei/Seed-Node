"""First-generation CognitionService.

The service turns a pending Input into an Observation, invokes one selected
CognitionProcessor, validates the Representation, and persists the result as
two cognition Events plus one cognition Memory.  It does not own the Runtime
loop, a lock, or a second process.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import time
from collections import defaultdict
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from types import MappingProxyType
from typing import Any, Final

from .cognition import (
    COGNITION_INPUT_OBSERVED_EVENT_TYPE,
    COGNITION_MECHANISM_KIND,
    COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
    COGNITION_PROCESSOR_SCHEMA_VERSION,
    COGNITION_REPRESENTATION_FORMED_EVENT_TYPE,
    COGNITION_REPRESENTATION_MEMORY_KIND,
    COGNITION_RESULT_SCHEMA_VERSION,
    COGNITION_SCHEMA_VERSION,
    UNDERSTANDING_STATUS_NOT_ATTEMPTED,
    CognitionContractError,
    CognitionProcessor,
    InputContent,
    InputSnapshot,
    MechanismSnapshot,
    Observation,
    ProcessorIdentity,
    Representation,
    canonical_json,
    sha256_digest,
    validate_processor_input,
    validate_representation,
)
from .domain import Event, Input, Mechanism, Memory
from .local_minimal_processor import LocalMinimalProcessor
from .storage import SQLiteStore, StorageError
from .storage.sqlite import (
    StorageCommitOutcomeUnknownError,
    StorageConnectionError,
)


_COGNITION_SOURCE_TYPE: Final[str] = "node_runtime"
_REPRESENTATION_EVENT_PAYLOAD_KEYS: Final[frozenset[str]] = frozenset(
    {
        "schema",
        "representation_schema",
        "memory_kind",
        "result_digest",
        "processor",
    }
)
_SUPPORTED_PROCESSOR_CONFIG_KEYS: Final[frozenset[str]] = frozenset(
    {
        "processor",
        "processor_schema",
        "result_schema",
    }
)
_RETRY_DELAYS: Final[tuple[float, ...]] = (1.0, 2.0, 4.0, 8.0)
_MAX_ATTEMPTS: Final[int] = 5

ProcessorFactory = Callable[[Mechanism, ProcessorIdentity], CognitionProcessor]


class CognitionServiceError(Exception):
    """Raised when CognitionService cannot be constructed or trusted."""


class _MechanismInvalid(CognitionServiceError):
    pass


class _InputFailure(CognitionServiceError):
    pass


class _ProcessorImplementationError(CognitionServiceError):
    pass


class _ChainConflict(CognitionServiceError):
    pass


class _ProcessInactive(CognitionServiceError):
    pass


class _ClockError(CognitionServiceError):
    pass


class _RecoveryConflict(Exception):
    pass


@dataclass(frozen=True)
class CognitionChainConflict:
    """One read-only chain integrity finding from recover()."""

    input_id: str | None
    reason: str

    def __str__(self) -> str:
        prefix = self.input_id if self.input_id is not None else "<global>"
        return f"{prefix}: {self.reason}"


@dataclass(frozen=True)
class RecoveredCognitionResult:
    """One complete existing cognition chain returned by recover()."""

    input_id: str
    observation_event_id: str
    representation_event_id: str
    memory: Memory
    representation: Representation

    @property
    def memory_id(self) -> str:
        return self.memory.id

    @property
    def processor_identity(self) -> ProcessorIdentity:
        return self.representation.processor


@dataclass(frozen=True)
class CognitionRecoveryView:
    """Read-only view of existing cognition chains and pending Inputs."""

    results: tuple[RecoveredCognitionResult, ...]
    unprocessed_input_ids: tuple[str, ...]
    chain_conflicts: tuple[CognitionChainConflict, ...]
    memory_status_anomalies: tuple[str, ...]

    @property
    def conflicting_input_ids(self) -> tuple[str, ...]:
        found: list[str] = []
        seen: set[str] = set()
        for conflict in self.chain_conflicts:
            if conflict.input_id is None or conflict.input_id in seen:
                continue
            seen.add(conflict.input_id)
            found.append(conflict.input_id)
        return tuple(found)


def _require_non_empty(value: str, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise CognitionServiceError(f"{name} must be a non-empty string")
    return value


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _validate_utc_wall_clock(value: Any) -> datetime:
    if not isinstance(value, datetime):
        raise CognitionServiceError("wall_clock must return a datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise CognitionServiceError("wall_clock must return a timezone-aware datetime")
    if value.utcoffset() != timedelta(0):
        raise CognitionServiceError("wall_clock must return UTC time")
    return value


def _validate_monotonic_value(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise CognitionServiceError("monotonic_clock must return a number")
    return float(value)


def _format_utc_datetime(value: datetime) -> str:
    if not isinstance(value, datetime):
        raise ValueError("timestamp must be a datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp must be timezone-aware")
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _sha256_text(value: str) -> str:
    return "sha256:" + hashlib.sha256(value.encode("utf-8")).hexdigest()


def _validate_supported_mechanism_config(mechanism: Mechanism) -> Mapping[str, Any]:
    if not isinstance(mechanism, Mechanism):
        raise CognitionServiceError("mechanism must be a Mechanism")
    if mechanism.kind != COGNITION_MECHANISM_KIND:
        raise CognitionServiceError(
            f"mechanism kind must be {COGNITION_MECHANISM_KIND}"
        )
    if not isinstance(mechanism.name, str) or not mechanism.name.strip():
        raise CognitionServiceError("mechanism name is required")
    if not isinstance(mechanism.version, str) or not mechanism.version.strip():
        raise CognitionServiceError("mechanism version is required")
    config = mechanism.config
    if not isinstance(config, Mapping):
        raise CognitionServiceError("mechanism config must be a JSON object")
    if set(config) != _SUPPORTED_PROCESSOR_CONFIG_KEYS:
        raise CognitionServiceError(
            "mechanism config must contain exactly processor, processor_schema and result_schema"
        )
    if config["processor"] != COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL:
        raise CognitionServiceError(
            f"unsupported processor kind: {config['processor']!r}"
        )
    for key, expected in (
        ("processor_schema", COGNITION_PROCESSOR_SCHEMA_VERSION),
        ("result_schema", COGNITION_RESULT_SCHEMA_VERSION),
    ):
        value = config[key]
        if isinstance(value, bool) or not isinstance(value, int) or value != expected:
            raise CognitionServiceError(
                f"unsupported {key}: {value!r}"
            )
    return config


def _identity_from_mechanism(mechanism: Mechanism) -> ProcessorIdentity:
    config = _validate_supported_mechanism_config(mechanism)
    return ProcessorIdentity(
        mechanism_id=mechanism.id,
        name=mechanism.name,
        version=mechanism.version,
        processor_kind=config["processor"],
        processor_schema=config["processor_schema"],
        result_schema=config["result_schema"],
        config_digest=sha256_digest(mechanism.config),
    )


def _mechanism_snapshot(
    mechanism: Mechanism,
    identity: ProcessorIdentity,
) -> MechanismSnapshot:
    return MechanismSnapshot(
        mechanism_id=mechanism.id,
        kind=mechanism.kind,
        status=mechanism.status,
        version=mechanism.version,
        config_digest=identity.config_digest,
        processor_identity=identity,
    )


def _validate_observation_and_content(
    observation: Observation,
    input_content: InputContent,
) -> None:
    validate_processor_input(observation, input_content)
    try:
        parsed = json.loads(input_content.payload_json)
    except (TypeError, ValueError) as exc:
        raise CognitionContractError(
            f"payload_json: cannot parse JSON: {exc}"
        ) from exc
    if not isinstance(parsed, Mapping):
        raise CognitionContractError(
            "payload_json: top-level JSON value must be an object"
        )
    expected_shape = {
        "top_level_type": "object",
        "field_count": len(parsed),
    }
    if dict(observation.input_shape) != expected_shape:
        raise CognitionContractError(
            "input_shape: does not match the parsed input object"
        )


def select_cognition_mechanism(
    store: SQLiteStore,
    process_id: str,
) -> Mechanism | None:
    """Return the unique active cognition Mechanism, or None when ambiguous."""

    process = store.get_process(process_id)
    if process is None or process.lifecycle_state != "active":
        return None
    active = [
        mechanism
        for mechanism in store.list_mechanisms(process_id)
        if mechanism.kind == COGNITION_MECHANISM_KIND
        and mechanism.status == "active"
    ]
    if len(active) != 1:
        return None
    return active[0]


def build_cognition_processor(
    mechanism: Mechanism,
    identity: ProcessorIdentity,
) -> CognitionProcessor:
    """Construct the supported processor and bind it to the real identity."""

    if not isinstance(identity, ProcessorIdentity):
        raise CognitionServiceError("identity must be a ProcessorIdentity")
    _validate_supported_mechanism_config(mechanism)
    expected_identity = _identity_from_mechanism(mechanism)
    if identity != expected_identity:
        raise CognitionServiceError(
            "processor identity does not match the selected mechanism"
        )
    processor = LocalMinimalProcessor(identity=identity)
    if not isinstance(processor, CognitionProcessor):
        raise CognitionServiceError("constructed processor does not satisfy CognitionProcessor")
    if processor.identity != identity:
        raise CognitionServiceError("constructed processor identity is not bound")
    return processor


class CognitionService:
    """A single-process, deterministic first-generation cognition service."""

    def __init__(
        self,
        store: SQLiteStore,
        process_id: str,
        run_id: str,
        mechanism_id: str,
        monotonic_clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], datetime] = _utc_now,
        processor_factory: ProcessorFactory | None = None,
    ) -> None:
        _require_non_empty(process_id, "process_id")
        _require_non_empty(run_id, "run_id")
        _require_non_empty(mechanism_id, "mechanism_id")
        if not callable(monotonic_clock) or not callable(wall_clock):
            raise CognitionServiceError("clocks must be callable")

        try:
            _validate_monotonic_value(monotonic_clock())
            _validate_utc_wall_clock(wall_clock())
        except CognitionServiceError:
            raise
        except Exception as exc:
            raise CognitionServiceError(f"invalid clock: {exc}") from exc

        if processor_factory is not None and not callable(processor_factory):
            raise CognitionServiceError("processor_factory must be callable")

        self._store = store
        self._process_id = process_id
        self._run_id = run_id
        self._mechanism_id = mechanism_id
        self._monotonic_clock = monotonic_clock
        self._wall_clock = wall_clock
        self._processor_factory = (
            build_cognition_processor
            if processor_factory is None
            else processor_factory
        )

        self._disabled = False
        self._disabled_reason: str | None = None
        self._input_attempts: dict[str, int] = {}
        self._input_next_attempt_at: dict[str, float] = {}
        self._input_exhausted: set[str] = set()
        self._database_failure_count = 0
        self._database_next_attempt_at = 0.0

        try:
            process = store.get_process(process_id)
            if process is None:
                raise CognitionServiceError("process not found")
            if process.lifecycle_state != "active":
                raise CognitionServiceError("process is not active")
            active = [
                mechanism
                for mechanism in store.list_mechanisms(process_id)
                if mechanism.kind == COGNITION_MECHANISM_KIND
                and mechanism.status == "active"
            ]
            if len(active) != 1:
                raise CognitionServiceError(
                    "exactly one active cognition process mechanism is required"
                )
            mechanism = active[0]
            if mechanism.id != mechanism_id:
                raise CognitionServiceError(
                    "mechanism_id does not match the selected active mechanism"
                )
            _validate_supported_mechanism_config(mechanism)
            identity = _identity_from_mechanism(mechanism)
            snapshot = _mechanism_snapshot(mechanism, identity)
            processor = self._processor_factory(mechanism, identity)
            if not isinstance(processor, CognitionProcessor):
                raise CognitionServiceError(
                    "processor does not satisfy CognitionProcessor"
                )
            if processor.identity != identity:
                raise CognitionServiceError(
                    "processor identity does not match the selected mechanism"
                )
        except CognitionServiceError:
            raise
        except (CognitionContractError, ValueError, TypeError) as exc:
            raise CognitionServiceError(f"invalid mechanism configuration: {exc}") from exc
        except Exception as exc:
            raise CognitionServiceError(f"processor construction failed: {exc}") from exc

        self._selected_identity = identity
        self._selected_mechanism_snapshot = snapshot
        self._processor = processor

    @property
    def process_id(self) -> str:
        return self._process_id

    @property
    def run_id(self) -> str:
        return self._run_id

    @property
    def mechanism_id(self) -> str:
        return self._mechanism_id

    @property
    def identity(self) -> ProcessorIdentity:
        return self._selected_identity

    @property
    def processor_identity(self) -> ProcessorIdentity:
        return self._selected_identity

    @property
    def disabled(self) -> bool:
        return self._disabled

    @property
    def disabled_reason(self) -> str | None:
        return self._disabled_reason

    @property
    def input_attempts(self) -> Mapping[str, int]:
        return MappingProxyType(dict(self._input_attempts))

    @property
    def database_failure_count(self) -> int:
        return self._database_failure_count

    def tick(self) -> bool:
        """Attempt to process at most one pending Input."""

        if self._disabled:
            return False
        if getattr(self._store, "connection_invalid", False):
            reason = getattr(self._store, "connection_invalid_reason", None)
            self._disable(f"storage connection invalid: {reason or 'unknown reason'}")
            return False
        try:
            now = _validate_monotonic_value(self._monotonic_clock())
        except Exception as exc:
            self._disable(f"monotonic clock invalid: {exc}")
            return False
        if now < self._database_next_attempt_at:
            return False

        try:
            process = self._store.get_process(self._process_id)
        except StorageConnectionError as exc:
            self._disable(f"storage connection invalid: {exc}")
            return False
        except StorageCommitOutcomeUnknownError as exc:
            self._disable(f"commit outcome unknown: {exc}")
            return False
        except (StorageError, sqlite3.Error) as exc:
            self._record_database_failure(exc)
            return False
        if process is None or process.lifecycle_state != "active":
            self._reset_database_failures()
            return False

        try:
            mechanism = self._current_mechanism()
            self._verify_current_mechanism(mechanism)
            pending = self._store.list_pending_cognition_inputs(
                self._process_id,
                self._run_id,
            )
            if not pending:
                self._reset_database_failures()
                return False
            events = self._store.list_events(self._process_id)
        except _MechanismInvalid as exc:
            self._disable(f"mechanism invalid: {exc}")
            return False
        except _ProcessorImplementationError as exc:
            self._disable(f"processor implementation error: {exc}")
            return False
        except StorageConnectionError as exc:
            self._disable(f"storage connection invalid: {exc}")
            return False
        except StorageCommitOutcomeUnknownError as exc:
            self._disable(f"commit outcome unknown: {exc}")
            return False
        except (StorageError, sqlite3.Error) as exc:
            self._record_database_failure(exc)
            return False

        selected: Input | None = None
        for candidate in pending:
            if not self._input_is_eligible(candidate.id, now):
                continue
            if not self._input_chain_is_pending(events, candidate.id):
                continue
            selected = candidate
            break
        if selected is None:
            self._reset_database_failures()
            return False

        try:
            input_content, input_snapshot, observation = self._build_input_objects(
                selected,
                mechanism,
            )
        except _ClockError as exc:
            self._disable(f"clock invalid: {exc}")
            return False
        except (_InputFailure, CognitionContractError, ValueError, TypeError) as exc:
            self._record_input_failure(selected.id)
            self._reset_database_failures()
            return False

        try:
            representation = self._processor.represent(observation, input_content)
        except Exception as exc:
            self._disable(f"processor implementation error: {exc}")
            return False

        try:
            self._validate_representation(representation, observation)
        except Exception as exc:
            self._disable(f"processor implementation error: {exc}")
            return False

        try:
            self._commit_result(
                input_record=selected,
                input_snapshot=input_snapshot,
                observation=observation,
                representation=representation,
            )
        except _ProcessInactive:
            self._reset_database_failures()
            return False
        except _MechanismInvalid as exc:
            self._disable(f"mechanism invalid: {exc}")
            return False
        except _ProcessorImplementationError as exc:
            self._disable(f"processor implementation error: {exc}")
            return False
        except _InputFailure:
            self._record_input_failure(selected.id)
            self._reset_database_failures()
            return False
        except _ChainConflict:
            self._reset_database_failures()
            return False
        except StorageConnectionError as exc:
            self._disable(f"storage connection invalid: {exc}")
            return False
        except StorageCommitOutcomeUnknownError as exc:
            self._disable(f"commit outcome unknown: {exc}")
            return False
        except (StorageError, sqlite3.Error) as exc:
            self._record_database_failure(exc)
            return False

        self._reset_database_failures()
        self._clear_input_failure(selected.id)
        return True

    def recover(self) -> CognitionRecoveryView:
        """Return a read-only view of existing chains and pending Inputs."""

        inputs = self._store.list_inputs(self._process_id)
        events = self._store.list_events(self._process_id)
        memories = self._store.list_memories(self._process_id)
        mechanisms = self._store.list_mechanisms(self._process_id)
        pending = self._store.list_pending_cognition_inputs(
            self._process_id,
            self._run_id,
        )

        input_by_id = {item.id: item for item in inputs}
        mechanism_by_id = {item.id: item for item in mechanisms}
        conflicts: list[CognitionChainConflict] = []
        observations_by_input: dict[str, list[Event]] = defaultdict(list)
        representations_by_input: dict[str, list[Event]] = defaultdict(list)
        representations_by_id: dict[str, Event] = {}
        memories_by_source: dict[str, list[Memory]] = defaultdict(list)

        for event in events:
            if event.type == COGNITION_INPUT_OBSERVED_EVENT_TYPE:
                if event.input_id is None or event.input_id not in input_by_id:
                    conflicts.append(
                        CognitionChainConflict(
                            event.input_id,
                            f"observation event {event.id} references a missing input",
                        )
                    )
                else:
                    observations_by_input[event.input_id].append(event)
            elif event.type == COGNITION_REPRESENTATION_FORMED_EVENT_TYPE:
                if event.input_id is None or event.input_id not in input_by_id:
                    conflicts.append(
                        CognitionChainConflict(
                            event.input_id,
                            f"representation event {event.id} references a missing input",
                        )
                    )
                else:
                    representations_by_input[event.input_id].append(event)
                    representations_by_id[event.id] = event

        for memory in memories:
            if memory.kind != COGNITION_REPRESENTATION_MEMORY_KIND:
                continue
            if not memory.source_event_id:
                conflicts.append(
                    CognitionChainConflict(
                        None,
                        f"memory {memory.id} has no source_event_id",
                    )
                )
            else:
                memories_by_source[memory.source_event_id].append(memory)

        for source_event_id, group in memories_by_source.items():
            if source_event_id not in representations_by_id:
                for memory in group:
                    conflicts.append(
                        CognitionChainConflict(
                            None,
                            f"memory {memory.id} source_event_id "
                            f"{source_event_id} is not a representation event",
                        )
                    )

        memory_status_anomalies = tuple(
            sorted(
                memory.id
                for memory in memories
                if memory.kind == COGNITION_REPRESENTATION_MEMORY_KIND
                and memory.status != "active"
            )
        )

        results: list[RecoveredCognitionResult] = []
        conflict_input_ids: set[str] = set()
        completed_input_ids: set[str] = set()

        for input_record in inputs:
            observations = observations_by_input.get(input_record.id, [])
            representations = representations_by_input.get(input_record.id, [])
            reasons: list[str] = []
            if len(observations) > 1:
                reasons.append("duplicate observation events")
            if len(representations) > 1:
                reasons.append("duplicate representation events")
            if not observations and representations:
                reasons.append("representation events exist without an observation")
            if observations and not representations:
                reasons.append("observation exists without a representation")
            if reasons:
                for reason in reasons:
                    conflicts.append(
                        CognitionChainConflict(input_record.id, reason)
                    )
                conflict_input_ids.add(input_record.id)
                continue
            if not observations and not representations:
                continue
            if len(observations) != 1 or len(representations) != 1:
                continue

            representation_event = representations[0]
            memory_group = self._store.list_memories_by_source_event(
                self._process_id,
                representation_event.id,
            )
            try:
                result = self._recover_result(
                    input_record=input_record,
                    observation_event=observations[0],
                    representation_event=representation_event,
                    memories=memory_group,
                    mechanism_by_id=mechanism_by_id,
                )
            except _RecoveryConflict as exc:
                conflicts.append(
                    CognitionChainConflict(input_record.id, str(exc))
                )
                conflict_input_ids.add(input_record.id)
            else:
                results.append(result)
                completed_input_ids.add(input_record.id)

        unprocessed = tuple(
            item.id
            for item in pending
            if item.id not in conflict_input_ids
            and item.id not in completed_input_ids
        )
        return CognitionRecoveryView(
            results=tuple(results),
            unprocessed_input_ids=unprocessed,
            chain_conflicts=tuple(conflicts),
            memory_status_anomalies=memory_status_anomalies,
        )

    def _disable(self, reason: str) -> None:
        self._disabled = True
        self._disabled_reason = reason

    def _retry_delay(self, attempt_number: int) -> float:
        if attempt_number < 1 or attempt_number > len(_RETRY_DELAYS):
            raise ValueError("attempt number is outside the retry table")
        return _RETRY_DELAYS[attempt_number - 1]

    def _monotonic_now(self) -> float:
        try:
            return _validate_monotonic_value(self._monotonic_clock())
        except Exception as exc:
            raise _ClockError(str(exc)) from exc

    def _wall_now(self) -> datetime:
        try:
            return _validate_utc_wall_clock(self._wall_clock())
        except Exception as exc:
            raise _ClockError(str(exc)) from exc

    def _record_database_failure(self, exc: BaseException) -> None:
        if getattr(self._store, "connection_invalid", False):
            reason = getattr(self._store, "connection_invalid_reason", None)
            self._disable(f"storage connection invalid: {reason or 'unknown reason'}")
            return
        self._database_failure_count += 1
        if self._database_failure_count >= _MAX_ATTEMPTS:
            self._disable("database failure limit reached")
            return
        try:
            delay = self._retry_delay(self._database_failure_count)
            self._database_next_attempt_at = self._monotonic_now() + delay
        except Exception as clock_exc:
            self._disable(f"clock invalid after database failure: {clock_exc}")

    def _reset_database_failures(self) -> None:
        if getattr(self._store, "connection_invalid", False):
            reason = getattr(self._store, "connection_invalid_reason", None)
            self._disable(f"storage connection invalid: {reason or 'unknown reason'}")
            return
        self._database_failure_count = 0
        self._database_next_attempt_at = 0.0

    def _record_input_failure(self, input_id: str) -> None:
        attempts = self._input_attempts.get(input_id, 0) + 1
        self._input_attempts[input_id] = attempts
        if attempts >= _MAX_ATTEMPTS:
            self._input_exhausted.add(input_id)
            self._input_next_attempt_at.pop(input_id, None)
            return
        try:
            delay = self._retry_delay(attempts)
            self._input_next_attempt_at[input_id] = self._monotonic_now() + delay
        except Exception as clock_exc:
            self._disable(f"clock invalid after input failure: {clock_exc}")

    def _clear_input_failure(self, input_id: str) -> None:
        self._input_attempts.pop(input_id, None)
        self._input_next_attempt_at.pop(input_id, None)
        self._input_exhausted.discard(input_id)

    def _input_is_eligible(self, input_id: str, now: float) -> bool:
        if input_id in self._input_exhausted:
            return False
        next_attempt = self._input_next_attempt_at.get(input_id)
        if next_attempt is None:
            return True
        return now >= next_attempt

    @staticmethod
    def _input_chain_is_pending(events: list[Event], input_id: str) -> bool:
        for event in events:
            if event.input_id == input_id and event.type in (
                COGNITION_INPUT_OBSERVED_EVENT_TYPE,
                COGNITION_REPRESENTATION_FORMED_EVENT_TYPE,
            ):
                return False
        return True

    def _current_mechanism(self) -> Mechanism:
        active = [
            mechanism
            for mechanism in self._store.list_mechanisms(self._process_id)
            if mechanism.kind == COGNITION_MECHANISM_KIND
            and mechanism.status == "active"
        ]
        if len(active) != 1 or active[0].id != self._mechanism_id:
            raise _MechanismInvalid(
                "the selected active mechanism is no longer unique"
            )
        return active[0]

    def _verify_current_mechanism(self, mechanism: Mechanism) -> None:
        try:
            identity = _identity_from_mechanism(mechanism)
            snapshot = _mechanism_snapshot(mechanism, identity)
        except (CognitionServiceError, CognitionContractError, ValueError, TypeError) as exc:
            raise _MechanismInvalid(str(exc)) from exc
        if identity != self._selected_identity:
            raise _MechanismInvalid("processor identity changed")
        if snapshot != self._selected_mechanism_snapshot:
            raise _MechanismInvalid("mechanism snapshot changed")
        try:
            processor_identity = self._processor.identity
        except Exception as exc:
            raise _ProcessorImplementationError(str(exc)) from exc
        if processor_identity != self._selected_identity:
            raise _ProcessorImplementationError("cached processor identity changed")

    def _assert_process_active(self) -> None:
        process = self._store.get_process(self._process_id)
        if process is None or process.lifecycle_state != "active":
            raise _ProcessInactive("process is not active")

    def _snapshot_from_input(self, input_record: Input) -> InputSnapshot:
        return InputSnapshot(
            input_id=input_record.id,
            kind=input_record.kind,
            payload_digest=sha256_digest(input_record.payload),
            source_type=input_record.source_type,
            source_id=input_record.source_id,
            received_at=_format_utc_datetime(input_record.received_at),
        )

    def _build_input_objects(
        self,
        input_record: Input,
        mechanism: Mechanism,
    ) -> tuple[InputContent, InputSnapshot, Observation]:
        if input_record.process_id != self._process_id:
            raise _InputFailure("input does not belong to the current process")
        try:
            payload_json = canonical_json(input_record.payload)
            payload_digest = sha256_digest(input_record.payload)
            input_content = InputContent(
                input_id=input_record.id,
                process_id=self._process_id,
                kind=input_record.kind,
                payload_json=payload_json,
                payload_digest=payload_digest,
            )
            parsed = json.loads(input_content.payload_json)
            if not isinstance(parsed, Mapping):
                raise _InputFailure("input payload must be a JSON object")
            input_shape = {
                "top_level_type": "object",
                "field_count": len(parsed),
            }
            received_at = _format_utc_datetime(input_record.received_at)
        except (_InputFailure, CognitionContractError, ValueError, TypeError) as exc:
            raise _InputFailure(str(exc)) from exc

        observed_at = _format_utc_datetime(self._wall_now())
        observation = Observation(
            schema=COGNITION_SCHEMA_VERSION,
            input_id=input_record.id,
            input_kind=input_record.kind,
            input_source={
                "source_type": input_record.source_type,
                "source_id": input_record.source_id,
            },
            received_at=received_at,
            observed_at=observed_at,
            input_digest=input_content.payload_digest,
            input_shape=input_shape,
            producer={
                "mechanism_id": mechanism.id,
                "mechanism_name": mechanism.name,
                "mechanism_version": mechanism.version,
                "runtime_instance_id": self._run_id,
            },
        )
        input_snapshot = InputSnapshot(
            input_id=input_record.id,
            kind=input_record.kind,
            payload_digest=input_content.payload_digest,
            source_type=input_record.source_type,
            source_id=input_record.source_id,
            received_at=received_at,
        )
        _validate_observation_and_content(observation, input_content)
        return input_content, input_snapshot, observation

    def _validate_representation(
        self,
        representation: Any,
        observation: Observation,
    ) -> Representation:
        if not isinstance(representation, Representation):
            raise _ProcessorImplementationError(
                "processor did not return a Representation"
            )
        checked = validate_representation(representation)
        if checked.input_id != observation.input_id:
            raise _ProcessorImplementationError("representation input_id mismatch")
        if checked.input_kind != observation.input_kind:
            raise _ProcessorImplementationError("representation input_kind mismatch")
        if dict(checked.input_source) != dict(observation.input_source):
            raise _ProcessorImplementationError("representation input_source mismatch")
        if checked.processor != self._selected_identity:
            raise _ProcessorImplementationError("representation processor mismatch")
        if checked.understanding != {
            "status": UNDERSTANDING_STATUS_NOT_ATTEMPTED
        }:
            raise _ProcessorImplementationError("understanding status mismatch")
        return checked

    @staticmethod
    def _representation_event_payload(
        representation: Representation,
        result_digest: str,
    ) -> dict[str, Any]:
        return {
            "schema": COGNITION_SCHEMA_VERSION,
            "representation_schema": representation.schema,
            "memory_kind": COGNITION_REPRESENTATION_MEMORY_KIND,
            "result_digest": result_digest,
            "processor": representation.processor.to_dict(),
        }

    def _commit_result(
        self,
        *,
        input_record: Input,
        input_snapshot: InputSnapshot,
        observation: Observation,
        representation: Representation,
    ) -> None:
        result_json = representation.to_json()
        result_digest = _sha256_text(result_json)
        with self._store.transaction():
            self._assert_process_active()
            current_mechanism = self._current_mechanism()
            self._verify_current_mechanism(current_mechanism)

            current_input = self._store.get_input(input_record.id)
            if current_input is None:
                raise _InputFailure("input no longer exists")
            if current_input.process_id != self._process_id:
                raise _InputFailure("input process changed")
            try:
                current_snapshot = self._snapshot_from_input(current_input)
            except (CognitionContractError, ValueError, TypeError) as exc:
                raise _InputFailure(f"input became invalid: {exc}") from exc
            if current_snapshot != input_snapshot:
                raise _InputFailure("input changed while cognition was running")

            events = self._store.list_events(self._process_id)
            if not self._input_chain_is_pending(events, input_record.id):
                raise _ChainConflict("input already has a cognition chain")

            observation_event = self._store.append_event(
                self._process_id,
                COGNITION_INPUT_OBSERVED_EVENT_TYPE,
                observation.to_dict(),
                source_type=_COGNITION_SOURCE_TYPE,
                source_id=self._run_id,
                input_id=input_record.id,
                mechanism_id=current_mechanism.id,
                caused_by_event_id=None,
            )
            representation_event = self._store.append_event(
                self._process_id,
                COGNITION_REPRESENTATION_FORMED_EVENT_TYPE,
                self._representation_event_payload(representation, result_digest),
                source_type=_COGNITION_SOURCE_TYPE,
                source_id=self._run_id,
                input_id=input_record.id,
                mechanism_id=current_mechanism.id,
                caused_by_event_id=observation_event.id,
            )
            self._store.add_memory(
                self._process_id,
                COGNITION_REPRESENTATION_MEMORY_KIND,
                result_json,
                source_event_id=representation_event.id,
                status="active",
            )

    def _recover_result(
        self,
        *,
        input_record: Input,
        observation_event: Event,
        representation_event: Event,
        memories: list[Memory],
        mechanism_by_id: Mapping[str, Mechanism],
    ) -> RecoveredCognitionResult:
        if not memories:
            raise _RecoveryConflict(
                "representation event has no cognition memory"
            )
        cognition_memories = [
            memory
            for memory in memories
            if memory.kind == COGNITION_REPRESENTATION_MEMORY_KIND
        ]
        if len(cognition_memories) > 1:
            raise _RecoveryConflict(
                "representation event has duplicate cognition memories"
            )
        if not cognition_memories:
            raise _RecoveryConflict(
                "representation event has no cognition memory"
            )
        memory = cognition_memories[0]
        if memory.process_id != self._process_id:
            raise _RecoveryConflict("memory belongs to another process")
        if memory.source_event_id != representation_event.id:
            raise _RecoveryConflict("memory source_event_id mismatch")

        if observation_event.caused_by_event_id is not None:
            raise _RecoveryConflict("observation event unexpectedly has a cause")
        if representation_event.caused_by_event_id != observation_event.id:
            raise _RecoveryConflict("representation cause does not match observation")
        if observation_event.input_id != input_record.id:
            raise _RecoveryConflict("observation input_id mismatch")
        if representation_event.input_id != input_record.id:
            raise _RecoveryConflict("representation input_id mismatch")
        if observation_event.mechanism_id is None:
            raise _RecoveryConflict("observation has no mechanism_id")
        if representation_event.mechanism_id != observation_event.mechanism_id:
            raise _RecoveryConflict("event mechanism_id mismatch")

        mechanism = mechanism_by_id.get(observation_event.mechanism_id)
        if mechanism is None:
            raise _RecoveryConflict("referenced mechanism does not exist")
        if mechanism.process_id != self._process_id:
            raise _RecoveryConflict("referenced mechanism belongs to another process")
        if mechanism.kind != COGNITION_MECHANISM_KIND:
            raise _RecoveryConflict("referenced mechanism kind is not cognition.process")

        try:
            observation = Observation.from_dict(observation_event.payload)
            if observation.input_id != input_record.id:
                raise _RecoveryConflict("observation input_id does not match input")
            if observation.input_kind != input_record.kind:
                raise _RecoveryConflict("observation input_kind does not match input")
            if observation.producer["mechanism_id"] != observation_event.mechanism_id:
                raise _RecoveryConflict("observation producer mechanism mismatch")
            if observation.producer["mechanism_name"] != mechanism.name:
                raise _RecoveryConflict("observation producer name mismatch")
            if observation.producer["mechanism_version"] != mechanism.version:
                raise _RecoveryConflict("observation producer version mismatch")
            if observation.input_digest != sha256_digest(input_record.payload):
                raise _RecoveryConflict("observation input_digest does not match input")
            if dict(observation.input_shape) != {
                "top_level_type": "object",
                "field_count": len(input_record.payload),
            }:
                raise _RecoveryConflict("observation input_shape does not match input")
        except _RecoveryConflict:
            raise
        except (CognitionContractError, ValueError, TypeError, KeyError) as exc:
            raise _RecoveryConflict(f"invalid observation payload: {exc}") from exc

        if not isinstance(representation_event.payload, Mapping):
            raise _RecoveryConflict("representation event payload is not an object")
        if set(representation_event.payload) != _REPRESENTATION_EVENT_PAYLOAD_KEYS:
            raise _RecoveryConflict("representation event payload fields do not match")
        try:
            processor = ProcessorIdentity.from_dict(
                representation_event.payload["processor"]
            )
            representation = validate_representation(json.loads(memory.content))
        except (CognitionContractError, ValueError, TypeError, KeyError) as exc:
            raise _RecoveryConflict(f"invalid processor or representation: {exc}") from exc

        if processor.mechanism_id != observation_event.mechanism_id:
            raise _RecoveryConflict("processor mechanism_id mismatch")
        if processor.name != observation.producer["mechanism_name"]:
            raise _RecoveryConflict("processor name mismatch")
        if processor.version != observation.producer["mechanism_version"]:
            raise _RecoveryConflict("processor version mismatch")
        if processor.name != mechanism.name:
            raise _RecoveryConflict("processor name does not match mechanism")
        if processor.version != mechanism.version:
            raise _RecoveryConflict("processor version does not match mechanism")
        if representation.processor != processor:
            raise _RecoveryConflict("representation processor does not match event processor")
        if representation.input_id != input_record.id:
            raise _RecoveryConflict("representation input_id does not match input")
        if representation.input_kind != input_record.kind:
            raise _RecoveryConflict("representation input_kind does not match input")
        if dict(representation.input_source) != dict(observation.input_source):
            raise _RecoveryConflict("representation input_source does not match observation")
        if representation.understanding != {
            "status": UNDERSTANDING_STATUS_NOT_ATTEMPTED
        }:
            raise _RecoveryConflict("representation understanding is not not_attempted")
        if representation_event.payload["memory_kind"] != COGNITION_REPRESENTATION_MEMORY_KIND:
            raise _RecoveryConflict("representation event memory_kind mismatch")
        if representation_event.payload["schema"] != COGNITION_SCHEMA_VERSION:
            raise _RecoveryConflict("representation event payload schema mismatch")
        if representation_event.payload["representation_schema"] != representation.schema:
            raise _RecoveryConflict("representation schema mismatch")
        if representation_event.payload["result_digest"] != _sha256_text(memory.content):
            raise _RecoveryConflict("memory content digest mismatch")

        return RecoveredCognitionResult(
            input_id=input_record.id,
            observation_event_id=observation_event.id,
            representation_event_id=representation_event.id,
            memory=memory,
            representation=representation,
        )


__all__ = [
    "CognitionChainConflict",
    "CognitionRecoveryView",
    "CognitionService",
    "CognitionServiceError",
    "ProcessorFactory",
    "RecoveredCognitionResult",
    "build_cognition_processor",
    "select_cognition_mechanism",
]
