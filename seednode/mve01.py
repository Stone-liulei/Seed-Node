"""MVE-01 experiment: feedback changes the next choice.

This is an experiment-only orchestrator over existing Seed components.  One
call to :func:`run_cycle` opens one explicit temporary SQLite file, uses the
existing ``RuntimeFacade`` and one synchronous ``CognitionService.tick()``
call, then records a deterministic Decision -> controlled local Action ->
Outcome -> Feedback chain.  Feedback is persisted as MVE events, an
``mve.feedback`` Memory, and ``ProcessState['mve01']``.  Closing and reopening
the same file lets the next cycle read the prior Feedback Memory hint.

The module does not start the node runtime, worker, locks, RuntimeInstance,
models, network, or external tools.  It is not a G1 acceptance mechanism.

Event payloads written after the tick:

* ``mve.decision.recorded``: input, representation event/memory, prior feedback
  memory, chosen option, policy, expected outcome;
* ``mve.action.requested``: action id, cycle, option;
* ``mve.outcome.recorded``: action id, matched, hint;
* ``mve.feedback.recorded``: action id, cycle, option, matched, hint, verdict.

The MVE event names and the ``mve.feedback`` Memory kind are experiment-level
labels.  No schema or migration is added.
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import uuid
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Final

from . import config
from .cognition import (
    COGNITION_MECHANISM_KIND,
    COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
    COGNITION_PROCESSOR_SCHEMA_VERSION,
    COGNITION_REPRESENTATION_FORMED_EVENT_TYPE,
    COGNITION_REPRESENTATION_MEMORY_KIND,
    COGNITION_RESULT_SCHEMA_VERSION,
    MAX_COLLECTION_PREVIEW_ITEMS,
    MAX_INPUT_PAYLOAD_BYTES,
    MAX_KNOWN_STRING_CHARS,
    CognitionContractError,
    Representation,
    canonical_json,
    validate_representation,
)
from .cognition_service import CognitionService, CognitionServiceError
from .domain import TASK_KIND, Event, Mechanism, Memory, Process
from .runtime import RuntimeFacade
from .storage import SQLiteStore, StorageError


MVE_PROCESS_NAME: Final[str] = "mve-01"
MVE_MECHANISM_NAME: Final[str] = "mve-01-cognition"
MVE_MECHANISM_VERSION: Final[str] = "1"
MVE_RUN_ID: Final[str] = "mve01-run"
MVE_INPUT_KIND: Final[str] = TASK_KIND
MVE_TASK_ACTION: Final[str] = "choose_option"
MVE_STATE_KEY: Final[str] = "mve01"
MVE_STATE_SCHEMA: Final[int] = 1
MVE_SOURCE_TYPE: Final[str] = "mve01"
MVE_SOURCE_ID: Final[str] = "mve01"

MVE_DECISION_RECORDED: Final[str] = "mve.decision.recorded"
MVE_ACTION_REQUESTED: Final[str] = "mve.action.requested"
MVE_OUTCOME_RECORDED: Final[str] = "mve.outcome.recorded"
MVE_FEEDBACK_RECORDED: Final[str] = "mve.feedback.recorded"
MVE_FEEDBACK_MEMORY_KIND: Final[str] = "mve.feedback"

MVE_MECHANISM_CONFIG: Final[dict[str, Any]] = {
    "processor": COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
    "processor_schema": COGNITION_PROCESSOR_SCHEMA_VERSION,
    "result_schema": COGNITION_RESULT_SCHEMA_VERSION,
}

DEMO_OPTIONS: Final[tuple[str, ...]] = ("alpha", "beta")
DEMO_TARGET: Final[str] = "beta"


class MVE01Error(ValueError):
    """Raised when MVE-01 inputs, database boundaries, or persisted state are invalid."""


def _is_within(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
    except ValueError:
        return False
    return True


def _guard_db_path(db_path: str | os.PathLike[str]) -> Path:
    """Resolve an explicit file DB path and reject protected/default locations."""

    try:
        raw = os.fspath(db_path)
    except TypeError as exc:
        raise MVE01Error("database path must be an explicit file path") from exc
    if not isinstance(raw, str):
        raise MVE01Error("database path must be text")
    text = raw.strip()
    if not text:
        raise MVE01Error("database path must not be empty")
    lowered = text.lower()
    if lowered == ":memory:" or lowered.startswith("file:"):
        raise MVE01Error(
            "MVE-01 requires an explicit temporary file database; "
            ":memory: and SQLite URIs are not allowed"
        )
    try:
        path = Path(text).expanduser().resolve(strict=False)
        default = config.DEFAULT_DB_PATH.resolve(strict=False)
        var_root = (config.PROJECT_ROOT / "var").resolve(strict=False)
    except (OSError, RuntimeError, ValueError) as exc:
        raise MVE01Error(f"invalid database path: {exc}") from exc
    if (
        os.path.normcase(str(path)) == os.path.normcase(str(default))
        or _is_within(path, var_root)
    ):
        raise MVE01Error(
            "refusing default or project var database path; "
            "use a fresh explicit temporary path"
        )
    if path.exists() and not path.is_file():
        raise MVE01Error("database path must be a file, not a directory")
    return path


def _normalize_options(options: Any) -> list[str]:
    if isinstance(options, (str, bytes, bytearray)) or not isinstance(options, Sequence):
        raise MVE01Error("options must be a non-empty sequence of strings")
    normalized = list(options)
    if not normalized:
        raise MVE01Error("options must not be empty")
    if len(normalized) > MAX_COLLECTION_PREVIEW_ITEMS:
        raise MVE01Error(
            f"options must contain at most {MAX_COLLECTION_PREVIEW_ITEMS} items"
        )
    seen: set[str] = set()
    for index, option in enumerate(normalized):
        if not isinstance(option, str) or not option.strip():
            raise MVE01Error(f"options[{index}] must be a non-empty string")
        if len(option) > MAX_KNOWN_STRING_CHARS:
            raise MVE01Error(
                f"options[{index}] exceeds {MAX_KNOWN_STRING_CHARS} characters"
            )
        try:
            option.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise MVE01Error(
                f"options[{index}] contains an unpaired Unicode surrogate"
            ) from exc
        if option in seen:
            raise MVE01Error("options must not contain duplicates")
        seen.add(option)
    return normalized


def _validate_choice(options: Any, environment_target: Any) -> tuple[list[str], str]:
    normalized = _normalize_options(options)
    if not isinstance(environment_target, str) or not environment_target.strip():
        raise MVE01Error("environment_target must be a non-empty string")
    if environment_target not in normalized:
        raise MVE01Error("environment_target must be one of the supplied options")
    return normalized, environment_target


def _task_payload(options: Sequence[str]) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "task": MVE_TASK_ACTION,
        "options": list(options),
    }
    try:
        encoded = canonical_json(payload).encode("utf-8")
    except (CognitionContractError, UnicodeEncodeError) as exc:
        raise MVE01Error(f"task payload is outside the JSON contract: {exc}") from exc
    if len(encoded) > MAX_INPUT_PAYLOAD_BYTES:
        raise MVE01Error(
            f"task payload exceeds {MAX_INPUT_PAYLOAD_BYTES} UTF-8 bytes"
        )
    return payload


def _ensure_bootstrap(
    store: SQLiteStore,
    facade: RuntimeFacade,
) -> tuple[Process, Mechanism]:
    processes = [
        process
        for process in store.list_processes()
        if process.name == MVE_PROCESS_NAME
    ]
    if len(processes) > 1:
        raise MVE01Error("multiple processes named 'mve-01' exist; refusing bootstrap")
    if processes:
        process = processes[0]
        if process.lifecycle_state != "active":
            raise MVE01Error(
                "existing process 'mve-01' is not active "
                f"(lifecycle_state={process.lifecycle_state!r}); "
                "use a fresh temporary database"
            )
    else:
        process = facade.create_process(MVE_PROCESS_NAME)
        process = facade.set_process_lifecycle(process.id, "active")

    active_cognition = [
        mechanism
        for mechanism in store.list_mechanisms(process.id)
        if mechanism.kind == COGNITION_MECHANISM_KIND
        and mechanism.status == "active"
    ]
    if len(active_cognition) > 1:
        raise MVE01Error(
            "multiple active cognition.process mechanisms exist for 'mve-01'"
        )
    if active_cognition:
        mechanism = active_cognition[0]
        if (
            mechanism.name != MVE_MECHANISM_NAME
            or mechanism.version != MVE_MECHANISM_VERSION
            or dict(mechanism.config) != MVE_MECHANISM_CONFIG
        ):
            raise MVE01Error(
                "active cognition mechanism does not match the MVE-01 "
                "local-minimal configuration"
            )
        return process, mechanism

    mechanism = facade.attach_mechanism(
        process.id,
        MVE_MECHANISM_NAME,
        COGNITION_MECHANISM_KIND,
        version=MVE_MECHANISM_VERSION,
        config=dict(MVE_MECHANISM_CONFIG),
        status="active",
    )
    return process, mechanism


def _representation_for_input(
    store: SQLiteStore,
    process_id: str,
    input_id: str,
) -> tuple[Event, Memory, Representation]:
    representation_events = [
        event
        for event in store.list_events(process_id)
        if event.input_id == input_id
        and event.type == COGNITION_REPRESENTATION_FORMED_EVENT_TYPE
    ]
    if len(representation_events) != 1:
        raise MVE01Error(
            "expected exactly one cognition.representation.formed event "
            f"for input {input_id}"
        )
    representation_event = representation_events[0]
    representation_memories = [
        memory
        for memory in store.list_memories_by_source_event(
            process_id,
            representation_event.id,
        )
        if memory.kind == COGNITION_REPRESENTATION_MEMORY_KIND
    ]
    if len(representation_memories) != 1:
        raise MVE01Error(
            "expected exactly one cognition.representation memory for "
            f"representation event {representation_event.id}"
        )
    representation_memory = representation_memories[0]
    if (
        representation_memory.process_id != process_id
        or representation_memory.source_event_id != representation_event.id
    ):
        raise MVE01Error("representation memory has invalid process/source references")
    try:
        raw_representation = json.loads(representation_memory.content)
    except (TypeError, ValueError) as exc:
        raise MVE01Error("representation memory content is not valid JSON") from exc
    if not isinstance(raw_representation, Mapping):
        raise MVE01Error("representation memory content must be a JSON object")
    try:
        representation = validate_representation(raw_representation)
    except (CognitionContractError, TypeError, ValueError) as exc:
        raise MVE01Error(f"persisted representation is invalid: {exc}") from exc
    if (
        representation.input_id != input_id
        or representation.input_kind != MVE_INPUT_KIND
    ):
        raise MVE01Error("persisted representation does not match the MVE-01 input")
    if dict(representation.input_source) != {
        "source_type": MVE_SOURCE_TYPE,
        "source_id": MVE_SOURCE_ID,
    }:
        raise MVE01Error("persisted representation input source does not match MVE-01")
    return representation_event, representation_memory, representation


def _validated_represented_options(representation: Representation) -> list[str]:
    known_content = representation.known_content
    if (
        not isinstance(known_content, Mapping)
        or known_content.get("task") != MVE_TASK_ACTION
    ):
        raise MVE01Error(
            "representation does not contain the expected choose_option task"
        )
    try:
        return _normalize_options(known_content.get("options"))
    except MVE01Error as exc:
        raise MVE01Error(f"representation options are invalid: {exc}") from exc


def _prior_feedback_context(
    store: SQLiteStore,
    process_state: Any,
    process_id: str,
) -> tuple[int, str | None, str | None]:
    state = process_state.state
    if not isinstance(state, Mapping):
        raise MVE01Error("ProcessState.state must be a JSON object")
    if MVE_STATE_KEY not in state:
        return 1, None, None
    prior = state[MVE_STATE_KEY]
    if not isinstance(prior, Mapping):
        raise MVE01Error("ProcessState['mve01'] must be a JSON object")
    schema = prior.get("schema")
    if isinstance(schema, bool) or schema != MVE_STATE_SCHEMA:
        raise MVE01Error("ProcessState['mve01'].schema is not supported")
    previous_cycle = prior.get("cycle")
    if (
        isinstance(previous_cycle, bool)
        or not isinstance(previous_cycle, int)
        or previous_cycle < 1
    ):
        raise MVE01Error("ProcessState['mve01'].cycle is invalid")
    prior_memory_id = prior.get("last_feedback_memory_id")
    if not isinstance(prior_memory_id, str) or not prior_memory_id.strip():
        raise MVE01Error(
            "ProcessState['mve01'].last_feedback_memory_id is missing or invalid"
        )
    feedback_memory = store.get_memory(prior_memory_id)
    if (
        feedback_memory is None
        or feedback_memory.process_id != process_id
        or feedback_memory.kind != MVE_FEEDBACK_MEMORY_KIND
    ):
        raise MVE01Error(
            "prior feedback memory referenced by ProcessState is missing or invalid"
        )
    if not feedback_memory.source_event_id:
        raise MVE01Error("prior feedback memory has no source event")
    source_event = store.get_event(feedback_memory.source_event_id)
    if (
        source_event is None
        or source_event.process_id != process_id
        or source_event.type != MVE_FEEDBACK_RECORDED
    ):
        raise MVE01Error("prior feedback memory is not traceable to a feedback event")
    try:
        content = json.loads(feedback_memory.content)
    except (TypeError, ValueError) as exc:
        raise MVE01Error("prior feedback memory content is not valid JSON") from exc
    if not isinstance(content, Mapping) or "hint" not in content:
        raise MVE01Error("prior feedback memory has no hint field")
    hint = content["hint"]
    if hint is not None and not isinstance(hint, str):
        raise MVE01Error("prior feedback memory hint must be a string or null")
    return previous_cycle + 1, prior_memory_id, hint


def _choose_option(options: Sequence[str], hint: str | None) -> tuple[str, str]:
    if isinstance(hint, str) and hint in options:
        return hint, "feedback_hint"
    return options[0], "default_first"


def _controlled_environment(option: str, target: str) -> dict[str, Any]:
    """Deterministic local-only environment; no network, model, or external effect."""

    matched = option == target
    return {"matched": matched, "hint": None if matched else target}


def run_cycle(
    db_path: str | os.PathLike[str],
    options: Sequence[str],
    environment_target: str,
) -> dict[str, Any]:
    """Run one persistent MVE-01 cycle on an explicit temporary file database."""

    path = _guard_db_path(db_path)
    normalized_options, target = _validate_choice(options, environment_target)
    payload = _task_payload(normalized_options)

    store = SQLiteStore(path)
    try:
        if path.exists() and path.stat().st_size > 0:
            store.open_existing()
        else:
            store.initialize()
        facade = RuntimeFacade(store)
        process, mechanism = _ensure_bootstrap(store, facade)

        pending = store.list_pending_cognition_inputs(process.id, MVE_RUN_ID)
        if pending:
            raise MVE01Error(
                "unprocessed cognition inputs already exist for 'mve-01'; "
                "use a fresh temporary database or resolve them first"
            )

        input_record = facade.submit_input(
            process.id,
            MVE_INPUT_KIND,
            payload,
            source_type=MVE_SOURCE_TYPE,
            source_id=MVE_SOURCE_ID,
        )
        service = CognitionService(
            store,
            process.id,
            MVE_RUN_ID,
            mechanism.id,
        )
        if not service.tick():
            reason = service.disabled_reason or "no pending input was consumed"
            raise MVE01Error(
                f"cognition tick did not complete the MVE-01 input: {reason}"
            )

        (
            representation_event,
            representation_memory,
            representation,
        ) = _representation_for_input(store, process.id, input_record.id)
        represented_options = _validated_represented_options(representation)
        if represented_options != normalized_options:
            raise MVE01Error(
                "representation options do not match the submitted options"
            )

        with store.transaction():
            process_state = store.get_process_state(process.id)
            if process_state is None:
                raise MVE01Error("process state is missing for 'mve-01'")
            cycle, prior_feedback_memory_id, prior_hint = _prior_feedback_context(
                store,
                process_state,
                process.id,
            )
            chosen_option, policy = _choose_option(represented_options, prior_hint)

            decision_event = facade.append_event(
                process.id,
                MVE_DECISION_RECORDED,
                {
                    "input_id": input_record.id,
                    "representation_event_id": representation_event.id,
                    "representation_memory_id": representation_memory.id,
                    "prior_feedback_memory_id": prior_feedback_memory_id,
                    "chosen_option": chosen_option,
                    "policy": policy,
                    "expected": {"matched": True},
                },
                source_type=MVE_SOURCE_TYPE,
                source_id=MVE_SOURCE_ID,
                input_id=input_record.id,
                caused_by_event_id=representation_event.id,
            )

            action_id = str(uuid.uuid4())
            action_event = facade.append_event(
                process.id,
                MVE_ACTION_REQUESTED,
                {
                    "action_id": action_id,
                    "cycle": cycle,
                    "option": chosen_option,
                },
                source_type=MVE_SOURCE_TYPE,
                source_id=MVE_SOURCE_ID,
                input_id=input_record.id,
                caused_by_event_id=decision_event.id,
            )

            outcome = _controlled_environment(chosen_option, target)
            matched = bool(outcome["matched"])
            hint = outcome["hint"]
            outcome_event = facade.append_event(
                process.id,
                MVE_OUTCOME_RECORDED,
                {
                    "action_id": action_id,
                    "matched": matched,
                    "hint": hint,
                },
                source_type=MVE_SOURCE_TYPE,
                source_id=MVE_SOURCE_ID,
                input_id=input_record.id,
                caused_by_event_id=action_event.id,
            )

            verdict = "satisfied" if matched else "retry"
            feedback_event = facade.append_event(
                process.id,
                MVE_FEEDBACK_RECORDED,
                {
                    "action_id": action_id,
                    "cycle": cycle,
                    "option": chosen_option,
                    "matched": matched,
                    "hint": hint,
                    "verdict": verdict,
                },
                source_type=MVE_SOURCE_TYPE,
                source_id=MVE_SOURCE_ID,
                input_id=input_record.id,
                caused_by_event_id=outcome_event.id,
            )

            feedback_content = canonical_json(
                {
                    "schema": MVE_STATE_SCHEMA,
                    "cycle": cycle,
                    "feedback_event_id": feedback_event.id,
                    "decision_event_id": decision_event.id,
                    "action_event_id": action_event.id,
                    "outcome_event_id": outcome_event.id,
                    "action_id": action_id,
                    "chosen_option": chosen_option,
                    "environment_target": target,
                    "matched": matched,
                    "verdict": verdict,
                    "hint": hint,
                }
            )
            feedback_memory = facade.add_memory(
                process.id,
                MVE_FEEDBACK_MEMORY_KIND,
                feedback_content,
                source_event_id=feedback_event.id,
            )

            new_state = dict(process_state.state)
            new_state[MVE_STATE_KEY] = {
                "schema": MVE_STATE_SCHEMA,
                "cycle": cycle,
                "last_feedback_memory_id": feedback_memory.id,
                "last_action": {
                    "action_id": action_id,
                    "option": chosen_option,
                },
                "last_feedback": {
                    "feedback_event_id": feedback_event.id,
                    "memory_id": feedback_memory.id,
                    "verdict": verdict,
                    "hint": hint,
                    "matched": matched,
                },
            }
            updated_state = facade.update_process_state(
                process.id,
                new_state,
                process_state.version,
            )

        return {
            "cycle": cycle,
            "input_id": input_record.id,
            "representation_event_id": representation_event.id,
            "representation_memory_id": representation_memory.id,
            "decision_event_id": decision_event.id,
            "action_event_id": action_event.id,
            "action_id": action_id,
            "chosen_option": chosen_option,
            "policy": policy,
            "prior_feedback_memory_id": prior_feedback_memory_id,
            "matched": matched,
            "hint": hint,
            "verdict": verdict,
            "outcome_event_id": outcome_event.id,
            "feedback_event_id": feedback_event.id,
            "feedback_memory_id": feedback_memory.id,
            "state_version": updated_state.version,
        }
    finally:
        store.close()


def run_demo(
    db_path: str | os.PathLike[str],
    target: str = DEMO_TARGET,
    options: Sequence[str] = DEMO_OPTIONS,
) -> dict[str, Any]:
    """Run two cycles on one fresh explicit file DB and return their summaries."""

    path = _guard_db_path(db_path)
    normalized_options, normalized_target = _validate_choice(options, target)
    if path.exists() and path.stat().st_size > 0:
        raise MVE01Error(
            "demo requires a fresh database path; the path already exists "
            "and is not empty. Use a new temporary path."
        )
    cycles = [
        run_cycle(path, normalized_options, normalized_target),
        run_cycle(path, normalized_options, normalized_target),
    ]
    return {
        "experiment": "mve-01",
        "task": MVE_TASK_ACTION,
        "options": normalized_options,
        "target": normalized_target,
        "cycles": cycles,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m seednode.mve01",
        description="MVE-01 feedback-changes-next-choice experiment",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)
    demo = subparsers.add_parser(
        "demo",
        help="run two cycles on a fresh temporary SQLite file",
    )
    demo.add_argument(
        "--db",
        required=True,
        help="explicit fresh temporary SQLite file path (never the project var DB)",
    )
    demo.add_argument(
        "--target",
        default=DEMO_TARGET,
        choices=DEMO_OPTIONS,
        help="controlled environment target (default: beta)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        result = run_demo(args.db, target=args.target)
    except (
        MVE01Error,
        StorageError,
        CognitionServiceError,
        CognitionContractError,
        OSError,
        sqlite3.Error,
    ) as exc:
        print(f"mve01 demo failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "DEMO_OPTIONS",
    "DEMO_TARGET",
    "MVE01Error",
    "MVE_ACTION_REQUESTED",
    "MVE_DECISION_RECORDED",
    "MVE_FEEDBACK_MEMORY_KIND",
    "MVE_FEEDBACK_RECORDED",
    "MVE_INPUT_KIND",
    "MVE_MECHANISM_CONFIG",
    "MVE_MECHANISM_NAME",
    "MVE_MECHANISM_VERSION",
    "MVE_OUTCOME_RECORDED",
    "MVE_PROCESS_NAME",
    "MVE_RUN_ID",
    "MVE_STATE_KEY",
    "MVE_STATE_SCHEMA",
    "main",
    "run_cycle",
    "run_demo",
]
