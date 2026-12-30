"""MVE-02: failed feedback creates a persistent Need that drives follow-up.

Reuses MVE-01 for the external task and ``CognitionService.tick()``.  A failed
MVE-01 result creates an active ``mve.need`` Memory plus ``mve02.open_need``.
A later process opens the same temporary DB and acts from that Need without
adding an Input.  No schema, table, runtime, worker, model, network, or
external tool is involved; the controlled environment only compares option
with target.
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

from . import mve01
from .cognition import CognitionContractError, canonical_json
from .cognition_service import CognitionServiceError
from .domain import Event, Process
from .runtime import RuntimeFacade
from .storage import SQLiteStore, StorageError


MVE02_EXPERIMENT: Final[str] = "mve-02"
MVE_NEED_CREATED: Final[str] = "mve.need.created"
MVE_NEED_SATISFIED: Final[str] = "mve.need.satisfied"
MVE_NEED_MEMORY_KIND: Final[str] = "mve.need"
MVE02_STATE_KEY: Final[str] = "mve02"
MVE02_STATE_SCHEMA: Final[int] = 1
MVE02_NEED_KIND: Final[str] = "retry_after_feedback"
MVE02_SOURCE_TYPE: Final[str] = "mve02"
MVE02_SOURCE_ID: Final[str] = "mve02"
DEMO_OPTIONS: Final[tuple[str, ...]] = mve01.DEMO_OPTIONS
DEMO_TARGET: Final[str] = mve01.DEMO_TARGET


class MVE02Error(mve01.MVE01Error):
    """Raised when MVE-02 inputs or persisted Need state are invalid."""


def _append_mve(facade: RuntimeFacade, process_id: str, event_type: str,
                payload: Mapping[str, Any], caused_by: str, input_id: str) -> Event:
    return facade.append_event(
        process_id, event_type, payload,
        source_type=MVE02_SOURCE_TYPE, source_id=MVE02_SOURCE_ID,
        input_id=input_id, caused_by_event_id=caused_by,
    )


def _require_fresh(path: Path) -> None:
    if path.exists() and path.stat().st_size > 0:
        raise MVE02Error(
            "MVE-02 requires a fresh database path; the path already exists "
            "and is not empty. Use a new temporary path."
        )


def _find_process(store: SQLiteStore) -> Process | None:
    processes = [
        process for process in store.list_processes()
        if process.name == mve01.MVE_PROCESS_NAME
    ]
    if len(processes) > 1:
        raise MVE02Error("multiple processes named 'mve-01' exist")
    return processes[0] if processes else None


def _open_need_ref(state: Mapping[str, Any]) -> Mapping[str, Any] | None:
    mve02_state = state.get(MVE02_STATE_KEY)
    if mve02_state is None:
        return None
    if not isinstance(mve02_state, Mapping):
        raise MVE02Error("ProcessState['mve02'] must be a JSON object")
    open_need = mve02_state.get("open_need")
    if open_need is None:
        return None
    if not isinstance(open_need, Mapping):
        raise MVE02Error("ProcessState['mve02'].open_need must be a JSON object")
    if any(
        not isinstance(open_need.get(key), str) or not open_need[key].strip()
        for key in ("need_id", "need_memory_id", "need_created_event_id")
    ):
        raise MVE02Error("ProcessState['mve02'].open_need has invalid references")
    return open_need


def _no_action(state_version: int | None) -> dict[str, Any]:
    return {
        "action_taken": False, "reason": "no_open_need", "need_id": None,
        "need_status": None, "need_satisfied": False,
        "need_satisfied_event_id": None, "chosen_option": None, "policy": None,
        "matched": None, "verdict": None, "hint": None,
        "feedback_event_id": None, "feedback_memory_id": None,
        "state_version": state_version,
    }


def _load_open_need(
    store: SQLiteStore,
    process_id: str,
    state: Mapping[str, Any],
    environment_target: str,
) -> dict[str, Any] | None:
    open_need = _open_need_ref(state)
    if open_need is None:
        return None
    memory = store.get_memory(open_need["need_memory_id"])
    if (
        memory is None or memory.process_id != process_id
        or memory.kind != MVE_NEED_MEMORY_KIND
    ):
        raise MVE02Error("open Need Memory is missing or has the wrong kind")
    if memory.status != "active":
        raise MVE02Error("open Need Memory is not active")
    created = store.get_event(open_need["need_created_event_id"])
    if (
        created is None or created.process_id != process_id
        or created.type != MVE_NEED_CREATED
    ):
        raise MVE02Error("open Need creation event is missing or invalid")
    if memory.source_event_id != created.id:
        raise MVE02Error("open Need Memory is not traceable to its creation event")
    try:
        content = json.loads(memory.content)
    except (TypeError, ValueError) as exc:
        raise MVE02Error("open Need Memory content is not valid JSON") from exc
    if not isinstance(content, Mapping):
        raise MVE02Error("open Need Memory content must be a JSON object")
    if (
        content.get("need_id") != open_need["need_id"]
        or content.get("kind") != MVE02_NEED_KIND
        or content.get("goal") != mve01.MVE_TASK_ACTION
    ):
        raise MVE02Error("open Need Memory does not match its state reference")
    options, target = mve01._validate_choice(
        content.get("options"),
        environment_target,
    )
    hint = content.get("hint")
    if hint is not None and not isinstance(hint, str):
        raise MVE02Error("open Need hint must be a string or null")
    sources = {
        key: content.get(key) for key in (
            "source_feedback_event_id", "source_feedback_memory_id",
            "source_representation_memory_id", "source_input_id",
        )
    }
    if any(
        not isinstance(value, str) or not value.strip()
        for value in sources.values()
    ):
        raise MVE02Error("open Need content has invalid source references")
    return {
        **sources, "need_id": open_need["need_id"],
        "need_memory_id": memory.id, "need_created_event_id": created.id,
        "options": options, "target": target, "hint": hint,
    }


def run_task(db_path: str | os.PathLike[str],
             options: Sequence[str] = DEMO_OPTIONS,
             environment_target: str = DEMO_TARGET) -> dict[str, Any]:
    """Run one fresh MVE-01 task; create a Need only for usable retry feedback."""

    path = mve01._guard_db_path(db_path)
    normalized_options, target = mve01._validate_choice(options, environment_target)
    _require_fresh(path)
    first = mve01.run_cycle(path, normalized_options, target)
    if first["verdict"] != "retry" or first["hint"] not in normalized_options:
        return {
            **first, "task_state_version": first["state_version"],
            "need_created": False, "need_id": None, "need_memory_id": None,
            "need_created_event_id": None, "need_status": None,
            "state_version": first["state_version"],
        }

    store = SQLiteStore(path)
    try:
        store.open_existing()
        facade = RuntimeFacade(store)
        process, _mechanism = mve01._ensure_bootstrap(store, facade)
        with store.transaction():
            state = store.get_process_state(process.id)
            if state is None:
                raise MVE02Error("process state is missing for 'mve-01'")
            if state.version != first["state_version"]:
                raise MVE02Error("ProcessState changed after the MVE-01 task")
            if MVE02_STATE_KEY in state.state:
                raise MVE02Error("MVE-02 state already exists in a fresh task DB")

            need_id = str(uuid.uuid4())
            need_record = {
                "schema": MVE02_STATE_SCHEMA, "need_id": need_id,
                "kind": MVE02_NEED_KIND, "goal": mve01.MVE_TASK_ACTION,
                "options": normalized_options, "hint": first["hint"],
                "source_feedback_event_id": first["feedback_event_id"],
                "source_feedback_memory_id": first["feedback_memory_id"],
                "source_representation_memory_id": first["representation_memory_id"],
                "source_input_id": first["input_id"],
            }
            created = _append_mve(
                facade, process.id, MVE_NEED_CREATED, need_record,
                first["feedback_event_id"], first["input_id"],
            )
            memory = facade.add_memory(
                process.id, MVE_NEED_MEMORY_KIND, canonical_json(need_record),
                source_event_id=created.id, status="active",
            )
            new_state = dict(state.state)
            new_state[MVE02_STATE_KEY] = {
                "schema": MVE02_STATE_SCHEMA,
                "open_need": {
                    "need_id": need_id, "need_memory_id": memory.id,
                    "need_created_event_id": created.id,
                },
            }
            updated_state = facade.update_process_state(
                process.id, new_state, state.version,
            )
    finally:
        store.close()

    return {
        **first, "task_state_version": first["state_version"],
        "need_created": True, "need_id": need_id,
        "need_memory_id": memory.id, "need_created_event_id": created.id,
        "need_status": "active", "state_version": updated_state.version,
    }


def run_followup(db_path: str | os.PathLike[str],
                 environment_target: str = DEMO_TARGET) -> dict[str, Any]:
    """Act once from an open Need without adding an Input or invoking tick()."""

    path = mve01._guard_db_path(db_path)
    if not isinstance(environment_target, str) or not environment_target.strip():
        raise MVE02Error("environment_target must be a non-empty string")
    store = SQLiteStore(path)
    try:
        store.open_existing()
        process = _find_process(store)
        if process is None:
            return _no_action(None)
        state = store.get_process_state(process.id)
        if state is None or _open_need_ref(state.state) is None:
            return _no_action(None if state is None else state.version)

        facade = RuntimeFacade(store)
        with store.transaction():
            state = store.get_process_state(process.id)
            if state is None:
                raise MVE02Error("process state disappeared during follow-up")
            need = _load_open_need(
                store, process.id, state.state, environment_target,
            )
            if need is None:
                return _no_action(state.version)

            chosen_option, base_policy = mve01._choose_option(
                need["options"], need["hint"],
            )
            policy = "need_hint" if base_policy == "feedback_hint" else "default_first"
            decision_event = _append_mve(
                facade, process.id, mve01.MVE_DECISION_RECORDED,
                {
                    "need_id": need["need_id"],
                    "need_memory_id": need["need_memory_id"],
                    "need_created_event_id": need["need_created_event_id"],
                    "source_feedback_event_id": need["source_feedback_event_id"],
                    "source_feedback_memory_id": need["source_feedback_memory_id"],
                    "source_representation_memory_id": need[
                        "source_representation_memory_id"
                    ],
                    "source_input_id": need["source_input_id"],
                    "chosen_option": chosen_option, "policy": policy,
                    "expected": {"matched": True},
                },
                need["need_created_event_id"], need["source_input_id"],
            )
            action_id = str(uuid.uuid4())
            action_event = _append_mve(
                facade, process.id, mve01.MVE_ACTION_REQUESTED,
                {
                    "action_id": action_id, "option": chosen_option,
                    "need_id": need["need_id"],
                },
                decision_event.id, need["source_input_id"],
            )
            outcome = mve01._controlled_environment(chosen_option, need["target"])
            matched = bool(outcome["matched"])
            hint = outcome["hint"]
            outcome_event = _append_mve(
                facade, process.id, mve01.MVE_OUTCOME_RECORDED,
                {"action_id": action_id, "matched": matched, "hint": hint},
                action_event.id, need["source_input_id"],
            )
            verdict = "satisfied" if matched else "retry"
            feedback_event = _append_mve(
                facade, process.id, mve01.MVE_FEEDBACK_RECORDED,
                {
                    "action_id": action_id, "need_id": need["need_id"],
                    "option": chosen_option, "matched": matched,
                    "hint": hint, "verdict": verdict,
                },
                outcome_event.id, need["source_input_id"],
            )
            feedback_memory = facade.add_memory(
                process.id, mve01.MVE_FEEDBACK_MEMORY_KIND,
                canonical_json(
                    {
                        "schema": 1, "phase": "followup",
                        "need_id": need["need_id"],
                        "feedback_event_id": feedback_event.id,
                        "decision_event_id": decision_event.id,
                        "action_event_id": action_event.id,
                        "outcome_event_id": outcome_event.id,
                        "action_id": action_id, "chosen_option": chosen_option,
                        "environment_target": need["target"],
                        "matched": matched, "verdict": verdict, "hint": hint,
                    }
                ),
                source_event_id=feedback_event.id,
            )

            need_satisfied_event = None
            if matched:
                need_satisfied_event = _append_mve(
                    facade, process.id, MVE_NEED_SATISFIED,
                    {
                        "need_id": need["need_id"],
                        "need_memory_id": need["need_memory_id"],
                        "need_created_event_id": need["need_created_event_id"],
                        "feedback_event_id": feedback_event.id,
                        "feedback_memory_id": feedback_memory.id,
                        "action_id": action_id, "option": chosen_option,
                        "matched": True, "verdict": verdict,
                    },
                    feedback_event.id, need["source_input_id"],
                )
                facade.set_memory_status(need["need_memory_id"], "satisfied")
                new_state = dict(state.state)
                new_state[MVE02_STATE_KEY] = {
                    "schema": MVE02_STATE_SCHEMA, "open_need": None,
                    "last_followup": {
                        "need_id": need["need_id"],
                        "need_memory_id": need["need_memory_id"],
                        "need_created_event_id": need["need_created_event_id"],
                        "need_satisfied_event_id": need_satisfied_event.id,
                        "decision_event_id": decision_event.id,
                        "action_event_id": action_event.id,
                        "outcome_event_id": outcome_event.id,
                        "feedback_event_id": feedback_event.id,
                        "feedback_memory_id": feedback_memory.id,
                        "action_id": action_id, "chosen_option": chosen_option,
                        "matched": matched, "hint": hint, "verdict": verdict,
                    },
                }
                updated_state = facade.update_process_state(
                    process.id, new_state, state.version,
                )
                final_state_version = updated_state.version
            else:
                final_state_version = state.version

        return {
            "action_taken": True, "reason": None,
            "need_id": need["need_id"],
            "need_memory_id": need["need_memory_id"],
            "need_created_event_id": need["need_created_event_id"],
            "need_status": "satisfied" if matched else "active",
            "need_satisfied": matched,
            "need_satisfied_event_id": (
                None if need_satisfied_event is None else need_satisfied_event.id
            ),
            "chosen_option": chosen_option, "policy": policy,
            "action_id": action_id, "decision_event_id": decision_event.id,
            "action_event_id": action_event.id,
            "outcome_event_id": outcome_event.id,
            "feedback_event_id": feedback_event.id,
            "feedback_memory_id": feedback_memory.id,
            "matched": matched, "verdict": verdict, "hint": hint,
            "state_version": final_state_version,
        }
    finally:
        store.close()


def run_demo(db_path: str | os.PathLike[str], target: str = DEMO_TARGET,
             options: Sequence[str] = DEMO_OPTIONS) -> dict[str, Any]:
    """Run task -> follow-up on one fresh explicit file DB."""

    path = mve01._guard_db_path(db_path)
    normalized_options, normalized_target = mve01._validate_choice(options, target)
    _require_fresh(path)
    task_result = run_task(path, normalized_options, normalized_target)
    followup = run_followup(path, normalized_target)
    return {
        "experiment": MVE02_EXPERIMENT, "task": mve01.MVE_TASK_ACTION,
        "options": normalized_options, "target": normalized_target,
        "task_result": task_result, "followup": followup,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m seednode.mve02",
        description="MVE-02 Need-driven follow-up experiment",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)
    demo = subparsers.add_parser(
        "demo", help="run one fresh task and one Need-driven follow-up",
    )
    demo.add_argument("--db", required=True, help="explicit fresh temporary DB path")
    demo.add_argument(
        "--target", default=DEMO_TARGET, choices=DEMO_OPTIONS,
        help="controlled environment target (default: beta)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        result = run_demo(args.db, target=args.target)
    except (
        mve01.MVE01Error, StorageError, CognitionServiceError,
        CognitionContractError, OSError, sqlite3.Error,
    ) as exc:
        print(f"mve02 demo failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = ["DEMO_OPTIONS", "DEMO_TARGET", "MVE02Error", "MVE02_EXPERIMENT",
           "MVE02_STATE_KEY", "MVE_NEED_CREATED", "MVE_NEED_MEMORY_KIND",
           "MVE_NEED_SATISFIED", "main", "run_demo", "run_followup", "run_task"]
