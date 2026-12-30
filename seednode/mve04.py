"""MVE-04: Feedback updates a persistent policy Memory, with reset control.

Each trial adds a new task Input and uses the existing ``CognitionService``
tick for structural Representation.  Selection comes only from the active
``mve.policy`` Memory (or the first option when none is active), never from
MVE-01's prior feedback hint.  A retry learns a new policy revision; a reset
supersedes the active policy and returns future trials to the default.
No schema, runtime, worker, model, network, or external tool is added.
"""

from __future__ import annotations

import argparse, json, os, sqlite3, sys, uuid
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Final

from . import mve01
from .cognition import CognitionContractError, canonical_json
from .cognition_service import CognitionService, CognitionServiceError
from .domain import Event, Process
from .runtime import RuntimeFacade
from .storage import SQLiteStore, StorageError


MVE04_EXPERIMENT: Final[str] = "mve-04"
MVE04_STATE_KEY: Final[str] = "mve04"
MVE04_RUN_ID: Final[str] = "mve04-run"
MVE04_SOURCE_TYPE: Final[str] = "mve04"
MVE04_SOURCE_ID: Final[str] = "mve04"
MVE_POLICY_UPDATED: Final[str] = "mve.policy.updated"
MVE_POLICY_RESET: Final[str] = "mve.policy.reset"
MVE_POLICY_MEMORY_KIND: Final[str] = "mve.policy"
DEMO_OPTIONS: Final[tuple[str, ...]] = mve01.DEMO_OPTIONS
DEMO_TARGET: Final[str] = mve01.DEMO_TARGET


class MVE04Error(mve01.MVE01Error):
    """Raised when MVE-04 inputs or persisted policy state are invalid."""


def _append_mve(facade: RuntimeFacade, process_id: str, event_type: str,
                payload: Mapping[str, Any], caused_by: str,
                input_id: str | None) -> Event:
    return facade.append_event(
        process_id, event_type, payload, source_type=MVE04_SOURCE_TYPE,
        source_id=MVE04_SOURCE_ID, input_id=input_id,
        caused_by_event_id=caused_by,
    )


def _require_fresh(path: Path) -> None:
    if path.exists() and path.stat().st_size > 0:
        raise MVE04Error("MVE-04 demo requires a fresh, non-existing/empty DB path")


def _find_process(store: SQLiteStore) -> Process | None:
    processes = [p for p in store.list_processes()
                 if p.name == mve01.MVE_PROCESS_NAME]
    if len(processes) > 1:
        raise MVE04Error("multiple processes named 'mve-01' exist")
    return processes[0] if processes else None


def _mve04_context(state: Mapping[str, Any]) -> Mapping[str, Any] | None:
    context = state.get(MVE04_STATE_KEY)
    if context is not None and not isinstance(context, Mapping):
        raise MVE04Error("ProcessState['mve04'] must be a JSON object")
    return context


def _load_policy(store: SQLiteStore, process_id: str, memory_id: str,
                 options: Sequence[str] | None = None) -> dict[str, Any]:
    memory = store.get_memory(memory_id)
    if (
        memory is None or memory.process_id != process_id
        or memory.kind != MVE_POLICY_MEMORY_KIND or memory.status != "active"
    ):
        raise MVE04Error("active policy Memory is missing, inactive, or has wrong kind")
    try:
        content = json.loads(memory.content)
    except (TypeError, ValueError) as exc:
        raise MVE04Error("active policy Memory content is not valid JSON") from exc
    if not isinstance(content, Mapping):
        raise MVE04Error("active policy Memory content must be a JSON object")
    policy_id = content.get("policy_id")
    revision = content.get("revision")
    preferred = content.get("preferred_option")
    if not isinstance(policy_id, str) or not policy_id.strip():
        raise MVE04Error("active policy has invalid policy_id")
    if isinstance(revision, bool) or not isinstance(revision, int) or revision < 1:
        raise MVE04Error("active policy has invalid revision")
    policy_options = mve01._normalize_options(content.get("options"))
    if not isinstance(preferred, str) or preferred not in policy_options:
        raise MVE04Error("active policy preferred_option is invalid")
    if options is not None and policy_options != list(options):
        raise MVE04Error("active policy options do not match current task options")
    source_event_id = memory.source_event_id
    if not isinstance(source_event_id, str) or not source_event_id.strip():
        raise MVE04Error("active policy Memory has no source event")
    return {"memory_id": memory.id, "policy_id": policy_id,
            "revision": revision, "preferred_option": preferred,
            "options": policy_options, "source_event_id": source_event_id}


def run_trial(db_path: str | os.PathLike[str],
              options: Sequence[str] = DEMO_OPTIONS,
              environment_target: str = DEMO_TARGET,
              learn_policy: bool = True) -> dict[str, Any]:
    """Run one new-Input trial; choose from active policy Memory or first option."""

    path = mve01._guard_db_path(db_path)
    normalized, target = mve01._validate_choice(options, environment_target)
    if not isinstance(learn_policy, bool):
        raise MVE04Error("learn_policy must be a boolean")
    store = SQLiteStore(path)
    try:
        if path.exists() and path.stat().st_size > 0:
            store.open_existing()
        else:
            store.initialize()
        facade = RuntimeFacade(store)
        process, mechanism = mve01._ensure_bootstrap(store, facade)
        if store.list_pending_cognition_inputs(process.id, MVE04_RUN_ID):
            raise MVE04Error("unprocessed cognition input exists for 'mve-01'")
        input_record = facade.submit_input(
            process.id, mve01.MVE_INPUT_KIND, mve01._task_payload(normalized),
            source_type=mve01.MVE_SOURCE_TYPE, source_id=mve01.MVE_SOURCE_ID,
        )
        service = CognitionService(store, process.id, MVE04_RUN_ID, mechanism.id)
        if not service.tick():
            reason = service.disabled_reason or "no pending input was consumed"
            raise MVE04Error(f"cognition tick did not complete MVE-04 input: {reason}")
        rep_event, rep_mem, representation = mve01._representation_for_input(
            store, process.id, input_record.id
        )
        represented_options = mve01._validated_represented_options(representation)
        if represented_options != normalized:
            raise MVE04Error("representation options do not match submitted options")

        with store.transaction():
            state = store.get_process_state(process.id)
            if state is None:
                raise MVE04Error("process state is missing for 'mve-01'")
            context = _mve04_context(state.state)
            active_id = None if context is None else context.get("active_policy_memory_id")
            if active_id is not None and (
                not isinstance(active_id, str) or not active_id.strip()
            ):
                raise MVE04Error("active_policy_memory_id is invalid")
            policy = None if active_id is None else _load_policy(
                store, process.id, active_id, represented_options
            )
            if policy is not None:
                policy_basis = "policy_memory"
                chosen_option = policy["preferred_option"]
                used_policy_id = policy["memory_id"]
                policy_id = policy["policy_id"]
                revision = policy["revision"]
            else:
                policy_basis = "default_first"
                chosen_option = represented_options[0]
                used_policy_id = None
                policy_id = None
                revision = 0
            trial_number = len(store.list_inputs(process.id))

            decision_payload = {
                "input_id": input_record.id,
                "representation_event_id": rep_event.id,
                "representation_memory_id": rep_mem.id,
                "policy_basis": policy_basis,
                "chosen_option": chosen_option,
                "expected": {"matched": True},
            }
            if policy is not None:
                decision_payload.update({
                    "policy_memory_id": used_policy_id,
                    "policy_id": policy_id,
                    "policy_revision": revision,
                })
            decision_event = _append_mve(
                facade, process.id, mve01.MVE_DECISION_RECORDED,
                decision_payload, rep_event.id, input_record.id,
            )
            action_id = str(uuid.uuid4())
            action_event = _append_mve(
                facade, process.id, mve01.MVE_ACTION_REQUESTED,
                {"action_id": action_id, "option": chosen_option},
                decision_event.id, input_record.id,
            )
            outcome = mve01._controlled_environment(chosen_option, target)
            matched = bool(outcome["matched"])
            hint = outcome["hint"]
            outcome_event = _append_mve(
                facade, process.id, mve01.MVE_OUTCOME_RECORDED,
                {"action_id": action_id, "matched": matched, "hint": hint},
                action_event.id, input_record.id,
            )
            verdict = "satisfied" if matched else "retry"
            feedback_event = _append_mve(
                facade, process.id, mve01.MVE_FEEDBACK_RECORDED,
                {"action_id": action_id, "option": chosen_option,
                 "matched": matched, "hint": hint, "verdict": verdict},
                outcome_event.id, input_record.id,
            )
            feedback_memory = facade.add_memory(
                process.id, mve01.MVE_FEEDBACK_MEMORY_KIND,
                canonical_json({
                    "schema": 1, "phase": "trial", "trial": trial_number,
                    "feedback_event_id": feedback_event.id,
                    "action_id": action_id, "chosen_option": chosen_option,
                    "environment_target": target, "matched": matched,
                    "verdict": verdict, "hint": hint,
                    "policy_basis": policy_basis,
                    "policy_memory_id": used_policy_id,
                }),
                source_event_id=feedback_event.id,
            )

            active_after = used_policy_id
            policy_id_after = policy_id
            revision_after = revision
            policy_updated = False
            new_policy_memory = None
            if learn_policy and verdict == "retry" and hint in represented_options:
                new_policy_id = policy_id if policy is not None else str(uuid.uuid4())
                new_revision = revision + 1 if policy is not None else 1
                policy_payload = {
                    "schema": 1, "policy_id": new_policy_id,
                    "revision": new_revision, "preferred_option": hint,
                    "options": represented_options,
                    "source_feedback_event_id": feedback_event.id,
                    "source_feedback_memory_id": feedback_memory.id,
                    "source_input_id": input_record.id,
                }
                if policy is not None:
                    facade.set_memory_status(used_policy_id, "superseded")
                policy_event = _append_mve(
                    facade, process.id, MVE_POLICY_UPDATED, policy_payload,
                    feedback_event.id, input_record.id,
                )
                new_policy_memory = facade.add_memory(
                    process.id, MVE_POLICY_MEMORY_KIND,
                    canonical_json(policy_payload),
                    source_event_id=policy_event.id, status="active",
                )
                active_after = new_policy_memory.id
                policy_id_after = new_policy_id
                revision_after = new_revision
                policy_updated = True

            new_state = dict(state.state)
            new_state[MVE04_STATE_KEY] = {
                "active_policy_memory_id": active_after,
                "policy_id": policy_id_after,
                "policy_revision": revision_after,
                "revision": revision_after,
                "last_trial": {
                    "trial": trial_number, "input_id": input_record.id,
                    "representation_memory_id": rep_mem.id,
                    "policy_basis": policy_basis,
                    "policy_memory_id": used_policy_id,
                    "chosen_option": chosen_option, "matched": matched,
                    "verdict": verdict,
                    "feedback_event_id": feedback_event.id,
                    "feedback_memory_id": feedback_memory.id,
                    "policy_updated": policy_updated,
                    "new_policy_memory_id": (
                        None if new_policy_memory is None else new_policy_memory.id
                    ),
                },
            }
            updated = facade.update_process_state(
                process.id, new_state, state.version
            )

        return {
            "trial": trial_number, "input_id": input_record.id,
            "representation_event_id": rep_event.id,
            "representation_memory_id": rep_mem.id,
            "policy_basis": policy_basis, "policy_memory_id": used_policy_id,
            "chosen_option": chosen_option, "matched": matched,
            "hint": hint, "verdict": verdict, "action_id": action_id,
            "decision_event_id": decision_event.id,
            "action_event_id": action_event.id,
            "outcome_event_id": outcome_event.id,
            "feedback_event_id": feedback_event.id,
            "feedback_memory_id": feedback_memory.id,
            "policy_updated": policy_updated,
            "new_policy_memory_id": (
                None if new_policy_memory is None else new_policy_memory.id
            ),
            "active_policy_memory_id": active_after,
            "policy_id": policy_id_after, "policy_revision": revision_after,
            "state_version": updated.version,
        }
    finally:
        store.close()


def reset_policy(db_path: str | os.PathLike[str]) -> dict[str, Any]:
    """Supersede the active policy, clear the pointer, and bump state if present."""

    path = mve01._guard_db_path(db_path)
    store = SQLiteStore(path)
    try:
        store.open_existing()
        process = _find_process(store)
        if process is None:
            return {"reset": False, "reason": "no_active_policy",
                    "policy_id": None, "policy_revision": None,
                    "policy_memory_id": None, "reset_event_id": None,
                    "state_version": None}
        state = store.get_process_state(process.id)
        context = None if state is None else _mve04_context(state.state)
        active_id = None if context is None else context.get("active_policy_memory_id")
        if active_id is None:
            return {"reset": False, "reason": "no_active_policy",
                    "policy_id": None, "policy_revision": None,
                    "policy_memory_id": None, "reset_event_id": None,
                    "state_version": None if state is None else state.version}
        if not isinstance(active_id, str) or not active_id.strip():
            raise MVE04Error("active_policy_memory_id is invalid")

        facade = RuntimeFacade(store)
        with store.transaction():
            state = store.get_process_state(process.id)
            context = None if state is None else _mve04_context(state.state)
            active_id = None if context is None else context.get("active_policy_memory_id")
            if state is None or context is None or not isinstance(active_id, str):
                raise MVE04Error("active policy state changed during reset")
            policy = _load_policy(store, process.id, active_id)
            facade.set_memory_status(active_id, "superseded")
            reset_event = _append_mve(
                facade, process.id, MVE_POLICY_RESET,
                {"policy_id": policy["policy_id"], "revision": policy["revision"],
                 "policy_memory_id": active_id, "reason": "reset"},
                policy["source_event_id"],
                context.get("last_trial", {}).get("input_id")
                if isinstance(context.get("last_trial"), Mapping) else None,
            )
            new_context = dict(context)
            new_context["active_policy_memory_id"] = None
            new_context["policy_id"] = None
            new_context["policy_revision"] = 0
            new_context["revision"] = 0
            new_context["last_policy_reset"] = {
                "policy_id": policy["policy_id"],
                "policy_revision": policy["revision"],
                "policy_memory_id": active_id,
                "reset_event_id": reset_event.id,
            }
            new_state = dict(state.state)
            new_state[MVE04_STATE_KEY] = new_context
            updated = facade.update_process_state(
                process.id, new_state, state.version
            )
        return {"reset": True, "reason": None,
                "policy_id": policy["policy_id"],
                "policy_revision": policy["revision"],
                "policy_memory_id": active_id,
                "reset_event_id": reset_event.id,
                "state_version": updated.version}
    finally:
        store.close()


def run_demo(db_path: str | os.PathLike[str], target: str = DEMO_TARGET,
             options: Sequence[str] = DEMO_OPTIONS,
             reset: bool = False) -> dict[str, Any]:
    """Run trial1 -> optional reset -> trial2 on a fresh explicit file DB."""

    path = mve01._guard_db_path(db_path)
    normalized, normalized_target = mve01._validate_choice(options, target)
    if not isinstance(reset, bool):
        raise MVE04Error("reset must be a boolean")
    _require_fresh(path)
    trials = [run_trial(path, normalized, normalized_target, learn_policy=True)]
    reset_result = reset_policy(path) if reset else None
    trials.append(run_trial(path, normalized, normalized_target,
                            learn_policy=not reset))
    return {"experiment": MVE04_EXPERIMENT, "target": normalized_target,
            "options": normalized, "reset": reset_result, "trials": trials}


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m seednode.mve04",
                                     description="MVE-04 policy Memory experiment")
    subparsers = parser.add_subparsers(dest="command", required=True)
    demo = subparsers.add_parser("demo", help="run trial1 -> reset? -> trial2")
    demo.add_argument("--db", required=True, help="explicit fresh temporary DB path")
    demo.add_argument("--target", default=DEMO_TARGET, choices=DEMO_OPTIONS,
                      help="controlled environment target (default: beta)")
    demo.add_argument("--reset-after-first", action="store_true",
                      help="reset the learned policy between the two trials")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        result = run_demo(args.db, target=args.target,
                          reset=args.reset_after_first)
    except (mve01.MVE01Error, StorageError, CognitionServiceError,
            CognitionContractError, OSError, sqlite3.Error) as exc:
        print(f"mve04 demo failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
