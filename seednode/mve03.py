"""MVE-03: gap -> query Action -> persistent Observation -> choice.

MVE-01 helpers provide guard, bootstrap, Representation and option validation.
The read-only query's raw target is stored as an ``mve.observation``
Event/Memory; no schema, runtime, worker, model, network, or external tool.
"""

from __future__ import annotations

import argparse, json, os, sqlite3, sys, uuid
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Final

from . import mve01, mve02
from .cognition import CognitionContractError, Representation, canonical_json
from .cognition_service import CognitionService, CognitionServiceError
from .domain import Event, Process
from .runtime import RuntimeFacade
from .storage import SQLiteStore, StorageError

MVE03_EXPERIMENT: Final[str] = "mve-03"
MVE03_STATE_KEY: Final[str] = "mve03"
MVE03_STATE_SCHEMA: Final[int] = 1
MVE03_RUN_ID: Final[str] = "mve03-run"
MVE03_SOURCE_TYPE: Final[str] = "mve03"
MVE03_SOURCE_ID: Final[str] = "mve03"
MVE_OBSERVATION_RECORDED: Final[str] = "mve.observation.recorded"
MVE_OBSERVATION_MEMORY_KIND: Final[str] = "mve.observation"
MVE03_INFO_NEED_KIND: Final[str] = "missing_target"
MVE03_INFO_NEED_GOAL: Final[str] = "determine_target"
MVE03_TARGET_FIELD: Final[str] = "target"
MVE03_QUERY_ACTION: Final[str] = "query_target"
MVE03_CHOICE_ACTION: Final[str] = "probe_option"
MVE03_FAILURE: Final[str] = "observation_unavailable"
DEMO_OPTIONS: Final[tuple[str, ...]] = mve01.DEMO_OPTIONS
DEMO_TARGET: Final[str] = mve01.DEMO_TARGET


class MVE03Error(mve01.MVE01Error):
    """Raised when MVE-03 inputs or persisted query/choice state are invalid."""


def _append_mve(facade: RuntimeFacade, process_id: str, event_type: str,
                payload: Mapping[str, Any], caused_by: str, input_id: str) -> Event:
    return facade.append_event(
        process_id, event_type, payload, source_type=MVE03_SOURCE_TYPE,
        source_id=MVE03_SOURCE_ID, input_id=input_id,
        caused_by_event_id=caused_by,
    )


def _require_fresh(path: Path) -> None:
    if path.exists() and path.stat().st_size > 0:
        raise MVE03Error("MVE-03 requires a fresh, non-existing/empty DB path")


def _find_process(store: SQLiteStore) -> Process | None:
    processes = [p for p in store.list_processes()
                 if p.name == mve01.MVE_PROCESS_NAME]
    if len(processes) > 1:
        raise MVE03Error("multiple processes named 'mve-01' exist")
    return processes[0] if processes else None


def _mve03_context(state: Mapping[str, Any]) -> Mapping[str, Any] | None:
    context = state.get(MVE03_STATE_KEY)
    if context is not None and not isinstance(context, Mapping):
        raise MVE03Error("ProcessState['mve03'] must be a JSON object")
    return context


def _no_action(state_version: int | None, reason: str,
               mode: str | None = None) -> dict[str, Any]:
    return {"action_taken": False, "reason": reason, "mode": mode, "policy": None,
            "chosen_option": None, "target": None, "matched": None, "hint": None,
            "verdict": None, "state_version": state_version}


def _validate_inputs(options: Sequence[str], environment_target: str,
                     task_target: str | None, query_available: bool) -> tuple[list[str], str]:
    normalized, target = mve01._validate_choice(options, environment_target)
    if task_target is not None and (not isinstance(task_target, str) or task_target not in normalized):
        raise MVE03Error("task_target must be one of the supplied options")
    if not isinstance(query_available, bool): raise MVE03Error("query_available must be a boolean")
    return normalized, target


def _represented_target(representation: Representation, options: Sequence[str]) -> str | None:
    known = representation.known_content
    if not isinstance(known, Mapping):
        raise MVE03Error("representation known_content must be an object")
    present = [key for key in ("target", "known_target") if key in known]
    if not present:
        return None
    target = known[present[0]]
    if (any(known[key] != target for key in present[1:])
            or not isinstance(target, str) or target not in options):
        raise MVE03Error("represented target is invalid or conflicting")
    return target


def run_task(db_path: str | os.PathLike[str],
             options: Sequence[str] = DEMO_OPTIONS,
             environment_target: str = DEMO_TARGET,
             task_target: str | None = None,
             query_available: bool = True) -> dict[str, Any]:
    """Run one task cycle; query only when the Representation lacks a target."""

    path = mve01._guard_db_path(db_path)
    normalized, target = _validate_inputs(
        options, environment_target, task_target, query_available
    )
    _require_fresh(path)
    payload = mve01._task_payload(normalized)
    if task_target is not None:
        payload["target"] = task_target

    store = SQLiteStore(path)
    try:
        store.initialize()
        facade = RuntimeFacade(store)
        process, mechanism = mve01._ensure_bootstrap(store, facade)
        input_record = facade.submit_input(
            process.id, mve01.MVE_INPUT_KIND, payload,
            source_type=mve01.MVE_SOURCE_TYPE, source_id=mve01.MVE_SOURCE_ID,
        )
        service = CognitionService(store, process.id, MVE03_RUN_ID, mechanism.id)
        if not service.tick():
            reason = service.disabled_reason or "no pending input was consumed"
            raise MVE03Error(f"cognition tick did not complete MVE-03 input: {reason}")
        rep_event, rep_mem, representation = mve01._representation_for_input(
            store, process.id, input_record.id
        )
        represented_options = mve01._validated_represented_options(representation)
        if represented_options != normalized:
            raise MVE03Error("representation options do not match submitted options")

        with store.transaction():
            state = store.get_process_state(process.id)
            if state is None:
                raise MVE03Error("process state is missing for 'mve-01'")
            known_target = _represented_target(representation, represented_options)
            if known_target is not None:
                context = {
                    "mode": "known", "target": known_target,
                    "options": represented_options,
                    "source_representation_event_id": rep_event.id,
                    "source_representation_memory_id": rep_mem.id,
                    "source_input_id": input_record.id, "pending_choice": True,
                }
                new_state = dict(state.state)
                new_state[MVE03_STATE_KEY] = context
                updated = facade.update_process_state(
                    process.id, new_state, state.version
                )
                return {"mode": "known", "input_id": input_record.id,
                        "representation_memory_id": rep_mem.id,
                        "target": known_target, "options": represented_options,
                        "need_created": False, "need_id": None,
                        "observation_event_id": None,
                        "observation_memory_id": None,
                        "pending_choice": True, "state_version": updated.version}

            need_id = str(uuid.uuid4())
            need_record = {
                "schema": MVE03_STATE_SCHEMA, "need_id": need_id,
                "kind": MVE03_INFO_NEED_KIND, "goal": MVE03_INFO_NEED_GOAL,
                "target_field": MVE03_TARGET_FIELD, "options": represented_options,
                "source_input_id": input_record.id,
                "source_representation_event_id": rep_event.id,
                "source_representation_memory_id": rep_mem.id,
            }
            need_event = _append_mve(
                facade, process.id, mve02.MVE_NEED_CREATED, need_record,
                rep_event.id, input_record.id,
            )
            need_mem = facade.add_memory(
                process.id, mve02.MVE_NEED_MEMORY_KIND,
                canonical_json(need_record), source_event_id=need_event.id,
                status="active",
            )
            query_decision = _append_mve(
                facade, process.id, mve01.MVE_DECISION_RECORDED,
                {
                    "need_id": need_id, "need_memory_id": need_mem.id,
                    "need_created_event_id": need_event.id,
                    "policy": "missing_information",
                    "chosen_action": MVE03_QUERY_ACTION,
                    "action": MVE03_QUERY_ACTION,
                    "target_field": MVE03_TARGET_FIELD,
                    "source_input_id": input_record.id,
                    "source_representation_event_id": rep_event.id,
                    "source_representation_memory_id": rep_mem.id,
                },
                need_event.id, input_record.id,
            )
            query_action_id = str(uuid.uuid4())
            query_action = _append_mve(
                facade, process.id, mve01.MVE_ACTION_REQUESTED,
                {"action_id": query_action_id, "action": MVE03_QUERY_ACTION,
                 "chosen_action": MVE03_QUERY_ACTION, "read_only": True,
                 "target_field": MVE03_TARGET_FIELD, "need_id": need_id},
                query_decision.id, input_record.id,
            )
            outcome_payload = {"action_id": query_action_id,
                               "available": query_available,
                               "target_field": MVE03_TARGET_FIELD}
            if not query_available:
                outcome_payload["failure"] = MVE03_FAILURE
            query_outcome = _append_mve(
                facade, process.id, mve01.MVE_OUTCOME_RECORDED,
                outcome_payload, query_action.id, input_record.id,
            )
            common = {
                "info_need_id": need_id, "info_need_memory_id": need_mem.id,
                "options": represented_options,
                "source_input_id": input_record.id,
            }
            obs_event = obs_mem = sat_event = None
            if query_available:
                observation_payload = {
                    "schema": MVE03_STATE_SCHEMA,
                    "raw": {MVE03_TARGET_FIELD: target}, "target": target,
                    "target_field": MVE03_TARGET_FIELD,
                    "action_id": query_action_id,
                }
                obs_event = _append_mve(
                    facade, process.id, MVE_OBSERVATION_RECORDED,
                    observation_payload, query_outcome.id, input_record.id,
                )
                obs_mem = facade.add_memory(
                    process.id, MVE_OBSERVATION_MEMORY_KIND,
                    canonical_json(observation_payload),
                    source_event_id=obs_event.id, status="active",
                )
                sat_event = _append_mve(
                    facade, process.id, mve02.MVE_NEED_SATISFIED,
                    {"need_id": need_id, "need_memory_id": need_mem.id,
                     "need_created_event_id": need_event.id,
                     "observation_memory_id": obs_mem.id,
                     "observation_event_id": obs_event.id,
                     "action_id": query_action_id, "verdict": "satisfied"},
                    obs_event.id, input_record.id,
                )
                facade.set_memory_status(need_mem.id, "satisfied")
                context = {**common, "mode": "observation",
                           "observation_memory_id": obs_mem.id,
                           "observation_event_id": obs_event.id,
                           "pending_choice": True}
            else:
                context = {**common, "mode": "unavailable",
                           "pending_choice": False, "failure": MVE03_FAILURE}
            new_state = dict(state.state)
            new_state[MVE03_STATE_KEY] = context
            updated = facade.update_process_state(
                process.id, new_state, state.version
            )
            return {
                "mode": "observation" if query_available else "unavailable",
                "input_id": input_record.id,
                "representation_memory_id": rep_mem.id,
                "need_created": True, "need_id": need_id,
                "need_memory_id": need_mem.id,
                "need_status": "satisfied" if query_available else "active",
                "need_satisfied": query_available,
                "query_available": query_available,
                "query_action_id": query_action_id,
                "observation_event_id": None if obs_event is None else obs_event.id,
                "observation_memory_id": None if obs_mem is None else obs_mem.id,
                "pending_choice": query_available,
                "failure": None if query_available else MVE03_FAILURE,
                "state_version": updated.version,
            }
    finally:
        store.close()


def run_choice(db_path: str | os.PathLike[str]) -> dict[str, Any]:
    """Choose from a pending Observation/known target without Input or tick()."""

    path = mve01._guard_db_path(db_path)
    store = SQLiteStore(path)
    try:
        store.open_existing()
        process = _find_process(store)
        if process is None:
            return _no_action(None, "no_choice_context")
        state = store.get_process_state(process.id)
        context = None if state is None else _mve03_context(state.state)
        if state is None or context is None:
            return _no_action(None if state is None else state.version,
                              "no_choice_context")
        if context.get("pending_choice") is not True:
            mode = context.get("mode")
            reason = ("no_observation_target" if mode == "unavailable"
                      else "no_choice_context")
            return _no_action(state.version, reason,
                              mode if isinstance(mode, str) else None)

        facade = RuntimeFacade(store)
        with store.transaction():
            state = store.get_process_state(process.id)
            if state is None:
                raise MVE03Error("process state disappeared during choice")
            context = _mve03_context(state.state)
            if context is None or context.get("pending_choice") is not True:
                raise MVE03Error("pending choice context changed during choice")
            mode = context.get("mode")
            observation_mem_id = observation_event_id = None
            need_id = context.get("info_need_id")
            source_input_id = context.get("source_input_id")
            if not isinstance(source_input_id, str) or not source_input_id.strip():
                raise MVE03Error("choice context has no source_input_id")
            if mode == "observation":
                observation_mem_id = context.get("observation_memory_id")
                observation_event_id = context.get("observation_event_id")
                if not isinstance(observation_mem_id, str) or not isinstance(
                    observation_event_id, str
                ):
                    raise MVE03Error("observation choice context has invalid IDs")
                memory = store.get_memory(observation_mem_id)
                if (
                    memory is None or memory.process_id != process.id
                    or memory.kind != MVE_OBSERVATION_MEMORY_KIND
                    or memory.status != "active"
                    or memory.source_event_id != observation_event_id
                ):
                    raise MVE03Error("pending Observation Memory is invalid or inactive")
                try:
                    observation = json.loads(memory.content)
                except (TypeError, ValueError) as exc:
                    raise MVE03Error("Observation Memory content is not valid JSON") from exc
                if not isinstance(observation, Mapping):
                    raise MVE03Error("Observation Memory content must be a JSON object")
                raw_target = observation.get("target")
                if not isinstance(raw_target, str):
                    raise MVE03Error("Observation Memory has no string target")
                options, target = mve01._validate_choice(
                    context.get("options"), raw_target
                )
                policy = "observed_target"
            elif mode == "known":
                raw_target = context.get("target")
                if not isinstance(raw_target, str):
                    raise MVE03Error("known choice context has no string target")
                options, target = mve01._validate_choice(
                    context.get("options"), raw_target
                )
                policy = "known_target"
                need_id = None
            else:
                raise MVE03Error("pending choice has an unsupported mode")

            chosen_option = target
            decision_payload = {
                "mode": mode, "policy": policy,
                "chosen_action": MVE03_CHOICE_ACTION,
                "action": MVE03_CHOICE_ACTION,
                "chosen_option": chosen_option, "target": target,
                "source_input_id": source_input_id,
                "expected": {"matched": True},
            }
            if mode == "observation":
                decision_payload.update({
                    "observation_memory_id": observation_mem_id,
                    "observation_event_id": observation_event_id,
                    "need_id": need_id,
                    "need_memory_id": context.get("info_need_memory_id"),
                })
                cause = observation_event_id
            else:
                decision_payload.update({
                    "source_representation_event_id": context.get(
                        "source_representation_event_id"
                    ),
                    "source_representation_memory_id": context.get(
                        "source_representation_memory_id"
                    ),
                })
                cause = context.get("source_representation_event_id")
                if not isinstance(cause, str):
                    raise MVE03Error("known choice context has no representation event")

            decision_event = _append_mve(
                facade, process.id, mve01.MVE_DECISION_RECORDED,
                decision_payload, cause, source_input_id,
            )
            action_id = str(uuid.uuid4())
            action_event = _append_mve(
                facade, process.id, mve01.MVE_ACTION_REQUESTED,
                {"action_id": action_id, "action": MVE03_CHOICE_ACTION,
                 "chosen_action": MVE03_CHOICE_ACTION,
                 "option": chosen_option},
                decision_event.id, source_input_id,
            )
            outcome = mve01._controlled_environment(chosen_option, target)
            matched = bool(outcome["matched"])
            hint = outcome["hint"]
            outcome_event = _append_mve(
                facade, process.id, mve01.MVE_OUTCOME_RECORDED,
                {"action_id": action_id, "matched": matched, "hint": hint},
                action_event.id, source_input_id,
            )
            verdict = "satisfied" if matched else "retry"
            feedback_event = _append_mve(
                facade, process.id, mve01.MVE_FEEDBACK_RECORDED,
                {"action_id": action_id, "option": chosen_option,
                 "need_id": need_id, "matched": matched,
                 "hint": hint, "verdict": verdict},
                outcome_event.id, source_input_id,
            )
            feedback_memory = facade.add_memory(
                process.id, mve01.MVE_FEEDBACK_MEMORY_KIND,
                canonical_json({
                    "schema": 1, "phase": "choice", "mode": mode,
                    "policy": policy, "need_id": need_id,
                    "feedback_event_id": feedback_event.id, "action_id": action_id,
                    "chosen_option": chosen_option, "environment_target": target,
                    "matched": matched, "verdict": verdict, "hint": hint,
                    "observation_memory_id": observation_mem_id,
                }),
                source_event_id=feedback_event.id,
            )
            new_context = dict(context)
            new_context["pending_choice"] = False
            new_context["last_choice"] = {
                "mode": mode, "policy": policy, "chosen_option": chosen_option,
                "action_id": action_id, "feedback_event_id": feedback_event.id,
                "feedback_memory_id": feedback_memory.id, "matched": matched,
                "hint": hint, "verdict": verdict,
            }
            new_state = dict(state.state)
            new_state[MVE03_STATE_KEY] = new_context
            updated_state = facade.update_process_state(
                process.id, new_state, state.version
            )

        return {"action_taken": True, "reason": None, "mode": mode,
                "policy": policy, "chosen_option": chosen_option, "target": target,
                "matched": matched, "hint": hint, "verdict": verdict,
                "action_id": action_id, "decision_event_id": decision_event.id,
                "action_event_id": action_event.id, "outcome_event_id": outcome_event.id,
                "feedback_event_id": feedback_event.id,
                "feedback_memory_id": feedback_memory.id,
                "observation_memory_id": observation_mem_id,
                "observation_event_id": observation_event_id,
                "need_id": need_id, "state_version": updated_state.version}
    finally:
        store.close()


def run_demo(db_path: str | os.PathLike[str], target: str = DEMO_TARGET,
             options: Sequence[str] = DEMO_OPTIONS, task_target: str | None = None,
             query_available: bool = True) -> dict[str, Any]:
    """Run one task and one choice on a fresh explicit file DB."""

    path = mve01._guard_db_path(db_path)
    normalized, normalized_target = _validate_inputs(options, target, task_target, query_available)
    _require_fresh(path)
    task_result = run_task(path, normalized, normalized_target, task_target, query_available)
    choice_result = run_choice(path)
    return {"experiment": MVE03_EXPERIMENT, "task": mve01.MVE_TASK_ACTION,
            "options": normalized, "target": normalized_target,
            "task_target": task_target, "query_available": query_available,
            "task_result": task_result, "choice": choice_result}


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m seednode.mve03",
                                     description="MVE-03 query / Observation / choice experiment")
    subparsers = parser.add_subparsers(dest="command", required=True)
    demo = subparsers.add_parser("demo", help="run one fresh task and one choice")
    demo.add_argument("--db", required=True, help="explicit fresh temporary DB path")
    demo.add_argument("--target", default=DEMO_TARGET, choices=DEMO_OPTIONS,
                      help="controlled environment target (default: beta)")
    demo.add_argument("--task-target", default=None, choices=DEMO_OPTIONS,
                      help="target already supplied in the task (known-target control)")
    demo.add_argument("--query-unavailable", action="store_true",
                      help="simulate an unavailable query without fabrication")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        result = run_demo(args.db, target=args.target,
                          task_target=args.task_target,
                          query_available=not args.query_unavailable)
    except (mve01.MVE01Error, StorageError, CognitionServiceError,
            CognitionContractError, OSError, sqlite3.Error) as exc:
        print(f"mve03 demo failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
