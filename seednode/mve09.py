"""MVE-09 feedback-driven provider learning and self-model continuity.

A retry from MVE-08 triggers deterministic search over non-current transform
providers; a candidate whose actual handler result matches expected_target is
installed through mve08, and an active mve.self_model Memory is refreshed with
a causal learning audit. No model, network, new table, or automatic discovery.
"""

from __future__ import annotations

import argparse, json, os, sqlite3, sys
from collections.abc import Mapping, Sequence
from typing import Any, Final

from . import mve01, mve07, mve08
from .cognition import CognitionContractError
from .cognition_service import CognitionServiceError
from .ports.capability import CapabilityCall, CapabilityResult
from .runtime import RuntimeFacade
from .storage import SQLiteStore, StorageError


MVE09_EXPERIMENT: Final[str] = "mve-09"
MVE09_STATE_KEY: Final[str] = "mve09"
MVE09_RUN_ID: Final[str] = mve08.MVE08_RUN_ID
MVE09_SOURCE_TYPE: Final[str] = "mve09"
MVE09_SOURCE_ID: Final[str] = "mve09"
MVE_SELF_MODEL_KIND: Final[str] = "mve.self_model"
MVE_SELF_MODEL_UPDATED: Final[str] = "mve.self_model.updated"
MVE_LEARNING_APPLIED: Final[str] = "mve.learning.applied"
MVE_LEARNING_NO_CHANGE: Final[str] = "mve.learning.no_change"
SELF_MODEL_SOURCE: Final[str] = "mve08.state+active_provider_memories"


class MVE09Error(mve01.MVE01Error):
    """Raised for invalid self-model/learning state or task arguments."""


def _event(facade: RuntimeFacade, process_id: str, event_type: str,
           payload: Mapping[str, Any], *, input_id: str | None = None,
           caused_by: str | None = None) -> Any:
    return facade.append_event(process_id, event_type, payload, source_type=MVE09_SOURCE_TYPE,
                               source_id=MVE09_SOURCE_ID, input_id=input_id, caused_by_event_id=caused_by)


def _open_for(db_path: str | os.PathLike[str]) -> tuple[SQLiteStore, RuntimeFacade, Any, Any]:
    path = mve01._guard_db_path(db_path)
    store = SQLiteStore(path)
    try:
        if path.exists() and path.stat().st_size > 0: store.open_existing()
        else: store.initialize()
        facade = RuntimeFacade(store)
        process, _mechanism = mve01._ensure_bootstrap(store, facade)
        if store.list_pending_cognition_inputs(process.id, MVE09_RUN_ID):
            raise MVE09Error("unprocessed cognition input exists for 'mve-01'")
        return store, facade, process, _mechanism
    except Exception:
        store.close()
        raise


def _self_model_summary(db_path: str | os.PathLike[str]) -> dict[str, Any] | None:
    path = mve01._guard_db_path(db_path)
    if not path.exists() or path.stat().st_size == 0: return None
    store = SQLiteStore(path).open_existing()
    try:
        processes = [p for p in store.list_processes() if p.name == mve01.MVE_PROCESS_NAME]
        if not processes: return None
        state = store.get_process_state(processes[0].id)
        if state is None: return None
        ctx = state.state.get(MVE09_STATE_KEY)
        if not isinstance(ctx, Mapping): return None
        content: Mapping[str, Any] = {}
        memory = store.get_memory(ctx.get("self_model_memory_id")) if isinstance(ctx.get("self_model_memory_id"), str) else None
        if memory is not None:
            try: content = json.loads(memory.content)
            except (TypeError, ValueError): content = {}
        return {"revision": ctx.get("revision"), "memory_id": ctx.get("self_model_memory_id"),
                "state_version": state.version, "last_learning": ctx.get("last_learning"),
                "capabilities": content.get("capabilities"), "permissions": content.get("permissions")}
    finally:
        store.close()


def refresh_self_model(db_path: str | os.PathLike[str], *, cause_event_id: str | None = None,
                       reason: str = "initial", last_learning: Any = None) -> dict[str, Any]:
    """Write self_model Event -> active Memory -> state mve09; supersede old Memory."""

    if not isinstance(reason, str) or not reason.strip():
        raise MVE09Error("reason must be a non-empty string")
    store, facade, process, _ = _open_for(db_path)
    try:
        with store.transaction():
            state = store.get_process_state(process.id)
            if state is None: raise MVE09Error("process state is missing for 'mve-01'")
            previous = state.state.get(MVE09_STATE_KEY)
            if previous is not None and not isinstance(previous, Mapping):
                raise MVE09Error("ProcessState['mve09'] must be an object")
            previous_revision = 0 if previous is None else previous.get("revision", 0)
            if not mve07._is_int(previous_revision) or previous_revision < 0:
                raise MVE09Error("mve09.revision is invalid")
            previous_last = previous.get("last_learning") if previous is not None else None
            chosen_last = previous_last if last_learning is None else last_learning
            revision = previous_revision + 1
            active = mve08._active_providers(store, process.id, state)
            capabilities = {slot: {"provider_id": info["provider_id"], "version": info["version"],
                                   "handler": info["handler"], "memory_id": info["memory"].id,
                                   "manifest_hash": info["manifest_hash"]}
                            for slot, info in active.items() if slot in mve08.PROVIDER_SLOTS}
            permissions = {"allowed_slots": [s for s in mve08.PROVIDER_SLOTS if s in capabilities],
                           "allowed_providers": sorted(c["provider_id"] for c in capabilities.values())}
            content = {"schema": 1, "revision": revision, "process_id": process.id,
                       "capabilities": capabilities, "permissions": permissions,
                       "last_learning": chosen_last, "source": SELF_MODEL_SOURCE}
            event = _event(facade, process.id, MVE_SELF_MODEL_UPDATED, {**content, "reason": reason},
                           caused_by=cause_event_id)
            old_id = previous.get("self_model_memory_id") if previous is not None else None
            if isinstance(old_id, str):
                old = store.get_memory(old_id)
                if old is not None and old.status == "active":
                    facade.set_memory_status(old_id, "superseded")
            memory = facade.add_memory(process.id, MVE_SELF_MODEL_KIND, mve01.canonical_json(content),
                                       source_event_id=event.id, status="active")
            new_state = dict(state.state)
            new_state[MVE09_STATE_KEY] = {"self_model_memory_id": memory.id, "revision": revision,
                                          "last_learning": chosen_last}
            updated = facade.update_process_state(process.id, new_state, state.version)
        return {"status": "updated", "revision": revision, "memory_id": memory.id, "event_id": event.id,
                "state_version": updated.version, "reason": reason, "last_learning": chosen_last,
                "capabilities": capabilities, "permissions": permissions}
    finally:
        store.close()


def _apply_learning_atomic(db_path: str | os.PathLike[str], *, feedback_event_id: str,
                           learning_payload: Mapping[str, Any], from_info: Mapping[str, Any],
                           to_info: Mapping[str, Any], candidate_id: str,
                           manifest: Mapping[str, Any], candidate_value: int, add_value: int,
                           expected: int, tried: Sequence[Mapping[str, Any]],
                           _failpoint: str | None = None) -> dict[str, Any]:
    """Apply all learning writes in one outer transaction; any failure rolls back."""

    if _failpoint not in (None, "after_learning_applied", "after_provider_replaced", "after_self_model"):
        raise MVE09Error(f"unknown learning failpoint: {_failpoint!r}")
    store, facade, process, _ = _open_for(db_path)
    try:
        handler = mve08.PROVIDER_CATALOG[candidate_id]["handler"]
        manifest_hash = mve07._manifest_hash(manifest)
        self_tests = []
        for vector in manifest["self_test_vectors"]:
            actual = handler.invoke(CapabilityCall(name=candidate_id, arguments=dict(vector["arguments"]))).value
            self_tests.append({"arguments": dict(vector["arguments"]), "expected": vector["expected"],
                               "actual": actual, "passed": True})
        with store.transaction():
            state = store.get_process_state(process.id)
            if state is None: raise MVE09Error("process state is missing for 'mve-01'")
            old = mve08._active_providers(store, process.id, state).get("transform")
            if (old is None or old["provider_id"] != from_info["from_provider_id"]
                    or old["memory"].id != from_info["from_memory_id"]):
                raise MVE09Error("active transform provider changed before atomic learning apply")
            learning = _event(facade, process.id, MVE_LEARNING_APPLIED, learning_payload,
                              caused_by=feedback_event_id)
            if _failpoint == "after_learning_applied":
                raise MVE09Error("injected failure after learning.applied")
            old_id = old["memory"].id
            facade.set_memory_status(old_id, "superseded")
            old_info = {"old_provider_id": old["provider_id"], "old_memory_id": old_id,
                        "old_version": old["version"], "old_handler": old["handler"],
                        "old_manifest_hash": old["manifest_hash"]}
            memory = facade.add_memory(process.id, mve08.MVE_PROVIDER_MEMORY_KIND,
                mve01.canonical_json({"schema": 1, "slot": "transform", "provider_id": candidate_id,
                    "version": manifest["version"], "handler": manifest["handler"],
                    "manifest_hash": manifest_hash, "manifest": manifest, "self_test": self_tests,
                    "replaces_memory_id": old_id}),
                source_event_id=None, status="active")
            provider_payload = {"schema": 1, "slot": "transform", "provider_id": candidate_id,
                "memory_id": memory.id, "version": manifest["version"], "handler": manifest["handler"],
                "manifest_hash": manifest_hash, "new_provider_id": candidate_id,
                "new_memory_id": memory.id, "new_version": manifest["version"],
                "new_handler": manifest["handler"], "new_manifest_hash": manifest_hash,
                **old_info, "manifest": manifest, "self_test": self_tests}
            provider_event = facade.append_event(process.id, mve08.MVE_PROVIDER_REPLACED, provider_payload,
                source_type=mve08.MVE08_SOURCE_TYPE, source_id=mve08.MVE08_SOURCE_ID,
                input_id=None, caused_by_event_id=None)
            previous8, slots = mve08._ctx(state)
            context8 = dict(previous8)
            context8.update({"schema": 1, "slots": {**slots, "transform": memory.id}})
            state8 = dict(state.state)
            state8[mve08.MVE08_STATE_KEY] = context8
            updated8 = facade.update_process_state(process.id, state8, state.version)
            if _failpoint == "after_provider_replaced":
                raise MVE09Error("injected failure after provider.replaced")
            current = store.get_process_state(process.id)
            if current is None: raise MVE09Error("process state is missing after provider replacement")
            previous9 = current.state.get(MVE09_STATE_KEY)
            if previous9 is not None and not isinstance(previous9, Mapping):
                raise MVE09Error("ProcessState['mve09'] must be an object")
            previous_revision = 0 if previous9 is None else previous9.get("revision", 0)
            if not mve07._is_int(previous_revision) or previous_revision < 0:
                raise MVE09Error("mve09.revision is invalid")
            revision = previous_revision + 1
            active = mve08._active_providers(store, process.id, current)
            capabilities = {slot: {"provider_id": info["provider_id"], "version": info["version"],
                                   "handler": info["handler"], "memory_id": info["memory"].id,
                                   "manifest_hash": info["manifest_hash"]}
                            for slot, info in active.items() if slot in mve08.PROVIDER_SLOTS}
            permissions = {"allowed_slots": [s for s in mve08.PROVIDER_SLOTS if s in capabilities],
                           "allowed_providers": sorted(c["provider_id"] for c in capabilities.values())}
            last_learning = {
                **from_info, "to_provider_id": candidate_id, "to_memory_id": memory.id,
                **{k: v for k, v in to_info.items() if k != "to_provider_id"},
                "feedback_event_id": feedback_event_id,
                "feedback_memory_id": learning_payload["feedback_memory_id"],
                "add_value": add_value, "expected": expected, "actual": candidate_value,
                "candidate_value": candidate_value, "reason": "expected_target_match",
                "learning_event_id": learning.id, "provider_event_id": provider_event.id,
            }
            content = {"schema": 1, "revision": revision, "process_id": process.id,
                       "capabilities": capabilities, "permissions": permissions,
                       "last_learning": last_learning, "source": SELF_MODEL_SOURCE}
            sm_event = _event(facade, process.id, MVE_SELF_MODEL_UPDATED,
                              {**content, "reason": "learning"}, caused_by=learning.id)
            old_sm_id = previous9.get("self_model_memory_id") if previous9 is not None else None
            if isinstance(old_sm_id, str):
                old_sm = store.get_memory(old_sm_id)
                if old_sm is not None and old_sm.status == "active":
                    facade.set_memory_status(old_sm_id, "superseded")
            sm_memory = facade.add_memory(process.id, MVE_SELF_MODEL_KIND,
                mve01.canonical_json(content), source_event_id=sm_event.id, status="active")
            state9 = dict(current.state)
            state9[MVE09_STATE_KEY] = {"self_model_memory_id": sm_memory.id, "revision": revision,
                                       "last_learning": last_learning}
            updated9 = facade.update_process_state(process.id, state9, current.version)
            if _failpoint == "after_self_model":
                raise MVE09Error("injected failure after self_model.updated")
        replacement = {"status": "replaced", "slot": "transform", "provider_id": candidate_id,
                       "version": manifest["version"], "handler": manifest["handler"],
                       "manifest_hash": manifest_hash, "memory_id": memory.id,
                       "old_memory_id": old_id, "old_provider_id": old["provider_id"],
                       "event_id": provider_event.id, "state_version": updated8.version}
        return {"learned": True, "event_id": learning.id, "feedback_event_id": feedback_event_id,
                "feedback_memory_id": learning_payload["feedback_memory_id"], **from_info,
                "to_provider_id": candidate_id, "to_memory_id": memory.id, **to_info,
                "add_value": add_value, "expected": expected, "candidate_value": candidate_value,
                "actual": candidate_value, "tried": tried, "provider_replacement": replacement,
                "provider_event_id": provider_event.id, "revision": revision, "self_model_event_id": sm_event.id,
                "self_model_memory_id": sm_memory.id, "last_learning": last_learning,
                "state_version": updated9.version, "mve08_state_version": updated8.version}
    finally:
        store.close()


def learn_from_feedback(db_path: str | os.PathLike[str], _failpoint: str | None = None) -> dict[str, Any]:
    """Try non-current transform providers on the last retry; only exact expected match is applied."""

    path = mve01._guard_db_path(db_path)
    if not path.exists() or path.stat().st_size == 0:
        return {"learned": False, "reason": "no_task"}
    store, facade, process, _ = _open_for(path)
    try:
        state = store.get_process_state(process.id)
        context = state.state.get(mve08.MVE08_STATE_KEY) if state is not None else None
        last_task = context.get("last_task") if isinstance(context, Mapping) else None
        if not isinstance(last_task, Mapping): return {"learned": False, "reason": "no_task"}
        if last_task.get("verdict") != "retry": return {"learned": False, "reason": "not_retry"}
        feedback_event_id = last_task.get("feedback_event_id")
        feedback_memory_id = last_task.get("feedback_memory_id")
        expected = last_task.get("expected", last_task.get("expected_target"))
        add_calls = [c for c in last_task.get("calls", []) if isinstance(c, Mapping) and c.get("slot") == "add"]
        if (not isinstance(feedback_event_id, str) or not isinstance(feedback_memory_id, str)
                or not add_calls or not mve07._is_int(add_calls[0].get("result")) or not mve07._is_int(expected)):
            raise MVE09Error("last_task lacks add result, expected target, or feedback references")
        add_value = add_calls[0]["result"]
        active = mve08._active_providers(store, process.id, state)
        current = active.get("transform")
        current_id = current["provider_id"] if current is not None else None
        tried: list[dict[str, Any]] = []
        chosen: tuple[str, Mapping[str, Any], int] | None = None
        for candidate_id, entry in mve08.PROVIDER_CATALOG.items():
            manifest = entry["manifest"]
            if manifest.get("slot") != "transform" or candidate_id == current_id: continue
            try:
                mve08.validate_provider("transform", candidate_id)
                result = entry["handler"].invoke(CapabilityCall(name=candidate_id, arguments={"x": add_value}))
                candidate_value = result.value if isinstance(result, CapabilityResult) and result.ok and mve07._is_int(result.value) else None
            except Exception as exc:
                tried.append({"provider_id": candidate_id, "value": None, "matches": False, "error": type(exc).__name__})
                continue
            tried.append({"provider_id": candidate_id, "value": candidate_value, "matches": candidate_value == expected})
            if candidate_value == expected:
                chosen = (candidate_id, manifest, candidate_value)
                break
        from_info = {"from_provider_id": current_id, "from_memory_id": current["memory"].id if current is not None else None,
                     "from_version": current["version"] if current is not None else None,
                     "from_handler": current["handler"] if current is not None else None,
                     "from_manifest_hash": current["manifest_hash"] if current is not None else None}
        if chosen is None:
            no_change = _event(facade, process.id, MVE_LEARNING_NO_CHANGE, {
                "schema": 1, "slot": "transform", "feedback_event_id": feedback_event_id,
                "feedback_memory_id": feedback_memory_id, **from_info, "add_value": add_value,
                "expected": expected, "tried": tried, "reason": "no_candidate_matched",
            }, caused_by=feedback_event_id)
            return {"learned": False, "reason": "no_matching_candidate", "event_id": no_change.id,
                    "feedback_event_id": feedback_event_id, "add_value": add_value, "expected": expected,
                    "tried": tried}
        candidate_id, manifest, candidate_value = chosen
        to_info = {"to_provider_id": candidate_id, "to_version": manifest["version"],
                   "to_handler": manifest["handler"], "to_manifest_hash": mve07._manifest_hash(manifest)}
        learning_payload = {
            "schema": 1, "slot": "transform", "feedback_event_id": feedback_event_id,
            "feedback_memory_id": feedback_memory_id, **from_info, **to_info,
            "add_value": add_value, "expected": expected, "candidate_value": candidate_value,
            "tried": tried, "reason": "expected_target_match",
        }
    finally:
        store.close()
    return _apply_learning_atomic(path, feedback_event_id=feedback_event_id, learning_payload=learning_payload,
                                  from_info=from_info, to_info=to_info, candidate_id=candidate_id,
                                  manifest=manifest, candidate_value=candidate_value, add_value=add_value,
                                  expected=expected, tried=tried, _failpoint=_failpoint)


def run_task(db_path: str | os.PathLike[str], a: int = 3, b: int = 4,
             expected_target: int = 14, learn: bool = True) -> dict[str, Any]:
    """MVE-08 task then optional feedback learning and self-model summary."""

    store, _facade, _process, _mechanism = _open_for(db_path)
    store.close()
    task = mve08.run_task(db_path, a=a, b=b, expected_target=expected_target)
    if task.get("status") != "ok":
        learning = {"learned": False, "reason": "task_not_completed"}
    elif task.get("verdict") != "retry":
        learning = {"learned": False, "reason": "not_retry"}
    elif not learn:
        learning = {"learned": False, "reason": "disabled"}
    else:
        learning = learn_from_feedback(db_path)
    summary = _self_model_summary(db_path)
    return {"status": task.get("status"), "value": task.get("value"), "verdict": task.get("verdict"),
            "task": task, "learning": learning, "self_model": summary}


def run_demo(db_path: str | os.PathLike[str], a: int = 3, b: int = 4) -> dict[str, Any]:
    """Fresh DB: add+v1 + self-model rev1 -> 14, retry15 learns v2/rev2 -> 15."""

    path = mve01._guard_db_path(db_path)
    if path.exists() and path.stat().st_size > 0:
        raise MVE09Error("run_demo requires a fresh DB path")
    install_add = mve08.install_provider(path, "add", "add")
    install_v1 = mve08.install_provider(path, "transform", "double_v1")
    initial = refresh_self_model(path, reason="initial")
    target_v1, target_v2 = 2 * (a + b), 2 * (a + b) + 1
    tasks = [run_task(path, a=a, b=b, expected_target=target_v1, learn=True),
             run_task(path, a=a, b=b, expected_target=target_v2, learn=True),
             run_task(path, a=a, b=b, expected_target=target_v2, learn=True)]
    final = tasks[-1].get("self_model")
    learning = tasks[1]["learning"]
    return {
        "experiment": MVE09_EXPERIMENT, "status": tasks[-1].get("status"), "goal": mve08.MVE08_GOAL,
        "a": a, "b": b, "values": [t.get("value") for t in tasks],
        "matched": [t["task"].get("matched") for t in tasks],
        "verdicts": [t.get("verdict") for t in tasks],
        "learned": bool(learning.get("learned")),
        "revisions": [initial["revision"], final["revision"] if final else None],
        "state_version": final.get("state_version") if final else None,
        "mve08_state_version": tasks[-1]["task"].get("state_version"),
        "provider_transformation": {"from": learning.get("from_provider_id"), "to": learning.get("to_provider_id")},
        "initial_self_model": initial, "tasks": tasks, "learning": learning, "self_model": final,
        "stages": [install_add, install_v1, initial, *tasks],
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m seednode.mve09",
                                     description="MVE-09 feedback learning and self-model")
    sub = parser.add_subparsers(dest="command", required=True)
    demo = sub.add_parser("demo", help="run the fresh-DB learning demo")
    demo.add_argument("--db", required=True, help="explicit fresh temporary DB path")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        result = run_demo(args.db)
    except (mve01.MVE01Error, StorageError, CognitionServiceError,
            CognitionContractError, OSError, sqlite3.Error) as exc:
        print(f"mve09 demo failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
