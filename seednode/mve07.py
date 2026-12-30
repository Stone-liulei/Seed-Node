"""MVE-07 verified local capabilities and double(add(a,b)) composition.

Validation/acquisition records Event+Memory+state; tasks require both active
capabilities and handlers compute results. No model, network, or schema change.
"""

from __future__ import annotations

import argparse, hashlib, json, os, sqlite3, sys, uuid
from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import Any, Final

from . import mve01
from .cognition import CognitionContractError
from .cognition_service import CognitionService, CognitionServiceError
from .ports.capability import CapabilityCall, CapabilityResult
from .runtime import RuntimeFacade
from .storage import SQLiteStore, StorageError


MVE07_EXPERIMENT: Final[str] = "mve-07"
MVE07_GOAL: Final[str] = "double_sum"
MVE07_STATE_KEY: Final[str] = "mve07"
MVE07_RUN_ID: Final[str] = "mve07-run"
MVE07_SOURCE_TYPE: Final[str] = "mve07"
MVE07_SOURCE_ID: Final[str] = "mve07"
MVE_CAPABILITY_ACQUIRED: Final[str] = "mve.capability.acquired"
MVE_CAPABILITY_MISSING: Final[str] = "mve.capability.missing"
MVE_CAPABILITY_CALL_STARTED: Final[str] = "mve.capability.call.started"
MVE_CAPABILITY_CALL_COMPLETED: Final[str] = "mve.capability.call.completed"
MVE_CAPABILITY_CALL_FAILED: Final[str] = "mve.capability.call.failed"
MVE_CAPABILITY_MEMORY_KIND: Final[str] = "mve.capability"
COMPOSITION_PLAN: Final[tuple[str, ...]] = ("add", "double")

class MVE07Error(mve01.MVE01Error):
    """Raised for invalid capability, self-test, pending input, or task state."""

def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)

def add(a: int, b: int) -> int:
    """Pure local capability: integer addition."""
    return a + b

def double(x: int) -> int:
    """Pure local capability: integer doubling."""
    return 2 * x

class AddCapability:
    name = "add"
    def invoke(self, call: CapabilityCall) -> CapabilityResult:
        if call.name != self.name: return CapabilityResult(False, error="call name does not match add")
        a, b = call.arguments.get("a"), call.arguments.get("b")
        if not _is_int(a) or not _is_int(b): return CapabilityResult(False, error="add requires integer arguments a and b")
        return CapabilityResult(True, value=add(a, b))

class DoubleCapability:
    name = "double"
    def invoke(self, call: CapabilityCall) -> CapabilityResult:
        if call.name != self.name: return CapabilityResult(False, error="call name does not match double")
        x = call.arguments.get("x")
        if not _is_int(x): return CapabilityResult(False, error="double requires integer argument x")
        return CapabilityResult(True, value=double(x))


CAPABILITY_MANIFESTS = MappingProxyType({
    "add": {
        "schema": 1, "id": "add", "name": "add", "version": 1,
        "description": "Return the integer sum of a and b.",
        "inputs": {"a": "int", "b": "int"}, "output": "int",
        "pure": True, "side_effects": [],
        "self_test_vectors": [{"arguments": {"a": 2, "b": 3}, "expected": 5}],
    },
    "double": {
        "schema": 1, "id": "double", "name": "double", "version": 1,
        "description": "Return twice the integer x.",
        "inputs": {"x": "int"}, "output": "int",
        "pure": True, "side_effects": [],
        "self_test_vectors": [{"arguments": {"x": 4}, "expected": 8}],
    },
})
CAPABILITY_CATALOG = MappingProxyType({
    "add": MappingProxyType({"manifest": CAPABILITY_MANIFESTS["add"], "handler": AddCapability()}),
    "double": MappingProxyType({"manifest": CAPABILITY_MANIFESTS["double"], "handler": DoubleCapability()}),
})

def _manifest_hash(manifest: Mapping[str, Any]) -> str:
    payload = mve01.canonical_json(manifest).encode("utf-8")
    return "sha256:" + hashlib.sha256(payload).hexdigest()

def _event(facade: RuntimeFacade, process_id: str, event_type: str,
           payload: Mapping[str, Any], *, input_id: str | None = None,
           caused_by: str | None = None) -> Any:
    return facade.append_event(
        process_id, event_type, payload, source_type=MVE07_SOURCE_TYPE,
        source_id=MVE07_SOURCE_ID, input_id=input_id, caused_by_event_id=caused_by,
    )

def validate_capability(capability_id: str) -> dict[str, Any]:
    """Validate manifest/read-only claim/implementation and run self-test vectors."""

    if capability_id not in CAPABILITY_CATALOG:
        raise MVE07Error(f"unknown capability: {capability_id!r}")
    entry = CAPABILITY_CATALOG[capability_id]
    manifest, handler = entry["manifest"], entry["handler"]
    required = {"schema", "id", "name", "version", "description", "inputs", "output",
                "pure", "side_effects", "self_test_vectors"}
    if not isinstance(manifest, Mapping) or not required.issubset(manifest):
        raise MVE07Error(f"capability manifest is incomplete: {capability_id}")
    if manifest.get("id") != capability_id or manifest.get("name") != capability_id:
        raise MVE07Error(f"capability manifest identity mismatch: {capability_id}")
    if not _is_int(manifest.get("version")) or manifest["version"] < 1:
        raise MVE07Error(f"capability manifest version is invalid: {capability_id}")
    inputs = manifest.get("inputs")
    if (not isinstance(inputs, Mapping) or not inputs
            or any(not isinstance(k, str) or v != "int" for k, v in inputs.items())):
        raise MVE07Error(f"capability manifest inputs must be integer fields: {capability_id}")
    if manifest.get("output") != "int":
        raise MVE07Error(f"capability manifest output must be int: {capability_id}")
    if manifest.get("pure") is not True or manifest.get("side_effects") not in ([], ()):
        raise MVE07Error(f"capability is not declared pure/read-only: {capability_id}")
    if handler is None or getattr(handler, "name", None) != capability_id or not callable(getattr(handler, "invoke", None)):
        raise MVE07Error(f"capability implementation is missing or mismatched: {capability_id}")
    vectors = manifest.get("self_test_vectors")
    if isinstance(vectors, (str, bytes)) or not isinstance(vectors, Sequence) or not vectors:
        raise MVE07Error(f"capability has no self-test vectors: {capability_id}")
    for index, vector in enumerate(vectors):
        if (not isinstance(vector, Mapping) or not isinstance(vector.get("arguments"), Mapping)
                or not _is_int(vector.get("expected"))):
            raise MVE07Error(f"invalid self-test vector {index} for {capability_id}")
        try:
            call = CapabilityCall(name=capability_id, arguments=dict(vector["arguments"]))
            result = handler.invoke(call)
            again = handler.invoke(call)
        except Exception:
            raise MVE07Error(f"self-test raised for {capability_id} vector {index}") from None
        if (not isinstance(result, CapabilityResult) or not result.ok
                or result.value != again.value or not _is_int(result.value)
                or result.value != vector["expected"]):
            raise MVE07Error(f"self-test failed for {capability_id} vector {index}")
    return dict(manifest)

def _open_for(db_path: str | os.PathLike[str]) -> tuple[SQLiteStore, RuntimeFacade, Any, Any]:
    path = mve01._guard_db_path(db_path)
    store = SQLiteStore(path)
    try:
        if path.exists() and path.stat().st_size > 0:
            store.open_existing()
        else:
            store.initialize()
        facade = RuntimeFacade(store)
        process, mechanism = mve01._ensure_bootstrap(store, facade)
        if store.list_pending_cognition_inputs(process.id, MVE07_RUN_ID):
            raise MVE07Error("unprocessed cognition input exists for 'mve-01'")
        return store, facade, process, mechanism
    except Exception:
        store.close()
        raise

def _ctx(state: Any) -> tuple[dict[str, Any], dict[str, str]]:
    previous = state.state.get(MVE07_STATE_KEY)
    if previous is None:
        return {}, {}
    if not isinstance(previous, Mapping):
        raise MVE07Error("ProcessState['mve07'] must be an object")
    acquired = previous.get("acquired", {})
    if not isinstance(acquired, Mapping) or any(not isinstance(k, str) or not isinstance(v, str) for k, v in acquired.items()):
        raise MVE07Error("mve07.acquired must map capability ids to memory ids")
    return dict(previous), dict(acquired)

def _active_capabilities(store: SQLiteStore, process_id: str, state: Any) -> dict[str, Any]:
    """Active capabilities come only from state pointer plus active Memory content."""

    _, acquired = _ctx(state)
    active: dict[str, Any] = {}
    for capability_id, memory_id in acquired.items():
        memory = store.get_memory(memory_id)
        if (memory is None or memory.process_id != process_id or memory.status != "active"
                or memory.kind != MVE_CAPABILITY_MEMORY_KIND):
            continue
        try:
            content = json.loads(memory.content)
        except (TypeError, ValueError):
            continue
        entry = CAPABILITY_CATALOG.get(capability_id)
        if not isinstance(content, Mapping) or entry is None:
            continue
        manifest = entry["manifest"]
        if (content.get("capability_id") != capability_id
                or content.get("version") != manifest.get("version")
                or content.get("manifest_hash") != _manifest_hash(manifest)):
            continue
        active[capability_id] = memory
    return active

def acquire_capability(db_path: str | os.PathLike[str], capability_id: str) -> dict[str, Any]:
    """Validate and acquire one local capability; active repeats are idempotent."""

    if not isinstance(capability_id, str) or not capability_id.strip():
        raise MVE07Error("capability_id must be a non-empty string")
    store, facade, process, _ = _open_for(db_path)
    try:
        manifest = validate_capability(capability_id)
        manifest_hash = _manifest_hash(manifest)
        with store.transaction():
            state = store.get_process_state(process.id)
            if state is None:
                raise MVE07Error("process state is missing for 'mve-01'")
            previous, acquired = _ctx(state)
            active = _active_capabilities(store, process.id, state)
            if capability_id in active:
                memory = active[capability_id]
                return {"status": "already_acquired", "capability_id": capability_id,
                        "version": manifest["version"], "memory_id": memory.id,
                        "event_id": memory.source_event_id, "state_version": state.version}
            vector_results = [
                {"arguments": dict(v["arguments"]), "expected": v["expected"],
                 "actual": None, "passed": True} for v in manifest["self_test_vectors"]
            ]
            handler = CAPABILITY_CATALOG[capability_id]["handler"]
            for item, vector in zip(vector_results, manifest["self_test_vectors"]):
                item["actual"] = handler.invoke(CapabilityCall(name=capability_id,
                                                               arguments=dict(vector["arguments"]))).value
            payload = {"schema": 1, "capability_id": capability_id,
                       "version": manifest["version"], "manifest_hash": manifest_hash,
                       "manifest": manifest, "self_test": vector_results,
                       "read_only": True, "side_effects": []}
            event = _event(facade, process.id, MVE_CAPABILITY_ACQUIRED, payload)
            memory = facade.add_memory(
                process.id, MVE_CAPABILITY_MEMORY_KIND,
                mve01.canonical_json({
                    "schema": 1, "capability_id": capability_id,
                    "version": manifest["version"], "manifest_hash": manifest_hash,
                    "manifest": manifest, "self_test": vector_results,
                    "acquired_event_id": event.id,
                }),
                source_event_id=event.id, status="active",
            )
            new_acquired = {**acquired, capability_id: memory.id}
            new_state = dict(state.state)
            context = dict(previous)
            context.update({"schema": 1, "acquired": new_acquired})
            new_state[MVE07_STATE_KEY] = context
            updated = facade.update_process_state(process.id, new_state, state.version)
        return {"status": "acquired", "capability_id": capability_id,
                "version": manifest["version"], "memory_id": memory.id,
                "event_id": event.id, "state_version": updated.version,
                "manifest_hash": manifest_hash}
    finally:
        store.close()

def _run_failed(facade: RuntimeFacade, process_id: str, input_id: str, call_id: str,
                capability_id: str, arguments: Mapping[str, Any], provenance: Mapping[str, Any],
                cause: str, error: str) -> None:
    _event(facade, process_id, MVE_CAPABILITY_CALL_FAILED, {
        "schema": 1, "call_id": call_id, "capability_id": capability_id,
        "arguments": dict(arguments), "provenance": dict(provenance),
        "ok": False, "error": error,
    }, input_id=input_id, caused_by=cause)

def run_task(db_path: str | os.PathLike[str], a: int = 3, b: int = 4,
             expected_target: int = 14) -> dict[str, Any]:
    """Run double(add(a,b)) only when both active capabilities are acquired."""

    if not all(_is_int(v) for v in (a, b, expected_target)):
        raise MVE07Error("a, b and expected_target must be integers")
    store, facade, process, mechanism = _open_for(db_path)
    try:
        payload = {"task": MVE07_GOAL, "goal": MVE07_GOAL, "a": a, "b": b,
                   "expected_target": expected_target}
        input_record = facade.submit_input(
            process.id, mve01.MVE_INPUT_KIND, payload,
            source_type=mve01.MVE_SOURCE_TYPE, source_id=mve01.MVE_SOURCE_ID,
        )
        service = CognitionService(store, process.id, MVE07_RUN_ID, mechanism.id)
        if not service.tick():
            raise MVE07Error("cognition tick did not complete the capability task")
        rep_event, rep_mem, _representation = mve01._representation_for_input(
            store, process.id, input_record.id
        )
        state = store.get_process_state(process.id)
        if state is None:
            raise MVE07Error("process state is missing for 'mve-01'")
        active = _active_capabilities(store, process.id, state)
        missing = [capability_id for capability_id in COMPOSITION_PLAN if capability_id not in active]
        if missing:
            _event(facade, process.id, MVE_CAPABILITY_MISSING, {
                "schema": 1, "goal": MVE07_GOAL, "a": a, "b": b,
                "expected_target": expected_target, "plan": list(COMPOSITION_PLAN),
                "missing": missing, "input_id": input_record.id,
                "representation_event_id": rep_event.id,
            }, input_id=input_record.id, caused_by=rep_event.id)
            return {"status": "capability_missing", "goal": MVE07_GOAL, "a": a, "b": b,
                    "expected_target": expected_target, "missing": missing,
                    "input_id": input_record.id, "representation_event_id": rep_event.id,
                    "representation_memory_id": rep_mem.id, "state_version": state.version}
        decision = _event(facade, process.id, mve01.MVE_DECISION_RECORDED, {
            "input_id": input_record.id, "representation_event_id": rep_event.id,
            "representation_memory_id": rep_mem.id,
            "policy_basis": "capability_composition", "goal": MVE07_GOAL,
            "plan": list(COMPOSITION_PLAN), "a": a, "b": b,
            "expected_target": expected_target,
            "acquired": {cid: active[cid].id for cid in COMPOSITION_PLAN},
        }, input_id=input_record.id, caused_by=rep_event.id)
        action_id = str(uuid.uuid4())
        action = _event(facade, process.id, mve01.MVE_ACTION_REQUESTED, {
            "schema": 1, "action_id": action_id, "goal": MVE07_GOAL,
            "plan": list(COMPOSITION_PLAN), "arguments": {"a": a, "b": b},
        }, input_id=input_record.id, caused_by=decision.id)
        calls: list[dict[str, Any]] = []
        previous_event, intermediate = action, None
        for order, capability_id in enumerate(COMPOSITION_PLAN, 1):
            memory = active[capability_id]
            handler = CAPABILITY_CATALOG[capability_id]["handler"]
            manifest = CAPABILITY_CATALOG[capability_id]["manifest"]
            provenance = {
                "capability_id": capability_id, "version": manifest["version"],
                "manifest_hash": _manifest_hash(manifest), "memory_id": memory.id,
                "acquisition_event_id": memory.source_event_id,
                "handler": type(handler).__name__, "source": "mve07.local_catalog",
            }
            call_id = str(uuid.uuid4())
            arguments = {"a": a, "b": b} if capability_id == "add" else {"x": intermediate}
            started = _event(facade, process.id, MVE_CAPABILITY_CALL_STARTED, {
                "schema": 1, "call_id": call_id, "order": order,
                "capability_id": capability_id, "arguments": dict(arguments),
                "provenance": provenance,
            }, input_id=input_record.id, caused_by=previous_event.id)
            try:
                result = handler.invoke(CapabilityCall(name=capability_id, arguments=dict(arguments)))
            except Exception:
                _run_failed(facade, process.id, input_record.id, call_id, capability_id,
                            arguments, provenance, started.id, "capability invocation raised")
                raise MVE07Error(f"capability call raised: {capability_id}") from None
            if not isinstance(result, CapabilityResult) or not result.ok or not _is_int(result.value):
                error = result.error if isinstance(result, CapabilityResult) and isinstance(result.error, str) else "capability returned an invalid result"
                _run_failed(facade, process.id, input_record.id, call_id, capability_id,
                            arguments, provenance, started.id, error)
                raise MVE07Error(f"capability call failed: {capability_id}")
            completed = _event(facade, process.id, MVE_CAPABILITY_CALL_COMPLETED, {
                "schema": 1, "call_id": call_id, "order": order,
                "capability_id": capability_id, "arguments": dict(arguments),
                "result": result.value, "ok": True, "provenance": provenance,
            }, input_id=input_record.id, caused_by=started.id)
            calls.append({"order": order, "capability_id": capability_id,
                          "call_id": call_id, "arguments": dict(arguments),
                          "result": result.value, "provenance": provenance,
                          "started_event_id": started.id, "completed_event_id": completed.id})
            intermediate, previous_event = result.value, completed
        value = intermediate
        matched = value == expected_target
        verdict = "satisfied" if matched else "retry"
        with store.transaction():
            state = store.get_process_state(process.id)
            if state is None:
                raise MVE07Error("process state is missing for 'mve-01'")
            previous, acquired_now = _ctx(state)
            outcome = _event(facade, process.id, mve01.MVE_OUTCOME_RECORDED, {
                "action_id": action_id, "goal": MVE07_GOAL, "value": value,
                "expected": expected_target, "matched": matched,
            }, input_id=input_record.id, caused_by=previous_event.id)
            feedback = _event(facade, process.id, mve01.MVE_FEEDBACK_RECORDED, {
                "action_id": action_id, "goal": MVE07_GOAL, "value": value,
                "expected": expected_target, "matched": matched, "verdict": verdict,
            }, input_id=input_record.id, caused_by=outcome.id)
            feedback_memory = facade.add_memory(
                process.id, mve01.MVE_FEEDBACK_MEMORY_KIND,
                mve01.canonical_json({
                    "schema": 1, "phase": "capability_composition",
                    "policy_basis": "capability_composition",
                    "feedback_event_id": feedback.id, "action_id": action_id,
                    "goal": MVE07_GOAL, "a": a, "b": b, "value": value,
                    "expected": expected_target, "matched": matched, "verdict": verdict,
                    "calls": [{"order": c["order"], "capability_id": c["capability_id"],
                               "arguments": c["arguments"], "result": c["result"]} for c in calls],
                }),
                source_event_id=feedback.id,
            )
            last_task = {
                "goal": MVE07_GOAL, "a": a, "b": b, "value": value,
                "expected": expected_target, "expected_target": expected_target,
                "matched": matched, "verdict": verdict,
                "policy_basis": "capability_composition",
                "input_id": input_record.id,
                "representation_event_id": rep_event.id,
                "representation_memory_id": rep_mem.id,
                "decision_event_id": decision.id, "action_id": action_id,
                "action_event_id": action.id,
                "calls": [{"order": c["order"], "capability_id": c["capability_id"],
                           "call_id": c["call_id"], "arguments": c["arguments"],
                           "result": c["result"]} for c in calls],
                "outcome_event_id": outcome.id, "feedback_event_id": feedback.id,
                "feedback_memory_id": feedback_memory.id,
            }
            context = dict(previous)
            context.update({"schema": 1, "acquired": acquired_now, "last_task": last_task})
            new_state = dict(state.state)
            new_state[MVE07_STATE_KEY] = context
            updated = facade.update_process_state(process.id, new_state, state.version)
        return {"status": "ok", **last_task, "call_events": calls,
                "state_version": updated.version}
    finally:
        store.close()

def run_demo(db_path: str | os.PathLike[str], a: int = 3, b: int = 4,
             expected_target: int = 14) -> dict[str, Any]:
    """Fresh DB: missing both -> acquire add -> missing double -> acquire double -> success."""

    path = mve01._guard_db_path(db_path)
    if path.exists() and path.stat().st_size > 0:
        raise MVE07Error("run_demo requires a fresh DB path")
    first = run_task(path, a=a, b=b, expected_target=expected_target)
    acquire_add = acquire_capability(path, "add")
    second = run_task(path, a=a, b=b, expected_target=expected_target)
    acquire_double = acquire_capability(path, "double")
    success = run_task(path, a=a, b=b, expected_target=expected_target)
    return {
        "experiment": MVE07_EXPERIMENT, "status": success.get("status"), "goal": MVE07_GOAL,
        "a": a, "b": b, "expected_target": expected_target,
        "initial_missing": first.get("missing"),
        "missing_after_add": second.get("missing"),
        "acquired": ["add", "double"],
        "value": success.get("value"), "matched": success.get("matched"),
        "verdict": success.get("verdict"), "state_version": success.get("state_version"),
        "stages": [first, acquire_add, second, acquire_double, success],
    }

def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m seednode.mve07",
                                     description="MVE-07 capability acquisition and composition")
    sub = parser.add_subparsers(dest="command", required=True)
    demo = sub.add_parser("demo", help="run the fresh-DB add+double capability chain")
    demo.add_argument("--db", required=True, help="explicit fresh temporary DB path")
    return parser

def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        result = run_demo(args.db)
    except (mve01.MVE01Error, StorageError, CognitionServiceError,
            CognitionContractError, OSError, sqlite3.Error) as exc:
        print(f"mve07 demo failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
