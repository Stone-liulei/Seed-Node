"""MVE-08 experimental provider slots: replace, rollback, and continuity.

Local pure add/transform providers are stored as mve.provider Memory generations
with Event audit. Bad replacement is a no-op; no model, network, or schema change.
"""

from __future__ import annotations

import argparse, json, os, sqlite3, sys, uuid
from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import Any, Final

from . import mve01, mve07
from .cognition import CognitionContractError
from .cognition_service import CognitionService, CognitionServiceError
from .ports.capability import CapabilityCall, CapabilityResult
from .runtime import RuntimeFacade
from .storage import SQLiteStore, StorageError


MVE08_EXPERIMENT: Final[str] = "mve-08"
MVE08_GOAL: Final[str] = "double_sum"
MVE08_STATE_KEY: Final[str] = "mve08"
MVE08_RUN_ID: Final[str] = "mve08-run"
MVE08_SOURCE_TYPE: Final[str] = "mve08"
MVE08_SOURCE_ID: Final[str] = "mve08"
MVE_PROVIDER_MEMORY_KIND: Final[str] = "mve.provider"
MVE_PROVIDER_INSTALLED: Final[str] = "mve.provider.installed"
MVE_PROVIDER_REPLACED: Final[str] = "mve.provider.replaced"
MVE_CAPABILITY_MISSING = mve07.MVE_CAPABILITY_MISSING
MVE_CAPABILITY_CALL_STARTED = mve07.MVE_CAPABILITY_CALL_STARTED
MVE_CAPABILITY_CALL_COMPLETED = mve07.MVE_CAPABILITY_CALL_COMPLETED
MVE_CAPABILITY_CALL_FAILED = mve07.MVE_CAPABILITY_CALL_FAILED
PROVIDER_SLOTS: Final[tuple[str, ...]] = ("add", "transform")
COMPOSITION_PLAN = PROVIDER_SLOTS

class MVE08Error(mve01.MVE01Error):
    """Raised for invalid slot/provider, manifest, self-test, or task state."""

def add(a: int, b: int) -> int:
    return a + b

def double_v1(x: int) -> int:
    return 2 * x

def double_inc_v2(x: int) -> int:
    return 2 * x + 1

class AddProvider:
    name = "add"
    def invoke(self, call: CapabilityCall) -> CapabilityResult:
        if call.name != self.name: return CapabilityResult(False, error="call name does not match add")
        a, b = call.arguments.get("a"), call.arguments.get("b")
        if not mve07._is_int(a) or not mve07._is_int(b): return CapabilityResult(False, error="add requires integer arguments a and b")
        return CapabilityResult(True, value=add(a, b))

class DoubleV1Provider:
    name = "double_v1"
    def invoke(self, call: CapabilityCall) -> CapabilityResult:
        if call.name != self.name: return CapabilityResult(False, error="call name does not match double_v1")
        x = call.arguments.get("x")
        if not mve07._is_int(x): return CapabilityResult(False, error="double_v1 requires integer argument x")
        return CapabilityResult(True, value=double_v1(x))

class DoubleIncV2Provider:
    name = "double_inc_v2"
    def invoke(self, call: CapabilityCall) -> CapabilityResult:
        if call.name != self.name: return CapabilityResult(False, error="call name does not match double_inc_v2")
        x = call.arguments.get("x")
        if not mve07._is_int(x): return CapabilityResult(False, error="double_inc_v2 requires integer argument x")
        return CapabilityResult(True, value=double_inc_v2(x))


PROVIDER_MANIFESTS = MappingProxyType({
    "add": {"schema": 1, "provider_id": "add", "slot": "add", "version": 1,
            "handler": "AddProvider", "description": "Return integer a+b.", "inputs": {"a": "int", "b": "int"},
            "output": "int", "pure": True, "side_effects": [],
            "self_test_vectors": [{"arguments": {"a": 2, "b": 3}, "expected": 5}]},
    "double_v1": {"schema": 1, "provider_id": "double_v1", "slot": "transform", "version": 1,
                  "handler": "DoubleV1Provider", "description": "Return 2*x.", "inputs": {"x": "int"},
                  "output": "int", "pure": True, "side_effects": [],
                  "self_test_vectors": [{"arguments": {"x": 4}, "expected": 8}]},
    "double_inc_v2": {"schema": 1, "provider_id": "double_inc_v2", "slot": "transform", "version": 2,
                      "handler": "DoubleIncV2Provider", "description": "Return 2*x+1.", "inputs": {"x": "int"},
                      "output": "int", "pure": True, "side_effects": [],
                      "self_test_vectors": [{"arguments": {"x": 4}, "expected": 9}]},
})
PROVIDER_CATALOG = MappingProxyType({
    "add": MappingProxyType({"manifest": PROVIDER_MANIFESTS["add"], "handler": AddProvider()}),
    "double_v1": MappingProxyType({"manifest": PROVIDER_MANIFESTS["double_v1"], "handler": DoubleV1Provider()}),
    "double_inc_v2": MappingProxyType({"manifest": PROVIDER_MANIFESTS["double_inc_v2"], "handler": DoubleIncV2Provider()}),
})
CAPABILITY_CATALOG = PROVIDER_CATALOG

def _catalog(providers: Mapping[str, Any] | None = None) -> Mapping[str, Any]:
    return PROVIDER_CATALOG if providers is None else providers

def validate_provider(slot: str, provider_id: str, providers: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Validate provider slot/manifest/handler/purity and run self-test vectors."""

    if not isinstance(slot, str) or slot not in PROVIDER_SLOTS: raise MVE08Error(f"unknown provider slot: {slot!r}")
    catalog = _catalog(providers)
    if provider_id not in catalog: raise MVE08Error(f"unknown provider: {provider_id!r}")
    entry = catalog[provider_id]
    manifest, handler = entry["manifest"], entry["handler"]
    required = {"schema", "provider_id", "slot", "version", "handler", "description",
                "inputs", "output", "pure", "side_effects", "self_test_vectors"}
    if not isinstance(manifest, Mapping) or not required.issubset(manifest): raise MVE08Error(f"provider manifest is incomplete: {provider_id}")
    if manifest.get("provider_id") != provider_id or manifest.get("slot") != slot: raise MVE08Error(f"provider manifest slot/identity mismatch: {provider_id}")
    if not mve07._is_int(manifest.get("version")) or manifest["version"] < 1: raise MVE08Error(f"provider manifest version is invalid: {provider_id}")
    inputs = manifest.get("inputs")
    if (not isinstance(inputs, Mapping) or not inputs
            or any(not isinstance(k, str) or v != "int" for k, v in inputs.items())):
        raise MVE08Error(f"provider inputs must be integer fields: {provider_id}")
    if manifest.get("output") != "int": raise MVE08Error(f"provider output must be int: {provider_id}")
    if manifest.get("pure") is not True or manifest.get("side_effects") not in ([], ()): raise MVE08Error(f"provider is not declared pure/read-only: {provider_id}")
    if (handler is None or getattr(handler, "name", None) != provider_id
            or manifest.get("handler") != type(handler).__name__
            or not callable(getattr(handler, "invoke", None))):
        raise MVE08Error(f"provider handler is missing or mismatched: {provider_id}")
    vectors = manifest.get("self_test_vectors")
    if isinstance(vectors, (str, bytes)) or not isinstance(vectors, Sequence) or not vectors: raise MVE08Error(f"provider has no self-test vectors: {provider_id}")
    for index, vector in enumerate(vectors):
        if not isinstance(vector, Mapping) or not isinstance(vector.get("arguments"), Mapping) or not mve07._is_int(vector.get("expected")):
            raise MVE08Error(f"invalid self-test vector {index} for {provider_id}")
        try:
            call = CapabilityCall(name=provider_id, arguments=dict(vector["arguments"])); result = handler.invoke(call); again = handler.invoke(call)
        except Exception:
            raise MVE08Error(f"self-test raised for {provider_id} vector {index}") from None
        if not isinstance(result, CapabilityResult) or not result.ok or not mve07._is_int(result.value) or result.value != again.value or result.value != vector["expected"]:
            raise MVE08Error(f"self-test failed for {provider_id} vector {index}")
    return dict(manifest)

def _event(facade: RuntimeFacade, process_id: str, event_type: str,
           payload: Mapping[str, Any], *, input_id: str | None = None,
           caused_by: str | None = None) -> Any:
    return facade.append_event(process_id, event_type, payload, source_type=MVE08_SOURCE_TYPE,
                               source_id=MVE08_SOURCE_ID, input_id=input_id, caused_by_event_id=caused_by)

def _open_for(db_path: str | os.PathLike[str]) -> tuple[SQLiteStore, RuntimeFacade, Any, Any]:
    path = mve01._guard_db_path(db_path)
    store = SQLiteStore(path)
    try:
        if path.exists() and path.stat().st_size > 0: store.open_existing()
        else: store.initialize()
        facade = RuntimeFacade(store)
        process, mechanism = mve01._ensure_bootstrap(store, facade)
        if store.list_pending_cognition_inputs(process.id, MVE08_RUN_ID): raise MVE08Error("unprocessed cognition input exists for 'mve-01'")
        return store, facade, process, mechanism
    except Exception:
        store.close()
        raise

def _ctx(state: Any) -> tuple[dict[str, Any], dict[str, str]]:
    previous = state.state.get(MVE08_STATE_KEY)
    if previous is None: return {}, {}
    if not isinstance(previous, Mapping): raise MVE08Error("ProcessState['mve08'] must be an object")
    slots = previous.get("slots", {})
    if not isinstance(slots, Mapping) or any(not isinstance(k, str) or not isinstance(v, str) for k, v in slots.items()): raise MVE08Error("mve08.slots must map slots to memory ids")
    return dict(previous), dict(slots)

def _active_providers(store: SQLiteStore, process_id: str, state: Any,
                      providers: Mapping[str, Any] | None = None) -> dict[str, dict[str, Any]]:
    """Active slots are state pointers plus active mve.provider Memory content."""

    catalog = _catalog(providers); _, slots = _ctx(state); active: dict[str, dict[str, Any]] = {}
    for slot, memory_id in slots.items():
        if slot not in PROVIDER_SLOTS: continue
        memory = store.get_memory(memory_id)
        if memory is None or memory.process_id != process_id or memory.status != "active" or memory.kind != MVE_PROVIDER_MEMORY_KIND: continue
        try: content = json.loads(memory.content)
        except (TypeError, ValueError): continue
        if not isinstance(content, Mapping): continue
        provider_id = content.get("provider_id")
        entry = catalog.get(provider_id) if isinstance(provider_id, str) else None
        if entry is None: continue
        manifest = entry["manifest"]
        if content.get("slot") != slot or content.get("version") != manifest.get("version") or content.get("handler") != manifest.get("handler") or content.get("manifest_hash") != mve07._manifest_hash(manifest):
            continue
        active[slot] = {"memory": memory, "provider_id": provider_id, "version": manifest["version"],
                        "handler": manifest["handler"], "manifest_hash": mve07._manifest_hash(manifest),
                        "manifest": manifest}
    return active

def _set_provider(db_path: str | os.PathLike[str], slot: str, provider_id: str,
                  *, replace: bool, providers: Mapping[str, Any] | None = None) -> dict[str, Any]:
    store, facade, process, _ = _open_for(db_path)
    try:
        manifest = validate_provider(slot, provider_id, providers)
        manifest_hash = mve07._manifest_hash(manifest)
        handler = _catalog(providers)[provider_id]["handler"]
        with store.transaction():
            state = store.get_process_state(process.id)
            if state is None:
                raise MVE08Error("process state is missing for 'mve-01'")
            previous, slots = _ctx(state)
            active = _active_providers(store, process.id, state, providers)
            old = active.get(slot)
            if old is not None and old["provider_id"] == provider_id and old["manifest_hash"] == manifest_hash:
                return {"status": "already_active", "slot": slot, "provider_id": provider_id, "version": manifest["version"],
                        "memory_id": old["memory"].id, "event_id": None, "state_version": state.version}
            if old is not None and not replace:
                raise MVE08Error(f"slot {slot!r} already has active provider {old['provider_id']!r}; use replace_provider")
            self_tests = []
            for vector in manifest["self_test_vectors"]:
                actual = handler.invoke(CapabilityCall(name=provider_id, arguments=dict(vector["arguments"]))).value
                self_tests.append({"arguments": dict(vector["arguments"]), "expected": vector["expected"], "actual": actual, "passed": True})
            event_type = MVE_PROVIDER_REPLACED if old is not None else MVE_PROVIDER_INSTALLED
            if old is not None:
                facade.set_memory_status(old["memory"].id, "superseded")
            memory = facade.add_memory(process.id, MVE_PROVIDER_MEMORY_KIND,
                mve01.canonical_json({"schema": 1, "slot": slot, "provider_id": provider_id,
                    "version": manifest["version"], "handler": manifest["handler"], "manifest_hash": manifest_hash,
                    "manifest": manifest, "self_test": self_tests,
                    "replaces_memory_id": old["memory"].id if old is not None else None}),
                source_event_id=None, status="active")
            old_info = {"old_provider_id": old["provider_id"] if old else None, "old_memory_id": old["memory"].id if old else None,
                        "old_version": old["version"] if old else None, "old_handler": old["handler"] if old else None,
                        "old_manifest_hash": old["manifest_hash"] if old else None}
            payload = {"schema": 1, "slot": slot, "provider_id": provider_id, "memory_id": memory.id,
                       "version": manifest["version"], "handler": manifest["handler"], "manifest_hash": manifest_hash,
                       "new_provider_id": provider_id, "new_memory_id": memory.id, "new_version": manifest["version"],
                       "new_handler": manifest["handler"], "new_manifest_hash": manifest_hash, **old_info,
                       "manifest": manifest, "self_test": self_tests}
            event = _event(facade, process.id, event_type, payload,
                           caused_by=old["memory"].source_event_id if old is not None else None)
            new_state = dict(state.state)
            context = dict(previous)
            context.update({"schema": 1, "slots": {**slots, slot: memory.id}})
            new_state[MVE08_STATE_KEY] = context
            updated = facade.update_process_state(process.id, new_state, state.version)
            status = "replaced" if old is not None else "installed"
            return {"status": status, "slot": slot, "provider_id": provider_id, "version": manifest["version"],
                    "handler": manifest["handler"], "manifest_hash": manifest_hash, "memory_id": memory.id,
                    "old_memory_id": old["memory"].id if old else None, "old_provider_id": old["provider_id"] if old else None,
                    "event_id": event.id, "state_version": updated.version}
    finally:
        store.close()

def install_provider(db_path: str | os.PathLike[str], slot: str, provider_id: str,
                     providers: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Install into an empty slot; identical active provider is idempotent."""
    return _set_provider(db_path, slot, provider_id, replace=False, providers=providers)

def replace_provider(db_path: str | os.PathLike[str], slot: str, provider_id: str,
                     providers: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Replace the active provider; empty slot installs, identical active is idempotent."""
    return _set_provider(db_path, slot, provider_id, replace=True, providers=providers)

def _call_failed(facade: RuntimeFacade, process_id: str, input_id: str, call_id: str,
                 slot: str, provider_id: str, arguments: Mapping[str, Any],
                 provenance: Mapping[str, Any], cause: str, error: str) -> None:
    _event(facade, process_id, MVE_CAPABILITY_CALL_FAILED, {
        "schema": 1, "call_id": call_id, "slot": slot, "provider_id": provider_id,
        "arguments": dict(arguments), "provenance": dict(provenance), "ok": False, "error": error,
    }, input_id=input_id, caused_by=cause)

def run_task(db_path: str | os.PathLike[str], a: int = 3, b: int = 4,
             expected_target: int = 14, providers: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Run add(a,b) then the current transform provider when both slots are active."""

    if not all(mve07._is_int(v) for v in (a, b, expected_target)):
        raise MVE08Error("a, b and expected_target must be integers")
    store, facade, process, mechanism = _open_for(db_path)
    try:
        payload = {"task": MVE08_GOAL, "goal": MVE08_GOAL, "a": a, "b": b,
                   "expected_target": expected_target}
        input_record = facade.submit_input(process.id, mve01.MVE_INPUT_KIND, payload,
                                           source_type=mve01.MVE_SOURCE_TYPE,
                                           source_id=mve01.MVE_SOURCE_ID)
        service = CognitionService(store, process.id, MVE08_RUN_ID, mechanism.id)
        if not service.tick():
            raise MVE08Error("cognition tick did not complete the provider task")
        rep_event, rep_mem, _ = mve01._representation_for_input(store, process.id, input_record.id)
        state = store.get_process_state(process.id)
        if state is None:
            raise MVE08Error("process state is missing for 'mve-01'")
        active = _active_providers(store, process.id, state, providers)
        missing = [slot for slot in COMPOSITION_PLAN if slot not in active]
        if missing:
            _event(facade, process.id, MVE_CAPABILITY_MISSING, {
                "schema": 1, "goal": MVE08_GOAL, "a": a, "b": b,
                "expected_target": expected_target, "plan": list(COMPOSITION_PLAN),
                "missing": missing, "input_id": input_record.id,
                "representation_event_id": rep_event.id,
            }, input_id=input_record.id, caused_by=rep_event.id)
            return {"status": "capability_missing", "goal": MVE08_GOAL, "a": a, "b": b,
                    "expected_target": expected_target, "missing": missing,
                    "input_id": input_record.id, "representation_event_id": rep_event.id,
                    "representation_memory_id": rep_mem.id, "state_version": state.version}
        provider_summary = {slot: {k: active[slot][k] for k in
                                  ("provider_id", "version", "handler", "manifest_hash")}
                            for slot in COMPOSITION_PLAN}
        provider_summary = {slot: {**info, "memory_id": active[slot]["memory"].id}
                            for slot, info in provider_summary.items()}
        decision = _event(facade, process.id, mve01.MVE_DECISION_RECORDED, {
            "input_id": input_record.id, "representation_event_id": rep_event.id,
            "representation_memory_id": rep_mem.id, "policy_basis": "provider_composition",
            "goal": MVE08_GOAL, "plan": list(COMPOSITION_PLAN), "a": a, "b": b,
            "expected_target": expected_target, "providers": provider_summary,
        }, input_id=input_record.id, caused_by=rep_event.id)
        action_id = str(uuid.uuid4())
        action = _event(facade, process.id, mve01.MVE_ACTION_REQUESTED, {
            "schema": 1, "action_id": action_id, "goal": MVE08_GOAL,
            "plan": list(COMPOSITION_PLAN), "arguments": {"a": a, "b": b},
        }, input_id=input_record.id, caused_by=decision.id)
        calls: list[dict[str, Any]] = []
        previous_event, intermediate = action, None
        for order, slot in enumerate(COMPOSITION_PLAN, 1):
            info = active[slot]
            handler = _catalog(providers)[info["provider_id"]]["handler"]
            provenance = {"slot": slot, "provider_id": info["provider_id"],
                          "version": info["version"], "handler": info["handler"],
                          "manifest_hash": info["manifest_hash"], "memory_id": info["memory"].id,
                          "source": "mve08.local_provider_catalog"}
            call_id = str(uuid.uuid4())
            arguments = {"a": a, "b": b} if slot == "add" else {"x": intermediate}
            started = _event(facade, process.id, MVE_CAPABILITY_CALL_STARTED, {
                "schema": 1, "call_id": call_id, "order": order, "slot": slot,
                "provider_id": info["provider_id"], "version": info["version"],
                "arguments": dict(arguments), "provenance": provenance,
            }, input_id=input_record.id, caused_by=previous_event.id)
            try:
                result = handler.invoke(CapabilityCall(name=info["provider_id"], arguments=dict(arguments)))
            except Exception:
                _call_failed(facade, process.id, input_record.id, call_id, slot,
                             info["provider_id"], arguments, provenance, started.id,
                             "provider invocation raised")
                raise MVE08Error(f"provider call raised: {slot}/{info['provider_id']}") from None
            if not isinstance(result, CapabilityResult) or not result.ok or not mve07._is_int(result.value):
                error = result.error if isinstance(result, CapabilityResult) and isinstance(result.error, str) else "provider returned an invalid result"
                _call_failed(facade, process.id, input_record.id, call_id, slot,
                             info["provider_id"], arguments, provenance, started.id, error)
                raise MVE08Error(f"provider call failed: {slot}/{info['provider_id']}")
            completed = _event(facade, process.id, MVE_CAPABILITY_CALL_COMPLETED, {
                "schema": 1, "call_id": call_id, "order": order, "slot": slot,
                "provider_id": info["provider_id"], "version": info["version"],
                "arguments": dict(arguments), "result": result.value, "ok": True,
                "provenance": provenance,
            }, input_id=input_record.id, caused_by=started.id)
            calls.append({"order": order, "slot": slot, "provider_id": info["provider_id"],
                          "version": info["version"], "handler": info["handler"],
                          "manifest_hash": info["manifest_hash"],
                          "memory_id": info["memory"].id, "call_id": call_id,
                          "arguments": dict(arguments), "result": result.value,
                          "provenance": provenance, "started_event_id": started.id,
                          "completed_event_id": completed.id})
            intermediate, previous_event = result.value, completed
        value = intermediate
        matched = value == expected_target
        verdict = "satisfied" if matched else "retry"
        with store.transaction():
            state = store.get_process_state(process.id)
            if state is None:
                raise MVE08Error("process state is missing for 'mve-01'")
            previous, slots_now = _ctx(state)
            outcome = _event(facade, process.id, mve01.MVE_OUTCOME_RECORDED, {
                "action_id": action_id, "goal": MVE08_GOAL, "value": value,
                "expected": expected_target, "matched": matched,
            }, input_id=input_record.id, caused_by=previous_event.id)
            feedback = _event(facade, process.id, mve01.MVE_FEEDBACK_RECORDED, {
                "action_id": action_id, "goal": MVE08_GOAL, "value": value,
                "expected": expected_target, "matched": matched, "verdict": verdict,
            }, input_id=input_record.id, caused_by=outcome.id)
            feedback_memory = facade.add_memory(
                process.id, mve01.MVE_FEEDBACK_MEMORY_KIND,
                mve01.canonical_json({
                    "schema": 1, "phase": "provider_composition",
                    "policy_basis": "provider_composition", "feedback_event_id": feedback.id,
                    "action_id": action_id, "goal": MVE08_GOAL, "a": a, "b": b,
                    "value": value, "expected": expected_target, "matched": matched,
                    "verdict": verdict,
                    "calls": [{k: c[k] for k in ("slot", "provider_id", "version", "arguments", "result")}
                              for c in calls],
                }),
                source_event_id=feedback.id,
            )
            last_task = {
                "goal": MVE08_GOAL, "a": a, "b": b, "value": value,
                "expected": expected_target, "expected_target": expected_target,
                "matched": matched, "verdict": verdict,
                "policy_basis": "provider_composition", "input_id": input_record.id,
                "representation_event_id": rep_event.id,
                "representation_memory_id": rep_mem.id,
                "decision_event_id": decision.id, "action_id": action_id,
                "action_event_id": action.id,
                "calls": [{k: c[k] for k in ("order", "slot", "provider_id", "version",
                                             "handler", "manifest_hash", "memory_id", "call_id",
                                             "arguments", "result")} for c in calls],
                "outcome_event_id": outcome.id, "feedback_event_id": feedback.id,
                "feedback_memory_id": feedback_memory.id,
            }
            context = dict(previous)
            context.update({"schema": 1, "slots": slots_now, "last_task": last_task})
            new_state = dict(state.state)
            new_state[MVE08_STATE_KEY] = context
            updated = facade.update_process_state(process.id, new_state, state.version)
        return {"status": "ok", **last_task, "call_events": calls,
                "state_version": updated.version}
    finally:
        store.close()

def run_demo(db_path: str | os.PathLike[str], a: int = 3, b: int = 4) -> dict[str, Any]:
    """Fresh DB: install add+v1 -> 14 -> replace v2 -> 15 -> rollback v1 -> 14."""

    path = mve01._guard_db_path(db_path)
    if path.exists() and path.stat().st_size > 0:
        raise MVE08Error("run_demo requires a fresh DB path")
    install_add = install_provider(path, "add", "add")
    install_v1 = install_provider(path, "transform", "double_v1")
    task_v1 = run_task(path, a=a, b=b, expected_target=14)
    replace_v2 = replace_provider(path, "transform", "double_inc_v2")
    task_v2 = run_task(path, a=a, b=b, expected_target=15)
    rollback_v1 = replace_provider(path, "transform", "double_v1")
    task_back = run_task(path, a=a, b=b, expected_target=14)
    stages = [install_add, install_v1, task_v1, replace_v2, task_v2, rollback_v1, task_back]
    return {
        "experiment": MVE08_EXPERIMENT, "status": task_back.get("status"),
        "goal": MVE08_GOAL, "a": a, "b": b,
        "values": [task_v1.get("value"), task_v2.get("value"), task_back.get("value")],
        "matched": [task_v1.get("matched"), task_v2.get("matched"), task_back.get("matched")],
        "state_version": task_back.get("state_version"),
        "install_add": install_add, "install_transform_v1": install_v1,
        "task_v1": task_v1, "replace_v2": replace_v2, "task_v2": task_v2,
        "rollback_v1": rollback_v1, "task_rollback": task_back, "stages": stages,
    }

def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m seednode.mve08",
                                     description="MVE-08 provider replacement and rollback")
    sub = parser.add_subparsers(dest="command", required=True)
    demo = sub.add_parser("demo", help="run the fresh-DB install/replace/rollback chain")
    demo.add_argument("--db", required=True, help="explicit fresh temporary DB path")
    return parser

def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        result = run_demo(args.db)
    except (mve01.MVE01Error, StorageError, CognitionServiceError,
            CognitionContractError, OSError, sqlite3.Error) as exc:
        print(f"mve08 demo failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
