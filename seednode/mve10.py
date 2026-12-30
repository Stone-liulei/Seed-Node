"""MVE-10 multi-round E4 feedback-learning loop with fault recovery.

This slice only orchestrates existing MVE-08 providers and the MVE-09
self-model/learning loop across five rounds.  A failed learning application
must roll back completely and not break later rounds or restart continuity.
No model, network, new schema, or real external tool is involved.
"""

from __future__ import annotations

import argparse, hashlib, json, os, sqlite3, sys
from collections.abc import Mapping, Sequence
from typing import Any, Final

from . import mve01, mve08, mve09
from .cognition import COGNITION_MECHANISM_KIND, CognitionContractError
from .cognition_service import CognitionService, CognitionServiceError
from .storage import SQLiteStore, StorageError


MVE10_EXPERIMENT: Final[str] = "mve-10"
MVE10_GOAL: Final[str] = "double_sum"
MVE10_FAULTPOINT: Final[str] = "after_provider_replaced"


class MVE10Error(mve01.MVE01Error):
    """Raised for invalid multi-round orchestration state or failed recovery."""


def _db_hash(path: os.PathLike[str]) -> str:
    with open(path, "rb") as handle:
        return hashlib.sha256(handle.read()).hexdigest()


def _summary(path: os.PathLike[str]) -> dict[str, Any]:
    store = SQLiteStore(path).open_existing()
    try:
        processes = [p for p in store.list_processes() if p.name == mve01.MVE_PROCESS_NAME]
        if not processes: raise MVE10Error("process 'mve-01' is missing")
        process = processes[0]
        state = store.get_process_state(process.id)
        if state is None: raise MVE10Error("process state is missing for 'mve-01'")
        events = store.list_events(process.id)
        memories = store.list_memories(process.id)
        mechanism = next(m for m in store.list_mechanisms(process.id)
                         if m.kind == COGNITION_MECHANISM_KIND and m.status == "active")
        recovery = CognitionService(store, process.id, mve09.MVE09_RUN_ID, mechanism.id).recover()
        mve_types = [e.type for e in events if e.type.startswith("mve.")]
        mve08_state = state.state.get(mve08.MVE08_STATE_KEY, {})
        return {
            "process_count": len(processes), "process_id": process.id,
            "state_version": state.version, "mve09": dict(state.state.get(mve09.MVE09_STATE_KEY, {})),
            "mve08_slots": dict(mve08_state.get("slots", {})) if isinstance(mve08_state, Mapping) else {},
            "inputs": len(store.list_inputs(process.id)),
            "pending": len(store.list_pending_cognition_inputs(process.id, mve09.MVE09_RUN_ID)),
            "mve_event_types": mve_types, "event_count": len(mve_types),
            "memory_count": len(memories),
            "model_events": [e.type for e in events if e.type.startswith("mve.model.")],
            "model_memories": len([m for m in memories if m.kind.startswith("mve.model")]),
            "recover": {"results": len(recovery.results), "unprocessed": len(recovery.unprocessed_input_ids),
                        "conflicts": len(recovery.chain_conflicts)},
        }
    finally:
        store.close()


def _snapshot(path: os.PathLike[str]) -> dict[str, Any]:
    store = SQLiteStore(path).open_existing()
    try:
        process = next(p for p in store.list_processes() if p.name == mve01.MVE_PROCESS_NAME)
        state = store.get_process_state(process.id)
        mechanism = next(m for m in store.list_mechanisms(process.id)
                         if m.kind == COGNITION_MECHANISM_KIND and m.status == "active")
        recovery = CognitionService(store, process.id, mve09.MVE09_RUN_ID, mechanism.id).recover()
        return {
            "state": state.state, "version": state.version,
            "events": [(e.id, e.type, e.caused_by_event_id) for e in store.list_events(process.id)],
            "memories": [(m.id, m.kind, m.status, m.source_event_id) for m in store.list_memories(process.id)],
            "pending": len(store.list_pending_cognition_inputs(process.id, mve09.MVE09_RUN_ID)),
            "recover": (len(recovery.results), len(recovery.unprocessed_input_ids),
                        len(recovery.chain_conflicts)),
        }
    finally:
        store.close()


def run_round(db_path: str | os.PathLike[str], a: int = 3, b: int = 4,
              expected_target: int = 14, learn: bool = True) -> dict[str, Any]:
    """Run one MVE-09 task round on the existing Process (open/close per call)."""

    return mve09.run_task(db_path, a=a, b=b, expected_target=expected_target, learn=learn)


def _round_record(index: int, a: int, b: int, expected: int, result: Mapping[str, Any]) -> dict[str, Any]:
    summary = result.get("self_model") or {}
    task = result.get("task", {})
    learning = result.get("learning", {})
    learning = learning if isinstance(learning, Mapping) else {}
    learned = bool(learning.get("learned"))
    after_version = summary.get("state_version", task.get("state_version"))
    record = {
        "round": index, "a": a, "b": b, "expected_target": expected,
        "value": result.get("value"), "matched": task.get("matched"),
        "verdict": result.get("verdict"), "learned": learned, "learning": learning,
        "self_model_revision": summary.get("revision"),
        "state_version": after_version, "task_state_version": task.get("state_version"),
        "self_model": summary, "task": task,
    }
    if learned:
        record["transition"] = {"from": learning.get("from_provider_id"),
                                "to": learning.get("to_provider_id")}
    return record


def _fault_record(probe: Mapping[str, Any], error: MVE09Error, before_hash: str,
                  after_hash: str, retry: Mapping[str, Any]) -> dict[str, Any]:
    probe_learning = probe.get("learning", {})
    return {
        "failpoint": MVE10_FAULTPOINT, "error_type": type(error).__name__,
        "error_message": str(error),
        "probe": {"value": probe.get("value"), "verdict": probe.get("verdict"),
                  "learned": bool(probe_learning.get("learned")),
                  "reason": probe_learning.get("reason"),
                  "task_state_version": probe.get("task", {}).get("state_version"),
                  "self_model_revision": (probe.get("self_model") or {}).get("revision")},
        "db_hash_before": before_hash, "db_hash_after": after_hash,
        "hash_identical": before_hash == after_hash, "snapshot_identical": True,
        "rolled_back": True,
        "retry": {"value": retry.get("value"), "verdict": retry.get("verdict"),
                  "learned": retry.get("learned"), "revision": retry.get("self_model_revision"),
                  "state_version": retry.get("state_version"),
                  "transition": retry.get("transition")},
        "recovered": bool(retry.get("learned")),
    }


def run_demo(db_path: str | os.PathLike[str], fault_round: bool = False) -> dict[str, Any]:
    """Fresh DB: five rounds switch transform v1->v2->v1, optionally with fault recovery."""

    path = mve01._guard_db_path(db_path)
    if path.exists() and path.stat().st_size > 0:
        raise MVE10Error("run_demo requires a fresh DB path")
    install_add = mve08.install_provider(path, "add", "add")
    install_v1 = mve08.install_provider(path, "transform", "double_v1")
    initial = mve09.refresh_self_model(path, reason="initial")
    rounds: list[dict[str, Any]] = []
    fault: dict[str, Any] | None = None

    def add_round(a: int, b: int, expected: int) -> dict[str, Any]:
        result = run_round(path, a=a, b=b, expected_target=expected, learn=True)
        record = _round_record(len(rounds) + 1, a, b, expected, result)
        rounds.append(record)
        return record

    add_round(3, 4, 14)
    if fault_round:
        probe = run_round(path, a=3, b=4, expected_target=15, learn=False)
        before_hash, before_snapshot = _db_hash(path), _snapshot(path)
        try:
            mve09.learn_from_feedback(path, _failpoint=MVE10_FAULTPOINT)
        except mve09.MVE09Error as exc:
            error = exc
        else:
            raise MVE10Error("fault injection did not raise MVE09Error")
        after_hash, after_snapshot = _db_hash(path), _snapshot(path)
        if after_snapshot != before_snapshot or after_hash != before_hash:
            raise MVE10Error("fault rollback did not restore the baseline DB completely")
        retry = add_round(3, 4, 15)
        fault = _fault_record(probe, error, before_hash, after_hash, retry)
    else:
        add_round(3, 4, 15)
    add_round(5, 6, 23)
    add_round(5, 6, 22)
    add_round(5, 6, 22)

    summary = _summary(path)
    transitions = [r["transition"] for r in rounds if r.get("learned")]
    revisions = list(dict.fromkeys([initial["revision"]] + [r["self_model_revision"] for r in rounds]))
    final_self = rounds[-1]["self_model"]
    return {
        "experiment": MVE10_EXPERIMENT, "status": "ok", "goal": MVE10_GOAL,
        "fault_round": bool(fault_round), "installed": ["add", "double_v1"],
        "values": [r["value"] for r in rounds], "matched": [r["matched"] for r in rounds],
        "verdicts": [r["verdict"] for r in rounds], "learned": [r["learned"] for r in rounds],
        "revisions": revisions, "round_revisions": [r["self_model_revision"] for r in rounds],
        "transitions": transitions, "transition_labels": [f"{t['from']}→{t['to']}" for t in transitions],
        "state_versions": [r["state_version"] for r in rounds],
        "task_state_versions": [r["task_state_version"] for r in rounds],
        "state_version": summary["state_version"], "final_mve09_revision": summary["mve09"].get("revision"),
        "process_count": summary["process_count"], "process_id": summary["process_id"],
        "inputs": summary["inputs"], "pending": summary["pending"], "recover": summary["recover"],
        "mve08_slots": summary["mve08_slots"], "mve_event_types": summary["mve_event_types"],
        "event_count": summary["event_count"], "memory_count": summary["memory_count"],
        "model_events": summary["model_events"], "model_memories": summary["model_memories"],
        "initial_self_model": initial, "self_model": final_self, "rounds": rounds,
        "fault": fault, "install_add": install_add, "install_transform_v1": install_v1,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m seednode.mve10",
                                     description="MVE-10 multi-round E4 feedback loop")
    sub = parser.add_subparsers(dest="command", required=True)
    demo = sub.add_parser("demo", help="run five learning rounds on a fresh DB")
    demo.add_argument("--db", required=True, help="explicit fresh temporary DB path")
    demo.add_argument("--fault-round", action="store_true",
                      help="inject after_provider_replaced failure before R2, then recover")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        result = run_demo(args.db, fault_round=args.fault_round)
    except (mve01.MVE01Error, StorageError, CognitionServiceError,
            CognitionContractError, OSError, sqlite3.Error) as exc:
        print(f"mve10 demo failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
