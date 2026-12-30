"""Self-checks for MVE-07: local capability acquisition and composition."""

from __future__ import annotations

import hashlib
import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from seednode import config, mve01, mve07
from seednode.cognition import (
    COGNITION_MECHANISM_KIND,
    COGNITION_REPRESENTATION_FORMED_EVENT_TYPE,
)
from seednode.cognition_service import CognitionService
from seednode.ports.capability import CapabilityCall, CapabilityResult
from seednode.runtime import RuntimeFacade
from seednode.storage import SQLiteStore


ACQ = mve07.MVE_CAPABILITY_ACQUIRED
MISS = mve07.MVE_CAPABILITY_MISSING
CS = mve07.MVE_CAPABILITY_CALL_STARTED
CC = mve07.MVE_CAPABILITY_CALL_COMPLETED
D = mve01.MVE_DECISION_RECORDED
A = mve01.MVE_ACTION_REQUESTED
O = mve01.MVE_OUTCOME_RECORDED
F = mve01.MVE_FEEDBACK_RECORDED


class _WrongAdd:
    name = "add"

    def invoke(self, call):
        return CapabilityResult(True, value=0)


class MVE07ExperimentTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db_path = Path(self._tmp.name) / "mve07.db"

    def _open(self, path: Path | None = None) -> SQLiteStore:
        return SQLiteStore(path or self.db_path).open_existing()

    def _process(self, store: SQLiteStore):
        processes = [p for p in store.list_processes() if p.name == mve01.MVE_PROCESS_NAME]
        self.assertEqual(len(processes), 1)
        return processes[0]

    def _mve_events(self, store: SQLiteStore) -> list:
        return [e for e in store.list_events(self._process(store).id)
                if e.type.startswith("mve.")]

    def _recover(self, store: SQLiteStore, process_id: str):
        mechanisms = [m for m in store.list_mechanisms(process_id)
                      if m.kind == COGNITION_MECHANISM_KIND and m.status == "active"]
        self.assertEqual(len(mechanisms), 1)
        return CognitionService(
            store, process_id, mve07.MVE07_RUN_ID, mechanisms[0].id
        ).recover()

    def _run_cli(self, path: Path):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = mve07.main(["demo", "--db", str(path)])
        return code, out.getvalue(), err.getvalue()

    def test_demo_chain_event_order_args_results_state_and_recovery(self) -> None:
        result = mve07.run_demo(self.db_path)
        self.assertEqual(result["experiment"], "mve-07")
        self.assertEqual(result["goal"], "double_sum")
        self.assertEqual(result["initial_missing"], ["add", "double"])
        self.assertEqual(result["missing_after_add"], ["double"])
        self.assertEqual(result["acquired"], ["add", "double"])
        self.assertEqual(result["value"], 14)
        self.assertIs(result["matched"], True)
        self.assertEqual(result["verdict"], "satisfied")
        self.assertEqual(result["state_version"], 3)
        stages = result["stages"]
        self.assertEqual([s["status"] for s in stages],
                         ["capability_missing", "acquired", "capability_missing",
                          "acquired", "ok"])
        self.assertEqual(stages[0]["missing"], ["add", "double"])
        self.assertEqual(stages[1]["state_version"], 1)
        self.assertEqual(stages[2]["missing"], ["double"])
        self.assertEqual(stages[2]["state_version"], 1)
        self.assertEqual(stages[3]["state_version"], 2)
        self.assertEqual(stages[4]["value"], 14)
        self.assertEqual(stages[4]["expected"], 14)
        self.assertEqual(stages[4]["state_version"], 3)

        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            ctx = state.state["mve07"]
            self.assertEqual(state.version, 3)
            self.assertEqual(set(ctx["acquired"]), {"add", "double"})
            self.assertEqual(ctx["last_task"]["value"], 14)
            self.assertEqual(ctx["last_task"]["policy_basis"], "capability_composition")
            self.assertEqual(len(store.list_inputs(process.id)), 3)
            self.assertEqual(store.list_pending_cognition_inputs(process.id, mve07.MVE07_RUN_ID), [])
            events = self._mve_events(store)
            self.assertEqual([e.type for e in events],
                             [MISS, ACQ, MISS, ACQ, D, A, CS, CC, CS, CC, O, F])
            rep_events = [e for e in store.list_events(process.id)
                          if e.type == COGNITION_REPRESENTATION_FORMED_EVENT_TYPE]
            self.assertEqual(events[0].caused_by_event_id, rep_events[0].id)
            self.assertEqual(events[2].caused_by_event_id, rep_events[1].id)
            self.assertEqual(events[4].caused_by_event_id, rep_events[2].id)
            self.assertEqual(events[0].payload["missing"], ["add", "double"])
            self.assertEqual(events[2].payload["missing"], ["double"])
            for index in range(5, 12):
                self.assertEqual(events[index].caused_by_event_id, events[index - 1].id)
            acquired = events[1], events[3]
            for event, cid, version in zip(acquired, ("add", "double"), (1, 2)):
                self.assertEqual(event.payload["capability_id"], cid)
                self.assertEqual(event.payload["version"], 1)
                self.assertTrue(event.payload["read_only"])
                self.assertEqual(event.payload["side_effects"], [])
                self.assertTrue(event.payload["self_test"][0]["passed"])
                self.assertEqual(event.payload["self_test"][0]["actual"],
                                 event.payload["self_test"][0]["expected"])
                memory = store.get_memory(ctx["acquired"][cid])
                self.assertEqual(memory.kind, "mve.capability")
                self.assertEqual(memory.status, "active")
                self.assertEqual(memory.source_event_id, event.id)
                content = json.loads(memory.content)
                self.assertEqual(content["capability_id"], cid)
                self.assertEqual(content["manifest_hash"], event.payload["manifest_hash"])
            calls = events[6:10]
            self.assertEqual(calls[0].payload["capability_id"], "add")
            self.assertEqual(calls[0].payload["arguments"], {"a": 3, "b": 4})
            self.assertNotIn("result", calls[0].payload)
            self.assertEqual(calls[1].payload["result"], 7)
            self.assertEqual(calls[1].payload["call_id"], calls[0].payload["call_id"])
            self.assertEqual(calls[2].payload["capability_id"], "double")
            self.assertEqual(calls[2].payload["arguments"], {"x": 7})
            self.assertEqual(calls[3].payload["result"], 14)
            self.assertEqual(calls[3].payload["call_id"], calls[2].payload["call_id"])
            self.assertNotEqual(calls[0].payload["call_id"], calls[2].payload["call_id"])
            for call_event, cid in zip(calls, ("add", "add", "double", "double")):
                provenance = call_event.payload["provenance"]
                self.assertEqual(provenance["capability_id"], cid)
                self.assertEqual(provenance["memory_id"], ctx["acquired"][cid])
                self.assertEqual(provenance["manifest_hash"],
                                 acquired[0 if cid == "add" else 1].payload["manifest_hash"])
                self.assertEqual(provenance["handler"], "AddCapability" if cid == "add" else "DoubleCapability")
            decision, action, outcome, feedback = events[4], events[5], events[10], events[11]
            self.assertEqual(decision.payload["policy_basis"], "capability_composition")
            self.assertEqual(decision.payload["plan"], ["add", "double"])
            self.assertEqual(action.payload["plan"], ["add", "double"])
            self.assertEqual(outcome.payload["value"], 14)
            self.assertEqual(outcome.payload["expected"], 14)
            self.assertIs(outcome.payload["matched"], True)
            self.assertEqual(feedback.payload["verdict"], "satisfied")
            feedback_memories = [m for m in store.list_memories(process.id)
                                 if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND]
            self.assertEqual(len(feedback_memories), 1)
            fb = json.loads(feedback_memories[0].content)
            self.assertEqual(fb["value"], 14)
            self.assertEqual(fb["verdict"], "satisfied")
            self.assertEqual([c["result"] for c in fb["calls"]], [7, 14])
            self.assertEqual(len([m for m in store.list_memories(process.id)
                                  if m.kind == "mve.capability"]), 2)
            self.assertEqual([e for e in events if e.type.startswith("mve.model.")], [])
            recovery = self._recover(store, process.id)
            self.assertEqual(len(recovery.results), 3)
            self.assertEqual(recovery.chain_conflicts, ())

    def test_no_acquisition_reports_missing_without_fabrication(self) -> None:
        result = mve07.run_task(self.db_path)
        self.assertEqual(result["status"], "capability_missing")
        self.assertEqual(result["missing"], ["add", "double"])
        self.assertNotIn("value", result)
        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 0)
            self.assertNotIn("mve07", state.state)
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            events = self._mve_events(store)
            self.assertEqual([e.type for e in events], [MISS])
            self.assertEqual(events[0].payload["missing"], ["add", "double"])
            self.assertEqual(events[0].payload["goal"], "double_sum")
            self.assertEqual(events[0].payload["a"], 3)
            self.assertEqual(events[0].payload["b"], 4)
            self.assertEqual(events[0].payload["expected_target"], 14)
            self.assertEqual([e for e in events if e.type in (D, A, O, F)], [])
            self.assertEqual([m for m in store.list_memories(process.id)
                              if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND], [])
            self.assertEqual(store.list_pending_cognition_inputs(process.id, mve07.MVE07_RUN_ID), [])
            recovery = self._recover(store, process.id)
            self.assertEqual(len(recovery.results), 1)
            self.assertEqual(recovery.chain_conflicts, ())

    def test_only_one_capability_still_reports_missing(self) -> None:
        add_only = Path(self._tmp.name) / "add-only.db"
        self.assertEqual(mve07.acquire_capability(add_only, "add")["status"], "acquired")
        add_result = mve07.run_task(add_only)
        self.assertEqual(add_result["status"], "capability_missing")
        self.assertEqual(add_result["missing"], ["double"])
        with self._open(add_only) as store:
            process = self._process(store)
            self.assertEqual(store.get_process_state(process.id).version, 1)
            self.assertEqual([e.type for e in self._mve_events(store)], [ACQ, MISS])
            self.assertEqual(len(store.list_inputs(process.id)), 1)
        double_only = Path(self._tmp.name) / "double-only.db"
        self.assertEqual(mve07.acquire_capability(double_only, "double")["status"], "acquired")
        double_result = mve07.run_task(double_only)
        self.assertEqual(double_result["status"], "capability_missing")
        self.assertEqual(double_result["missing"], ["add"])
        with self._open(double_only) as store:
            self.assertEqual([e.type for e in self._mve_events(store)], [ACQ, MISS])
            self.assertEqual(store.get_process_state(self._process(store).id).version, 1)

    def test_repeated_acquire_idempotent_and_unknown_or_self_test_failure_rejected(self) -> None:
        first = mve07.acquire_capability(self.db_path, "add")
        second = mve07.acquire_capability(self.db_path, "add")
        self.assertEqual(first["status"], "acquired")
        self.assertEqual(second["status"], "already_acquired")
        self.assertEqual(second["memory_id"], first["memory_id"])
        self.assertEqual(second["event_id"], first["event_id"])
        self.assertEqual(second["state_version"], 1)
        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 1)
            self.assertEqual(len(state.state["mve07"]["acquired"]), 1)
            self.assertEqual([e.type for e in self._mve_events(store)], [ACQ])
            self.assertEqual(len([m for m in store.list_memories(process.id)
                                  if m.kind == "mve.capability"]), 1)
        with self.assertRaises(mve07.MVE07Error):
            mve07.acquire_capability(self.db_path, "subtract")
        with self._open() as store:
            process = self._process(store)
            self.assertEqual(store.get_process_state(process.id).version, 1)
            self.assertEqual([e.type for e in self._mve_events(store)], [ACQ])
            self.assertEqual(len([m for m in store.list_memories(process.id)
                                  if m.kind == "mve.capability"]), 1)
        bad_manifest = dict(mve07.CAPABILITY_CATALOG["add"]["manifest"])
        bad_catalog = {**dict(mve07.CAPABILITY_CATALOG),
                       "add": {"manifest": bad_manifest, "handler": _WrongAdd()}}
        bad_db = Path(self._tmp.name) / "bad-self-test.db"
        with patch.object(mve07, "CAPABILITY_CATALOG", bad_catalog):
            with self.assertRaises(mve07.MVE07Error):
                mve07.validate_capability("add")
            with self.assertRaises(mve07.MVE07Error):
                mve07.acquire_capability(bad_db, "add")
        with self._open(bad_db) as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 0)
            self.assertNotIn("mve07", state.state)
            self.assertEqual([e for e in self._mve_events(store) if e.type == ACQ], [])
            self.assertEqual([m for m in store.list_memories(process.id)
                              if m.kind == "mve.capability"], [])

    def test_active_capability_requires_state_pointer_and_active_memory(self) -> None:
        mve07.acquire_capability(self.db_path, "add")
        mve07.acquire_capability(self.db_path, "double")
        with self._open() as store:
            process = self._process(store)
            store.set_memory_status(store.get_process_state(process.id).state["mve07"]["acquired"]["add"], "superseded")
        missing = mve07.run_task(self.db_path)
        self.assertEqual(missing["status"], "capability_missing")
        self.assertEqual(missing["missing"], ["add"])
        with self._open() as store:
            process = self._process(store)
            self.assertEqual(store.get_process_state(process.id).version, 2)
            self.assertEqual([e.type for e in self._mve_events(store)], [ACQ, ACQ, MISS])
            self.assertEqual(len([m for m in store.list_memories(process.id)
                                  if m.kind == "mve.capability" and m.status == "active"]), 1)
        again = mve07.acquire_capability(self.db_path, "add")
        self.assertEqual(again["status"], "acquired")
        self.assertEqual(again["state_version"], 3)
        success = mve07.run_task(self.db_path)
        self.assertEqual(success["value"], 14)
        self.assertEqual(success["state_version"], 4)

    def test_handlers_compute_other_inputs_and_mismatch_is_reported(self) -> None:
        self.assertEqual(mve07.add(2, 3), 5)
        self.assertEqual(mve07.double(4), 8)
        self.assertEqual(mve07.validate_capability("add")["version"], 1)
        self.assertEqual(mve07.validate_capability("double")["version"], 1)
        direct = mve07.CAPABILITY_CATALOG["add"]["handler"].invoke(
            CapabilityCall(name="add", arguments={"a": 11, "b": 31}))
        self.assertTrue(direct.ok)
        self.assertEqual(direct.value, 42)
        other = Path(self._tmp.name) / "other.db"
        mve07.acquire_capability(other, "add")
        mve07.acquire_capability(other, "double")
        computed = mve07.run_task(other, a=5, b=6, expected_target=22)
        self.assertEqual(computed["value"], 22)
        self.assertEqual(computed["expected"], 22)
        self.assertIs(computed["matched"], True)
        self.assertEqual([(c["capability_id"], c["arguments"], c["result"])
                          for c in computed["calls"]],
                         [("add", {"a": 5, "b": 6}, 11), ("double", {"x": 11}, 22)])
        mismatch = Path(self._tmp.name) / "mismatch.db"
        mve07.acquire_capability(mismatch, "add")
        mve07.acquire_capability(mismatch, "double")
        retry = mve07.run_task(mismatch, a=3, b=4, expected_target=15)
        self.assertEqual(retry["value"], 14)
        self.assertEqual(retry["expected"], 15)
        self.assertIs(retry["matched"], False)
        self.assertEqual(retry["verdict"], "retry")
        self.assertEqual(retry["state_version"], 3)
        with self._open(mismatch) as store:
            process = self._process(store)
            self.assertEqual(store.get_process_state(process.id).version, 3)
            memories = [m for m in store.list_memories(process.id)
                        if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND]
            self.assertEqual(len(memories), 1)
            self.assertEqual(json.loads(memories[0].content)["verdict"], "retry")

    def test_pending_cognition_input_is_rejected_before_new_input(self) -> None:
        mve07.acquire_capability(self.db_path, "add")
        mve07.acquire_capability(self.db_path, "double")
        with self._open() as store:
            facade = RuntimeFacade(store)
            process, _ = mve01._ensure_bootstrap(store, facade)
            facade.submit_input(process.id, mve01.MVE_INPUT_KIND,
                                mve01._task_payload(["alpha"]),
                                source_type=mve01.MVE_SOURCE_TYPE,
                                source_id=mve01.MVE_SOURCE_ID)
        with self.assertRaises(mve07.MVE07Error):
            mve07.run_task(self.db_path)
        with self._open() as store:
            process = self._process(store)
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            self.assertEqual(len(store.list_pending_cognition_inputs(process.id, mve07.MVE07_RUN_ID)), 1)
            self.assertEqual(store.get_process_state(process.id).version, 2)
            self.assertEqual([e.type for e in self._mve_events(store)], [ACQ, ACQ])

    def test_guard_rejects_default_var_and_memory_paths(self) -> None:
        var_path = config.PROJECT_ROOT / "var" / f"mve07-guard-{id(self)}.db"
        self.assertFalse(var_path.exists())
        for path in (config.DEFAULT_DB_PATH, var_path, ":memory:"):
            with self.subTest(path=str(path)):
                with self.assertRaises(mve01.MVE01Error):
                    mve07.run_task(path)
                with self.assertRaises(mve01.MVE01Error):
                    mve07.acquire_capability(path, "add")
                with self.assertRaises(mve01.MVE01Error):
                    mve07.run_demo(path)
        self.assertFalse(var_path.exists())

    def test_cli_demo_prints_json_and_persists_full_chain(self) -> None:
        code, stdout, stderr = self._run_cli(self.db_path)
        self.assertEqual(code, 0)
        self.assertEqual(stderr, "")
        data = json.loads(stdout)
        self.assertEqual(data["experiment"], "mve-07")
        self.assertEqual(data["initial_missing"], ["add", "double"])
        self.assertEqual(data["missing_after_add"], ["double"])
        self.assertEqual(data["value"], 14)
        self.assertIs(data["matched"], True)
        self.assertEqual(data["state_version"], 3)
        with self._open() as store:
            process = self._process(store)
            self.assertEqual(store.get_process_state(process.id).version, 3)
            self.assertEqual(len(store.list_inputs(process.id)), 3)
            self.assertEqual([e.type for e in self._mve_events(store)],
                             [MISS, ACQ, MISS, ACQ, D, A, CS, CC, CS, CC, O, F])
        code_again, _, stderr_again = self._run_cli(self.db_path)
        self.assertNotEqual(code_again, 0)
        self.assertIn("fresh DB", stderr_again)


if __name__ == "__main__":
    unittest.main()
