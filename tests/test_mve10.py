"""Self-checks for MVE-10: multi-round E4 loop, fault recovery, restart."""

from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from seednode import config, mve01, mve07, mve08, mve09, mve10
from seednode.cognition import COGNITION_MECHANISM_KIND
from seednode.cognition_service import CognitionService
from seednode.storage import SQLiteStore


ROOT = Path(__file__).resolve().parent.parent
INST = mve08.MVE_PROVIDER_INSTALLED
REPL = mve08.MVE_PROVIDER_REPLACED
SM = mve09.MVE_SELF_MODEL_UPDATED
LA = mve09.MVE_LEARNING_APPLIED
D = mve01.MVE_DECISION_RECORDED
A = mve01.MVE_ACTION_REQUESTED
O = mve01.MVE_OUTCOME_RECORDED
F = mve01.MVE_FEEDBACK_RECORDED
CS = mve07.MVE_CAPABILITY_CALL_STARTED
CC = mve07.MVE_CAPABILITY_CALL_COMPLETED
TASK_TYPES = [D, A, CS, CC, CS, CC, O, F]
NORMAL_TYPES = [INST, INST, SM] + TASK_TYPES + TASK_TYPES + [LA, REPL, SM] + TASK_TYPES + TASK_TYPES + [LA, REPL, SM] + TASK_TYPES
FAULT_TYPES = [INST, INST, SM] + TASK_TYPES + TASK_TYPES + TASK_TYPES + [LA, REPL, SM] + TASK_TYPES + TASK_TYPES + [LA, REPL, SM] + TASK_TYPES


class MVE10LoopTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db_path = Path(self._tmp.name) / "mve10.db"

    def _open(self, path: Path | None = None) -> SQLiteStore:
        return SQLiteStore(path or self.db_path).open_existing()

    def _process(self, store: SQLiteStore):
        processes = [p for p in store.list_processes() if p.name == mve01.MVE_PROCESS_NAME]
        self.assertEqual(len(processes), 1)
        return processes[0]

    def _events(self, store: SQLiteStore) -> list:
        return [e for e in store.list_events(self._process(store).id) if e.type.startswith("mve.")]

    def _recover(self, store: SQLiteStore, process_id: str):
        mechanisms = [m for m in store.list_mechanisms(process_id)
                      if m.kind == COGNITION_MECHANISM_KIND and m.status == "active"]
        self.assertEqual(len(mechanisms), 1)
        return CognitionService(store, process_id, mve09.MVE09_RUN_ID, mechanisms[0].id).recover()

    def _run_cli(self, path: Path, *extra: str):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = mve10.main(["demo", "--db", str(path), *extra])
        return code, out.getvalue(), err.getvalue()

    def test_five_rounds_switch_v1_v2_v1_with_self_model_history(self) -> None:
        result = mve10.run_demo(self.db_path)
        self.assertEqual(result["experiment"], "mve-10")
        self.assertEqual(result["status"], "ok")
        self.assertIs(result["fault_round"], False)
        self.assertIsNone(result["fault"])
        self.assertEqual(result["values"], [14, 14, 23, 23, 22])
        self.assertEqual(result["matched"], [True, False, True, False, True])
        self.assertEqual(result["verdicts"], ["satisfied", "retry", "satisfied", "retry", "satisfied"])
        self.assertEqual(result["learned"], [False, True, False, True, False])
        self.assertEqual(result["revisions"], [1, 2, 3])
        self.assertEqual(result["round_revisions"], [1, 2, 2, 3, 3])
        self.assertEqual(result["transitions"], [{"from": "double_v1", "to": "double_inc_v2"},
                                                 {"from": "double_inc_v2", "to": "double_v1"}])
        self.assertEqual(result["transition_labels"], ["double_v1→double_inc_v2", "double_inc_v2→double_v1"])
        self.assertEqual(result["state_versions"], [4, 7, 8, 11, 12])
        self.assertEqual(result["task_state_versions"], [4, 5, 8, 9, 12])
        self.assertEqual(result["state_version"], 12)
        self.assertEqual(result["final_mve09_revision"], 3)
        self.assertEqual(result["process_count"], 1)
        self.assertEqual(result["inputs"], 5)
        self.assertEqual(result["pending"], 0)
        self.assertEqual(result["recover"], {"results": 5, "unprocessed": 0, "conflicts": 0})
        self.assertEqual(result["model_events"], [])
        self.assertEqual(result["model_memories"], 0)
        self.assertEqual(len(result["rounds"]), 5)
        self.assertEqual(result["rounds"][1]["transition"], {"from": "double_v1", "to": "double_inc_v2"})
        self.assertEqual(result["rounds"][3]["transition"], {"from": "double_inc_v2", "to": "double_v1"})
        self.assertEqual(result["self_model"]["revision"], 3)
        self.assertEqual(result["self_model"]["permissions"], {
            "allowed_slots": ["add", "transform"], "allowed_providers": ["add", "double_v1"]})
        self.assertEqual(result["initial_self_model"]["permissions"], {
            "allowed_slots": ["add", "transform"], "allowed_providers": ["add", "double_v1"]})
        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            ctx = state.state["mve09"]
            self.assertEqual(state.version, 12)
            self.assertEqual(state.state["mve08"]["last_task"]["value"], 22)
            self.assertEqual(ctx["revision"], 3)
            events = self._events(store)
            self.assertEqual([e.type for e in events], NORMAL_TYPES)
            self.assertEqual(len(events), 49)
            add_mem = events[0].payload["new_memory_id"]
            v1_initial = events[1].payload["new_memory_id"]
            v2_mem = events[20].payload["new_memory_id"]
            v1_final = events[39].payload["new_memory_id"]
            self.assertEqual(state.state["mve08"]["slots"], {"add": add_mem, "transform": v1_final})
            self.assertEqual(ctx["self_model_memory_id"],
                             [m for m in store.list_memories(process.id) if m.kind == "mve.self_model"][-1].id)
            sm_memories = [m for m in store.list_memories(process.id) if m.kind == "mve.self_model"]
            self.assertEqual([(m.status, m.source_event_id, json.loads(m.content)["revision"]) for m in sm_memories],
                             [("superseded", events[2].id, 1), ("superseded", events[21].id, 2),
                              ("active", events[40].id, 3)])
            self.assertEqual([json.loads(m.content)["revision"] for m in sm_memories], [1, 2, 3])
            providers = {m.id: m for m in store.list_memories(process.id) if m.kind == "mve.provider"}
            self.assertEqual(providers[add_mem].status, "active")
            self.assertEqual(providers[v1_initial].status, "superseded")
            self.assertEqual(providers[v2_mem].status, "superseded")
            self.assertEqual(providers[v1_final].status, "active")
            self.assertEqual(json.loads(providers[v1_final].content)["provider_id"], "double_v1")
            feedback = [m for m in store.list_memories(process.id) if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND]
            self.assertEqual([json.loads(m.content)["verdict"] for m in feedback],
                             ["satisfied", "retry", "satisfied", "retry", "satisfied"])
            self.assertEqual(len(feedback), 5)
            self.assertEqual(events[19].caused_by_event_id, events[18].id)
            self.assertIsNone(events[20].caused_by_event_id)
            self.assertEqual(events[21].caused_by_event_id, events[19].id)
            self.assertEqual(events[38].caused_by_event_id, events[37].id)
            self.assertIsNone(events[39].caused_by_event_id)
            self.assertEqual(events[40].caused_by_event_id, events[38].id)
            ll = json.loads(sm_memories[-1].content)["last_learning"]
            self.assertEqual(ll["feedback_event_id"], events[37].id)
            self.assertEqual(ll["from_provider_id"], "double_inc_v2")
            self.assertEqual(ll["to_provider_id"], "double_v1")
            self.assertEqual(ll["from_memory_id"], v2_mem)
            self.assertEqual(ll["to_memory_id"], v1_final)
            self.assertEqual(ll["learning_event_id"], events[38].id)
            self.assertEqual(ll["provider_event_id"], events[39].id)
            self.assertEqual([e for e in events if e.type.startswith("mve.model.")], [])
            self.assertEqual([m for m in store.list_memories(process.id) if m.kind.startswith("mve.model")], [])
            recovery = self._recover(store, process.id)
            self.assertEqual((len(recovery.results), len(recovery.unprocessed_input_ids),
                              len(recovery.chain_conflicts)), (5, 0, 0))
            self.assertEqual(store.list_pending_cognition_inputs(process.id, mve09.MVE09_RUN_ID), [])

    def test_fault_round_rolls_back_whole_db_then_continues_loop(self) -> None:
        result = mve10.run_demo(self.db_path, fault_round=True)
        self.assertIs(result["fault_round"], True)
        self.assertEqual(result["values"], [14, 14, 23, 23, 22])
        self.assertEqual(result["matched"], [True, False, True, False, True])
        self.assertEqual(result["verdicts"], ["satisfied", "retry", "satisfied", "retry", "satisfied"])
        self.assertEqual(result["learned"], [False, True, False, True, False])
        self.assertEqual(result["revisions"], [1, 2, 3])
        self.assertEqual(result["transitions"], [{"from": "double_v1", "to": "double_inc_v2"},
                                                 {"from": "double_inc_v2", "to": "double_v1"}])
        self.assertEqual(result["state_versions"], [4, 8, 9, 12, 13])
        self.assertEqual(result["state_version"], 13)
        self.assertEqual(result["inputs"], 6)
        self.assertEqual(result["pending"], 0)
        self.assertEqual(result["recover"], {"results": 6, "unprocessed": 0, "conflicts": 0})
        self.assertEqual(result["model_events"], [])
        self.assertEqual(result["model_memories"], 0)
        fault = result["fault"]
        self.assertEqual(fault["failpoint"], "after_provider_replaced")
        self.assertEqual(fault["error_type"], "MVE09Error")
        self.assertIn("injected failure after provider.replaced", fault["error_message"])
        self.assertEqual(fault["probe"], {"value": 14, "verdict": "retry", "learned": False,
                                          "reason": "disabled", "task_state_version": 5,
                                          "self_model_revision": 1})
        self.assertTrue(fault["hash_identical"])
        self.assertTrue(fault["snapshot_identical"])
        self.assertTrue(fault["rolled_back"])
        self.assertEqual(fault["db_hash_before"], fault["db_hash_after"])
        self.assertEqual(fault["retry"]["value"], 14)
        self.assertEqual(fault["retry"]["verdict"], "retry")
        self.assertIs(fault["retry"]["learned"], True)
        self.assertEqual(fault["retry"]["revision"], 2)
        self.assertEqual(fault["retry"]["state_version"], 8)
        self.assertEqual(fault["retry"]["transition"], {"from": "double_v1", "to": "double_inc_v2"})
        self.assertIs(fault["recovered"], True)
        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 13)
            self.assertEqual(state.state["mve09"]["revision"], 3)
            events = self._events(store)
            self.assertEqual([e.type for e in events], FAULT_TYPES)
            self.assertEqual(len(events), 57)
            self.assertEqual(len([e for e in events if e.type == LA]), 2)
            self.assertEqual(len([e for e in events if e.type == REPL]), 2)
            self.assertEqual(len([e for e in events if e.type == SM]), 3)
            self.assertEqual(len([m for m in store.list_memories(process.id) if m.kind == "mve.provider"]), 4)
            self.assertEqual(len([m for m in store.list_memories(process.id) if m.kind == "mve.self_model"]), 3)
            feedback = [m for m in store.list_memories(process.id) if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND]
            self.assertEqual([json.loads(m.content)["verdict"] for m in feedback],
                             ["satisfied", "retry", "retry", "satisfied", "retry", "satisfied"])
            self.assertEqual(len(feedback), 6)
            active_provider = state.state["mve08"]["slots"]["transform"]
            self.assertEqual(json.loads(store.get_memory(active_provider).content)["provider_id"], "double_v1")
            recovery = self._recover(store, process.id)
            self.assertEqual((len(recovery.results), len(recovery.unprocessed_input_ids),
                              len(recovery.chain_conflicts)), (6, 0, 0))
            self.assertEqual([e for e in events if e.type.startswith("mve.model.")], [])

    def test_restart_new_process_uses_current_provider_and_keeps_rev3(self) -> None:
        mve10.run_demo(self.db_path)
        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            before = (state.version, state.state["mve09"]["revision"],
                      state.state["mve08"]["slots"]["transform"],
                      len([e for e in self._events(store) if e.type == LA]),
                      len([e for e in self._events(store) if e.type.startswith("mve.model.")]))
            self.assertEqual(before[0:2], (12, 3))
            self.assertEqual(before[3], 2)
        script = ("import json; from seednode import mve10; "
                  f"print(json.dumps(mve10.run_round({str(self.db_path)!r}, 5, 6, 22, True)))")
        completed = subprocess.run([sys.executable, "-c", script], cwd=str(ROOT),
                                   env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"},
                                   capture_output=True, text=True, timeout=60)
        self.assertEqual(completed.returncode, 0, completed.stderr)
        after_result = json.loads(completed.stdout)
        self.assertEqual(after_result["value"], 22)
        self.assertEqual(after_result["verdict"], "satisfied")
        self.assertEqual(after_result["learning"], {"learned": False, "reason": "not_retry"})
        self.assertEqual(after_result["self_model"]["revision"], 3)
        self.assertEqual(after_result["task"]["state_version"], 13)
        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 13)
            self.assertEqual(state.state["mve09"]["revision"], 3)
            self.assertEqual(state.state["mve08"]["slots"]["transform"], before[2])
            self.assertEqual(len(store.list_inputs(process.id)), 6)
            self.assertEqual(len([e for e in self._events(store) if e.type == LA]), 2)
            self.assertEqual(len([e for e in self._events(store) if e.type == REPL]), 2)
            self.assertEqual(len([m for m in store.list_memories(process.id) if m.kind == "mve.self_model"]), 3)
            self.assertEqual([e for e in self._events(store) if e.type.startswith("mve.model.")], [])
            self.assertEqual([m for m in store.list_memories(process.id) if m.kind.startswith("mve.model")], [])
            recovery = self._recover(store, process.id)
            self.assertEqual((len(recovery.results), len(recovery.unprocessed_input_ids),
                              len(recovery.chain_conflicts)), (6, 0, 0))

    def test_guard_and_cli_normal_and_old_db_rejection(self) -> None:
        var_path = config.PROJECT_ROOT / "var" / f"mve10-guard-{id(self)}.db"
        self.assertFalse(var_path.exists())
        for path in (config.DEFAULT_DB_PATH, var_path, ":memory:"):
            with self.subTest(path=str(path)):
                with self.assertRaises(mve01.MVE01Error):
                    mve10.run_demo(path)
                with self.assertRaises(mve01.MVE01Error):
                    mve10.run_round(path, expected_target=14)
        self.assertFalse(var_path.exists())
        code, stdout, stderr = self._run_cli(self.db_path)
        self.assertEqual(code, 0)
        self.assertEqual(stderr, "")
        data = json.loads(stdout)
        self.assertEqual(data["values"], [14, 14, 23, 23, 22])
        self.assertEqual(data["verdicts"], ["satisfied", "retry", "satisfied", "retry", "satisfied"])
        self.assertEqual(data["revisions"], [1, 2, 3])
        self.assertEqual(data["state_version"], 12)
        self.assertEqual(data["fault"], None)
        with self._open() as store:
            process = self._process(store)
            self.assertEqual(store.get_process_state(process.id).version, 12)
            self.assertEqual(len([e for e in self._events(store) if e.type == LA]), 2)
            self.assertEqual(len([m for m in store.list_memories(process.id) if m.kind == "mve.self_model"]), 3)
        again, _, stderr_again = self._run_cli(self.db_path)
        self.assertNotEqual(again, 0)
        self.assertIn("fresh DB", stderr_again)

    def test_cli_fault_round_outputs_recovered_loop(self) -> None:
        path = Path(self._tmp.name) / "fault-cli.db"
        code, stdout, stderr = self._run_cli(path, "--fault-round")
        self.assertEqual(code, 0)
        self.assertEqual(stderr, "")
        data = json.loads(stdout)
        self.assertEqual(data["values"], [14, 14, 23, 23, 22])
        self.assertEqual(data["learned"], [False, True, False, True, False])
        self.assertEqual(data["revisions"], [1, 2, 3])
        self.assertEqual(data["state_version"], 13)
        self.assertEqual(data["fault"]["failpoint"], "after_provider_replaced")
        self.assertEqual(data["fault"]["error_type"], "MVE09Error")
        self.assertIs(data["fault"]["rolled_back"], True)
        self.assertIs(data["fault"]["recovered"], True)
        self.assertTrue(data["fault"]["hash_identical"])
        with self._open(path) as store:
            process = self._process(store)
            self.assertEqual(store.get_process_state(process.id).version, 13)
            self.assertEqual(len([e for e in self._events(store) if e.type == LA]), 2)
            self.assertEqual(len([e for e in self._events(store) if e.type == REPL]), 2)
            self.assertEqual([e for e in self._events(store) if e.type.startswith("mve.model.")], [])


if __name__ == "__main__":
    unittest.main()
