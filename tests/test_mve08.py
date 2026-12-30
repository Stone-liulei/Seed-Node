"""Self-checks for MVE-08: provider replacement, rollback, and history continuity."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from seednode import config, mve01, mve08
from seednode.cognition import (
    COGNITION_MECHANISM_KIND,
    COGNITION_REPRESENTATION_FORMED_EVENT_TYPE,
)
from seednode.cognition_service import CognitionService
from seednode.ports.capability import CapabilityResult
from seednode.runtime import RuntimeFacade
from seednode.storage import SQLiteStore


INST = mve08.MVE_PROVIDER_INSTALLED
REPL = mve08.MVE_PROVIDER_REPLACED
MISS = mve08.MVE_CAPABILITY_MISSING
CS = mve08.MVE_CAPABILITY_CALL_STARTED
CC = mve08.MVE_CAPABILITY_CALL_COMPLETED
D = mve01.MVE_DECISION_RECORDED
A = mve01.MVE_ACTION_REQUESTED
O = mve01.MVE_OUTCOME_RECORDED
F = mve01.MVE_FEEDBACK_RECORDED


class _WrongProvider:
    name = "double_v1"

    def invoke(self, call):
        return CapabilityResult(True, value=0)


class MVE08ExperimentTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db_path = Path(self._tmp.name) / "mve08.db"

    def _open(self, path: Path | None = None) -> SQLiteStore:
        return SQLiteStore(path or self.db_path).open_existing()

    def _process(self, store: SQLiteStore):
        processes = [p for p in store.list_processes() if p.name == mve01.MVE_PROCESS_NAME]
        self.assertEqual(len(processes), 1)
        return processes[0]

    def _mve_events(self, store: SQLiteStore) -> list:
        return [e for e in store.list_events(self._process(store).id)
                if e.type.startswith("mve.")]

    def _snapshot(self, path: Path | None = None):
        with self._open(path) as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            return (state.version, dict(state.state.get("mve08", {}).get("slots", {})),
                    [(m.id, m.status) for m in store.list_memories(process.id)],
                    [e.id for e in store.list_events(process.id)])

    def _recover(self, store: SQLiteStore, process_id: str):
        mechanisms = [m for m in store.list_mechanisms(process_id)
                      if m.kind == COGNITION_MECHANISM_KIND and m.status == "active"]
        self.assertEqual(len(mechanisms), 1)
        return CognitionService(store, process_id, mve08.MVE08_RUN_ID, mechanisms[0].id).recover()

    def _run_cli(self, path: Path):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = mve08.main(["demo", "--db", str(path)])
        return code, out.getvalue(), err.getvalue()

    def test_demo_14_15_14_with_history_and_current_provenance(self) -> None:
        result = mve08.run_demo(self.db_path)
        self.assertEqual(result["experiment"], "mve-08")
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["values"], [14, 15, 14])
        self.assertEqual(result["matched"], [True, True, True])
        self.assertEqual(result["state_version"], 7)
        self.assertEqual([s["status"] for s in result["stages"]],
                         ["installed", "installed", "ok", "replaced", "ok", "replaced", "ok"])
        self.assertEqual(result["task_v1"]["value"], 14)
        self.assertEqual(result["task_v2"]["value"], 15)
        self.assertEqual(result["task_rollback"]["value"], 14)
        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            ctx = state.state["mve08"]
            self.assertEqual(state.version, 7)
            self.assertEqual(len([p for p in store.list_processes() if p.name == mve01.MVE_PROCESS_NAME]), 1)
            self.assertEqual(ctx["last_task"]["value"], 14)
            self.assertEqual(ctx["last_task"]["policy_basis"], "provider_composition")
            self.assertEqual(len(store.list_inputs(process.id)), 3)
            self.assertEqual(store.list_pending_cognition_inputs(process.id, mve08.MVE08_RUN_ID), [])
            events = self._mve_events(store)
            expected_types = [INST, INST, D, A, CS, CC, CS, CC, O, F,
                              REPL, D, A, CS, CC, CS, CC, O, F,
                              REPL, D, A, CS, CC, CS, CC, O, F]
            self.assertEqual([e.type for e in events], expected_types)
            add_inst, v1_inst, v2_rep, back_rep = events[0], events[1], events[10], events[19]
            self.assertEqual(add_inst.payload["slot"], "add")
            self.assertEqual(add_inst.payload["old_provider_id"], None)
            self.assertEqual(v1_inst.payload["slot"], "transform")
            self.assertEqual(v1_inst.payload["new_provider_id"], "double_v1")
            self.assertEqual(v1_inst.payload["new_version"], 1)
            self.assertEqual(v1_inst.payload["new_handler"], "DoubleV1Provider")
            self.assertIsNone(v1_inst.payload["old_memory_id"])
            v1_mem, v2_mem, back_mem = (v1_inst.payload["new_memory_id"],
                                        v2_rep.payload["new_memory_id"],
                                        back_rep.payload["new_memory_id"])
            add_mem = add_inst.payload["new_memory_id"]
            self.assertEqual(ctx["slots"], {"add": add_mem, "transform": back_mem})
            self.assertNotEqual(v1_mem, v2_mem)
            self.assertNotEqual(v1_mem, back_mem)
            self.assertNotEqual(v2_mem, back_mem)
            self.assertEqual(v2_rep.payload["old_provider_id"], "double_v1")
            self.assertEqual(v2_rep.payload["old_version"], 1)
            self.assertEqual(v2_rep.payload["old_handler"], "DoubleV1Provider")
            self.assertEqual(v2_rep.payload["old_memory_id"], v1_mem)
            self.assertEqual(v2_rep.payload["new_provider_id"], "double_inc_v2")
            self.assertEqual(v2_rep.payload["new_version"], 2)
            self.assertEqual(v2_rep.payload["new_handler"], "DoubleIncV2Provider")
            self.assertEqual(v2_rep.payload["manifest_hash"], v2_rep.payload["new_manifest_hash"])
            self.assertEqual(back_rep.payload["old_provider_id"], "double_inc_v2")
            self.assertEqual(back_rep.payload["old_memory_id"], v2_mem)
            self.assertEqual(back_rep.payload["new_provider_id"], "double_v1")
            self.assertEqual(back_rep.payload["new_memory_id"], back_mem)
            for memory_id, cid, status in ((v1_mem, "double_v1", "superseded"),
                                           (v2_mem, "double_inc_v2", "superseded"),
                                           (back_mem, "double_v1", "active"),
                                           (add_mem, "add", "active")):
                memory = store.get_memory(memory_id)
                self.assertEqual(memory.kind, "mve.provider")
                self.assertEqual(memory.status, status)
                self.assertEqual(json.loads(memory.content)["provider_id"], cid)
            self.assertEqual(store.get_memory(v1_mem).status, "superseded")
            self.assertEqual(store.get_memory(v2_mem).status, "superseded")
            self.assertEqual(store.get_memory(back_mem).status, "active")
            rep_events = [e for e in store.list_events(process.id)
                          if e.type == COGNITION_REPRESENTATION_FORMED_EVENT_TYPE]
            self.assertEqual(len(rep_events), 3)
            for base in (2, 11, 20):
                block = events[base:base + 8]
                self.assertEqual(block[0].caused_by_event_id, rep_events[(base - 2) // 9].id)
                for index in range(1, 8):
                    self.assertEqual(block[index].caused_by_event_id, block[index - 1].id)
            transform_calls = [events[6], events[7], events[15], events[16], events[24], events[25]]
            self.assertEqual([e.payload["provider_id"] for e in transform_calls],
                             ["double_v1", "double_v1", "double_inc_v2", "double_inc_v2",
                              "double_v1", "double_v1"])
            for started, completed, provider_id, version, handler, memory_id, expected in (
                    (events[6], events[7], "double_v1", 1, "DoubleV1Provider", v1_mem, 14),
                    (events[15], events[16], "double_inc_v2", 2, "DoubleIncV2Provider", v2_mem, 15),
                    (events[24], events[25], "double_v1", 1, "DoubleV1Provider", back_mem, 14)):
                self.assertEqual(started.payload["slot"], "transform")
                self.assertEqual(started.payload["provider_id"], provider_id)
                self.assertEqual(started.payload["arguments"], {"x": 7})
                self.assertEqual(completed.payload["result"], expected)
                self.assertEqual(completed.payload["call_id"], started.payload["call_id"])
                provenance = started.payload["provenance"]
                self.assertEqual(provenance["slot"], "transform")
                self.assertEqual(provenance["provider_id"], provider_id)
                self.assertEqual(provenance["version"], version)
                self.assertEqual(provenance["handler"], handler)
                self.assertEqual(provenance["memory_id"], memory_id)
                self.assertEqual(provenance["manifest_hash"],
                                 (v1_inst if version == 1 else v2_rep).payload["new_manifest_hash"])
                self.assertEqual(completed.payload["provenance"], provenance)
            add_calls = [events[4], events[5], events[13], events[14], events[22], events[23]]
            for started, completed in ((add_calls[0], add_calls[1]), (add_calls[2], add_calls[3]),
                                       (add_calls[4], add_calls[5])):
                self.assertEqual(started.payload["provider_id"], "add")
                self.assertEqual(started.payload["arguments"], {"a": 3, "b": 4})
                self.assertEqual(completed.payload["result"], 7)
                self.assertEqual(started.payload["provenance"]["memory_id"], add_mem)
                self.assertEqual(started.payload["provenance"]["handler"], "AddProvider")
            for index, value in ((8, 14), (17, 15), (26, 14)):
                self.assertEqual(events[index].payload["value"], value)
                self.assertEqual(events[index + 1].payload["verdict"], "satisfied")
            self.assertEqual([e for e in events if e.type.startswith("mve.model.")], [])
            self.assertEqual([m for m in store.list_memories(process.id)
                              if m.kind.startswith("mve.model")], [])
            recovery = self._recover(store, process.id)
            self.assertEqual(len(recovery.results), 3)
            self.assertEqual(recovery.chain_conflicts, ())

    def test_missing_slots_never_fabricate(self) -> None:
        none_result = mve08.run_task(self.db_path)
        self.assertEqual(none_result["status"], "capability_missing")
        self.assertEqual(none_result["missing"], ["add", "transform"])
        self.assertNotIn("value", none_result)
        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 0)
            self.assertNotIn("mve08", state.state)
            self.assertEqual([e.type for e in self._mve_events(store)], [MISS])
            self.assertEqual([e for e in self._mve_events(store) if e.type in (D, A, O, F)], [])
            self.assertEqual([m for m in store.list_memories(process.id)
                              if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND], [])
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            self.assertEqual(len(self._recover(store, process.id).results), 1)
        add_only = Path(self._tmp.name) / "add-only.db"
        mve08.install_provider(add_only, "add", "add")
        add_result = mve08.run_task(add_only)
        self.assertEqual(add_result["missing"], ["transform"])
        with self._open(add_only) as store:
            self.assertEqual(store.get_process_state(self._process(store).id).version, 1)
            self.assertEqual([e.type for e in self._mve_events(store)], [INST, MISS])
        transform_only = Path(self._tmp.name) / "transform-only.db"
        mve08.install_provider(transform_only, "transform", "double_v1")
        transform_result = mve08.run_task(transform_only)
        self.assertEqual(transform_result["missing"], ["add"])
        with self._open(transform_only) as store:
            self.assertEqual(store.get_process_state(self._process(store).id).version, 1)
            self.assertEqual([e.type for e in self._mve_events(store)], [INST, MISS])

    def test_failed_replacement_keeps_active_state_events_and_memory(self) -> None:
        mve08.install_provider(self.db_path, "add", "add")
        mve08.install_provider(self.db_path, "transform", "double_v1")
        self.assertEqual(mve08.run_task(self.db_path, expected_target=14)["value"], 14)
        mve08.replace_provider(self.db_path, "transform", "double_inc_v2")
        self.assertEqual(mve08.run_task(self.db_path, expected_target=15)["value"], 15)
        before = self._snapshot()
        with self.assertRaises(mve08.MVE08Error):
            mve08.replace_provider(self.db_path, "transform", "does_not_exist")
        self.assertEqual(self._snapshot(), before)
        bad_manifest = dict(mve08.PROVIDER_CATALOG["double_v1"]["manifest"])
        bad_manifest["handler"] = "_WrongProvider"
        bad_providers = {**dict(mve08.PROVIDER_CATALOG),
                         "double_v1": {"manifest": bad_manifest, "handler": _WrongProvider()}}
        with self.assertRaises(mve08.MVE08Error):
            mve08.replace_provider(self.db_path, "transform", "double_v1", providers=bad_providers)
        self.assertEqual(self._snapshot(), before)
        self.assertEqual(mve08.run_task(self.db_path, expected_target=15)["value"], 15)
        with self._open() as store:
            process = self._process(store)
            ctx = store.get_process_state(process.id).state["mve08"]
            v2_mem = ctx["slots"]["transform"]
            self.assertEqual(json.loads(store.get_memory(v2_mem).content)["provider_id"], "double_inc_v2")
            self.assertEqual(store.get_memory(v2_mem).status, "active")
            self.assertEqual(store.get_process_state(process.id).version, 6)

    def test_install_replace_semantics_idempotent_and_slot_guarded(self) -> None:
        first = mve08.install_provider(self.db_path, "add", "add")
        again = mve08.install_provider(self.db_path, "add", "add")
        self.assertEqual(first["status"], "installed")
        self.assertEqual(again["status"], "already_active")
        self.assertEqual(again["state_version"], 1)
        mve08.install_provider(self.db_path, "transform", "double_v1")
        before = self._snapshot()
        with self.assertRaises(mve08.MVE08Error):
            mve08.install_provider(self.db_path, "transform", "double_inc_v2")
        self.assertEqual(self._snapshot(), before)
        same = mve08.replace_provider(self.db_path, "transform", "double_v1")
        self.assertEqual(same["status"], "already_active")
        self.assertEqual(self._snapshot(), before)
        changed = mve08.replace_provider(self.db_path, "transform", "double_inc_v2")
        self.assertEqual(changed["status"], "replaced")
        self.assertEqual(changed["state_version"], 3)
        with self._open() as store:
            process = self._process(store)
            ctx = store.get_process_state(process.id).state["mve08"]
            self.assertEqual(store.get_memory(ctx["slots"]["transform"]).status, "active")
            self.assertEqual(json.loads(store.get_memory(ctx["slots"]["transform"]).content)["provider_id"],
                             "double_inc_v2")
            old = store.get_memory(before[1]["transform"])
            self.assertEqual(old.status, "superseded")

    def test_handlers_compute_other_inputs_and_mismatch_is_retry(self) -> None:
        self.assertEqual(mve08.add(3, 4), 7)
        self.assertEqual(mve08.double_v1(7), 14)
        self.assertEqual(mve08.double_inc_v2(7), 15)
        self.assertEqual(mve08.validate_provider("add", "add")["version"], 1)
        self.assertEqual(mve08.validate_provider("transform", "double_v1")["version"], 1)
        self.assertEqual(mve08.validate_provider("transform", "double_inc_v2")["version"], 2)
        other = Path(self._tmp.name) / "other.db"
        mve08.install_provider(other, "add", "add")
        mve08.install_provider(other, "transform", "double_v1")
        v1 = mve08.run_task(other, a=5, b=6, expected_target=22)
        self.assertEqual(v1["value"], 22)
        self.assertEqual([(c["provider_id"], c["arguments"], c["result"]) for c in v1["calls"]],
                         [("add", {"a": 5, "b": 6}, 11), ("double_v1", {"x": 11}, 22)])
        mve08.replace_provider(other, "transform", "double_inc_v2")
        v2 = mve08.run_task(other, a=5, b=6, expected_target=23)
        self.assertEqual(v2["value"], 23)
        self.assertEqual([(c["provider_id"], c["arguments"], c["result"]) for c in v2["calls"]],
                         [("add", {"a": 5, "b": 6}, 11), ("double_inc_v2", {"x": 11}, 23)])
        mismatch = Path(self._tmp.name) / "mismatch.db"
        mve08.install_provider(mismatch, "add", "add")
        mve08.install_provider(mismatch, "transform", "double_v1")
        retry = mve08.run_task(mismatch, a=3, b=4, expected_target=15)
        self.assertEqual(retry["value"], 14)
        self.assertEqual(retry["expected"], 15)
        self.assertIs(retry["matched"], False)
        self.assertEqual(retry["verdict"], "retry")
        self.assertEqual(retry["state_version"], 3)
        with self._open(mismatch) as store:
            process = self._process(store)
            memories = [m for m in store.list_memories(process.id)
                        if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND]
            self.assertEqual(json.loads(memories[0].content)["verdict"], "retry")

    def test_pending_cognition_input_is_rejected_before_new_input(self) -> None:
        mve08.install_provider(self.db_path, "add", "add")
        mve08.install_provider(self.db_path, "transform", "double_v1")
        with self._open() as store:
            facade = RuntimeFacade(store)
            process, _ = mve01._ensure_bootstrap(store, facade)
            facade.submit_input(process.id, mve01.MVE_INPUT_KIND,
                                mve01._task_payload(["alpha"]),
                                source_type=mve01.MVE_SOURCE_TYPE,
                                source_id=mve01.MVE_SOURCE_ID)
        before = self._snapshot()
        with self.assertRaises(mve08.MVE08Error):
            mve08.run_task(self.db_path)
        self.assertEqual(self._snapshot(), before)
        with self._open() as store:
            process = self._process(store)
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            self.assertEqual(len(store.list_pending_cognition_inputs(process.id, mve08.MVE08_RUN_ID)), 1)

    def test_guard_rejects_default_var_and_memory_paths(self) -> None:
        var_path = config.PROJECT_ROOT / "var" / f"mve08-guard-{id(self)}.db"
        self.assertFalse(var_path.exists())
        for path in (config.DEFAULT_DB_PATH, var_path, ":memory:"):
            with self.subTest(path=str(path)):
                with self.assertRaises(mve01.MVE01Error):
                    mve08.run_task(path)
                with self.assertRaises(mve01.MVE01Error):
                    mve08.install_provider(path, "add", "add")
                with self.assertRaises(mve01.MVE01Error):
                    mve08.run_demo(path)
        self.assertFalse(var_path.exists())

    def test_cli_demo_outputs_values_and_persists_chain(self) -> None:
        code, stdout, stderr = self._run_cli(self.db_path)
        self.assertEqual(code, 0)
        self.assertEqual(stderr, "")
        data = json.loads(stdout)
        self.assertEqual(data["experiment"], "mve-08")
        self.assertEqual(data["values"], [14, 15, 14])
        self.assertEqual(data["state_version"], 7)
        with self._open() as store:
            process = self._process(store)
            self.assertEqual(store.get_process_state(process.id).version, 7)
            self.assertEqual([e.type for e in self._mve_events(store)],
                             [INST, INST, D, A, CS, CC, CS, CC, O, F,
                              REPL, D, A, CS, CC, CS, CC, O, F,
                              REPL, D, A, CS, CC, CS, CC, O, F])
            self.assertEqual(len(store.list_inputs(process.id)), 3)
        code_again, _, stderr_again = self._run_cli(self.db_path)
        self.assertNotEqual(code_again, 0)
        self.assertIn("fresh DB", stderr_again)


if __name__ == "__main__":
    unittest.main()
