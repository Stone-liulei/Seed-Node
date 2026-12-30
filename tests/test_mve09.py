"""Self-checks for MVE-09: feedback learning, self-model, restart continuity."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from seednode import config, mve01, mve07, mve08, mve09
from seednode.cognition import COGNITION_MECHANISM_KIND, COGNITION_REPRESENTATION_FORMED_EVENT_TYPE
from seednode.cognition_service import CognitionService
from seednode.runtime import RuntimeFacade
from seednode.storage import SQLiteStore


INST = mve08.MVE_PROVIDER_INSTALLED
REPL = mve08.MVE_PROVIDER_REPLACED
SM = mve09.MVE_SELF_MODEL_UPDATED
LA = mve09.MVE_LEARNING_APPLIED
LNC = mve09.MVE_LEARNING_NO_CHANGE
D = mve01.MVE_DECISION_RECORDED
A = mve01.MVE_ACTION_REQUESTED
O = mve01.MVE_OUTCOME_RECORDED
F = mve01.MVE_FEEDBACK_RECORDED
CS = mve07.MVE_CAPABILITY_CALL_STARTED
CC = mve07.MVE_CAPABILITY_CALL_COMPLETED
TASK_TYPES = [D, A, CS, CC, CS, CC, O, F]


class MVE09ExperimentTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db_path = Path(self._tmp.name) / "mve09.db"

    def _open(self, path: Path | None = None) -> SQLiteStore:
        return SQLiteStore(path or self.db_path).open_existing()

    def _process(self, store: SQLiteStore):
        processes = [p for p in store.list_processes() if p.name == mve01.MVE_PROCESS_NAME]
        self.assertEqual(len(processes), 1)
        return processes[0]

    def _events(self, store: SQLiteStore) -> list:
        return [e for e in store.list_events(self._process(store).id) if e.type.startswith("mve.")]

    def _setup(self, path: Path) -> dict:
        mve08.install_provider(path, "add", "add")
        mve08.install_provider(path, "transform", "double_v1")
        return mve09.refresh_self_model(path, reason="initial")

    def _recover(self, store: SQLiteStore, process_id: str):
        mechanisms = [m for m in store.list_mechanisms(process_id)
                      if m.kind == COGNITION_MECHANISM_KIND and m.status == "active"]
        self.assertEqual(len(mechanisms), 1)
        return CognitionService(store, process_id, mve09.MVE09_RUN_ID, mechanisms[0].id).recover()

    def _run_cli(self, path: Path):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = mve09.main(["demo", "--db", str(path)])
        return code, out.getvalue(), err.getvalue()

    def test_demo_learning_causal_chain_and_self_model(self) -> None:
        result = mve09.run_demo(self.db_path)
        self.assertEqual(result["experiment"], "mve-09")
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["values"], [14, 14, 15])
        self.assertEqual(result["matched"], [True, False, True])
        self.assertEqual(result["verdicts"], ["satisfied", "retry", "satisfied"])
        self.assertIs(result["learned"], True)
        self.assertEqual(result["revisions"], [1, 2])
        self.assertEqual(result["state_version"], 8)
        self.assertEqual(result["mve08_state_version"], 8)
        self.assertEqual(result["provider_transformation"], {"from": "double_v1", "to": "double_inc_v2"})
        self.assertEqual(result["learning"]["learned"], True)
        self.assertEqual(result["self_model"]["revision"], 2)
        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            ctx = state.state["mve09"]
            self.assertEqual(state.version, 8)
            self.assertEqual(ctx["revision"], 2)
            self.assertEqual(set(ctx), {"self_model_memory_id", "revision", "last_learning"})
            self.assertEqual(len(store.list_inputs(process.id)), 3)
            self.assertEqual(store.list_pending_cognition_inputs(process.id, mve09.MVE09_RUN_ID), [])
            events = self._events(store)
            expected = [INST, INST, SM] + TASK_TYPES + TASK_TYPES + [LA, REPL, SM] + TASK_TYPES
            self.assertEqual([e.type for e in events], expected)
            initial_event, learning, provider_event, final_event = events[2], events[19], events[20], events[21]
            retry_feedback = events[18]
            self.assertIsNone(initial_event.caused_by_event_id)
            self.assertEqual(initial_event.payload["reason"], "initial")
            self.assertEqual(learning.caused_by_event_id, retry_feedback.id)
            self.assertEqual(final_event.caused_by_event_id, learning.id)
            self.assertIsNone(provider_event.caused_by_event_id)
            self.assertEqual(learning.payload["feedback_event_id"], retry_feedback.id)
            self.assertEqual(learning.payload["from_provider_id"], "double_v1")
            self.assertEqual(learning.payload["to_provider_id"], "double_inc_v2")
            self.assertEqual(learning.payload["to_version"], 2)
            self.assertEqual(learning.payload["add_value"], 7)
            self.assertEqual(learning.payload["expected"], 15)
            self.assertEqual(learning.payload["candidate_value"], 15)
            self.assertEqual(learning.payload["tried"], [{"provider_id": "double_inc_v2", "value": 15, "matches": True}])
            v1_memory = events[1].payload["new_memory_id"]
            v2_memory = provider_event.payload["new_memory_id"]
            self.assertEqual(learning.payload["from_memory_id"], v1_memory)
            self.assertEqual(provider_event.payload["old_memory_id"], v1_memory)
            self.assertEqual(provider_event.payload["new_provider_id"], "double_inc_v2")
            self.assertEqual(state.state["mve08"]["slots"], {"add": events[0].payload["new_memory_id"], "transform": v2_memory})
            initial_mem = store.get_memory(ctx["self_model_memory_id"])
            old_models = [m for m in store.list_memories(process.id) if m.kind == "mve.self_model"]
            self.assertEqual(len(old_models), 2)
            self.assertEqual(initial_mem.status, "active")
            self.assertEqual(initial_mem.source_event_id, final_event.id)
            old_event_mem = [m for m in old_models if m.status == "superseded"]
            self.assertEqual(len(old_event_mem), 1)
            self.assertEqual(old_event_mem[0].source_event_id, initial_event.id)
            self.assertEqual(json.loads(old_event_mem[0].content)["revision"], 1)
            initial_content = initial_event.payload
            self.assertEqual(initial_content["revision"], 1)
            self.assertIsNone(initial_content["last_learning"])
            self.assertEqual(initial_content["capabilities"]["add"]["provider_id"], "add")
            self.assertEqual(initial_content["capabilities"]["transform"]["provider_id"], "double_v1")
            self.assertEqual(initial_content["permissions"], {"allowed_slots": ["add", "transform"],
                                                               "allowed_providers": ["add", "double_v1"]})
            final_content = json.loads(initial_mem.content)
            self.assertEqual(final_content["revision"], 2)
            self.assertEqual(final_content["process_id"], process.id)
            self.assertEqual(final_content["capabilities"]["transform"]["provider_id"], "double_inc_v2")
            self.assertEqual(final_content["capabilities"]["transform"]["version"], 2)
            self.assertEqual(final_content["capabilities"]["transform"]["handler"], "DoubleIncV2Provider")
            self.assertEqual(final_content["capabilities"]["transform"]["memory_id"], v2_memory)
            self.assertEqual(final_content["capabilities"]["add"]["memory_id"], events[0].payload["new_memory_id"])
            self.assertEqual(final_content["permissions"], {"allowed_slots": ["add", "transform"],
                                                             "allowed_providers": ["add", "double_inc_v2"]})
            self.assertNotIn("reason", final_content)
            self.assertEqual(final_event.payload["reason"], "learning")
            self.assertEqual(final_content["source"], mve09.SELF_MODEL_SOURCE)
            ll = final_content["last_learning"]
            self.assertEqual(ctx["last_learning"], ll)
            self.assertEqual(ll["feedback_event_id"], retry_feedback.id)
            self.assertEqual(ll["feedback_memory_id"], learning.payload["feedback_memory_id"])
            self.assertEqual(ll["from_provider_id"], "double_v1")
            self.assertEqual(ll["to_provider_id"], "double_inc_v2")
            self.assertEqual(ll["from_memory_id"], v1_memory)
            self.assertEqual(ll["to_memory_id"], v2_memory)
            self.assertEqual(ll["expected"], 15)
            self.assertEqual(ll["actual"], 15)
            self.assertEqual(ll["learning_event_id"], learning.id)
            self.assertEqual(ll["provider_event_id"], provider_event.id)
            self.assertEqual(store.get_memory(v2_memory).status, "active")
            self.assertEqual(store.get_memory(v1_memory).status, "superseded")
            self.assertEqual(json.loads(store.get_memory(v2_memory).content)["provider_id"], "double_inc_v2")
            task3_transform = events[26]
            self.assertEqual(task3_transform.payload["provider_id"], "double_inc_v2")
            self.assertEqual(events[27].payload["result"], 15)
            self.assertEqual(task3_transform.payload["provenance"]["memory_id"], v2_memory)
            self.assertEqual(events[29].payload["verdict"], "satisfied")
            self.assertEqual(events[10].payload["verdict"], "satisfied")
            self.assertEqual(events[18].payload["verdict"], "retry")
            self.assertEqual([m for m in store.list_memories(process.id) if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND][1].id,
                             learning.payload["feedback_memory_id"])
            self.assertEqual([e for e in events if e.type.startswith("mve.model.")], [])
            self.assertEqual([m for m in store.list_memories(process.id) if m.kind.startswith("mve.model")], [])
            recovery = self._recover(store, process.id)
            self.assertEqual(len(recovery.results), 3)
            self.assertEqual(recovery.chain_conflicts, ())

    def test_success_feedback_does_not_learn(self) -> None:
        self._setup(self.db_path)
        result = mve09.run_task(self.db_path, expected_target=14, learn=True)
        self.assertEqual(result["value"], 14)
        self.assertEqual(result["verdict"], "satisfied")
        self.assertEqual(result["learning"], {"learned": False, "reason": "not_retry"})
        self.assertEqual(result["self_model"]["revision"], 1)
        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 4)
            self.assertEqual(state.state["mve09"]["revision"], 1)
            events = self._events(store)
            self.assertEqual([e.type for e in events], [INST, INST, SM] + TASK_TYPES)
            self.assertEqual([e for e in events if e.type in (LA, LNC, REPL)], [])
            self.assertEqual(len([m for m in store.list_memories(process.id) if m.kind == "mve.self_model"]), 1)
            self.assertEqual(store.get_memory(state.state["mve09"]["self_model_memory_id"]).status, "active")

    def test_no_matching_candidate_writes_no_change_then_old_provider_still_works(self) -> None:
        self._setup(self.db_path)
        result = mve09.run_task(self.db_path, expected_target=99, learn=True)
        self.assertEqual(result["value"], 14)
        self.assertEqual(result["verdict"], "retry")
        self.assertIs(result["task"]["matched"], False)
        self.assertEqual(result["learning"]["learned"], False)
        self.assertEqual(result["learning"]["reason"], "no_matching_candidate")
        self.assertEqual(result["learning"]["tried"], [{"provider_id": "double_inc_v2", "value": 15, "matches": False}])
        self.assertEqual(result["self_model"]["revision"], 1)
        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 4)
            events = self._events(store)
            self.assertEqual([e.type for e in events], [INST, INST, SM] + TASK_TYPES + [LNC])
            feedback = events[10]
            no_change = events[11]
            self.assertEqual(no_change.caused_by_event_id, feedback.id)
            self.assertEqual(no_change.payload["feedback_event_id"], feedback.id)
            self.assertEqual(no_change.payload["add_value"], 7)
            self.assertEqual(no_change.payload["expected"], 99)
            self.assertEqual(no_change.payload["tried"], [{"provider_id": "double_inc_v2", "value": 15, "matches": False}])
            self.assertEqual(state.state["mve09"]["revision"], 1)
            self.assertEqual(store.get_memory(state.state["mve08"]["slots"]["transform"]).status, "active")
            self.assertEqual(json.loads(store.get_memory(state.state["mve08"]["slots"]["transform"]).content)["provider_id"], "double_v1")
            self.assertEqual(len([m for m in store.list_memories(process.id) if m.kind == "mve.self_model"]), 1)
        after = mve09.run_task(self.db_path, expected_target=14, learn=True)
        self.assertEqual(after["value"], 14)
        self.assertEqual(after["verdict"], "satisfied")
        self.assertEqual(after["learning"]["learned"], False)
        self.assertEqual(after["self_model"]["revision"], 1)

    def test_learn_false_retry_does_not_learn_until_explicit_learning(self) -> None:
        self._setup(self.db_path)
        disabled = mve09.run_task(self.db_path, expected_target=15, learn=False)
        self.assertEqual(disabled["value"], 14)
        self.assertEqual(disabled["verdict"], "retry")
        self.assertEqual(disabled["learning"], {"learned": False, "reason": "disabled"})
        self.assertEqual(disabled["self_model"]["revision"], 1)
        with self._open() as store:
            process = self._process(store)
            self.assertEqual(store.get_process_state(process.id).version, 4)
            events = self._events(store)
            self.assertEqual([e.type for e in events], [INST, INST, SM] + TASK_TYPES)
            self.assertEqual([e for e in events if e.type in (LA, LNC, REPL)], [])
            self.assertEqual(len([m for m in store.list_memories(process.id) if m.kind == "mve.self_model"]), 1)
        learned = mve09.learn_from_feedback(self.db_path)
        self.assertIs(learned["learned"], True)
        self.assertEqual(learned["revision"], 2)
        self.assertEqual(learned["from_provider_id"], "double_v1")
        self.assertEqual(learned["to_provider_id"], "double_inc_v2")
        self.assertEqual(learned["to_memory_id"], learned["provider_replacement"]["memory_id"])
        self.assertEqual(learned["state_version"], 6)
        self.assertEqual(learned["mve08_state_version"], 5)
        with self._open() as store:
            self.assertEqual([e.type for e in self._events(store)],
                             [INST, INST, SM] + TASK_TYPES + [LA, REPL, SM])

    def test_restart_keeps_v2_and_self_model(self) -> None:
        mve09.run_demo(self.db_path)
        with self._open() as store:
            process = self._process(store)
            before = store.get_process_state(process.id)
            before_rev = before.state["mve09"]["revision"]
            before_model = before.state["mve09"]["self_model_memory_id"]
            before_process = process.id
        later = mve09.run_task(self.db_path, expected_target=15, learn=True)
        self.assertEqual(later["value"], 15)
        self.assertEqual(later["verdict"], "satisfied")
        self.assertEqual(later["learning"], {"learned": False, "reason": "not_retry"})
        self.assertEqual(later["self_model"]["revision"], before_rev)
        self.assertEqual(later["self_model"]["memory_id"], before_model)
        self.assertEqual(later["task"]["state_version"], 9)
        with self._open() as store:
            process = self._process(store)
            self.assertEqual(process.id, before_process)
            self.assertEqual(len(store.list_inputs(process.id)), 4)
            self.assertEqual(store.get_memory(before_model).status, "active")
            self.assertEqual(len([m for m in store.list_memories(process.id) if m.kind == "mve.self_model"]), 2)

    def test_a5_b6_expected23_learns_v2(self) -> None:
        self._setup(self.db_path)
        first = mve09.run_task(self.db_path, a=5, b=6, expected_target=23, learn=True)
        self.assertEqual(first["task"]["value"], 22)
        self.assertEqual(first["task"]["verdict"], "retry")
        self.assertEqual(first["learning"]["learned"], True)
        self.assertEqual(first["learning"]["add_value"], 11)
        self.assertEqual(first["learning"]["candidate_value"], 23)
        self.assertEqual(first["learning"]["to_provider_id"], "double_inc_v2")
        self.assertEqual(first["self_model"]["revision"], 2)
        self.assertEqual(first["self_model"]["capabilities"]["transform"]["provider_id"], "double_inc_v2")
        second = mve09.run_task(self.db_path, a=5, b=6, expected_target=23, learn=True)
        self.assertEqual(second["value"], 23)
        self.assertEqual(second["verdict"], "satisfied")
        self.assertEqual(second["learning"]["learned"], False)
        self.assertEqual(second["self_model"]["revision"], 2)
        with self._open() as store:
            process = self._process(store)
            events = self._events(store)
            self.assertEqual([e.type for e in events],
                             [INST, INST, SM] + TASK_TYPES + [LA, REPL, SM] + TASK_TYPES)
            self.assertEqual(events[5].payload["arguments"], {"a": 5, "b": 6})
            self.assertEqual(events[7].payload["arguments"], {"x": 11})
            self.assertEqual(events[7].payload["provider_id"], "double_v1")
            self.assertEqual(events[18].payload["arguments"], {"x": 11})
            self.assertEqual(events[18].payload["provider_id"], "double_inc_v2")
            self.assertEqual(events[19].payload["result"], 23)
            self.assertEqual(store.get_process_state(process.id).version, 7)

    def test_missing_slots_or_missing_install_never_fabricates(self) -> None:
        none_result = mve09.run_task(self.db_path, expected_target=14, learn=True)
        self.assertEqual(none_result["status"], "capability_missing")
        self.assertEqual(none_result["task"]["missing"], ["add", "transform"])
        self.assertEqual(none_result["learning"], {"learned": False, "reason": "task_not_completed"})
        self.assertIsNone(none_result["self_model"])
        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 0)
            self.assertNotIn("mve09", state.state)
            self.assertEqual([e.type for e in self._events(store)], [mve07.MVE_CAPABILITY_MISSING])
            self.assertEqual(len(store.list_inputs(process.id)), 1)
        add_only = Path(self._tmp.name) / "add-only.db"
        mve08.install_provider(add_only, "add", "add")
        only = mve09.run_task(add_only, expected_target=14, learn=True)
        self.assertEqual(only["task"]["missing"], ["transform"])
        self.assertEqual(only["learning"]["learned"], False)
        self.assertIsNone(only["self_model"])
        with self._open(add_only) as store:
            self.assertEqual([e.type for e in self._events(store)], [INST, mve07.MVE_CAPABILITY_MISSING])
            self.assertEqual(store.get_process_state(self._process(store).id).version, 1)
        no_task = mve09.learn_from_feedback(self.db_path)
        self.assertEqual(no_task, {"learned": False, "reason": "no_task"})

    def test_pending_cognition_input_is_rejected_before_new_input(self) -> None:
        self._setup(self.db_path)
        with self._open() as store:
            facade = RuntimeFacade(store)
            process, _ = mve01._ensure_bootstrap(store, facade)
            facade.submit_input(process.id, mve01.MVE_INPUT_KIND, mve01._task_payload(["alpha"]),
                                source_type=mve01.MVE_SOURCE_TYPE, source_id=mve01.MVE_SOURCE_ID)
        with self._open() as store:
            version = store.get_process_state(self._process(store).id).version
        with self.assertRaises(mve01.MVE01Error):
            mve09.run_task(self.db_path, expected_target=14, learn=True)
        with self._open() as store:
            process = self._process(store)
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            self.assertEqual(len(store.list_pending_cognition_inputs(process.id, mve09.MVE09_RUN_ID)), 1)
            self.assertEqual(store.get_process_state(process.id).version, version)
            self.assertEqual([e.type for e in self._events(store)], [INST, INST, SM])

    def test_guard_rejects_default_var_and_memory_paths(self) -> None:
        var_path = config.PROJECT_ROOT / "var" / f"mve09-guard-{id(self)}.db"
        self.assertFalse(var_path.exists())
        for path in (config.DEFAULT_DB_PATH, var_path, ":memory:"):
            with self.subTest(path=str(path)):
                with self.assertRaises(mve01.MVE01Error):
                    mve09.run_task(path, learn=True)
                with self.assertRaises(mve01.MVE01Error):
                    mve09.refresh_self_model(path)
                with self.assertRaises(mve01.MVE01Error):
                    mve09.learn_from_feedback(path)
                with self.assertRaises(mve01.MVE01Error):
                    mve09.run_demo(path)
        self.assertFalse(var_path.exists())

    def test_failpoints_rollback_whole_learning_application_then_normal_retry_succeeds(self) -> None:
        self._setup(self.db_path)
        retry = mve09.run_task(self.db_path, expected_target=15, learn=False)
        self.assertEqual(retry["verdict"], "retry")
        self.assertEqual(retry["learning"], {"learned": False, "reason": "disabled"})

        def snapshot():
            with self._open() as store:
                process = self._process(store)
                state = store.get_process_state(process.id)
                events = store.list_events(process.id)
                memories = store.list_memories(process.id)
                provider_mem = store.get_memory(state.state["mve08"]["slots"]["transform"])
                recovery = self._recover(store, process.id)
                return {
                    "version": state.version,
                    "mve08_slots": dict(state.state["mve08"]["slots"]),
                    "mve09": dict(state.state["mve09"]),
                    "events": [(e.id, e.type, e.caused_by_event_id) for e in events],
                    "memories": [(m.id, m.kind, m.status, m.source_event_id) for m in memories],
                    "provider": (json.loads(provider_mem.content)["provider_id"], provider_mem.status),
                    "recover": (len(recovery.results), len(recovery.unprocessed_input_ids),
                                len(recovery.chain_conflicts)),
                    "pending": len(store.list_pending_cognition_inputs(process.id, mve09.MVE09_RUN_ID)),
                }

        baseline = snapshot()
        self.assertEqual(baseline["version"], 4)
        self.assertEqual(baseline["mve09"]["revision"], 1)
        self.assertEqual(baseline["provider"], ("double_v1", "active"))
        self.assertEqual(baseline["recover"], (1, 0, 0))
        self.assertEqual(baseline["pending"], 0)
        for failpoint in ("after_learning_applied", "after_provider_replaced", "after_self_model"):
            with self.subTest(failpoint=failpoint):
                with self.assertRaisesRegex(mve09.MVE09Error, "injected failure"):
                    mve09.learn_from_feedback(self.db_path, _failpoint=failpoint)
                self.assertEqual(snapshot(), baseline)
                with self._open() as store:
                    events = self._events(store)
                    self.assertEqual([e.type for e in events], [INST, INST, SM] + TASK_TYPES)
                    self.assertEqual([e for e in events if e.type in (LA, REPL)], [])
                    self.assertEqual(len([e for e in events if e.type == SM]), 1)
                    memories = store.list_memories(self._process(store).id)
                    self.assertEqual([m for m in memories if m.kind in ("mve.self_model", "mve.provider")
                                      and m.status == "superseded"], [])
        learned = mve09.learn_from_feedback(self.db_path)
        old_memory = baseline["mve08_slots"]["transform"]
        new_memory = learned["provider_replacement"]["memory_id"]
        self.assertIs(learned["learned"], True)
        self.assertEqual(learned["revision"], 2)
        self.assertEqual(learned["from_provider_id"], "double_v1")
        self.assertEqual(learned["to_provider_id"], "double_inc_v2")
        self.assertEqual(learned["from_memory_id"], old_memory)
        self.assertEqual(learned["to_memory_id"], new_memory)
        self.assertEqual(learned["provider_replacement"]["status"], "replaced")
        self.assertEqual(learned["provider_replacement"]["old_memory_id"], old_memory)
        self.assertEqual(learned["provider_replacement"]["event_id"], learned["provider_event_id"])
        self.assertEqual(learned["last_learning"]["to_memory_id"], new_memory)
        self.assertEqual(learned["last_learning"]["provider_event_id"], learned["provider_event_id"])
        self.assertEqual(learned["last_learning"]["learning_event_id"], learned["event_id"])
        self.assertEqual(learned["state_version"], 6)
        self.assertEqual(learned["mve08_state_version"], 5)
        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 6)
            self.assertEqual(state.state["mve08"]["slots"]["transform"], new_memory)
            self.assertEqual(state.state["mve09"]["revision"], 2)
            self.assertEqual(store.get_memory(old_memory).status, "superseded")
            self.assertEqual(store.get_memory(new_memory).status, "active")
            sm_memories = [m for m in store.list_memories(process.id) if m.kind == "mve.self_model"]
            self.assertEqual([m.status for m in sm_memories], ["superseded", "active"])
            self.assertEqual([json.loads(m.content)["revision"] for m in sm_memories], [1, 2])
            events = self._events(store)
            self.assertEqual([e.type for e in events], [INST, INST, SM] + TASK_TYPES + [LA, REPL, SM])
            self.assertEqual(events[11].caused_by_event_id, events[10].id)
            self.assertIsNone(events[12].caused_by_event_id)
            self.assertEqual(events[13].caused_by_event_id, events[11].id)
            recovery = self._recover(store, process.id)
            self.assertEqual((len(recovery.results), len(recovery.chain_conflicts)), (1, 0))
        task = mve09.run_task(self.db_path, expected_target=15, learn=True)
        self.assertEqual(task["value"], 15)
        self.assertEqual(task["verdict"], "satisfied")
        self.assertEqual(task["learning"], {"learned": False, "reason": "not_retry"})
        self.assertEqual(task["self_model"]["revision"], 2)
        self.assertEqual(task["task"]["state_version"], 7)
        with self._open() as store:
            process = self._process(store)
            self.assertEqual(store.get_process_state(process.id).version, 7)
            self.assertEqual(len(store.list_inputs(process.id)), 2)
            recovery = self._recover(store, process.id)
            self.assertEqual((len(recovery.results), len(recovery.unprocessed_input_ids),
                              len(recovery.chain_conflicts)), (2, 0, 0))
            self.assertEqual(len([e for e in self._events(store) if e.type == LA]), 1)
            self.assertEqual(len([e for e in self._events(store) if e.type == REPL]), 1)
            self.assertEqual(len([e for e in self._events(store) if e.type == SM]), 2)

    def test_cli_demo_outputs_learning_and_persists_revision(self) -> None:
        code, stdout, stderr = self._run_cli(self.db_path)
        self.assertEqual(code, 0)
        self.assertEqual(stderr, "")
        data = json.loads(stdout)
        self.assertEqual(data["experiment"], "mve-09")
        self.assertEqual(data["values"], [14, 14, 15])
        self.assertEqual(data["verdicts"], ["satisfied", "retry", "satisfied"])
        self.assertIs(data["learned"], True)
        self.assertEqual(data["revisions"], [1, 2])
        self.assertEqual(data["state_version"], 8)
        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 8)
            self.assertEqual(state.state["mve09"]["revision"], 2)
            self.assertEqual(len(store.list_inputs(process.id)), 3)
            self.assertEqual([e.type for e in self._events(store)],
                             [INST, INST, SM] + TASK_TYPES + TASK_TYPES + [LA, REPL, SM] + TASK_TYPES)
        code_again, _, stderr_again = self._run_cli(self.db_path)
        self.assertNotEqual(code_again, 0)
        self.assertIn("fresh DB", stderr_again)


if __name__ == "__main__":
    unittest.main()
