"""Self-check tests for the MVE-04 policy Memory experiment."""

from __future__ import annotations

import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from seednode import config, mve01, mve04
from seednode.cognition import (
    COGNITION_MECHANISM_KIND,
    COGNITION_REPRESENTATION_FORMED_EVENT_TYPE,
)
from seednode.cognition_service import CognitionService
from seednode.storage import SQLiteStore


D = mve01.MVE_DECISION_RECORDED
A = mve01.MVE_ACTION_REQUESTED
O = mve01.MVE_OUTCOME_RECORDED
F = mve01.MVE_FEEDBACK_RECORDED
PU = mve04.MVE_POLICY_UPDATED
PR = mve04.MVE_POLICY_RESET


class MVE04GuardTests(unittest.TestCase):
    def test_guard_rejects_default_var_and_memory_paths(self) -> None:
        var_path = config.PROJECT_ROOT / "var" / "mve04-test.db"
        for path in (config.DEFAULT_DB_PATH, var_path):
            with self.subTest(path=str(path)):
                with self.assertRaises(mve01.MVE01Error):
                    mve04.run_trial(path, ["alpha", "beta"], "beta")
                with self.assertRaises(mve01.MVE01Error):
                    mve04.reset_policy(path)
        with self.assertRaises(mve01.MVE01Error):
            mve04.run_demo(":memory:")
        self.assertFalse(var_path.exists())


class MVE04ExperimentTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db_path = Path(self._tmp.name) / "mve04.db"

    def _open(self, path: Path | None = None) -> SQLiteStore:
        return SQLiteStore(path or self.db_path).open_existing()

    def _process(self, store: SQLiteStore):
        processes = [p for p in store.list_processes()
                     if p.name == mve01.MVE_PROCESS_NAME]
        self.assertEqual(len(processes), 1)
        return processes[0]

    def _mve_events(self, store: SQLiteStore) -> list:
        return [e for e in store.list_events(self._process(store).id)
                if e.type.startswith("mve.")]

    def _recover(self, store: SQLiteStore, process_id: str):
        mechanisms = [m for m in store.list_mechanisms(process_id)
                      if m.kind == COGNITION_MECHANISM_KIND
                      and m.status == "active"]
        self.assertEqual(len(mechanisms), 1)
        return CognitionService(
            store, process_id, mve04.MVE04_RUN_ID, mechanisms[0].id
        ).recover()

    def _run_cli(self, path: Path, *extra: str):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = mve04.main(["demo", "--db", str(path), *extra])
        return code, json.loads(out.getvalue()), err.getvalue()

    def test_learn_from_feedback_persists_policy_across_new_input(self) -> None:
        first = mve04.run_trial(self.db_path, ["alpha", "beta"], "beta")
        self.assertEqual(first["trial"], 1)
        self.assertEqual(first["policy_basis"], "default_first")
        self.assertIsNone(first["policy_memory_id"])
        self.assertEqual(first["chosen_option"], "alpha")
        self.assertIs(first["matched"], False)
        self.assertEqual(first["hint"], "beta")
        self.assertEqual(first["verdict"], "retry")
        self.assertIs(first["policy_updated"], True)
        self.assertIsNotNone(first["new_policy_memory_id"])
        self.assertEqual(
            first["active_policy_memory_id"], first["new_policy_memory_id"]
        )
        self.assertEqual(first["state_version"], 1)

        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            ctx = state.state["mve04"]
            self.assertEqual(state.version, 1)
            self.assertEqual(ctx["active_policy_memory_id"],
                             first["new_policy_memory_id"])
            self.assertEqual(ctx["policy_id"], first["policy_id"])
            self.assertEqual(ctx["policy_revision"], 1)
            self.assertNotIn("preferred_option", json.dumps(state.state))
            inputs = store.list_inputs(process.id)
            self.assertEqual(len(inputs), 1)
            self.assertEqual(inputs[0].payload,
                             {"task": "choose_option", "options": ["alpha", "beta"]})
            policy_memory = store.get_memory(first["active_policy_memory_id"])
            self.assertEqual(policy_memory.kind, mve04.MVE_POLICY_MEMORY_KIND)
            self.assertEqual(policy_memory.status, "active")
            content = json.loads(policy_memory.content)
            self.assertEqual(content["policy_id"], first["policy_id"])
            self.assertEqual(content["revision"], 1)
            self.assertEqual(content["preferred_option"], "beta")
            self.assertEqual(content["options"], ["alpha", "beta"])
            self.assertEqual(
                content["source_feedback_event_id"], first["feedback_event_id"]
            )
            self.assertEqual(
                content["source_feedback_memory_id"], first["feedback_memory_id"]
            )
            events = self._mve_events(store)
            self.assertEqual([e.type for e in events], [D, A, O, F, PU])
            rep_events = [
                e for e in store.list_events(process.id)
                if e.type == COGNITION_REPRESENTATION_FORMED_EVENT_TYPE
            ]
            self.assertEqual(len(rep_events), 1)
            self.assertEqual(events[0].caused_by_event_id, rep_events[0].id)
            for index in range(1, 5):
                self.assertEqual(events[index].caused_by_event_id,
                                 events[index - 1].id)
            self.assertEqual(events[0].payload["policy_basis"], "default_first")
            self.assertEqual(events[0].payload["chosen_option"], "alpha")
            self.assertEqual(events[1].payload["option"], "alpha")
            self.assertEqual(events[3].payload["verdict"], "retry")
            self.assertEqual(events[4].payload, content)
            self.assertEqual(policy_memory.source_event_id, events[4].id)
            recovery = self._recover(store, process.id)
            self.assertEqual(len(recovery.results), 1)
            self.assertEqual(recovery.chain_conflicts, ())

        second = mve04.run_trial(self.db_path, ["alpha", "beta"], "beta")
        self.assertEqual(second["trial"], 2)
        self.assertEqual(second["policy_basis"], "policy_memory")
        self.assertEqual(second["policy_memory_id"],
                         first["new_policy_memory_id"])
        self.assertEqual(second["chosen_option"], "beta")
        self.assertIs(second["matched"], True)
        self.assertEqual(second["verdict"], "satisfied")
        self.assertIs(second["policy_updated"], False)
        self.assertIsNone(second["new_policy_memory_id"])
        self.assertEqual(second["active_policy_memory_id"],
                         first["new_policy_memory_id"])
        self.assertEqual(second["policy_id"], first["policy_id"])
        self.assertEqual(second["state_version"], 2)
        self.assertEqual(second["input_id"] != first["input_id"], True)

        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            ctx = state.state["mve04"]
            self.assertEqual(state.version, 2)
            self.assertEqual(ctx["active_policy_memory_id"],
                             first["new_policy_memory_id"])
            self.assertEqual(ctx["last_trial"]["policy_basis"], "policy_memory")
            self.assertEqual(ctx["last_trial"]["chosen_option"], "beta")
            self.assertEqual(ctx["last_trial"]["policy_updated"], False)
            self.assertNotIn("preferred_option", json.dumps(state.state))
            inputs = store.list_inputs(process.id)
            self.assertEqual(len(inputs), 2)
            self.assertNotEqual(inputs[0].id, inputs[1].id)
            self.assertEqual(inputs[0].id, first["input_id"])
            self.assertEqual(inputs[1].id, second["input_id"])
            for input_record in inputs:
                self.assertEqual(input_record.kind, "task")
                self.assertEqual(
                    input_record.payload,
                    {"task": "choose_option", "options": ["alpha", "beta"]},
                )
            events = self._mve_events(store)
            self.assertEqual(
                [e.type for e in events],
                [D, A, O, F, PU, D, A, O, F],
            )
            self.assertEqual(events[5].payload["policy_basis"], "policy_memory")
            self.assertEqual(events[5].payload["policy_memory_id"],
                             first["new_policy_memory_id"])
            self.assertEqual(events[5].payload["chosen_option"], "beta")
            self.assertEqual(events[6].payload["option"], "beta")
            self.assertEqual(events[8].payload["verdict"], "satisfied")
            policies = [m for m in store.list_memories(process.id)
                        if m.kind == mve04.MVE_POLICY_MEMORY_KIND]
            self.assertEqual(len(policies), 1)
            self.assertEqual(policies[0].status, "active")
            recovery = self._recover(store, process.id)
            self.assertEqual(len(recovery.results), 2)
            self.assertEqual(recovery.chain_conflicts, ())

    def test_no_feedback_creates_no_policy(self) -> None:
        first = mve04.run_trial(self.db_path, ["alpha", "beta"], "alpha")
        self.assertEqual(first["policy_basis"], "default_first")
        self.assertEqual(first["chosen_option"], "alpha")
        self.assertIs(first["matched"], True)
        self.assertEqual(first["verdict"], "satisfied")
        self.assertIs(first["policy_updated"], False)
        self.assertIsNone(first["active_policy_memory_id"])
        self.assertIsNone(first["policy_id"])
        self.assertEqual(first["policy_revision"], 0)
        self.assertEqual(first["state_version"], 1)
        second = mve04.run_trial(self.db_path, ["alpha", "beta"], "alpha")
        self.assertEqual(second["policy_basis"], "default_first")
        self.assertEqual(second["chosen_option"], "alpha")
        self.assertEqual(second["verdict"], "satisfied")
        self.assertIs(second["policy_updated"], False)
        self.assertEqual(second["state_version"], 2)
        self.assertNotEqual(first["input_id"], second["input_id"])

        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            ctx = state.state["mve04"]
            self.assertEqual(state.version, 2)
            self.assertIsNone(ctx["active_policy_memory_id"])
            self.assertIsNone(ctx["policy_id"])
            self.assertEqual(ctx["policy_revision"], 0)
            self.assertEqual(ctx["last_trial"]["policy_basis"], "default_first")
            self.assertEqual(len(store.list_inputs(process.id)), 2)
            self.assertEqual(
                [m for m in store.list_memories(process.id)
                 if m.kind == mve04.MVE_POLICY_MEMORY_KIND],
                [],
            )
            events = self._mve_events(store)
            self.assertEqual([e.type for e in events],
                             [D, A, O, F, D, A, O, F])
            event_count = len(store.list_events(process.id))
            memory_count = len(store.list_memories(process.id))
            recovery = self._recover(store, process.id)
            self.assertEqual(len(recovery.results), 2)
            self.assertEqual(recovery.chain_conflicts, ())

        noop = mve04.reset_policy(self.db_path)
        self.assertIs(noop["reset"], False)
        self.assertEqual(noop["reason"], "no_active_policy")
        self.assertEqual(noop["state_version"], 2)
        with self._open() as store:
            self.assertEqual(len(store.list_events(process.id)), event_count)
            self.assertEqual(len(store.list_memories(process.id)), memory_count)
            self.assertEqual(store.get_process_state(process.id).version, 2)

    def test_reset_supersedes_policy_and_restores_default(self) -> None:
        first = mve04.run_trial(self.db_path, ["alpha", "beta"], "beta")
        self.assertIs(first["policy_updated"], True)
        old_policy_memory_id = first["new_policy_memory_id"]
        with self._open() as store:
            old_policy = store.get_memory(old_policy_memory_id)
            old_policy_event_id = old_policy.source_event_id
            self.assertEqual(old_policy.status, "active")

        reset = mve04.reset_policy(self.db_path)
        self.assertIs(reset["reset"], True)
        self.assertEqual(reset["policy_id"], first["policy_id"])
        self.assertEqual(reset["policy_revision"], 1)
        self.assertEqual(reset["policy_memory_id"], old_policy_memory_id)
        self.assertEqual(reset["state_version"], 2)
        self.assertIsNotNone(reset["reset_event_id"])

        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            ctx = state.state["mve04"]
            self.assertEqual(state.version, 2)
            self.assertIsNone(ctx["active_policy_memory_id"])
            self.assertIsNone(ctx["policy_id"])
            self.assertEqual(ctx["policy_revision"], 0)
            self.assertEqual(ctx["last_policy_reset"]["policy_memory_id"],
                             old_policy_memory_id)
            old_policy = store.get_memory(old_policy_memory_id)
            self.assertEqual(old_policy.status, "superseded")
            events = self._mve_events(store)
            self.assertEqual([e.type for e in events], [D, A, O, F, PU, PR])
            reset_event = events[5]
            self.assertEqual(reset_event.id, reset["reset_event_id"])
            self.assertEqual(reset_event.caused_by_event_id, old_policy_event_id)
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            self.assertEqual(
                [m for m in store.list_memories(process.id)
                 if m.kind == mve04.MVE_POLICY_MEMORY_KIND
                 and m.status == "active"],
                [],
            )

        second = mve04.run_trial(
            self.db_path, ["alpha", "beta"], "beta", learn_policy=False
        )
        self.assertEqual(second["policy_basis"], "default_first")
        self.assertEqual(second["chosen_option"], "alpha")
        self.assertIs(second["matched"], False)
        self.assertEqual(second["hint"], "beta")
        self.assertEqual(second["verdict"], "retry")
        self.assertIs(second["policy_updated"], False)
        self.assertIsNone(second["active_policy_memory_id"])
        self.assertIsNone(second["new_policy_memory_id"])
        self.assertEqual(second["state_version"], 3)
        self.assertEqual(second["trial"], 2)

        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            ctx = state.state["mve04"]
            self.assertEqual(state.version, 3)
            self.assertIsNone(ctx["active_policy_memory_id"])
            self.assertIsNone(ctx["policy_id"])
            self.assertEqual(ctx["policy_revision"], 0)
            self.assertEqual(ctx["last_trial"]["chosen_option"], "alpha")
            inputs = store.list_inputs(process.id)
            self.assertEqual(len(inputs), 2)
            self.assertNotEqual(inputs[0].id, inputs[1].id)
            policies = [m for m in store.list_memories(process.id)
                        if m.kind == mve04.MVE_POLICY_MEMORY_KIND]
            self.assertEqual(len(policies), 1)
            self.assertEqual(policies[0].status, "superseded")
            events = self._mve_events(store)
            self.assertEqual(
                [e.type for e in events],
                [D, A, O, F, PU, PR, D, A, O, F],
            )
            recovery = self._recover(store, process.id)
            self.assertEqual(len(recovery.results), 2)
            self.assertEqual(recovery.chain_conflicts, ())

    def test_policy_memory_preferred_rewrite_controls_choice(self) -> None:
        options = ["alpha", "beta", "gamma"]
        first = mve04.run_trial(self.db_path, options, "beta")
        self.assertEqual(first["chosen_option"], "alpha")
        self.assertIs(first["policy_updated"], True)
        policy_memory_id = first["active_policy_memory_id"]
        with self._open() as store:
            ctx = store.get_process_state(self._process(store).id).state["mve04"]
            self.assertEqual(ctx["active_policy_memory_id"], policy_memory_id)
            self.assertEqual(ctx["policy_id"], first["policy_id"])
            self.assertEqual(ctx["policy_revision"], 1)
            self.assertNotIn("preferred_option", json.dumps(ctx))
            before = json.loads(store.get_memory(policy_memory_id).content)
            self.assertEqual(before["preferred_option"], "beta")

        connection = sqlite3.connect(str(self.db_path))
        try:
            row = connection.execute(
                "SELECT content FROM memories WHERE id = ?", (policy_memory_id,)
            ).fetchone()
            self.assertIsNotNone(row)
            changed = json.loads(row[0])
            changed["preferred_option"] = "gamma"
            connection.execute(
                "UPDATE memories SET content = ? WHERE id = ?",
                (json.dumps(changed, ensure_ascii=False, sort_keys=True),
                 policy_memory_id),
            )
            connection.commit()
        finally:
            connection.close()

        with self._open() as store:
            ctx = store.get_process_state(self._process(store).id).state["mve04"]
            self.assertEqual(ctx["active_policy_memory_id"], policy_memory_id)
            self.assertEqual(ctx["policy_id"], first["policy_id"])
            self.assertNotIn("preferred_option", json.dumps(ctx))

        second = mve04.run_trial(
            self.db_path, options, "gamma", learn_policy=False
        )
        self.assertEqual(second["policy_basis"], "policy_memory")
        self.assertEqual(second["policy_memory_id"], policy_memory_id)
        self.assertEqual(second["chosen_option"], "gamma")
        self.assertIs(second["matched"], True)
        self.assertEqual(second["verdict"], "satisfied")
        self.assertIs(second["policy_updated"], False)
        self.assertEqual(second["state_version"], 2)

        with self._open() as store:
            process = self._process(store)
            ctx = store.get_process_state(process.id).state["mve04"]
            self.assertEqual(ctx["active_policy_memory_id"], policy_memory_id)
            self.assertEqual(ctx["policy_id"], first["policy_id"])
            self.assertEqual(ctx["last_trial"]["chosen_option"], "gamma")
            self.assertNotIn("preferred_option", json.dumps(ctx))
            self.assertEqual(len(store.list_inputs(process.id)), 2)
            events = self._mve_events(store)
            self.assertEqual(
                [e.type for e in events],
                [D, A, O, F, PU, D, A, O, F],
            )
            self.assertEqual(events[5].payload["policy_basis"], "policy_memory")
            self.assertEqual(events[5].payload["chosen_option"], "gamma")
            self.assertEqual(events[6].payload["option"], "gamma")
            recovery = self._recover(store, process.id)
            self.assertEqual(len(recovery.results), 2)
            self.assertEqual(recovery.chain_conflicts, ())

    def test_cli_default_alpha_and_reset_arms(self) -> None:
        beta_path = Path(self._tmp.name) / "cli-beta.db"
        code, beta, stderr = self._run_cli(beta_path)
        self.assertEqual(code, 0)
        self.assertEqual(stderr, "")
        self.assertEqual(beta["experiment"], "mve-04")
        self.assertEqual(beta["target"], "beta")
        self.assertIsNone(beta["reset"])
        self.assertEqual(len(beta["trials"]), 2)
        first, second = beta["trials"]
        self.assertEqual(first["policy_basis"], "default_first")
        self.assertEqual(first["chosen_option"], "alpha")
        self.assertIs(first["policy_updated"], True)
        self.assertEqual(first["state_version"], 1)
        self.assertEqual(second["policy_basis"], "policy_memory")
        self.assertEqual(second["chosen_option"], "beta")
        self.assertEqual(second["verdict"], "satisfied")
        self.assertEqual(second["state_version"], 2)

        alpha_path = Path(self._tmp.name) / "cli-alpha.db"
        code, alpha, stderr = self._run_cli(alpha_path, "--target", "alpha")
        self.assertEqual(code, 0)
        self.assertEqual(stderr, "")
        self.assertEqual(alpha["target"], "alpha")
        self.assertEqual(
            [t["chosen_option"] for t in alpha["trials"]], ["alpha", "alpha"]
        )
        self.assertEqual(
            [t["policy_basis"] for t in alpha["trials"]],
            ["default_first", "default_first"],
        )
        self.assertEqual([t["policy_updated"] for t in alpha["trials"]],
                         [False, False])
        self.assertEqual([t["state_version"] for t in alpha["trials"]], [1, 2])

        reset_path = Path(self._tmp.name) / "cli-reset.db"
        code, reset, stderr = self._run_cli(
            reset_path, "--reset-after-first"
        )
        self.assertEqual(code, 0)
        self.assertEqual(stderr, "")
        self.assertIs(reset["reset"]["reset"], True)
        self.assertEqual(reset["reset"]["state_version"], 2)
        first, second = reset["trials"]
        self.assertIs(first["policy_updated"], True)
        self.assertEqual(first["state_version"], 1)
        self.assertEqual(second["policy_basis"], "default_first")
        self.assertEqual(second["chosen_option"], "alpha")
        self.assertEqual(second["verdict"], "retry")
        self.assertIs(second["policy_updated"], False)
        self.assertEqual(second["state_version"], 3)


if __name__ == "__main__":
    unittest.main()
