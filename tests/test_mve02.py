"""Self-check tests for the MVE-02 Need-driven follow-up experiment."""

from __future__ import annotations

import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from seednode import config, mve01, mve02
from seednode.cognition import COGNITION_MECHANISM_KIND
from seednode.cognition_service import CognitionService
from seednode.storage import SQLiteStore


D = mve01.MVE_DECISION_RECORDED
A = mve01.MVE_ACTION_REQUESTED
O = mve01.MVE_OUTCOME_RECORDED
F = mve01.MVE_FEEDBACK_RECORDED
NC = mve02.MVE_NEED_CREATED
NS = mve02.MVE_NEED_SATISFIED


class MVE02GuardTests(unittest.TestCase):
    def test_guard_rejects_default_var_and_memory_paths(self) -> None:
        var_path = config.PROJECT_ROOT / "var" / "mve02-test.db"
        for path in (config.DEFAULT_DB_PATH, var_path):
            with self.subTest(path=str(path)):
                with self.assertRaises(mve01.MVE01Error):
                    mve02.run_task(path, ["alpha", "beta"], "beta")
                with self.assertRaises(mve01.MVE01Error):
                    mve02.run_followup(path, "beta")
        with self.assertRaises(mve01.MVE01Error):
            mve02.run_demo(":memory:")
        self.assertFalse(var_path.exists())


class MVE02ExperimentTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db_path = Path(self._tmp.name) / "mve02.db"

    def _open(self) -> SQLiteStore:
        return SQLiteStore(self.db_path).open_existing()

    def _process(self, store: SQLiteStore):
        processes = [
            process for process in store.list_processes()
            if process.name == mve01.MVE_PROCESS_NAME
        ]
        self.assertEqual(len(processes), 1)
        return processes[0]

    def _mve_events(self, store: SQLiteStore) -> list:
        return [
            event for event in store.list_events(self._process(store).id)
            if event.type.startswith("mve.")
        ]

    def _recovery(self, store: SQLiteStore, process_id: str):
        mechanisms = [
            mechanism for mechanism in store.list_mechanisms(process_id)
            if mechanism.kind == COGNITION_MECHANISM_KIND
            and mechanism.status == "active"
        ]
        self.assertEqual(len(mechanisms), 1)
        return CognitionService(
            store, process_id, mve01.MVE_RUN_ID, mechanisms[0].id
        ).recover()

    def _run_cli(self, db_path: Path, *extra: str):
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            code = mve02.main(["demo", "--db", str(db_path), *extra])
        return code, json.loads(stdout.getvalue()), stderr.getvalue()

    def test_beta_need_drives_followup_and_closes(self) -> None:
        task = mve02.run_task(self.db_path, ["alpha", "beta"], "beta")
        self.assertIs(task["need_created"], True)
        self.assertEqual(task["chosen_option"], "alpha")
        self.assertIs(task["matched"], False)
        self.assertEqual(task["verdict"], "retry")
        self.assertEqual(task["hint"], "beta")
        self.assertEqual(task["task_state_version"], 1)
        self.assertEqual(task["state_version"], 2)
        self.assertEqual(task["need_status"], "active")

        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 2)
            self.assertEqual(
                state.state["mve01"]["last_feedback_memory_id"],
                task["feedback_memory_id"],
            )
            open_need = state.state["mve02"]["open_need"]
            self.assertEqual(
                open_need,
                {
                    "need_id": task["need_id"],
                    "need_memory_id": task["need_memory_id"],
                    "need_created_event_id": task["need_created_event_id"],
                },
            )
            need_memory = store.get_memory(task["need_memory_id"])
            self.assertEqual(need_memory.kind, mve02.MVE_NEED_MEMORY_KIND)
            self.assertEqual(need_memory.status, "active")
            self.assertEqual(
                need_memory.source_event_id,
                task["need_created_event_id"],
            )
            need_content = json.loads(need_memory.content)
            self.assertEqual(need_content["need_id"], task["need_id"])
            self.assertEqual(need_content["kind"], "retry_after_feedback")
            self.assertEqual(need_content["goal"], "choose_option")
            self.assertEqual(need_content["options"], ["alpha", "beta"])
            self.assertEqual(need_content["hint"], "beta")
            self.assertEqual(
                need_content["source_feedback_event_id"],
                task["feedback_event_id"],
            )
            self.assertEqual(
                need_content["source_feedback_memory_id"],
                task["feedback_memory_id"],
            )
            self.assertEqual(
                need_content["source_representation_memory_id"],
                task["representation_memory_id"],
            )
            self.assertEqual(need_content["source_input_id"], task["input_id"])
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            events = self._mve_events(store)
            self.assertEqual([event.type for event in events], [D, A, O, F, NC])
            need_created = events[4]
            self.assertEqual(
                need_created.caused_by_event_id,
                task["feedback_event_id"],
            )
            self.assertEqual(need_created.payload, need_content)
            self.assertEqual(need_created.source_type, "mve02")
            self.assertEqual(need_created.source_id, "mve02")
            self.assertEqual(need_created.input_id, task["input_id"])

        followup = mve02.run_followup(self.db_path, "beta")
        self.assertIs(followup["action_taken"], True)
        self.assertEqual(followup["need_id"], task["need_id"])
        self.assertEqual(followup["chosen_option"], "beta")
        self.assertEqual(followup["policy"], "need_hint")
        self.assertIs(followup["matched"], True)
        self.assertEqual(followup["verdict"], "satisfied")
        self.assertEqual(followup["need_status"], "satisfied")
        self.assertIs(followup["need_satisfied"], True)
        self.assertEqual(followup["state_version"], 3)

        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 3)
            self.assertIsNone(state.state["mve02"]["open_need"])
            self.assertEqual(
                state.state["mve02"]["last_followup"][
                    "need_satisfied_event_id"
                ],
                followup["need_satisfied_event_id"],
            )
            need_memory = store.get_memory(task["need_memory_id"])
            self.assertEqual(need_memory.status, "satisfied")
            self.assertEqual(
                need_memory.source_event_id,
                task["need_created_event_id"],
            )
            need_memories = [
                memory for memory in store.list_memories(process.id)
                if memory.kind == mve02.MVE_NEED_MEMORY_KIND
            ]
            self.assertEqual(len(need_memories), 1)
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            events = self._mve_events(store)
            self.assertEqual(
                [event.type for event in events],
                [D, A, O, F, NC, D, A, O, F, NS],
            )
            self.assertEqual(events[4].caused_by_event_id, task["feedback_event_id"])
            for index in range(5, 9):
                self.assertEqual(
                    events[index].caused_by_event_id,
                    events[index - 1].id,
                )
            self.assertEqual(events[9].caused_by_event_id, events[8].id)
            self.assertEqual(events[5].payload["need_id"], task["need_id"])
            self.assertEqual(
                events[5].payload["need_memory_id"],
                task["need_memory_id"],
            )
            self.assertEqual(
                events[5].payload["source_feedback_event_id"],
                task["feedback_event_id"],
            )
            self.assertEqual(events[5].payload["chosen_option"], "beta")
            self.assertEqual(events[5].payload["policy"], "need_hint")
            self.assertEqual(events[5].payload["expected"], {"matched": True})
            self.assertEqual(events[6].payload["option"], "beta")
            self.assertIs(events[7].payload["matched"], True)
            self.assertEqual(events[8].payload["verdict"], "satisfied")
            self.assertIsNone(events[8].payload["hint"])
            self.assertEqual(
                events[9].payload["feedback_event_id"],
                followup["feedback_event_id"],
            )
            feedback_memories = [
                memory for memory in store.list_memories(process.id)
                if memory.kind == mve01.MVE_FEEDBACK_MEMORY_KIND
            ]
            self.assertEqual(len(feedback_memories), 2)
            feedback_memory = next(
                memory for memory in feedback_memories
                if memory.id == followup["feedback_memory_id"]
            )
            self.assertEqual(
                feedback_memory.source_event_id,
                followup["feedback_event_id"],
            )
            feedback_content = json.loads(feedback_memory.content)
            self.assertEqual(feedback_content["phase"], "followup")
            self.assertEqual(feedback_content["hint"], None)
            updates = [
                event for event in store.list_events(process.id)
                if event.type == "process.state_updated"
            ]
            self.assertEqual(
                [
                    (event.payload["expected_version"], event.payload["version"])
                    for event in updates
                ],
                [(0, 1), (1, 2), (2, 3)],
            )
            recovery = self._recovery(store, process.id)
            self.assertEqual(len(recovery.results), 1)
            self.assertEqual(recovery.chain_conflicts, ())
            event_count = len(store.list_events(process.id))
            memory_count = len(store.list_memories(process.id))

        again = mve02.run_followup(self.db_path, "beta")
        self.assertIs(again["action_taken"], False)
        self.assertEqual(again["reason"], "no_open_need")
        self.assertEqual(again["state_version"], 3)
        with self._open() as store:
            self.assertEqual(len(store.list_events(process.id)), event_count)
            self.assertEqual(len(store.list_memories(process.id)), memory_count)
            self.assertEqual(len(store.list_inputs(process.id)), 1)

    def test_alpha_success_creates_no_need_and_followup_is_noop(self) -> None:
        task = mve02.run_task(self.db_path, ["alpha", "beta"], "alpha")
        self.assertIs(task["need_created"], False)
        self.assertEqual(task["chosen_option"], "alpha")
        self.assertIs(task["matched"], True)
        self.assertEqual(task["verdict"], "satisfied")
        self.assertEqual(task["state_version"], 1)
        self.assertIsNone(task["need_id"])
        self.assertIsNone(task["need_memory_id"])
        self.assertIsNone(task["need_status"])

        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 1)
            self.assertNotIn("mve02", state.state)
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            self.assertEqual(
                [
                    memory for memory in store.list_memories(process.id)
                    if memory.kind == mve02.MVE_NEED_MEMORY_KIND
                ],
                [],
            )
            events = store.list_events(process.id)
            self.assertEqual(
                [event.type for event in events if event.type.startswith("mve.need.")],
                [],
            )
            self.assertEqual(
                [event.type for event in events if event.type.startswith("mve.")],
                [D, A, O, F],
            )
            event_count = len(events)
            memory_count = len(store.list_memories(process.id))

        with self.assertRaises(mve02.MVE02Error):
            mve02.run_task(self.db_path, ["alpha", "beta"], "alpha")
        followup = mve02.run_followup(self.db_path, "alpha")
        self.assertIs(followup["action_taken"], False)
        self.assertEqual(followup["reason"], "no_open_need")
        self.assertIsNone(followup["need_id"])
        self.assertIsNone(followup["need_status"])
        self.assertIsNone(followup["chosen_option"])
        self.assertIsNone(followup["matched"])
        self.assertIsNone(followup["verdict"])
        self.assertEqual(followup["state_version"], 1)

        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 1)
            self.assertNotIn("mve02", state.state)
            self.assertEqual(len(store.list_events(process.id)), event_count)
            self.assertEqual(len(store.list_memories(process.id)), memory_count)
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            recovery = self._recovery(store, process.id)
            self.assertEqual(len(recovery.results), 1)
            self.assertEqual(recovery.chain_conflicts, ())

    def test_need_memory_hint_change_controls_followup_choice(self) -> None:
        task = mve02.run_task(self.db_path, ["alpha", "beta"], "beta")
        self.assertIs(task["need_created"], True)

        connection = sqlite3.connect(str(self.db_path))
        try:
            row = connection.execute(
                "SELECT content FROM memories WHERE id = ?",
                (task["need_memory_id"],),
            ).fetchone()
            self.assertIsNotNone(row)
            content = json.loads(row[0])
            self.assertEqual(content["hint"], "beta")
            content["hint"] = "alpha"
            connection.execute(
                "UPDATE memories SET content = ? WHERE id = ?",
                (
                    json.dumps(content, ensure_ascii=False, sort_keys=True),
                    task["need_memory_id"],
                ),
            )
            connection.commit()
        finally:
            connection.close()

        followup = mve02.run_followup(self.db_path, "beta")
        self.assertIs(followup["action_taken"], True)
        self.assertEqual(followup["chosen_option"], "alpha")
        self.assertEqual(followup["policy"], "need_hint")
        self.assertIs(followup["matched"], False)
        self.assertEqual(followup["verdict"], "retry")
        self.assertEqual(followup["hint"], "beta")
        self.assertEqual(followup["need_status"], "active")
        self.assertIs(followup["need_satisfied"], False)
        self.assertIsNone(followup["need_satisfied_event_id"])
        self.assertEqual(followup["state_version"], 2)

        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 2)
            self.assertEqual(
                state.state["mve01"]["last_feedback"]["hint"],
                "beta",
            )
            self.assertEqual(
                state.state["mve02"]["open_need"]["need_id"],
                task["need_id"],
            )
            need_memory = store.get_memory(task["need_memory_id"])
            self.assertEqual(need_memory.status, "active")
            self.assertEqual(json.loads(need_memory.content)["hint"], "alpha")
            events = self._mve_events(store)
            self.assertEqual(
                [event.type for event in events],
                [D, A, O, F, NC, D, A, O, F],
            )
            self.assertEqual(events[4].caused_by_event_id, task["feedback_event_id"])
            self.assertEqual(events[5].caused_by_event_id, events[4].id)
            self.assertEqual(events[5].payload["need_memory_id"], task["need_memory_id"])
            self.assertEqual(events[5].payload["chosen_option"], "alpha")
            self.assertEqual(events[5].payload["policy"], "need_hint")
            self.assertEqual(events[6].payload["option"], "alpha")
            self.assertIs(events[7].payload["matched"], False)
            self.assertEqual(events[8].payload["verdict"], "retry")
            self.assertNotIn(NS, [event.type for event in events])
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            recovery = self._recovery(store, process.id)
            self.assertEqual(len(recovery.results), 1)
            self.assertEqual(recovery.chain_conflicts, ())

    def test_cli_demo_outputs_both_arms(self) -> None:
        beta_path = Path(self._tmp.name) / "cli-beta.db"
        code, beta, stderr = self._run_cli(beta_path)
        self.assertEqual(code, 0)
        self.assertEqual(stderr, "")
        self.assertEqual(beta["experiment"], "mve-02")
        self.assertEqual(beta["target"], "beta")
        task = beta["task_result"]
        followup = beta["followup"]
        self.assertIs(task["need_created"], True)
        self.assertEqual(task["chosen_option"], "alpha")
        self.assertEqual(task["verdict"], "retry")
        self.assertEqual(task["state_version"], 2)
        self.assertIs(followup["action_taken"], True)
        self.assertEqual(followup["need_id"], task["need_id"])
        self.assertEqual(followup["chosen_option"], "beta")
        self.assertIs(followup["matched"], True)
        self.assertEqual(followup["verdict"], "satisfied")
        self.assertEqual(followup["need_status"], "satisfied")
        self.assertEqual(followup["state_version"], 3)

        alpha_path = Path(self._tmp.name) / "cli-alpha.db"
        code, alpha, stderr = self._run_cli(alpha_path, "--target", "alpha")
        self.assertEqual(code, 0)
        self.assertEqual(stderr, "")
        self.assertEqual(alpha["experiment"], "mve-02")
        self.assertEqual(alpha["target"], "alpha")
        task = alpha["task_result"]
        followup = alpha["followup"]
        self.assertIs(task["need_created"], False)
        self.assertEqual(task["chosen_option"], "alpha")
        self.assertIs(task["matched"], True)
        self.assertEqual(task["state_version"], 1)
        self.assertIs(followup["action_taken"], False)
        self.assertEqual(followup["reason"], "no_open_need")
        self.assertIsNone(followup["chosen_option"])
        self.assertIsNone(followup["need_id"])
        self.assertIsNone(followup["need_status"])
        self.assertEqual(followup["state_version"], 1)


if __name__ == "__main__":
    unittest.main()
