"""Self-check tests for the MVE-03 query/Observation/choice experiment."""

from __future__ import annotations

import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from seednode import config, mve01, mve02, mve03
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
NC = mve02.MVE_NEED_CREATED
NS = mve02.MVE_NEED_SATISFIED
OR = mve03.MVE_OBSERVATION_RECORDED


class MVE03GuardTests(unittest.TestCase):
    def test_guard_rejects_default_var_and_memory_paths(self) -> None:
        var_path = config.PROJECT_ROOT / "var" / "mve03-test.db"
        for path in (config.DEFAULT_DB_PATH, var_path):
            with self.subTest(path=str(path)):
                with self.assertRaises(mve01.MVE01Error):
                    mve03.run_task(path, ["alpha", "beta"], "beta")
                with self.assertRaises(mve01.MVE01Error):
                    mve03.run_choice(path)
        with self.assertRaises(mve01.MVE01Error):
            mve03.run_demo(":memory:")
        self.assertFalse(var_path.exists())


class MVE03ExperimentTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db_path = Path(self._tmp.name) / "mve03.db"

    def _open(self, path: Path | None = None) -> SQLiteStore:
        return SQLiteStore(path or self.db_path).open_existing()

    def _process(self, store: SQLiteStore):
        processes = [
            p for p in store.list_processes()
            if p.name == mve01.MVE_PROCESS_NAME
        ]
        self.assertEqual(len(processes), 1)
        return processes[0]

    def _recover(self, store: SQLiteStore, process_id: str):
        mechanisms = [
            m for m in store.list_mechanisms(process_id)
            if m.kind == COGNITION_MECHANISM_KIND and m.status == "active"
        ]
        self.assertEqual(len(mechanisms), 1)
        return CognitionService(
            store, process_id, mve03.MVE03_RUN_ID, mechanisms[0].id
        ).recover()

    def _mve_events(self, store: SQLiteStore) -> list:
        return [e for e in store.list_events(self._process(store).id)
                if e.type.startswith("mve.")]

    def _run_cli(self, path: Path, *extra: str):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = mve03.main(["demo", "--db", str(path), *extra])
        return code, json.loads(out.getvalue()), err.getvalue()

    def test_gap_arms_query_observe_and_choose(self) -> None:
        for target in ("beta", "alpha"):
            with self.subTest(target=target):
                path = Path(self._tmp.name) / f"gap-{target}.db"
                task = mve03.run_task(path, ["alpha", "beta"], target)
                self.assertEqual(task["mode"], "observation")
                self.assertIs(task["need_created"], True)
                self.assertEqual(task["need_status"], "satisfied")
                self.assertIs(task["need_satisfied"], True)
                self.assertIs(task["query_available"], True)
                self.assertIs(task["pending_choice"], True)
                self.assertIsNone(task["failure"])
                self.assertEqual(task["state_version"], 1)
                self.assertIsNotNone(task["observation_memory_id"])

                with self._open(path) as store:
                    process = self._process(store)
                    state = store.get_process_state(process.id)
                    context = state.state["mve03"]
                    self.assertEqual(state.version, 1)
                    self.assertEqual(context["mode"], "observation")
                    self.assertIs(context["pending_choice"], True)
                    self.assertNotIn("target", context)
                    self.assertEqual(context["options"], ["alpha", "beta"])
                    self.assertEqual(
                        context["observation_memory_id"],
                        task["observation_memory_id"],
                    )
                    inputs = store.list_inputs(process.id)
                    self.assertEqual(len(inputs), 1)
                    self.assertEqual(inputs[0].kind, "task")
                    self.assertEqual(
                        inputs[0].payload,
                        {"task": "choose_option", "options": ["alpha", "beta"]},
                    )
                    need_memory = store.get_memory(task["need_memory_id"])
                    self.assertEqual(need_memory.kind, mve02.MVE_NEED_MEMORY_KIND)
                    self.assertEqual(need_memory.status, "satisfied")
                    need_content = json.loads(need_memory.content)
                    self.assertEqual(need_content["kind"], "missing_target")
                    self.assertEqual(need_content["goal"], "determine_target")
                    self.assertEqual(need_content["target_field"], "target")
                    self.assertEqual(need_content["options"], ["alpha", "beta"])
                    self.assertEqual(context["info_need_id"], task["need_id"])
                    observation_memory = store.get_memory(
                        task["observation_memory_id"]
                    )
                    self.assertEqual(
                        observation_memory.kind,
                        mve03.MVE_OBSERVATION_MEMORY_KIND,
                    )
                    self.assertEqual(observation_memory.status, "active")
                    observation = json.loads(observation_memory.content)
                    self.assertEqual(observation["target"], target)
                    self.assertEqual(observation["raw"], {"target": target})
                    self.assertEqual(observation["target_field"], "target")

                    events = self._mve_events(store)
                    self.assertEqual(
                        [e.type for e in events], [NC, D, A, O, OR, NS]
                    )
                    representation_event = next(
                        e for e in store.list_events(process.id)
                        if e.type == COGNITION_REPRESENTATION_FORMED_EVENT_TYPE
                    )
                    self.assertEqual(events[0].caused_by_event_id, representation_event.id)
                    for index in range(1, 6):
                        self.assertEqual(
                            events[index].caused_by_event_id,
                            events[index - 1].id,
                        )
                    self.assertEqual(events[0].payload, need_content)
                    self.assertEqual(need_memory.source_event_id, events[0].id)
                    self.assertEqual(observation_memory.source_event_id, events[4].id)
                    self.assertEqual(events[1].payload["policy"], "missing_information")
                    self.assertEqual(events[1].payload["chosen_action"], "query_target")
                    self.assertEqual(events[2].payload["action"], "query_target")
                    self.assertIs(events[2].payload["read_only"], True)
                    self.assertIs(events[3].payload["available"], True)
                    self.assertEqual(events[5].payload["verdict"], "satisfied")
                    recovery = self._recover(store, process.id)
                    self.assertEqual(len(recovery.results), 1)
                    self.assertEqual(recovery.chain_conflicts, ())

                choice = mve03.run_choice(path)
                self.assertIs(choice["action_taken"], True)
                self.assertEqual(choice["mode"], "observation")
                self.assertEqual(choice["policy"], "observed_target")
                self.assertEqual(choice["chosen_option"], target)
                self.assertEqual(choice["target"], target)
                self.assertIs(choice["matched"], True)
                self.assertEqual(choice["verdict"], "satisfied")
                self.assertEqual(choice["need_id"], task["need_id"])
                self.assertEqual(choice["state_version"], 2)

                with self._open(path) as store:
                    process = self._process(store)
                    state = store.get_process_state(process.id)
                    context = state.state["mve03"]
                    self.assertEqual(state.version, 2)
                    self.assertIs(context["pending_choice"], False)
                    self.assertEqual(context["last_choice"]["chosen_option"], target)
                    self.assertNotIn("target", context)
                    self.assertEqual(len(store.list_inputs(process.id)), 1)
                    events = self._mve_events(store)
                    self.assertEqual(
                        [e.type for e in events],
                        [NC, D, A, O, OR, NS, D, A, O, F],
                    )
                    self.assertEqual(events[6].caused_by_event_id, events[4].id)
                    for index in range(7, 10):
                        self.assertEqual(
                            events[index].caused_by_event_id,
                            events[index - 1].id,
                        )
                    self.assertEqual(events[6].payload["policy"], "observed_target")
                    self.assertEqual(events[6].payload["chosen_option"], target)
                    self.assertEqual(events[7].payload["option"], target)
                    self.assertIs(events[8].payload["matched"], True)
                    self.assertEqual(events[9].payload["verdict"], "satisfied")
                    feedback_memory = store.get_memory(choice["feedback_memory_id"])
                    self.assertEqual(
                        feedback_memory.source_event_id,
                        choice["feedback_event_id"],
                    )
                    feedback = json.loads(feedback_memory.content)
                    self.assertEqual(feedback["mode"], "observation")
                    self.assertEqual(feedback["policy"], "observed_target")
                    self.assertEqual(feedback["chosen_option"], target)
                    self.assertEqual(feedback["verdict"], "satisfied")
                    updates = [
                        e for e in store.list_events(process.id)
                        if e.type == "process.state_updated"
                    ]
                    self.assertEqual(
                        [
                            (e.payload["expected_version"], e.payload["version"])
                            for e in updates
                        ],
                        [(0, 1), (1, 2)],
                    )
                    recovery = self._recover(store, process.id)
                    self.assertEqual(len(recovery.results), 1)
                    self.assertEqual(recovery.chain_conflicts, ())
                    event_count = len(store.list_events(process.id))
                    memory_count = len(store.list_memories(process.id))

                again = mve03.run_choice(path)
                self.assertIs(again["action_taken"], False)
                self.assertEqual(again["reason"], "no_choice_context")
                self.assertEqual(again["state_version"], 2)
                with self._open(path) as store:
                    self.assertEqual(len(store.list_events(process.id)), event_count)
                    self.assertEqual(len(store.list_memories(process.id)), memory_count)
                    self.assertEqual(len(store.list_inputs(process.id)), 1)

    def test_known_target_skips_need_query_and_observation(self) -> None:
        path = Path(self._tmp.name) / "known.db"
        task = mve03.run_task(
            path, ["alpha", "beta"], "alpha", task_target="alpha"
        )
        self.assertEqual(task["mode"], "known")
        self.assertEqual(task["target"], "alpha")
        self.assertIs(task["need_created"], False)
        self.assertIs(task["pending_choice"], True)
        self.assertEqual(task["state_version"], 1)
        self.assertIsNone(task["observation_memory_id"])
        self.assertIsNone(task["need_id"])

        with self._open(path) as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            context = state.state["mve03"]
            self.assertEqual(state.version, 1)
            self.assertEqual(context["mode"], "known")
            self.assertEqual(context["target"], "alpha")
            self.assertIs(context["pending_choice"], True)
            inputs = store.list_inputs(process.id)
            self.assertEqual(len(inputs), 1)
            self.assertEqual(
                inputs[0].payload,
                {"task": "choose_option", "options": ["alpha", "beta"],
                 "target": "alpha"},
            )
            self.assertEqual(self._mve_events(store), [])
            memories = store.list_memories(process.id)
            self.assertEqual(
                [
                    m for m in memories
                    if m.kind in (
                        mve02.MVE_NEED_MEMORY_KIND,
                        mve03.MVE_OBSERVATION_MEMORY_KIND,
                    )
                ],
                [],
            )
            recovery = self._recover(store, process.id)
            self.assertEqual(len(recovery.results), 1)
            self.assertEqual(recovery.chain_conflicts, ())

        choice = mve03.run_choice(path)
        self.assertIs(choice["action_taken"], True)
        self.assertEqual(choice["mode"], "known")
        self.assertEqual(choice["policy"], "known_target")
        self.assertEqual(choice["chosen_option"], "alpha")
        self.assertIs(choice["matched"], True)
        self.assertEqual(choice["verdict"], "satisfied")
        self.assertIsNone(choice["need_id"])
        self.assertIsNone(choice["observation_memory_id"])
        self.assertEqual(choice["state_version"], 2)

        with self._open(path) as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 2)
            self.assertEqual(state.state["mve03"]["target"], "alpha")
            self.assertIs(state.state["mve03"]["pending_choice"], False)
            events = self._mve_events(store)
            self.assertEqual([e.type for e in events], [D, A, O, F])
            self.assertEqual(events[0].payload["policy"], "known_target")
            self.assertEqual(events[0].payload["chosen_option"], "alpha")
            self.assertEqual(
                events[0].caused_by_event_id,
                state.state["mve03"]["source_representation_event_id"],
            )
            self.assertEqual(events[1].payload["option"], "alpha")
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            recovery = self._recover(store, process.id)
            self.assertEqual(len(recovery.results), 1)
            self.assertEqual(recovery.chain_conflicts, ())
        self.assertEqual(mve03.run_choice(path)["reason"], "no_choice_context")

    def test_observation_target_rewrite_controls_choice(self) -> None:
        path = Path(self._tmp.name) / "rewrite.db"
        task = mve03.run_task(path, ["alpha", "beta"], "beta")
        with self._open(path) as store:
            process = self._process(store)
            context = store.get_process_state(process.id).state["mve03"]
            self.assertNotIn("target", context)
            self.assertEqual(context["mode"], "observation")
            observation_memory_id = context["observation_memory_id"]

        connection = sqlite3.connect(str(path))
        try:
            row = connection.execute(
                "SELECT content FROM memories WHERE id = ?",
                (observation_memory_id,),
            ).fetchone()
            self.assertIsNotNone(row)
            observation = json.loads(row[0])
            self.assertEqual(observation["target"], "beta")
            observation["target"] = "alpha"
            observation["raw"] = {"target": "alpha"}
            connection.execute(
                "UPDATE memories SET content = ? WHERE id = ?",
                (
                    json.dumps(observation, ensure_ascii=False, sort_keys=True),
                    observation_memory_id,
                ),
            )
            connection.commit()
        finally:
            connection.close()

        with self._open(path) as store:
            process = self._process(store)
            context = store.get_process_state(process.id).state["mve03"]
            self.assertNotIn("target", context)

        choice = mve03.run_choice(path)
        self.assertIs(choice["action_taken"], True)
        self.assertEqual(choice["mode"], "observation")
        self.assertEqual(choice["policy"], "observed_target")
        self.assertEqual(choice["chosen_option"], "alpha")
        self.assertEqual(choice["target"], "alpha")
        self.assertIs(choice["matched"], True)
        self.assertEqual(choice["verdict"], "satisfied")
        self.assertEqual(choice["state_version"], 2)
        self.assertEqual(choice["need_id"], task["need_id"])

        with self._open(path) as store:
            process = self._process(store)
            context = store.get_process_state(process.id).state["mve03"]
            self.assertNotIn("target", context)
            self.assertIs(context["pending_choice"], False)
            self.assertEqual(context["last_choice"]["chosen_option"], "alpha")
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            recovery = self._recover(store, process.id)
            self.assertEqual(len(recovery.results), 1)
            self.assertEqual(recovery.chain_conflicts, ())

    def test_query_unavailable_keeps_need_without_fabricating_target(self) -> None:
        path = Path(self._tmp.name) / "unavailable.db"
        task = mve03.run_task(
            path, ["alpha", "beta"], "beta", query_available=False
        )
        self.assertEqual(task["mode"], "unavailable")
        self.assertIs(task["need_created"], True)
        self.assertEqual(task["need_status"], "active")
        self.assertIs(task["need_satisfied"], False)
        self.assertIs(task["query_available"], False)
        self.assertIs(task["pending_choice"], False)
        self.assertEqual(task["failure"], "observation_unavailable")
        self.assertIsNone(task["observation_memory_id"])
        self.assertEqual(task["state_version"], 1)

        with self._open(path) as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            context = state.state["mve03"]
            self.assertEqual(state.version, 1)
            self.assertEqual(context["mode"], "unavailable")
            self.assertIs(context["pending_choice"], False)
            self.assertEqual(context["failure"], "observation_unavailable")
            self.assertNotIn("target", context)
            need_memory = store.get_memory(task["need_memory_id"])
            self.assertEqual(need_memory.kind, mve02.MVE_NEED_MEMORY_KIND)
            self.assertEqual(need_memory.status, "active")
            self.assertEqual(
                json.loads(need_memory.content)["kind"], "missing_target"
            )
            memories = store.list_memories(process.id)
            self.assertEqual(
                [m for m in memories if m.kind == mve03.MVE_OBSERVATION_MEMORY_KIND],
                [],
            )
            events = self._mve_events(store)
            self.assertEqual([e.type for e in events], [NC, D, A, O])
            self.assertEqual(events[1].payload["policy"], "missing_information")
            self.assertIs(events[2].payload["read_only"], True)
            self.assertIs(events[3].payload["available"], False)
            self.assertEqual(events[3].payload["failure"], "observation_unavailable")
            self.assertNotIn(NS, [e.type for e in events])
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            event_count = len(store.list_events(process.id))
            memory_count = len(memories)
            recovery = self._recover(store, process.id)
            self.assertEqual(len(recovery.results), 1)
            self.assertEqual(recovery.chain_conflicts, ())

        choice = mve03.run_choice(path)
        self.assertIs(choice["action_taken"], False)
        self.assertEqual(choice["reason"], "no_observation_target")
        self.assertEqual(choice["mode"], "unavailable")
        self.assertIsNone(choice["chosen_option"])
        self.assertIsNone(choice["target"])
        self.assertEqual(choice["state_version"], 1)
        with self._open(path) as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 1)
            self.assertEqual(len(store.list_events(process.id)), event_count)
            self.assertEqual(len(store.list_memories(process.id)), memory_count)
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            self.assertNotIn("target", state.state["mve03"])

    def test_cli_demo_flags_cover_observation_known_and_unavailable(self) -> None:
        cases = [
            ("beta", (), "observation", True, "beta", True),
            ("alpha", ("--target", "alpha"), "observation", True, "alpha", True),
            ("known", ("--target", "alpha", "--task-target", "alpha"),
             "known", False, "alpha", True),
            ("unavailable", ("--query-unavailable",),
             "unavailable", True, None, False),
        ]
        for name, flags, mode, need_created, chosen, acted in cases:
            with self.subTest(case=name):
                path = Path(self._tmp.name) / f"cli-{name}.db"
                code, data, stderr = self._run_cli(path, *flags)
                self.assertEqual(code, 0)
                self.assertEqual(stderr, "")
                self.assertEqual(data["experiment"], "mve-03")
                task = data["task_result"]
                choice = data["choice"]
                self.assertEqual(task["mode"], mode)
                self.assertIs(task["need_created"], need_created)
                self.assertEqual(task["state_version"], 1)
                self.assertIs(choice["action_taken"], acted)
                self.assertEqual(choice["mode"], mode)
                self.assertEqual(choice["chosen_option"], chosen)
                if acted:
                    self.assertEqual(choice["verdict"], "satisfied")
                    self.assertEqual(choice["state_version"], 2)
                else:
                    self.assertEqual(choice["reason"], "no_observation_target")
                    self.assertEqual(choice["state_version"], 1)


if __name__ == "__main__":
    unittest.main()
