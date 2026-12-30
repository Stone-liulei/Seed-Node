"""Self-check tests for the MVE-01 minimal feedback experiment."""

from __future__ import annotations

import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from seednode import config
from seednode.cognition import (
    COGNITION_INPUT_OBSERVED_EVENT_TYPE,
    COGNITION_MECHANISM_KIND,
    COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
    COGNITION_PROCESSOR_SCHEMA_VERSION,
    COGNITION_REPRESENTATION_FORMED_EVENT_TYPE,
    COGNITION_REPRESENTATION_MEMORY_KIND,
    COGNITION_RESULT_SCHEMA_VERSION,
    validate_representation,
)
from seednode.cognition_service import CognitionService
from seednode.mve01 import (
    MVE_ACTION_REQUESTED,
    MVE_DECISION_RECORDED,
    MVE_FEEDBACK_MEMORY_KIND,
    MVE_FEEDBACK_RECORDED,
    MVE_MECHANISM_CONFIG,
    MVE_MECHANISM_NAME,
    MVE_MECHANISM_VERSION,
    MVE_OUTCOME_RECORDED,
    MVE_PROCESS_NAME,
    MVE_RUN_ID,
    MVE_STATE_KEY,
    MVE01Error,
    _guard_db_path,
    main,
    run_cycle,
)
from seednode.runtime import RuntimeFacade
from seednode.storage import SQLiteStore


_MVE_EVENT_TYPES = (
    MVE_DECISION_RECORDED,
    MVE_ACTION_REQUESTED,
    MVE_OUTCOME_RECORDED,
    MVE_FEEDBACK_RECORDED,
)


class MVE01GuardTests(unittest.TestCase):
    def test_guard_rejects_default_var_memory_and_directory_paths(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            candidates = [
                config.DEFAULT_DB_PATH,
                config.PROJECT_ROOT / "var" / "mve01-test.db",
                config.PROJECT_ROOT / "var" / "nested" / "mve01-test.db",
                Path(tmp),
                ":memory:",
                "file:mve01.db?mode=memory&cache=shared",
            ]
            for candidate in candidates:
                with self.subTest(candidate=str(candidate)):
                    with self.assertRaises(MVE01Error):
                        _guard_db_path(candidate)

    def test_guard_accepts_fresh_temp_file_without_creating_it(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "nested" / "mve01.db"
            self.assertEqual(_guard_db_path(path), path.resolve())
            self.assertFalse(path.exists())

    def test_run_cycle_rejects_default_db_before_constructing_store(self) -> None:
        with patch("seednode.mve01.SQLiteStore") as store_type:
            with self.assertRaises(MVE01Error):
                run_cycle(config.DEFAULT_DB_PATH, ["alpha", "beta"], "beta")
            store_type.assert_not_called()


class MVE01ExperimentTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db_path = Path(self._tmp.name) / "mve01.db"

    def _open_store(self) -> SQLiteStore:
        return SQLiteStore(self.db_path).open_existing()

    def _assert_summary(
        self,
        summary: dict,
        *,
        cycle: int,
        chosen_option: str,
        matched: bool,
        hint: str | None,
        verdict: str,
        policy: str,
        prior_feedback_memory_id: str | None,
        state_version: int,
    ) -> None:
        required = {
            "cycle",
            "input_id",
            "representation_memory_id",
            "decision_event_id",
            "action_id",
            "chosen_option",
            "matched",
            "hint",
            "feedback_memory_id",
            "feedback_event_id",
            "state_version",
        }
        self.assertTrue(required.issubset(summary))
        self.assertEqual(summary["cycle"], cycle)
        self.assertEqual(summary["chosen_option"], chosen_option)
        self.assertIs(summary["matched"], matched)
        self.assertEqual(summary["hint"], hint)
        self.assertEqual(summary["verdict"], verdict)
        self.assertEqual(summary["policy"], policy)
        self.assertEqual(
            summary["prior_feedback_memory_id"],
            prior_feedback_memory_id,
        )
        self.assertEqual(summary["state_version"], state_version)

    def _assert_persisted_evidence(
        self,
        store: SQLiteStore,
        summaries: list[dict],
        *,
        target: str,
        options: list[str],
    ) -> None:
        processes = [
            process
            for process in store.list_processes()
            if process.name == MVE_PROCESS_NAME
        ]
        self.assertEqual(len(processes), 1)
        process = processes[0]
        self.assertEqual(len(store.list_processes()), 1)
        self.assertEqual(process.lifecycle_state, "active")

        active_mechanisms = [
            mechanism
            for mechanism in store.list_mechanisms(process.id)
            if mechanism.kind == COGNITION_MECHANISM_KIND
            and mechanism.status == "active"
        ]
        self.assertEqual(len(active_mechanisms), 1)
        mechanism = active_mechanisms[0]
        self.assertEqual(mechanism.name, MVE_MECHANISM_NAME)
        self.assertEqual(mechanism.version, MVE_MECHANISM_VERSION)
        self.assertEqual(dict(mechanism.config), MVE_MECHANISM_CONFIG)
        self.assertEqual(
            dict(mechanism.config),
            {
                "processor": COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
                "processor_schema": COGNITION_PROCESSOR_SCHEMA_VERSION,
                "result_schema": COGNITION_RESULT_SCHEMA_VERSION,
            },
        )

        process_state = store.get_process_state(process.id)
        self.assertIsNotNone(process_state)
        self.assertEqual(process_state.version, len(summaries))
        mve_state = process_state.state[MVE_STATE_KEY]
        last = summaries[-1]
        self.assertEqual(mve_state["schema"], 1)
        self.assertEqual(mve_state["cycle"], last["cycle"])
        self.assertEqual(
            mve_state["last_feedback_memory_id"],
            last["feedback_memory_id"],
        )
        self.assertEqual(
            mve_state["last_action"],
            {"action_id": last["action_id"], "option": last["chosen_option"]},
        )
        self.assertEqual(
            mve_state["last_feedback"]["feedback_event_id"],
            last["feedback_event_id"],
        )
        self.assertEqual(
            mve_state["last_feedback"]["memory_id"],
            last["feedback_memory_id"],
        )
        self.assertEqual(mve_state["last_feedback"]["verdict"], last["verdict"])
        self.assertEqual(mve_state["last_feedback"]["hint"], last["hint"])
        self.assertIs(mve_state["last_feedback"]["matched"], last["matched"])

        events = store.list_events(process.id)
        observation_events = [
            event
            for event in events
            if event.type == COGNITION_INPUT_OBSERVED_EVENT_TYPE
        ]
        representation_events = [
            event
            for event in events
            if event.type == COGNITION_REPRESENTATION_FORMED_EVENT_TYPE
        ]
        mve_events = [event for event in events if event.type.startswith("mve.")]
        self.assertEqual(len(observation_events), len(summaries))
        self.assertEqual(len(representation_events), len(summaries))
        self.assertEqual(
            [event.type for event in mve_events],
            list(_MVE_EVENT_TYPES) * len(summaries),
        )
        self.assertEqual(
            len([event for event in events if event.type == "mechanism.attached"]),
            1,
        )
        state_update_events = [
            event for event in events if event.type == "process.state_updated"
        ]
        self.assertEqual(
            [event.payload for event in state_update_events],
            [
                {"expected_version": index, "version": index + 1}
                for index in range(len(summaries))
            ],
        )
        observation_by_input = {
            event.input_id: event for event in observation_events
        }
        representation_by_input = {
            event.input_id: event for event in representation_events
        }

        inputs = store.list_inputs(process.id)
        self.assertEqual(len(inputs), len(summaries))
        input_by_id = {input_record.id: input_record for input_record in inputs}
        memories = store.list_memories(process.id)
        feedback_memories = [
            memory
            for memory in memories
            if memory.kind == MVE_FEEDBACK_MEMORY_KIND
        ]
        representation_memories = [
            memory
            for memory in memories
            if memory.kind == COGNITION_REPRESENTATION_MEMORY_KIND
        ]
        self.assertEqual(len(feedback_memories), len(summaries))
        self.assertEqual(len(representation_memories), len(summaries))
        feedback_memory_by_id = {
            memory.id: memory for memory in feedback_memories
        }
        representation_memory_by_id = {
            memory.id: memory for memory in representation_memories
        }

        for index, summary in enumerate(summaries):
            input_id = summary["input_id"]
            observation_event = observation_by_input[input_id]
            representation_event = representation_by_input[input_id]
            self.assertEqual(
                representation_event.caused_by_event_id,
                observation_event.id,
            )
            self.assertEqual(representation_event.id, summary["representation_event_id"])
            self.assertEqual(representation_event.input_id, input_id)

            chunk = mve_events[index * 4 : (index + 1) * 4]
            decision_event, action_event, outcome_event, feedback_event = chunk
            self.assertEqual(decision_event.id, summary["decision_event_id"])
            self.assertEqual(action_event.id, summary["action_event_id"])
            self.assertEqual(outcome_event.id, summary["outcome_event_id"])
            self.assertEqual(feedback_event.id, summary["feedback_event_id"])
            for event in chunk:
                self.assertEqual(event.input_id, input_id)
                self.assertEqual(event.source_type, "mve01")
                self.assertEqual(event.source_id, "mve01")
            self.assertEqual(
                decision_event.caused_by_event_id,
                representation_event.id,
            )
            self.assertEqual(action_event.caused_by_event_id, decision_event.id)
            self.assertEqual(outcome_event.caused_by_event_id, action_event.id)
            self.assertEqual(feedback_event.caused_by_event_id, outcome_event.id)

            self.assertEqual(
                decision_event.payload,
                {
                    "input_id": input_id,
                    "representation_event_id": representation_event.id,
                    "representation_memory_id": summary["representation_memory_id"],
                    "prior_feedback_memory_id": summary["prior_feedback_memory_id"],
                    "chosen_option": summary["chosen_option"],
                    "policy": summary["policy"],
                    "expected": {"matched": True},
                },
            )
            self.assertEqual(
                action_event.payload,
                {
                    "action_id": summary["action_id"],
                    "cycle": summary["cycle"],
                    "option": summary["chosen_option"],
                },
            )
            self.assertEqual(
                outcome_event.payload,
                {
                    "action_id": summary["action_id"],
                    "matched": summary["matched"],
                    "hint": summary["hint"],
                },
            )
            self.assertEqual(
                feedback_event.payload,
                {
                    "action_id": summary["action_id"],
                    "cycle": summary["cycle"],
                    "option": summary["chosen_option"],
                    "matched": summary["matched"],
                    "hint": summary["hint"],
                    "verdict": summary["verdict"],
                },
            )

            input_record = input_by_id[input_id]
            self.assertEqual(input_record.kind, "task")
            self.assertEqual(
                input_record.payload,
                {"task": "choose_option", "options": options},
            )
            self.assertEqual(input_record.source_type, "mve01")
            self.assertEqual(input_record.source_id, "mve01")

            feedback_memory = feedback_memory_by_id[summary["feedback_memory_id"]]
            self.assertEqual(feedback_memory.process_id, process.id)
            self.assertEqual(feedback_memory.status, "active")
            self.assertEqual(feedback_memory.source_event_id, feedback_event.id)
            feedback_content = json.loads(feedback_memory.content)
            self.assertEqual(feedback_content["schema"], 1)
            self.assertEqual(feedback_content["cycle"], summary["cycle"])
            self.assertEqual(
                feedback_content["feedback_event_id"],
                feedback_event.id,
            )
            self.assertEqual(
                feedback_content["decision_event_id"],
                decision_event.id,
            )
            self.assertEqual(
                feedback_content["action_event_id"],
                action_event.id,
            )
            self.assertEqual(
                feedback_content["outcome_event_id"],
                outcome_event.id,
            )
            self.assertEqual(feedback_content["action_id"], summary["action_id"])
            self.assertEqual(
                feedback_content["chosen_option"],
                summary["chosen_option"],
            )
            self.assertEqual(feedback_content["environment_target"], target)
            self.assertIs(feedback_content["matched"], summary["matched"])
            self.assertEqual(feedback_content["verdict"], summary["verdict"])
            self.assertEqual(feedback_content["hint"], summary["hint"])

            representation_memory = representation_memory_by_id[
                summary["representation_memory_id"]
            ]
            self.assertEqual(representation_memory.process_id, process.id)
            self.assertEqual(
                representation_memory.source_event_id,
                representation_event.id,
            )
            self.assertEqual(
                representation_memory.kind,
                COGNITION_REPRESENTATION_MEMORY_KIND,
            )
            representation = validate_representation(
                json.loads(representation_memory.content)
            )
            self.assertEqual(representation.input_id, input_id)
            self.assertEqual(representation.input_kind, "task")
            self.assertEqual(
                representation.known_content["task"],
                "choose_option",
            )
            self.assertEqual(representation.known_content["options"], options)

        self.assertEqual(
            store.list_pending_cognition_inputs(process.id, MVE_RUN_ID),
            [],
        )
        recovery = CognitionService(
            store,
            process.id,
            MVE_RUN_ID,
            mechanism.id,
        ).recover()
        self.assertEqual(len(recovery.results), len(summaries))
        self.assertEqual(recovery.unprocessed_input_ids, ())
        self.assertEqual(recovery.chain_conflicts, ())
        self.assertEqual(recovery.memory_status_anomalies, ())

    def test_beta_arm_feedback_changes_choice_after_reopen(self) -> None:
        first = run_cycle(self.db_path, ["alpha", "beta"], "beta")
        self._assert_summary(
            first,
            cycle=1,
            chosen_option="alpha",
            matched=False,
            hint="beta",
            verdict="retry",
            policy="default_first",
            prior_feedback_memory_id=None,
            state_version=1,
        )
        with self._open_store() as store:
            self._assert_persisted_evidence(
                store,
                [first],
                target="beta",
                options=["alpha", "beta"],
            )

        second = run_cycle(self.db_path, ["alpha", "beta"], "beta")
        self._assert_summary(
            second,
            cycle=2,
            chosen_option="beta",
            matched=True,
            hint=None,
            verdict="satisfied",
            policy="feedback_hint",
            prior_feedback_memory_id=first["feedback_memory_id"],
            state_version=2,
        )
        with self._open_store() as store:
            self._assert_persisted_evidence(
                store,
                [first, second],
                target="beta",
                options=["alpha", "beta"],
            )

    def test_alpha_arm_stays_on_first_option(self) -> None:
        first = run_cycle(self.db_path, ["alpha", "beta"], "alpha")
        self._assert_summary(
            first,
            cycle=1,
            chosen_option="alpha",
            matched=True,
            hint=None,
            verdict="satisfied",
            policy="default_first",
            prior_feedback_memory_id=None,
            state_version=1,
        )
        second = run_cycle(self.db_path, ["alpha", "beta"], "alpha")
        self._assert_summary(
            second,
            cycle=2,
            chosen_option="alpha",
            matched=True,
            hint=None,
            verdict="satisfied",
            policy="default_first",
            prior_feedback_memory_id=first["feedback_memory_id"],
            state_version=2,
        )
        with self._open_store() as store:
            self._assert_persisted_evidence(
                store,
                [first, second],
                target="alpha",
                options=["alpha", "beta"],
            )

    def test_second_cycle_reads_hint_from_feedback_memory(self) -> None:
        first = run_cycle(self.db_path, ["alpha", "beta"], "beta")

        connection = sqlite3.connect(str(self.db_path))
        try:
            row = connection.execute(
                "SELECT content FROM memories WHERE id = ?",
                (first["feedback_memory_id"],),
            ).fetchone()
            self.assertIsNotNone(row)
            content = json.loads(row[0])
            self.assertEqual(content["hint"], "beta")
            content["hint"] = "alpha"
            connection.execute(
                "UPDATE memories SET content = ? WHERE id = ?",
                (
                    json.dumps(content, ensure_ascii=False, sort_keys=True),
                    first["feedback_memory_id"],
                ),
            )
            connection.commit()
        finally:
            connection.close()

        with self._open_store() as store:
            process = [
                item
                for item in store.list_processes()
                if item.name == MVE_PROCESS_NAME
            ][0]
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 1)
            self.assertEqual(
                state.state[MVE_STATE_KEY]["last_feedback"]["hint"],
                "beta",
            )

        second = run_cycle(self.db_path, ["alpha", "beta"], "beta")
        self._assert_summary(
            second,
            cycle=2,
            chosen_option="alpha",
            matched=False,
            hint="beta",
            verdict="retry",
            policy="feedback_hint",
            prior_feedback_memory_id=first["feedback_memory_id"],
            state_version=2,
        )

    def test_hint_outside_current_options_falls_back_to_first(self) -> None:
        first = run_cycle(self.db_path, ["alpha", "beta"], "beta")
        second = run_cycle(self.db_path, ["gamma"], "gamma")
        self._assert_summary(
            second,
            cycle=2,
            chosen_option="gamma",
            matched=True,
            hint=None,
            verdict="satisfied",
            policy="default_first",
            prior_feedback_memory_id=first["feedback_memory_id"],
            state_version=2,
        )

    def test_mve_phase_failure_rolls_back_mve_writes_only(self) -> None:
        with patch.object(
            RuntimeFacade,
            "update_process_state",
            side_effect=RuntimeError("simulated state write failure"),
        ):
            with self.assertRaisesRegex(
                RuntimeError,
                "simulated state write failure",
            ):
                run_cycle(self.db_path, ["alpha", "beta"], "beta")

        with self._open_store() as store:
            process = [
                item
                for item in store.list_processes()
                if item.name == MVE_PROCESS_NAME
            ][0]
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 0)
            self.assertNotIn(MVE_STATE_KEY, state.state)
            events = store.list_events(process.id)
            self.assertEqual(
                [event for event in events if event.type.startswith("mve.")],
                [],
            )
            self.assertEqual(
                [event for event in events if event.type == "process.state_updated"],
                [],
            )
            self.assertEqual(
                [
                    memory
                    for memory in store.list_memories(process.id)
                    if memory.kind == MVE_FEEDBACK_MEMORY_KIND
                ],
                [],
            )

            # The tick commits before the MVE outer transaction; this is the
            # documented boundary, not cross-tick atomicity.
            representation_events = [
                event
                for event in events
                if event.type == COGNITION_REPRESENTATION_FORMED_EVENT_TYPE
            ]
            self.assertEqual(len(representation_events), 1)
            mechanisms = [
                mechanism
                for mechanism in store.list_mechanisms(process.id)
                if mechanism.kind == COGNITION_MECHANISM_KIND
                and mechanism.status == "active"
            ]
            self.assertEqual(len(mechanisms), 1)
            recovery = CognitionService(
                store,
                process.id,
                MVE_RUN_ID,
                mechanisms[0].id,
            ).recover()
            self.assertEqual(len(recovery.results), 1)
            self.assertEqual(recovery.chain_conflicts, ())

    def test_cli_demo_prints_json_and_rejects_reuse(self) -> None:
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            exit_code = main(["demo", "--db", str(self.db_path)])
        self.assertEqual(exit_code, 0)
        result = json.loads(stdout.getvalue())
        self.assertEqual(result["experiment"], "mve-01")
        self.assertEqual(result["task"], "choose_option")
        self.assertEqual(result["options"], ["alpha", "beta"])
        self.assertEqual(result["target"], "beta")
        self.assertEqual(len(result["cycles"]), 2)
        self.assertEqual(
            [cycle["chosen_option"] for cycle in result["cycles"]],
            ["alpha", "beta"],
        )
        self.assertEqual(
            [cycle["verdict"] for cycle in result["cycles"]],
            ["retry", "satisfied"],
        )

        second_stdout = io.StringIO()
        second_stderr = io.StringIO()
        with redirect_stdout(second_stdout), redirect_stderr(second_stderr):
            second_exit_code = main(["demo", "--db", str(self.db_path)])
        self.assertEqual(second_exit_code, 1)
        self.assertEqual(second_stdout.getvalue(), "")
        self.assertIn("fresh", second_stderr.getvalue().lower())

    def test_invalid_options_and_target_are_rejected_before_db_creation(self) -> None:
        cases = [
            ([], "alpha"),
            ("alpha", "alpha"),
            (["alpha", "alpha"], "alpha"),
            (["alpha", 1], "alpha"),
            (["   "], "alpha"),
            (["alpha", "beta"], "gamma"),
        ]
        for options, target in cases:
            with self.subTest(options=options, target=target):
                with self.assertRaises(MVE01Error):
                    run_cycle(self.db_path, options, target)
                self.assertFalse(self.db_path.exists())


if __name__ == "__main__":
    unittest.main()
