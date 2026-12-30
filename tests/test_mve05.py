"""Self-check tests for MVE-05; all model paths use injected stubs, never network."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from seednode import config, mve01, mve05
from seednode.cognition import (
    COGNITION_MECHANISM_KIND,
    COGNITION_REPRESENTATION_FORMED_EVENT_TYPE,
)
from seednode.cognition_service import CognitionService
from seednode.ports.model import ModelResponse
from seednode.storage import SQLiteStore


REQ = mve05.MVE_MODEL_REQUESTED
RESP = mve05.MVE_MODEL_RESPONDED
D = mve01.MVE_DECISION_RECORDED
A = mve01.MVE_ACTION_REQUESTED
O = mve01.MVE_OUTCOME_RECORDED
F = mve01.MVE_FEEDBACK_RECORDED
SENTINEL = "SHOULD_NOT_LEAK"


class _StubAdapter:
    def __init__(self, text: str = '{"choice":"beta"}', metadata=None) -> None:
        self.text = text
        self.metadata = metadata or {}
        self.calls = 0
        self.last_request = None

    def complete(self, request):
        self.calls += 1
        self.last_request = request
        return ModelResponse(text=self.text, metadata=self.metadata)


class _NeverAdapter:
    def complete(self, request):
        raise AssertionError("adapter must not be called")


class MVE05GuardTests(unittest.TestCase):
    def test_guard_rejects_default_var_and_memory_paths(self) -> None:
        var_path = config.PROJECT_ROOT / "var" / "mve05-test.db"
        for path in (config.DEFAULT_DB_PATH, var_path):
            with self.subTest(path=str(path)):
                with self.assertRaises(mve01.MVE01Error):
                    mve05.run_baseline(path)
                with self.assertRaises(mve01.MVE01Error):
                    mve05.run_model(path, adapter=_NeverAdapter())
                with self.assertRaises(mve01.MVE01Error):
                    mve05.run_demo(path, mode="model", adapter=_NeverAdapter())
        with self.assertRaises(mve01.MVE01Error):
            mve05.run_demo(":memory:", mode="baseline")
        self.assertFalse(var_path.exists())


class MVE05ExperimentTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db_path = Path(self._tmp.name) / "mve05.db"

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
            store, process_id, mve05.MVE05_RUN_ID, mechanisms[0].id
        ).recover()

    def _run_cli(self, path: Path, *extra: str):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = mve05.main(["demo", "--db", str(path), *extra])
        return code, json.loads(out.getvalue()), err.getvalue()

    def test_structural_baseline_never_uses_model(self) -> None:
        result = mve05.run_baseline(self.db_path)
        self.assertEqual(result["mode"], "baseline")
        self.assertEqual(result["policy_basis"], "structural_default")
        self.assertEqual(result["chosen_option"], "alpha")
        self.assertIs(result["matched"], False)
        self.assertEqual(result["hint"], "beta")
        self.assertEqual(result["verdict"], "retry")
        self.assertEqual(result["state_version"], 1)
        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 1)
            self.assertEqual(state.state["mve05"]["mode"], "baseline")
            self.assertEqual(state.state["mve05"]["policy_basis"],
                             "structural_default")
            self.assertEqual(state.state["mve05"]["chosen_option"], "alpha")
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            events = self._mve_events(store)
            self.assertEqual([e.type for e in events], [D, A, O, F])
            self.assertEqual(
                [e for e in events if e.type.startswith("mve.model.")], []
            )
            self.assertEqual(
                [m for m in store.list_memories(process.id)
                 if m.kind.startswith("mve.model")],
                [],
            )
            recovery = self._recover(store, process.id)
            self.assertEqual(len(recovery.results), 1)
            self.assertEqual(recovery.chain_conflicts, ())

    def test_model_stub_beta_drives_choice_and_audit_events(self) -> None:
        usage = {"prompt_tokens": 11, "completion_tokens": 5, "total_tokens": 16}
        adapter = _StubAdapter(metadata={
            "usage": usage, "request_id": "stub-request-1",
            "latency_ms": 12.5, "api_key": SENTINEL,
        })
        result = mve05.run_model(
            self.db_path, adapter=adapter
        )
        self.assertEqual(adapter.calls, 1)
        self.assertIsNotNone(adapter.last_request)
        self.assertEqual(
            [m.content for m in adapter.last_request.messages][-1],
            mve05.DEFAULT_PROMPT,
        )
        self.assertEqual(result["mode"], "model")
        self.assertEqual(result["policy_basis"], "model_adapter")
        self.assertEqual(result["chosen_option"], "beta")
        self.assertIs(result["matched"], True)
        self.assertEqual(result["verdict"], "satisfied")
        self.assertEqual(result["provider"], "deepseek")
        self.assertEqual(result["model"], "deepseek-chat")
        self.assertEqual(result["request_id"], "stub-request-1")
        self.assertEqual(result["usage"], usage)
        self.assertEqual(result["latency_ms"], 12.5)
        self.assertEqual(result["state_version"], 1)
        self.assertTrue(result["prompt_hash"].startswith("sha256:"))
        self.assertNotIn(SENTINEL, json.dumps(result))

        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            ctx = state.state["mve05"]
            self.assertEqual(state.version, 1)
            self.assertEqual(ctx["mode"], "model")
            self.assertEqual(ctx["policy_basis"], "model_adapter")
            self.assertEqual(ctx["chosen_option"], "beta")
            self.assertEqual(ctx["provider"], "deepseek")
            self.assertEqual(ctx["model"], "deepseek-chat")
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            self.assertEqual(store.list_inputs(process.id)[0].kind, "task")
            events = self._mve_events(store)
            self.assertEqual([e.type for e in events],
                             [REQ, RESP, D, A, O, F])
            rep_event = next(
                e for e in store.list_events(process.id)
                if e.type == COGNITION_REPRESENTATION_FORMED_EVENT_TYPE
            )
            self.assertEqual(events[0].caused_by_event_id, rep_event.id)
            for index in range(1, 6):
                self.assertEqual(events[index].caused_by_event_id,
                                 events[index - 1].id)
            requested, responded = events[0], events[1]
            self.assertEqual(requested.payload["provider"], "deepseek")
            self.assertEqual(requested.payload["model"], "deepseek-chat")
            self.assertEqual(requested.payload["options"],
                             ["alpha", "beta", "gamma"])
            self.assertEqual(requested.payload["prompt"], mve05.DEFAULT_PROMPT)
            self.assertEqual(requested.payload["prompt_hash"], result["prompt_hash"])
            self.assertEqual(responded.payload["status"], "ok")
            self.assertEqual(responded.payload["response"], '{"choice":"beta"}')
            self.assertEqual(responded.payload["usage"], usage)
            self.assertEqual(responded.payload["request_id"], "stub-request-1")
            self.assertEqual(responded.payload["latency_ms"], 12.5)
            decision, action, outcome, feedback = events[2:]
            self.assertEqual(decision.payload["policy_basis"], "model_adapter")
            self.assertEqual(decision.payload["chosen_option"], "beta")
            self.assertEqual(decision.payload["request_id"], "stub-request-1")
            self.assertEqual(action.payload["option"], "beta")
            self.assertIs(outcome.payload["matched"], True)
            self.assertEqual(feedback.payload["verdict"], "satisfied")
            feedback_memories = [
                m for m in store.list_memories(process.id)
                if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND
            ]
            self.assertEqual(len(feedback_memories), 1)
            self.assertEqual(feedback_memories[0].source_event_id, feedback.id)
            self.assertEqual(json.loads(feedback_memories[0].content)["policy_basis"],
                             "model_adapter")
            dump = json.dumps([e.payload for e in events]
                              + [m.content for m in store.list_memories(process.id)]
                              + [state.state])
            self.assertNotIn(SENTINEL, dump)
            recovery = self._recover(store, process.id)
            self.assertEqual(len(recovery.results), 1)
            self.assertEqual(recovery.chain_conflicts, ())

    def test_model_stub_gamma_controls_choice(self) -> None:
        path = Path(self._tmp.name) / "gamma.db"
        adapter = _StubAdapter('{"choice":"gamma"}')
        result = mve05.run_model(
            path, options=["alpha", "beta", "gamma"], environment_target="gamma",
            adapter=adapter,
        )
        self.assertEqual(adapter.calls, 1)
        self.assertEqual(result["chosen_option"], "gamma")
        self.assertIs(result["matched"], True)
        self.assertEqual(result["verdict"], "satisfied")
        self.assertEqual(result["policy_basis"], "model_adapter")
        with self._open(path) as store:
            state = store.get_process_state(self._process(store).id)
            self.assertEqual(state.state["mve05"]["chosen_option"], "gamma")
            self.assertEqual(len(store.list_inputs(self._process(store).id)), 1)

    def test_invalid_or_out_of_options_never_fabricates_choice(self) -> None:
        cases = [
            ("invalid-text", "not json at all"),
            ("out-of-options", '{"choice":"delta"}'),
        ]
        for name, text in cases:
            with self.subTest(case=name):
                path = Path(self._tmp.name) / f"{name}.db"
                adapter = _StubAdapter(text)
                with self.assertRaises(mve05.MVE05Error):
                    mve05.run_model(path, adapter=adapter)
                self.assertEqual(adapter.calls, 1)
                with self._open(path) as store:
                    process = self._process(store)
                    state = store.get_process_state(process.id)
                    self.assertEqual(state.version, 0)
                    self.assertNotIn("mve05", state.state)
                    self.assertEqual(len(store.list_inputs(process.id)), 1)
                    events = self._mve_events(store)
                    self.assertEqual([e.type for e in events], [REQ, RESP])
                    self.assertEqual(events[1].payload["status"], "invalid_output")
                    self.assertEqual(events[1].payload["response"], text)
                    self.assertEqual(events[1].caused_by_event_id, events[0].id)
                    self.assertEqual(
                        [e for e in events if e.type in (D, A, O, F)], []
                    )
                    self.assertEqual(
                        [m for m in store.list_memories(process.id)
                         if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND],
                        [],
                    )

    def test_missing_key_does_not_call_network_or_write_action(self) -> None:
        path = Path(self._tmp.name) / "missing-key.db"
        missing_key = Path(self._tmp.name) / "absent-model.key"
        adapter = mve05.DeepSeekModelAdapter(key_file=str(missing_key))
        with patch("seednode.mve05.urllib.request.urlopen") as urlopen:
            with self.assertRaises(mve05.MVE05Error):
                mve05.run_model(path, adapter=adapter)
            urlopen.assert_not_called()
        with self._open(path) as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 0)
            self.assertNotIn("mve05", state.state)
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            events = self._mve_events(store)
            self.assertEqual([e.type for e in events], [REQ, RESP])
            self.assertEqual(events[1].payload["status"], "error")
            self.assertEqual(events[1].payload["error_type"], "MVE05Error")
            self.assertEqual(
                [e for e in events if e.type in (D, A, O, F)], []
            )

    def test_parse_choice_is_strict_and_accepts_code_fence(self) -> None:
        options = ["alpha", "beta", "gamma"]
        self.assertEqual(mve05.parse_choice('{"choice":"beta"}', options), "beta")
        self.assertEqual(
            mve05.parse_choice(
                '```json\n{"choice":"gamma"}\n```', options
            ),
            "gamma",
        )
        for text in ('{"choice":"delta"}', '{"choice":"beta","why":"x"}',
                     "beta", '{"choice":2}', "prefix {\"choice\":\"beta\"}"):
            with self.subTest(text=text):
                with self.assertRaises(mve05.MVE05Error):
                    mve05.parse_choice(text, options)

    def test_cli_baseline_outputs_json_without_model_events(self) -> None:
        path = Path(self._tmp.name) / "cli-baseline.db"
        code, data, stderr = self._run_cli(path, "--mode", "baseline")
        self.assertEqual(code, 0)
        self.assertEqual(stderr, "")
        self.assertEqual(data["experiment"], "mve-05")
        self.assertEqual(data["mode"], "baseline")
        result = data["result"]
        self.assertEqual(result["policy_basis"], "structural_default")
        self.assertEqual(result["chosen_option"], "alpha")
        self.assertEqual(result["verdict"], "retry")
        self.assertEqual(result["state_version"], 1)
        with self._open(path) as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 1)
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            self.assertEqual(
                [e for e in self._mve_events(store)
                 if e.type.startswith("mve.model.")],
                [],
            )
            self.assertEqual(
                [m for m in store.list_memories(process.id)
                 if m.kind.startswith("mve.model")],
                [],
            )


if __name__ == "__main__":
    unittest.main()
