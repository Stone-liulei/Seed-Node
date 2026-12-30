"""End-to-end and unit checks for the unified Seed Node G1 entry."""

from __future__ import annotations

import ctypes
import hashlib
import io
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from seednode import config, g1_node, mve01, mve04, mve05, mve06, mve07, mve08, mve09
from seednode.cognition import COGNITION_MECHANISM_KIND
from seednode.cognition_service import CognitionService
from seednode.ports.model import ModelResponse
from seednode.runtime import RuntimeFacade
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
POLICY_UPDATED = mve04.MVE_POLICY_UPDATED
POLICY_RESET = mve04.MVE_POLICY_RESET
TASK_TYPES = [D, A, CS, CC, CS, CC, O, F]
NORMAL_TYPES = [INST, INST, SM] + TASK_TYPES + TASK_TYPES + [LA, REPL, SM] + TASK_TYPES + TASK_TYPES + [LA, REPL, SM] + TASK_TYPES
POLICY_TASK_TYPES = [D, A, O, F]
POLICY_FLOW_TYPES = [INST, INST, SM] + TASK_TYPES + POLICY_TASK_TYPES + [POLICY_UPDATED] + POLICY_TASK_TYPES + POLICY_TASK_TYPES + [POLICY_RESET] + POLICY_TASK_TYPES + TASK_TYPES + [LA, REPL, SM] + TASK_TYPES


def _pid_alive(pid: int) -> bool:
    kernel32 = ctypes.windll.kernel32
    handle = kernel32.OpenProcess(0x1000, False, int(pid))
    if not handle: return False
    try:
        code = ctypes.c_ulong()
        return bool(kernel32.GetExitCodeProcess(handle, ctypes.byref(code)) and code.value == 259)
    finally:
        kernel32.CloseHandle(handle)


class G1NodeSubprocessTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.home = Path(self._tmp.name) / "home"
        self.env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}
        self.procs: list[subprocess.Popen] = []
        self.pids: list[int] = []
        self.addCleanup(self._cleanup)

    def _cleanup(self) -> None:
        if (self.home / "control" / "ready.json").exists():
            try: self._run("stop", "--timeout", "5", timeout=10)
            except Exception: pass
        for pid in self.pids:
            if _pid_alive(pid):
                try: subprocess.run(["taskkill", "/PID", str(pid), "/T", "/F"], capture_output=True, timeout=10)
                except Exception: pass
        for proc in self.procs:
            if proc.poll() is None:
                proc.terminate()
                try: proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill(); proc.wait(timeout=5)
            for stream in (proc.stdout, proc.stderr):
                if stream is not None:
                    try: stream.close()
                    except Exception: pass
        self._tmp.cleanup()

    def _run(self, *args: str, timeout: float = 30.0) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-m", "seednode.g1_node", *args, "--home", str(self.home)],
            cwd=str(ROOT), env=self.env, capture_output=True, text=True, timeout=timeout)

    def _wait_json(self, path: Path, *, proc=None, run_id=None, timeout: float = 15.0) -> dict:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if proc is not None and proc.poll() is not None:
                out, err = proc.communicate(timeout=5)
                self.fail(f"node exited early ({proc.returncode}): {out} {err}")
            if path.exists():
                try: value = json.loads(path.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    time.sleep(0.05); continue
                if run_id is None or value.get("run_id") == run_id: return value
            time.sleep(0.05)
        self.fail(f"timed out waiting for {path}")

    def _start(self) -> tuple[subprocess.Popen, dict]:
        proc = subprocess.Popen(
            [sys.executable, "-m", "seednode.g1_node", "start", "--home", str(self.home)],
            cwd=str(ROOT), env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.procs.append(proc)
        ready = self._wait_json(self.home / "control" / "ready.json", proc=proc)
        self.assertTrue(_pid_alive(ready["pid"]))
        self.pids.append(ready["pid"])
        return proc, ready

    def _ask(self, a: int, b: int, expected: int, *extra: str) -> subprocess.CompletedProcess[str]:
        return self._run("ask", "--a", str(a), "--b", str(b), "--expected", str(expected),
                         "--timeout", "20", *extra, timeout=30)

    def _policy_ask(self, *extra: str, target: str = "beta") -> subprocess.CompletedProcess[str]:
        return self._run("ask", "--options", "alpha,beta", "--target", target,
                         "--timeout", "20", *extra, timeout=30)

    def _reset_policy(self) -> subprocess.CompletedProcess[str]:
        return self._run("ask", "--reset-policy", "--timeout", "20", timeout=30)

    def _ok(self, result: subprocess.CompletedProcess[str]) -> dict:
        self.assertEqual(result.returncode, 0, result.stderr)
        envelope = json.loads(result.stdout)
        self.assertEqual(envelope["status"], "ok")
        self.assertEqual(json.loads((self.home / "control" / "outbox" / f"{envelope['request_id']}.json").read_text(encoding="utf-8")), envelope)
        return envelope["result"]

    def _stop(self, proc: subprocess.Popen) -> tuple[str, str]:
        result = self._run("stop", "--timeout", "20", timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        out, err = proc.communicate(timeout=25)
        self.assertEqual(proc.returncode, 0, err)
        return out, err

    def _status(self) -> dict:
        result = self._run("status")
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def _send_raw(self, task: dict) -> dict:
        request_id = task["request_id"]
        mve06._atomic_json(self.home / "control" / "inbox" / f"{request_id}.json", task)
        return self._wait_json(self.home / "control" / "outbox" / f"{request_id}.json", timeout=15)

    def _open(self) -> SQLiteStore:
        return SQLiteStore(self.home / "node.db").open_existing()

    def _process(self, store: SQLiteStore):
        processes = [p for p in store.list_processes() if p.name == mve01.MVE_PROCESS_NAME]
        self.assertEqual(len(processes), 1)
        return processes[0]

    def _mve_events(self, store: SQLiteStore) -> list:
        return [e for e in store.list_events(self._process(store).id) if e.type.startswith("mve.")]

    def _recover(self, store: SQLiteStore, process_id: str):
        mechanisms = [m for m in store.list_mechanisms(process_id)
                      if m.kind == COGNITION_MECHANISM_KIND and m.status == "active"]
        self.assertEqual(len(mechanisms), 1)
        return CognitionService(store, process_id, mve08.MVE08_RUN_ID, mechanisms[0].id).recover()

    def _db_hash(self) -> str:
        return hashlib.sha256((self.home / "node.db").read_bytes()).hexdigest()

    def test_node_compute_loop_restart_status_and_single_instance(self) -> None:
        proc1, ready1 = self._start()
        second = self._run("start", timeout=10)
        self.assertNotEqual(second.returncode, 0)
        self.assertIn("lock", second.stderr.lower())
        self.assertIsNone(proc1.poll())
        self.assertEqual(json.loads((self.home / "control" / "ready.json").read_text(encoding="utf-8"))["run_id"], ready1["run_id"])
        s0 = self._status()
        self.assertTrue(s0["running"] and s0["ready"] and s0["runtime"]["heartbeat_at"])
        self.assertEqual((s0["run_id"], s0["runtime"]["run_id"], s0["runtime"]["state"], s0["process_id"]),
                         (ready1["run_id"], ready1["run_id"], "running", ready1["process_id"]))
        self.assertEqual((s0["state_version"], s0["mve09_revision"], s0["mve06_last_task"], s0["last_task"], s0["pending"], s0["queues"]["inbox"]),
                         (3, 1, None, None, 0, 0))
        self.assertEqual((s0["provider_slots"]["add"]["provider_id"], s0["provider_slots"]["transform"]["provider_id"], s0["provider_slots"]["transform"]["version"]), ("add", "double_v1", 1))
        self.assertTrue(s0["provider_slots_repr"]["add"].startswith("add@v1:") and s0["provider_slots_repr"]["transform"].startswith("double_v1@v1:"))

        rounds = [(3, 4, 14), (3, 4, 15), (5, 6, 23), (5, 6, 22), (5, 6, 22)]
        outs = []
        for a, b, expected in rounds:
            result = self._ask(a, b, expected)
            self.assertEqual(result.returncode, 0, result.stderr)
            envelope = json.loads(result.stdout)
            self.assertEqual(envelope["status"], "ok")
            self.assertEqual(json.loads((self.home / "control" / "outbox" / f"{envelope['request_id']}.json").read_text(encoding="utf-8")), envelope)
            outs.append(envelope)
        results = [o["result"] for o in outs]
        self.assertEqual([r["value"] for r in results], [14, 14, 23, 23, 22])
        self.assertEqual([r["task"]["matched"] for r in results], [True, False, True, False, True])
        self.assertEqual([r["verdict"] for r in results], ["satisfied", "retry", "satisfied", "retry", "satisfied"])
        self.assertEqual([r["learning"]["learned"] for r in results], [False, True, False, True, False])
        self.assertEqual([r["self_model"]["revision"] for r in results], [1, 2, 2, 3, 3])
        self.assertEqual([r["self_model"]["state_version"] for r in results], [4, 7, 8, 11, 12])
        self.assertEqual([r["learning"].get("from_provider_id") for r in results if r["learning"]["learned"]], ["double_v1", "double_inc_v2"])
        self.assertEqual([r["learning"].get("to_provider_id") for r in results if r["learning"]["learned"]], ["double_inc_v2", "double_v1"])
        s1 = self._status()
        self.assertTrue(s1["running"])
        self.assertEqual((s1["state_version"], s1["mve09_revision"], s1["provider_slots"]["transform"]["provider_id"], s1["mve08_last_task"]["value"], s1["mve06_last_task"], s1["pending"]), (12, 3, "double_v1", 22, None, 0))
        self.assertGreaterEqual(s1["queues"]["processed"], 5)
        transform_repr = s1["provider_slots_repr"]["transform"]
        self._stop(proc1)
        self.assertTrue((self.home / "control" / "stopped.json").exists())
        hash_before = self._db_hash()
        s2 = self._status()
        self.assertEqual(self._db_hash(), hash_before)
        self.assertFalse(s2["running"])
        self.assertEqual(s2["runtime"]["state"], "stopped")
        self.assertEqual(s2["runtime"]["stop_reason"], "normal_exit")
        self.assertEqual(s2["run_id"], ready1["run_id"])
        self.assertEqual(s2["state_version"], 12)
        self.assertEqual(s2["mve09_revision"], 3)
        self.assertEqual(s2["provider_slots_repr"]["transform"], transform_repr)
        self.assertFalse(s2["ready"])
        self.assertTrue(s2["stopped"])
        with self._open() as store:
            process = self._process(store)
            self.assertEqual(store.get_process_state(process.id).version, 12)
            self.assertEqual([e.type for e in self._mve_events(store)], NORMAL_TYPES)
            self.assertEqual(len(self._mve_events(store)), 49)
            self.assertEqual(len(store.list_inputs(process.id)), 5)
            self.assertEqual(store.list_pending_cognition_inputs(process.id, mve08.MVE08_RUN_ID), [])
            sm = [m for m in store.list_memories(process.id) if m.kind == "mve.self_model"]
            self.assertEqual([(m.status, json.loads(m.content)["revision"]) for m in sm],
                             [("superseded", 1), ("superseded", 2), ("active", 3)])
            providers = [m for m in store.list_memories(process.id) if m.kind == "mve.provider"]
            self.assertEqual(sorted((json.loads(m.content)["provider_id"], m.status) for m in providers),
                             [("add", "active"), ("double_inc_v2", "superseded"), ("double_v1", "active"), ("double_v1", "superseded")])
            self.assertEqual([json.loads(m.content)["verdict"] for m in store.list_memories(process.id) if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND],
                             ["satisfied", "retry", "satisfied", "retry", "satisfied"])
            self.assertEqual([e for e in self._mve_events(store) if e.type.startswith("mve.model.")], [])
            self.assertEqual([m for m in store.list_memories(process.id) if m.kind.startswith("mve.model")], [])
            recovery = self._recover(store, process.id)
            self.assertEqual((len(recovery.results), len(recovery.unprocessed_input_ids), len(recovery.chain_conflicts)), (5, 0, 0))
        proc2, ready2 = self._start()
        self.assertNotEqual(ready2["run_id"], ready1["run_id"])
        self.assertEqual(ready2["process_id"], ready1["process_id"])
        s3 = self._status()
        self.assertTrue(s3["running"])
        self.assertEqual(s3["run_id"], ready2["run_id"])
        self.assertEqual(s3["state_version"], 12)
        self.assertEqual(s3["mve09_revision"], 3)
        self.assertEqual(s3["provider_slots_repr"]["transform"], transform_repr)
        final = self._ask(5, 6, 22)
        self.assertEqual(final.returncode, 0, final.stderr)
        fd = json.loads(final.stdout)["result"]
        self.assertEqual(fd["value"], 22)
        self.assertEqual(fd["verdict"], "satisfied")
        self.assertEqual(fd["learning"], {"learned": False, "reason": "not_retry"})
        self.assertEqual(fd["self_model"]["revision"], 3)
        self.assertEqual(fd["task"]["state_version"], 13)
        self.assertEqual(self._status()["state_version"], 13)
        self._stop(proc2)
        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 13)
            self.assertEqual(state.state["mve09"]["revision"], 3)
            self.assertEqual(len(store.list_inputs(process.id)), 6)
            self.assertEqual(len([e for e in self._mve_events(store) if e.type == LA]), 2)
            self.assertEqual(len([e for e in self._mve_events(store) if e.type == REPL]), 2)
            self.assertEqual(len([e for e in self._mve_events(store) if e.type == SM]), 3)
            self.assertEqual(len(self._mve_events(store)), 57)
            self.assertEqual(len(store.list_memories(process.id)), 19)
            runtimes = store.list_runtime_instances(process.id)
            self.assertEqual([r.run_id for r in runtimes], [ready1["run_id"], ready2["run_id"]])
            self.assertEqual([r.state for r in runtimes], ["stopped", "stopped"])
            self.assertEqual([r.stop_reason for r in runtimes], ["normal_exit", "normal_exit"])
            self.assertEqual(len({r.process_id for r in runtimes}), 1)
            recovery = self._recover(store, process.id)
            self.assertEqual((len(recovery.results), len(recovery.unprocessed_input_ids), len(recovery.chain_conflicts)), (6, 0, 0))
            self.assertEqual([e for e in self._mve_events(store) if e.type.startswith("mve.model.")], [])
            self.assertEqual([m for m in store.list_memories(process.id) if m.kind.startswith("mve.model")], [])

    def test_policy_learn_restart_reset_and_compute_coexist(self) -> None:
        proc1, ready1 = self._start()
        s0 = self._status()
        self.assertEqual((s0["mve04_revision"], s0["mve04_active_policy_memory_id"], s0["mve04_last_policy"], s0["mve04"]), (None, None, None, None))
        c1 = self._ok(self._ask(3, 4, 14))
        self.assertEqual((c1["value"], c1["verdict"], c1["learning"]["learned"], c1["self_model"]["revision"], c1["self_model"]["state_version"]), (14, "satisfied", False, 1, 4))
        p1 = self._ok(self._policy_ask())
        self.assertEqual((p1["trial"], p1["chosen_option"], p1["policy_basis"], p1["verdict"], p1["policy_updated"], p1["policy_revision"], p1["state_version"]), (2, "alpha", "default_first", "retry", True, 1, 5))
        self.assertIsNone(p1["policy_memory_id"])
        self.assertEqual(p1["active_policy_memory_id"], p1["new_policy_memory_id"])
        self.assertIsNotNone(p1["active_policy_memory_id"])
        s1 = self._status()
        self.assertEqual((s1["state_version"], s1["mve04_revision"], s1["mve04_active_policy_memory_id"]), (5, 1, p1["active_policy_memory_id"]))
        self.assertEqual((s1["mve04"]["active_policy"]["memory_id"], s1["mve04"]["active_policy"]["preferred_option"], s1["mve04"]["active_policy"]["revision"]), (p1["active_policy_memory_id"], "beta", 1))
        self.assertEqual((s1["mve04_last_policy"]["chosen_option"], s1["mve04_last_policy"]["policy_basis"], s1["mve04_last_policy"]["policy_updated"]), ("alpha", "default_first", True))
        self.assertEqual(s1["mve04_last_policy"], s1["mve04_last_trial"])
        p2 = self._ok(self._policy_ask())
        self.assertEqual((p2["trial"], p2["chosen_option"], p2["policy_basis"], p2["verdict"], p2["policy_updated"], p2["policy_revision"], p2["state_version"]), (3, "beta", "policy_memory", "satisfied", False, 1, 6))
        self.assertEqual(p2["active_policy_memory_id"], p1["active_policy_memory_id"])
        self.assertIsNone(p2["new_policy_memory_id"])
        self._stop(proc1)
        stale = self._policy_ask()
        self.assertNotEqual(stale.returncode, 0)
        self.assertIn("not running", stale.stderr)
        self.assertEqual([p.name for p in (self.home / "control" / "inbox").glob("*.json")], [])
        s2 = self._status()
        self.assertFalse(s2["running"])
        self.assertEqual((s2["state_version"], s2["mve04_revision"], s2["mve04_active_policy_memory_id"]), (6, 1, p1["active_policy_memory_id"]))
        self.assertEqual((s2["mve04_last_policy"]["chosen_option"], s2["mve04_last_policy"]["policy_basis"], s2["mve04_last_policy"]["verdict"]), ("beta", "policy_memory", "satisfied"))
        proc2, ready2 = self._start()
        self.assertEqual(ready2["process_id"], ready1["process_id"])
        self.assertNotEqual(ready2["run_id"], ready1["run_id"])
        s3 = self._status()
        self.assertEqual((s3["state_version"], s3["mve04_revision"], s3["mve04_active_policy_memory_id"], s3["mve09_revision"]), (6, 1, p1["active_policy_memory_id"], 1))
        self.assertTrue(s3["running"] and s3["run_id"] == ready2["run_id"])
        p3 = self._ok(self._policy_ask())
        self.assertEqual((p3["trial"], p3["chosen_option"], p3["policy_basis"], p3["verdict"], p3["policy_updated"], p3["policy_revision"], p3["state_version"]), (4, "beta", "policy_memory", "satisfied", False, 1, 7))
        self.assertEqual(p3["active_policy_memory_id"], p1["active_policy_memory_id"])
        reset = self._ok(self._reset_policy())
        self.assertEqual((reset["reset"], reset["reason"], reset["policy_memory_id"], reset["policy_revision"], reset["state_version"]), (True, None, p1["active_policy_memory_id"], 1, 8))
        self.assertIsNotNone(reset["reset_event_id"])
        s4 = self._status()
        self.assertEqual((s4["state_version"], s4["mve04_revision"], s4["mve04_active_policy_memory_id"]), (8, 0, None))
        self.assertIsNone(s4["mve04"]["active_policy"])
        self.assertEqual(s4["mve04"]["last_policy_reset"]["policy_memory_id"], p1["active_policy_memory_id"])
        self.assertEqual(s4["mve04"]["last_policy_reset"]["reset_event_id"], reset["reset_event_id"])
        self.assertEqual((s4["mve04_last_policy"]["chosen_option"], s4["mve04_last_policy"]["policy_basis"], s4["mve04_last_policy"]["verdict"]), ("beta", "policy_memory", "satisfied"))
        p4 = self._ok(self._policy_ask("--no-learn-policy"))
        self.assertEqual((p4["trial"], p4["chosen_option"], p4["policy_basis"], p4["verdict"], p4["policy_updated"], p4["policy_revision"], p4["state_version"]), (5, "alpha", "default_first", "retry", False, 0, 9))
        self.assertIsNone(p4["active_policy_memory_id"])
        self.assertIsNone(p4["new_policy_memory_id"])
        s5 = self._status()
        self.assertEqual((s5["state_version"], s5["mve04_revision"], s5["mve04_active_policy_memory_id"]), (9, 0, None))
        self.assertEqual((s5["mve04_last_policy"]["chosen_option"], s5["mve04_last_policy"]["verdict"], s5["mve04_last_policy"]["policy_updated"]), ("alpha", "retry", False))
        self.assertEqual(s5["pending_inputs"], {"mve04": 0, "mve06": 0, "mve08": 0})
        c2 = self._ok(self._ask(3, 4, 15))
        self.assertEqual((c2["value"], c2["verdict"], c2["learning"]["learned"], c2["learning"]["from_provider_id"], c2["learning"]["to_provider_id"], c2["self_model"]["revision"], c2["self_model"]["state_version"]), (14, "retry", True, "double_v1", "double_inc_v2", 2, 12))
        c3 = self._ok(self._ask(3, 4, 15))
        self.assertEqual((c3["value"], c3["verdict"], c3["learning"], c3["self_model"]["revision"], c3["self_model"]["state_version"]), (15, "satisfied", {"learned": False, "reason": "not_retry"}, 2, 13))
        s6 = self._status()
        self.assertEqual((s6["state_version"], s6["mve09_revision"], s6["mve04_revision"], s6["mve04_active_policy_memory_id"], s6["provider_slots"]["transform"]["provider_id"], s6["provider_slots"]["transform"]["version"], s6["pending"], s6["mve06_last_task"]), (13, 2, 0, None, "double_inc_v2", 2, 0, None))
        self.assertEqual(s6["pending_inputs"], {"mve04": 0, "mve06": 0, "mve08": 0})
        self.assertEqual((s6["mve04_last_policy"]["chosen_option"], s6["mve04_last_policy"]["policy_basis"], s6["mve04_last_policy"]["policy_updated"]), ("alpha", "default_first", False))
        self.assertEqual((s6["mve08_last_task"]["value"], s6["mve08_last_task"]["verdict"]), (15, "satisfied"))
        self._stop(proc2)
        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 13)
            self.assertEqual(state.state["mve09"]["revision"], 2)
            mve04_state = state.state["mve04"]
            self.assertIsNone(mve04_state["active_policy_memory_id"])
            self.assertEqual((mve04_state["policy_revision"], mve04_state["revision"], mve04_state["policy_id"]), (0, 0, None))
            self.assertEqual((mve04_state["last_trial"]["trial"], mve04_state["last_trial"]["chosen_option"], mve04_state["last_trial"]["policy_basis"], mve04_state["last_trial"]["verdict"], mve04_state["last_trial"]["policy_updated"]), (5, "alpha", "default_first", "retry", False))
            events = self._mve_events(store)
            self.assertEqual([e.type for e in events], POLICY_FLOW_TYPES)
            self.assertEqual(len(events), 48)
            policy_memories = [m for m in store.list_memories(process.id) if m.kind == mve04.MVE_POLICY_MEMORY_KIND]
            self.assertEqual(len(policy_memories), 1)
            self.assertEqual(policy_memories[0].status, "superseded")
            pcontent = json.loads(policy_memories[0].content)
            self.assertEqual((pcontent["policy_id"], pcontent["revision"], pcontent["preferred_option"], pcontent["options"]), (p1["policy_id"], 1, "beta", ["alpha", "beta"]))
            updated_event = next(e for e in events if e.type == POLICY_UPDATED)
            reset_event = next(e for e in events if e.type == POLICY_RESET)
            self.assertEqual(policy_memories[0].source_event_id, updated_event.id)
            self.assertEqual(policy_memories[0].id, reset["policy_memory_id"])
            self.assertEqual(updated_event.caused_by_event_id, p1["feedback_event_id"])
            self.assertEqual(reset_event.id, reset["reset_event_id"])
            self.assertEqual(reset_event.caused_by_event_id, updated_event.id)
            self.assertEqual(reset_event.payload["policy_memory_id"], p1["active_policy_memory_id"])
            providers = [m for m in store.list_memories(process.id) if m.kind == "mve.provider"]
            self.assertEqual(sorted((json.loads(m.content)["provider_id"], m.status) for m in providers), [("add", "active"), ("double_inc_v2", "active"), ("double_v1", "superseded")])
            self.assertEqual([(m.status, json.loads(m.content)["revision"]) for m in store.list_memories(process.id) if m.kind == "mve.self_model"], [("superseded", 1), ("active", 2)])
            self.assertEqual([json.loads(m.content)["verdict"] for m in store.list_memories(process.id) if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND], ["satisfied", "retry", "satisfied", "satisfied", "retry", "retry", "satisfied"])
            self.assertEqual((len(store.list_inputs(process.id)), len(store.list_memories(process.id))), (7, 20))
            self.assertEqual([e for e in events if e.type.startswith("mve.model.")], [])
            self.assertEqual([m for m in store.list_memories(process.id) if m.kind.startswith("mve.model")], [])
            self.assertEqual(store.list_pending_cognition_inputs(process.id, mve08.MVE08_RUN_ID), [])
            self.assertEqual(store.list_pending_cognition_inputs(process.id, mve04.MVE04_RUN_ID), [])
            recovery = self._recover(store, process.id)
            self.assertEqual((len(recovery.results), len(recovery.unprocessed_input_ids), len(recovery.chain_conflicts)), (7, 0, 0))
            runtimes = store.list_runtime_instances(process.id)
            self.assertEqual([r.run_id for r in runtimes], [ready1["run_id"], ready2["run_id"]])
            self.assertEqual([r.state for r in runtimes], ["stopped", "stopped"])
            self.assertEqual({r.process_id for r in runtimes}, {ready1["process_id"]})

    def test_ask_retries_transient_outbox_read_errors_without_duplicate_request(self) -> None:
        proc, _ready = self._start()
        original_read = mve06._read_json
        calls = {"outbox": 0}

        def flaky_read_json(path):
            if Path(path).parent == self.home / "control" / "outbox":
                calls["outbox"] += 1
                if calls["outbox"] <= 2:
                    raise mve06.MVE06Error("cannot read JSON: transient-outbox.json")
            return original_read(path)

        stdout = io.StringIO()
        with patch.object(mve06, "_read_json", flaky_read_json), redirect_stdout(stdout):
            code = g1_node.cmd_ask(self.home, a=3, b=4, expected_target=14, timeout=20)
        self.assertEqual(code, 0)
        self.assertEqual(calls["outbox"], 3)
        envelope = json.loads(stdout.getvalue())
        self.assertEqual(envelope["status"], "ok")
        self.assertEqual((envelope["result"]["value"], envelope["result"]["verdict"]), (14, "satisfied"))
        request_id = envelope["request_id"]
        self.assertEqual([p.name for p in (self.home / "control" / "inbox").glob("*.json")], [])
        self.assertEqual([p.name for p in (self.home / "control" / "outbox").glob("*.json")], [f"{request_id}.json"])
        self.assertEqual([p.name for p in (self.home / "control" / "processed").glob("*.json")], [f"{request_id}.json"])
        with self._open() as store:
            process = self._process(store)
            self.assertEqual(store.get_process_state(process.id).version, 4)
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            self.assertEqual([e.type for e in self._mve_events(store)], [INST, INST, SM] + TASK_TYPES)
            self.assertEqual(len([m for m in store.list_memories(process.id) if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND]), 1)
        self._stop(proc)

    def test_ask_timeout_with_unreadable_outbox_keeps_last_error_and_single_request(self) -> None:
        proc, _ready = self._start()
        original_read = mve06._read_json
        calls = {"outbox": 0}

        def unreadable_outbox(path):
            if Path(path).parent == self.home / "control" / "outbox":
                calls["outbox"] += 1
                message = "cannot read JSON: last.json" if calls["outbox"] >= 2 else "cannot read JSON: first.json"
                raise mve06.MVE06Error(message)
            return original_read(path)

        stdout, stderr = io.StringIO(), io.StringIO()
        with patch.object(mve06, "_read_json", unreadable_outbox), redirect_stdout(stdout), redirect_stderr(stderr):
            code = g1_node.main(["ask", "--home", str(self.home), "--a", "3", "--b", "4", "--expected", "14", "--timeout", "2.0"])
        self.assertNotEqual(code, 0)
        self.assertEqual(stdout.getvalue(), "")
        self.assertIn("last read error", stderr.getvalue())
        self.assertIn("cannot read JSON: last.json", stderr.getvalue())
        self.assertGreaterEqual(calls["outbox"], 2)
        with self._open() as store:
            process = self._process(store)
            self.assertEqual(store.get_process_state(process.id).version, 4)
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            self.assertEqual(len(self._mve_events(store)), 11)
            self.assertEqual(len([m for m in store.list_memories(process.id) if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND]), 1)
        self.assertEqual(len(list((self.home / "control" / "outbox").glob("*.json"))), 1)
        self.assertEqual(len(list((self.home / "control" / "processed").glob("*.json"))), 1)
        self.assertEqual(len(list((self.home / "control" / "inbox").glob("*.json"))), 0)
        self._stop(proc)

    def test_unknown_and_invalid_tasks_error_without_state_change(self) -> None:
        proc, _ready = self._start()
        baseline = self._status()
        self.assertEqual(baseline["state_version"], 3)
        unknown = self._send_raw({"request_id": "bad-unknown", "task": "no_such_task"})
        self.assertEqual(unknown["status"], "error")
        self.assertEqual(unknown["error"]["type"], "G1NodeError")
        self.assertIn("unknown task", unknown["error"]["message"])
        self.assertNotIn("result", unknown)
        invalid = self._send_raw({"request_id": "bad-missing", "task": "double_sum", "a": 3, "b": 4})
        self.assertEqual(invalid["status"], "error")
        self.assertIn("expected_target", invalid["error"]["message"])
        self.assertNotIn("result", invalid)
        only = self._send_raw({"request_id": "only-options", "options": ["alpha", "beta"], "target": "beta"})
        self.assertEqual((only["status"], only["error"]["type"]), ("error", "G1NodeError"))
        self.assertIn("not a semantic", only["error"]["message"])
        self.assertNotIn("result", only)
        mixed_policy = self._send_raw({"request_id": "mix-policy-compute", "task": "policy_choice", "options": ["alpha", "beta"], "target": "beta", "a": 3, "b": 4, "expected_target": 14})
        mixed_semantic = self._send_raw({"request_id": "mix-semantic-policy", "task": "semantic_choice", "prompt": mve05.DEFAULT_PROMPT, "options": ["alpha", "beta"], "target": "beta", "learn_policy": True})
        mixed_compute = self._send_raw({"request_id": "mix-compute-policy", "task": "double_sum", "a": 3, "b": 4, "expected_target": 14, "options": ["alpha", "beta"], "target": "beta"})
        reset_extra = self._send_raw({"request_id": "reset-extra", "task": "policy_reset", "options": ["alpha", "beta"], "target": "beta"})
        bad_policy = self._send_raw({"request_id": "bad-policy", "task": "policy_choice", "options": ["alpha", "beta"], "environment_target": "gamma", "learn_policy": True})
        semantic_no_prompt = self._send_raw({"request_id": "semantic-no-prompt", "task": "semantic_choice", "options": ["alpha", "beta"], "target": "beta"})
        self.assertEqual((semantic_no_prompt["status"], semantic_no_prompt["error"]["type"]), ("error", "G1NodeError"))
        self.assertIn("prompt", semantic_no_prompt["error"]["message"])
        for envelope in (mixed_policy, mixed_semantic, mixed_compute, reset_extra, bad_policy, semantic_no_prompt):
            self.assertEqual(envelope["status"], "error")
            self.assertNotIn("result", envelope)
        self.assertIsNone(proc.poll())
        after = self._status()
        self.assertEqual(after["state_version"], 3)
        self.assertEqual(after["mve09_revision"], 1)
        self.assertIsNone(after["mve04_revision"])
        self.assertIsNone(after["mve04"])
        self.assertEqual(after["provider_slots"], baseline["provider_slots"])
        self.assertEqual(after["pending"], 0)
        self.assertEqual(after["pending_inputs"], {"mve04": 0, "mve06": 0, "mve08": 0})
        with self._open() as store:
            process = self._process(store)
            self.assertEqual(len(store.list_inputs(process.id)), 0)
            self.assertEqual([e.type for e in self._mve_events(store)], [INST, INST, SM])
            self.assertEqual([m for m in store.list_memories(process.id)
                              if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND], [])
            self.assertEqual([m for m in store.list_memories(process.id) if m.kind == mve04.MVE_POLICY_MEMORY_KIND or m.kind.startswith("mve.model")], [])
            self.assertEqual([e for e in self._mve_events(store) if e.type.startswith(("mve.policy.", "mve.model."))], [])
        good = self._ask(3, 4, 14)
        self.assertEqual(good.returncode, 0, good.stderr)
        self.assertEqual(json.loads(good.stdout)["result"]["value"], 14)
        self.assertEqual(self._status()["state_version"], 4)
        self._stop(proc)

    def test_guard_and_missing_home_errors(self) -> None:
        tag = str(os.getpid()) + "-" + str(time.time_ns())
        blocked = [ROOT / f"g1-node-guard-{tag}", ROOT / "var" / f"g1-node-guard-{tag}"]
        for home in blocked:
            self.assertFalse(home.exists())
            for command in ("start", "ask", "status", "stop"):
                stderr = io.StringIO()
                with redirect_stderr(stderr):
                    code = g1_node.main([command, "--home", str(home)])
                self.assertNotEqual(code, 0)
                self.assertIn("must not be inside", stderr.getvalue())
                self.assertFalse(home.exists())
        missing = Path(self._tmp.name) / "not-started-home"
        for command, args in (("ask", ["--a", "3", "--b", "4", "--expected", "14"]),
                              ("status", []), ("stop", [])):
            stderr = io.StringIO()
            with redirect_stderr(stderr):
                code = g1_node.main([command, "--home", str(missing), *args])
            self.assertNotEqual(code, 0)
            self.assertTrue(stderr.getvalue().strip())
            self.assertFalse(missing.exists())


class G1NodeSemanticBranchTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db_path = Path(self._tmp.name) / "semantic.db"
        mve08.install_provider(self.db_path, "add", "add")
        mve08.install_provider(self.db_path, "transform", "double_v1")
        mve09.refresh_self_model(self.db_path, reason="initial")

    def test_compute_never_constructs_adapter_and_semantic_uses_lazy_fake(self) -> None:
        created: list = []

        class FakeDeepSeek:
            provider = "fake"
            model = "fake-model"

            def __init__(self) -> None:
                created.append(self); self.last_request = None

            def complete(self, request):
                self.last_request = request
                return ModelResponse(text='{"choice":"beta"}', metadata={
                    "provider": "fake", "model": "fake-model",
                    "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5},
                    "request_id": "fake-req", "latency_ms": 1.0})

        store = SQLiteStore(self.db_path).open_existing()
        try:
            facade = RuntimeFacade(store)
            process, mechanism = mve01._ensure_bootstrap(store, facade)
            with patch.object(mve05, "DeepSeekModelAdapter", FakeDeepSeek):
                computed = g1_node.process_request(store, facade, process, mechanism, {
                    "request_id": "compute-1", "task": "double_sum", "a": 3, "b": 4,
                    "expected_target": 14, "learn": True})
                self.assertEqual(computed["value"], 14)
                self.assertEqual(created, [])
                with self.assertRaises(g1_node.G1NodeError):
                    g1_node.process_request(store, facade, process, mechanism, {
                        "request_id": "only-options", "options": ["alpha", "beta"], "target": "beta"})
                self.assertEqual(created, [])
                semantic = g1_node.process_request(store, facade, process, mechanism, {
                    "request_id": "semantic-1", "prompt": mve05.DEFAULT_PROMPT,
                    "options": list(mve05.DEMO_OPTIONS), "target": "beta"})
                self.assertEqual(len(created), 1)
                self.assertIsNotNone(created[0].last_request)
                self.assertEqual(semantic["chosen_option"], "beta")
                self.assertEqual(semantic["policy_basis"], "model_adapter")
                self.assertEqual(semantic["verdict"], "satisfied")
                self.assertEqual(semantic["model"], "fake-model")
            state = store.get_process_state(process.id)
            self.assertEqual(state.state["mve06"]["last_task"]["request_id"], "semantic-1")
            self.assertEqual(state.state["mve06"]["last_task"]["chosen_option"], "beta")
            self.assertEqual(state.state["mve09"]["revision"], 1)
            self.assertEqual(len([m for m in store.list_memories(process.id) if m.kind == "mve.self_model"]), 1)
            self.assertEqual(len([m for m in store.list_memories(process.id) if m.kind == "mve.provider"]), 2)
            events = store.list_events(process.id)
            self.assertEqual(len([e for e in events if e.type.startswith("mve.model.")]), 2)
            self.assertEqual(len([e for e in events if e.type.startswith("mve.provider.")]), 2)
            self.assertEqual(len([e for e in events if e.type == SM]), 1)
            self.assertEqual(len([e for e in events if e.type == LA]), 0)
            self.assertEqual(len(store.list_inputs(process.id)), 2)
            self.assertEqual(store.list_pending_cognition_inputs(process.id, mve08.MVE08_RUN_ID), [])
        finally:
            store.close()

    def test_missing_provider_is_error_not_fake_value(self) -> None:
        path = Path(self._tmp.name) / "missing.db"
        mve08.install_provider(path, "add", "add")
        store = SQLiteStore(path).open_existing()
        try:
            facade = RuntimeFacade(store)
            process, mechanism = mve01._ensure_bootstrap(store, facade)
            with self.assertRaises(g1_node.G1NodeError):
                g1_node.process_request(store, facade, process, mechanism, {
                    "request_id": "missing-1", "task": "double_sum", "a": 3, "b": 4, "expected_target": 14})
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 1)
            self.assertNotIn("mve09", state.state)
            self.assertEqual([m for m in store.list_memories(process.id) if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND], [])
            self.assertEqual([e for e in store.list_events(process.id) if e.type in (D, A, O, F)], [])
        finally:
            store.close()

    def test_cli_mapping_preserves_semantic_compute_policy_and_reset(self) -> None:
        captured: list[dict] = []

        def fake_ask(home, **kwargs):
            captured.append({"home": home, **kwargs})
            return 0

        with patch.object(g1_node, "cmd_ask", fake_ask):
            self.assertEqual(g1_node.main(["ask", "--home", "H", "--prompt", "P", "--options", "alpha,beta", "--target", "beta"]), 0)
            self.assertEqual(g1_node.main(["ask", "--home", "H", "--a", "3", "--b", "4", "--expected", "15"]), 0)
            self.assertEqual(g1_node.main(["ask", "--home", "H", "--options", "alpha,beta", "--target", "beta", "--no-learn-policy"]), 0)
            self.assertEqual(g1_node.main(["ask", "--home", "H", "--reset-policy"]), 0)
            self.assertEqual(g1_node.main(["ask", "--home", "H", "--no-learn"]), 0)
        semantic, compute, policy, reset, no_learn = captured
        self.assertEqual((semantic["prompt"], semantic["options"], semantic["target"], semantic["learn_policy"], semantic["reset_policy"]), ("P", ["alpha", "beta"], "beta", True, False))
        self.assertEqual((semantic["a"], semantic["b"], semantic["expected_target"]), (None, None, None))
        self.assertEqual((compute["prompt"], compute["options"], compute["target"], compute["a"], compute["b"], compute["expected_target"], compute["learn"]), (None, None, None, 3, 4, 15, True))
        self.assertEqual((policy["prompt"], policy["options"], policy["target"], policy["learn_policy"], policy["reset_policy"], policy["learn"]), (None, ["alpha", "beta"], "beta", False, False, True))
        self.assertEqual((reset["reset_policy"], reset["prompt"], reset["options"], reset["target"], reset["learn_policy"]), (True, None, None, None, True))
        self.assertEqual((no_learn["learn"], no_learn["learn_policy"], no_learn["reset_policy"], no_learn["a"], no_learn["b"], no_learn["expected_target"]), (False, True, False, None, None, None))


if __name__ == "__main__":
    unittest.main()
