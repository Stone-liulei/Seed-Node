"""End-to-end self-checks for MVE-06: real subprocesses, local mock HTTP only."""

from __future__ import annotations

import ctypes
import hashlib
import io
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stderr
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from seednode import mve01, mve05, mve06
from seednode.storage import SQLiteStore

ROOT = Path(__file__).resolve().parent.parent
DUMMY_KEY = "dummy-mve06-local-test-key"
REQ = mve05.MVE_MODEL_REQUESTED
RESP = mve05.MVE_MODEL_RESPONDED
D = mve01.MVE_DECISION_RECORDED
A = mve01.MVE_ACTION_REQUESTED
O = mve01.MVE_OUTCOME_RECORDED
F = mve01.MVE_FEEDBACK_RECORDED


def _pid_alive(pid: int) -> bool:
    kernel32 = ctypes.windll.kernel32
    handle = kernel32.OpenProcess(0x1000, False, int(pid))
    if not handle:
        return False
    try:
        code = ctypes.c_ulong()
        return bool(kernel32.GetExitCodeProcess(handle, ctypes.byref(code)) and code.value == 259)
    finally:
        kernel32.CloseHandle(handle)


class _MockServer:
    def __init__(self, responses: list[str]) -> None:
        self.responses = list(responses)
        self.calls: list[dict] = []
        self.lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args) -> None:
                pass

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                with outer.lock:
                    outer.calls.append(body)
                    choice = outer.responses.pop(0) if outer.responses else "beta"
                content = json.dumps({"choice": choice}) if choice in ("alpha", "beta", "gamma") else "not valid json"
                payload = json.dumps({
                    "id": f"mock-req-{len(outer.calls)}",
                    "model": body.get("model", "mock-model"),
                    "choices": [{"message": {"content": content}}],
                    "usage": {"prompt_tokens": 9, "completion_tokens": 3, "total_tokens": 12},
                }).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self._server.server_port}/chat/completions"

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2)


class MVE06GuardAndNoNodeTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.home = Path(self._tmp.name) / "home"

    def test_guard_rejects_project_and_var_homes(self) -> None:
        tag = str(os.getpid()) + "-" + str(time.time_ns())
        homes = [ROOT / f"mve06-guard-{tag}", ROOT / "var" / f"mve06-guard-{tag}"]
        for home in homes:
            with self.subTest(home=str(home)):
                self.assertFalse(home.exists())
                for command in ("start", "ask", "status", "stop"):
                    stderr = io.StringIO()
                    with redirect_stderr(stderr):
                        code = mve06.main([command, "--home", str(home)])
                    self.assertNotEqual(code, 0)
                    self.assertIn("must not be inside", stderr.getvalue())
                    self.assertFalse(home.exists())

    def test_ask_without_node_writes_no_db_or_outbox(self) -> None:
        (self.home / "control" / "inbox").mkdir(parents=True)
        with self.assertRaises(mve06.MVE06Error):
            mve06.cmd_ask(self.home, timeout=0.3)
        self.assertFalse((self.home / "node.db").exists())
        self.assertFalse((self.home / "control" / "outbox").exists())
        self.assertEqual(len(list((self.home / "control" / "inbox").glob("*.json"))), 1)


class MVE06SubprocessTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.home = Path(self._tmp.name) / "home"
        self.key = Path(self._tmp.name) / "dummy.key"
        self.key.write_text(DUMMY_KEY, encoding="utf-8")
        self.env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}
        self.procs: list[subprocess.Popen] = []
        self.servers: list[_MockServer] = []
        self.pids: list[int] = []
        self.addCleanup(self._cleanup)

    def _cleanup(self) -> None:
        if (self.home / "control" / "ready.json").exists():
            try:
                self._run("stop", "--timeout", "5", timeout=10)
            except Exception:
                pass
        for pid in self.pids:
            if _pid_alive(pid):
                try:
                    subprocess.run(["taskkill", "/PID", str(pid), "/T", "/F"],
                                   capture_output=True, timeout=10)
                except Exception:
                    pass
        for proc in self.procs:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
            for stream in (proc.stdout, proc.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except Exception:
                        pass
        for server in self.servers:
            server.close()
        self._tmp.cleanup()

    def _server(self, responses: list[str]) -> _MockServer:
        server = _MockServer(responses)
        self.servers.append(server)
        return server

    def _run(self, *args: str, timeout: float = 30.0) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-m", "seednode.mve06", *args, "--home", str(self.home)],
            cwd=str(ROOT), env=self.env, capture_output=True, text=True, timeout=timeout,
        )

    def _start(self, server: _MockServer) -> subprocess.Popen[str]:
        proc = subprocess.Popen(
            [sys.executable, "-m", "seednode.mve06", "start", "--home", str(self.home),
             "--endpoint", server.url, "--model", "mock-model", "--key-file", str(self.key)],
            cwd=str(ROOT), env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True,
        )
        self.procs.append(proc)
        ready = self._wait_json(self.home / "control" / "ready.json", proc=proc)
        self.assertGreater(ready["pid"], 0)
        self.assertTrue(_pid_alive(ready["pid"]))
        self.pids.append(ready["pid"])
        self.assertEqual(ready["model"], "mock-model")
        return proc

    def _wait_json(self, path: Path, *, proc: subprocess.Popen | None = None,
                   run_id: str | None = None, timeout: float = 12.0) -> dict:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if proc is not None and proc.poll() is not None:
                out, err = proc.communicate(timeout=5)
                self.fail(f"node exited early ({proc.returncode}): {out} {err}")
            if path.exists():
                try:
                    value = json.loads(path.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    time.sleep(0.05)
                    continue
                if run_id is None or value.get("run_id") == run_id:
                    return value
            time.sleep(0.05)
        self.fail(f"timed out waiting for {path}")

    def _ask(self, *extra: str, timeout: float = 30.0) -> subprocess.CompletedProcess[str]:
        return self._run("ask", *extra, timeout=timeout)

    def _stop(self, proc: subprocess.Popen[str], timeout: float = 15.0) -> tuple[str, str]:
        result = self._run("stop", "--timeout", str(timeout), timeout=timeout + 10)
        self.assertEqual(result.returncode, 0, result.stderr)
        out, err = proc.communicate(timeout=timeout + 5)
        self.assertEqual(proc.returncode, 0, err)
        return out, err

    def _open(self) -> SQLiteStore:
        return SQLiteStore(self.home / "node.db").open_existing()

    def _process(self, store: SQLiteStore):
        processes = [p for p in store.list_processes() if p.name == mve01.MVE_PROCESS_NAME]
        self.assertEqual(len(processes), 1)
        return processes[0]

    def _mve_events(self, store: SQLiteStore) -> list:
        return [e for e in store.list_events(self._process(store).id)
                if e.type.startswith("mve.")]

    def _assert_no_key(self, *texts: str) -> None:
        self.assertNotIn(DUMMY_KEY, "\n".join(texts))
        self.assertNotIn(DUMMY_KEY.encode(), (self.home / "node.db").read_bytes())
        for directory in ("inbox", "outbox", "processed"):
            for path in (self.home / "control" / directory).glob("*.json"):
                self.assertNotIn(DUMMY_KEY, path.read_text(encoding="utf-8"))

    def test_subprocess_restart_persists_history_and_lock_rejects_second_start(self) -> None:
        server = self._server(["beta", "beta"])
        proc1 = self._start(server)
        ready1 = json.loads((self.home / "control" / "ready.json").read_text(encoding="utf-8"))
        second = self._run("start", "--endpoint", server.url, "--model", "mock-model",
                           "--key-file", str(self.key), timeout=10)
        self.assertNotEqual(second.returncode, 0)
        self.assertIn("lock", second.stderr.lower())
        self.assertIsNone(proc1.poll())
        self.assertTrue(_pid_alive(ready1["pid"]))
        self.assertEqual(json.loads((self.home / "control" / "ready.json").read_text(encoding="utf-8"))["run_id"], ready1["run_id"])

        first = self._ask("--timeout", "15")
        self.assertEqual(first.returncode, 0, first.stderr)
        first_json = json.loads(first.stdout)
        self.assertEqual(first_json["status"], "ok")
        self.assertEqual(first_json["result"]["chosen_option"], "beta")
        self.assertEqual(first_json["result"]["policy_basis"], "model_adapter")
        self.assertEqual(first_json["result"]["verdict"], "satisfied")
        self.assertEqual(first_json["result"]["state_version"], 1)
        self.assertEqual(len(server.calls), 1)
        self.assertEqual(server.calls[0]["model"], "mock-model")
        self.assertEqual(server.calls[0]["temperature"], 0.0)
        self.assertEqual(proc1.poll(), None)

        running = self._run("status")
        self.assertEqual(running.returncode, 0, running.stderr)
        status1 = json.loads(running.stdout)
        self.assertTrue(status1["running"])
        self.assertEqual(status1["runtime"]["run_id"], ready1["run_id"])
        self.assertEqual(status1["runtime"]["pid"], ready1["pid"])
        self.assertTrue(_pid_alive(status1["runtime"]["pid"]))
        self.assertEqual(status1["runtime"]["state"], "running")
        self.assertEqual(status1["process_id"], ready1["process_id"])
        self.assertEqual(status1["state_version"], 1)
        self.assertEqual(status1["successful_tasks"], 1)
        self.assertEqual(status1["last_task"]["chosen_option"], "beta")
        self.assertEqual(status1["queues"]["inbox"], 0)
        self.assertGreaterEqual(status1["queues"]["processed"], 1)

        out1, err1 = self._stop(proc1)
        stopped1 = json.loads((self.home / "control" / "stopped.json").read_text(encoding="utf-8"))
        self.assertEqual(stopped1["run_id"], ready1["run_id"])
        self.assertEqual(stopped1["stop_reason"], "normal_exit")
        self.assertNotIn(DUMMY_KEY, out1 + err1)
        self.assertNotIn(DUMMY_KEY, first.stdout + first.stderr + running.stdout + running.stderr)

        before_status_hash = hashlib.sha256((self.home / "node.db").read_bytes()).hexdigest()
        stopped_status = self._run("status")
        self.assertEqual(stopped_status.returncode, 0, stopped_status.stderr)
        status_stopped = json.loads(stopped_status.stdout)
        self.assertFalse(status_stopped["running"])
        self.assertEqual(status_stopped["runtime"]["state"], "stopped")
        self.assertEqual(status_stopped["runtime"]["stop_reason"], "normal_exit")
        self.assertEqual(status_stopped["state_version"], 1)
        self.assertEqual(hashlib.sha256((self.home / "node.db").read_bytes()).hexdigest(), before_status_hash)

        proc2 = self._start(server)
        ready2 = json.loads((self.home / "control" / "ready.json").read_text(encoding="utf-8"))
        self.assertNotEqual(ready2["run_id"], ready1["run_id"])
        self.assertNotEqual(ready2["pid"], ready1["pid"])
        self.assertTrue(_pid_alive(ready2["pid"]))
        self.assertEqual(ready2["process_id"], ready1["process_id"])
        with self._open() as store:
            process = self._process(store)
            runtimes = store.list_runtime_instances(process.id)
            self.assertEqual(len(runtimes), 2)
            self.assertEqual(runtimes[0].run_id, ready1["run_id"])
            self.assertEqual(runtimes[0].state, "stopped")
            self.assertEqual(runtimes[1].run_id, ready2["run_id"])
            self.assertEqual(runtimes[1].state, "running")
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            self.assertEqual(store.get_process_state(process.id).version, 1)

        second_task = self._ask("--timeout", "15")
        self.assertEqual(second_task.returncode, 0, second_task.stderr)
        second_json = json.loads(second_task.stdout)
        self.assertEqual(second_json["result"]["chosen_option"], "beta")
        self.assertEqual(second_json["result"]["state_version"], 2)
        self.assertEqual(len(server.calls), 2)
        self.assertIsNone(proc2.poll())
        self._stop(proc2)

        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 2)
            self.assertEqual(state.state["mve06"]["successful_tasks"], 2)
            self.assertEqual(state.state["mve06"]["last_task"]["chosen_option"], "beta")
            self.assertEqual(len(store.list_inputs(process.id)), 2)
            self.assertEqual([e.type for e in self._mve_events(store)],
                             [REQ, RESP, D, A, O, F, REQ, RESP, D, A, O, F])
            feedback = [m for m in store.list_memories(process.id) if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND]
            self.assertEqual(len(feedback), 2)
            runtimes = store.list_runtime_instances(process.id)
            self.assertEqual([r.state for r in runtimes], ["stopped", "stopped"])
            self.assertEqual(len({r.process_id for r in runtimes}), 1)
            self.assertEqual(runtimes[0].process_id, process.id)
        db_hash = hashlib.sha256((self.home / "node.db").read_bytes()).hexdigest()
        after_status = self._run("status")
        self.assertEqual(json.loads(after_status.stdout)["state_version"], 2)
        self.assertEqual(hashlib.sha256((self.home / "node.db").read_bytes()).hexdigest(), db_hash)
        self._assert_no_key(out1, err1, first.stdout, first.stderr, running.stdout,
                            running.stderr, stopped_status.stdout, second_task.stdout,
                            second_task.stderr, after_status.stdout, after_status.stderr)

    def test_invalid_model_output_errors_without_fake_action_then_next_task_succeeds(self) -> None:
        server = self._server(["invalid", "beta"])
        proc = self._start(server)
        failed = self._ask("--timeout", "15")
        self.assertNotEqual(failed.returncode, 0)
        failure = json.loads(failed.stdout)
        self.assertEqual(failure["status"], "error")
        self.assertEqual(failure["error"]["type"], "MVE05Error")
        self.assertIn("invalid model output", failure["error"]["message"])
        self.assertEqual(len(server.calls), 1)
        self.assertIsNone(proc.poll())

        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 0)
            self.assertNotIn("mve06", state.state)
            self.assertEqual(len(store.list_inputs(process.id)), 1)
            events = self._mve_events(store)
            self.assertEqual([e.type for e in events], [REQ, RESP])
            self.assertEqual(events[1].payload["status"], "invalid_output")
            self.assertEqual(events[1].caused_by_event_id, events[0].id)
            self.assertEqual([e for e in events if e.type in (D, A, O, F)], [])
            self.assertEqual(
                [m for m in store.list_memories(process.id)
                 if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND], [],
            )

        status = self._run("status")
        status_json = json.loads(status.stdout)
        self.assertTrue(status_json["running"])
        self.assertEqual(status_json["state_version"], 0)
        self.assertIsNone(status_json["last_task"])

        succeeded = self._ask("--timeout", "15")
        self.assertEqual(succeeded.returncode, 0, succeeded.stderr)
        success = json.loads(succeeded.stdout)
        self.assertEqual(success["status"], "ok")
        self.assertEqual(success["result"]["chosen_option"], "beta")
        self.assertEqual(success["result"]["state_version"], 1)
        self.assertEqual(len(server.calls), 2)
        self.assertIsNone(proc.poll())
        with self._open() as store:
            process = self._process(store)
            state = store.get_process_state(process.id)
            self.assertEqual(state.version, 1)
            self.assertEqual(state.state["mve06"]["successful_tasks"], 1)
            self.assertEqual(len(store.list_inputs(process.id)), 2)
            self.assertEqual([e.type for e in self._mve_events(store)],
                             [REQ, RESP, REQ, RESP, D, A, O, F])
            self.assertEqual(len([e for e in self._mve_events(store) if e.type == D]), 1)
            self.assertEqual(len([e for e in self._mve_events(store) if e.type == F]), 1)
            feedback = [m for m in store.list_memories(process.id) if m.kind == mve01.MVE_FEEDBACK_MEMORY_KIND]
            self.assertEqual(len(feedback), 1)
        out, err = self._stop(proc)
        self.assertNotIn(DUMMY_KEY, failed.stdout + failed.stderr + succeeded.stdout + succeeded.stderr + status.stdout + out + err)
        self._assert_no_key(failed.stdout, failed.stderr, succeeded.stdout, succeeded.stderr, status.stdout, out, err)


if __name__ == "__main__":
    unittest.main()
