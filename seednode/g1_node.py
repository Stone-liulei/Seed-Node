"""Seed Node G1 unified entry: process, queues, learning compute, policy, semantic model.

Reuses MVE-06 lifecycle/queue/runtime helpers, MVE-05/06 semantic choice path,
and MVE-04 policy plus MVE-07/08/09/10 add+transform learning.  The model
adapter is created lazily only for an explicitly submitted semantic task; the
compute and policy paths never construct an adapter or read a key.
"""

from __future__ import annotations

import argparse, json, os, sqlite3, sys, time, uuid
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Final

from . import mve01, mve04, mve05, mve06, mve07, mve08, mve09
from .cognition import CognitionContractError
from .cognition_service import CognitionServiceError
from .runtime import RuntimeFacade
from .storage import SQLiteStore, StorageError


DEFAULT_TIMEOUT: Final[float] = mve06.DEFAULT_TIMEOUT
ASK_POLL: Final[float] = mve06.ASK_POLL
LOOP_INTERVAL: Final[float] = mve06.LOOP_INTERVAL
COMPUTE_TASK: Final[str] = "double_sum"
POLICY_CHOICE_TASK: Final[str] = "policy_choice"
POLICY_RESET_TASK: Final[str] = "policy_reset"
SEMANTIC_TASK: Final[str] = "semantic_choice"
COMPUTE_KEYS = ("a", "b", "expected_target", "expected", "learn")
POLICY_KEYS = ("options", "environment_target", "target", "learn_policy")
SEMANTIC_KEYS = ("prompt",)
KNOWN_TASKS = (COMPUTE_TASK, POLICY_CHOICE_TASK, POLICY_RESET_TASK, SEMANTIC_TASK)


class G1NodeError(mve01.MVE01Error):
    """Raised for invalid homes, requests, queue files, or node lifecycle."""


def process_request(store: SQLiteStore, facade: RuntimeFacade, process: Any,
                    mechanism: Any, task: Mapping[str, Any], *,
                    adapter: Any = None) -> dict[str, Any]:
    """Dispatch one inbox request by explicit task kind; invalid/mixed requests write nothing."""

    if not isinstance(task, Mapping): raise G1NodeError("task request must be a JSON object")
    task_name = task.get("task")
    if task_name is not None and task_name not in KNOWN_TASKS:
        raise G1NodeError("unknown task; expected double_sum, policy_choice, policy_reset, semantic_choice or prompt")
    prompt_present = "prompt" in task
    compute_present = any(key in task for key in COMPUTE_KEYS)
    compute_mode = task_name == COMPUTE_TASK or (task_name is None and compute_present)
    semantic_mode = task_name == SEMANTIC_TASK or (task_name is None and prompt_present)
    if task_name == POLICY_RESET_TASK:
        if set(task) - {"request_id", "task", "submitted_at"}:
            raise G1NodeError("policy_reset request accepts no options, target, prompt, compute or policy fields")
        return mve04.reset_policy(store.database)
    if semantic_mode:
        if compute_present or "environment_target" in task or "learn_policy" in task:
            raise G1NodeError("task cannot mix semantic with compute or policy fields")
        if not isinstance(task.get("prompt"), str) or not task["prompt"].strip():
            raise G1NodeError("semantic task requires a non-empty prompt")
        actual_adapter = adapter if adapter is not None else mve05.DeepSeekModelAdapter()
        return mve06.process_task(store, facade, process, mechanism, task, adapter=actual_adapter)
    if task_name == POLICY_CHOICE_TASK:
        if prompt_present or compute_present:
            raise G1NodeError("task cannot mix policy_choice with compute or semantic fields")
        options = task.get("options")
        target = task.get("environment_target", task.get("target"))
        learn_policy = task.get("learn_policy", True)
        if not isinstance(learn_policy, bool):
            raise G1NodeError("learn_policy must be a boolean")
        return mve04.run_trial(store.database, options=options, environment_target=target,
                               learn_policy=learn_policy)
    if compute_mode:
        if prompt_present or any(key in task for key in POLICY_KEYS):
            raise G1NodeError("task cannot mix compute with semantic or policy fields")
        a, b = task.get("a"), task.get("b")
        expected = task.get("expected_target", task.get("expected"))
        learn = task.get("learn", True)
        if not all(mve07._is_int(v) for v in (a, b, expected)):
            raise G1NodeError("compute task requires integer a, b and expected_target")
        if not isinstance(learn, bool): raise G1NodeError("learn must be a boolean")
        result = mve09.run_task(store.database, a=a, b=b, expected_target=expected, learn=learn)
        if result.get("status") != "ok":
            raise G1NodeError(f"compute task did not complete: {result.get('status')}")
        return result
    if task_name is None and any(key in task for key in ("options", "target", "learn_policy")):
        raise G1NodeError("options/target alone are not a semantic task; use task='policy_choice' or include prompt")
    raise G1NodeError("unknown task; expected double_sum, policy_choice, policy_reset, semantic_choice or prompt")


_process = process_request


def _handle_inbox(store: SQLiteStore, facade: RuntimeFacade, process: Any,
                  mechanism: Any, control: Path) -> None:
    files = sorted(path for path in (control / "inbox").glob("*.json") if path.is_file())
    if not files: return
    source = files[0]
    request_id = source.stem
    outbox = control / "outbox" / source.name
    processed = control / "processed" / source.name
    moved = False
    try:
        if outbox.exists():
            os.replace(source, processed); return
        task = mve06._read_json(source)
        if not isinstance(task, Mapping) or task.get("request_id") != request_id:
            raise G1NodeError("task request_id does not match inbox filename")
        result = process_request(store, facade, process, mechanism, task)
        os.replace(source, processed); moved = True
        mve06._atomic_json(outbox, {"request_id": request_id, "status": "ok", "result": result})
    except Exception as exc:
        message = str(exc) if isinstance(exc, mve01.MVE01Error) else "task processing failed"
        if not moved:
            try: os.replace(source, processed)
            except OSError: pass
        try:
            mve06._atomic_json(outbox, {"request_id": request_id, "status": "error",
                                        "error": {"type": type(exc).__name__, "message": message}})
        except Exception:
            pass


def start_node(home: str | os.PathLike[str]) -> int:
    """Foreground node: lock -> DB/base init -> runtime -> ready -> heartbeat/inbox/stop."""

    home = mve06._guard_home(home)
    home.mkdir(parents=True, exist_ok=True)
    control = home / "control"
    lock = mve06.RuntimeFileLock(home / "node.lock")
    try:
        lock.acquire()
    except (mve06.RuntimeLockError, OSError):
        raise G1NodeError(f"node already running or runtime lock unavailable: {home}") from None
    store: SQLiteStore | None = None
    runtime = None
    normal_exit = False
    exit_code = 1
    try:
        for name in ("inbox", "outbox", "processed"):
            (control / name).mkdir(parents=True, exist_ok=True)
        for name in ("ready.json", "stopped.json", "stop"):
            (control / name).unlink(missing_ok=True)
        db_path = mve01._guard_db_path(home / "node.db")
        probe = SQLiteStore(db_path)
        try:
            if db_path.exists() and db_path.stat().st_size > 0: probe.open_existing()
            else: probe.initialize()
            probe_facade = RuntimeFacade(probe)
            probe_process, _probe_mechanism = mve01._ensure_bootstrap(probe, probe_facade)
            probe_state = probe.get_process_state(probe_process.id)
            needs_base = probe_state is None or mve08.MVE08_STATE_KEY not in probe_state.state
        finally:
            probe.close()
        if needs_base:
            mve08.install_provider(db_path, "add", "add")
            mve08.install_provider(db_path, "transform", "double_v1")
            mve09.refresh_self_model(db_path, reason="initial")
        store = SQLiteStore(db_path).open_existing()
        facade = RuntimeFacade(store)
        process, mechanism = mve01._ensure_bootstrap(store, facade)
        runtime = store.start_runtime_instance(process.id, os.getpid())
        mve06._atomic_json(control / "ready.json", {
            "home": str(home), "run_id": runtime.run_id, "process_id": process.id,
            "pid": runtime.pid, "started_at": mve06._iso(runtime.started_at),
        })
        print(f"g1_node ready: run_id={runtime.run_id} pid={runtime.pid}", flush=True)
        while True:
            store.update_runtime_heartbeat(runtime.run_id, datetime.now(timezone.utc))
            if (control / "stop").exists():
                normal_exit = True; break
            _handle_inbox(store, facade, process, mechanism, control)
            time.sleep(LOOP_INTERVAL)
    except KeyboardInterrupt:
        normal_exit = True
    except Exception as exc:
        print(f"g1_node failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        exit_code = 1
    finally:
        if normal_exit and runtime is not None and store is not None:
            try:
                finished = store.finish_runtime_instance(runtime.run_id, "stopped", "normal_exit")
                store.close(); store = None
                lock.release()
                mve06._atomic_json(control / "stopped.json", {
                    "home": str(home), "run_id": finished.run_id, "process_id": finished.process_id,
                    "pid": finished.pid, "stopped_at": mve06._iso(finished.stopped_at),
                    "stop_reason": finished.stop_reason, "state": finished.state,
                })
                (control / "ready.json").unlink(missing_ok=True)
                exit_code = 0
            except Exception as exc:
                print(f"g1_node shutdown failed: {type(exc).__name__}: {exc}", file=sys.stderr)
                exit_code = 1
        if store is not None:
            try: store.close()
            except Exception: pass
        try: lock.release()
        except Exception: pass
    return exit_code


def cmd_ask(home: str | os.PathLike[str], *, a: int | None = None, b: int | None = None,
            expected_target: int | None = None, learn: bool = True, prompt: str | None = None,
            options: Sequence[str] | str | None = None, target: str | None = None,
            learn_policy: bool = True, reset_policy: bool = False,
            timeout: float = DEFAULT_TIMEOUT) -> int:
    """Write one compute, policy, reset or semantic request; never touches DB/model.

    `--options/--target` without `--prompt` select policy_choice, not semantic.
    """

    home = mve06._guard_home(home)
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
        raise G1NodeError("timeout must be positive")
    compute_args = a is not None or b is not None or expected_target is not None or learn is not True
    semantic_args = prompt is not None
    policy_args = options is not None or target is not None or learn_policy is not True
    request_id = uuid.uuid4().hex
    now = datetime.now(timezone.utc).isoformat()
    if reset_policy:
        if semantic_args or compute_args or policy_args:
            raise G1NodeError("cannot mix --reset-policy with compute, semantic or policy options")
        request = {"request_id": request_id, "task": POLICY_RESET_TASK, "submitted_at": now}
    elif semantic_args:
        if compute_args or learn_policy is not True:
            raise G1NodeError("cannot mix semantic ask with compute or policy options")
        prompt = mve05.DEFAULT_PROMPT if prompt is None else prompt
        options = list(mve05.DEMO_OPTIONS) if options is None else options
        if isinstance(options, str): options = [part.strip() for part in options.split(",")]
        target = mve05.DEMO_TARGET if target is None else target
        normalized, target = mve05._validate_inputs(prompt, options, target)
        request = {"request_id": request_id, "prompt": prompt, "options": normalized,
                   "target": target, "submitted_at": now}
    elif compute_args or not policy_args:
        if policy_args: raise G1NodeError("cannot mix compute ask with policy options")
        a = 3 if a is None else a; b = 4 if b is None else b
        expected_target = 14 if expected_target is None else expected_target
        if not all(mve07._is_int(v) for v in (a, b, expected_target)):
            raise G1NodeError("compute ask requires integer --a, --b and --expected")
        if not isinstance(learn, bool): raise G1NodeError("learn must be a boolean")
        request = {"request_id": request_id, "task": COMPUTE_TASK, "a": a, "b": b,
                   "expected_target": expected_target, "learn": learn, "submitted_at": now}
    else:
        if options is None or target is None:
            raise G1NodeError("policy ask requires --options and --target")
        if isinstance(options, str): options = [part.strip() for part in options.split(",")]
        if not isinstance(learn_policy, bool): raise G1NodeError("learn_policy must be a boolean")
        try:
            normalized, target = mve01._validate_choice(options, target)
        except mve01.MVE01Error as exc:
            raise G1NodeError(f"invalid policy ask: {exc}") from exc
        request = {"request_id": request_id, "task": POLICY_CHOICE_TASK, "options": normalized,
                   "environment_target": target, "learn_policy": learn_policy, "submitted_at": now}
    control = home / "control"
    if not (control / "inbox").is_dir() or not (control / "ready.json").exists():
        raise G1NodeError("node is not running")
    mve06._atomic_json(control / "inbox" / f"{request_id}.json", request)
    outbox = control / "outbox" / f"{request_id}.json"
    deadline = time.monotonic() + float(timeout)
    last_read_error: mve06.MVE06Error | None = None
    while time.monotonic() < deadline:
        if outbox.exists():
            try:
                data = mve06._read_json(outbox)
            except mve06.MVE06Error as exc:
                # The outbox may be briefly unreadable on Windows while/after it
                # appears.  Retry the same result file; never resubmit the request.
                last_read_error = exc
                time.sleep(ASK_POLL)
                continue
            print(json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True))
            return 0 if isinstance(data, Mapping) and data.get("status") == "ok" else 1
        time.sleep(ASK_POLL)
    if last_read_error is not None:
        raise G1NodeError(f"ask timed out waiting for node response; last read error: {last_read_error}") from last_read_error
    raise G1NodeError("ask timed out waiting for node response")


def cmd_status(home: str | os.PathLike[str]) -> int:
    """Read-only view of runtime, learning/self-model, provider slots and queues."""

    home = mve06._guard_home(home)
    control = home / "control"
    db_path = home / "node.db"
    if not db_path.exists(): raise G1NodeError("node is not initialized; start the node first")
    def count(name: str) -> int:
        directory = control / name
        return sum(1 for p in directory.glob("*.json") if p.is_file()) if directory.is_dir() else 0
    queues = {"inbox": count("inbox"), "outbox": count("outbox"), "processed": count("processed")}
    result: dict[str, Any] = {
        "home": str(home), "db_exists": True, "running": False, "run_id": None, "process_id": None,
        "runtime": None, "state_version": None, "provider_slots": {}, "provider_slots_repr": {},
        "mve09_revision": None, "mve09_last_learning": None, "mve09": None,
        "mve06_last_task": None, "mve06_successful_tasks": 0, "mve06": None,
        "mve04_revision": None, "mve04_active_policy_memory_id": None,
        "mve04_last_policy": None, "mve04_last_trial": None, "mve04": None,
        "last_task": None, "mve08_last_task": None, "pending": queues["inbox"],
        "pending_inputs": {"mve08": 0, "mve06": 0, "mve04": 0}, "queues": queues,
        "ready": (control / "ready.json").exists(), "stopped": (control / "stopped.json").exists(),
    }
    store = SQLiteStore(db_path).open_existing()
    try:
        processes = [p for p in store.list_processes() if p.name == mve01.MVE_PROCESS_NAME]
        if not processes: raise G1NodeError("process 'mve-01' is missing")
        process = processes[0]
        result["process_id"] = process.id
        runtimes = store.list_runtime_instances(process.id)
        if runtimes:
            runtime = runtimes[-1]
            result["runtime"] = mve06._runtime_view(runtime)
            result["run_id"] = runtime.run_id
            result["running"] = runtime.state in ("running", "stopping")
        state = store.get_process_state(process.id)
        if state is not None:
            result["state_version"] = state.version
            active = mve08._active_providers(store, process.id, state)
            slots = {slot: {"provider_id": info["provider_id"], "version": info["version"],
                            "handler": info["handler"], "memory_id": info["memory"].id,
                            "manifest_hash": info["manifest_hash"]}
                     for slot, info in active.items() if slot in mve08.PROVIDER_SLOTS}
            result["provider_slots"] = slots
            result["provider_slots_repr"] = {
                slot: f"{info['provider_id']}@v{info['version']}:{info['memory'].id}"
                for slot, info in active.items()
            }
            mve09_state = state.state.get(mve09.MVE09_STATE_KEY)
            if isinstance(mve09_state, Mapping):
                result["mve09_revision"] = mve09_state.get("revision")
                result["mve09_last_learning"] = mve09_state.get("last_learning")
                result["mve09"] = {"revision": mve09_state.get("revision"),
                                   "last_learning": mve09_state.get("last_learning")}
            mve06_state = state.state.get(mve06.MVE06_STATE_KEY)
            if isinstance(mve06_state, Mapping):
                result["mve06_last_task"] = mve06_state.get("last_task")
                result["mve06_successful_tasks"] = mve06_state.get("successful_tasks", 0)
                result["mve06"] = {"last_task": mve06_state.get("last_task"),
                                   "successful_tasks": mve06_state.get("successful_tasks", 0)}
                result["last_task"] = mve06_state.get("last_task")
            mve08_state = state.state.get(mve08.MVE08_STATE_KEY)
            if isinstance(mve08_state, Mapping): result["mve08_last_task"] = mve08_state.get("last_task")
            mve04_state = state.state.get(mve04.MVE04_STATE_KEY)
            if isinstance(mve04_state, Mapping):
                active_id = mve04_state.get("active_policy_memory_id")
                active_policy = None
                if isinstance(active_id, str):
                    memory = store.get_memory(active_id)
                    if memory is not None:
                        try: content = json.loads(memory.content)
                        except (TypeError, ValueError): content = None
                        if isinstance(content, Mapping):
                            active_policy = {
                                "memory_id": active_id, "policy_id": content.get("policy_id"),
                                "revision": content.get("revision"),
                                "preferred_option": content.get("preferred_option"),
                                "options": content.get("options"),
                            }
                revision = mve04_state.get("policy_revision", mve04_state.get("revision"))
                last_trial = mve04_state.get("last_trial")
                result["mve04_revision"] = revision
                result["mve04_active_policy_memory_id"] = active_id
                result["mve04_last_policy"] = last_trial
                result["mve04_last_trial"] = last_trial
                result["mve04"] = {
                    "revision": revision, "policy_id": mve04_state.get("policy_id"),
                    "active_policy_memory_id": active_id, "active_policy": active_policy,
                    "last_trial": last_trial, "last_policy_reset": mve04_state.get("last_policy_reset"),
                }
            result["pending_inputs"] = {
                "mve08": len(store.list_pending_cognition_inputs(process.id, mve08.MVE08_RUN_ID)),
                "mve06": len(store.list_pending_cognition_inputs(process.id, mve06.MVE06_RUN_ID)),
                "mve04": len(store.list_pending_cognition_inputs(process.id, mve04.MVE04_RUN_ID)),
            }
    finally:
        store.close()
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


def cmd_stop(home: str | os.PathLike[str], *, timeout: float = DEFAULT_TIMEOUT) -> int:
    """Write control/stop and wait for stopped.json for the ready run_id."""

    home = mve06._guard_home(home)
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
        raise G1NodeError("timeout must be positive")
    control = home / "control"
    ready_path = control / "ready.json"
    if not ready_path.exists(): raise G1NodeError("node is not running")
    ready = mve06._read_json(ready_path)
    run_id = ready.get("run_id") if isinstance(ready, Mapping) else None
    if not isinstance(run_id, str) or not run_id: raise G1NodeError("ready.json has no run_id")
    mve06._atomic_json(control / "stop", {"run_id": run_id, "requested_at": datetime.now(timezone.utc).isoformat()})
    stopped_path = control / "stopped.json"
    deadline = time.monotonic() + float(timeout)
    while time.monotonic() < deadline:
        if stopped_path.exists():
            try: stopped = mve06._read_json(stopped_path)
            except mve06.MVE06Error: stopped = None
            if isinstance(stopped, Mapping) and stopped.get("run_id") == run_id:
                print(json.dumps({"stopped": True, "home": str(home), "run_id": run_id,
                                  "state": "stopped"}, ensure_ascii=False, indent=2, sort_keys=True))
                return 0
        time.sleep(ASK_POLL)
    raise G1NodeError("stop timed out waiting for node exit")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m seednode.g1_node",
                                     description="Seed Node G1 unified node entry")
    sub = parser.add_subparsers(dest="command", required=True)
    def add_home(p: argparse.ArgumentParser) -> None:
        p.add_argument("--home", required=True, help="explicit external node home")
    start = sub.add_parser("start", help="foreground node loop")
    add_home(start)
    ask = sub.add_parser("ask", help="submit compute, policy, reset or semantic task")
    add_home(ask)
    ask.add_argument("--a", type=int, default=None)
    ask.add_argument("--b", type=int, default=None)
    ask.add_argument("--expected", type=int, default=None)
    ask.add_argument("--no-learn", action="store_true")
    ask.add_argument("--prompt", default=None)
    ask.add_argument("--options", default=None)
    ask.add_argument("--target", default=None)
    ask.add_argument("--no-learn-policy", action="store_true",
                     help="policy_choice: do not persist a learned policy")
    ask.add_argument("--reset-policy", action="store_true",
                     help="reset active policy via mve04.reset_policy")
    ask.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT)
    status = sub.add_parser("status", help="read-only node status")
    add_home(status)
    stop = sub.add_parser("stop", help="request graceful stop and wait")
    add_home(stop)
    stop.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        if args.command == "start":
            return start_node(args.home)
        if args.command == "ask":
            options = [part.strip() for part in args.options.split(",")] if args.options is not None else None
            return cmd_ask(args.home, a=args.a, b=args.b, expected_target=args.expected,
                           learn=not args.no_learn, prompt=args.prompt, options=options,
                           target=args.target, learn_policy=not args.no_learn_policy,
                           reset_policy=args.reset_policy, timeout=args.timeout)
        if args.command == "status":
            return cmd_status(args.home)
        if args.command == "stop":
            return cmd_stop(args.home, timeout=args.timeout)
        raise G1NodeError("unknown command")
    except (mve01.MVE01Error, StorageError, CognitionServiceError,
            CognitionContractError, mve06.RuntimeLockError, OSError,
            sqlite3.Error) as exc:
        print(f"g1_node {args.command} failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
