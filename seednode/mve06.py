"""MVE-06 minimal foreground node: file inbox/outbox + start/ask/status/stop.

It holds the existing runtime lock, records RuntimeInstances and reuses MVE-01
helpers plus the MVE-05 DeepSeek adapter. No runtime.run(), worker or schema.
"""

from __future__ import annotations

import argparse, json, os, sqlite3, sys, time, uuid
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Final

from . import mve01, mve05
from .cognition import CognitionContractError
from .cognition_service import CognitionService, CognitionServiceError
from .node_runtime import RuntimeFileLock, RuntimeLockError
from .ports.model import ModelMessage, ModelRequest, ModelResponse
from .runtime import RuntimeFacade
from .storage import SQLiteStore, StorageError


DEFAULT_HOME: Final[Path] = Path.home() / ".seed-node" / "mve06"
MVE06_STATE_KEY: Final[str] = "mve06"
MVE06_RUN_ID: Final[str] = "mve06-run"
MVE06_SOURCE_TYPE: Final[str] = "mve06"
MVE06_SOURCE_ID: Final[str] = "mve06"
LOOP_INTERVAL: Final[float] = 0.2
ASK_POLL: Final[float] = 0.05
DEFAULT_TIMEOUT: Final[float] = 60.0


class MVE06Error(mve01.MVE01Error):
    """Raised for invalid homes, task requests, queues, or node lifecycle state."""


def _guard_home(home: str | os.PathLike[str]) -> Path:
    path = Path(home).expanduser().resolve(strict=False)
    root = mve01.config.PROJECT_ROOT.resolve(strict=False)
    try:
        path.relative_to(root)
    except ValueError:
        pass
    else:
        raise MVE06Error("home must not be inside seed-node-g1/var or the project directory")
    if path.exists() and not path.is_dir(): raise MVE06Error("home must be a directory")
    return path


def _atomic_json(path: Path, value: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".{os.getpid()}.{uuid.uuid4().hex}.tmp")
    tmp.write_text(json.dumps(value, ensure_ascii=False, sort_keys=True), encoding="utf-8")
    os.replace(tmp, path)


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise MVE06Error(f"cannot read JSON: {path.name}") from exc


def _append_mve(facade: RuntimeFacade, process_id: str, event_type: str,
                payload: Mapping[str, Any], caused_by: str,
                input_id: str) -> Any:
    return facade.append_event(
        process_id, event_type, payload, source_type=MVE06_SOURCE_TYPE,
        source_id=MVE06_SOURCE_ID, input_id=input_id,
        caused_by_event_id=caused_by,
    )


def _iso(value: Any) -> str | None:
    return None if value is None else value.isoformat()


def _runtime_view(instance: Any) -> dict[str, Any]:
    return {"run_id": instance.run_id, "process_id": instance.process_id,
            "pid": instance.pid, "state": instance.state,
            "started_at": _iso(instance.started_at),
            "heartbeat_at": _iso(instance.heartbeat_at),
            "stopped_at": _iso(instance.stopped_at),
            "stop_reason": instance.stop_reason}


def process_task(store: SQLiteStore, facade: RuntimeFacade, process: Any,
                 mechanism: Any, task: Mapping[str, Any], *, adapter: Any) -> dict[str, Any]:
    """Process one inbox task with MVE-05 semantics; failure raises, no state update."""

    if not isinstance(task, Mapping): raise MVE06Error("task request must be a JSON object")
    request_id = task.get("request_id")
    if not isinstance(request_id, str) or not request_id.strip(): raise MVE06Error("request_id is required")
    prompt, options, target = task.get("prompt"), task.get("options"), task.get("target")
    normalized, target = mve05._validate_inputs(prompt, options, target)
    prompt_hash = mve05._prompt_hash(prompt)
    payload = mve01._task_payload(normalized)
    payload["prompt"] = prompt
    if store.list_pending_cognition_inputs(process.id, MVE06_RUN_ID): raise MVE06Error("unprocessed cognition input exists for 'mve-01'")
    input_record = facade.submit_input(process.id, mve01.MVE_INPUT_KIND, payload,
        source_type=mve01.MVE_SOURCE_TYPE, source_id=mve01.MVE_SOURCE_ID)
    service = CognitionService(store, process.id, MVE06_RUN_ID, mechanism.id)
    if not service.tick(): raise mve05.MVE05Error("cognition tick did not complete the task")
    rep_event, rep_mem, representation = mve01._representation_for_input(store, process.id, input_record.id)
    if mve01._validated_represented_options(representation) != normalized:
        raise mve05.MVE05Error("representation options do not match task options")
    provider = mve05._adapter_attr(adapter, "provider", mve05.DEFAULT_PROVIDER)
    model_name = mve05._adapter_attr(adapter, "model", mve05.DEFAULT_MODEL)
    request = ModelRequest(
        messages=(ModelMessage("system", mve05.SYSTEM_PROMPT), ModelMessage("user", prompt)),
        metadata={"task": mve01.MVE_TASK_ACTION, "options": tuple(normalized), "prompt_hash": prompt_hash})
    requested = _append_mve(facade, process.id, mve05.MVE_MODEL_REQUESTED,
        {"schema": 1, "provider": provider, "model": model_name,
         "prompt_hash": prompt_hash, "prompt": prompt, "options": normalized},
        rep_event.id, input_record.id)
    started = time.perf_counter()
    try:
        response = adapter.complete(request)
    except Exception as exc:
        elapsed = round((time.perf_counter() - started) * 1000, 3)
        _append_mve(facade, process.id, mve05.MVE_MODEL_RESPONDED,
            {"schema": 1, "provider": provider, "model": model_name,
             "prompt_hash": prompt_hash, "status": "error",
             "error_type": type(exc).__name__, "response": None, "usage": None,
             "request_id": None, "latency_ms": elapsed},
            requested.id, input_record.id)
        if isinstance(exc, mve05.MVE05Error):
            raise mve05.MVE05Error(str(exc)) from None
        raise mve05.MVE05Error(f"model adapter failed: {type(exc).__name__}") from None
    elapsed = round((time.perf_counter() - started) * 1000, 3)
    if not isinstance(response, ModelResponse):
        _append_mve(facade, process.id, mve05.MVE_MODEL_RESPONDED,
            {"schema": 1, "provider": provider, "model": model_name,
             "prompt_hash": prompt_hash, "status": "error",
             "error_type": "InvalidModelResponse", "response": None,
             "usage": None, "request_id": None, "latency_ms": elapsed},
            requested.id, input_record.id)
        raise mve05.MVE05Error("model adapter did not return a ModelResponse")
    meta = response.metadata if isinstance(response.metadata, Mapping) else {}
    provider_after = meta.get("provider") if isinstance(meta.get("provider"), str) else provider
    model_after = meta.get("model") if isinstance(meta.get("model"), str) else model_name
    usage = meta.get("usage") if isinstance(meta.get("usage"), Mapping) else None
    model_request_id = meta.get("request_id") if isinstance(meta.get("request_id"), str) else None
    latency = meta.get("latency_ms")
    if isinstance(latency, bool) or not isinstance(latency, (int, float)): latency = elapsed
    text = response.text if isinstance(response.text, str) else None
    try:
        if text is None: raise mve05.MVE05Error("model response text must be a string")
        choice = mve05.parse_choice(text, normalized)
    except mve05.MVE05Error as exc:
        _append_mve(facade, process.id, mve05.MVE_MODEL_RESPONDED,
            {"schema": 1, "provider": provider_after, "model": model_after,
             "prompt_hash": prompt_hash, "status": "invalid_output",
             "error_type": "invalid_choice", "response": text, "usage": usage,
             "request_id": model_request_id, "latency_ms": latency},
            requested.id, input_record.id)
        raise mve05.MVE05Error(f"invalid model output: {exc}") from None
    responded = _append_mve(facade, process.id, mve05.MVE_MODEL_RESPONDED,
        {"schema": 1, "provider": provider_after, "model": model_after,
         "prompt_hash": prompt_hash, "status": "ok", "response": text,
         "usage": usage, "request_id": model_request_id, "latency_ms": latency},
        requested.id, input_record.id)
    with store.transaction():
        state = store.get_process_state(process.id)
        if state is None: raise MVE06Error("process state is missing for 'mve-01'")
        previous = state.state.get(MVE06_STATE_KEY)
        if previous is not None and not isinstance(previous, Mapping): raise MVE06Error("ProcessState['mve06'] must be an object")
        previous_count = 0 if previous is None else previous.get("successful_tasks", 0)
        if isinstance(previous_count, bool) or not isinstance(previous_count, int) or previous_count < 0: raise MVE06Error("mve06.successful_tasks is invalid")
        decision_event = _append_mve(facade, process.id, mve01.MVE_DECISION_RECORDED,
            {"input_id": input_record.id, "representation_event_id": rep_event.id,
             "representation_memory_id": rep_mem.id,
             "policy_basis": "model_adapter", "chosen_option": choice,
             "provider": provider_after, "model": model_after,
             "prompt_hash": prompt_hash, "request_id": model_request_id,
             "model_requested_event_id": requested.id,
             "model_responded_event_id": responded.id,
             "expected": {"matched": True}},
            responded.id, input_record.id)
        action_id = str(uuid.uuid4())
        action_event = _append_mve(facade, process.id, mve01.MVE_ACTION_REQUESTED,
            {"action_id": action_id, "option": choice}, decision_event.id, input_record.id)
        outcome = mve01._controlled_environment(choice, target)
        matched, hint = bool(outcome["matched"]), outcome["hint"]
        outcome_event = _append_mve(facade, process.id, mve01.MVE_OUTCOME_RECORDED,
            {"action_id": action_id, "matched": matched, "hint": hint}, action_event.id, input_record.id)
        verdict = "satisfied" if matched else "retry"
        feedback_event = _append_mve(facade, process.id, mve01.MVE_FEEDBACK_RECORDED,
            {"action_id": action_id, "option": choice, "matched": matched,
             "hint": hint, "verdict": verdict}, outcome_event.id, input_record.id)
        feedback_memory = facade.add_memory(
            process.id, mve01.MVE_FEEDBACK_MEMORY_KIND,
            mve05.canonical_json({"schema": 1, "phase": "node", "policy_basis": "model_adapter",
                "provider": provider_after, "model": model_after, "request_id": model_request_id,
                "feedback_event_id": feedback_event.id, "action_id": action_id,
                "chosen_option": choice, "environment_target": target,
                "matched": matched, "verdict": verdict, "hint": hint}),
            source_event_id=feedback_event.id,
        )
        last_task = {
            "request_id": request_id, "input_id": input_record.id,
            "representation_memory_id": rep_mem.id, "policy_basis": "model_adapter", "chosen_option": choice,
            "matched": matched, "hint": hint, "verdict": verdict,
            "provider": provider_after, "model": model_after, "model_request_id": model_request_id,
            "prompt_hash": prompt_hash,
            "model_requested_event_id": requested.id,
            "model_responded_event_id": responded.id,
            "decision_event_id": decision_event.id, "action_id": action_id,
            "action_event_id": action_event.id, "outcome_event_id": outcome_event.id,
            "feedback_event_id": feedback_event.id,
            "feedback_memory_id": feedback_memory.id,
        }
        success_count = previous_count + 1
        new_state = dict(state.state)
        new_state[MVE06_STATE_KEY] = {"schema": 1, "successful_tasks": success_count, "last_task": last_task}
        updated = facade.update_process_state(process.id, new_state, state.version)
    return {**last_task, "usage": usage, "latency_ms": latency, "state_version": updated.version}


def _handle_inbox(store: SQLiteStore, facade: RuntimeFacade, process: Any,
                  mechanism: Any, adapter: Any, control: Path) -> None:
    inbox = control / "inbox"
    files = sorted(path for path in inbox.glob("*.json") if path.is_file())
    if not files:
        return
    source = files[0]
    request_id = source.stem
    outbox = control / "outbox" / source.name
    processed = control / "processed" / source.name
    moved = False
    try:
        if outbox.exists():
            os.replace(source, processed)
            return
        task = _read_json(source)
        if not isinstance(task, Mapping) or task.get("request_id") != request_id:
            raise MVE06Error("task request_id does not match inbox filename")
        result = process_task(store, facade, process, mechanism, task, adapter=adapter)
        os.replace(source, processed)
        moved = True
        _atomic_json(outbox, {"request_id": request_id, "status": "ok", "result": result})
    except Exception as exc:
        if isinstance(exc, (mve05.MVE05Error, MVE06Error)):
            message = str(exc)
        else:
            message = "task processing failed"
        if not moved:
            try:
                os.replace(source, processed)
            except OSError:
                pass
        try:
            _atomic_json(outbox, {"request_id": request_id, "status": "error",
                                  "error": {"type": type(exc).__name__, "message": message}})
        except Exception:
            pass


def start_node(home: str | os.PathLike[str], *, endpoint: str | None = None,
               model: str | None = None, key_file: str | os.PathLike[str] | None = None) -> int:
    """Foreground node loop; lock -> DB/runtime -> ready -> heartbeat/inbox/stop."""

    home = _guard_home(home)
    home.mkdir(parents=True, exist_ok=True)
    control = home / "control"
    lock = RuntimeFileLock(home / "node.lock")
    try:
        lock.acquire()
    except (RuntimeLockError, OSError):
        raise MVE06Error(f"node already running or runtime lock unavailable: {home}") from None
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
        store = SQLiteStore(db_path)
        if db_path.exists() and db_path.stat().st_size > 0:
            store.open_existing()
        else:
            store.initialize()
        facade = RuntimeFacade(store)
        process, mechanism = mve01._ensure_bootstrap(store, facade)
        runtime = store.start_runtime_instance(process.id, os.getpid())
        adapter = mve05.DeepSeekModelAdapter(
            key_file=key_file, endpoint=endpoint or mve05.DEFAULT_ENDPOINT,
            model=model or mve05.DEFAULT_MODEL,
        )
        _atomic_json(control / "ready.json", {
            "home": str(home), "run_id": runtime.run_id,
            "process_id": process.id, "pid": runtime.pid,
            "started_at": _iso(runtime.started_at),
            "model": adapter.model, "endpoint": adapter.endpoint,
        })
        print(f"mve06 ready: run_id={runtime.run_id} pid={runtime.pid}", flush=True)
        while True:
            store.update_runtime_heartbeat(runtime.run_id, datetime.now(timezone.utc))
            if (control / "stop").exists():
                normal_exit = True
                break
            _handle_inbox(store, facade, process, mechanism, adapter, control)
            time.sleep(LOOP_INTERVAL)
    except KeyboardInterrupt:
        normal_exit = True
    except Exception as exc:
        print(f"mve06 node failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        exit_code = 1
    finally:
        if normal_exit and runtime is not None and store is not None:
            try:
                finished = store.finish_runtime_instance(runtime.run_id, "stopped", "normal_exit")
                store.close()
                store = None
                lock.release()
                _atomic_json(control / "stopped.json", {
                    "home": str(home), "run_id": finished.run_id,
                    "process_id": finished.process_id, "pid": finished.pid,
                    "stopped_at": _iso(finished.stopped_at),
                    "stop_reason": finished.stop_reason, "state": finished.state,
                })
                (control / "ready.json").unlink(missing_ok=True)
                exit_code = 0
            except Exception as exc:
                print(f"mve06 shutdown failed: {type(exc).__name__}: {exc}", file=sys.stderr)
                exit_code = 1
        if store is not None:
            try:
                store.close()
            except Exception:
                pass
        try:
            lock.release()
        except Exception:
            pass
    return exit_code


def cmd_ask(home: str | os.PathLike[str], *, prompt: str = mve05.DEFAULT_PROMPT,
            options: Sequence[str] = mve05.DEMO_OPTIONS, target: str = mve05.DEMO_TARGET,
            timeout: float = DEFAULT_TIMEOUT) -> int:
    """Write one inbox request, wait for its outbox result; never touches DB/model."""

    home = _guard_home(home)
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
        raise MVE06Error("timeout must be positive")
    normalized, target = mve05._validate_inputs(prompt, options, target)
    inbox = home / "control" / "inbox"
    if not inbox.is_dir():
        raise MVE06Error("node is not initialized; start the node first")
    request_id = uuid.uuid4().hex
    _atomic_json(inbox / f"{request_id}.json", {
        "request_id": request_id, "prompt": prompt, "options": normalized,
        "target": target, "submitted_at": datetime.now(timezone.utc).isoformat(),
    })
    outbox = home / "control" / "outbox" / f"{request_id}.json"
    deadline = time.monotonic() + float(timeout)
    while time.monotonic() < deadline:
        if outbox.exists():
            try:
                data = _read_json(outbox)
            except MVE06Error:
                raise
            print(json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True))
            return 0 if isinstance(data, Mapping) and data.get("status") == "ok" else 1
        time.sleep(ASK_POLL)
    raise MVE06Error("ask timed out waiting for node response")


def cmd_status(home: str | os.PathLike[str]) -> int:
    """Read-only view of latest runtime, last task, state version and queue counts."""

    home = _guard_home(home)
    control = home / "control"
    def count(name: str) -> int:
        directory = control / name
        return sum(1 for p in directory.glob("*.json") if p.is_file()) if directory.is_dir() else 0
    result: dict[str, Any] = {
        "home": str(home), "db_exists": (home / "node.db").exists(),
        "running": False, "process_id": None, "runtime": None,
        "last_task": None, "state_version": None, "successful_tasks": 0,
        "queues": {"inbox": count("inbox"), "outbox": count("outbox"),
                   "processed": count("processed")}, "pending": count("inbox"),
        "ready": (control / "ready.json").exists(),
        "stopped": (control / "stopped.json").exists(),
    }
    db_path = home / "node.db"
    if db_path.exists():
        store = SQLiteStore(db_path).open_existing()
        try:
            processes = [p for p in store.list_processes() if p.name == mve01.MVE_PROCESS_NAME]
            if processes:
                process = processes[0]
                result["process_id"] = process.id
                runtimes = store.list_runtime_instances(process.id)
                if runtimes:
                    result["runtime"] = _runtime_view(runtimes[-1])
                    result["running"] = runtimes[-1].state in ("running", "stopping")
                state = store.get_process_state(process.id)
                if state is not None:
                    result["state_version"] = state.version
                    ctx = state.state.get(MVE06_STATE_KEY)
                    if isinstance(ctx, Mapping):
                        result["last_task"] = ctx.get("last_task")
                        result["successful_tasks"] = ctx.get("successful_tasks", 0)
        finally:
            store.close()
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


def cmd_stop(home: str | os.PathLike[str], *, timeout: float = DEFAULT_TIMEOUT) -> int:
    """Write control/stop and wait for the node's stopped.json for the same run."""

    home = _guard_home(home)
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
        raise MVE06Error("timeout must be positive")
    control = home / "control"
    ready_path = control / "ready.json"
    if not ready_path.exists():
        raise MVE06Error("node is not running")
    ready = _read_json(ready_path)
    run_id = ready.get("run_id") if isinstance(ready, Mapping) else None
    if not isinstance(run_id, str) or not run_id:
        raise MVE06Error("ready.json has no run_id")
    _atomic_json(control / "stop", {"run_id": run_id, "requested_at": datetime.now(timezone.utc).isoformat()})
    stopped_path = control / "stopped.json"
    deadline = time.monotonic() + float(timeout)
    while time.monotonic() < deadline:
        if stopped_path.exists():
            try:
                stopped = _read_json(stopped_path)
            except MVE06Error:
                stopped = None
            if isinstance(stopped, Mapping) and stopped.get("run_id") == run_id:
                print(json.dumps({"stopped": True, "home": str(home), "run_id": run_id,
                                  "state": "stopped"}, ensure_ascii=False, indent=2, sort_keys=True))
                return 0
        time.sleep(ASK_POLL)
    raise MVE06Error("stop timed out waiting for node exit")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m seednode.mve06",
                                     description="MVE-06 minimal runnable node")
    sub = parser.add_subparsers(dest="command", required=True)
    def home_arg(p: argparse.ArgumentParser) -> None:
        p.add_argument("--home", default=str(DEFAULT_HOME), help="external node home")
    start = sub.add_parser("start", help="foreground node loop")
    home_arg(start)
    start.add_argument("--endpoint", default=None, help="mock/test endpoint override")
    start.add_argument("--model", default=None, help="model name override")
    start.add_argument("--key-file", default=None, help="external key file override")
    ask = sub.add_parser("ask", help="submit one task and wait for result")
    home_arg(ask)
    ask.add_argument("--prompt", default=mve05.DEFAULT_PROMPT)
    ask.add_argument("--options", default="alpha,beta,gamma")
    ask.add_argument("--target", default=mve05.DEMO_TARGET)
    ask.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT)
    status = sub.add_parser("status", help="read-only node status")
    home_arg(status)
    stop = sub.add_parser("stop", help="request graceful stop and wait")
    home_arg(stop)
    stop.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        if args.command == "start":
            return start_node(args.home, endpoint=args.endpoint, model=args.model,
                              key_file=args.key_file)
        if args.command == "ask":
            options = [part.strip() for part in args.options.split(",")]
            return cmd_ask(args.home, prompt=args.prompt, options=options,
                           target=args.target, timeout=args.timeout)
        if args.command == "status":
            return cmd_status(args.home)
        if args.command == "stop":
            return cmd_stop(args.home, timeout=args.timeout)
        raise MVE06Error("unknown command")
    except (mve01.MVE01Error, StorageError, CognitionServiceError,
            CognitionContractError, RuntimeLockError, OSError,
            sqlite3.Error) as exc:
        print(f"mve06 {args.command} failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
