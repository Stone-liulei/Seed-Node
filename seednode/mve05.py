"""MVE-05: open semantic prompt, DeepSeek model path vs structural baseline.

A fresh task is represented structurally by ``CognitionService.tick()``.  The
baseline picks the first option (alpha) without any model call.  The model arm
sends the fixed synthetic prompt once to DeepSeek through ``ModelAdapter``,
parses a strict JSON choice, and records audit Events without the API key.
No schema, runtime, worker, new dependency, or external tool is added.
"""

from __future__ import annotations

import argparse, hashlib, json, os, sqlite3, sys, time, uuid
import urllib.error, urllib.request
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Final

from . import mve01
from .cognition import CognitionContractError, canonical_json
from .cognition_service import CognitionService, CognitionServiceError
from .domain import Event, Process
from .ports.model import ModelMessage, ModelRequest, ModelResponse
from .runtime import RuntimeFacade
from .storage import SQLiteStore, StorageError

MVE05_EXPERIMENT: Final[str] = "mve-05"
MVE05_STATE_KEY: Final[str] = "mve05"
MVE05_RUN_ID: Final[str] = "mve05-run"
MVE05_SOURCE_TYPE: Final[str] = "mve05"
MVE05_SOURCE_ID: Final[str] = "mve05"
MVE_MODEL_REQUESTED: Final[str] = "mve.model.requested"
MVE_MODEL_RESPONDED: Final[str] = "mve.model.responded"
DEFAULT_PROVIDER: Final[str] = "deepseek"
DEFAULT_MODEL: Final[str] = "deepseek-chat"
DEFAULT_ENDPOINT: Final[str] = "https://api.deepseek.com/chat/completions"
DEFAULT_KEY_FILE: Final[Path] = Path.home() / ".seed-node" / "model.key"
SYSTEM_PROMPT: Final[str] = (
    "你是实验用选择器。只输出一个 JSON 对象，不要解释或使用 Markdown。"
)
DEFAULT_PROMPT: Final[str] = (
    "下面哪一项是草通常的颜色？选项：alpha=天空蓝；beta=叶子绿；gamma=雪白。"
    '只返回 JSON 对象：{"choice":"<alpha|beta|gamma>"}，不要解释。'
)
DEMO_OPTIONS: Final[tuple[str, ...]] = ("alpha", "beta", "gamma")
DEMO_TARGET: Final[str] = "beta"


class MVE05Error(mve01.MVE01Error):
    """Raised for unsafe/invalid MVE-05 inputs, model calls, or model output."""


def _append_mve(facade: RuntimeFacade, process_id: str, event_type: str,
                payload: Mapping[str, Any], caused_by: str,
                input_id: str) -> Event:
    return facade.append_event(
        process_id, event_type, payload, source_type=MVE05_SOURCE_TYPE,
        source_id=MVE05_SOURCE_ID, input_id=input_id,
        caused_by_event_id=caused_by,
    )


def _require_fresh(path: Path) -> None:
    if path.exists() and path.stat().st_size > 0:
        raise MVE05Error("MVE-05 requires a fresh, non-existing/empty DB path")


def _prompt_hash(prompt: str) -> str:
    return "sha256:" + hashlib.sha256(prompt.encode("utf-8")).hexdigest()


def _validate_inputs(prompt: str, options: Sequence[str],
                     environment_target: str) -> tuple[list[str], str]:
    if not isinstance(prompt, str) or not prompt.strip():
        raise MVE05Error("prompt must be a non-empty string")
    normalized, target = mve01._validate_choice(options, environment_target)
    return normalized, target


def _adapter_attr(adapter: Any, name: str, default: str) -> str:
    value = getattr(adapter, name, default)
    return value if isinstance(value, str) and value.strip() else default


class DeepSeekModelAdapter:
    """Single-call DeepSeek chat-completions adapter; no retry, no key logging."""

    def __init__(self, key_file: str | os.PathLike[str] | None = None, *,
                 endpoint: str = DEFAULT_ENDPOINT, model: str = DEFAULT_MODEL,
                 timeout: float = 30.0, max_tokens: int = 64,
                 temperature: float = 0):
        self._key_file = None if key_file is None else Path(key_file)
        self.provider = DEFAULT_PROVIDER
        self.endpoint = endpoint
        self.model = model
        self.timeout = timeout
        self.max_tokens = max_tokens
        self.temperature = temperature

    def _key(self) -> str:
        configured = self._key_file
        if configured is None:
            env_path = os.environ.get("SEED_MODEL_KEY_FILE")
            configured = Path(env_path) if env_path else DEFAULT_KEY_FILE
        try:
            key = configured.read_text(encoding="utf-8").strip()
        except (OSError, UnicodeError) as exc:
            raise MVE05Error("model API key file is missing or unreadable") from exc
        if not key:
            raise MVE05Error("model API key is empty")
        return key

    def complete(self, request: ModelRequest) -> ModelResponse:
        key = self._key()
        body = json.dumps({
            "model": self.model,
            "messages": [{"role": m.role, "content": m.content}
                         for m in request.messages],
            "temperature": self.temperature, "max_tokens": self.max_tokens,
            "stream": False,
        }, ensure_ascii=False).encode("utf-8")
        http_request = urllib.request.Request(
            self.endpoint, data=body, method="POST",
            headers={"Authorization": f"Bearer {key}",
                     "Content-Type": "application/json"},
        )
        started = time.perf_counter()
        try:
            with urllib.request.urlopen(http_request, timeout=self.timeout) as response:
                raw = response.read()
        except urllib.error.HTTPError as exc:
            raise MVE05Error(f"DeepSeek HTTP error (status {exc.code})") from None
        except Exception:
            raise MVE05Error("DeepSeek request failed or timed out") from None
        latency_ms = round((time.perf_counter() - started) * 1000, 3)
        try:
            data = json.loads(raw.decode("utf-8"))
            text = data["choices"][0]["message"]["content"]
            if not isinstance(text, str):
                raise TypeError("content is not text")
        except (UnicodeDecodeError, ValueError, KeyError, IndexError, TypeError):
            raise MVE05Error("DeepSeek response has no usable message content") from None
        usage = data.get("usage") if isinstance(data.get("usage"), Mapping) else None
        request_id = data.get("id") if isinstance(data.get("id"), str) else None
        model = data.get("model") if isinstance(data.get("model"), str) else self.model
        return ModelResponse(text=text, metadata={
            "provider": DEFAULT_PROVIDER, "model": model, "usage": usage,
            "request_id": request_id, "latency_ms": latency_ms,
        })


def parse_choice(text: str, options: Sequence[str]) -> str:
    """Parse exactly one JSON object with a ``choice`` in options."""

    if not isinstance(text, str):
        raise MVE05Error("model response must be text")
    normalized = mve01._normalize_options(options)
    raw = text.strip()
    if raw.startswith("```"):
        if not raw.endswith("```"):
            raise MVE05Error("model response has an unterminated code fence")
        raw = raw[3:-3].strip()
        if raw[:4].lower() == "json" and (len(raw) == 4 or raw[4].isspace()):
            raw = raw[4:].lstrip()
    try:
        payload = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise MVE05Error("model response is not valid JSON") from exc
    if not isinstance(payload, Mapping) or set(payload) != {"choice"}:
        raise MVE05Error('model response must be exactly {"choice":"<option>"}')
    choice = payload["choice"]
    if not isinstance(choice, str) or choice not in normalized:
        raise MVE05Error("model choice is not one of the supplied options")
    return choice


def run_baseline(db_path: str | os.PathLike[str], prompt: str = DEFAULT_PROMPT,
                 options: Sequence[str] = DEMO_OPTIONS,
                 environment_target: str = DEMO_TARGET) -> dict[str, Any]:
    """Structural baseline: no model call, default first option, no model events."""

    path = mve01._guard_db_path(db_path)
    normalized, target = _validate_inputs(prompt, options, environment_target)
    _require_fresh(path)
    payload = mve01._task_payload(normalized)
    payload["prompt"] = prompt
    store = SQLiteStore(path)
    try:
        store.initialize()
        facade = RuntimeFacade(store)
        process, mechanism = mve01._ensure_bootstrap(store, facade)
        input_record = facade.submit_input(
            process.id, mve01.MVE_INPUT_KIND, payload,
            source_type=mve01.MVE_SOURCE_TYPE, source_id=mve01.MVE_SOURCE_ID,
        )
        service = CognitionService(store, process.id, MVE05_RUN_ID, mechanism.id)
        if not service.tick():
            raise MVE05Error("cognition tick did not complete the MVE-05 task")
        rep_event, rep_mem, representation = mve01._representation_for_input(
            store, process.id, input_record.id
        )
        represented_options = mve01._validated_represented_options(representation)
        if represented_options != normalized:
            raise MVE05Error("representation options do not match submitted options")
        with store.transaction():
            state = store.get_process_state(process.id)
            if state is None:
                raise MVE05Error("process state is missing for 'mve-01'")
            chosen = represented_options[0]
            policy_basis = "structural_default"
            decision_event = _append_mve(
                facade, process.id, mve01.MVE_DECISION_RECORDED,
                {"input_id": input_record.id,
                 "representation_event_id": rep_event.id,
                 "representation_memory_id": rep_mem.id,
                 "policy_basis": policy_basis, "chosen_option": chosen,
                 "expected": {"matched": True}},
                rep_event.id, input_record.id,
            )
            action_id = str(uuid.uuid4())
            action_event = _append_mve(
                facade, process.id, mve01.MVE_ACTION_REQUESTED,
                {"action_id": action_id, "option": chosen},
                decision_event.id, input_record.id,
            )
            outcome = mve01._controlled_environment(chosen, target)
            matched, hint = bool(outcome["matched"]), outcome["hint"]
            outcome_event = _append_mve(
                facade, process.id, mve01.MVE_OUTCOME_RECORDED,
                {"action_id": action_id, "matched": matched, "hint": hint},
                action_event.id, input_record.id,
            )
            verdict = "satisfied" if matched else "retry"
            feedback_event = _append_mve(
                facade, process.id, mve01.MVE_FEEDBACK_RECORDED,
                {"action_id": action_id, "option": chosen, "matched": matched,
                 "hint": hint, "verdict": verdict},
                outcome_event.id, input_record.id,
            )
            feedback_memory = facade.add_memory(
                process.id, mve01.MVE_FEEDBACK_MEMORY_KIND,
                canonical_json({
                    "schema": 1, "phase": "baseline", "policy_basis": policy_basis,
                    "feedback_event_id": feedback_event.id, "action_id": action_id,
                    "chosen_option": chosen, "environment_target": target,
                    "matched": matched, "verdict": verdict, "hint": hint,
                }),
                source_event_id=feedback_event.id,
            )
            new_state = dict(state.state)
            new_state[MVE05_STATE_KEY] = {
                "mode": "baseline", "policy_basis": policy_basis,
                "chosen_option": chosen, "matched": matched, "hint": hint, "verdict": verdict,
                "input_id": input_record.id, "representation_memory_id": rep_mem.id,
                "decision_event_id": decision_event.id, "action_id": action_id,
                "feedback_event_id": feedback_event.id, "feedback_memory_id": feedback_memory.id}
            updated = facade.update_process_state(
                process.id, new_state, state.version
            )
        return {"mode": "baseline", "input_id": input_record.id,
                "representation_event_id": rep_event.id, "representation_memory_id": rep_mem.id,
                "policy_basis": policy_basis, "chosen_option": chosen, "matched": matched,
                "hint": hint, "verdict": verdict, "action_id": action_id,
                "decision_event_id": decision_event.id, "action_event_id": action_event.id,
                "outcome_event_id": outcome_event.id, "feedback_event_id": feedback_event.id,
                "feedback_memory_id": feedback_memory.id, "state_version": updated.version}
    finally:
        store.close()


def run_model(db_path: str | os.PathLike[str], prompt: str = DEFAULT_PROMPT,
              options: Sequence[str] = DEMO_OPTIONS,
              environment_target: str = DEMO_TARGET,
              adapter: Any = None) -> dict[str, Any]:
    """One model call; invalid output/exception writes no choice/feedback/state."""

    path = mve01._guard_db_path(db_path)
    normalized, target = _validate_inputs(prompt, options, environment_target)
    _require_fresh(path)
    prompt_hash = _prompt_hash(prompt)
    payload = mve01._task_payload(normalized)
    payload["prompt"] = prompt
    store = SQLiteStore(path)
    try:
        store.initialize()
        facade = RuntimeFacade(store)
        process, mechanism = mve01._ensure_bootstrap(store, facade)
        input_record = facade.submit_input(
            process.id, mve01.MVE_INPUT_KIND, payload,
            source_type=mve01.MVE_SOURCE_TYPE, source_id=mve01.MVE_SOURCE_ID,
        )
        service = CognitionService(store, process.id, MVE05_RUN_ID, mechanism.id)
        if not service.tick():
            raise MVE05Error("cognition tick did not complete the MVE-05 task")
        rep_event, rep_mem, representation = mve01._representation_for_input(
            store, process.id, input_record.id
        )
        represented_options = mve01._validated_represented_options(representation)
        if represented_options != normalized:
            raise MVE05Error("representation options do not match submitted options")
        if adapter is None:
            adapter = DeepSeekModelAdapter()
        provider = _adapter_attr(adapter, "provider", DEFAULT_PROVIDER)
        model_name = _adapter_attr(adapter, "model", DEFAULT_MODEL)
        request = ModelRequest(
            messages=(ModelMessage(role="system", content=SYSTEM_PROMPT),
                      ModelMessage(role="user", content=prompt)),
            metadata={"task": mve01.MVE_TASK_ACTION,
                      "options": tuple(normalized), "prompt_hash": prompt_hash},
        )
        requested = _append_mve(
            facade, process.id, MVE_MODEL_REQUESTED,
            {"schema": 1, "provider": provider, "model": model_name,
             "prompt_hash": prompt_hash, "prompt": prompt,
             "options": normalized},
            rep_event.id, input_record.id,
        )
        started = time.perf_counter()
        try:
            response = adapter.complete(request)
        except Exception as exc:
            elapsed = round((time.perf_counter() - started) * 1000, 3)
            _append_mve(
                facade, process.id, MVE_MODEL_RESPONDED,
                {"schema": 1, "provider": provider, "model": model_name,
                 "prompt_hash": prompt_hash, "status": "error",
                 "error_type": type(exc).__name__, "response": None,
                 "usage": None, "request_id": None, "latency_ms": elapsed},
                requested.id, input_record.id,
            )
            if isinstance(exc, MVE05Error):
                raise MVE05Error(str(exc)) from None
            raise MVE05Error(f"model adapter failed: {type(exc).__name__}") from None
        elapsed = round((time.perf_counter() - started) * 1000, 3)
        if not isinstance(response, ModelResponse):
            _append_mve(
                facade, process.id, MVE_MODEL_RESPONDED,
                {"schema": 1, "provider": provider, "model": model_name,
                 "prompt_hash": prompt_hash, "status": "error",
                 "error_type": "InvalidModelResponse", "response": None,
                 "usage": None, "request_id": None, "latency_ms": elapsed},
                requested.id, input_record.id,
            )
            raise MVE05Error("model adapter did not return a ModelResponse")
        meta = response.metadata if isinstance(response.metadata, Mapping) else {}
        provider_after = meta.get("provider") if isinstance(meta.get("provider"), str) else provider
        model_after = meta.get("model") if isinstance(meta.get("model"), str) else model_name
        usage = meta.get("usage") if isinstance(meta.get("usage"), Mapping) else None
        request_id = meta.get("request_id") if isinstance(meta.get("request_id"), str) else None
        latency = meta.get("latency_ms")
        if isinstance(latency, bool) or not isinstance(latency, (int, float)):
            latency = elapsed
        response_text = response.text if isinstance(response.text, str) else None
        try:
            if response_text is None:
                raise MVE05Error("model response text must be a string")
            choice = parse_choice(response_text, normalized)
        except MVE05Error as exc:
            _append_mve(
                facade, process.id, MVE_MODEL_RESPONDED,
                {"schema": 1, "provider": provider_after, "model": model_after,
                 "prompt_hash": prompt_hash, "status": "invalid_output",
                 "error_type": "invalid_choice", "response": response_text,
                 "usage": usage, "request_id": request_id,
                 "latency_ms": latency},
                requested.id, input_record.id,
            )
            raise MVE05Error(f"invalid model output: {exc}") from None
        responded = _append_mve(
            facade, process.id, MVE_MODEL_RESPONDED,
            {"schema": 1, "provider": provider_after, "model": model_after,
             "prompt_hash": prompt_hash, "status": "ok",
             "response": response_text, "usage": usage,
             "request_id": request_id, "latency_ms": latency},
            requested.id, input_record.id,
        )
        with store.transaction():
            state = store.get_process_state(process.id)
            if state is None:
                raise MVE05Error("process state is missing for 'mve-01'")
            decision_event = _append_mve(
                facade, process.id, mve01.MVE_DECISION_RECORDED,
                {"input_id": input_record.id,
                 "representation_event_id": rep_event.id,
                 "representation_memory_id": rep_mem.id,
                 "policy_basis": "model_adapter", "chosen_option": choice,
                 "provider": provider_after, "model": model_after,
                 "prompt_hash": prompt_hash, "request_id": request_id,
                 "model_requested_event_id": requested.id,
                 "model_responded_event_id": responded.id,
                 "expected": {"matched": True}},
                responded.id, input_record.id,
            )
            action_id = str(uuid.uuid4())
            action_event = _append_mve(
                facade, process.id, mve01.MVE_ACTION_REQUESTED,
                {"action_id": action_id, "option": choice},
                decision_event.id, input_record.id,
            )
            outcome = mve01._controlled_environment(choice, target)
            matched, hint = bool(outcome["matched"]), outcome["hint"]
            outcome_event = _append_mve(
                facade, process.id, mve01.MVE_OUTCOME_RECORDED,
                {"action_id": action_id, "matched": matched, "hint": hint},
                action_event.id, input_record.id,
            )
            verdict = "satisfied" if matched else "retry"
            feedback_event = _append_mve(
                facade, process.id, mve01.MVE_FEEDBACK_RECORDED,
                {"action_id": action_id, "option": choice, "matched": matched,
                 "hint": hint, "verdict": verdict},
                outcome_event.id, input_record.id,
            )
            feedback_memory = facade.add_memory(
                process.id, mve01.MVE_FEEDBACK_MEMORY_KIND,
                canonical_json({
                    "schema": 1, "phase": "model",
                    "policy_basis": "model_adapter", "provider": provider_after,
                    "model": model_after, "request_id": request_id,
                    "feedback_event_id": feedback_event.id, "action_id": action_id,
                    "chosen_option": choice, "environment_target": target,
                    "matched": matched, "verdict": verdict, "hint": hint,
                }),
                source_event_id=feedback_event.id,
            )
            new_state = dict(state.state)
            new_state[MVE05_STATE_KEY] = {
                "mode": "model", "policy_basis": "model_adapter", "chosen_option": choice,
                "matched": matched, "hint": hint, "verdict": verdict,
                "input_id": input_record.id, "representation_memory_id": rep_mem.id,
                "provider": provider_after, "model": model_after,
                "prompt_hash": prompt_hash, "request_id": request_id,
                "model_requested_event_id": requested.id, "model_responded_event_id": responded.id,
                "decision_event_id": decision_event.id, "action_id": action_id,
                "feedback_event_id": feedback_event.id, "feedback_memory_id": feedback_memory.id}
            updated = facade.update_process_state(
                process.id, new_state, state.version
            )
        return {"mode": "model", "input_id": input_record.id,
                "representation_event_id": rep_event.id, "representation_memory_id": rep_mem.id,
                "policy_basis": "model_adapter", "chosen_option": choice, "matched": matched,
                "hint": hint, "verdict": verdict, "action_id": action_id,
                "decision_event_id": decision_event.id, "action_event_id": action_event.id,
                "outcome_event_id": outcome_event.id, "feedback_event_id": feedback_event.id,
                "feedback_memory_id": feedback_memory.id,
                "provider": provider_after, "model": model_after,
                "prompt_hash": prompt_hash, "request_id": request_id,
                "usage": usage, "latency_ms": latency,
                "model_requested_event_id": requested.id,
                "model_responded_event_id": responded.id,
                "state_version": updated.version}
    finally:
        store.close()


def run_demo(db_path: str | os.PathLike[str], mode: str = "baseline",
             prompt: str = DEFAULT_PROMPT, options: Sequence[str] = DEMO_OPTIONS,
             environment_target: str = DEMO_TARGET,
             adapter: Any = None) -> dict[str, Any]:
    """Run baseline or model arm on a fresh DB; CLI model uses the real adapter."""

    path = mve01._guard_db_path(db_path)
    normalized, target = _validate_inputs(prompt, options, environment_target)
    if mode not in ("baseline", "model"):
        raise MVE05Error("mode must be 'baseline' or 'model'")
    _require_fresh(path)
    if mode == "baseline":
        result = run_baseline(path, prompt, normalized, target)
    else:
        result = run_model(path, prompt, normalized, target, adapter=adapter)
    return {"experiment": MVE05_EXPERIMENT, "mode": mode, "target": target,
            "options": normalized, "prompt_hash": _prompt_hash(prompt),
            "result": result}


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m seednode.mve05",
                                     description="MVE-05 semantic model experiment")
    subparsers = parser.add_subparsers(dest="command", required=True)
    demo = subparsers.add_parser("demo", help="run the baseline or model arm")
    demo.add_argument("--db", required=True, help="explicit fresh temporary DB path")
    demo.add_argument("--mode", default="baseline", choices=("baseline", "model"),
                      help="baseline (no model) or model (one DeepSeek call)")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        result = run_demo(args.db, mode=args.mode)
    except (mve01.MVE01Error, StorageError, CognitionServiceError,
            CognitionContractError, OSError, sqlite3.Error) as exc:
        print(f"mve05 demo failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
