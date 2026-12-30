"""First-generation LocalMinimalProcessor.

The processor is a pure, deterministic transformation from an already-bound
Observation and InputContent pair into a Representation. It does not access
Storage, a database, a model, the network, or the Harness.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from hashlib import sha256
import json
from typing import Any, Final

from .cognition import (
    COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
    COGNITION_PROCESSOR_SCHEMA_VERSION,
    COGNITION_RESULT_SCHEMA_VERSION,
    COGNITION_SCHEMA_VERSION,
    CognitionContractError,
    InputContent,
    MAX_COLLECTION_PREVIEW_ITEMS,
    MAX_INPUT_DEPTH,
    MAX_INPUT_NODES,
    MAX_KNOWN_STRING_CHARS,
    MAX_REPRESENTATION_BYTES,
    Observation,
    ProcessorIdentity,
    Representation,
    UNDERSTANDING_STATUS_NOT_ATTEMPTED,
    canonical_json,
    sha256_digest,
    validate_processor_input,
)


LOCAL_MINIMAL_CONFIG: Final[dict[str, Any]] = {
    "processor": COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
    "processor_schema": COGNITION_PROCESSOR_SCHEMA_VERSION,
    "result_schema": COGNITION_RESULT_SCHEMA_VERSION,
}

LOCAL_MINIMAL_PROCESSOR_IDENTITY: Final[ProcessorIdentity] = ProcessorIdentity(
    mechanism_id="local-minimal-processor",
    name="LocalMinimalProcessor",
    version="1",
    processor_kind=COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
    processor_schema=COGNITION_PROCESSOR_SCHEMA_VERSION,
    result_schema=COGNITION_RESULT_SCHEMA_VERSION,
    config_digest=sha256_digest(LOCAL_MINIMAL_CONFIG),
)

_BASE_LIMITS: Final[tuple[str, ...]] = (
    "no external model",
    "structural representation only",
    "semantic understanding not attempted",
)
_BASE_UNDETERMINED: Final[tuple[str, ...]] = (
    "semantic_meaning",
    "user_intent",
    "truth",
    "future_implication",
)


@dataclass(frozen=True)
class _AnalyzedValue:
    type_name: str
    structure: dict[str, Any]
    known: Any
    truncated: bool


class _Analyzer:
    """Bounded deterministic structural analysis of one parsed JSON object."""

    def __init__(self) -> None:
        self.analyzed_nodes = 0
        self.depth_limit_hit = False
        self.node_limit_hit = False
        self.string_truncated = False
        self.collection_truncated = False
        self.field_name_truncated = False

    def analyze(self, value: Any, depth: int) -> _AnalyzedValue:
        type_name = _json_type_name(value)
        if depth > MAX_INPUT_DEPTH:
            self.depth_limit_hit = True
            return self._truncated(type_name, "depth_limit")
        if self.analyzed_nodes >= MAX_INPUT_NODES:
            self.node_limit_hit = True
            return self._truncated(type_name, "node_limit")

        self.analyzed_nodes += 1

        if isinstance(value, Mapping):
            return self._analyze_object(value, depth)
        if isinstance(value, list):
            return self._analyze_array(value, depth)
        if isinstance(value, str):
            return self._analyze_string(value)
        if value is None or isinstance(value, (bool, int, float)):
            return _AnalyzedValue(
                type_name,
                {"type": type_name},
                value,
                False,
            )
        raise CognitionContractError(
            f"value: unsupported JSON type for minimal analysis: {type_name}"
        )

    def _analyze_object(self, value: Mapping[str, Any], depth: int) -> _AnalyzedValue:
        keys = sorted(value)
        total = len(keys)
        if total > MAX_COLLECTION_PREVIEW_ITEMS:
            self.collection_truncated = True
        preview_count = min(total, MAX_COLLECTION_PREVIEW_ITEMS)
        used_names: set[str] = set()
        fields: dict[str, Any] = {}
        known: dict[str, Any] = {}
        any_child_truncated = False

        for key in keys[:preview_count]:
            if self.analyzed_nodes >= MAX_INPUT_NODES:
                self.node_limit_hit = True
                break
            safe_name = self._safe_field_name(key, used_names)
            child = self.analyze(value[key], depth + 1)
            fields[safe_name] = child.structure
            known[safe_name] = child.known
            any_child_truncated = any_child_truncated or child.truncated

        fields_truncated = len(fields) < total
        structure = {
            "type": "object",
            "field_count": total,
            "fields": fields,
            "fields_truncated": fields_truncated,
        }
        return _AnalyzedValue(
            "object",
            structure,
            known,
            fields_truncated or any_child_truncated,
        )

    def _analyze_array(self, value: list[Any], depth: int) -> _AnalyzedValue:
        total = len(value)
        if total > MAX_COLLECTION_PREVIEW_ITEMS:
            self.collection_truncated = True
        preview_count = min(total, MAX_COLLECTION_PREVIEW_ITEMS)
        structures: list[dict[str, Any]] = []
        known_items: list[Any] = []
        any_child_truncated = False

        for item in value[:preview_count]:
            if self.analyzed_nodes >= MAX_INPUT_NODES:
                self.node_limit_hit = True
                break
            child = self.analyze(item, depth + 1)
            structures.append(child.structure)
            known_items.append(child.known)
            any_child_truncated = any_child_truncated or child.truncated

        items_truncated = len(structures) < total
        structure = {
            "type": "array",
            "length": total,
            "items": structures,
            "items_truncated": items_truncated,
        }
        if items_truncated or any_child_truncated:
            known: Any = {
                "items": known_items,
                "length": total,
                "truncated": True,
            }
        else:
            known = known_items
        return _AnalyzedValue(
            "array",
            structure,
            known,
            items_truncated or any_child_truncated,
        )

    def _analyze_string(self, value: str) -> _AnalyzedValue:
        length = len(value)
        if length > MAX_KNOWN_STRING_CHARS:
            self.string_truncated = True
            known = {
                "preview": value[:MAX_KNOWN_STRING_CHARS],
                "length": length,
                "truncated": True,
            }
            return _AnalyzedValue(
                "string",
                {"type": "string", "length": length},
                known,
                True,
            )
        return _AnalyzedValue(
            "string",
            {"type": "string", "length": length},
            value,
            False,
        )

    def _safe_field_name(self, name: str, used_names: set[str]) -> str:
        if len(name) > MAX_KNOWN_STRING_CHARS:
            self.field_name_truncated = True
            digest = sha256(name.encode("utf-8")).hexdigest()[:12]
            suffix = f"#{digest}"
            base = name[: MAX_KNOWN_STRING_CHARS - len(suffix)] + suffix
        else:
            base = name

        candidate = base
        counter = 1
        while candidate in used_names:
            suffix = f"#{counter}"
            candidate = base[: MAX_KNOWN_STRING_CHARS - len(suffix)] + suffix
            counter += 1
        used_names.add(candidate)
        return candidate

    def _truncated(self, type_name: str, reason: str) -> _AnalyzedValue:
        return _AnalyzedValue(
            type_name,
            {"type": type_name, "truncated": reason},
            {"$truncated": reason},
            True,
        )

    def limits(self) -> list[str]:
        limits = list(_BASE_LIMITS)
        if self.depth_limit_hit:
            limits.append("depth limit reached")
        if self.node_limit_hit:
            limits.append("node limit reached")
        if self.string_truncated:
            limits.append("string preview truncated")
        if self.collection_truncated:
            limits.append("collection preview truncated")
        if self.field_name_truncated:
            limits.append("field name preview truncated")
        return limits


def _json_type_name(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    if isinstance(value, Mapping):
        return "object"
    return type(value).__name__


def _composition_field(structure: Mapping[str, Any]) -> dict[str, Any]:
    summary: dict[str, Any] = {"type": structure["type"]}
    for key in ("length", "field_count"):
        if key in structure:
            summary[key] = structure[key]
    if "truncated" in structure:
        summary["truncated"] = structure["truncated"]
    return summary


class LocalMinimalProcessor:
    """First-generation deterministic structural processor."""

    def __init__(self, identity: ProcessorIdentity | None = None) -> None:
        selected = (
            LOCAL_MINIMAL_PROCESSOR_IDENTITY if identity is None else identity
        )
        if not isinstance(selected, ProcessorIdentity):
            raise CognitionContractError(
                "identity: must be a ProcessorIdentity"
            )
        if selected.processor_kind != COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL:
            raise CognitionContractError(
                "identity: must describe the local-minimal processor kind"
            )
        self._identity = selected

    @property
    def identity(self) -> ProcessorIdentity:
        return self._identity

    def represent(
        self,
        observation: Observation,
        input_content: InputContent,
    ) -> Representation:
        validate_processor_input(observation, input_content)

        try:
            parsed = json.loads(input_content.payload_json)
        except (TypeError, ValueError) as exc:
            raise CognitionContractError(
                f"payload_json: cannot parse JSON: {exc}"
            ) from exc
        if not isinstance(parsed, Mapping):
            raise CognitionContractError(
                "payload_json: top-level JSON value must be an object"
            )

        analyzer = _Analyzer()
        root = analyzer.analyze(parsed, depth=1)
        root_structure = root.structure
        root_fields = root_structure.get("fields", {})
        if not isinstance(root_fields, Mapping):
            raise CognitionContractError(
                "composition: root structure fields must be an object"
            )

        composition = {
            "input_form": "json_object",
            "top_level_type": "object",
            "field_count": len(parsed),
            "analyzed_field_count": len(root_fields),
            "fields_truncated": bool(root_structure.get("fields_truncated", False)),
            "fields": {
                name: _composition_field(field_structure)
                for name, field_structure in root_fields.items()
            },
            "analyzed_node_count": analyzer.analyzed_nodes,
        }

        limits = analyzer.limits()
        known_content = root.known
        if not isinstance(known_content, Mapping):
            raise CognitionContractError(
                "known_content: root known content must be an object"
            )

        payload = self._representation_payload(
            observation=observation,
            composition=composition,
            structure=root_structure,
            known_content=known_content,
            undetermined=list(_BASE_UNDETERMINED),
            limits=limits,
        )

        if self._fits(payload):
            return Representation.from_dict(payload)

        return Representation.from_dict(
            self._compacted_payload(
                payload=payload,
                input_field_count=len(parsed),
                input_field_analyzed=len(root_fields),
            )
        )

    def _representation_payload(
        self,
        *,
        observation: Observation,
        composition: Mapping[str, Any],
        structure: Mapping[str, Any],
        known_content: Mapping[str, Any],
        undetermined: list[str],
        limits: list[str],
    ) -> dict[str, Any]:
        return {
            "schema": COGNITION_SCHEMA_VERSION,
            "input_id": observation.input_id,
            "input_kind": observation.input_kind,
            "input_source": dict(observation.input_source),
            "composition": dict(composition),
            "structure": dict(structure),
            "known_content": dict(known_content),
            "undetermined": list(undetermined),
            "limits": list(limits),
            "processor": self._identity.to_dict(),
            "understanding": {"status": UNDERSTANDING_STATUS_NOT_ATTEMPTED},
        }

    @staticmethod
    def _fits(payload: Mapping[str, Any]) -> bool:
        size = len(canonical_json(payload).encode("utf-8"))
        return size <= MAX_REPRESENTATION_BYTES

    def _compacted_payload(
        self,
        *,
        payload: Mapping[str, Any],
        input_field_count: int,
        input_field_analyzed: int,
    ) -> dict[str, Any]:
        base_limits = list(payload["limits"])
        output_limits = base_limits + [
            "representation output limit reached",
            "known content omitted for output limit",
        ]
        compact_known = {
            "omitted": "representation_output_limit",
            "top_level_type": "object",
            "field_count": input_field_count,
            "analyzed_field_count": input_field_analyzed,
        }
        compact_structure = {
            "type": "object",
            "field_count": input_field_count,
            "fields_truncated": True,
            "omitted": "representation_output_limit",
        }
        compact_composition = {
            "input_form": "json_object",
            "top_level_type": "object",
            "field_count": input_field_count,
            "omitted": "representation_output_limit",
        }

        candidates = [
            {
                **payload,
                "known_content": compact_known,
                "limits": output_limits,
            },
            {
                **payload,
                "known_content": compact_known,
                "structure": compact_structure,
                "limits": output_limits + ["structure omitted for output limit"],
            },
            {
                **payload,
                "composition": compact_composition,
                "known_content": compact_known,
                "structure": compact_structure,
                "limits": output_limits
                + [
                    "structure omitted for output limit",
                    "composition omitted for output limit",
                ],
            },
        ]
        for candidate in candidates:
            if self._fits(candidate):
                return candidate
        raise CognitionContractError(
            "representation: canonical JSON cannot fit within the output limit"
        )


__all__ = [
    "LOCAL_MINIMAL_CONFIG",
    "LOCAL_MINIMAL_PROCESSOR_IDENTITY",
    "LocalMinimalProcessor",
]
