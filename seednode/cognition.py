"""First-generation minimal cognition data contracts.

This module defines only data structures, contract validation, and canonical
JSON helpers. It does not implement a cognition processor, a cognition service,
a runtime loop, or storage writes.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from hashlib import sha256 as _sha256
import json
import math
from typing import Any, Final, Protocol, Self, runtime_checkable


COGNITION_SCHEMA_VERSION: Final[int] = 1
COGNITION_PROCESSOR_SCHEMA_VERSION: Final[int] = 1
COGNITION_RESULT_SCHEMA_VERSION: Final[int] = 1

COGNITION_INPUT_OBSERVED_EVENT_TYPE: Final[str] = "cognition.input.observed"
COGNITION_REPRESENTATION_FORMED_EVENT_TYPE: Final[str] = (
    "cognition.representation.formed"
)
COGNITION_REPRESENTATION_MEMORY_KIND: Final[str] = "cognition.representation"
COGNITION_MECHANISM_KIND: Final[str] = "cognition.process"
COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL: Final[str] = "local-minimal"
UNDERSTANDING_STATUS_NOT_ATTEMPTED: Final[str] = "not_attempted"

REPRESENTATION_REQUIRED_REGIONS: Final[tuple[str, ...]] = (
    "composition",
    "structure",
    "known_content",
    "undetermined",
    "limits",
)

MAX_INPUT_PAYLOAD_BYTES: Final[int] = 65_536
MAX_INPUT_DEPTH: Final[int] = 16
MAX_INPUT_NODES: Final[int] = 2_048
MAX_KNOWN_STRING_CHARS: Final[int] = 512
MAX_COLLECTION_PREVIEW_ITEMS: Final[int] = 64
MAX_REPRESENTATION_BYTES: Final[int] = 131_072

_SHA256_PREFIX: Final[str] = "sha256:"
_HEX_DIGITS: Final[frozenset[str]] = frozenset("0123456789abcdef")


class CognitionContractError(ValueError):
    """Raised when a cognition data contract is incomplete or malformed."""


def _fail(path: str, message: str) -> None:
    raise CognitionContractError(f"{path}: {message}")


def _require_mapping(value: Any, path: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        _fail(path, "must be a JSON object")
    if not all(isinstance(key, str) for key in value):
        _fail(path, "object keys must be strings")
    return value


def _require_exact_keys(
    value: Any,
    required: frozenset[str],
    path: str,
) -> Mapping[str, Any]:
    mapping = _require_mapping(value, path)
    actual = set(mapping)
    missing = required - actual
    extra = actual - required
    if missing:
        _fail(path, "missing required fields: " + ", ".join(sorted(missing)))
    if extra:
        _fail(path, "unexpected fields: " + ", ".join(sorted(extra)))
    return mapping


def _require_non_empty_string(value: Any, path: str) -> str:
    if not isinstance(value, str):
        _fail(path, "must be a string")
    if not value.strip():
        _fail(path, "must not be empty")
    return value


def _require_optional_string(value: Any, path: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        _fail(path, "must be a string or null")
    return value


def _require_int(value: Any, path: str, *, minimum: int | None = None) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        _fail(path, "must be an integer")
    if minimum is not None and value < minimum:
        _fail(path, f"must be at least {minimum}")
    return value


def _require_schema_version(value: Any, path: str = "schema") -> int:
    version = _require_int(value, path)
    if version != COGNITION_SCHEMA_VERSION:
        _fail(path, f"must be {COGNITION_SCHEMA_VERSION}")
    return version


def _require_digest(value: Any, path: str) -> str:
    if not isinstance(value, str):
        _fail(path, "must be a sha256 string")
    if not value.startswith(_SHA256_PREFIX):
        _fail(path, "must start with sha256:")
    hex_part = value[len(_SHA256_PREFIX) :]
    if len(hex_part) != 64 or any(character not in _HEX_DIGITS for character in hex_part):
        _fail(path, "must contain 64 lowercase hexadecimal characters")
    return value


def _require_timestamp(value: Any, path: str) -> str:
    return _require_non_empty_string(value, path)


def _ensure_unicode_string(value: str, path: str) -> str:
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise CognitionContractError(
            f"{path}: contains an unpaired Unicode surrogate"
        ) from exc
    return value


def _json_copy(value: Any, path: str) -> Any:
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            _fail(path, "non-finite numbers are not valid JSON")
        return value
    if isinstance(value, str):
        return _ensure_unicode_string(value, path)
    if isinstance(value, Mapping):
        result: dict[str, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                _fail(path, "object keys must be strings")
            _ensure_unicode_string(key, path)
            result[key] = _json_copy(item, f"{path}.{key}")
        return result
    if isinstance(value, list):
        return [_json_copy(item, f"{path}[{index}]") for index, item in enumerate(value)]
    _fail(path, "value is outside the JSON data boundary")


def _reject_json_constant(value: str) -> Any:
    raise CognitionContractError(
        f"payload_json: non-standard JSON constant {value!r} is not allowed"
    )


def _require_json_mapping(value: Any, path: str) -> dict[str, Any]:
    mapping = _require_mapping(value, path)
    copied = _json_copy(mapping, path)
    if not isinstance(copied, dict):
        _fail(path, "must be a JSON object")
    return copied


def _require_non_empty_json_mapping(value: Any, path: str) -> dict[str, Any]:
    copied = _require_json_mapping(value, path)
    if not copied:
        _fail(path, "must not be empty")
    return copied


def _require_string_list(value: Any, path: str, *, non_empty: bool) -> list[str]:
    if not isinstance(value, list):
        _fail(path, "must be a JSON array of strings")
    if non_empty and not value:
        _fail(path, "must not be empty")
    result: list[str] = []
    for index, item in enumerate(value):
        if not isinstance(item, str):
            _fail(f"{path}[{index}]", "must be a string")
        _ensure_unicode_string(item, f"{path}[{index}]")
        if not item.strip():
            _fail(f"{path}[{index}]", "must not be empty")
        result.append(item)
    return result


def canonical_json(value: Any) -> str:
    """Return the contract's canonical JSON text for a JSON-compatible value."""

    normalized = _json_copy(value, "value")
    try:
        return json.dumps(
            normalized,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise CognitionContractError(f"value: cannot serialize as canonical JSON: {exc}") from exc


def sha256_digest(value: Any) -> str:
    """Return the canonical JSON SHA-256 digest of a JSON-compatible value."""

    digest = _sha256(canonical_json(value).encode("utf-8")).hexdigest()
    return f"{_SHA256_PREFIX}{digest}"


@dataclass(frozen=True)
class ProcessorIdentity:
    mechanism_id: str
    name: str
    version: str
    processor_kind: str
    processor_schema: int
    result_schema: int
    config_digest: str

    def __post_init__(self) -> None:
        _require_non_empty_string(self.mechanism_id, "mechanism_id")
        _require_non_empty_string(self.name, "name")
        _require_non_empty_string(self.version, "version")
        _require_non_empty_string(self.processor_kind, "processor_kind")
        _require_int(self.processor_schema, "processor_schema", minimum=1)
        _require_int(self.result_schema, "result_schema", minimum=1)
        _require_digest(self.config_digest, "config_digest")

    def to_dict(self) -> dict[str, Any]:
        return {
            "mechanism_id": self.mechanism_id,
            "name": self.name,
            "version": self.version,
            "processor_kind": self.processor_kind,
            "processor_schema": self.processor_schema,
            "result_schema": self.result_schema,
            "config_digest": self.config_digest,
        }

    def to_json(self) -> str:
        return canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> Self:
        mapping = _require_exact_keys(
            value,
            frozenset(
                {
                    "mechanism_id",
                    "name",
                    "version",
                    "processor_kind",
                    "processor_schema",
                    "result_schema",
                    "config_digest",
                }
            ),
            "processor_identity",
        )
        return cls(
            mechanism_id=mapping["mechanism_id"],
            name=mapping["name"],
            version=mapping["version"],
            processor_kind=mapping["processor_kind"],
            processor_schema=mapping["processor_schema"],
            result_schema=mapping["result_schema"],
            config_digest=mapping["config_digest"],
        )


@dataclass(frozen=True)
class InputSnapshot:
    input_id: str
    kind: str
    payload_digest: str
    source_type: str | None
    source_id: str | None
    received_at: str

    def __post_init__(self) -> None:
        _require_non_empty_string(self.input_id, "input_id")
        _require_non_empty_string(self.kind, "kind")
        _require_digest(self.payload_digest, "payload_digest")
        _require_optional_string(self.source_type, "source_type")
        _require_optional_string(self.source_id, "source_id")
        _require_timestamp(self.received_at, "received_at")

    def to_dict(self) -> dict[str, Any]:
        return {
            "input_id": self.input_id,
            "kind": self.kind,
            "payload_digest": self.payload_digest,
            "source_type": self.source_type,
            "source_id": self.source_id,
            "received_at": self.received_at,
        }

    def to_json(self) -> str:
        return canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> Self:
        mapping = _require_exact_keys(
            value,
            frozenset(
                {
                    "input_id",
                    "kind",
                    "payload_digest",
                    "source_type",
                    "source_id",
                    "received_at",
                }
            ),
            "input_snapshot",
        )
        return cls(
            input_id=mapping["input_id"],
            kind=mapping["kind"],
            payload_digest=mapping["payload_digest"],
            source_type=mapping["source_type"],
            source_id=mapping["source_id"],
            received_at=mapping["received_at"],
        )


@dataclass(frozen=True)
class InputContent:
    input_id: str
    process_id: str
    kind: str
    payload_json: str
    payload_digest: str

    def __post_init__(self) -> None:
        _require_non_empty_string(self.input_id, "input_id")
        _require_non_empty_string(self.process_id, "process_id")
        _require_non_empty_string(self.kind, "kind")
        if not isinstance(self.payload_json, str):
            _fail("payload_json", "must be a canonical JSON string, not a mapping")
        _ensure_unicode_string(self.payload_json, "payload_json")
        payload_bytes = self.payload_json.encode("utf-8")
        if len(payload_bytes) > MAX_INPUT_PAYLOAD_BYTES:
            _fail(
                "payload_json",
                f"UTF-8 size exceeds {MAX_INPUT_PAYLOAD_BYTES} bytes",
            )
        _require_digest(self.payload_digest, "payload_digest")
        actual_digest = f"{_SHA256_PREFIX}{_sha256(payload_bytes).hexdigest()}"
        if self.payload_digest != actual_digest:
            _fail("payload_digest", "does not match payload_json UTF-8 bytes")

        try:
            parsed = json.loads(
                self.payload_json,
                parse_constant=_reject_json_constant,
            )
        except CognitionContractError:
            raise
        except (json.JSONDecodeError, ValueError) as exc:
            raise CognitionContractError(
                f"payload_json: must be valid JSON: {exc}"
            ) from exc

        if not isinstance(parsed, Mapping):
            _fail("payload_json", "top-level JSON value must be an object")

        if canonical_json(parsed) != self.payload_json:
            _fail("payload_json", "must be canonical JSON text")

    def to_dict(self) -> dict[str, Any]:
        return {
            "input_id": self.input_id,
            "process_id": self.process_id,
            "kind": self.kind,
            "payload_json": self.payload_json,
            "payload_digest": self.payload_digest,
        }

    def to_json(self) -> str:
        return canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> Self:
        mapping = _require_exact_keys(
            value,
            frozenset(
                {
                    "input_id",
                    "process_id",
                    "kind",
                    "payload_json",
                    "payload_digest",
                }
            ),
            "input_content",
        )
        return cls(
            input_id=mapping["input_id"],
            process_id=mapping["process_id"],
            kind=mapping["kind"],
            payload_json=mapping["payload_json"],
            payload_digest=mapping["payload_digest"],
        )


@dataclass(frozen=True)
class MechanismSnapshot:
    mechanism_id: str
    kind: str
    status: str
    version: str
    config_digest: str
    processor_identity: ProcessorIdentity

    def __post_init__(self) -> None:
        _require_non_empty_string(self.mechanism_id, "mechanism_id")
        if self.kind != COGNITION_MECHANISM_KIND:
            _fail("kind", f"must be {COGNITION_MECHANISM_KIND}")
        _require_non_empty_string(self.status, "status")
        _require_non_empty_string(self.version, "version")
        _require_digest(self.config_digest, "config_digest")
        if not isinstance(self.processor_identity, ProcessorIdentity):
            _fail("processor_identity", "must be a ProcessorIdentity")
        if self.processor_identity.mechanism_id != self.mechanism_id:
            _fail("processor_identity.mechanism_id", "must match mechanism_id")
        if self.processor_identity.version != self.version:
            _fail("processor_identity.version", "must match version")
        if self.processor_identity.config_digest != self.config_digest:
            _fail(
                "processor_identity.config_digest",
                "must match config_digest",
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "mechanism_id": self.mechanism_id,
            "kind": self.kind,
            "status": self.status,
            "version": self.version,
            "config_digest": self.config_digest,
            "processor_identity": self.processor_identity.to_dict(),
        }

    def to_json(self) -> str:
        return canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> Self:
        mapping = _require_exact_keys(
            value,
            frozenset(
                {
                    "mechanism_id",
                    "kind",
                    "status",
                    "version",
                    "config_digest",
                    "processor_identity",
                }
            ),
            "mechanism_snapshot",
        )
        processor_identity = mapping["processor_identity"]
        if not isinstance(processor_identity, Mapping):
            _fail(
                "mechanism_snapshot.processor_identity",
                "must be a JSON object",
            )
        return cls(
            mechanism_id=mapping["mechanism_id"],
            kind=mapping["kind"],
            status=mapping["status"],
            version=mapping["version"],
            config_digest=mapping["config_digest"],
            processor_identity=ProcessorIdentity.from_dict(processor_identity),
        )


@dataclass(frozen=True)
class Observation:
    schema: int
    input_id: str
    input_kind: str
    input_source: Mapping[str, Any]
    received_at: str
    observed_at: str
    input_digest: str
    input_shape: Mapping[str, Any]
    producer: Mapping[str, Any]

    def __post_init__(self) -> None:
        _require_schema_version(self.schema)
        _require_non_empty_string(self.input_id, "input_id")
        _require_non_empty_string(self.input_kind, "input_kind")
        _require_timestamp(self.received_at, "received_at")
        _require_timestamp(self.observed_at, "observed_at")
        _require_digest(self.input_digest, "input_digest")

        input_source = _require_exact_keys(
            self.input_source,
            frozenset({"source_type", "source_id"}),
            "input_source",
        )
        _require_optional_string(input_source["source_type"], "input_source.source_type")
        _require_optional_string(input_source["source_id"], "input_source.source_id")

        input_shape = _require_exact_keys(
            self.input_shape,
            frozenset({"top_level_type", "field_count"}),
            "input_shape",
        )
        _require_non_empty_string(
            input_shape["top_level_type"],
            "input_shape.top_level_type",
        )
        _require_int(input_shape["field_count"], "input_shape.field_count", minimum=0)

        producer = _require_exact_keys(
            self.producer,
            frozenset(
                {
                    "mechanism_id",
                    "mechanism_name",
                    "mechanism_version",
                    "runtime_instance_id",
                }
            ),
            "producer",
        )
        _require_non_empty_string(producer["mechanism_id"], "producer.mechanism_id")
        _require_non_empty_string(producer["mechanism_name"], "producer.mechanism_name")
        _require_non_empty_string(
            producer["mechanism_version"],
            "producer.mechanism_version",
        )
        _require_non_empty_string(
            producer["runtime_instance_id"],
            "producer.runtime_instance_id",
        )

        object.__setattr__(self, "input_source", dict(input_source))
        object.__setattr__(self, "input_shape", dict(input_shape))
        object.__setattr__(self, "producer", dict(producer))

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "input_id": self.input_id,
            "input_kind": self.input_kind,
            "input_source": dict(self.input_source),
            "received_at": self.received_at,
            "observed_at": self.observed_at,
            "input_digest": self.input_digest,
            "input_shape": dict(self.input_shape),
            "producer": dict(self.producer),
        }

    def to_json(self) -> str:
        return canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> Self:
        mapping = _require_exact_keys(
            value,
            frozenset(
                {
                    "schema",
                    "input_id",
                    "input_kind",
                    "input_source",
                    "received_at",
                    "observed_at",
                    "input_digest",
                    "input_shape",
                    "producer",
                }
            ),
            "observation",
        )
        return cls(
            schema=mapping["schema"],
            input_id=mapping["input_id"],
            input_kind=mapping["input_kind"],
            input_source=mapping["input_source"],
            received_at=mapping["received_at"],
            observed_at=mapping["observed_at"],
            input_digest=mapping["input_digest"],
            input_shape=mapping["input_shape"],
            producer=mapping["producer"],
        )


@dataclass(frozen=True)
class Representation:
    schema: int
    input_id: str
    input_kind: str
    input_source: Mapping[str, Any]
    composition: Mapping[str, Any]
    structure: Mapping[str, Any]
    known_content: Mapping[str, Any]
    undetermined: list[str]
    limits: list[str]
    processor: ProcessorIdentity
    understanding: Mapping[str, Any]

    def __post_init__(self) -> None:
        _require_schema_version(self.schema)
        _require_non_empty_string(self.input_id, "input_id")
        _require_non_empty_string(self.input_kind, "input_kind")

        input_source = _require_exact_keys(
            self.input_source,
            frozenset({"source_type", "source_id"}),
            "input_source",
        )
        _require_optional_string(input_source["source_type"], "input_source.source_type")
        _require_optional_string(input_source["source_id"], "input_source.source_id")

        composition = _require_non_empty_json_mapping(self.composition, "composition")
        structure = _require_non_empty_json_mapping(self.structure, "structure")
        known_content = _require_json_mapping(self.known_content, "known_content")
        undetermined = _require_string_list(
            self.undetermined,
            "undetermined",
            non_empty=True,
        )
        limits = _require_string_list(self.limits, "limits", non_empty=True)

        if not isinstance(self.processor, ProcessorIdentity):
            _fail("processor", "must be a ProcessorIdentity")

        understanding = _require_exact_keys(
            self.understanding,
            frozenset({"status"}),
            "understanding",
        )
        if understanding["status"] != UNDERSTANDING_STATUS_NOT_ATTEMPTED:
            _fail(
                "understanding.status",
                f"must be {UNDERSTANDING_STATUS_NOT_ATTEMPTED}",
            )

        object.__setattr__(self, "input_source", dict(input_source))
        object.__setattr__(self, "composition", composition)
        object.__setattr__(self, "structure", structure)
        object.__setattr__(self, "known_content", known_content)
        object.__setattr__(self, "undetermined", undetermined)
        object.__setattr__(self, "limits", limits)
        object.__setattr__(self, "understanding", {"status": understanding["status"]})

        serialized = self.to_json().encode("utf-8")
        if len(serialized) > MAX_REPRESENTATION_BYTES:
            _fail(
                "representation",
                f"canonical JSON exceeds {MAX_REPRESENTATION_BYTES} bytes",
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "input_id": self.input_id,
            "input_kind": self.input_kind,
            "input_source": dict(self.input_source),
            "composition": _json_copy(self.composition, "composition"),
            "structure": _json_copy(self.structure, "structure"),
            "known_content": _json_copy(self.known_content, "known_content"),
            "undetermined": list(self.undetermined),
            "limits": list(self.limits),
            "processor": self.processor.to_dict(),
            "understanding": {"status": self.understanding["status"]},
        }

    def to_json(self) -> str:
        return canonical_json(self.to_dict())

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> Self:
        mapping = _require_exact_keys(
            value,
            frozenset(
                {
                    "schema",
                    "input_id",
                    "input_kind",
                    "input_source",
                    "composition",
                    "structure",
                    "known_content",
                    "undetermined",
                    "limits",
                    "processor",
                    "understanding",
                }
            ),
            "representation",
        )
        processor = mapping["processor"]
        if not isinstance(processor, Mapping):
            _fail("representation.processor", "must be a JSON object")
        return cls(
            schema=mapping["schema"],
            input_id=mapping["input_id"],
            input_kind=mapping["input_kind"],
            input_source=mapping["input_source"],
            composition=mapping["composition"],
            structure=mapping["structure"],
            known_content=mapping["known_content"],
            undetermined=mapping["undetermined"],
            limits=mapping["limits"],
            processor=ProcessorIdentity.from_dict(processor),
            understanding=mapping["understanding"],
        )


@runtime_checkable
class CognitionProcessor(Protocol):
    """First-generation processor call contract.

    Implementations receive already-validated Observation and InputContent
    contracts and return a Representation. They do not receive Storage,
    database connections, the Node Runtime, or the Harness.
    """

    @property
    def identity(self) -> ProcessorIdentity:
        ...

    def represent(
        self,
        observation: Observation,
        input_content: InputContent,
    ) -> Representation:
        ...


def validate_processor_input(
    observation: Observation,
    input_content: InputContent,
) -> None:
    if not isinstance(observation, Observation):
        _fail("observation", "must be an Observation")
    if not isinstance(input_content, InputContent):
        _fail("input_content", "must be an InputContent")
    if observation.input_id != input_content.input_id:
        _fail("input_id", "Observation and InputContent must match")
    if observation.input_kind != input_content.kind:
        _fail("kind", "Observation.input_kind and InputContent.kind must match")
    if observation.input_digest != input_content.payload_digest:
        _fail(
            "input_digest",
            "Observation.input_digest and InputContent.payload_digest must match",
        )


def validate_processor_identity(
    value: Mapping[str, Any] | ProcessorIdentity,
) -> ProcessorIdentity:
    if isinstance(value, ProcessorIdentity):
        return value
    return ProcessorIdentity.from_dict(value)


def validate_input_snapshot(value: Mapping[str, Any] | InputSnapshot) -> InputSnapshot:
    if isinstance(value, InputSnapshot):
        return value
    return InputSnapshot.from_dict(value)


def validate_mechanism_snapshot(
    value: Mapping[str, Any] | MechanismSnapshot,
) -> MechanismSnapshot:
    if isinstance(value, MechanismSnapshot):
        return value
    return MechanismSnapshot.from_dict(value)


def validate_observation(value: Mapping[str, Any] | Observation) -> Observation:
    if isinstance(value, Observation):
        return value
    return Observation.from_dict(value)


def validate_representation(
    value: Mapping[str, Any] | Representation,
) -> Representation:
    if isinstance(value, Representation):
        return value
    return Representation.from_dict(value)


__all__ = [
    "COGNITION_INPUT_OBSERVED_EVENT_TYPE",
    "COGNITION_MECHANISM_KIND",
    "COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL",
    "COGNITION_PROCESSOR_SCHEMA_VERSION",
    "COGNITION_REPRESENTATION_FORMED_EVENT_TYPE",
    "COGNITION_REPRESENTATION_MEMORY_KIND",
    "COGNITION_RESULT_SCHEMA_VERSION",
    "COGNITION_SCHEMA_VERSION",
    "CognitionContractError",
    "CognitionProcessor",
    "InputContent",
    "InputSnapshot",
    "MAX_COLLECTION_PREVIEW_ITEMS",
    "MAX_INPUT_DEPTH",
    "MAX_INPUT_NODES",
    "MAX_INPUT_PAYLOAD_BYTES",
    "MAX_KNOWN_STRING_CHARS",
    "MAX_REPRESENTATION_BYTES",
    "MechanismSnapshot",
    "Observation",
    "ProcessorIdentity",
    "REPRESENTATION_REQUIRED_REGIONS",
    "Representation",
    "UNDERSTANDING_STATUS_NOT_ATTEMPTED",
    "canonical_json",
    "sha256_digest",
    "validate_input_snapshot",
    "validate_mechanism_snapshot",
    "validate_observation",
    "validate_processor_identity",
    "validate_processor_input",
    "validate_representation",
]
