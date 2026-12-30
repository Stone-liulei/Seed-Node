"""Data contract tests for the first-generation minimal cognition interfaces."""

from __future__ import annotations

import copy
from dataclasses import FrozenInstanceError
from hashlib import sha256
import inspect
import json
import unittest
from typing import get_type_hints

from seednode.cognition import (
    COGNITION_INPUT_OBSERVED_EVENT_TYPE,
    COGNITION_MECHANISM_KIND,
    COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
    COGNITION_REPRESENTATION_FORMED_EVENT_TYPE,
    COGNITION_REPRESENTATION_MEMORY_KIND,
    MAX_INPUT_PAYLOAD_BYTES,
    MAX_REPRESENTATION_BYTES,
    UNDERSTANDING_STATUS_NOT_ATTEMPTED,
    CognitionContractError,
    CognitionProcessor,
    InputContent,
    InputSnapshot,
    MechanismSnapshot,
    Observation,
    ProcessorIdentity,
    Representation,
    canonical_json,
    sha256_digest,
    validate_input_snapshot,
    validate_mechanism_snapshot,
    validate_observation,
    validate_processor_identity,
    validate_processor_input,
    validate_representation,
)


def _digest(character: str = "a") -> str:
    return "sha256:" + (character * 64)


def _digest_text(value: str) -> str:
    return "sha256:" + sha256(value.encode("utf-8")).hexdigest()


class CognitionContractTests(unittest.TestCase):
    def setUp(self) -> None:
        self.processor_identity = ProcessorIdentity(
            mechanism_id="mechanism-1",
            name="local-minimal",
            version="1",
            processor_kind=COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL,
            processor_schema=1,
            result_schema=1,
            config_digest=_digest("c"),
        )
        self.input_source = {
            "source_type": "environment",
            "source_id": "environment-1",
        }
        self.observation = {
            "schema": 1,
            "input_id": "input-1",
            "input_kind": "message",
            "input_source": self.input_source,
            "received_at": "2026-12-23T00:00:00+00:00",
            "observed_at": "2026-12-23T00:00:01+00:00",
            "input_digest": _digest("b"),
            "input_shape": {
                "top_level_type": "object",
                "field_count": 1,
            },
            "producer": {
                "mechanism_id": "mechanism-1",
                "mechanism_name": "local-minimal",
                "mechanism_version": "1",
                "runtime_instance_id": "run-1",
            },
        }
        self.representation = {
            "schema": 1,
            "input_id": "input-1",
            "input_kind": "message",
            "input_source": self.input_source,
            "composition": {
                "top_level_type": "object",
                "fields": {
                    "text": {
                        "type": "string",
                        "length": 5,
                    }
                },
            },
            "structure": {
                "type": "object",
                "properties": {
                    "text": {
                        "type": "string",
                    }
                },
            },
            "known_content": {"text": "hello"},
            "undetermined": ["semantic_meaning"],
            "limits": ["no external model"],
            "processor": self.processor_identity.to_dict(),
            "understanding": {"status": UNDERSTANDING_STATUS_NOT_ATTEMPTED},
        }
        self.input_snapshot = {
            "input_id": "input-1",
            "kind": "message",
            "payload_digest": _digest("d"),
            "source_type": "environment",
            "source_id": "environment-1",
            "received_at": "2026-12-23T00:00:00+00:00",
        }
        self.payload_json = canonical_json({"text": "hello"})
        self.payload_digest = sha256_digest({"text": "hello"})
        self.input_content_data = {
            "input_id": "input-1",
            "process_id": "process-1",
            "kind": "message",
            "payload_json": self.payload_json,
            "payload_digest": self.payload_digest,
        }
        self.bound_observation = copy.deepcopy(self.observation)
        self.bound_observation["input_digest"] = self.payload_digest
        self.mechanism_snapshot = {
            "mechanism_id": "mechanism-1",
            "kind": COGNITION_MECHANISM_KIND,
            "status": "active",
            "version": "1",
            "config_digest": _digest("c"),
            "processor_identity": self.processor_identity.to_dict(),
        }

    def test_contract_constants(self) -> None:
        self.assertEqual(COGNITION_INPUT_OBSERVED_EVENT_TYPE, "cognition.input.observed")
        self.assertEqual(
            COGNITION_REPRESENTATION_FORMED_EVENT_TYPE,
            "cognition.representation.formed",
        )
        self.assertEqual(
            COGNITION_REPRESENTATION_MEMORY_KIND,
            "cognition.representation",
        )
        self.assertEqual(COGNITION_MECHANISM_KIND, "cognition.process")
        self.assertEqual(COGNITION_PROCESSOR_KIND_LOCAL_MINIMAL, "local-minimal")
        self.assertEqual(UNDERSTANDING_STATUS_NOT_ATTEMPTED, "not_attempted")

    def test_observation_fields_and_round_trip(self) -> None:
        observation = Observation.from_dict(self.observation)
        self.assertEqual(observation.schema, 1)
        self.assertEqual(observation.input_id, "input-1")
        self.assertEqual(observation.input_kind, "message")
        self.assertEqual(observation.input_source, self.input_source)
        self.assertEqual(observation.producer["runtime_instance_id"], "run-1")
        self.assertEqual(observation.to_dict(), self.observation)
        self.assertEqual(validate_observation(self.observation), observation)
        self.assertEqual(json.loads(observation.to_json()), self.observation)

    def test_observation_rejects_missing_required_fields(self) -> None:
        required = set(self.observation)
        for field in required:
            payload = copy.deepcopy(self.observation)
            del payload[field]
            with self.subTest(field=field):
                with self.assertRaises(CognitionContractError):
                    validate_observation(payload)

    def test_observation_rejects_wrong_types(self) -> None:
        cases = {
            "schema": True,
            "input_id": 1,
            "input_kind": None,
            "input_source": [],
            "received_at": None,
            "observed_at": 1,
            "input_digest": "not-a-digest",
            "input_shape": {"top_level_type": "object", "field_count": "1"},
            "producer": "not-an-object",
        }
        for field, value in cases.items():
            payload = copy.deepcopy(self.observation)
            payload[field] = value
            with self.subTest(field=field, value=value):
                with self.assertRaises(CognitionContractError):
                    validate_observation(payload)

    def test_observation_rejects_extra_fields(self) -> None:
        payload = copy.deepcopy(self.observation)
        payload["unexpected"] = "value"
        with self.assertRaises(CognitionContractError):
            validate_observation(payload)

    def test_observation_rejects_invalid_nested_fields(self) -> None:
        cases = [
            ("input_source", {"source_type": "environment"}),
            ("input_source", {"source_type": "environment", "source_id": 1}),
            ("input_shape", {"top_level_type": "object", "field_count": -1}),
            ("input_shape", {"top_level_type": "object", "field_count": True}),
            ("input_shape", {"top_level_type": "", "field_count": 1}),
            ("producer", {"mechanism_id": "mechanism-1"}),
            ("producer", {
                "mechanism_id": "",
                "mechanism_name": "local-minimal",
                "mechanism_version": "1",
                "runtime_instance_id": "run-1",
            }),
        ]
        for field, value in cases:
            payload = copy.deepcopy(self.observation)
            payload[field] = value
            with self.subTest(field=field, value=value):
                with self.assertRaises(CognitionContractError):
                    validate_observation(payload)

    def test_observation_allows_null_source_fields(self) -> None:
        payload = copy.deepcopy(self.observation)
        payload["input_source"] = {"source_type": None, "source_id": None}
        observation = validate_observation(payload)
        self.assertEqual(observation.input_source, {"source_type": None, "source_id": None})

    def test_processor_identity_fields(self) -> None:
        identity = ProcessorIdentity.from_dict(self.processor_identity.to_dict())
        self.assertEqual(identity, self.processor_identity)
        self.assertEqual(validate_processor_identity(identity), identity)
        self.assertEqual(identity.to_dict(), self.processor_identity.to_dict())
        self.assertEqual(json.loads(identity.to_json()), self.processor_identity.to_dict())

    def test_processor_identity_rejects_missing_and_invalid_fields(self) -> None:
        base = self.processor_identity.to_dict()
        for field in set(base):
            payload = copy.deepcopy(base)
            del payload[field]
            with self.subTest(missing=field):
                with self.assertRaises(CognitionContractError):
                    validate_processor_identity(payload)

        cases = {
            "mechanism_id": "",
            "name": None,
            "version": "",
            "processor_kind": "",
            "processor_schema": True,
            "result_schema": 0,
            "config_digest": _digest("A"),
        }
        for field, value in cases.items():
            payload = copy.deepcopy(base)
            payload[field] = value
            with self.subTest(field=field, value=value):
                with self.assertRaises(CognitionContractError):
                    validate_processor_identity(payload)

    def test_input_snapshot_contract(self) -> None:
        snapshot = validate_input_snapshot(self.input_snapshot)
        self.assertIsInstance(snapshot, InputSnapshot)
        self.assertEqual(snapshot.to_dict(), self.input_snapshot)
        self.assertEqual(json.loads(snapshot.to_json()), self.input_snapshot)

        for field in set(self.input_snapshot):
            payload = copy.deepcopy(self.input_snapshot)
            del payload[field]
            with self.subTest(missing=field):
                with self.assertRaises(CognitionContractError):
                    validate_input_snapshot(payload)

        payload = copy.deepcopy(self.input_snapshot)
        payload["payload_digest"] = "sha256:uppercase"
        with self.assertRaises(CognitionContractError):
            validate_input_snapshot(payload)

    def test_mechanism_snapshot_contract(self) -> None:
        snapshot = validate_mechanism_snapshot(self.mechanism_snapshot)
        self.assertIsInstance(snapshot, MechanismSnapshot)
        self.assertEqual(snapshot.to_dict(), self.mechanism_snapshot)
        self.assertEqual(json.loads(snapshot.to_json()), self.mechanism_snapshot)

        for field in set(self.mechanism_snapshot):
            payload = copy.deepcopy(self.mechanism_snapshot)
            del payload[field]
            with self.subTest(missing=field):
                with self.assertRaises(CognitionContractError):
                    validate_mechanism_snapshot(payload)

    def test_mechanism_snapshot_consistency(self) -> None:
        payload = copy.deepcopy(self.mechanism_snapshot)
        payload["processor_identity"]["mechanism_id"] = "other"
        with self.assertRaises(CognitionContractError):
            validate_mechanism_snapshot(payload)

        payload = copy.deepcopy(self.mechanism_snapshot)
        payload["processor_identity"]["version"] = "2"
        with self.assertRaises(CognitionContractError):
            validate_mechanism_snapshot(payload)

        payload = copy.deepcopy(self.mechanism_snapshot)
        payload["processor_identity"]["config_digest"] = _digest("e")
        with self.assertRaises(CognitionContractError):
            validate_mechanism_snapshot(payload)

        payload = copy.deepcopy(self.mechanism_snapshot)
        payload["kind"] = "other"
        with self.assertRaises(CognitionContractError):
            validate_mechanism_snapshot(payload)

    def test_representation_five_required_regions(self) -> None:
        representation = validate_representation(self.representation)
        self.assertEqual(
            {
                "composition",
                "structure",
                "known_content",
                "undetermined",
                "limits",
            },
            set(representation.to_dict()) & {
                "composition",
                "structure",
                "known_content",
                "undetermined",
                "limits",
            },
        )
        self.assertEqual(representation.input_id, "input-1")
        self.assertEqual(representation.to_dict(), self.representation)
        self.assertEqual(json.loads(representation.to_json()), self.representation)

    def test_representation_rejects_missing_regions(self) -> None:
        for field in (
            "composition",
            "structure",
            "known_content",
            "undetermined",
            "limits",
        ):
            payload = copy.deepcopy(self.representation)
            del payload[field]
            with self.subTest(region=field):
                with self.assertRaises(CognitionContractError):
                    validate_representation(payload)

    def test_representation_rejects_invalid_region_types(self) -> None:
        cases = {
            "composition": [],
            "structure": "not-an-object",
            "known_content": [],
            "undetermined": "semantic_meaning",
            "limits": [1],
        }
        for field, value in cases.items():
            payload = copy.deepcopy(self.representation)
            payload[field] = value
            with self.subTest(field=field, value=value):
                with self.assertRaises(CognitionContractError):
                    validate_representation(payload)

        for field in ("composition", "structure", "undetermined", "limits"):
            payload = copy.deepcopy(self.representation)
            payload[field] = [] if field != "composition" and field != "structure" else {}
            with self.subTest(empty=field):
                with self.assertRaises(CognitionContractError):
                    validate_representation(payload)

    def test_representation_understanding_is_not_semantic_completion(self) -> None:
        payload = copy.deepcopy(self.representation)
        payload["understanding"] = {"status": "complete"}
        with self.assertRaises(CognitionContractError):
            validate_representation(payload)

        payload = copy.deepcopy(self.representation)
        payload["understanding"] = {
            "status": UNDERSTANDING_STATUS_NOT_ATTEMPTED,
            "meaning": "semantic result",
        }
        with self.assertRaises(CognitionContractError):
            validate_representation(payload)

        payload = copy.deepcopy(self.representation)
        payload["understanding"] = {
            "status": "completed",
            "content": "The node understands.",
        }
        with self.assertRaises(CognitionContractError):
            validate_representation(payload)

    def test_representation_rejects_non_json_values(self) -> None:
        payload = copy.deepcopy(self.representation)
        payload["known_content"] = {"value": float("nan")}
        with self.assertRaises(CognitionContractError):
            validate_representation(payload)

        payload = copy.deepcopy(self.representation)
        payload["known_content"] = {"value": ("tuple",)}
        with self.assertRaises(CognitionContractError):
            validate_representation(payload)

    def test_representation_output_size_limit(self) -> None:
        payload = copy.deepcopy(self.representation)
        payload["known_content"] = {"text": "x" * (MAX_REPRESENTATION_BYTES + 1)}
        with self.assertRaises(CognitionContractError):
            validate_representation(payload)

    def test_contract_json_boundary(self) -> None:
        self.assertEqual(canonical_json({"b": 1, "a": 2}), '{"a":2,"b":1}')
        self.assertEqual(
            canonical_json({"z": {"b": 1, "a": 2}}),
            '{"z":{"a":2,"b":1}}',
        )
        self.assertEqual(canonical_json({"é": "你好"}), '{"é":"你好"}')

        for value in (
            {"value": float("nan")},
            {"value": float("inf")},
            {"value": ("tuple",)},
            {"value": object()},
            {"value": {1, 2}},
        ):
            with self.subTest(value=value):
                with self.assertRaises(CognitionContractError):
                    canonical_json(value)

        with self.assertRaises(CognitionContractError):
            canonical_json({"value": "\ud800"})

    def test_sha256_digest(self) -> None:
        self.assertEqual(
            sha256_digest({}),
            "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
        )
        self.assertTrue(sha256_digest({"value": 1}).startswith("sha256:"))
        self.assertEqual(len(sha256_digest({"value": 1})), 71)

    def test_contract_validation_functions(self) -> None:
        identity = validate_processor_identity(self.processor_identity.to_dict())
        observation = validate_observation(self.observation)
        representation = validate_representation(self.representation)
        input_snapshot = validate_input_snapshot(self.input_snapshot)
        mechanism_snapshot = validate_mechanism_snapshot(self.mechanism_snapshot)

        self.assertIsInstance(identity, ProcessorIdentity)
        self.assertIsInstance(observation, Observation)
        self.assertIsInstance(representation, Representation)
        self.assertIsInstance(input_snapshot, InputSnapshot)
        self.assertIsInstance(mechanism_snapshot, MechanismSnapshot)

    def test_input_content_round_trip(self) -> None:
        content = InputContent(**self.input_content_data)
        self.assertEqual(content.input_id, "input-1")
        self.assertEqual(content.process_id, "process-1")
        self.assertEqual(content.kind, "message")
        self.assertEqual(content.payload_json, self.payload_json)
        self.assertEqual(content.payload_digest, self.payload_digest)
        self.assertEqual(content.to_dict(), self.input_content_data)
        self.assertEqual(
            InputContent.from_dict(content.to_dict()),
            content,
        )
        round_trip = InputContent.from_dict(json.loads(content.to_json()))
        self.assertEqual(round_trip, content)

    def test_input_content_is_frozen(self) -> None:
        content = InputContent(**self.input_content_data)
        with self.assertRaises(FrozenInstanceError):
            content.kind = "other"  # type: ignore[misc]

    def test_input_content_rejects_missing_and_empty_identifiers(self) -> None:
        for field in self.input_content_data:
            payload = copy.deepcopy(self.input_content_data)
            del payload[field]
            with self.subTest(missing=field):
                with self.assertRaises(CognitionContractError):
                    InputContent.from_dict(payload)

        for field in ("input_id", "process_id", "kind"):
            payload = copy.deepcopy(self.input_content_data)
            payload[field] = ""
            with self.subTest(empty=field):
                with self.assertRaises(CognitionContractError):
                    InputContent.from_dict(payload)

    def test_input_content_rejects_mutable_mapping_payload(self) -> None:
        payload = copy.deepcopy(self.input_content_data)
        payload["payload_json"] = {"text": "hello"}
        with self.assertRaises(CognitionContractError):
            InputContent.from_dict(payload)

    def test_input_content_rejects_invalid_json(self) -> None:
        for payload_json in ("not json", '{"text":'):
            with self.subTest(payload_json=payload_json):
                with self.assertRaises(CognitionContractError):
                    InputContent(
                        input_id="input-1",
                        process_id="process-1",
                        kind="message",
                        payload_json=payload_json,
                        payload_digest=_digest_text(payload_json),
                    )

    def test_input_content_rejects_noncanonical_json(self) -> None:
        cases = (
            '{"b":1,"a":2}',
            ' {"a":1}',
            '{"a":1}\n',
            '{"a":"\\u0061"}',
            '{"a":1e0}',
        )
        for payload_json in cases:
            with self.subTest(payload_json=payload_json):
                with self.assertRaises(CognitionContractError):
                    InputContent(
                        input_id="input-1",
                        process_id="process-1",
                        kind="message",
                        payload_json=payload_json,
                        payload_digest=_digest_text(payload_json),
                    )

    def test_input_content_digest_validation(self) -> None:
        payload = copy.deepcopy(self.input_content_data)
        payload["payload_digest"] = _digest("0")
        with self.assertRaises(CognitionContractError):
            InputContent.from_dict(payload)

        for digest in ("sha256:" + "A" * 64, "abc", "sha256:1234"):
            payload = copy.deepcopy(self.input_content_data)
            payload["payload_digest"] = digest
            with self.subTest(digest=digest):
                with self.assertRaises(CognitionContractError):
                    InputContent.from_dict(payload)

    def test_input_content_rejects_nonfinite_json_values(self) -> None:
        for payload_json in (
            '{"value":NaN}',
            '{"value":Infinity}',
            '{"value":-Infinity}',
        ):
            with self.subTest(payload_json=payload_json):
                with self.assertRaises(CognitionContractError):
                    InputContent(
                        input_id="input-1",
                        process_id="process-1",
                        kind="message",
                        payload_json=payload_json,
                        payload_digest=_digest_text(payload_json),
                    )

    def test_input_content_rejects_unpaired_surrogate(self) -> None:
        payload_json = '{"value":"\\ud800"}'
        with self.assertRaises(CognitionContractError):
            InputContent(
                input_id="input-1",
                process_id="process-1",
                kind="message",
                payload_json=payload_json,
                payload_digest=_digest_text(payload_json),
            )

    def test_input_content_size_limit(self) -> None:
        payload_json = canonical_json(
            {"value": "x" * (MAX_INPUT_PAYLOAD_BYTES + 1)}
        )
        with self.assertRaises(CognitionContractError):
            InputContent(
                input_id="input-1",
                process_id="process-1",
                kind="message",
                payload_json=payload_json,
                payload_digest=_digest_text(payload_json),
            )

    def test_input_content_rejects_non_object_json(self) -> None:
        for value in ([1, 2], "text", 1, 1.5, True, None):
            payload_json = canonical_json(value)
            with self.subTest(value=value, payload_json=payload_json):
                with self.assertRaises(CognitionContractError):
                    InputContent(
                        input_id="input-1",
                        process_id="process-1",
                        kind="message",
                        payload_json=payload_json,
                        payload_digest=_digest_text(payload_json),
                    )

    def test_input_content_accepts_top_level_object(self) -> None:
        payload_json = canonical_json({"nested": [1, 2], "text": "hello"})
        content = InputContent(
            input_id="input-1",
            process_id="process-1",
            kind="message",
            payload_json=payload_json,
            payload_digest=_digest_text(payload_json),
        )
        self.assertEqual(content.payload_json, payload_json)

    def test_validate_processor_input_accepts_bound_pair(self) -> None:
        observation = Observation.from_dict(self.bound_observation)
        content = InputContent(**self.input_content_data)
        self.assertIsNone(validate_processor_input(observation, content))

    def test_validate_processor_input_rejects_mismatches(self) -> None:
        observation = Observation.from_dict(self.bound_observation)
        content = InputContent(**self.input_content_data)

        id_observation = Observation.from_dict(
            {**self.bound_observation, "input_id": "other-input"}
        )
        with self.assertRaises(CognitionContractError):
            validate_processor_input(id_observation, content)

        kind_observation = Observation.from_dict(
            {**self.bound_observation, "input_kind": "other-kind"}
        )
        with self.assertRaises(CognitionContractError):
            validate_processor_input(kind_observation, content)

        digest_observation = Observation.from_dict(
            {**self.bound_observation, "input_digest": _digest("e")}
        )
        with self.assertRaises(CognitionContractError):
            validate_processor_input(digest_observation, content)

        with self.assertRaises(CognitionContractError):
            validate_processor_input(observation, content.to_dict())  # type: ignore[arg-type]
        with self.assertRaises(CognitionContractError):
            validate_processor_input(observation.to_dict(), content)  # type: ignore[arg-type]

    def test_cognition_processor_protocol_structure(self) -> None:
        class FakeProcessor:
            def __init__(self, identity):
                self._identity = identity

            @property
            def identity(self):
                return self._identity

            def represent(self, observation, input_content):
                return None

        class NotProcessor:
            pass

        processor = FakeProcessor(self.processor_identity)
        self.assertIsInstance(processor, CognitionProcessor)
        self.assertNotIsInstance(NotProcessor(), CognitionProcessor)

        signature = inspect.signature(CognitionProcessor.represent)
        self.assertEqual(
            tuple(signature.parameters),
            ("self", "observation", "input_content"),
        )
        hints = get_type_hints(CognitionProcessor.represent)
        self.assertIs(hints["observation"], Observation)
        self.assertIs(hints["input_content"], InputContent)
        self.assertIs(hints["return"], Representation)

    def test_cognition_processor_identity_contract(self) -> None:
        class WithIdentity:
            def __init__(self, identity):
                self._identity = identity

            @property
            def identity(self):
                return self._identity

            def represent(self, observation, input_content):
                return None

        class WithoutIdentity:
            def represent(self, observation, input_content):
                return None

        self.assertIsInstance(CognitionProcessor.identity, property)
        identity_hints = get_type_hints(CognitionProcessor.identity.fget)
        self.assertIs(identity_hints["return"], ProcessorIdentity)
        self.assertIsInstance(
            WithIdentity(self.processor_identity),
            CognitionProcessor,
        )
        self.assertNotIsInstance(WithoutIdentity(), CognitionProcessor)
        self.assertIsInstance(
            WithIdentity(self.processor_identity).identity,
            ProcessorIdentity,
        )


if __name__ == "__main__":
    unittest.main()
