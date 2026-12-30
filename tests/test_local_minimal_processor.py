"""Tests for the first-generation LocalMinimalProcessor."""

from __future__ import annotations

import copy
import unittest

from seednode.cognition import (
    COGNITION_SCHEMA_VERSION,
    MAX_COLLECTION_PREVIEW_ITEMS,
    MAX_INPUT_DEPTH,
    MAX_INPUT_NODES,
    MAX_KNOWN_STRING_CHARS,
    MAX_REPRESENTATION_BYTES,
    UNDERSTANDING_STATUS_NOT_ATTEMPTED,
    CognitionContractError,
    CognitionProcessor,
    InputContent,
    Observation,
    ProcessorIdentity,
    canonical_json,
    sha256_digest,
    validate_representation,
)
from seednode.local_minimal_processor import (
    LOCAL_MINIMAL_CONFIG,
    LOCAL_MINIMAL_PROCESSOR_IDENTITY,
    LocalMinimalProcessor,
)


def _contains_truncated_marker(value: object) -> bool:
    if isinstance(value, dict):
        if "$truncated" in value:
            return True
        return any(_contains_truncated_marker(item) for item in value.values())
    if isinstance(value, list):
        return any(_contains_truncated_marker(item) for item in value)
    return False


def _make_pair(
    payload: dict,
    *,
    input_id: str = "input-1",
    process_id: str = "process-1",
    kind: str = "message",
) -> tuple[Observation, InputContent]:
    payload_json = canonical_json(payload)
    payload_digest = sha256_digest(payload)
    content = InputContent(
        input_id=input_id,
        process_id=process_id,
        kind=kind,
        payload_json=payload_json,
        payload_digest=payload_digest,
    )
    observation = Observation(
        schema=COGNITION_SCHEMA_VERSION,
        input_id=input_id,
        input_kind=kind,
        input_source={
            "source_type": "test",
            "source_id": "test-source",
        },
        received_at="2026-12-23T00:00:00+00:00",
        observed_at="2026-12-23T00:00:01+00:00",
        input_digest=payload_digest,
        input_shape={
            "top_level_type": "object",
            "field_count": len(payload),
        },
        producer={
            "mechanism_id": "mechanism-1",
            "mechanism_name": "local-minimal",
            "mechanism_version": "1",
            "runtime_instance_id": "run-1",
        },
    )
    return observation, content


class LocalMinimalProcessorTests(unittest.TestCase):
    def setUp(self) -> None:
        self.processor = LocalMinimalProcessor()

    def test_processor_implements_protocol(self) -> None:
        self.assertIsInstance(self.processor, CognitionProcessor)

    def test_identity_is_stable_and_valid(self) -> None:
        identity = self.processor.identity
        self.assertIsInstance(identity, ProcessorIdentity)
        self.assertIs(identity, self.processor.identity)
        self.assertEqual(identity, self.processor.identity)
        self.assertEqual(identity, LOCAL_MINIMAL_PROCESSOR_IDENTITY)
        self.assertEqual(identity.processor_kind, "local-minimal")
        self.assertEqual(identity.processor_schema, 1)
        self.assertEqual(identity.result_schema, 1)
        self.assertEqual(identity.config_digest, sha256_digest(LOCAL_MINIMAL_CONFIG))

    def test_normal_object_analysis(self) -> None:
        payload = {
            "text": "hello",
            "count": 3,
            "ratio": 1.5,
            "enabled": True,
            "missing": None,
        }
        observation, content = _make_pair(payload)
        representation = self.processor.represent(observation, content)

        self.assertEqual(representation.schema, COGNITION_SCHEMA_VERSION)
        self.assertEqual(representation.input_id, "input-1")
        self.assertEqual(representation.input_kind, "message")
        self.assertEqual(representation.input_source, observation.input_source)
        self.assertEqual(representation.composition["field_count"], 5)
        self.assertEqual(representation.composition["analyzed_field_count"], 5)
        self.assertEqual(
            representation.composition["fields"]["text"]["type"],
            "string",
        )
        self.assertEqual(
            representation.composition["fields"]["text"]["length"],
            5,
        )
        self.assertEqual(
            representation.composition["fields"]["count"]["type"],
            "number",
        )
        self.assertEqual(representation.structure["type"], "object")
        self.assertEqual(
            representation.structure["fields"]["text"]["type"],
            "string",
        )
        self.assertEqual(representation.known_content, payload)
        self.assertEqual(representation.understanding["status"], "not_attempted")
        self.assertEqual(representation.processor, self.processor.identity)
        self.assertEqual(
            validate_representation(representation.to_dict()),
            representation,
        )
        self.assertNotIn("depth limit reached", representation.limits)
        self.assertNotIn("node limit reached", representation.limits)
        self.assertNotIn("string preview truncated", representation.limits)
        self.assertNotIn("collection preview truncated", representation.limits)
        self.assertIn("semantic understanding not attempted", representation.limits)
        self.assertIn("semantic_meaning", representation.undetermined)

    def test_empty_object(self) -> None:
        observation, content = _make_pair({})
        representation = self.processor.represent(observation, content)

        self.assertEqual(representation.composition["field_count"], 0)
        self.assertEqual(representation.composition["analyzed_field_count"], 0)
        self.assertEqual(representation.composition["fields"], {})
        self.assertEqual(representation.structure["type"], "object")
        self.assertEqual(representation.structure["field_count"], 0)
        self.assertEqual(representation.known_content, {})
        self.assertEqual(representation.understanding["status"], "not_attempted")
        self.assertNotIn("depth limit reached", representation.limits)
        self.assertNotIn("collection preview truncated", representation.limits)

    def test_empty_array(self) -> None:
        observation, content = _make_pair({"items": []})
        representation = self.processor.represent(observation, content)

        items = representation.structure["fields"]["items"]
        self.assertEqual(items["type"], "array")
        self.assertEqual(items["length"], 0)
        self.assertEqual(items["items"], [])
        self.assertFalse(items["items_truncated"])
        self.assertEqual(representation.known_content["items"], [])
        self.assertNotIn("collection preview truncated", representation.limits)

    def test_large_object_field_preview_limit(self) -> None:
        payload = {
            f"field_{index:03d}": index
            for index in range(MAX_COLLECTION_PREVIEW_ITEMS + 5)
        }
        observation, content = _make_pair(payload)
        representation = self.processor.represent(observation, content)

        self.assertEqual(representation.composition["field_count"], 69)
        self.assertEqual(
            representation.composition["analyzed_field_count"],
            MAX_COLLECTION_PREVIEW_ITEMS,
        )
        self.assertTrue(representation.composition["fields_truncated"])
        self.assertEqual(
            len(representation.known_content),
            MAX_COLLECTION_PREVIEW_ITEMS,
        )
        self.assertIn("collection preview truncated", representation.limits)
        self.assertEqual(representation.understanding["status"], "not_attempted")

    def test_nested_object_and_array_structure(self) -> None:
        payload = {
            "outer": {
                "inner": {
                    "value": 1,
                },
                "items": [1, "two", False, None],
            },
            "top": True,
        }
        observation, content = _make_pair(payload)
        representation = self.processor.represent(observation, content)

        outer = representation.structure["fields"]["outer"]
        self.assertEqual(outer["type"], "object")
        self.assertEqual(outer["fields"]["inner"]["type"], "object")
        self.assertEqual(
            outer["fields"]["inner"]["fields"]["value"]["type"],
            "number",
        )
        items = outer["fields"]["items"]
        self.assertEqual(items["type"], "array")
        self.assertEqual(items["length"], 4)
        self.assertEqual(
            [item["type"] for item in items["items"]],
            ["number", "string", "boolean", "null"],
        )
        self.assertEqual(
            representation.known_content,
            payload,
        )

    def test_mixed_array_and_scalar_types(self) -> None:
        payload = {
            "items": [1, "two", True, None, {"nested": "value"}, [1, 2]],
            "scalar_null": None,
            "scalar_bool": False,
            "scalar_number": 42,
            "scalar_string": "text",
        }
        observation, content = _make_pair(payload)
        representation = self.processor.represent(observation, content)

        items = representation.structure["fields"]["items"]
        self.assertEqual(items["type"], "array")
        self.assertEqual(
            [item["type"] for item in items["items"]],
            ["number", "string", "boolean", "null", "object", "array"],
        )
        self.assertIsNone(representation.known_content["scalar_null"])
        self.assertFalse(representation.known_content["scalar_bool"])
        self.assertEqual(representation.known_content["scalar_number"], 42)
        self.assertEqual(representation.known_content["scalar_string"], "text")
        self.assertEqual(representation.known_content["items"], payload["items"])

    def test_multi_level_structure(self) -> None:
        payload = {"a": {"b": {"c": {"d": {"e": 1}}}}}
        observation, content = _make_pair(payload)
        representation = self.processor.represent(observation, content)

        node = representation.structure["fields"]["a"]
        for key in ("b", "c", "d"):
            node = node["fields"][key]
        self.assertEqual(node["fields"]["e"]["type"], "number")
        self.assertNotIn("depth limit reached", representation.limits)

    def test_depth_limit(self) -> None:
        nested: object = "leaf"
        for _ in range(MAX_INPUT_DEPTH + 2):
            nested = {"next": nested}
        observation, content = _make_pair({"root": nested})
        representation = self.processor.represent(observation, content)

        self.assertIn("depth limit reached", representation.limits)
        self.assertEqual(representation.understanding["status"], "not_attempted")
        self.assertTrue(_contains_truncated_marker(representation.known_content))

    def test_node_limit(self) -> None:
        payload = {
            f"field_{index:02d}": list(range(MAX_COLLECTION_PREVIEW_ITEMS))
            for index in range(MAX_COLLECTION_PREVIEW_ITEMS)
        }
        observation, content = _make_pair(payload)
        representation = self.processor.represent(observation, content)

        self.assertIn("node limit reached", representation.limits)
        self.assertLessEqual(
            representation.composition["analyzed_node_count"],
            MAX_INPUT_NODES,
        )
        self.assertNotIn("collection preview truncated", representation.limits)

    def test_string_preview_limit(self) -> None:
        value = "x" * (MAX_KNOWN_STRING_CHARS + 20)
        observation, content = _make_pair({"text": value})
        representation = self.processor.represent(observation, content)
        preview = representation.known_content["text"]

        self.assertIn("string preview truncated", representation.limits)
        self.assertEqual(preview["preview"], "x" * MAX_KNOWN_STRING_CHARS)
        self.assertEqual(preview["length"], len(value))
        self.assertTrue(preview["truncated"])

    def test_array_preview_limit(self) -> None:
        values = list(range(MAX_COLLECTION_PREVIEW_ITEMS + 10))
        observation, content = _make_pair({"items": values})
        representation = self.processor.represent(observation, content)
        preview = representation.known_content["items"]

        self.assertIn("collection preview truncated", representation.limits)
        self.assertEqual(len(preview["items"]), MAX_COLLECTION_PREVIEW_ITEMS)
        self.assertEqual(preview["length"], len(values))
        self.assertTrue(preview["truncated"])
        self.assertTrue(
            representation.structure["fields"]["items"]["items_truncated"]
        )

    def test_representation_output_limit(self) -> None:
        payload = {
            f"{index:02d}" + ("k" * 510): "v" * 500
            for index in range(MAX_COLLECTION_PREVIEW_ITEMS)
        }
        observation, content = _make_pair(payload)
        self.assertLessEqual(
            len(content.payload_json.encode("utf-8")),
            65536,
        )
        representation = self.processor.represent(observation, content)

        self.assertIn("representation output limit reached", representation.limits)
        self.assertIn("known content omitted for output limit", representation.limits)
        self.assertLessEqual(
            len(representation.to_json().encode("utf-8")),
            MAX_REPRESENTATION_BYTES,
        )
        self.assertEqual(representation.known_content["omitted"], "representation_output_limit")
        self.assertEqual(
            validate_representation(representation.to_dict()),
            representation,
        )

    def test_input_binding_mismatches(self) -> None:
        observation, content = _make_pair({"text": "hello"})

        wrong_id = copy.deepcopy(observation)
        object.__setattr__(wrong_id, "input_id", "other-input")
        with self.assertRaises(CognitionContractError):
            self.processor.represent(wrong_id, content)

        wrong_kind = copy.deepcopy(observation)
        object.__setattr__(wrong_kind, "input_kind", "other-kind")
        with self.assertRaises(CognitionContractError):
            self.processor.represent(wrong_kind, content)

        wrong_digest = copy.deepcopy(observation)
        object.__setattr__(wrong_digest, "input_digest", "sha256:" + "0" * 64)
        with self.assertRaises(CognitionContractError):
            self.processor.represent(wrong_digest, content)

    def test_deterministic_processing(self) -> None:
        observation, content = _make_pair({"text": "hello", "items": [1, 2]})
        first = self.processor.represent(observation, content)
        second = self.processor.represent(observation, content)
        self.assertEqual(first.to_dict(), second.to_dict())

    def test_understanding_is_always_not_attempted(self) -> None:
        for payload in ({}, {"text": "hello"}, {"items": list(range(100))}):
            observation, content = _make_pair(payload)
            representation = self.processor.represent(observation, content)
            self.assertEqual(
                representation.understanding,
                {"status": UNDERSTANDING_STATUS_NOT_ATTEMPTED},
            )


if __name__ == "__main__":
    unittest.main()
