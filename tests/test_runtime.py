"""Reference runtime tests. Every test uses its own in-memory database."""

from __future__ import annotations

import unittest
from unittest.mock import patch

from seednode.domain import TASK_KIND
from seednode.ports import (
    Capability,
    CapabilityCall,
    CapabilityResult,
    ModelAdapter,
    ModelRequest,
    ModelResponse,
)
from seednode.runtime import RuntimeFacade
from seednode.storage import SQLiteStore, StateVersionConflict


class FakeModelAdapter:
    def complete(self, request: ModelRequest) -> ModelResponse:
        return ModelResponse("unused")


class FakeCapability:
    name = "fake"

    def invoke(self, call: CapabilityCall) -> CapabilityResult:
        return CapabilityResult(ok=True, value=call.arguments)


class RuntimeFacadeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.store = SQLiteStore(":memory:").initialize()
        self.runtime = RuntimeFacade(self.store)

    def tearDown(self) -> None:
        self.store.close()

    def _process_with_mechanisms(self, count: int = 2):
        process = self.runtime.create_process("process")
        mechanisms = [
            self.runtime.attach_mechanism(
                process.id,
                f"mechanism-{index}",
                "counter",
                config={"index": index},
            )
            for index in range(count)
        ]
        return process, mechanisms

    def test_process_lifecycle_and_internal_state_are_separate(self) -> None:
        process = self.runtime.create_process("node")
        self.assertEqual(process.lifecycle_state, "created")
        self.assertEqual(self.runtime.get_process_state(process.id).version, 0)

        active = self.runtime.set_process_lifecycle(process.id, "active")
        self.assertEqual(active.lifecycle_state, "active")
        lifecycle_updated_at = active.updated_at

        updated = self.runtime.update_process_state(
            process.id, {"stage": "observing"}, expected_version=0
        )
        self.assertEqual(updated.version, 1)
        self.assertEqual(updated.state, {"stage": "observing"})
        self.assertEqual(self.runtime.get_process(process.id).updated_at, lifecycle_updated_at)

        with self.assertRaises(StateVersionConflict):
            self.runtime.update_process_state(
                process.id, {"stage": "stale"}, expected_version=0
            )
        self.assertEqual(self.runtime.get_process_state(process.id).version, 1)
        self.assertEqual(
            [event.type for event in self.runtime.list_events(process.id)],
            ["process.created", "process.lifecycle_changed", "process.state_updated"],
        )

    def test_relation_changes_and_events_are_linked(self) -> None:
        process, mechanisms = self._process_with_mechanisms(3)
        relation = self.runtime.create_relation(
            process.id,
            "couples",
            [(mechanisms[0].id, "source"), (mechanisms[1].id, "target")],
            attributes={"weight": 1},
        )
        self.runtime.update_relation_attributes(relation.id, {"weight": 2})
        self.runtime.set_relation_status(relation.id, "paused")
        added = self.runtime.add_relation_endpoint(
            relation.id, mechanisms[2].id, "observer"
        )
        self.runtime.deactivate_relation_endpoint(added.id)

        self.assertEqual(
            [change.change_type for change in self.runtime.list_relation_changes(relation.id)],
            [
                "created",
                "attributes_updated",
                "status_changed",
                "endpoint_added",
                "endpoint_removed",
            ],
        )
        self.assertEqual(len(self.runtime.list_relation_endpoints(relation.id)), 2)
        self.assertEqual(
            len(self.runtime.list_relation_endpoints(relation.id, include_inactive=True)),
            3,
        )
        self.assertEqual(self.runtime.get_relation(relation.id).status, "paused")
        self.assertEqual(self.runtime.get_relation(relation.id).attributes, {"weight": 2})

        relation_events = [
            event
            for event in self.runtime.list_events(process.id)
            if event.relation_id == relation.id
        ]
        self.assertEqual(
            [event.type for event in relation_events],
            [
                "relation.created",
                "relation.attributes_updated",
                "relation.status_changed",
                "relation.endpoint_added",
                "relation.endpoint_removed",
            ],
        )
        self.assertTrue(all(event.process_id == process.id for event in relation_events))

    def test_inputs_include_tasks_and_other_kinds(self) -> None:
        process = self.runtime.create_process("input-process")
        task = self.runtime.submit_input(
            process.id, TASK_KIND, {"goal": "observe"}
        )
        signal = self.runtime.submit_input(
            process.id,
            "signal",
            {"value": 1},
            source_type="sensor",
            source_id="sensor-1",
        )
        self.assertEqual(
            {item.kind for item in self.runtime.list_inputs(process.id)},
            {"task", "signal"},
        )
        self.assertEqual(task.kind, "task")
        self.assertEqual(signal.source_type, "sensor")
        received_events = [
            event
            for event in self.runtime.list_events(process.id)
            if event.type == "input.received"
        ]
        self.assertEqual(
            {event.input_id for event in received_events}, {task.id, signal.id}
        )
        self.assertTrue(all(event.source_type == "sensor" for event in received_events if event.input_id == signal.id))

    def test_memory_provenance_and_status(self) -> None:
        process = self.runtime.create_process("memory-process")
        source = self.runtime.append_event(process.id, "observation", {"value": 7})
        memory = self.runtime.add_memory(
            process.id,
            "episodic",
            "observed a value",
            source_event_id=source.id,
        )
        self.assertEqual(memory.source_event_id, source.id)
        creation_event = [
            event
            for event in self.runtime.list_events(process.id)
            if event.type == "memory.created"
        ][0]
        self.assertEqual(creation_event.caused_by_event_id, source.id)

        changed = self.runtime.set_memory_status(memory.id, "superseded")
        self.assertEqual(changed.status, "superseded")
        self.assertGreaterEqual(changed.updated_at, memory.updated_at)
        event_types = [event.type for event in self.runtime.list_events(process.id)]
        self.assertEqual(
            event_types,
            [
                "process.created",
                "observation",
                "memory.created",
                "memory.status_changed",
            ],
        )

    def test_failed_event_write_rolls_back_relation_and_history(self) -> None:
        process, mechanisms = self._process_with_mechanisms(2)
        before = self.store.table_counts()
        with patch.object(
            self.store, "append_event", side_effect=RuntimeError("simulated event failure")
        ):
            with self.assertRaises(RuntimeError):
                self.runtime.create_relation(
                    process.id,
                    "rollback-check",
                    [(mechanisms[0].id, "a"), (mechanisms[1].id, "b")],
                )
        after = self.store.table_counts()
        self.assertEqual(before, after)
        self.assertEqual(self.runtime.list_relations(process.id), [])

    def test_failed_event_write_rolls_back_process_state(self) -> None:
        process = self.runtime.create_process("state-rollback")
        state = self.runtime.get_process_state(process.id)
        with patch.object(
            self.store, "append_event", side_effect=RuntimeError("simulated event failure")
        ):
            with self.assertRaises(RuntimeError):
                self.runtime.update_process_state(
                    process.id, {"stage": "never-committed"}, expected_version=state.version
                )
        current = self.runtime.get_process_state(process.id)
        self.assertEqual(current.version, state.version)
        self.assertEqual(current.state, state.state)

    def test_ports_are_runtime_checkable(self) -> None:
        self.assertIsInstance(FakeModelAdapter(), ModelAdapter)
        self.assertIsInstance(FakeCapability(), Capability)


if __name__ == "__main__":
    unittest.main()
