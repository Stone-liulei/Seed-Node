"""First-generation reference runtime facade.

This facade groups common use cases for the engineering skeleton. It is not a
mandatory kernel: domain objects, the SQLite store, and adapter protocols can be
used without it, and future mechanism organizations may replace or bypass it.
It contains no model invocation, scheduler, or process loop.
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from .domain import (
    Event,
    Input,
    Mechanism,
    Memory,
    Process,
    ProcessState,
    Relation,
    RelationChange,
    RelationEndpoint,
)
from .storage import SQLiteStore


class RuntimeFacade:
    """A small, replaceable facade over storage and event recording."""

    def __init__(self, store: SQLiteStore):
        self._store = store

    # Read conveniences ------------------------------------------------------
    def get_process(self, process_id: str) -> Process | None:
        return self._store.get_process(process_id)

    def get_process_state(self, process_id: str) -> ProcessState | None:
        return self._store.get_process_state(process_id)

    def list_mechanisms(self, process_id: str) -> list[Mechanism]:
        return self._store.list_mechanisms(process_id)

    def get_relation(self, relation_id: str) -> Relation | None:
        return self._store.get_relation(relation_id)

    def list_relations(self, process_id: str) -> list[Relation]:
        return self._store.list_relations(process_id)

    def list_relation_endpoints(
        self, relation_id: str, include_inactive: bool = False
    ) -> list[RelationEndpoint]:
        return self._store.list_relation_endpoints(relation_id, include_inactive)

    def list_relation_changes(self, relation_id: str) -> list[RelationChange]:
        return self._store.list_relation_changes(relation_id)

    def list_inputs(self, process_id: str) -> list[Input]:
        return self._store.list_inputs(process_id)

    def list_events(self, process_id: str) -> list[Event]:
        return self._store.list_events(process_id)

    def list_memories(self, process_id: str) -> list[Memory]:
        return self._store.list_memories(process_id)

    # Process ----------------------------------------------------------------
    def create_process(
        self, name: str, *, event_type: str = "process.created"
    ) -> Process:
        with self._store.transaction():
            process = self._store.create_process(name)
            self._store.append_event(
                process.id,
                event_type,
                payload={"name": process.name},
            )
        return process

    def set_process_lifecycle(
        self,
        process_id: str,
        lifecycle_state: str,
        *,
        event_type: str = "process.lifecycle_changed",
    ) -> Process:
        with self._store.transaction():
            previous = self._store.get_process(process_id)
            if previous is None:
                raise ValueError(f"process not found: {process_id}")
            process = self._store.set_process_lifecycle(process_id, lifecycle_state)
            self._store.append_event(
                process_id,
                event_type,
                payload={"from": previous.lifecycle_state, "to": lifecycle_state},
            )
        return process

    def update_process_state(
        self,
        process_id: str,
        state: Mapping[str, Any],
        expected_version: int,
        *,
        event_type: str = "process.state_updated",
    ) -> ProcessState:
        with self._store.transaction():
            process_state = self._store.update_process_state(
                process_id, state, expected_version
            )
            self._store.append_event(
                process_id,
                event_type,
                payload={
                    "expected_version": expected_version,
                    "version": process_state.version,
                },
            )
        return process_state

    # Mechanism --------------------------------------------------------------
    def attach_mechanism(
        self,
        process_id: str,
        name: str,
        kind: str,
        *,
        version: str = "1",
        config: Mapping[str, Any] | None = None,
        status: str = "active",
        event_type: str = "mechanism.attached",
    ) -> Mechanism:
        with self._store.transaction():
            mechanism = self._store.add_mechanism(
                process_id,
                name,
                kind,
                version=version,
                config=config,
                status=status,
            )
            self._store.append_event(
                process_id,
                event_type,
                payload={"name": mechanism.name, "kind": mechanism.kind},
                mechanism_id=mechanism.id,
            )
        return mechanism

    # Relation ---------------------------------------------------------------
    def create_relation(
        self,
        process_id: str,
        kind: str,
        endpoints: Sequence[tuple[str, str]],
        *,
        attributes: Mapping[str, Any] | None = None,
        status: str = "active",
        event_type: str = "relation.created",
    ) -> Relation:
        with self._store.transaction():
            relation = self._store.create_relation(
                process_id,
                kind,
                endpoints,
                attributes=attributes,
                status=status,
            )
            self._store.append_event(
                process_id,
                event_type,
                payload={
                    "kind": relation.kind,
                    "status": relation.status,
                    "endpoint_count": len(endpoints),
                },
                relation_id=relation.id,
            )
        return relation

    def update_relation_attributes(
        self,
        relation_id: str,
        attributes: Mapping[str, Any],
        *,
        event_type: str = "relation.attributes_updated",
    ) -> Relation:
        with self._store.transaction():
            previous = self._store.get_relation(relation_id)
            if previous is None:
                raise ValueError(f"relation not found: {relation_id}")
            relation = self._store.update_relation_attributes(relation_id, attributes)
            self._store.append_event(
                relation.process_id,
                event_type,
                payload={"before": previous.attributes, "after": relation.attributes},
                relation_id=relation.id,
            )
        return relation

    def set_relation_status(
        self,
        relation_id: str,
        status: str,
        *,
        event_type: str = "relation.status_changed",
    ) -> Relation:
        with self._store.transaction():
            previous = self._store.get_relation(relation_id)
            if previous is None:
                raise ValueError(f"relation not found: {relation_id}")
            relation = self._store.set_relation_status(relation_id, status)
            self._store.append_event(
                relation.process_id,
                event_type,
                payload={"from": previous.status, "to": relation.status},
                relation_id=relation.id,
            )
        return relation

    def add_relation_endpoint(
        self,
        relation_id: str,
        mechanism_id: str,
        role: str,
        *,
        event_type: str = "relation.endpoint_added",
    ) -> RelationEndpoint:
        with self._store.transaction():
            relation = self._store.get_relation(relation_id)
            if relation is None:
                raise ValueError(f"relation not found: {relation_id}")
            endpoint = self._store.add_relation_endpoint(relation_id, mechanism_id, role)
            self._store.append_event(
                relation.process_id,
                event_type,
                payload={
                    "endpoint_id": endpoint.id,
                    "mechanism_id": endpoint.mechanism_id,
                    "role": endpoint.role,
                },
                mechanism_id=mechanism_id,
                relation_id=relation_id,
            )
        return endpoint

    def deactivate_relation_endpoint(
        self,
        endpoint_id: str,
        *,
        event_type: str = "relation.endpoint_removed",
    ) -> RelationEndpoint:
        with self._store.transaction():
            current = self._store.get_relation_endpoint(endpoint_id)
            if current is None:
                raise ValueError(f"relation endpoint not found: {endpoint_id}")
            relation = self._store.get_relation(current.relation_id)
            if relation is None:
                raise ValueError(f"relation not found: {current.relation_id}")
            endpoint = self._store.deactivate_relation_endpoint(endpoint_id)
            self._store.append_event(
                relation.process_id,
                event_type,
                payload={
                    "endpoint_id": endpoint.id,
                    "mechanism_id": endpoint.mechanism_id,
                    "role": endpoint.role,
                },
                mechanism_id=endpoint.mechanism_id,
                relation_id=endpoint.relation_id,
            )
        return endpoint

    # Input, event, memory ---------------------------------------------------
    def submit_input(
        self,
        process_id: str,
        kind: str,
        payload: Mapping[str, Any] | None = None,
        *,
        source_type: str | None = None,
        source_id: str | None = None,
        event_type: str = "input.received",
    ) -> Input:
        with self._store.transaction():
            input_record = self._store.add_input(
                process_id,
                kind,
                payload,
                source_type=source_type,
                source_id=source_id,
            )
            self._store.append_event(
                process_id,
                event_type,
                payload={"kind": input_record.kind},
                source_type=source_type,
                source_id=source_id,
                input_id=input_record.id,
            )
        return input_record

    def append_event(
        self,
        process_id: str,
        event_type: str,
        payload: Mapping[str, Any] | None = None,
        *,
        source_type: str | None = None,
        source_id: str | None = None,
        input_id: str | None = None,
        mechanism_id: str | None = None,
        relation_id: str | None = None,
        caused_by_event_id: str | None = None,
    ) -> Event:
        return self._store.append_event(
            process_id,
            event_type,
            payload,
            source_type=source_type,
            source_id=source_id,
            input_id=input_id,
            mechanism_id=mechanism_id,
            relation_id=relation_id,
            caused_by_event_id=caused_by_event_id,
        )

    def add_memory(
        self,
        process_id: str,
        kind: str,
        content: str,
        *,
        source_event_id: str | None = None,
        status: str = "active",
        event_type: str = "memory.created",
    ) -> Memory:
        with self._store.transaction():
            memory = self._store.add_memory(
                process_id,
                kind,
                content,
                source_event_id=source_event_id,
                status=status,
            )
            self._store.append_event(
                process_id,
                event_type,
                payload={"kind": memory.kind, "status": memory.status},
                caused_by_event_id=source_event_id,
            )
        return memory

    def set_memory_status(
        self,
        memory_id: str,
        status: str,
        *,
        event_type: str = "memory.status_changed",
    ) -> Memory:
        with self._store.transaction():
            previous = self._store.get_memory(memory_id)
            if previous is None:
                raise ValueError(f"memory not found: {memory_id}")
            memory = self._store.set_memory_status(memory_id, status)
            self._store.append_event(
                memory.process_id,
                event_type,
                payload={"from": previous.status, "to": status},
            )
        return memory
