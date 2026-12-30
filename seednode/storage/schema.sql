-- Seed Node G1 SQLite schema, version 1.
-- Timestamps are stored as UTC ISO-8601 strings. JSON values are stored as text.
-- Type and status vocabularies are intentionally open unless required for integrity.

CREATE TABLE processes (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    lifecycle_state TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE process_states (
    process_id TEXT PRIMARY KEY,
    state_json TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 0),
    updated_at TEXT NOT NULL,
    FOREIGN KEY (process_id) REFERENCES processes(id) ON DELETE RESTRICT
);

CREATE TABLE mechanisms (
    id TEXT PRIMARY KEY,
    process_id TEXT NOT NULL,
    name TEXT NOT NULL,
    kind TEXT NOT NULL,
    version TEXT NOT NULL,
    config_json TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (process_id) REFERENCES processes(id) ON DELETE RESTRICT
);

CREATE INDEX idx_mechanisms_process ON mechanisms(process_id);

CREATE TABLE relations (
    id TEXT PRIMARY KEY,
    process_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    attributes_json TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (process_id) REFERENCES processes(id) ON DELETE RESTRICT
);

CREATE INDEX idx_relations_process ON relations(process_id);

CREATE TABLE inputs (
    id TEXT PRIMARY KEY,
    process_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    source_type TEXT,
    source_id TEXT,
    received_at TEXT NOT NULL,
    FOREIGN KEY (process_id) REFERENCES processes(id) ON DELETE RESTRICT
);

CREATE INDEX idx_inputs_process ON inputs(process_id);

CREATE TABLE events (
    id TEXT PRIMARY KEY,
    process_id TEXT NOT NULL,
    type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    source_type TEXT,
    source_id TEXT,
    input_id TEXT,
    mechanism_id TEXT,
    relation_id TEXT,
    caused_by_event_id TEXT,
    FOREIGN KEY (process_id) REFERENCES processes(id) ON DELETE RESTRICT,
    FOREIGN KEY (input_id) REFERENCES inputs(id) ON DELETE RESTRICT,
    FOREIGN KEY (mechanism_id) REFERENCES mechanisms(id) ON DELETE RESTRICT,
    FOREIGN KEY (relation_id) REFERENCES relations(id) ON DELETE RESTRICT,
    FOREIGN KEY (caused_by_event_id) REFERENCES events(id) ON DELETE RESTRICT
);

CREATE INDEX idx_events_process ON events(process_id);
CREATE INDEX idx_events_input ON events(input_id);
CREATE INDEX idx_events_mechanism ON events(mechanism_id);
CREATE INDEX idx_events_relation ON events(relation_id);
CREATE INDEX idx_events_cause ON events(caused_by_event_id);

CREATE TABLE relation_endpoints (
    id TEXT PRIMARY KEY,
    relation_id TEXT NOT NULL,
    mechanism_id TEXT NOT NULL,
    role TEXT NOT NULL,
    active INTEGER NOT NULL CHECK (active IN (0, 1)),
    created_at TEXT NOT NULL,
    removed_at TEXT,
    FOREIGN KEY (relation_id) REFERENCES relations(id) ON DELETE RESTRICT,
    FOREIGN KEY (mechanism_id) REFERENCES mechanisms(id) ON DELETE RESTRICT
);

CREATE INDEX idx_relation_endpoints_relation ON relation_endpoints(relation_id);
CREATE INDEX idx_relation_endpoints_mechanism ON relation_endpoints(mechanism_id);
CREATE UNIQUE INDEX uq_relation_endpoints_active
    ON relation_endpoints(relation_id, mechanism_id, role)
    WHERE active = 1;

CREATE TABLE relation_changes (
    id TEXT PRIMARY KEY,
    relation_id TEXT NOT NULL,
    change_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    event_id TEXT,
    FOREIGN KEY (relation_id) REFERENCES relations(id) ON DELETE RESTRICT,
    FOREIGN KEY (event_id) REFERENCES events(id) ON DELETE RESTRICT
);

CREATE INDEX idx_relation_changes_relation ON relation_changes(relation_id);
CREATE INDEX idx_relation_changes_event ON relation_changes(event_id);

CREATE TABLE memories (
    id TEXT PRIMARY KEY,
    process_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    content TEXT NOT NULL,
    source_event_id TEXT,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (process_id) REFERENCES processes(id) ON DELETE RESTRICT,
    FOREIGN KEY (source_event_id) REFERENCES events(id) ON DELETE RESTRICT
);

CREATE INDEX idx_memories_process ON memories(process_id);
CREATE INDEX idx_memories_source_event ON memories(source_event_id);
