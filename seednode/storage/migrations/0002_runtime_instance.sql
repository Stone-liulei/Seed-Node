-- Seed Node G1 schema migration 1 -> 2.
-- Adds RuntimeInstance records without changing any version 1 table or data.

CREATE TABLE runtime_instances (
    run_id TEXT PRIMARY KEY,
    process_id TEXT NOT NULL,
    pid INTEGER CHECK (pid IS NULL OR pid > 0),
    state TEXT NOT NULL CHECK (state IN ('running', 'stopping', 'stopped', 'lost')),
    started_at TEXT NOT NULL,
    heartbeat_at TEXT NOT NULL,
    stopped_at TEXT,
    stop_reason TEXT,
    FOREIGN KEY (process_id) REFERENCES processes(id) ON DELETE RESTRICT,
    CHECK (
        (state IN ('running', 'stopping') AND stopped_at IS NULL)
        OR (state IN ('stopped', 'lost') AND stopped_at IS NOT NULL)
    )
);

CREATE INDEX idx_runtime_instances_process_id
    ON runtime_instances(process_id);

CREATE INDEX idx_runtime_instances_started_at
    ON runtime_instances(started_at);

CREATE UNIQUE INDEX uq_runtime_instances_active
    ON runtime_instances(process_id)
    WHERE state IN ('running', 'stopping');
