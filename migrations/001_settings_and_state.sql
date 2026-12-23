-- One row that records which window settings the stored results were built with.
CREATE TABLE pipeline_settings (
    singleton        BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    window_size_ms   INTEGER NOT NULL,
    lateness_ms      INTEGER NOT NULL
);

-- Highest valid event time seen per entity. watermark = max_event_time - allowed lateness.
CREATE TABLE entity_progress (
    entity_id        TEXT PRIMARY KEY,
    max_event_time   TIMESTAMPTZ
);

-- Every valid event that was already applied. This is what makes reprocessing a no-op.
CREATE TABLE processed_events (
    event_id         TEXT PRIMARY KEY
);
