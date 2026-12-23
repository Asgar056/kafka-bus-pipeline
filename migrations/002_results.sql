CREATE TABLE window_results (
    entity_id        TEXT        NOT NULL,
    window_start     TIMESTAMPTZ NOT NULL,
    window_end       TIMESTAMPTZ NOT NULL,
    event_count      INTEGER     NOT NULL CHECK (event_count > 0),
    value_sum        NUMERIC     NOT NULL,
    value_avg        NUMERIC     GENERATED ALWAYS AS (value_sum / event_count) STORED,
    PRIMARY KEY (entity_id, window_start)
);

-- Valid events that arrived after their window was closed.
CREATE TABLE late_events (
    event_id         TEXT PRIMARY KEY,
    entity_id        TEXT        NOT NULL,
    event_time       TIMESTAMPTZ NOT NULL,
    value            NUMERIC     NOT NULL,
    window_start     TIMESTAMPTZ NOT NULL,
    window_end       TIMESTAMPTZ NOT NULL,
    watermark        TIMESTAMPTZ NOT NULL,
    received_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Messages that failed validation, stored byte for byte with the reason.
-- kafka_timestamp is part of the key because offsets restart at 0 if the topic is recreated.
CREATE TABLE dead_letters (
    topic            TEXT        NOT NULL,
    kafka_partition  INTEGER     NOT NULL,
    kafka_offset     BIGINT      NOT NULL,
    kafka_timestamp  TIMESTAMPTZ NOT NULL,
    message_key      BYTEA,
    payload          BYTEA,
    reason           TEXT        NOT NULL,
    detail           TEXT        NOT NULL,
    received_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (topic, kafka_partition, kafka_offset, kafka_timestamp)
);

-- Results plus the state of each window: closed windows can no longer change.
CREATE VIEW window_status AS
SELECT r.*,
       r.window_end <= p.max_event_time - s.lateness_ms * INTERVAL '1 millisecond' AS is_closed
FROM window_results r
JOIN entity_progress p USING (entity_id)
CROSS JOIN pipeline_settings s;
