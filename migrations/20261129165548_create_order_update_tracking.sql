-- +goose Up
CREATE TABLE order_management_data.processed_events (
    event_id UUID PRIMARY KEY,
    source_topic TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_processed_events_processed_at
    ON order_management_data.processed_events (processed_at);

CREATE TYPE order_management_data.dead_letter_status AS ENUM ('PENDING', 'REPLAYED', 'DISCARDED');
CREATE TABLE order_management_data.consumer_dead_letters (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    record_key TEXT,
    event_id TEXT,
    stage TEXT NOT NULL CHECK (stage IN ('DECODE', 'VALIDATE', 'APPLY', 'UNKNOWN_ORDER', 'STALE_TERMINAL')),
    error TEXT NOT NULL,
    payload BYTEA NOT NULL,
    status order_management_data.dead_letter_status NOT NULL DEFAULT 'PENDING',
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at TIMESTAMPTZ,
    CONSTRAINT dead_letters_unique_record UNIQUE (topic, kafka_partition, kafka_offset)
);
CREATE INDEX idx_dead_letters_pending
    ON order_management_data.consumer_dead_letters (created_at)
    WHERE status = 'PENDING';

-- +goose Down
DROP TABLE order_management_data.consumer_dead_letters;
DROP TYPE order_management_data.dead_letter_status;
DROP TABLE order_management_data.processed_events;
