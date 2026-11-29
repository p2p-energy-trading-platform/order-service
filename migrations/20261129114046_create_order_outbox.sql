-- +goose Up
CREATE TABLE order_management_data.outbox_events (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id        UUID NOT NULL UNIQUE,
    aggregate_id    UUID NOT NULL REFERENCES order_management_data.orders (order_id),
    topic           TEXT NOT NULL,
    record_key      TEXT NOT NULL,
    message_type    TEXT NOT NULL CHECK (message_type IN ('order.accepted', 'order.cancel_requested')),
    payload         BYTEA NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ,
    attempts        INTEGER NOT NULL DEFAULT 0,
    last_error      TEXT,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_by       TEXT,
    locked_until    TIMESTAMPTZ
);

CREATE INDEX idx_outbox_unpublished
    ON order_management_data.outbox_events (id)
    WHERE published_at IS NULL;
CREATE INDEX idx_outbox_unpublished_aggregate
    ON order_management_data.outbox_events (aggregate_id, id)
    WHERE published_at IS NULL;

-- +goose Down
DROP TABLE IF EXISTS order_management_data.outbox_events;
