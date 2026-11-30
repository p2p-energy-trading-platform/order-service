-- +goose Up
ALTER TABLE order_management_data.outbox_events
    ADD COLUMN request_id TEXT,
    ADD COLUMN traceparent TEXT;

-- +goose Down
ALTER TABLE order_management_data.outbox_events
    DROP COLUMN traceparent,
    DROP COLUMN request_id;
