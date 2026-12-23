-- +goose Up
-- The intent must survive a rollback of the order insert, so it has no FK.
CREATE TABLE order_management_data.billing_reservations (
    order_id UUID PRIMARY KEY,
    user_id UUID NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_fingerprint BYTEA NOT NULL,
    confirmed BOOLEAN NOT NULL DEFAULT FALSE,
    release_after TIMESTAMPTZ,
    released_at TIMESTAMPTZ,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT
);
-- Retrying an abandoned request after cleanup needs a fresh order UUID.
-- Billing would otherwise replay a closed hold.
CREATE UNIQUE INDEX idx_billing_request
    ON order_management_data.billing_reservations (user_id, idempotency_key, request_fingerprint)
    WHERE released_at IS NULL;
CREATE INDEX idx_billing_release_due ON order_management_data.billing_reservations (release_after)
    WHERE released_at IS NULL;

-- +goose Down
DROP TABLE order_management_data.billing_reservations;
