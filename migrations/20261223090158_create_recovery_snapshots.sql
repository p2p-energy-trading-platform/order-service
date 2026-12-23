-- +goose Up
CREATE TABLE order_management_data.recovery_snapshots (
    request_id TEXT PRIMARY KEY,
    snapshot_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL DEFAULT now() + INTERVAL '2 hours',
    order_count BIGINT NOT NULL DEFAULT 0,
    chunk_count INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX recovery_snapshots_expiry ON order_management_data.recovery_snapshots (expires_at);

CREATE TABLE order_management_data.recovery_snapshot_chunks (
    request_id TEXT NOT NULL REFERENCES order_management_data.recovery_snapshots ON DELETE CASCADE,
    chunk_index INTEGER NOT NULL,
    payload BYTEA NOT NULL,
    PRIMARY KEY (request_id, chunk_index)
);

-- +goose Down
DROP TABLE order_management_data.recovery_snapshot_chunks;
DROP TABLE order_management_data.recovery_snapshots;
