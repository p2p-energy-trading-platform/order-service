-- +goose Up
CREATE TYPE order_management_data.order_side AS ENUM ('BUY', 'SELL');
CREATE TYPE order_management_data.order_type AS ENUM ('LIMIT', 'MARKET');
CREATE TYPE order_management_data.order_status AS ENUM (
    'PENDING', 'OPEN', 'PARTIALLY_FILLED', 'CANCEL_PENDING',
    'FILLED', 'CANCELLED', 'EXPIRED', 'REJECTED'
);

CREATE TABLE order_management_data.orders (
    order_id              UUID PRIMARY KEY,
    user_id               UUID NOT NULL,
    house_id              TEXT NOT NULL,
    meter_id              TEXT NOT NULL,
    grid_id               TEXT NOT NULL,
    side                  order_management_data.order_side NOT NULL,
    order_type            order_management_data.order_type NOT NULL,
    price                 BIGINT NOT NULL CHECK (price > 0),
    quantity_wh           BIGINT NOT NULL CHECK (quantity_wh > 0),
    remaining_quantity_wh BIGINT NOT NULL,
    delivery_slot_start   TIMESTAMPTZ NOT NULL,
    delivery_slot_end     TIMESTAMPTZ NOT NULL,
    expires_at            TIMESTAMPTZ NOT NULL,
    status                order_management_data.order_status NOT NULL DEFAULT 'PENDING',
    status_reason         TEXT,
    version               BIGINT NOT NULL DEFAULT 0,
    me_seq                BIGINT NOT NULL DEFAULT 0,
    terminal_at           TIMESTAMPTZ,
    needs_reconciliation  BOOLEAN NOT NULL DEFAULT FALSE,
    idempotency_key       TEXT NOT NULL,
    request_fingerprint   BYTEA NOT NULL,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT orders_user_idempotency_key UNIQUE (user_id, idempotency_key),
    CONSTRAINT orders_idempotency_key_format CHECK (idempotency_key ~ '^[A-Za-z0-9_-]{8,64}$'),
    CONSTRAINT orders_fingerprint_length CHECK (octet_length(request_fingerprint) = 32),
    CONSTRAINT orders_house_id_present CHECK (length(house_id) > 0),
    CONSTRAINT orders_meter_id_present CHECK (length(meter_id) > 0),
    CONSTRAINT orders_grid_id_present CHECK (length(grid_id) > 0),
    CONSTRAINT orders_remaining_range CHECK (remaining_quantity_wh BETWEEN 0 AND quantity_wh),
    CONSTRAINT orders_slot_aligned CHECK (EXTRACT(EPOCH FROM delivery_slot_start) % 1800 = 0),
    CONSTRAINT orders_slot_length CHECK (delivery_slot_end = delivery_slot_start + INTERVAL '30 minutes'),
    CONSTRAINT orders_expiry_rule CHECK (
        (order_type = 'LIMIT' AND expires_at = delivery_slot_end)
        OR
        (order_type = 'MARKET' AND expires_at = LEAST(created_at + INTERVAL '30 seconds', delivery_slot_end))
    ),
    CONSTRAINT orders_status_quantity CHECK (
        (status IN ('PENDING', 'OPEN') AND remaining_quantity_wh = quantity_wh)
        OR (status = 'PARTIALLY_FILLED' AND remaining_quantity_wh BETWEEN 1 AND quantity_wh - 1)
        OR (status = 'FILLED' AND remaining_quantity_wh = 0)
        OR (status = 'REJECTED' AND remaining_quantity_wh = quantity_wh)
        OR status IN ('CANCEL_PENDING', 'CANCELLED', 'EXPIRED')
    ),
    CONSTRAINT orders_terminal_at CHECK (
        (status IN ('FILLED', 'CANCELLED', 'EXPIRED', 'REJECTED') AND terminal_at IS NOT NULL)
        OR
        (status NOT IN ('FILLED', 'CANCELLED', 'EXPIRED', 'REJECTED') AND terminal_at IS NULL)
    ),
    CONSTRAINT orders_market_never_rests CHECK (
        order_type = 'LIMIT' OR status NOT IN ('OPEN', 'PARTIALLY_FILLED')
    ),
    CONSTRAINT orders_status_reason_length CHECK (status_reason IS NULL OR length(status_reason) <= 64)
);

CREATE INDEX idx_orders_user_created_order_id
    ON order_management_data.orders (user_id, created_at DESC, order_id DESC);
CREATE INDEX idx_orders_active_expiry
    ON order_management_data.orders (expires_at)
    WHERE status IN ('PENDING', 'OPEN', 'PARTIALLY_FILLED', 'CANCEL_PENDING');
CREATE INDEX idx_orders_pending_created
    ON order_management_data.orders (created_at)
    WHERE status IN ('PENDING', 'CANCEL_PENDING');
CREATE INDEX idx_orders_needs_reconciliation
    ON order_management_data.orders (order_id)
    WHERE needs_reconciliation;

-- +goose Down
DROP TABLE IF EXISTS order_management_data.orders;
DROP TYPE IF EXISTS order_management_data.order_status;
DROP TYPE IF EXISTS order_management_data.order_type;
DROP TYPE IF EXISTS order_management_data.order_side;
