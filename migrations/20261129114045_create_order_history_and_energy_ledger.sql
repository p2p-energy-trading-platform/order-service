-- +goose Up
CREATE TABLE order_management_data.order_status_history (
    id                    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id              UUID NOT NULL REFERENCES order_management_data.orders (order_id),
    from_status           order_management_data.order_status,
    to_status             order_management_data.order_status NOT NULL,
    source                TEXT NOT NULL CHECK (source IN ('USER', 'ME', 'SYSTEM')),
    event_id              UUID,
    me_seq                BIGINT,
    remaining_quantity_wh BIGINT NOT NULL CHECK (remaining_quantity_wh >= 0),
    reason                TEXT,
    engine_updated_at     TIMESTAMPTZ,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_order_status_history_order
    ON order_management_data.order_status_history (order_id, id);

-- +goose StatementBegin
CREATE FUNCTION order_management_data.forbid_history_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'order_status_history is append-only';
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER order_status_history_append_only
    BEFORE UPDATE OR DELETE ON order_management_data.order_status_history
    FOR EACH ROW EXECUTE FUNCTION order_management_data.forbid_history_mutation();

CREATE TABLE order_management_data.energy_slot_capacity (
    meter_id            TEXT NOT NULL,
    delivery_slot_start TIMESTAMPTZ NOT NULL,
    capacity_wh         BIGINT NOT NULL CHECK (capacity_wh >= 0),
    allocated_wh        BIGINT NOT NULL DEFAULT 0,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (meter_id, delivery_slot_start),
    CONSTRAINT energy_slot_capacity_range CHECK (allocated_wh >= 0 AND allocated_wh <= capacity_wh)
);

CREATE TABLE order_management_data.energy_allocations (
    order_id            UUID PRIMARY KEY REFERENCES order_management_data.orders (order_id),
    meter_id            TEXT NOT NULL,
    delivery_slot_start TIMESTAMPTZ NOT NULL,
    allocated_wh        BIGINT NOT NULL CHECK (allocated_wh > 0),
    released_wh         BIGINT NOT NULL DEFAULT 0,
    released_at         TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (meter_id, delivery_slot_start)
        REFERENCES order_management_data.energy_slot_capacity (meter_id, delivery_slot_start),
    CONSTRAINT energy_allocations_released_range CHECK (released_wh BETWEEN 0 AND allocated_wh),
    CONSTRAINT energy_allocations_released_consistent CHECK (
        (released_at IS NULL AND released_wh = 0)
        OR (released_at IS NOT NULL AND released_wh > 0)
    )
);

-- +goose Down
DROP TABLE IF EXISTS order_management_data.energy_allocations;
DROP TABLE IF EXISTS order_management_data.energy_slot_capacity;
DROP TRIGGER IF EXISTS order_status_history_append_only ON order_management_data.order_status_history;
DROP TABLE IF EXISTS order_management_data.order_status_history;
DROP FUNCTION IF EXISTS order_management_data.forbid_history_mutation();
