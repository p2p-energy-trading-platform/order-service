-- +goose Up
CREATE TABLE order_management_data.trade_settlements (
    trade_id UUID PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    buy_order_id UUID NOT NULL REFERENCES order_management_data.orders(order_id),
    sell_order_id UUID NOT NULL REFERENCES order_management_data.orders(order_id),
    quantity_wh BIGINT NOT NULL CHECK (quantity_wh > 0),
    price_per_kwh BIGINT NOT NULL CHECK (price_per_kwh > 0),
    grid_fee_per_kwh BIGINT NOT NULL CHECK (grid_fee_per_kwh >= 0),
    executed_at TIMESTAMPTZ NOT NULL,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    settled_at TIMESTAMPTZ
);
CREATE INDEX idx_trade_settlement_buy ON order_management_data.trade_settlements (buy_order_id);
CREATE INDEX idx_trade_settlement_sell ON order_management_data.trade_settlements (sell_order_id);
CREATE INDEX idx_trade_settlement_due ON order_management_data.trade_settlements (next_attempt_at)
    WHERE settled_at IS NULL;

-- +goose Down
DROP TABLE order_management_data.trade_settlements;
