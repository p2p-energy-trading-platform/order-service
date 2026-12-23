package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"order-service/internal/domain"
)

// RecordTrade durably queues a fill before Kafka acknowledgement. Lock both
// orders in a consistent order so concurrent fills cannot overbook either one.
func (r *OrderRepository) RecordTrade(ctx context.Context, t domain.TradeExecution, record UpdateRecord) (string, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	quarantine := func(stage, message string) (string, error) {
		if err := insertUpdateDeadLetter(ctx, tx, record, t.EventID.String(), stage, message); err != nil {
			return "", err
		}
		return stage, tx.Commit(ctx)
	}
	rows, err := tx.Query(ctx, selectOrder+` WHERE order_id IN ($1,$2) ORDER BY order_id FOR UPDATE`, t.BuyOrderID, t.SellOrderID)
	if err != nil {
		return "", err
	}
	orders, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.Order, error) { return scanOrder(row) })
	if err != nil {
		return "", err
	}
	if len(orders) != 2 {
		return quarantine("UNKNOWN_ORDER", "trade references missing order")
	}
	buy, sell := orders[0], orders[1]
	if buy.ID != t.BuyOrderID {
		buy, sell = sell, buy
	}
	if err := validateTradeOrders(t, buy, sell); err != nil {
		return quarantine("VALIDATE", err.Error())
	}

	// A new event UUID may carry a replay of the same trade. Never silently
	// accept a reused trade UUID with a different settlement request.
	var same bool
	err = tx.QueryRow(ctx, `SELECT buy_order_id=$2 AND sell_order_id=$3 AND quantity_wh=$4
		AND price_per_kwh=$5 AND grid_fee_per_kwh=$6 AND executed_at=$7
		FROM order_management_data.trade_settlements WHERE trade_id=$1`,
		t.ID, t.BuyOrderID, t.SellOrderID, t.QuantityWH, t.PricePerKwh, t.GridFeePerKwh, t.ExecutedAt).Scan(&same)
	switch {
	case err == nil && same:
		return "", tx.Commit(ctx)
	case err == nil:
		return quarantine("VALIDATE", "trade ID reused with different settlement")
	case !errors.Is(err, pgx.ErrNoRows):
		return "", err
	}

	var reserved bool
	var bought, sold int64
	err = tx.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM order_management_data.billing_reservations WHERE order_id=$1 AND confirmed AND released_at IS NULL),
		(SELECT COALESCE(SUM(quantity_wh),0) FROM order_management_data.trade_settlements WHERE buy_order_id=$1),
		(SELECT COALESCE(SUM(quantity_wh),0) FROM order_management_data.trade_settlements WHERE sell_order_id=$2)`,
		buy.ID, sell.ID).Scan(&reserved, &bought, &sold)
	if err != nil {
		return "", err
	}
	if !reserved {
		return quarantine("APPLY", "BUY has no tracked reservation")
	}
	if t.QuantityWH > tradeCapacity(buy)-bought || t.QuantityWH > tradeCapacity(sell)-sold {
		return quarantine("VALIDATE", "cumulative trade quantity exceeds order")
	}
	result, err := tx.Exec(ctx, `INSERT INTO order_management_data.trade_settlements
		(trade_id,event_id,buy_order_id,sell_order_id,quantity_wh,price_per_kwh,grid_fee_per_kwh,executed_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING`,
		t.ID, t.EventID, buy.ID, sell.ID, t.QuantityWH, t.PricePerKwh, t.GridFeePerKwh, t.ExecutedAt)
	if err != nil {
		return "", err
	}
	if result.RowsAffected() != 1 {
		return quarantine("VALIDATE", "conflicting trade or event ID")
	}
	return "", tx.Commit(ctx)
}

func tradeCapacity(o domain.Order) int64 {
	if o.Status.IsTerminal() {
		return o.QuantityWH - o.RemainingQuantityWH
	}
	return o.QuantityWH
}

func validateTradeOrders(t domain.TradeExecution, buy, sell domain.Order) error {
	if buy.Side != domain.SideBuy || sell.Side != domain.SideSell || buy.UserID != t.BuyerUserID.String() || sell.UserID != t.SellerUserID.String() {
		return fmt.Errorf("trade sides or owners disagree with orders")
	}
	if !buy.DeliverySlotStart.Equal(sell.DeliverySlotStart) || buy.GridID != t.BuyerGridID || sell.GridID != t.SellerGridID {
		return fmt.Errorf("trade slot or grids disagree with orders")
	}
	if t.PricePerKwh < sell.Price || t.PricePerKwh > buy.Price || t.GridFeePerKwh > buy.Price-t.PricePerKwh || (buy.GridID == sell.GridID && t.GridFeePerKwh != 0) {
		return fmt.Errorf("execution price or grid fee violates order limits")
	}
	return nil
}
