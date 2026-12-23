package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"order-service/internal/domain"
)

// Lock one job across the bounded RPC. Billing deduplicates by trade/order ID
// if it commits but we lose the response or fail to commit locally.
func (r *OrderRepository) SettleNextTrade(ctx context.Context) (bool, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	// Wait for both order streams to confirm the recorded quantities. Trade
	// events never advance order state or release energy allocations.
	var t domain.TradeExecution
	err = tx.QueryRow(ctx, `
		SELECT t.trade_id,t.buy_order_id,t.sell_order_id,b.user_id,s.user_id,
		       t.quantity_wh,t.price_per_kwh,t.grid_fee_per_kwh,t.executed_at
		FROM order_management_data.trade_settlements t
		JOIN order_management_data.orders b ON b.order_id=t.buy_order_id
		JOIN order_management_data.orders s ON s.order_id=t.sell_order_id
		WHERE t.settled_at IS NULL AND t.next_attempt_at <= NOW()
		  AND NOT b.needs_reconciliation AND NOT s.needs_reconciliation
		  AND b.quantity_wh-b.remaining_quantity_wh >=
		      (SELECT SUM(quantity_wh) FROM order_management_data.trade_settlements WHERE buy_order_id=b.order_id)
		  AND s.quantity_wh-s.remaining_quantity_wh >=
		      (SELECT SUM(quantity_wh) FROM order_management_data.trade_settlements WHERE sell_order_id=s.order_id)
		ORDER BY t.next_attempt_at LIMIT 1 FOR UPDATE OF t SKIP LOCKED`).Scan(
		&t.ID, &t.BuyOrderID, &t.SellOrderID, &t.BuyerUserID, &t.SellerUserID, &t.QuantityWH, &t.PricePerKwh, &t.GridFeePerKwh, &t.ExecutedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	rpcErr := r.buyerCredits.SettleTrade(ctx, t)
	if rpcErr != nil {
		_, err = tx.Exec(ctx, `UPDATE order_management_data.trade_settlements
			SET attempts=attempts+1,last_error=$2,
			    next_attempt_at=NOW()+INTERVAL '1 second' * (1 << LEAST(attempts,8))
			WHERE trade_id=$1`, t.ID, deadLetterText(rpcErr.Error()))
	} else {
		_, err = tx.Exec(ctx, `UPDATE order_management_data.trade_settlements
			SET settled_at=NOW(),last_error=NULL WHERE trade_id=$1`, t.ID)
	}
	if err != nil {
		return false, err
	}
	if err = tx.Commit(ctx); err != nil {
		return false, err
	}
	if rpcErr != nil {
		return true, fmt.Errorf("settle trade %s: %w", t.ID, rpcErr)
	}
	return true, nil
}

// A terminal state can arrive before, between, or after its fills. Only
// release when all expected Wh settled and no recorded fill remains pending.
func (r *OrderRepository) ReleaseNextReservation(ctx context.Context) (bool, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	var id uuid.UUID
	var confirmed bool
	var finalStatus domain.Status
	err = tx.QueryRow(ctx, `
		SELECT r.order_id,r.confirmed,COALESCE(o.status,'REJECTED')
		FROM order_management_data.billing_reservations r
		LEFT JOIN order_management_data.orders o ON o.order_id=r.order_id
		WHERE r.released_at IS NULL AND r.release_after <= NOW()
		  AND ((NOT r.confirmed AND o.order_id IS NULL) OR
		      (r.confirmed AND o.terminal_at IS NOT NULL AND NOT o.needs_reconciliation
		       AND o.quantity_wh-o.remaining_quantity_wh = (
		         SELECT COALESCE(SUM(quantity_wh),0) FROM order_management_data.trade_settlements
		         WHERE buy_order_id=r.order_id AND settled_at IS NOT NULL)
		       AND NOT EXISTS (SELECT 1 FROM order_management_data.trade_settlements
		         WHERE buy_order_id=r.order_id AND settled_at IS NULL)))
		ORDER BY r.release_after LIMIT 1 FOR UPDATE OF r SKIP LOCKED`).Scan(&id, &confirmed, &finalStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	rpcErr := r.buyerCredits.ReleaseReservation(ctx, id, finalStatus)
	// A failed creation may never have reached Billing at all.
	if !confirmed && errors.Is(rpcErr, domain.ErrHoldNotFound) {
		rpcErr = nil
	}
	if rpcErr != nil {
		_, err = tx.Exec(ctx, `UPDATE order_management_data.billing_reservations
			SET attempts=attempts+1,last_error=$2,
			    release_after=NOW()+INTERVAL '1 second' * (1 << LEAST(attempts,8))
			WHERE order_id=$1`, id, deadLetterText(rpcErr.Error()))
	} else {
		_, err = tx.Exec(ctx, `UPDATE order_management_data.billing_reservations
			SET released_at=NOW(),last_error=NULL WHERE order_id=$1`, id)
	}
	if err != nil {
		return false, err
	}
	if err = tx.Commit(ctx); err != nil {
		return false, err
	}
	if rpcErr != nil {
		return true, fmt.Errorf("release reservation %s: %w", id, rpcErr)
	}
	return true, nil
}
