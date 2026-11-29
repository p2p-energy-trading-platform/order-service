package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func releaseEnergy(ctx context.Context, tx pgx.Tx, orderID uuid.UUID, quantity int64) error {
	var meterID string
	var slot time.Time
	err := tx.QueryRow(ctx, `
		UPDATE order_management_data.energy_allocations
		SET released_wh = $2, released_at = NOW()
		WHERE order_id = $1 AND released_at IS NULL
		RETURNING meter_id, delivery_slot_start`, orderID, quantity).Scan(&meterID, &slot)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	result, err := tx.Exec(ctx, `
		UPDATE order_management_data.energy_slot_capacity
		SET allocated_wh = allocated_wh - $3, updated_at = NOW()
		WHERE meter_id = $1 AND delivery_slot_start = $2 AND allocated_wh >= $3`, meterID, slot, quantity)
	if err != nil {
		return err
	}
	if result.RowsAffected() != 1 {
		return fmt.Errorf("SELL allocation total is inconsistent for order %s", orderID)
	}
	return nil
}

type LedgerDrift struct {
	MeterID             string
	Slot                time.Time
	StoredAllocatedWH   int64
	ComputedAllocatedWH string
}

func (r *OrderRepository) FindLedgerDrift(ctx context.Context, limit int) ([]LedgerDrift, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT c.meter_id, c.delivery_slot_start, c.allocated_wh, COALESCE(a.total, 0)::text
		FROM order_management_data.energy_slot_capacity c
		LEFT JOIN (
			SELECT meter_id, delivery_slot_start, SUM(allocated_wh - released_wh) AS total
			FROM order_management_data.energy_allocations
			GROUP BY meter_id, delivery_slot_start
		) a USING (meter_id, delivery_slot_start)
		WHERE c.allocated_wh <> COALESCE(a.total, 0)
		ORDER BY c.delivery_slot_start, c.meter_id
		LIMIT $1`, limit)
	if err != nil {
		return nil, mapError(err)
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[LedgerDrift])
}
