package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrRecoveryUnreconciledOrders = errors.New("recovery blocked: unreconciled orders exist")
	ErrRecoveryPendingDeadLetters = errors.New("recovery blocked: pending order.state dead letters exist")
)

// RecoveryOrder contains only the fields required by the recovery protobuf.
type RecoveryOrder struct {
	OrderID             string
	UserID              string
	GridID              string
	Side                string
	OrderType           string
	Price               int64
	QuantityWH          int64
	RemainingQuantityWH int64
	DeliverySlotStart   time.Time
	ExpiresAt           time.Time
	Status              string
	MESequence          int64
	CreatedAt           time.Time
}

// RecoveryRepository reads a consistent recovery snapshot from PostgreSQL.
type RecoveryRepository struct {
	pool *pgxpool.Pool
}

func NewRecoveryRepository(pool *pgxpool.Pool) *RecoveryRepository {
	return &RecoveryRepository{pool: pool}
}

// Snapshot checks recovery safety and retrieves acknowledged orders within
// the same repeatable-read, read-only transaction.
func (r *RecoveryRepository) Snapshot(ctx context.Context) ([]RecoveryOrder, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return nil, fmt.Errorf("begin recovery snapshot transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()

	var unreconciled bool
	err = tx.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			  FROM order_management_data.orders
			 WHERE created_at > NOW() - INTERVAL '96 hours'
			   AND needs_reconciliation = TRUE
		)
	`).Scan(&unreconciled)
	if err != nil {
		return nil, fmt.Errorf("check unreconciled orders: %w", err)
	}
	if unreconciled {
		return nil, ErrRecoveryUnreconciledOrders
	}

	var pendingDeadLetters bool
	err = tx.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			  FROM order_management_data.consumer_dead_letters
			 WHERE topic = 'order.state'
			   AND status = 'PENDING'
		)
	`).Scan(&pendingDeadLetters)
	if err != nil {
		return nil, fmt.Errorf("check pending order.state dead letters: %w", err)
	}
	if pendingDeadLetters {
		return nil, ErrRecoveryPendingDeadLetters
	}

	rows, err := tx.Query(ctx, `
		SELECT order_id::text,
		       user_id::text,
		       grid_id,
		       side::text,
		       order_type::text,
		       price,
		       quantity_wh,
		       remaining_quantity_wh,
		       delivery_slot_start,
		       expires_at,
		       status::text,
		       me_seq,
		       created_at
		  FROM order_management_data.orders
		 WHERE me_seq > 0
		   AND created_at > NOW() - INTERVAL '96 hours'
		 ORDER BY created_at, order_id
	`)
	if err != nil {
		return nil, fmt.Errorf("query recovery snapshot: %w", err)
	}

	var snapshot []RecoveryOrder
	for rows.Next() {
		var order RecoveryOrder
		if err := rows.Scan(
			&order.OrderID,
			&order.UserID,
			&order.GridID,
			&order.Side,
			&order.OrderType,
			&order.Price,
			&order.QuantityWH,
			&order.RemainingQuantityWH,
			&order.DeliverySlotStart,
			&order.ExpiresAt,
			&order.Status,
			&order.MESequence,
			&order.CreatedAt,
		); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan recovery snapshot order: %w", err)
		}
		snapshot = append(snapshot, order)
	}

	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate recovery snapshot: %w", err)
	}
	rows.Close()

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit recovery snapshot transaction: %w", err)
	}

	return snapshot, nil
}
