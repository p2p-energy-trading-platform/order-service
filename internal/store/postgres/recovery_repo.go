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
	ErrRecoveryEncoding           = errors.New("cannot encode recovery snapshot")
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

const RecoveryChunkSize = 500

type RecoverySnapshot struct {
	At         time.Time
	OrderCount uint64
	ChunkCount uint32
}

type RecoveryEncoder func(uint32, []RecoveryOrder) ([]byte, error)

// Renew on replay so cleanup cannot remove a snapshot during publication.
// Both recovery topics retain an hour of records.
func (r *RecoveryRepository) CachedSnapshot(ctx context.Context, id string) (*RecoverySnapshot, error) {
	var snapshot RecoverySnapshot
	err := r.pool.QueryRow(ctx, `
		UPDATE order_management_data.recovery_snapshots
		SET expires_at = now() + INTERVAL '2 hours'
		WHERE request_id = $1
		RETURNING snapshot_at, order_count, chunk_count`, id).Scan(&snapshot.At, &snapshot.OrderCount, &snapshot.ChunkCount)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &snapshot, nil
}

func (r *RecoveryRepository) Chunk(ctx context.Context, id string, index uint32) ([]byte, error) {
	var payload []byte
	err := r.pool.QueryRow(ctx, `
		SELECT payload FROM order_management_data.recovery_snapshot_chunks
		WHERE request_id = $1 AND chunk_index = $2`, id, index).Scan(&payload)
	return payload, err
}

func (r *RecoveryRepository) PruneSnapshots(ctx context.Context) error {
	_, err := r.pool.Exec(ctx, `
		DELETE FROM order_management_data.recovery_snapshots WHERE request_id IN (
			SELECT request_id FROM order_management_data.recovery_snapshots
			WHERE expires_at < now() ORDER BY expires_at LIMIT 10 FOR UPDATE SKIP LOCKED
		)`)
	return err
}

// Freeze all chunks atomically before publishing any of them. The cursor only
// reads orders. The transaction writes exclusively to the replay cache.
func (r *RecoveryRepository) Snapshot(ctx context.Context, id, stateTopic string, encode RecoveryEncoder) (*RecoverySnapshot, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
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
			 WHERE topic = $1
			   AND status = 'PENDING'
		)
	`, stateTopic).Scan(&pendingDeadLetters)
	if err != nil {
		return nil, fmt.Errorf("check pending order.state dead letters: %w", err)
	}
	if pendingDeadLetters {
		return nil, ErrRecoveryPendingDeadLetters
	}

	var snapshot RecoverySnapshot
	err = tx.QueryRow(ctx, `
		INSERT INTO order_management_data.recovery_snapshots (request_id)
		VALUES ($1) RETURNING snapshot_at`, id).Scan(&snapshot.At)
	if err != nil {
		return nil, fmt.Errorf("reserve snapshot ID: %w", err)
	}

	_, err = tx.Exec(ctx, `
		DECLARE recovery_orders NO SCROLL CURSOR FOR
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

	fetch := fmt.Sprintf("FETCH FORWARD %d FROM recovery_orders", RecoveryChunkSize)
	for {
		rows, err := tx.Query(ctx, fetch)
		if err != nil {
			return nil, err
		}
		batch, err := pgx.CollectRows(rows, pgx.RowToStructByPos[RecoveryOrder])
		if err != nil {
			return nil, fmt.Errorf("fetch recovery orders: %w", err)
		}
		if len(batch) == 0 {
			break
		}
		payload, err := encode(snapshot.ChunkCount, batch)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrRecoveryEncoding, err)
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO order_management_data.recovery_snapshot_chunks (request_id, chunk_index, payload)
			VALUES ($1,$2,$3)`, id, snapshot.ChunkCount, payload)
		if err != nil {
			return nil, fmt.Errorf("store recovery chunk: %w", err)
		}
		snapshot.ChunkCount++
		snapshot.OrderCount += uint64(len(batch))
	}
	_, err = tx.Exec(ctx, `
		UPDATE order_management_data.recovery_snapshots
		SET chunk_count = $2, order_count = $3 WHERE request_id = $1`, id, snapshot.ChunkCount, snapshot.OrderCount)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit recovery snapshot: %w", err)
	}
	return &snapshot, nil
}
