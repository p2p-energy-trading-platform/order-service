package postgres

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"order-service/internal/domain"
)

const maxTransactionAttempts = 3

type OrderCommandEncoder interface {
	EncodeAccepted(order domain.Order, eventID string) ([]byte, error)
	EncodeCancelRequested(order domain.Order, eventID string) ([]byte, error)
}

type OrderBilling interface {
	ReserveCredits(ctx context.Context, order domain.NewOrder) error
	SettleTrade(context.Context, domain.TradeExecution) error
	ReleaseReservation(context.Context, uuid.UUID, domain.Status) error
}

type OrderRepository struct {
	pool          *pgxpool.Pool
	encoder       OrderCommandEncoder
	acceptedTopic string
	cancelTopic   string
	buyerCredits  OrderBilling
}

func NewOrderRepository(pool *pgxpool.Pool, encoder OrderCommandEncoder, acceptedTopic, cancelTopic string, buyerCredits OrderBilling) *OrderRepository {
	return &OrderRepository{pool: pool, encoder: encoder, acceptedTopic: acceptedTopic, cancelTopic: cancelTopic, buyerCredits: buyerCredits}
}

func (repository *OrderRepository) FindByIdempotencyKey(ctx context.Context, userID, key string) (*domain.Order, error) {
	row := repository.pool.QueryRow(
		ctx,
		selectOrder+` WHERE user_id = $1 AND idempotency_key = $2`,
		userID,
		key,
	)
	order, err := scanOrder(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrOrderNotFound
	}
	if err != nil {
		return nil, mapError(err)
	}
	return &order, nil
}

func (repository *OrderRepository) Create(ctx context.Context, pending domain.NewOrder) (domain.Order, bool, error) {
	if pending.Side == domain.SideBuy {
		// Persist the intent before the order transaction. A lost RPC reply or
		// failed commit can otherwise leave a hold with no local order.
		// Concurrent retries share its UUID until cleanup closes the hold.
		err := repository.pool.QueryRow(ctx, `
			INSERT INTO order_management_data.billing_reservations AS r
				(order_id, user_id, idempotency_key, request_fingerprint, release_after)
			VALUES ($1, $2, $3, $4, NOW() + INTERVAL '1 minute')
			ON CONFLICT (user_id, idempotency_key, request_fingerprint) WHERE released_at IS NULL
			DO UPDATE SET order_id = r.order_id
			RETURNING order_id`, pending.ID, pending.UserID, pending.IdempotencyKey, pending.RequestFingerprint[:]).Scan(&pending.ID)
		if err != nil {
			return domain.Order{}, false, mapError(err)
		}
	}
	for attempt := 1; attempt <= maxTransactionAttempts; attempt++ {
		order, replayed, err := repository.createOnce(ctx, pending)
		if !errors.Is(err, domain.ErrRetryableContention) {
			return order, replayed, err
		}
		if attempt == maxTransactionAttempts {
			if pending.Side == domain.SideSell {
				return domain.Order{}, false, domain.ErrEnergyAllocationConflict
			}
			return domain.Order{}, false, err
		}
	}
	return domain.Order{}, false, domain.ErrInternal
}

func (repository *OrderRepository) createOnce(ctx context.Context, pending domain.NewOrder) (domain.Order, bool, error) {
	tx, err := repository.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.Order{}, false, mapError(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	order, err := insertOrder(ctx, tx, pending)
	if errors.Is(err, pgx.ErrNoRows) {
		if rollbackErr := tx.Rollback(ctx); rollbackErr != nil {
			return domain.Order{}, false, mapError(rollbackErr)
		}
		existing, lookupErr := repository.FindByIdempotencyKey(ctx, pending.UserID, pending.IdempotencyKey)
		if errors.Is(lookupErr, domain.ErrOrderNotFound) {
			return domain.Order{}, false, fmt.Errorf("order ID conflict without matching idempotency key: %w", domain.ErrInternal)
		}
		if lookupErr != nil {
			return domain.Order{}, false, lookupErr
		}
		if existing.RequestFingerprint != pending.RequestFingerprint {
			return domain.Order{}, false, domain.ErrIdempotencyConflict
		}
		return *existing, true, nil
	}
	if err != nil {
		return domain.Order{}, false, mapError(err)
	}

	if pending.Side == domain.SideSell {
		if err := allocateEnergy(ctx, tx, order, pending.CapacityWH); err != nil {
			return domain.Order{}, false, err
		}
	}
	if err := insertInitialHistory(ctx, tx, order); err != nil {
		return domain.Order{}, false, mapError(err)
	}
	if repository.encoder == nil {
		return domain.Order{}, false, fmt.Errorf("encode accepted event: %w", domain.ErrInternal)
	}
	eventID := uuid.NewString()
	payload, err := repository.encoder.EncodeAccepted(order, eventID)
	if err != nil {
		return domain.Order{}, false, fmt.Errorf("encode accepted event: %w", err)
	}
	if err := insertOutbox(ctx, tx, order.ID, eventID, repository.acceptedTopic, "order.accepted", payload, pending.CommandMetadata); err != nil {
		return domain.Order{}, false, mapError(err)
	}
	if pending.Side == domain.SideBuy {
		// Lock the intent through the RPC and commit. Only a committed order
		// can replace orphan cleanup with release driven by terminal state.
		result, err := tx.Exec(ctx, `UPDATE order_management_data.billing_reservations
			SET confirmed = TRUE, release_after = NULL, attempts = 0, last_error = NULL
			WHERE order_id = $1 AND NOT confirmed AND released_at IS NULL
			  AND attempts = 0 AND release_after > clock_timestamp()`, pending.ID)
		if err != nil {
			return domain.Order{}, false, mapError(err)
		}
		if result.RowsAffected() != 1 {
			// Cleanup may already have released the hold, even if its RPC
			// timed out. Never confirm that intent after its deadline.
			return domain.Order{}, false, domain.ErrBillingUnavailable
		}
		now := time.Now()
		if !now.Before(pending.DeliverySlotStart) || !now.Before(pending.ExpiresAt) {
			return domain.Order{}, false, domain.ErrOrderSlotExpired
		}
		// Reserve last, while the unique order row protects concurrent
		// requests and the outbox is still invisible. The bounded RPC uses
		// the same UUID on retries, including after an uncertain commit.
		if err := repository.buyerCredits.ReserveCredits(ctx, pending); err != nil {
			return domain.Order{}, false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.Order{}, false, mapError(err)
	}
	return order, false, nil
}

func insertOrder(ctx context.Context, tx pgx.Tx, pending domain.NewOrder) (domain.Order, error) {
	row := tx.QueryRow(ctx, `
		INSERT INTO order_management_data.orders (
			order_id, user_id, house_id, meter_id, grid_id, side, order_type, price,
			quantity_wh, remaining_quantity_wh, delivery_slot_start, delivery_slot_end,
			expires_at, status, idempotency_key, request_fingerprint, created_at, updated_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$9,$10,$11,$12,'PENDING',$13,$14,$15,$15)
		ON CONFLICT DO NOTHING
		RETURNING order_id, user_id, house_id, meter_id, grid_id, side, order_type, price,
				quantity_wh, remaining_quantity_wh, delivery_slot_start, delivery_slot_end,
				expires_at, status, COALESCE(status_reason, ''), version, me_seq,
				idempotency_key, request_fingerprint, created_at, updated_at`,
		pending.ID, pending.UserID, pending.HouseID, pending.MeterID, pending.GridID, pending.Side,
		pending.OrderType, pending.Price, pending.QuantityWH, pending.DeliverySlotStart,
		pending.DeliverySlotEnd, pending.ExpiresAt, pending.IdempotencyKey,
		pending.RequestFingerprint[:], pending.CreatedAt,
	)
	return scanOrder(row)
}

func allocateEnergy(ctx context.Context, tx pgx.Tx, order domain.Order, capacityWH int64) error {
	if capacityWH <= 0 {
		return domain.ErrEnergyInsufficient
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO order_management_data.energy_slot_capacity
			(meter_id, delivery_slot_start, capacity_wh, allocated_wh)
		VALUES ($1, $2, $3, 0)
		ON CONFLICT (meter_id, delivery_slot_start) DO NOTHING`,
		order.MeterID, order.DeliverySlotStart, capacityWH,
	)
	if err != nil {
		return mapError(err)
	}
	result, err := tx.Exec(ctx, `
		UPDATE order_management_data.energy_slot_capacity
		SET allocated_wh = allocated_wh + $3, capacity_wh = $4, updated_at = NOW()
		WHERE meter_id = $1 AND delivery_slot_start = $2
		AND allocated_wh <= $4 - $3`,
		order.MeterID, order.DeliverySlotStart, order.QuantityWH, capacityWH,
	)
	if err != nil {
		return mapError(err)
	}
	if result.RowsAffected() != 1 {
		return domain.ErrEnergyInsufficient
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO order_management_data.energy_allocations
			(order_id, meter_id, delivery_slot_start, allocated_wh)
		VALUES ($1, $2, $3, $4)`,
		order.ID, order.MeterID, order.DeliverySlotStart, order.QuantityWH,
	)
	return mapError(err)
}

func insertInitialHistory(ctx context.Context, tx pgx.Tx, order domain.Order) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO order_management_data.order_status_history
			(order_id, from_status, to_status, source, remaining_quantity_wh)
		VALUES ($1, NULL, 'PENDING', 'USER', $2)`, order.ID, order.QuantityWH,
	)
	return err
}

const selectOrder = `
SELECT order_id, user_id, house_id, meter_id, grid_id, side, order_type, price,
	      quantity_wh, remaining_quantity_wh, delivery_slot_start, delivery_slot_end,
	      expires_at, status, COALESCE(status_reason, ''), version, me_seq,
	      idempotency_key, request_fingerprint, created_at, updated_at
	 FROM order_management_data.orders`

type rowScanner interface{ Scan(dest ...any) error }

func scanOrder(row rowScanner) (domain.Order, error) {
	var order domain.Order
	var fingerprint []byte
	err := row.Scan(
		&order.ID, &order.UserID, &order.HouseID, &order.MeterID, &order.GridID,
		&order.Side, &order.OrderType, &order.Price, &order.QuantityWH,
		&order.RemainingQuantityWH, &order.DeliverySlotStart, &order.DeliverySlotEnd,
		&order.ExpiresAt, &order.Status, &order.StatusReason, &order.Version,
		&order.MESequence, &order.IdempotencyKey, &fingerprint, &order.CreatedAt, &order.UpdatedAt,
	)
	if err != nil {
		return domain.Order{}, err
	}
	if len(fingerprint) != sha256.Size {
		return domain.Order{}, fmt.Errorf("invalid request fingerprint length %d", len(fingerprint))
	}
	copy(order.RequestFingerprint[:], fingerprint)
	return order, nil
}
