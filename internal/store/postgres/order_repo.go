package postgres

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"order-service/internal/domain"
)

const maxTransactionAttempts = 3

type AcceptedEventEncoder interface {
	EncodeAccepted(order domain.Order, eventID string) ([]byte, error)
}

type OrderRepository struct {
	pool    *pgxpool.Pool
	encoder AcceptedEventEncoder
	topic   string
}

func NewOrderRepository(pool *pgxpool.Pool, encoder AcceptedEventEncoder, acceptedTopic string) *OrderRepository {
	return &OrderRepository{pool: pool, encoder: encoder, topic: acceptedTopic}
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
	if err := insertOutbox(ctx, tx, order, eventID, repository.topic, payload); err != nil {
		return domain.Order{}, false, mapError(err)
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
		ON CONFLICT (user_id, idempotency_key) DO NOTHING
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

func insertOutbox(ctx context.Context, tx pgx.Tx, order domain.Order, eventID, topic string, payload []byte) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO order_management_data.outbox_events
			(event_id, aggregate_id, topic, record_key, message_type, payload)
		VALUES ($1, $2, $3, $4, 'order.accepted', $5)`, eventID, order.ID, topic, order.ID.String(), payload,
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
