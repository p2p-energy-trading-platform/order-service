package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"order-service/internal/domain"
)

func (r *OrderRepository) RequestCancellation(ctx context.Context, userID string, orderID uuid.UUID, meta domain.CommandMetadata) (order domain.Order, err error) {
	for range maxTransactionAttempts {
		order, err = r.requestCancellationOnce(ctx, userID, orderID, meta)
		err = mapError(err)
		if !errors.Is(err, domain.ErrRetryableContention) {
			break
		}
	}
	return order, err
}

func (r *OrderRepository) requestCancellationOnce(ctx context.Context, userID string, orderID uuid.UUID, meta domain.CommandMetadata) (domain.Order, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.Order{}, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	// Engine updates take the same row lock. If one commits first, this
	// request evaluates the latest status and remaining quantity.
	order, err := scanOrder(tx.QueryRow(ctx, selectOrder+`
		WHERE user_id = $1 AND order_id = $2 FOR UPDATE`, userID, orderID))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Order{}, domain.ErrOrderNotFound
	}
	if err != nil {
		return domain.Order{}, err
	}
	if order.Status == domain.StatusCancelPending {
		return order, nil
	}
	if !order.CanRequestCancellation() {
		return domain.Order{}, domain.ErrOrderNotCancellable
	}
	if r.encoder == nil {
		return domain.Order{}, fmt.Errorf("encode cancel command: %w", domain.ErrInternal)
	}

	previous := order.Status
	if err := tx.QueryRow(ctx, `
		UPDATE order_management_data.orders
		SET status = 'CANCEL_PENDING', version = version + 1, updated_at = statement_timestamp()
		WHERE order_id = $1
		RETURNING version, updated_at`, order.ID).Scan(&order.Version, &order.UpdatedAt); err != nil {
		return domain.Order{}, err
	}
	order.Status = domain.StatusCancelPending
	if _, err := tx.Exec(ctx, `
		INSERT INTO order_management_data.order_status_history
			(order_id, from_status, to_status, source, remaining_quantity_wh, reason, created_at)
		VALUES ($1, $2, 'CANCEL_PENDING', 'USER', $3, 'USER_REQUEST', $4)`,
		order.ID, previous, order.RemainingQuantityWH, order.UpdatedAt); err != nil {
		return domain.Order{}, err
	}
	eventID := uuid.NewString()
	payload, err := r.encoder.EncodeCancelRequested(order, eventID)
	if err != nil {
		return domain.Order{}, fmt.Errorf("encode cancel command: %w", err)
	}
	if err := insertOutbox(ctx, tx, order.ID, eventID, r.cancelTopic, "order.cancel_requested", payload, meta); err != nil {
		return domain.Order{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.Order{}, err
	}
	return order, nil
}
