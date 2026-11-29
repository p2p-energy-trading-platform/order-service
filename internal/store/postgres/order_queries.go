package postgres

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"order-service/internal/domain"
)

func (r *OrderRepository) FindOwnedOrder(ctx context.Context, userID string, orderID uuid.UUID) (domain.Order, error) {
	order, err := scanOrder(r.pool.QueryRow(ctx, selectOrder+`
		WHERE user_id = $1 AND order_id = $2`, userID, orderID))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Order{}, domain.ErrOrderNotFound
	}
	return order, mapError(err)
}

func (r *OrderRepository) ListOwnedOrders(ctx context.Context, userID string, cursor *domain.OrderCursor, limit int) ([]domain.Order, error) {
	query := selectOrder + ` WHERE user_id = $1`
	args := []any{userID, limit}
	if cursor != nil {
		query += ` AND (created_at, order_id) < ($3, $4)`
		args = append(args, cursor.CreatedAt, cursor.ID)
	}
	query += ` ORDER BY created_at DESC, order_id DESC LIMIT $2`
	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, mapError(err)
	}
	orders, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.Order, error) {
		return scanOrder(row)
	})
	return orders, mapError(err)
}
