package service

import (
	"context"
	"log/slog"

	"github.com/google/uuid"

	"order-service/internal/domain"
)

type CancellationRepository interface {
	RequestCancellation(context.Context, string, uuid.UUID, domain.CommandMetadata) (domain.Order, error)
}

type CancelOrderUseCase struct {
	orders CancellationRepository
}

func NewCancelOrderUseCase(orders CancellationRepository) *CancelOrderUseCase {
	return &CancelOrderUseCase{orders: orders}
}

func (u *CancelOrderUseCase) Cancel(ctx context.Context, userID string, orderID uuid.UUID, meta domain.CommandMetadata) (domain.Order, error) {
	logger := slog.With("user_id", userID, "order_id", orderID.String(), "request_id", meta.RequestID)
	order, err := u.orders.RequestCancellation(ctx, userID, orderID, meta)
	if err != nil {
		logger.WarnContext(ctx, "order cancel failed", "stage", "persistence", "error", err)
		return domain.Order{}, mapStoreError(err)
	}
	logger.InfoContext(ctx, "order cancel saved", "stage", "persistence", "status", string(order.Status))
	return order, nil
}
