package service

import (
	"context"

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
	order, err := u.orders.RequestCancellation(ctx, userID, orderID, meta)
	if err != nil {
		return domain.Order{}, mapStoreError(err)
	}
	return order, nil
}
