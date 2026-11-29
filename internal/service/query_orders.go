package service

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"time"

	"github.com/google/uuid"

	"order-service/internal/domain"
)

type OrderReader interface {
	FindOwnedOrder(context.Context, string, uuid.UUID) (domain.Order, error)
	ListOwnedOrders(context.Context, string, *domain.OrderCursor, int) ([]domain.Order, error)
}

type OrderQueries struct {
	orders OrderReader
}

func NewOrderQueries(orders OrderReader) *OrderQueries {
	return &OrderQueries{orders: orders}
}

func (q *OrderQueries) Get(ctx context.Context, userID string, orderID uuid.UUID) (domain.Order, error) {
	order, err := q.orders.FindOwnedOrder(ctx, userID, orderID)
	if err != nil && !errors.Is(err, domain.ErrOrderNotFound) {
		return domain.Order{}, mapStoreError(err)
	}
	return order, err
}

func (q *OrderQueries) List(ctx context.Context, userID string, size int32, token string) ([]domain.Order, string, error) {
	if size == 0 {
		size = 20
	}
	if size < 0 || size > 100 {
		return nil, "", domain.NewValidationError("page_size", "must be between 1 and 100")
	}
	cursor, err := decodeOrderCursor(token)
	if err != nil {
		return nil, "", err
	}
	orders, err := q.orders.ListOwnedOrders(ctx, userID, cursor, int(size)+1)
	if err != nil {
		return nil, "", mapStoreError(err)
	}
	if len(orders) <= int(size) {
		return orders, "", nil
	}
	last := orders[size-1]
	return orders[:size], encodeOrderCursor(last), nil
}

func encodeOrderCursor(order domain.Order) string {
	var data [8 + 16]byte
	binary.BigEndian.PutUint64(data[:8], uint64(order.CreatedAt.UnixMicro()))
	copy(data[8:], order.ID[:])
	return base64.RawURLEncoding.EncodeToString(data[:])
}

func decodeOrderCursor(token string) (*domain.OrderCursor, error) {
	if token == "" {
		return nil, nil
	}
	invalid := domain.NewValidationError("page_token", "invalid order cursor")
	if len(token) != base64.RawURLEncoding.EncodedLen(24) {
		return nil, invalid
	}
	data, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || len(data) != 24 {
		return nil, invalid
	}
	cursor := &domain.OrderCursor{
		CreatedAt: time.UnixMicro(int64(binary.BigEndian.Uint64(data[:8]))).UTC(),
		ID:        uuid.UUID(data[8:]),
	}
	if cursor.ID == uuid.Nil || cursor.CreatedAt.Year() < 1 || cursor.CreatedAt.Year() > 9999 {
		return nil, invalid
	}
	return cursor, nil
}
