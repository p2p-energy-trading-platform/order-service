package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"order-service/internal/domain"
)

type pagedOrders struct {
	OrderReader
	t     *testing.T
	first domain.Order
	next  domain.Order
}

func (s pagedOrders) ListOwnedOrders(_ context.Context, user string, cursor *domain.OrderCursor, limit int) ([]domain.Order, error) {
	s.t.Helper()
	if user != s.first.UserID || limit != 2 {
		s.t.Fatalf("list owner = %s, limit = %d", user, limit)
	}
	if cursor == nil {
		return []domain.Order{s.first, s.next}, nil
	}
	if cursor.ID != s.first.ID || !cursor.CreatedAt.Equal(s.first.CreatedAt) {
		s.t.Fatalf("cursor = %+v, expected the first order", cursor)
	}
	return []domain.Order{s.next}, nil
}

func TestListOrdersContinuesAcrossEqualTimestamps(t *testing.T) {
	user := uuid.NewString()
	created := time.Now().UTC().Truncate(time.Microsecond)
	first := domain.Order{ID: uuid.MustParse("11111111-1111-4111-8111-111111111112"), UserID: user, CreatedAt: created}
	next := domain.Order{ID: uuid.MustParse("11111111-1111-4111-8111-111111111111"), UserID: user, CreatedAt: created}
	queries := NewOrderQueries(pagedOrders{t: t, first: first, next: next})
	page, token, err := queries.List(t.Context(), user, 1, "")
	if err != nil || len(page) != 1 || page[0].ID != first.ID || token == "" {
		t.Fatalf("first page = %v, %q, %v", page, token, err)
	}
	page, token, err = queries.List(t.Context(), user, 1, token)
	if err != nil || len(page) != 1 || page[0].ID != next.ID || token != "" {
		t.Fatalf("last page = %v, %q, %v", page, token, err)
	}
}
