package domain

import "testing"

func TestCanRequestCancellation(t *testing.T) {
	for _, tt := range []struct {
		status Status
		limit  bool
		market bool
	}{
		{StatusPending, true, true},
		{StatusOpen, true, false},
		{StatusPartiallyFilled, true, false},
		{StatusCancelPending, false, false},
		{StatusFilled, false, false},
		{StatusCancelled, false, false},
		{StatusExpired, false, false},
		{StatusRejected, false, false},
	} {
		limit := Order{Status: tt.status, OrderType: OrderTypeLimit}
		market := Order{Status: tt.status, OrderType: OrderTypeMarket}
		if got := limit.CanRequestCancellation(); got != tt.limit {
			t.Errorf("LIMIT %s can request cancellation = %v, want %v", tt.status, got, tt.limit)
		}
		if got := market.CanRequestCancellation(); got != tt.market {
			t.Errorf("MARKET %s can request cancellation = %v, want %v", tt.status, got, tt.market)
		}
	}
}
