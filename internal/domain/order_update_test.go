package domain

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestEngineExpiryRequiresSlotEnded(t *testing.T) {
	update := EngineOrderUpdate{
		EventID: uuid.New(), OrderID: uuid.New(), UserID: uuid.New(),
		Status: StatusExpired, Sequence: 2, RemainingWH: 1500, UpdatedAt: time.Now(),
	}
	if err := update.Validate(); err == nil {
		t.Fatal("expiry without SLOT_ENDED was accepted")
	}
	update.Reason = "SLOT_ENDED"
	if err := update.Validate(); err != nil {
		t.Fatalf("valid expiry rejected: %v", err)
	}
}

func TestMarketUpdateOutcomes(t *testing.T) {
	order := Order{OrderType: OrderTypeMarket, Status: StatusPending, QuantityWH: 1000, RemainingQuantityWH: 1000}
	for _, test := range []struct {
		status    Status
		reason    string
		remaining int64
		valid     bool
	}{
		{StatusOpen, "", 1000, false},
		{StatusExpired, "SLOT_ENDED", 1000, false},
		{StatusRejected, "ORDER_EXPIRED", 1000, true},
		{StatusCancelled, "IOC_REMAINDER", 400, true},
		{StatusCancelled, "IOC_REMAINDER", 1000, false},
		{StatusCancelled, "NO_LIQUIDITY", 1000, true},
		{StatusCancelled, "NO_LIQUIDITY", 400, false},
		{StatusFilled, "", 0, true},
	} {
		_, err := order.EngineTransition(EngineOrderUpdate{Status: test.status, Reason: test.reason, RemainingWH: test.remaining})
		if (err == nil) != test.valid {
			t.Errorf("%s / %s with %d Wh remaining: %v, valid = %v", test.status, test.reason, test.remaining, err, test.valid)
		}
	}
}

func TestEngineUpdateReleasesOnlyUnusedSellEnergy(t *testing.T) {
	order := Order{
		Side: SideSell, OrderType: OrderTypeLimit, Status: StatusCancelPending,
		QuantityWH: 2000, RemainingQuantityWH: 1800,
	}
	for _, step := range []struct {
		engineStatus Status
		remaining    int64
		wantStatus   Status
		wantRelease  int64
	}{
		{StatusPartiallyFilled, 1500, StatusCancelPending, 0},
		{StatusCancelled, 1500, StatusCancelled, 1500},
		{StatusCancelled, 1500, StatusCancelled, 1500},
	} {
		update := EngineOrderUpdate{Status: step.engineStatus, RemainingWH: step.remaining}
		if err := update.ValidateQuantity(order.QuantityWH); err != nil {
			t.Fatal(err)
		}
		next, err := order.EngineTransition(update)
		if err != nil || next != step.wantStatus {
			t.Fatalf("transition to %s = %s, %v", step.engineStatus, next, err)
		}
		if next == order.Status && order.RemainingQuantityWH == step.remaining {
			// Echoes go through the sequence-only path, so release is skipped.
			continue
		}
		order.Status, order.RemainingQuantityWH = next, step.remaining
		if got := order.UnusedSellEnergy(); got != step.wantRelease {
			t.Fatalf("release = %d, want %d", got, step.wantRelease)
		}
	}
	if _, err := order.EngineTransition(EngineOrderUpdate{Status: StatusFilled}); err == nil {
		t.Fatal("a later fill must not reverse a terminal cancellation")
	}
}
