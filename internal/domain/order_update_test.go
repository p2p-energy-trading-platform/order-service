package domain

import "testing"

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
