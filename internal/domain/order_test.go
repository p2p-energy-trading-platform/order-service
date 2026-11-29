package domain

import (
	"errors"
	"testing"
	"time"
)

func TestValidateCreateOrderBoundaries(t *testing.T) {
	now := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	valid := CreateOrderRequest{
		IdempotencyKey: "order_key_1",
		Side:           SideSell, OrderType: OrderTypeLimit,
		Price: MinPrice, QuantityWH: MinQuantityWH,
		DeliveryStart: now.Add(30 * time.Minute),
	}
	if err := ValidateCreateOrder(NormalizeCreateOrder(valid), now); err != nil {
		t.Fatalf("valid request rejected: %v", err)
	}

	tests := []struct {
		name   string
		change func(*CreateOrderRequest)
		want   error
	}{
		{"quantity step", func(r *CreateOrderRequest) { r.QuantityWH = 150 }, ErrQuantityPrecisionInvalid},
		{"quantity range", func(r *CreateOrderRequest) { r.QuantityWH = MaxQuantityWH + QuantityStepWH }, ErrQuantityOutOfRange},
		{"unaligned slot", func(r *CreateOrderRequest) { r.DeliveryStart = r.DeliveryStart.Add(time.Minute) }, ErrSlotInvalid},
		{"expired slot", func(r *CreateOrderRequest) { r.DeliveryStart = now }, ErrOrderSlotExpired},
		{"far slot", func(r *CreateOrderRequest) { r.DeliveryStart = now.Add(BookingHorizon + 30*time.Minute) }, ErrSlotTooFar},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := valid
			test.change(&request)
			err := ValidateCreateOrder(NormalizeCreateOrder(request), now)
			if !errors.Is(err, test.want) {
				t.Fatalf("error = %v, want %v", err, test.want)
			}
		})
	}
}

func TestNewPendingMarketOrderExpiresAfterThirtySeconds(t *testing.T) {
	now := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	request := NormalizeCreateOrder(CreateOrderRequest{
		IdempotencyKey: "market_key", Side: SideBuy, OrderType: OrderTypeMarket,
		Price: 5_000, QuantityWH: 1_000, DeliveryStart: now.Add(time.Hour),
	})
	order := NewPendingOrder("d9428888-122b-11e1-b85c-61cd3cbb3210", request, Participant{GridID: "grid-a"}, now)
	if want := now.Add(MarketLifetime); !order.ExpiresAt.Equal(want) {
		t.Fatalf("ExpiresAt = %s, want %s", order.ExpiresAt, want)
	}
}

func TestReadingFreshnessBoundaries(t *testing.T) {
	now := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	if err := ValidateReading(now.Add(-ReadingMaxAge), 1, -0.5, now); err != nil {
		t.Fatalf("reading at age limit rejected: %v", err)
	}
	if err := ValidateReading(now.Add(ReadingFutureSkew), 1, 0, now); err != nil {
		t.Fatalf("reading at future-skew limit rejected: %v", err)
	}
	if !errors.Is(ValidateReading(now.Add(-ReadingMaxAge-time.Nanosecond), 1, 0, now), ErrReadingStale) {
		t.Fatal("reading older than age limit was accepted")
	}
}
