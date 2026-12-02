package kafka

import (
	"testing"
	"time"

	orderv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/order/v1"

	"order-service/internal/store/postgres"
)

func TestToRecoveredOrder(t *testing.T) {
	now := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)

	base := postgres.RecoveryOrder{
		OrderID:             "11111111-1111-4111-8111-111111111111",
		UserID:              "22222222-2222-4222-8222-222222222222",
		GridID:              "grid-1",
		Side:                "BUY",
		OrderType:           "LIMIT",
		Price:               125,
		QuantityWH:          1000,
		RemainingQuantityWH: 1000,
		DeliverySlotStart:   now,
		ExpiresAt:           now.Add(time.Hour),
		Status:              "OPEN",
		MESequence:          42,
		CreatedAt:           now,
	}

	tests := []struct {
		name       string
		status     string
		remaining  int64
		wantStatus orderv1.OrderStatus
		wantErr    bool
	}{
		{"open", "OPEN", 1000, orderv1.OrderStatus_ORDER_STATUS_NEW, false},
		{"partially filled", "PARTIALLY_FILLED", 400, orderv1.OrderStatus_ORDER_STATUS_PARTIALLY_FILLED, false},
		{"cancel pending without fill", "CANCEL_PENDING", 1000, orderv1.OrderStatus_ORDER_STATUS_NEW, false},
		{"cancel pending after partial fill", "CANCEL_PENDING", 400, orderv1.OrderStatus_ORDER_STATUS_PARTIALLY_FILLED, false},
		{"filled", "FILLED", 0, orderv1.OrderStatus_ORDER_STATUS_FILLED, false},
		{"cancelled", "CANCELLED", 400, orderv1.OrderStatus_ORDER_STATUS_CANCELLED, false},
		{"expired", "EXPIRED", 1000, orderv1.OrderStatus_ORDER_STATUS_EXPIRED, false},
		{"rejected", "REJECTED", 1000, orderv1.OrderStatus_ORDER_STATUS_REJECTED, false},
		{"pending excluded", "PENDING", 1000, orderv1.OrderStatus_ORDER_STATUS_UNSPECIFIED, true},
		{"unknown status", "UNKNOWN", 1000, orderv1.OrderStatus_ORDER_STATUS_UNSPECIFIED, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			order := base
			order.Status = tt.status
			order.RemainingQuantityWH = tt.remaining

			got, err := ToRecoveredOrder(order)
			if (err != nil) != tt.wantErr {
				t.Fatalf("ToRecoveredOrder() error = %v, wantErr %v", err, tt.wantErr)
			}
			if err != nil {
				return
			}
			if got.GetStatus() != tt.wantStatus {
				t.Errorf("status = %v, want %v", got.GetStatus(), tt.wantStatus)
			}
			if got.GetLastOrderSeq() != uint64(base.MESequence) {
				t.Errorf("last order sequence = %d, want %d", got.GetLastOrderSeq(), base.MESequence)
			}
			if got.GetQuantity() != base.QuantityWH || got.GetRemainingQuantity() != tt.remaining {
				t.Errorf("quantity mapping incorrect: quantity=%d remaining=%d", got.GetQuantity(), got.GetRemainingQuantity())
			}
			if got.GetSide() != orderv1.Side_SIDE_BUY || got.GetOrderType() != orderv1.OrderType_ORDER_TYPE_LIMIT {
				t.Errorf("side/order type mapping incorrect: side=%v type=%v", got.GetSide(), got.GetOrderType())
			}
		})
	}
}

func TestToRecoveredOrderRejectsUnacknowledgedSequence(t *testing.T) {
	order := postgres.RecoveryOrder{
		OrderID:   "11111111-1111-4111-8111-111111111111",
		Side:      "BUY",
		OrderType: "LIMIT",
		Status:    "OPEN",
	}

	if _, err := ToRecoveredOrder(order); err == nil {
		t.Fatal("expected an error for an order without an acknowledged sequence")
	}
}

func TestToRecoveredOrderRejectsInvalidSideAndType(t *testing.T) {
	base := postgres.RecoveryOrder{
		OrderID:             "11111111-1111-4111-8111-111111111111",
		Side:                "BUY",
		OrderType:           "LIMIT",
		QuantityWH:          100,
		RemainingQuantityWH: 100,
		Status:              "OPEN",
		MESequence:          1,
	}

	t.Run("invalid side", func(t *testing.T) {
		order := base
		order.Side = "UNKNOWN"
		if _, err := ToRecoveredOrder(order); err == nil {
			t.Fatal("expected invalid side error")
		}
	})

	t.Run("invalid order type", func(t *testing.T) {
		order := base
		order.OrderType = "UNKNOWN"
		if _, err := ToRecoveredOrder(order); err == nil {
			t.Fatal("expected invalid order type error")
		}
	})
}
