package kafka

import (
	"fmt"

	orderv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/order/v1"
	"google.golang.org/protobuf/types/known/timestamppb"

	"order-service/internal/store/postgres"
)

// ToRecoveredOrder converts a persisted Order Service order into the
// engine-facing recovery protobuf representation.
func ToRecoveredOrder(order postgres.RecoveryOrder) (*orderv1.RecoveredOrder, error) {
	if order.MESequence <= 0 {
		return nil, fmt.Errorf("order %s has no acknowledged matching-engine sequence", order.OrderID)
	}

	side, err := recoverySide(order.Side)
	if err != nil {
		return nil, err
	}

	orderType, err := recoveryOrderType(order.OrderType)
	if err != nil {
		return nil, err
	}

	status, err := recoveryStatus(order.Status, order.QuantityWH, order.RemainingQuantityWH)
	if err != nil {
		return nil, err
	}

	return &orderv1.RecoveredOrder{
		OrderId:           order.OrderID,
		UserId:            order.UserID,
		GridId:            order.GridID,
		Side:              side,
		OrderType:         orderType,
		Price:             order.Price,
		Quantity:          order.QuantityWH,
		RemainingQuantity: order.RemainingQuantityWH,
		DeliverySlotStart: timestamppb.New(order.DeliverySlotStart),
		ExpiresAt:         timestamppb.New(order.ExpiresAt),
		Status:            status,
		LastOrderSeq:      uint64(order.MESequence),
		CreatedAt:         timestamppb.New(order.CreatedAt),
	}, nil
}

func recoverySide(side string) (orderv1.Side, error) {
	switch side {
	case "BUY":
		return orderv1.Side_SIDE_BUY, nil
	case "SELL":
		return orderv1.Side_SIDE_SELL, nil
	default:
		return orderv1.Side_SIDE_UNSPECIFIED, fmt.Errorf("unsupported recovery order side %q", side)
	}
}

func recoveryOrderType(orderType string) (orderv1.OrderType, error) {
	switch orderType {
	case "LIMIT":
		return orderv1.OrderType_ORDER_TYPE_LIMIT, nil
	case "MARKET":
		return orderv1.OrderType_ORDER_TYPE_MARKET, nil
	default:
		return orderv1.OrderType_ORDER_TYPE_UNSPECIFIED, fmt.Errorf("unsupported recovery order type %q", orderType)
	}
}

func recoveryStatus(status string, quantity, remaining int64) (orderv1.OrderStatus, error) {
	switch status {
	case "OPEN":
		return orderv1.OrderStatus_ORDER_STATUS_NEW, nil
	case "PARTIALLY_FILLED":
		return orderv1.OrderStatus_ORDER_STATUS_PARTIALLY_FILLED, nil
	case "CANCEL_PENDING":
		if remaining == quantity {
			return orderv1.OrderStatus_ORDER_STATUS_NEW, nil
		}
		return orderv1.OrderStatus_ORDER_STATUS_PARTIALLY_FILLED, nil
	case "FILLED":
		return orderv1.OrderStatus_ORDER_STATUS_FILLED, nil
	case "CANCELLED":
		return orderv1.OrderStatus_ORDER_STATUS_CANCELLED, nil
	case "EXPIRED":
		return orderv1.OrderStatus_ORDER_STATUS_EXPIRED, nil
	case "REJECTED":
		return orderv1.OrderStatus_ORDER_STATUS_REJECTED, nil
	case "PENDING":
		return orderv1.OrderStatus_ORDER_STATUS_UNSPECIFIED, fmt.Errorf("unacknowledged PENDING order must not be included in recovery")
	default:
		return orderv1.OrderStatus_ORDER_STATUS_UNSPECIFIED, fmt.Errorf("unsupported recovery order status %q", status)
	}
}
