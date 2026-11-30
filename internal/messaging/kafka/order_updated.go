package kafka

import (
	"fmt"
	"strings"

	"github.com/google/uuid"
	orderv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/order/v1"
	"google.golang.org/protobuf/proto"

	"order-service/internal/domain"
)

type UpdateDecodeError struct {
	Stage   string
	EventID string
	Message string
}

func (e *UpdateDecodeError) Error() string { return e.Message }

func DecodeOrderUpdated(payload []byte) (domain.EngineOrderUpdate, *UpdateDecodeError) {
	var msg orderv1.OrderUpdated
	if err := proto.Unmarshal(payload, &msg); err != nil {
		return domain.EngineOrderUpdate{}, &UpdateDecodeError{Stage: "DECODE", Message: "invalid OrderUpdated protobuf"}
	}
	eventID, err := uuid.Parse(msg.GetEventId())
	if err != nil || eventID == uuid.Nil || len(msg.GetEventId()) != 36 {
		return domain.EngineOrderUpdate{}, &UpdateDecodeError{Stage: "DECODE", EventID: msg.GetEventId(), Message: "invalid event_id UUID"}
	}
	update, err := toEngineUpdate(&msg, eventID)
	if err != nil {
		return domain.EngineOrderUpdate{}, &UpdateDecodeError{Stage: "VALIDATE", EventID: eventID.String(), Message: err.Error()}
	}
	return update, nil
}

func toEngineUpdate(msg *orderv1.OrderUpdated, eventID uuid.UUID) (domain.EngineOrderUpdate, error) {
	orderID, err := uuid.Parse(msg.GetOrderId())
	if err != nil || orderID == uuid.Nil || len(msg.GetOrderId()) != 36 {
		return domain.EngineOrderUpdate{}, fmt.Errorf("invalid order_id UUID")
	}
	userID, err := uuid.Parse(msg.GetUserId())
	if err != nil || userID == uuid.Nil || len(msg.GetUserId()) != 36 {
		return domain.EngineOrderUpdate{}, fmt.Errorf("invalid user_id UUID")
	}
	if err := msg.GetUpdatedAt().CheckValid(); err != nil {
		return domain.EngineOrderUpdate{}, fmt.Errorf("invalid updated_at timestamp")
	}
	status, expectedEventType := engineStatus(msg.GetStatus())
	if status == "" || msg.GetEventType() != expectedEventType {
		return domain.EngineOrderUpdate{}, fmt.Errorf("engine event type disagrees with status")
	}
	var reason string
	if msg.GetReason() != orderv1.OrderUpdateReason_ORDER_UPDATE_REASON_UNSPECIFIED {
		name, ok := orderv1.OrderUpdateReason_name[int32(msg.GetReason())]
		if !ok {
			return domain.EngineOrderUpdate{}, fmt.Errorf("invalid engine update reason")
		}
		reason = strings.TrimPrefix(name, "ORDER_UPDATE_REASON_")
	}
	update := domain.EngineOrderUpdate{
		EventID: eventID, OrderID: orderID, UserID: userID, Status: status,
		RemainingWH: msg.GetRemainingQuantity(), Sequence: msg.GetOrderSeq(),
		Reason: reason, UpdatedAt: msg.GetUpdatedAt().AsTime(),
	}
	return update, update.Validate()
}

func engineStatus(status orderv1.OrderStatus) (domain.Status, orderv1.OrderUpdateType) {
	switch status {
	case orderv1.OrderStatus_ORDER_STATUS_NEW:
		return domain.StatusOpen, orderv1.OrderUpdateType_ORDER_UPDATE_TYPE_UPDATED
	case orderv1.OrderStatus_ORDER_STATUS_PARTIALLY_FILLED:
		return domain.StatusPartiallyFilled, orderv1.OrderUpdateType_ORDER_UPDATE_TYPE_PARTIALLY_FILLED
	case orderv1.OrderStatus_ORDER_STATUS_FILLED:
		return domain.StatusFilled, orderv1.OrderUpdateType_ORDER_UPDATE_TYPE_FILLED
	case orderv1.OrderStatus_ORDER_STATUS_CANCELLED:
		return domain.StatusCancelled, orderv1.OrderUpdateType_ORDER_UPDATE_TYPE_CANCELLED
	case orderv1.OrderStatus_ORDER_STATUS_EXPIRED:
		return domain.StatusExpired, orderv1.OrderUpdateType_ORDER_UPDATE_TYPE_EXPIRED
	case orderv1.OrderStatus_ORDER_STATUS_REJECTED:
		return domain.StatusRejected, orderv1.OrderUpdateType_ORDER_UPDATE_TYPE_REJECTED
	default:
		return "", orderv1.OrderUpdateType_ORDER_UPDATE_TYPE_UNSPECIFIED
	}
}
