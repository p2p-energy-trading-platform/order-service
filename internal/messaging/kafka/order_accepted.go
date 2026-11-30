package kafka

import (
	orderv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/order/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"order-service/internal/domain"
)

type OrderCommandEncoder struct{}

func (OrderCommandEncoder) EncodeAccepted(order domain.Order, eventID string) ([]byte, error) {
	return proto.Marshal(&orderv1.OrderAccepted{
		EventId:   eventID,
		OrderId:   order.ID.String(),
		UserId:    order.UserID,
		GridZone:  order.GridID,
		MarketId:  &orderv1.MarketId{DeliverySlotStart: timestamppb.New(order.DeliverySlotStart)},
		Side:      orderv1.Side(orderv1.Side_value["SIDE_"+string(order.Side)]),
		OrderType: orderv1.OrderType(orderv1.OrderType_value["ORDER_TYPE_"+string(order.OrderType)]),
		Status:    orderv1.OrderStatus_ORDER_STATUS_NEW,
		Price:     order.Price,
		Quantity:  order.QuantityWH,
		ExpiresAt: timestamppb.New(order.ExpiresAt),
		CreatedAt: timestamppb.New(order.CreatedAt),
	})
}

func (OrderCommandEncoder) EncodeCancelRequested(order domain.Order, eventID string) ([]byte, error) {
	return proto.Marshal(&orderv1.OrderCancelRequested{
		EventId:     eventID,
		OrderId:     order.ID.String(),
		UserId:      order.UserID,
		RequestedAt: timestamppb.New(order.UpdatedAt),
	})
}
