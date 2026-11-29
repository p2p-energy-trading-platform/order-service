package services

import (
	"context"

	"github.com/google/uuid"
	orderv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/order/v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/timestamppb"

	"order-service/internal/domain"
	"order-service/internal/service"
)

type OrderCreator interface {
	Create(context.Context, string, domain.CreateOrderRequest) (service.CreateOrderResult, error)
}

type OrderHandler struct {
	orderv1.UnimplementedOrderServiceServer
	creator OrderCreator
}

func NewOrderHandler(creator OrderCreator) *OrderHandler {
	return &OrderHandler{creator: creator}
}

func (h *OrderHandler) CreateOrder(ctx context.Context, request *orderv1.CreateOrderRequest) (*orderv1.CreateOrderResponse, error) {
	identities := metadata.ValueFromIncomingContext(ctx, "x-gridx-user-id")
	if len(identities) != 1 {
		return nil, toStatus(domain.ErrUnauthenticated)
	}
	userID, err := uuid.Parse(identities[0])
	if err != nil || userID == uuid.Nil || len(identities[0]) != 36 {
		return nil, toStatus(domain.ErrUnauthenticated)
	}

	start, end := request.GetDeliverySlotStart(), request.GetDeliverySlotEnd()
	if start.CheckValid() != nil || (end != nil && (end.CheckValid() != nil || end.AsTime().IsZero())) {
		return nil, toStatus(domain.ErrSlotInvalid)
	}
	input := domain.CreateOrderRequest{
		IdempotencyKey: request.GetIdempotencyKey(),
		Price:          request.GetPricePerKwh(),
		QuantityWH:     request.GetQuantityWh(),
		DeliveryStart:  start.AsTime(),
	}
	if end != nil {
		input.DeliveryEnd = end.AsTime()
	}
	switch request.GetSide() {
	case orderv1.Side_SIDE_BUY:
		input.Side = domain.SideBuy
	case orderv1.Side_SIDE_SELL:
		input.Side = domain.SideSell
	}
	switch request.GetOrderType() {
	case orderv1.OrderType_ORDER_TYPE_LIMIT:
		input.OrderType = domain.OrderTypeLimit
	case orderv1.OrderType_ORDER_TYPE_MARKET:
		input.OrderType = domain.OrderTypeMarket
	}

	result, err := h.creator.Create(ctx, userID.String(), input)
	if err != nil {
		return nil, toStatus(err)
	}
	return &orderv1.CreateOrderResponse{Order: orderResponse(result.Order), Replayed: result.Replayed}, nil
}

func orderResponse(order domain.Order) *orderv1.Order {
	return &orderv1.Order{
		OrderId:             order.ID.String(),
		Side:                orderv1.Side(orderv1.Side_value["SIDE_"+string(order.Side)]),
		OrderType:           orderv1.OrderType(orderv1.OrderType_value["ORDER_TYPE_"+string(order.OrderType)]),
		Status:              orderv1.OrderLifecycleStatus(orderv1.OrderLifecycleStatus_value["ORDER_LIFECYCLE_STATUS_"+string(order.Status)]),
		StatusReason:        order.StatusReason,
		PricePerKwh:         order.Price,
		QuantityWh:          order.QuantityWH,
		RemainingQuantityWh: order.RemainingQuantityWH,
		FilledQuantityWh:    order.QuantityWH - order.RemainingQuantityWH,
		GridId:              order.GridID,
		DeliverySlotStart:   timestamppb.New(order.DeliverySlotStart),
		DeliverySlotEnd:     timestamppb.New(order.DeliverySlotEnd),
		ExpiresAt:           timestamppb.New(order.ExpiresAt),
		CreatedAt:           timestamppb.New(order.CreatedAt),
		UpdatedAt:           timestamppb.New(order.UpdatedAt),
	}
}
