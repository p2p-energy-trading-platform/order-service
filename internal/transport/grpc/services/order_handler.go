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
	creator  OrderCreator
	queries  *service.OrderQueries
	canceler *service.CancelOrderUseCase
}

func NewOrderHandler(creator OrderCreator, queries *service.OrderQueries, canceler *service.CancelOrderUseCase) *OrderHandler {
	return &OrderHandler{creator: creator, queries: queries, canceler: canceler}
}

func callerID(ctx context.Context) (string, error) {
	identities := metadata.ValueFromIncomingContext(ctx, "x-gridx-user-id")
	if len(identities) != 1 {
		return "", domain.ErrUnauthenticated
	}
	userID, err := uuid.Parse(identities[0])
	if err != nil || userID == uuid.Nil || len(identities[0]) != 36 {
		return "", domain.ErrUnauthenticated
	}
	return userID.String(), nil
}

func (h *OrderHandler) CreateOrder(ctx context.Context, request *orderv1.CreateOrderRequest) (*orderv1.CreateOrderResponse, error) {
	userID, err := callerID(ctx)
	if err != nil {
		return nil, toStatus(err)
	}

	start, end := request.GetDeliverySlotStart(), request.GetDeliverySlotEnd()
	if start.CheckValid() != nil || (end != nil && (end.CheckValid() != nil || end.AsTime().IsZero())) {
		return nil, toStatus(domain.ErrSlotInvalid)
	}
	input := domain.CreateOrderRequest{
		IdempotencyKey:  request.GetIdempotencyKey(),
		Price:           request.GetPricePerKwh(),
		QuantityWH:      request.GetQuantityWh(),
		DeliveryStart:   start.AsTime(),
		CommandMetadata: commandMetadata(ctx),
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

	result, err := h.creator.Create(ctx, userID, input)
	if err != nil {
		return nil, toStatus(err)
	}
	return &orderv1.CreateOrderResponse{Order: orderResponse(result.Order), Replayed: result.Replayed}, nil
}

func commandMetadata(ctx context.Context) domain.CommandMetadata {
	return domain.CommandMetadata{
		RequestID:   singleMetadataValue(ctx, "x-request-id"),
		Traceparent: singleMetadataValue(ctx, "traceparent"),
	}
}

func singleMetadataValue(ctx context.Context, key string) string {
	values := metadata.ValueFromIncomingContext(ctx, key)
	if len(values) == 1 {
		return values[0]
	}
	return ""
}

func parseOrderID(value string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil || len(value) != 36 {
		return uuid.Nil, domain.NewValidationError("order_id", "must be a UUID")
	}
	return id, nil
}

func (h *OrderHandler) GetOrder(ctx context.Context, request *orderv1.GetOrderRequest) (*orderv1.GetOrderResponse, error) {
	user, err := callerID(ctx)
	if err != nil {
		return nil, toStatus(err)
	}
	id, err := parseOrderID(request.GetOrderId())
	if err != nil {
		return nil, toStatus(err)
	}
	order, err := h.queries.Get(ctx, user, id)
	if err != nil {
		return nil, toStatus(err)
	}
	return &orderv1.GetOrderResponse{Order: orderResponse(order)}, nil
}

func (h *OrderHandler) CancelOrder(ctx context.Context, request *orderv1.CancelOrderRequest) (*orderv1.CancelOrderResponse, error) {
	user, err := callerID(ctx)
	if err != nil {
		return nil, toStatus(err)
	}
	id, err := parseOrderID(request.GetOrderId())
	if err != nil {
		return nil, toStatus(err)
	}
	order, err := h.canceler.Cancel(ctx, user, id, commandMetadata(ctx))
	if err != nil {
		return nil, toStatus(err)
	}
	return &orderv1.CancelOrderResponse{Order: orderResponse(order)}, nil
}

func (h *OrderHandler) ListOrders(ctx context.Context, request *orderv1.ListOrdersRequest) (*orderv1.ListOrdersResponse, error) {
	user, err := callerID(ctx)
	if err != nil {
		return nil, toStatus(err)
	}
	orders, token, err := h.queries.List(ctx, user, request.GetPageSize(), request.GetPageToken())
	if err != nil {
		return nil, toStatus(err)
	}
	response := &orderv1.ListOrdersResponse{NextPageToken: token, Orders: make([]*orderv1.Order, 0, len(orders))}
	for _, order := range orders {
		response.Orders = append(response.Orders, orderResponse(order))
	}
	return response, nil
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
