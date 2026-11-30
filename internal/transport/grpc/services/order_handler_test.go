package services

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	orderv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/order/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"order-service/internal/domain"
	"order-service/internal/service"
)

type createOrderFunc func(context.Context, string, domain.CreateOrderRequest) (service.CreateOrderResult, error)

func (f createOrderFunc) Create(ctx context.Context, userID string, request domain.CreateOrderRequest) (service.CreateOrderResult, error) {
	return f(ctx, userID, request)
}

func TestCreateOrderMapsGatewayIdentityAndMarketOrder(t *testing.T) {
	userID, orderID := uuid.New(), uuid.New()
	start := time.Now().UTC().Truncate(time.Hour).Add(time.Hour)
	handler := NewOrderHandler(createOrderFunc(func(_ context.Context, caller string, request domain.CreateOrderRequest) (service.CreateOrderResult, error) {
		if caller != userID.String() || request.OrderType != domain.OrderTypeMarket || request.Side != domain.SideBuy ||
			request.Price != 4500 || request.QuantityWH != 1000 || request.IdempotencyKey != "order-key" || !request.DeliveryStart.Equal(start) || !request.DeliveryEnd.IsZero() {
			t.Fatalf("caller = %q, request = %+v", caller, request)
		}
		return service.CreateOrderResult{Order: domain.Order{
			ID: orderID, Side: request.Side, OrderType: request.OrderType,
			Status: domain.StatusPending, QuantityWH: 1000, RemainingQuantityWH: 1000,
		}, Replayed: true}, nil
	}), nil, nil)
	request := &orderv1.CreateOrderRequest{
		IdempotencyKey: "order-key", Side: orderv1.Side_SIDE_BUY,
		OrderType: orderv1.OrderType_ORDER_TYPE_MARKET, PricePerKwh: 4500, QuantityWh: 1000,
		DeliverySlotStart: timestamppb.New(start),
	}
	if _, err := handler.CreateOrder(t.Context(), request); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("missing identity: %v", err)
	}
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("x-gridx-user-id", userID.String()))
	response, err := handler.CreateOrder(ctx, request)
	order := response.GetOrder()
	if err != nil || order.GetOrderId() != orderID.String() || order.GetStatus() != orderv1.OrderLifecycleStatus_ORDER_LIFECYCLE_STATUS_PENDING ||
		order.GetOrderType() != orderv1.OrderType_ORDER_TYPE_MARKET || order.GetFilledQuantityWh() != 0 || !response.GetReplayed() {
		t.Fatalf("CreateOrder = %v, %v", response, err)
	}
}

type cancelOrderFunc func(context.Context, string, uuid.UUID, domain.CommandMetadata) (domain.Order, error)

func (f cancelOrderFunc) RequestCancellation(ctx context.Context, userID string, id uuid.UUID, meta domain.CommandMetadata) (domain.Order, error) {
	return f(ctx, userID, id, meta)
}

func TestCancelOrderUsesAuthenticatedOwner(t *testing.T) {
	userID, orderID := uuid.NewString(), uuid.New()
	for _, tt := range []struct {
		err  error
		code codes.Code
	}{
		{nil, codes.OK},
		{domain.ErrOrderNotFound, codes.NotFound},
		{domain.ErrOrderNotCancellable, codes.Aborted},
	} {
		cancel := cancelOrderFunc(func(_ context.Context, user string, id uuid.UUID, meta domain.CommandMetadata) (domain.Order, error) {
			if user != userID || id != orderID || meta.RequestID != "request-1" {
				t.Fatalf("unexpected cancel request: user=%q id=%s metadata=%+v", user, id, meta)
			}
			return domain.Order{ID: orderID, Status: domain.StatusCancelPending}, tt.err
		})
		handler := NewOrderHandler(nil, nil, service.NewCancelOrderUseCase(cancel))
		ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("x-gridx-user-id", userID, "x-request-id", "request-1"))
		response, err := handler.CancelOrder(ctx, &orderv1.CancelOrderRequest{OrderId: orderID.String()})
		if status.Code(err) != tt.code {
			t.Fatalf("CancelOrder error = %v, want %s", err, tt.code)
		}
		if tt.err == nil && response.GetOrder().GetStatus() != orderv1.OrderLifecycleStatus_ORDER_LIFECYCLE_STATUS_CANCEL_PENDING {
			t.Fatalf("unexpected response: %v", response)
		}
	}
}
