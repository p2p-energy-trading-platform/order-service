package kafka

import (
	"testing"
	"time"

	"github.com/google/uuid"
	orderv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/order/v1"
	"google.golang.org/protobuf/proto"

	"order-service/internal/domain"
)

func TestEncodeAcceptedMarketOrder(t *testing.T) {
	order := domain.Order{
		ID: uuid.New(), UserID: uuid.NewString(), GridID: "grid-a",
		Side: domain.SideSell, OrderType: domain.OrderTypeMarket, Status: domain.StatusPending,
		Price: 4500, QuantityWH: 1000, DeliverySlotStart: time.Now().UTC().Truncate(time.Hour),
	}
	eventID := uuid.NewString()
	payload, err := (AcceptedEventEncoder{}).EncodeAccepted(order, eventID)
	if err != nil {
		t.Fatal(err)
	}
	event := &orderv1.OrderAccepted{}
	if err := proto.Unmarshal(payload, event); err != nil {
		t.Fatal(err)
	}
	if event.GetOrderId() != order.ID.String() || event.GetUserId() != order.UserID || event.GetEventId() != eventID ||
		event.GetGridZone() != order.GridID || event.GetSide() != orderv1.Side_SIDE_SELL || event.GetOrderType() != orderv1.OrderType_ORDER_TYPE_MARKET ||
		event.GetStatus() != orderv1.OrderStatus_ORDER_STATUS_NEW || event.GetPrice() != order.Price || event.GetQuantity() != order.QuantityWH ||
		!event.GetMarketId().GetDeliverySlotStart().AsTime().Equal(order.DeliverySlotStart) {
		t.Fatalf("unexpected placement: %v", event)
	}
}
