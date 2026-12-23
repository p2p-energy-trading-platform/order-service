package kafka

import (
	"github.com/google/uuid"
	tradev1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/trade/v1"
	"google.golang.org/protobuf/proto"

	"order-service/internal/domain"
)

func DecodeTradeExecuted(payload []byte) (domain.TradeExecution, *UpdateDecodeError) {
	var msg tradev1.TradeExecuted
	if err := proto.Unmarshal(payload, &msg); err != nil {
		return domain.TradeExecution{}, &UpdateDecodeError{Stage: "DECODE", Message: "invalid TradeExecuted protobuf"}
	}
	invalid := func(message string) (domain.TradeExecution, *UpdateDecodeError) {
		return domain.TradeExecution{}, &UpdateDecodeError{Stage: "VALIDATE", EventID: msg.GetEventId(), Message: message}
	}
	var trade domain.TradeExecution
	for _, field := range []struct {
		name, value string
		dest        *uuid.UUID
	}{
		{"event_id", msg.GetEventId(), &trade.EventID},
		{"trade_id", msg.GetTradeId(), &trade.ID},
		{"buy_order_id", msg.GetBuyOrderId(), &trade.BuyOrderID},
		{"sell_order_id", msg.GetSellOrderId(), &trade.SellOrderID},
		{"buyer_user_id", msg.GetBuyerUserId(), &trade.BuyerUserID},
		{"seller_user_id", msg.GetSellerUserId(), &trade.SellerUserID},
	} {
		id, err := uuid.Parse(field.value)
		if err != nil || id == uuid.Nil || len(field.value) != 36 {
			return invalid("invalid " + field.name + " UUID")
		}
		*field.dest = id
	}
	if trade.BuyerUserID == trade.SellerUserID || trade.BuyOrderID == trade.SellOrderID {
		return invalid("trade requires distinct orders and users")
	}
	if msg.GetExecutedAt().CheckValid() != nil || msg.GetExecutedAt().AsTime().IsZero() {
		return invalid("invalid executed_at")
	}
	if msg.GetQuantity() <= 0 || msg.GetQuantity()%domain.QuantityStepWH != 0 || msg.GetExecutionPrice() <= 0 || msg.GetGridFeePerKwh() < 0 {
		return invalid("invalid trade quantity, price or grid fee")
	}
	trade.QuantityWH = msg.GetQuantity()
	trade.PricePerKwh = msg.GetExecutionPrice()
	trade.GridFeePerKwh = msg.GetGridFeePerKwh()
	trade.BuyerGridID = msg.GetBuyerGridId()
	trade.SellerGridID = msg.GetSellerGridId()
	trade.ExecutedAt = msg.GetExecutedAt().AsTime()
	return trade, nil
}
