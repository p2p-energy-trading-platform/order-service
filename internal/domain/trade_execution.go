package domain

import (
	"time"

	"github.com/google/uuid"
)

type TradeExecution struct {
	EventID       uuid.UUID
	BuyerGridID   string
	SellerGridID  string
	ID            uuid.UUID
	BuyOrderID    uuid.UUID
	SellOrderID   uuid.UUID
	BuyerUserID   uuid.UUID
	SellerUserID  uuid.UUID
	QuantityWH    int64
	PricePerKwh   int64
	GridFeePerKwh int64
	ExecutedAt    time.Time
}
