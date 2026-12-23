package postgres

import (
	"testing"

	"github.com/google/uuid"

	"order-service/internal/domain"
)

func TestTradeChecksEnergyPriceAndAllInCap(t *testing.T) {
	trade := domain.TradeExecution{
		BuyerUserID: uuid.New(), SellerUserID: uuid.New(), BuyerGridID: "grid01", SellerGridID: "grid02",
		PricePerKwh: 4600, GridFeePerKwh: 400,
	}
	buy := domain.Order{Side: domain.SideBuy, UserID: trade.BuyerUserID.String(), GridID: trade.BuyerGridID, Price: 5000}
	sell := domain.Order{Side: domain.SideSell, UserID: trade.SellerUserID.String(), GridID: trade.SellerGridID, Price: 4600}
	if err := validateTradeOrders(trade, buy, sell); err != nil {
		t.Fatal(err)
	}
	trade.GridFeePerKwh++
	if validateTradeOrders(trade, buy, sell) == nil {
		t.Fatal("accepted a trade above the buyer cap")
	}
	trade.PricePerKwh--
	if validateTradeOrders(trade, buy, sell) == nil {
		t.Fatal("grid fee counted towards seller minimum")
	}
}
