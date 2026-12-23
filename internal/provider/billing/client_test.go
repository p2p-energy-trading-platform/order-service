package billing

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	billingv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/billing/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"order-service/internal/domain"
)

type reserveClient struct {
	billingv1.OrderBillingServiceClient
	request *billingv1.ReserveCreditsRequest
	err     error
}

type settlementClient struct {
	billingv1.OrderBillingServiceClient
	settle  *billingv1.SettleTradeRequest
	release *billingv1.ReleaseReservationRequest
}

func (c *settlementClient) SettleTrade(_ context.Context, req *billingv1.SettleTradeRequest, _ ...grpc.CallOption) (*billingv1.SettleTradeResponse, error) {
	c.settle = req
	return &billingv1.SettleTradeResponse{}, nil
}

func (c *settlementClient) ReleaseReservation(_ context.Context, req *billingv1.ReleaseReservationRequest, _ ...grpc.CallOption) (*billingv1.ReleaseReservationResponse, error) {
	c.release = req
	return &billingv1.ReleaseReservationResponse{}, nil
}

func TestSettlementKeepsReservationUntilExplicitRelease(t *testing.T) {
	rpc := &settlementClient{}
	client := New(rpc)
	trade := domain.TradeExecution{
		ID: uuid.New(), BuyOrderID: uuid.New(), SellOrderID: uuid.New(),
		BuyerUserID: uuid.New(), SellerUserID: uuid.New(),
		QuantityWH: 1000, PricePerKwh: 4500, GridFeePerKwh: 400, ExecutedAt: time.Now(),
	}
	if err := client.SettleTrade(t.Context(), trade); err != nil {
		t.Fatal(err)
	}
	request := rpc.settle
	if request.GetTradeId() != trade.ID.String() || request.GetBuyOrderId() != trade.BuyOrderID.String() ||
		request.GetSellOrderId() != trade.SellOrderID.String() || request.GetBuyerUserId() != trade.BuyerUserID.String() ||
		request.GetSellerUserId() != trade.SellerUserID.String() || request.GetQtyWh() != trade.QuantityWH ||
		request.GetPricePerKwh() != trade.PricePerKwh || !request.GetExecutedAt().AsTime().Equal(trade.ExecutedAt) ||
		request.GetGridFeePerKwh() != trade.GridFeePerKwh || request.GetBuyOrderFinal() {
		t.Fatalf("unexpected settlement request: %v", request)
	}
	if err := client.ReleaseReservation(t.Context(), trade.BuyOrderID, domain.StatusCancelled); err != nil {
		t.Fatal(err)
	}
	if rpc.release.GetOrderId() != trade.BuyOrderID.String() ||
		rpc.release.GetReason() != billingv1.ReleaseReason_RELEASE_REASON_CANCELLED {
		t.Fatalf("unexpected release request: %v", rpc.release)
	}
}

func (c *reserveClient) ReserveCredits(_ context.Context, req *billingv1.ReserveCreditsRequest, _ ...grpc.CallOption) (*billingv1.ReserveCreditsResponse, error) {
	c.request = req
	return &billingv1.ReserveCreditsResponse{}, c.err
}

func TestReserveCreditsMapsMarketProtectionPriceAndWalletRejection(t *testing.T) {
	st, err := status.New(codes.FailedPrecondition, "insufficient available funds").WithDetails(
		&errdetails.ErrorInfo{Domain: "billing.gridx", Reason: "INSUFFICIENT_FUNDS"})
	if err != nil {
		t.Fatal(err)
	}
	rpc := &reserveClient{err: st.Err()}
	order := domain.NewOrder{ID: uuid.New(), UserID: uuid.NewString(), OrderType: domain.OrderTypeMarket, Price: 4500, QuantityWH: 1000}
	err = New(rpc).ReserveCredits(t.Context(), order)
	if !errors.Is(err, domain.ErrInsufficientFunds) {
		t.Fatalf("ReserveCredits error = %v", err)
	}
	got := rpc.request
	if got.GetOrderId() != order.ID.String() || got.GetUserId() != order.UserID ||
		got.GetOrderType() != billingv1.OrderType_ORDER_TYPE_MARKET || got.GetMaxPricePerKwh() != order.Price ||
		got.GetQtyWh() != order.QuantityWH || got.GetExpiresAt() != nil {
		t.Fatalf("incorrect reservation request: %v", got)
	}
}
