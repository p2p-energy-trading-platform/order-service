package billing

import (
	"context"
	"time"

	"github.com/google/uuid"
	billingv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/billing/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"order-service/internal/domain"
)

const callTimeout = time.Second

type Client struct {
	client billingv1.OrderBillingServiceClient
}

// SettleTrade settles a single fill. Hold release is handled separately after
// the cumulative settled quantity catches up with the terminal order state.
func (c *Client) SettleTrade(ctx context.Context, trade domain.TradeExecution) error {
	callCtx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	_, err := c.client.SettleTrade(callCtx, &billingv1.SettleTradeRequest{
		TradeId: trade.ID.String(), BuyOrderId: trade.BuyOrderID.String(), SellOrderId: trade.SellOrderID.String(),
		BuyerUserId: trade.BuyerUserID.String(), SellerUserId: trade.SellerUserID.String(),
		QtyWh: trade.QuantityWH, PricePerKwh: trade.PricePerKwh, GridFeePerKwh: trade.GridFeePerKwh,
		BuyOrderFinal: false, ExecutedAt: timestamppb.New(trade.ExecutedAt),
	})
	return err
}

func (c *Client) ReleaseReservation(ctx context.Context, orderID uuid.UUID, finalStatus domain.Status) error {
	var reason billingv1.ReleaseReason
	switch finalStatus {
	case domain.StatusFilled:
		reason = billingv1.ReleaseReason_RELEASE_REASON_FILLED
	case domain.StatusCancelled:
		reason = billingv1.ReleaseReason_RELEASE_REASON_CANCELLED
	case domain.StatusExpired:
		reason = billingv1.ReleaseReason_RELEASE_REASON_EXPIRED
	case domain.StatusRejected:
		reason = billingv1.ReleaseReason_RELEASE_REASON_REJECTED
	default:
		return status.Error(codes.FailedPrecondition, "order status does not permit wallet release")
	}
	callCtx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	_, err := c.client.ReleaseReservation(callCtx, &billingv1.ReleaseReservationRequest{
		OrderId: orderID.String(), Reason: reason,
	})
	if status.Code(err) == codes.NotFound {
		for _, detail := range status.Convert(err).Details() {
			if info, ok := detail.(*errdetails.ErrorInfo); ok && info.GetDomain() == "billing.gridx" && info.GetReason() == "HOLD_NOT_FOUND" {
				return domain.ErrHoldNotFound
			}
		}
	}
	return err
}

func New(client billingv1.OrderBillingServiceClient) *Client {
	return &Client{client: client}
}

func (c *Client) ReserveCredits(ctx context.Context, order domain.NewOrder) error {
	var orderType billingv1.OrderType
	switch order.OrderType {
	case domain.OrderTypeLimit:
		orderType = billingv1.OrderType_ORDER_TYPE_LIMIT
	case domain.OrderTypeMarket:
		orderType = billingv1.OrderType_ORDER_TYPE_MARKET
	default:
		return domain.ErrInternal
	}
	callCtx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	_, err := c.client.ReserveCredits(callCtx, &billingv1.ReserveCreditsRequest{
		UserId:         order.UserID,
		OrderId:        order.ID.String(),
		OrderType:      orderType,
		QtyWh:          order.QuantityWH,
		MaxPricePerKwh: order.Price,
	})
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return reserveError(err)
}

func reserveError(err error) error {
	st := status.Convert(err)
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if !ok || info.GetDomain() != "billing.gridx" {
			continue
		}
		switch info.GetReason() {
		case "INSUFFICIENT_FUNDS":
			return domain.ErrInsufficientFunds
		case "WALLET_FROZEN":
			return domain.ErrWalletFrozen
		case "IDEMPOTENCY_CONFLICT":
			return domain.ErrIdempotencyConflict
		}
	}
	switch st.Code() {
	case codes.Aborted, codes.Canceled, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Unavailable:
		return domain.ErrBillingUnavailable
	default:
		return domain.ErrInternal
	}
}
