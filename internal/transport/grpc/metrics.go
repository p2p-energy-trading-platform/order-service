package grpc

import (
	"context"
	"path"
	"time"

	orderv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/order/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"order-service/internal/domain"
	"order-service/internal/observability"
)

// UnaryServerMetrics records every request, plus create and cancel outcomes.
func UnaryServerMetrics(metrics *observability.Metrics) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)

		metrics.ObserveGRPCRequest(path.Base(info.FullMethod), status.Code(err).String(), time.Since(start))

		switch request := req.(type) {
		case *orderv1.CreateOrderRequest:
			observeCreate(metrics, request, resp, err)
		case *orderv1.CancelOrderRequest:
			result := outcome(err)
			if result == "" {
				result = "accepted"
			}
			metrics.ObserveCancel(result)
		}
		return resp, err
	}
}

// AuthClientMetrics times calls to the Auth service.
func AuthClientMetrics(metrics *observability.Metrics) grpc.UnaryClientInterceptor {
	return clientMetrics(func(_, code string, took time.Duration) {
		metrics.ObserveAuthCall(code, took)
	})
}

// IoTClientMetrics times calls to the IoT service.
func IoTClientMetrics(metrics *observability.Metrics) grpc.UnaryClientInterceptor {
	return clientMetrics(metrics.ObserveIoTCall)
}

func clientMetrics(observe func(rpc, code string, took time.Duration)) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		start := time.Now()
		err := invoker(ctx, method, req, reply, conn, opts...)
		observe(path.Base(method), status.Code(err).String(), time.Since(start))
		return err
	}
}

func observeCreate(metrics *observability.Metrics, request *orderv1.CreateOrderRequest, resp any, err error) {
	// Only known enum values become labels.
	side := "unknown"
	switch request.GetSide() {
	case orderv1.Side_SIDE_BUY:
		side = string(domain.SideBuy)
	case orderv1.Side_SIDE_SELL:
		side = string(domain.SideSell)
	}
	orderType := "unknown"
	switch request.GetOrderType() {
	case orderv1.OrderType_ORDER_TYPE_LIMIT:
		orderType = string(domain.OrderTypeLimit)
	case orderv1.OrderType_ORDER_TYPE_MARKET:
		orderType = string(domain.OrderTypeMarket)
	}

	result := outcome(err)
	if result == "" {
		result = "created"
		if response, ok := resp.(*orderv1.CreateOrderResponse); ok && response.GetReplayed() {
			result = "replayed"
		}
	}
	metrics.ObserveCreate(result, orderType, side)

	if side == string(domain.SideSell) {
		if reason := sellRejectionReason(err); reason != "" {
			metrics.ObserveSellRejection(reason)
		}
	}
}

// outcome classifies a failed request. It returns "" for success.
func outcome(err error) string {
	switch status.Code(err) {
	case codes.OK:
		return ""
	case codes.InvalidArgument, codes.FailedPrecondition, codes.PermissionDenied,
		codes.Unauthenticated, codes.NotFound, codes.AlreadyExists, codes.Aborted:
		return "rejected"
	case codes.Canceled:
		return "canceled"
	default:
		return "error"
	}
}

// sellRejectionReason returns the contract reason when the energy checks
// rejected a SELL order.
func sellRejectionReason(err error) string {
	for _, detail := range status.Convert(err).Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if !ok {
			continue
		}
		switch reason := domain.ReasonCode(info.GetReason()); reason {
		case domain.ReasonMeterNotRegistered, domain.ReasonHouseAmbiguous, domain.ReasonMeterOffline,
			domain.ReasonReadingStale, domain.ReasonEnergyInsufficient, domain.ReasonEnergyAllocationConflict,
			domain.ReasonIoTUnavailable:
			return string(reason)
		}
	}
	return ""
}
