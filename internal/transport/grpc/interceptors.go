package grpc

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"
	orderv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/order/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func UnaryServerLogger(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req interface{},
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (interface{}, error) {
		start := time.Now()
		resp, err := handler(ctx, req)

		duration := time.Since(start)
		st, _ := status.FromError(err)
		code := st.Code()

		level := slog.LevelInfo
		msg := "gRPC request completed"

		if code != codes.OK {
			switch code {
			case codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.Unauthenticated, codes.PermissionDenied,
				codes.FailedPrecondition, codes.Aborted:
				// Client-side errors
				level = slog.LevelWarn
				msg = "gRPC client error"
			default:
				// Internal, Unknown
				level = slog.LevelError
				msg = "gRPC server error"
			}
		}

		attrs := []any{
			"method", info.FullMethod,
			"duration_ms", duration.Milliseconds(),
			"code", code.String(),
		}
		if err != nil {
			attrs = append(attrs, "error", err)
		}

		attrs = append(attrs, requestAttrs(ctx, req, resp, err)...)

		// Log with the context so the trace ID is added.
		logger.Log(ctx, level, msg, attrs...)

		return resp, err
	}
}

const maxRequestIDLength = 128

// requestAttrs returns the fields that correlate a request log. It reads chosen
// fields only, never the whole request or its headers.
func requestAttrs(ctx context.Context, req, resp any, err error) []any {
	var attrs []any
	if values := metadata.ValueFromIncomingContext(ctx, "x-request-id"); len(values) == 1 {
		attrs = append(attrs, "request_id", values[0][:min(len(values[0]), maxRequestIDLength)])
	}
	if values := metadata.ValueFromIncomingContext(ctx, "x-gridx-user-id"); len(values) == 1 {
		if id, parseErr := uuid.Parse(values[0]); parseErr == nil {
			attrs = append(attrs, "user_id", id.String())
		}
	}

	var orderID string
	if request, ok := req.(interface{ GetOrderId() string }); ok {
		orderID = request.GetOrderId()
	} else if response, ok := resp.(interface{ GetOrder() *orderv1.Order }); ok {
		orderID = response.GetOrder().GetOrderId()
	}
	if id, parseErr := uuid.Parse(orderID); parseErr == nil {
		attrs = append(attrs, "order_id", id.String())
	}

	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			attrs = append(attrs, "reason", info.GetReason())
		}
	}
	return attrs
}

func UnaryServerRecovery(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req interface{},
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (resp interface{}, err error) {
		defer func() {
			if r := recover(); r != nil {
				logger.ErrorContext(ctx, "panic recovered in gRPC server",
					"method", info.FullMethod,
					"panic", r,
				)
				err = status.Error(codes.Internal, "internal server error")
			}
		}()

		return handler(ctx, req)
	}
}
