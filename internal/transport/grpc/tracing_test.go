package grpc

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	orderv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/order/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"order-service/internal/domain"
)

const traceparent = "00-12c764fbea975a466be4a1fc7eaf0240-35168af91b91feee-01"

func TestTraceContinuesFromGatewayToDependency(t *testing.T) {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("traceparent", traceparent))
	var sent []string
	invoker := func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		outgoing, _ := metadata.FromOutgoingContext(ctx)
		sent = outgoing.Get("traceparent")
		return nil
	}

	_, err := UnaryServerTracing()(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/order/CreateOrder"},
		func(ctx context.Context, _ any) (any, error) {
			return nil, UnaryClientTracing()(ctx, "/auth/CheckPermission", nil, nil, nil, invoker)
		})
	if err != nil {
		t.Fatal(err)
	}
	if len(sent) != 1 || !strings.Contains(sent[0], "12c764fbea975a466be4a1fc7eaf0240") {
		t.Fatalf("outgoing traceparent = %v", sent)
	}
}

func TestRequestLogHasCorrelationFields(t *testing.T) {
	var out bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&out, nil))
	const userID = "3f0f3c1e-8a57-4f4e-9a55-0d6c6d1a2b3c"
	const orderID = "9b2d7c2a-1f43-4a43-8d3a-5b7f0c9e1a22"
	ctx := metadata.NewIncomingContext(context.Background(),
		metadata.Pairs("x-request-id", "req-1", "x-gridx-user-id", userID, "authorization", "Bearer secret"))

	_, _ = UnaryServerLogger(logger)(ctx, &orderv1.CancelOrderRequest{OrderId: orderID},
		&grpc.UnaryServerInfo{FullMethod: "/order/CancelOrder"},
		func(context.Context, any) (any, error) { return nil, ToGRPCError(domain.ErrOrderNotCancellable) })

	text := out.String()
	for _, want := range []string{`"request_id":"req-1"`, userID, orderID, `"reason":"ORDER_NOT_CANCELLABLE"`} {
		if !strings.Contains(text, want) {
			t.Errorf("log is missing %q: %s", want, text)
		}
	}
	if strings.Contains(text, "Bearer") {
		t.Errorf("authorization header was logged: %s", text)
	}
}
