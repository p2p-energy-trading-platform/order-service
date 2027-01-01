package grpc

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	orderv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/order/v1"
	"google.golang.org/grpc"

	"order-service/internal/domain"
	"order-service/internal/observability"
)

func TestServerMetricsCountOutcomes(t *testing.T) {
	m := observability.NewMetrics()
	interceptor := UnaryServerMetrics(m)
	call := func(method string, req, resp any, err error) {
		_, _ = interceptor(context.Background(), req, &grpc.UnaryServerInfo{FullMethod: method},
			func(context.Context, any) (any, error) { return resp, err })
	}
	sell := &orderv1.CreateOrderRequest{Side: orderv1.Side_SIDE_SELL, OrderType: orderv1.OrderType_ORDER_TYPE_LIMIT}
	create := "/gridx.order.v1.OrderService/CreateOrder"

	call(create, sell, &orderv1.CreateOrderResponse{}, nil)
	call(create, sell, &orderv1.CreateOrderResponse{Replayed: true}, nil)
	call(create, sell, nil, ToGRPCError(domain.ErrMeterOffline))
	call(create, &orderv1.CreateOrderRequest{}, nil, ToGRPCError(domain.ErrInternal))
	call("/gridx.order.v1.OrderService/CancelOrder", &orderv1.CancelOrderRequest{}, nil, ToGRPCError(domain.ErrOrderNotCancellable))

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	out := rec.Body.String()
	for _, want := range []string{
		`order_create_total{order_type="LIMIT",result="created",side="SELL"} 1`,
		`order_create_total{order_type="LIMIT",result="replayed",side="SELL"} 1`,
		`order_create_total{order_type="LIMIT",result="rejected",side="SELL"} 1`,
		`order_create_total{order_type="unknown",result="error",side="unknown"} 1`,
		`order_sell_validation_rejections_total{reason="METER_OFFLINE"} 1`,
		`order_cancel_requests_total{result="rejected"} 1`,
		`order_grpc_requests_total{code="OK",method="CreateOrder"} 2`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("metrics output is missing %q", want)
		}
	}
}
