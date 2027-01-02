package grpc

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"order-service/internal/observability"
)

// UnaryServerTracing continues the trace received from the API Gateway. It also
// replaces the incoming traceparent with this request's span, so the value saved
// in the outbox links the Kafka message to this request.
func UnaryServerTracing() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if strings.HasPrefix(info.FullMethod, "/grpc.health.") {
			return handler(ctx, req)
		}
		incoming, _ := metadata.FromIncomingContext(ctx)
		if values := incoming.Get("traceparent"); len(values) == 1 {
			ctx = observability.ContextWithTraceparent(ctx, values[0])
		}
		ctx, span := observability.StartSpan(ctx, info.FullMethod, trace.SpanKindServer)
		if traceparent := observability.Traceparent(ctx); traceparent != "" {
			updated := incoming.Copy()
			updated.Set("traceparent", traceparent)
			ctx = metadata.NewIncomingContext(ctx, updated)
		}

		resp, err := handler(ctx, req)
		endRPCSpan(span, err)
		return resp, err
	}
}

// UnaryClientTracing passes the trace to the called service.
func UnaryClientTracing() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx, span := observability.StartSpan(ctx, method, trace.SpanKindClient)
		if traceparent := observability.Traceparent(ctx); traceparent != "" {
			outgoing, _ := metadata.FromOutgoingContext(ctx)
			updated := outgoing.Copy()
			updated.Set("traceparent", traceparent)
			ctx = metadata.NewOutgoingContext(ctx, updated)
		}

		err := invoker(ctx, method, req, reply, conn, opts...)
		endRPCSpan(span, err)
		return err
	}
}

// endRPCSpan records only the status code. Error messages can hold user input.
func endRPCSpan(span trace.Span, err error) {
	code := status.Code(err).String()
	span.SetAttributes(attribute.String("rpc.grpc.status_code", code))
	if err != nil {
		span.SetStatus(otelcodes.Error, code)
	}
	span.End()
}
