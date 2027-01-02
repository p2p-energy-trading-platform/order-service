package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"order-service/internal/observability"
	"order-service/internal/store/postgres"
)

const (
	outboxBatchSize = 16
	outboxPoll      = 250 * time.Millisecond
	dbTimeout       = 5 * time.Second
)

func RelayOutbox(ctx context.Context, logger *slog.Logger, store *postgres.OutboxRepository, producer *kgo.Client) {
	for ctx.Err() == nil {
		token := uuid.NewString()
		claimCtx, cancel := context.WithTimeout(ctx, dbTimeout)
		events, err := store.Claim(claimCtx, token, outboxBatchSize)
		cancel()
		if ctx.Err() != nil {
			return
		}
		switch {
		case err != nil:
			logger.Error("claim order outbox", "error", err)
			if !wait(ctx, time.Second) {
				return
			}
		case len(events) == 0:
			if !wait(ctx, outboxPoll) {
				return
			}
		default:
			publishBatch(ctx, logger, store, producer, token, events)
		}
	}
}

// publication is one outbox event being published, with its span.
type publication struct {
	ctx   context.Context
	span  trace.Span
	event postgres.OutboxEvent
}

func publishBatch(ctx context.Context, logger *slog.Logger, store *postgres.OutboxRepository, producer *kgo.Client, token string, events []postgres.OutboxEvent) {
	records := make([]*kgo.Record, 0, len(events))
	byRecord := make(map[*kgo.Record]publication, len(events))
	for _, event := range events {
		// Continue the trace of the request that saved the command.
		spanCtx, span := observability.StartSpan(observability.ContextWithTraceparent(ctx, event.Traceparent),
			"order.outbox_publish", trace.SpanKindProducer)
		defer span.End()
		if traceparent := observability.Traceparent(spanCtx); traceparent != "" {
			event.Traceparent = traceparent
		}
		record := outboxRecord(event)
		records = append(records, record)
		byRecord[record] = publication{ctx: spanCtx, span: span, event: event}
	}
	results := producer.ProduceSync(ctx, records...)
	if ctx.Err() != nil {
		return // Any outstanding leases can be reclaimed.
	}

	dbCtx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	for _, result := range results {
		published := byRecord[result.Record]
		event := published.event
		eventLogger := logger.With("stage", "outbox_publication", "order_id", event.Key,
			"event_id", event.EventID, "request_id", event.RequestID, "topic", event.Topic)
		var updated bool
		var err error
		if result.Err == nil {
			eventLogger.InfoContext(published.ctx, "order command published", "message_type", event.MessageType)
			updated, err = store.MarkPublished(dbCtx, event.ID, token)
		} else {
			published.span.SetStatus(codes.Error, "publish failed")
			delay := outboxBackoff(event.Attempts)
			updated, err = store.Retry(dbCtx, event.ID, token, delay, result.Err)
			eventLogger.WarnContext(published.ctx, "order command publish failed", "retry_in", delay, "error", result.Err)
		}
		if err != nil {
			eventLogger.ErrorContext(published.ctx, "record order outbox result", "error", err)
		} else if !updated {
			eventLogger.WarnContext(published.ctx, "order outbox lease changed before result was recorded")
		}
	}
}

func outboxRecord(event postgres.OutboxEvent) *kgo.Record {
	headers := []kgo.RecordHeader{
		{Key: "x-message-type", Value: []byte(event.MessageType)},
		{Key: "x-event-id", Value: []byte(event.EventID)},
	}
	if event.RequestID != "" {
		headers = append(headers, kgo.RecordHeader{Key: "x-request-id", Value: []byte(event.RequestID)})
	}
	if event.Traceparent != "" {
		headers = append(headers, kgo.RecordHeader{Key: "traceparent", Value: []byte(event.Traceparent)})
	}
	return &kgo.Record{Topic: event.Topic, Key: []byte(event.Key), Value: event.Payload, Headers: headers}
}

func outboxBackoff(attempts int) time.Duration {
	return min(time.Second<<min(max(attempts-1, 0), 6), 60*time.Second)
}

func wait(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
