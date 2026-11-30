package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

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

func publishBatch(ctx context.Context, logger *slog.Logger, store *postgres.OutboxRepository, producer *kgo.Client, token string, events []postgres.OutboxEvent) {
	records := make([]*kgo.Record, 0, len(events))
	byRecord := make(map[*kgo.Record]postgres.OutboxEvent, len(events))
	for _, event := range events {
		record := outboxRecord(event)
		records = append(records, record)
		byRecord[record] = event
	}
	results := producer.ProduceSync(ctx, records...)
	if ctx.Err() != nil {
		return // Any outstanding leases can be reclaimed.
	}

	dbCtx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	for _, result := range results {
		event := byRecord[result.Record]
		var updated bool
		var err error
		if result.Err == nil {
			updated, err = store.MarkPublished(dbCtx, event.ID, token)
		} else {
			delay := outboxBackoff(event.Attempts)
			updated, err = store.Retry(dbCtx, event.ID, token, delay, result.Err)
			logger.Warn("order command publish failed", "event_id", event.EventID, "topic", event.Topic, "retry_in", delay, "error", result.Err)
		}
		if err != nil {
			logger.Error("record order outbox result", "event_id", event.EventID, "error", err)
		} else if !updated {
			logger.Warn("order outbox lease changed before result was recorded", "event_id", event.EventID)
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
