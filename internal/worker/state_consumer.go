package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"order-service/internal/domain"
	orderkafka "order-service/internal/messaging/kafka"
	"order-service/internal/observability"
	"order-service/internal/store/postgres"
)

type stateStore interface {
	RecordTrade(context.Context, domain.TradeExecution, postgres.UpdateRecord) (string, error)
	ApplyEngineUpdate(context.Context, domain.EngineOrderUpdate, postgres.UpdateRecord) (string, error)
	DeadLetterUpdate(context.Context, postgres.UpdateRecord, string, string, error) error
}

type stateOffsets interface {
	SetOffsets(map[string]map[int32]kgo.EpochOffset)
	CommitRecords(context.Context, ...*kgo.Record) error
}

func ConsumeEngineEvents(ctx context.Context, logger *slog.Logger, orders stateStore, consumer *kgo.Client, tradeTopic string) {
	for ctx.Err() == nil {
		fetches := consumer.PollRecords(ctx, 1)
		if ctx.Err() != nil || fetches.IsClientClosed() {
			consumer.AllowRebalance()
			return
		}
		fetchErrors := fetches.Errors()
		for _, f := range fetchErrors {
			logger.Warn("fetch engine event", "topic", f.Topic, "partition", f.Partition, "error", f.Err)
		}

		records := fetches.Records()
		retry := len(records) == 0 && len(fetchErrors) > 0
		if len(records) > 0 {
			retry = !consumeUpdate(ctx, logger, orders, consumer, records[0], tradeTopic)
		}
		consumer.AllowRebalance()
		if retry && !wait(ctx, time.Second) {
			return
		}
	}
}

func consumeUpdate(ctx context.Context, logger *slog.Logger, orders stateStore, consumer stateOffsets, rec *kgo.Record, tradeTopic string) bool {
	// Control records advance offsets but contain no application protobuf.
	if rec.Attrs.IsControl() {
		return commitEngineRecord(ctx, logger, consumer, rec)
	}
	// Continue the engine's trace when the message carries one. The logs can
	// always be joined by order_id.
	ctx, span := observability.StartSpan(observability.ContextWithTraceparent(ctx, recordHeader(rec, "traceparent")),
		"order.engine_event", trace.SpanKindConsumer)
	defer span.End()
	dbCtx, cancel := context.WithTimeout(ctx, dbTimeout)
	stage, err := persistUpdate(dbCtx, orders, rec, tradeTopic)
	cancel()
	if ctx.Err() != nil {
		return false
	}
	if err != nil {
		span.SetStatus(codes.Error, "persist failed")
		logger.ErrorContext(ctx, "persist engine event", "topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "error", err)
		// Poll advanced the local position. Rewind the failed record while
		// rebalances are blocked, before polling or committing again.
		rewindRecord(consumer, rec)
		return false
	}
	if stage != "" {
		logger.ErrorContext(ctx, "engine event quarantined", "stage", stage, "topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset)
	}

	return commitEngineRecord(ctx, logger, consumer, rec)
}

func recordHeader(rec *kgo.Record, key string) string {
	for _, header := range rec.Headers {
		if header.Key == key {
			return string(header.Value)
		}
	}
	return ""
}

func rewindRecord(consumer stateOffsets, rec *kgo.Record) {
	consumer.SetOffsets(map[string]map[int32]kgo.EpochOffset{
		rec.Topic: {rec.Partition: {Epoch: rec.LeaderEpoch, Offset: rec.Offset}},
	})
}

func commitEngineRecord(ctx context.Context, logger *slog.Logger, consumer stateOffsets, rec *kgo.Record) bool {
	commitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := consumer.CommitRecords(commitCtx, rec); err != nil {
		// This may be the final record before recovery. Retry even if no
		// later event will arrive to advance the group's committed offset.
		rewindRecord(consumer, rec)

		logger.Warn("commit engine event offset", "topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "error", err)
		return false
	}
	return true
}

func persistUpdate(ctx context.Context, orders stateStore, rec *kgo.Record, tradeTopic string) (string, error) {
	record := postgres.UpdateRecord{Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset, Key: string(rec.Key), Payload: rec.Value}
	if rec.Topic == tradeTopic {
		trade, decodeErr := orderkafka.DecodeTradeExecuted(rec.Value)
		if decodeErr != nil {
			return decodeErr.Stage, orders.DeadLetterUpdate(ctx, record, decodeErr.EventID, decodeErr.Stage, decodeErr)
		}
		return orders.RecordTrade(ctx, trade, record)
	}
	update, decodeErr := orderkafka.DecodeOrderUpdated(rec.Value)
	if decodeErr != nil {
		return decodeErr.Stage, orders.DeadLetterUpdate(ctx, record, decodeErr.EventID, decodeErr.Stage, decodeErr)
	}
	return orders.ApplyEngineUpdate(ctx, update, record)
}
