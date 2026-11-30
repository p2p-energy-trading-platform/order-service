package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"order-service/internal/domain"
	orderkafka "order-service/internal/messaging/kafka"
	"order-service/internal/store/postgres"
)

type stateStore interface {
	ApplyEngineUpdate(context.Context, domain.EngineOrderUpdate, postgres.UpdateRecord) (string, error)
	DeadLetterUpdate(context.Context, postgres.UpdateRecord, string, string, error) error
}

type stateOffsets interface {
	SetOffsets(map[string]map[int32]kgo.EpochOffset)
	CommitRecords(context.Context, ...*kgo.Record) error
}

func ConsumeOrderState(ctx context.Context, logger *slog.Logger, orders *postgres.OrderRepository, consumer *kgo.Client) {
	for ctx.Err() == nil {
		fetches := consumer.PollRecords(ctx, 1)
		if ctx.Err() != nil || fetches.IsClientClosed() {
			consumer.AllowRebalance()
			return
		}
		fetchErrors := fetches.Errors()
		for _, f := range fetchErrors {
			logger.Warn("fetch order state", "topic", f.Topic, "partition", f.Partition, "error", f.Err)
		}

		records := fetches.Records()
		retry := len(records) == 0 && len(fetchErrors) > 0
		if len(records) > 0 {
			retry = !consumeUpdate(ctx, logger, orders, consumer, records[0])
		}
		consumer.AllowRebalance()
		if retry && !wait(ctx, time.Second) {
			return
		}
	}
}

func consumeUpdate(ctx context.Context, logger *slog.Logger, orders stateStore, consumer stateOffsets, rec *kgo.Record) bool {
	dbCtx, cancel := context.WithTimeout(ctx, dbTimeout)
	stage, err := persistUpdate(dbCtx, orders, rec)
	cancel()
	if ctx.Err() != nil {
		return false
	}
	if err != nil {
		logger.Error("persist order state update", "topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "error", err)
		// Poll advanced the local position. Rewind the failed record while
		// rebalances are blocked, before polling or committing again.
		consumer.SetOffsets(map[string]map[int32]kgo.EpochOffset{
			rec.Topic: {rec.Partition: {Epoch: rec.LeaderEpoch, Offset: rec.Offset}},
		})
		return false
	}
	if stage != "" {
		logger.Error("order state update quarantined", "stage", stage, "topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset)
	}

	commitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := consumer.CommitRecords(commitCtx, rec); err != nil {
		// PostgreSQL already committed. A later commit can cover this
		// offset, or Kafka can redeliver it for deduplication.
		logger.Warn("commit order state offset", "topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "error", err)
	}
	return true
}

func persistUpdate(ctx context.Context, orders stateStore, rec *kgo.Record) (string, error) {
	record := postgres.UpdateRecord{Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset, Key: string(rec.Key), Payload: rec.Value}
	update, decodeErr := orderkafka.DecodeOrderUpdated(rec.Value)
	if decodeErr != nil {
		return decodeErr.Stage, orders.DeadLetterUpdate(ctx, record, decodeErr.EventID, decodeErr.Stage, decodeErr)
	}
	return orders.ApplyEngineUpdate(ctx, update, record)
}
