package worker

import (
	"context"
	"log/slog"
	"time"

	"order-service/internal/observability"
	"order-service/internal/store/postgres"
)

const metricsSampleInterval = 15 * time.Second

// SampleMetrics refreshes the database backed gauges. A failed sample keeps the
// previous values; the sample timestamp shows that they are stale.
func SampleMetrics(ctx context.Context, logger *slog.Logger, orders *postgres.OrderRepository, metrics *observability.Metrics) {
	ticker := time.NewTicker(metricsSampleInterval)
	defer ticker.Stop()
	for {
		sampleOnce(ctx, logger, orders, metrics)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func sampleOnce(ctx context.Context, logger *slog.Logger, orders *postgres.OrderRepository, metrics *observability.Metrics) {
	queryCtx, cancel := context.WithTimeout(ctx, dbTimeout)
	stats, err := orders.StateStats(queryCtx)
	cancel()
	var drift int64
	if err == nil {
		drift, err = orders.CountLedgerDrift(ctx)
	}
	if err != nil {
		if ctx.Err() == nil {
			logger.Warn("sample order metrics", "error", err)
		}
		return
	}
	seconds := func(value float64) time.Duration { return time.Duration(value * float64(time.Second)) }
	metrics.SetState(observability.StateSnapshot{
		OutboxUnpublished:     stats.OutboxUnpublished,
		OutboxOldest:          seconds(stats.OutboxOldestSeconds),
		PendingOldest:         seconds(stats.PendingOldestSeconds),
		PastExpiryOpen:        stats.PastExpiryOpen,
		LedgerDrift:           drift,
		DeadLettersPending:    stats.DeadLettersPending,
		ReconciliationPending: stats.ReconciliationPending,
	})
}
