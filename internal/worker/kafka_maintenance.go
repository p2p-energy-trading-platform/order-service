package worker

import (
	"context"
	"log/slog"
	"time"

	"order-service/internal/store/postgres"
)

func MaintainKafkaState(ctx context.Context, logger *slog.Logger, orders *postgres.OrderRepository, outbox *postgres.OutboxRepository) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			checkCtx, cancel := context.WithTimeout(ctx, dbTimeout)
			old, err := outbox.HasOldUnpublished(checkCtx)
			cancel()
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				logger.Error("check unpublished order commands", "error", err)
			} else if old {
				logger.Warn("order outbox has commands unpublished for at least 30 seconds")
			}

			pruneCtx, cancel := context.WithTimeout(ctx, dbTimeout)
			_, err = orders.PruneProcessedUpdates(pruneCtx, 10000)
			cancel()
			if err != nil && ctx.Err() == nil {
				logger.Error("prune processed order updates", "error", err)
			}
		}
	}
}
