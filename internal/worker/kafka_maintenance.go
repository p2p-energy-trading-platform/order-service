package worker

import (
	"context"
	"log/slog"
	"time"

	"order-service/internal/store/postgres"
)

func MaintainKafkaState(ctx context.Context, logger *slog.Logger, orders *postgres.OrderRepository, outbox *postgres.OutboxRepository, recovery *postgres.RecoveryRepository) {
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

			checkOrderAlerts(ctx, logger, orders)

			cleanupCtx, stop := context.WithTimeout(ctx, dbTimeout)
			err = recovery.PruneSnapshots(cleanupCtx)
			stop()
			if err != nil && ctx.Err() == nil {
				logger.Error("prune recovery snapshots", "error", err)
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

func checkOrderAlerts(ctx context.Context, logger *slog.Logger, orders *postgres.OrderRepository) {
	checkCtx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	alerts, err := orders.CheckOrderAlerts(checkCtx)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		logger.Error("check overdue orders", "error", err)
		return
	}
	if alerts.PendingAcknowledgement {
		logger.Warn("orders waiting at least 30 seconds for engine acknowledgement")
	}
	if alerts.PendingCancellation {
		logger.Warn("orders waiting at least 30 seconds for engine cancellation outcome")
	}
	if alerts.BillingOverdue {
		logger.Warn("billing settlement or reservation release overdue by at least one minute")
	}
	if alerts.PastExpiry {
		logger.Warn("non-terminal orders past their expiry deadline")
	}
}
