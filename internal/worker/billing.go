package worker

import (
	"context"
	"log/slog"
	"time"

	"order-service/internal/store/postgres"
)

func ProcessBilling(ctx context.Context, logger *slog.Logger, orders *postgres.OrderRepository) {
	for ctx.Err() == nil {
		worked := false
		for _, process := range []func(context.Context) (bool, error){orders.SettleNextTrade, orders.ReleaseNextReservation} {
			jobCtx, cancel := context.WithTimeout(ctx, dbTimeout)
			processed, err := process(jobCtx)
			cancel()
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				logger.Error("process order billing", "error", err)
			}
			worked = worked || processed
		}
		if !worked && !wait(ctx, 250*time.Millisecond) {
			return
		}
	}
}
