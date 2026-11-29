package app

import (
	"context"
	"log/slog"
	"time"

	"order-service/internal/store/postgres"
)

func monitorLedger(ctx context.Context, logger *slog.Logger, orders *postgres.OrderRepository) {
	const (
		interval = time.Minute
		timeout  = 10 * time.Second
		maxRows  = 20
	)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			checkCtx, cancel := context.WithTimeout(ctx, timeout)
			drift, err := orders.FindLedgerDrift(checkCtx, maxRows)
			cancel()
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				logger.Error("SELL energy ledger consistency check failed", "error", err)
				continue
			}
			if len(drift) > 0 {
				logger.Error("SELL energy ledger totals do not match allocations", "slots", drift)
			}
		}
	}
}
