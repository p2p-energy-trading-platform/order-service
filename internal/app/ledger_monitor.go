package app

import (
	"context"
	"log/slog"
	"time"

	"order-service/internal/observability"
	"order-service/internal/store/postgres"
)

// monitorLedger checks the SELL energy ledger at startup and then every minute.
// It is the only drift check; the result also feeds the ledger drift metric.
func monitorLedger(ctx context.Context, logger *slog.Logger, orders *postgres.OrderRepository, metrics *observability.Metrics) {
	const (
		interval  = time.Minute
		timeout   = 10 * time.Second
		maxRows   = 1000 // upper bound of the drift metric
		maxLogged = 20
	)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		checkCtx, cancel := context.WithTimeout(ctx, timeout)
		drift, err := orders.FindLedgerDrift(checkCtx, maxRows)
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			logger.Error("SELL energy ledger consistency check failed", "error", err)
		} else {
			metrics.SetLedgerDrift(len(drift))
			if len(drift) > 0 {
				logger.Error("SELL energy ledger totals do not match allocations",
					"count", len(drift), "slots", drift[:min(len(drift), maxLogged)])
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
