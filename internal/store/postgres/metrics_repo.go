package postgres

import "context"

type StateStats struct {
	OutboxUnpublished     int64
	OutboxOldestSeconds   float64
	PendingOldestSeconds  float64
	PastExpiryOpen        int64
	DeadLettersPending    int64
	ReconciliationPending int64
}

// StateStats reads the current backlog and problem counts for the metric gauges.
func (r *OrderRepository) StateStats(ctx context.Context) (StateStats, error) {
	var s StateStats
	err := r.pool.QueryRow(ctx, `
		SELECT
			(SELECT COUNT(*) FROM order_management_data.outbox_events WHERE published_at IS NULL),
			(SELECT COALESCE(EXTRACT(EPOCH FROM NOW() - MIN(created_at)), 0)::float8
			   FROM order_management_data.outbox_events WHERE published_at IS NULL),
			(SELECT COALESCE(EXTRACT(EPOCH FROM NOW() - MIN(waiting_since)), 0)::float8 FROM (
				SELECT created_at AS waiting_since
				FROM order_management_data.orders WHERE status = 'PENDING'
				UNION ALL
				SELECT COALESCE((
					SELECT MAX(h.created_at) FROM order_management_data.order_status_history h
					WHERE h.order_id = o.order_id AND h.source = 'USER' AND h.to_status = 'CANCEL_PENDING'
				), o.updated_at)
				FROM order_management_data.orders o WHERE o.status = 'CANCEL_PENDING'
			) waiting),
			(SELECT COUNT(*) FROM order_management_data.orders
			  WHERE status IN ('PENDING', 'OPEN', 'PARTIALLY_FILLED', 'CANCEL_PENDING') AND expires_at <= NOW()),
			(SELECT COUNT(*) FROM order_management_data.consumer_dead_letters WHERE status = 'PENDING'),
			(SELECT COUNT(*) FROM order_management_data.orders WHERE needs_reconciliation)`).Scan(
		&s.OutboxUnpublished, &s.OutboxOldestSeconds, &s.PendingOldestSeconds,
		&s.PastExpiryOpen, &s.DeadLettersPending, &s.ReconciliationPending)
	return s, mapError(err)
}
