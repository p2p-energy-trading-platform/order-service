package postgres

import "context"

type OrderAlerts struct {
	PendingAcknowledgement bool
	PendingCancellation    bool
	PastExpiry             bool
	BillingOverdue         bool
}

func (r *OrderRepository) CheckOrderAlerts(ctx context.Context) (OrderAlerts, error) {
	var alerts OrderAlerts
	err := r.pool.QueryRow(ctx, `
		SELECT
			EXISTS (
				SELECT 1 FROM order_management_data.orders
				WHERE status = 'PENDING' AND created_at <= NOW() - INTERVAL '30 seconds'
			),
			EXISTS (
				SELECT 1 FROM order_management_data.orders o
				WHERE o.status = 'CANCEL_PENDING' AND EXISTS (
					SELECT 1 FROM order_management_data.order_status_history h
					WHERE h.order_id = o.order_id AND h.source = 'USER'
					  AND h.to_status = 'CANCEL_PENDING' AND h.created_at <= NOW() - INTERVAL '30 seconds'
				)
			),
			EXISTS (
				SELECT 1 FROM order_management_data.orders
				WHERE status IN ('PENDING', 'OPEN', 'PARTIALLY_FILLED', 'CANCEL_PENDING')
				  AND expires_at <= NOW()
			),
			EXISTS (
				SELECT 1 FROM order_management_data.billing_reservations
				WHERE released_at IS NULL AND release_after < NOW() - INTERVAL '1 minute'
			) OR EXISTS (
				SELECT 1 FROM order_management_data.trade_settlements
				WHERE settled_at IS NULL AND next_attempt_at < NOW() - INTERVAL '1 minute'
			)`).Scan(&alerts.PendingAcknowledgement, &alerts.PendingCancellation, &alerts.PastExpiry, &alerts.BillingOverdue)
	return alerts, mapError(err)
}
