package postgres

import "context"

type OrderAlerts struct {
	PendingAcknowledgement bool
	PendingCancellation    bool
	PastExpiry             bool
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
			)`).Scan(&alerts.PendingAcknowledgement, &alerts.PendingCancellation, &alerts.PastExpiry)
	return alerts, mapError(err)
}
