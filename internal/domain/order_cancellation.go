package domain

// CanRequestCancellation reports whether a new cancel command is allowed.
// An existing CANCEL_PENDING request is handled as a replay separately.
func (order Order) CanRequestCancellation() bool {
	switch order.Status {
	case StatusPending:
		return true
	case StatusOpen, StatusPartiallyFilled:
		return order.OrderType == OrderTypeLimit
	default:
		return false
	}
}
