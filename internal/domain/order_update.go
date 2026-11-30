package domain

import (
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
)

// EngineOrderUpdate holds a decoded engine event. The transport maps NEW to
// OPEN and checks the event type against the engine status when decoding.
type EngineOrderUpdate struct {
	EventID     uuid.UUID
	OrderID     uuid.UUID
	UserID      uuid.UUID
	Status      Status
	RemainingWH int64
	Sequence    uint64
	Reason      string
	UpdatedAt   time.Time
}

func (s Status) IsTerminal() bool {
	switch s {
	case StatusFilled, StatusCancelled, StatusExpired, StatusRejected:
		return true
	default:
		return false
	}
}

func (u EngineOrderUpdate) Validate() error {
	if u.EventID == uuid.Nil || u.OrderID == uuid.Nil || u.UserID == uuid.Nil || u.UpdatedAt.IsZero() ||
		u.Sequence > math.MaxInt64 || u.RemainingWH < 0 || len(u.Reason) > 64 {
		return fmt.Errorf("invalid engine update fields")
	}
	if u.Reason == "UNKNOWN_ORDER" {
		if u.Status != StatusRejected || u.Sequence != 0 {
			return fmt.Errorf("invalid unknown-order reply")
		}
		return nil
	}
	if u.Sequence == 0 {
		return fmt.Errorf("engine sequence must be positive")
	}
	if u.Status == StatusRejected && u.Reason == "" {
		return fmt.Errorf("engine rejection must include a reason")
	}
	if u.Status == StatusExpired && u.Reason != "SLOT_ENDED" {
		return fmt.Errorf("engine expiry must have reason SLOT_ENDED")
	}
	switch u.Status {
	case StatusOpen, StatusPartiallyFilled, StatusFilled, StatusCancelled, StatusExpired, StatusRejected:
		return nil
	default:
		return fmt.Errorf("invalid engine status %q", u.Status)
	}
}

func (u EngineOrderUpdate) ValidateQuantity(quantity int64) error {
	remaining := u.RemainingWH
	if remaining > quantity {
		return fmt.Errorf("remaining energy exceeds order quantity")
	}
	switch u.Status {
	case StatusOpen, StatusRejected:
		if remaining == quantity {
			return nil
		}
	case StatusPartiallyFilled:
		if remaining > 0 && remaining < quantity {
			return nil
		}
	case StatusFilled:
		if remaining == 0 {
			return nil
		}
	case StatusCancelled, StatusExpired:
		if remaining > 0 {
			return nil
		}
	}
	return fmt.Errorf("remaining energy disagrees with engine status %q", u.Status)
}

// EngineTransition resolves the local status after an update. The caller
// validates the event and checks its sequence against the locked order first.
func (o Order) EngineTransition(u EngineOrderUpdate) (Status, error) {
	if u.RemainingWH > o.RemainingQuantityWH {
		return "", fmt.Errorf("remaining energy increased")
	}
	if o.Status.IsTerminal() {
		if o.Status == u.Status && o.RemainingQuantityWH == u.RemainingWH && o.StatusReason == u.Reason {
			return o.Status, nil
		}
		return "", fmt.Errorf("engine update conflicts with terminal order")
	}
	if o.OrderType == OrderTypeMarket {
		switch u.Status {
		case StatusOpen, StatusPartiallyFilled:
			return "", fmt.Errorf("MARKET order cannot rest")
		case StatusExpired:
			return "", fmt.Errorf("an expired MARKET placement must be rejected")
		case StatusCancelled:
			if u.Reason == "IOC_REMAINDER" && u.RemainingWH >= o.QuantityWH {
				return "", fmt.Errorf("MARKET IOC remainder requires a fill")
			}
			if u.Reason == "NO_LIQUIDITY" && u.RemainingWH != o.QuantityWH {
				return "", fmt.Errorf("MARKET cancellation for no liquidity cannot include a fill")
			}
		}
	}
	switch o.Status {
	case StatusPending:
		if u.Status != StatusCancelled || (o.OrderType == OrderTypeMarket && (u.Reason == "IOC_REMAINDER" || u.Reason == "NO_LIQUIDITY")) {
			return u.Status, nil
		}
	case StatusOpen, StatusPartiallyFilled:
		switch u.Status {
		case StatusPartiallyFilled, StatusFilled, StatusExpired:
			return u.Status, nil
		case StatusOpen:
			if o.Status == StatusOpen {
				return u.Status, nil
			}
		}
	case StatusCancelPending:
		switch u.Status {
		case StatusOpen, StatusPartiallyFilled:
			return StatusCancelPending, nil
		default:
			return u.Status, nil
		}
	}
	return "", fmt.Errorf("invalid order transition from %s to %s", o.Status, u.Status)
}

func (o Order) UnusedSellEnergy() int64 {
	if o.Side == SideSell {
		switch o.Status {
		case StatusCancelled, StatusExpired, StatusRejected:
			return o.RemainingQuantityWH
		}
	}
	return 0
}
