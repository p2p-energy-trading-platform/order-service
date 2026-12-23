package domain

import (
	"errors"
	"fmt"
)

// ErrValidation is the sentinel every ValidationError wraps. Callers can use
// errors.Is(err, domain.ErrValidation) to classify a payload or rule failure.
var ErrValidation = errors.New("domain: validation failed")

// ErrBadAmount narrows ErrValidation to invalid quantity or price values so they
// can be classified consistently when needed.
var ErrBadAmount = errors.New("domain: bad amount")

// ReasonCode identifies a stable contract error reason mapped at the transport layer.
type ReasonCode string

const (
	ReasonInvalidOrder             ReasonCode = "INVALID_ORDER"
	ReasonIdempotencyKeyRequired   ReasonCode = "IDEMPOTENCY_KEY_REQUIRED"
	ReasonTradingNotPermitted      ReasonCode = "TRADING_NOT_PERMITTED"
	ReasonOrderNotFound            ReasonCode = "ORDER_NOT_FOUND"
	ReasonIdempotencyConflict      ReasonCode = "IDEMPOTENCY_CONFLICT"
	ReasonOrderNotCancellable      ReasonCode = "ORDER_NOT_CANCELLABLE"
	ReasonEnergyAllocationConflict ReasonCode = "ENERGY_ALLOCATION_CONFLICT"
	ReasonOrderTypeNotSupported    ReasonCode = "ORDER_TYPE_NOT_SUPPORTED"
	ReasonQuantityOutOfRange       ReasonCode = "QUANTITY_OUT_OF_RANGE"
	ReasonQuantityPrecisionInvalid ReasonCode = "QUANTITY_PRECISION_INVALID"
	ReasonPriceOutOfRange          ReasonCode = "PRICE_OUT_OF_RANGE"
	ReasonPricePrecisionInvalid    ReasonCode = "PRICE_PRECISION_INVALID"
	ReasonSlotInvalid              ReasonCode = "SLOT_INVALID"
	ReasonOrderSlotExpired         ReasonCode = "ORDER_SLOT_EXPIRED"
	ReasonSlotTooFar               ReasonCode = "SLOT_TOO_FAR"
	ReasonMeterNotRegistered       ReasonCode = "METER_NOT_REGISTERED"
	ReasonHouseAmbiguous           ReasonCode = "HOUSE_AMBIGUOUS"
	ReasonMeterOffline             ReasonCode = "METER_OFFLINE"
	ReasonReadingStale             ReasonCode = "READING_STALE"
	ReasonEnergyInsufficient       ReasonCode = "ENERGY_INSUFFICIENT"
	ReasonIoTUnavailable           ReasonCode = "IOT_UNAVAILABLE"
	ReasonAuthUnavailable          ReasonCode = "AUTH_UNAVAILABLE"
	ReasonBillingUnavailable       ReasonCode = "BILLING_UNAVAILABLE"
	ReasonInsufficientFunds        ReasonCode = "INSUFFICIENT_FUNDS"
	ReasonWalletFrozen             ReasonCode = "WALLET_FROZEN"
	ReasonInternalError            ReasonCode = "INTERNAL_ERROR"
)

// ValidationError describes a domain or input validation failure with a
// contract reason code.
type ValidationError struct {
	Field     string
	Reason    string
	Code      ReasonCode
	badAmount bool
}

func (e *ValidationError) Error() string {
	if e.Field == "" {
		return fmt.Sprintf("validation: %s", e.Reason)
	}
	return fmt.Sprintf("validation: field %q: %s", e.Field, e.Reason)
}

func (e *ValidationError) Unwrap() []error {
	if e.badAmount {
		return []error{ErrValidation, ErrBadAmount}
	}
	return []error{ErrValidation}
}

func NewValidationError(field, reason string) error {
	return &ValidationError{
		Field:  field,
		Reason: reason,
		Code:   ReasonInvalidOrder,
	}
}

func NewReasonValidationError(code ReasonCode, field, reason string) error {
	return &ValidationError{
		Field:  field,
		Reason: reason,
		Code:   code,
	}
}

func NewBadAmountError(code ReasonCode, field, reason string) error {
	return &ValidationError{
		Field:     field,
		Reason:    reason,
		Code:      code,
		badAmount: true,
	}
}

// Sentinel errors mapped to order lifecycle, validation, IoT, and dependency rules.
var (
	ErrUnauthenticated          = errors.New("domain: caller identity missing")
	ErrPermissionDenied         = errors.New("domain: caller not permitted")
	ErrOrderNotFound            = errors.New("domain: order not found")
	ErrIdempotencyKeyRequired   = errors.New("domain: idempotency key required")
	ErrIdempotencyConflict      = errors.New("domain: idempotency key conflict with different payload")
	ErrOrderNotCancellable      = errors.New("domain: order cannot be cancelled in current state")
	ErrEnergyAllocationConflict = errors.New("domain: energy allocation conflict")
	ErrOrderTypeNotSupported    = errors.New("domain: order type not supported")
	ErrQuantityOutOfRange       = errors.New("domain: quantity out of range")
	ErrQuantityPrecisionInvalid = errors.New("domain: quantity precision invalid")
	ErrPriceOutOfRange          = errors.New("domain: price out of range")
	ErrPricePrecisionInvalid    = errors.New("domain: price precision invalid")
	ErrSlotInvalid              = errors.New("domain: delivery slot invalid")
	ErrOrderSlotExpired         = errors.New("domain: delivery slot expired")
	ErrSlotTooFar               = errors.New("domain: delivery slot too far in future")
	ErrMeterNotRegistered       = errors.New("domain: meter not registered")
	ErrHouseAmbiguous           = errors.New("domain: multiple houses registered for user")
	ErrMeterOffline             = errors.New("domain: meter offline")
	ErrReadingStale             = errors.New("domain: meter reading stale")
	ErrEnergyInsufficient       = errors.New("domain: insufficient available energy")
	ErrIoTUnavailable           = errors.New("domain: iot service unavailable")
	ErrAuthUnavailable          = errors.New("domain: auth service unavailable")
	ErrHoldNotFound             = errors.New("billing hold not found")
	ErrBillingUnavailable       = errors.New("domain: billing service unavailable")
	ErrInsufficientFunds        = errors.New("domain: insufficient available funds")
	ErrWalletFrozen             = errors.New("domain: wallet is frozen")
	ErrInternal                 = errors.New("domain: internal error")
)

// ErrUnavailable marks an infrastructure or upstream failure worth retrying.
var ErrUnavailable = errors.New("domain: dependency unavailable")

// ErrRetryableContention marks a serialization failure or deadlock during a
// transaction, which the store layer can retry.
var ErrRetryableContention = errors.New("domain: transaction contention, retry")
