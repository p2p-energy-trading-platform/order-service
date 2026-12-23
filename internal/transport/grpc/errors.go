package grpc

import (
	"context"
	"errors"

	"order-service/internal/domain"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const errorDomain = "order.gridx"

type errorMapping struct {
	target  error
	code    codes.Code
	reason  domain.ReasonCode
	message string // fixed message when underlying details must not be exposed
}

// domainErrors maps domain sentinel errors to gRPC status codes and contract reasons.
var domainErrors = []errorMapping{
	{domain.ErrUnauthenticated, codes.Unauthenticated, "", "unauthenticated"},
	{domain.ErrPermissionDenied, codes.PermissionDenied, domain.ReasonTradingNotPermitted, ""},
	{domain.ErrOrderNotFound, codes.NotFound, domain.ReasonOrderNotFound, ""},

	{domain.ErrIdempotencyConflict, codes.Aborted, domain.ReasonIdempotencyConflict, ""},
	{domain.ErrOrderNotCancellable, codes.Aborted, domain.ReasonOrderNotCancellable, ""},
	{domain.ErrEnergyAllocationConflict, codes.Aborted, domain.ReasonEnergyAllocationConflict, "energy allocation contention, retry"},

	{domain.ErrIdempotencyKeyRequired, codes.InvalidArgument, domain.ReasonIdempotencyKeyRequired, ""},
	{domain.ErrOrderTypeNotSupported, codes.FailedPrecondition, domain.ReasonOrderTypeNotSupported, ""},
	{domain.ErrQuantityOutOfRange, codes.FailedPrecondition, domain.ReasonQuantityOutOfRange, ""},
	{domain.ErrQuantityPrecisionInvalid, codes.FailedPrecondition, domain.ReasonQuantityPrecisionInvalid, ""},
	{domain.ErrPriceOutOfRange, codes.FailedPrecondition, domain.ReasonPriceOutOfRange, ""},
	{domain.ErrPricePrecisionInvalid, codes.FailedPrecondition, domain.ReasonPricePrecisionInvalid, ""},
	{domain.ErrSlotInvalid, codes.FailedPrecondition, domain.ReasonSlotInvalid, ""},
	{domain.ErrOrderSlotExpired, codes.FailedPrecondition, domain.ReasonOrderSlotExpired, ""},
	{domain.ErrSlotTooFar, codes.FailedPrecondition, domain.ReasonSlotTooFar, ""},
	{domain.ErrMeterNotRegistered, codes.FailedPrecondition, domain.ReasonMeterNotRegistered, ""},
	{domain.ErrHouseAmbiguous, codes.FailedPrecondition, domain.ReasonHouseAmbiguous, ""},
	{domain.ErrMeterOffline, codes.FailedPrecondition, domain.ReasonMeterOffline, ""},
	{domain.ErrReadingStale, codes.FailedPrecondition, domain.ReasonReadingStale, ""},
	{domain.ErrEnergyInsufficient, codes.FailedPrecondition, domain.ReasonEnergyInsufficient, ""},
	{domain.ErrInsufficientFunds, codes.FailedPrecondition, domain.ReasonInsufficientFunds, "insufficient available funds"},
	{domain.ErrWalletFrozen, codes.FailedPrecondition, domain.ReasonWalletFrozen, "wallet is frozen"},

	{domain.ErrIoTUnavailable, codes.Unavailable, domain.ReasonIoTUnavailable, "iot service unavailable"},
	{domain.ErrAuthUnavailable, codes.Unavailable, domain.ReasonAuthUnavailable, "auth service unavailable"},
	{domain.ErrBillingUnavailable, codes.Unavailable, domain.ReasonBillingUnavailable, "billing service unavailable"},

	{domain.ErrInternal, codes.Internal, domain.ReasonInternalError, "Internal Server Error"},
}

func ToGRPCError(err error) error {
	if err == nil {
		return nil
	}

	if _, ok := status.FromError(err); ok {
		return err
	}

	if errors.Is(err, context.Canceled) {
		return status.Error(codes.Canceled, "request canceled")
	}

	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, "deadline exceeded")
	}

	var valErr *domain.ValidationError
	if errors.As(err, &valErr) {
		reason := valErr.Code
		if reason == "" {
			reason = domain.ReasonInvalidOrder
		}
		code := codes.InvalidArgument
		if isPreconditionReason(reason) {
			code = codes.FailedPrecondition
		}
		return statusWithReason(code, string(reason), valErr.Error())
	}

	for _, mapping := range domainErrors {
		if errors.Is(err, mapping.target) {
			msg := mapping.message
			if msg == "" {
				msg = err.Error()
			}
			if mapping.reason == "" {
				return status.Error(mapping.code, msg)
			}
			return statusWithReason(mapping.code, string(mapping.reason), msg)
		}
	}

	if errors.Is(err, domain.ErrUnavailable) {
		return status.Error(codes.Unavailable, "service temporarily unavailable")
	}

	return statusWithReason(codes.Internal, string(domain.ReasonInternalError), "Internal Server Error")
}

func isPreconditionReason(reason domain.ReasonCode) bool {
	switch reason {
	case domain.ReasonOrderTypeNotSupported,
		domain.ReasonQuantityOutOfRange,
		domain.ReasonQuantityPrecisionInvalid,
		domain.ReasonPriceOutOfRange,
		domain.ReasonPricePrecisionInvalid,
		domain.ReasonSlotInvalid,
		domain.ReasonOrderSlotExpired,
		domain.ReasonSlotTooFar,
		domain.ReasonMeterNotRegistered,
		domain.ReasonHouseAmbiguous,
		domain.ReasonMeterOffline,
		domain.ReasonReadingStale,
		domain.ReasonEnergyInsufficient:
		return true
	default:
		return false
	}
}

func statusWithReason(code codes.Code, reason, message string) error {
	st := status.New(code, message)

	withInfo, err := st.WithDetails(&errdetails.ErrorInfo{
		Reason: reason,
		Domain: errorDomain,
	})
	if err != nil {
		return st.Err()
	}

	return withInfo.Err()
}
