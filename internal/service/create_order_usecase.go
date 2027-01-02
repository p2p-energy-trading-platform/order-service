package service

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"order-service/internal/domain"
)

type AccountChecker interface {
	CanTrade(ctx context.Context, userID string) (bool, error)
}

type ParticipantResolver interface {
	ResolveParticipant(ctx context.Context, userID string, side domain.Side, now time.Time) (domain.Participant, error)
}

type OrderRepository interface {
	FindByIdempotencyKey(ctx context.Context, userID, key string) (*domain.Order, error)
	Create(ctx context.Context, order domain.NewOrder) (domain.Order, bool, error)
}

type CreateOrderUseCase struct {
	accounts     AccountChecker
	participants ParticipantResolver
	orders       OrderRepository
	now          func() time.Time
}

type CreateOrderResult struct {
	Order    domain.Order
	Replayed bool
}

func NewCreateOrderUseCase(accounts AccountChecker, participants ParticipantResolver, orders OrderRepository) *CreateOrderUseCase {
	return &CreateOrderUseCase{
		accounts:     accounts,
		participants: participants,
		orders:       orders,
		now:          time.Now,
	}
}

func (useCase *CreateOrderUseCase) Create(ctx context.Context, userID string, request domain.CreateOrderRequest) (result CreateOrderResult, err error) {
	if _, err := uuid.Parse(userID); err != nil {
		return CreateOrderResult{}, domain.ErrUnauthenticated
	}

	logger := slog.With("user_id", userID, "request_id", request.CommandMetadata.RequestID)
	stage := "validation"
	defer func() {
		if err != nil {
			logger.WarnContext(ctx, "order stage failed", "stage", stage, "error", err)
		}
	}()

	canTrade, err := useCase.accounts.CanTrade(ctx, userID)
	if err != nil {
		if ctx.Err() != nil {
			return CreateOrderResult{}, ctx.Err()
		}
		return CreateOrderResult{}, domain.ErrAuthUnavailable
	}
	if !canTrade {
		return CreateOrderResult{}, domain.ErrPermissionDenied
	}

	now := useCase.now().UTC()
	request = domain.NormalizeCreateOrder(request)
	if err := domain.ValidateCreateOrder(request, now); err != nil {
		return CreateOrderResult{}, err
	}

	fingerprint := domain.RequestFingerprint(request)
	existing, err := useCase.orders.FindByIdempotencyKey(ctx, userID, request.IdempotencyKey)
	if err != nil && !errors.Is(err, domain.ErrOrderNotFound) {
		return CreateOrderResult{}, mapStoreError(err)
	}
	if existing != nil {
		logger.InfoContext(ctx, "order already saved", "stage", "persistence", "order_id", existing.ID.String())
		return replayResult(*existing, fingerprint)
	}

	participant, err := useCase.participants.ResolveParticipant(ctx, userID, request.Side, now)
	if err != nil {
		return CreateOrderResult{}, err
	}
	if participant.GridID == "" {
		return CreateOrderResult{}, domain.NewValidationError("grid_id", "IoT house has no grid")
	}

	logger.InfoContext(ctx, "order validated", "stage", stage)
	stage = "persistence"

	newOrder := domain.NewPendingOrder(userID, request, participant, useCase.now().UTC())
	created, replayed, err := useCase.orders.Create(ctx, newOrder)
	if err != nil {
		return CreateOrderResult{}, mapStoreError(err)
	}
	logger.InfoContext(ctx, "order saved", "stage", stage, "order_id", created.ID.String(), "replayed", replayed)
	return CreateOrderResult{Order: created, Replayed: replayed}, nil
}

func replayResult(existing domain.Order, fingerprint [sha256.Size]byte) (CreateOrderResult, error) {
	if existing.RequestFingerprint != fingerprint {
		return CreateOrderResult{}, domain.ErrIdempotencyConflict
	}
	return CreateOrderResult{Order: existing, Replayed: true}, nil
}

func mapStoreError(err error) error {
	switch {
	case errors.Is(err, domain.ErrOrderNotFound),
		errors.Is(err, domain.ErrOrderNotCancellable),
		errors.Is(err, domain.ErrIdempotencyConflict),
		errors.Is(err, domain.ErrOrderSlotExpired),
		errors.Is(err, domain.ErrInsufficientFunds),
		errors.Is(err, domain.ErrWalletFrozen),
		errors.Is(err, domain.ErrBillingUnavailable),
		errors.Is(err, domain.ErrEnergyInsufficient),
		errors.Is(err, domain.ErrEnergyAllocationConflict):
		return err
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	case errors.Is(err, domain.ErrUnavailable):
		return err
	default:
		return fmt.Errorf("create order: %w", domain.ErrInternal)
	}
}
