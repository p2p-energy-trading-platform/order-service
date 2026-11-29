package service

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"order-service/internal/domain"
)

type AccountChecker interface {
	IsActive(ctx context.Context, userID string) (bool, error)
}

type ParticipantResolver interface {
	ResolveParticipant(ctx context.Context, userID string, side domain.Side, now time.Time) (domain.Participant, error)
}

type OrderRepository interface {
	FindByIdempotencyKey(ctx context.Context, userID, key string) (*domain.Order, error)
	Create(ctx context.Context, order domain.NewOrder) (domain.Order, bool, error)
}

type CreateOrderUseCase struct {
	accounts        AccountChecker
	participants    ParticipantResolver
	orders          OrderRepository
	creationEnabled bool
	now             func() time.Time
}

type CreateOrderResult struct {
	Order    domain.Order
	Replayed bool
}

func NewCreateOrderUseCase(accounts AccountChecker, participants ParticipantResolver, orders OrderRepository, creationEnabled bool) *CreateOrderUseCase {
	return &CreateOrderUseCase{
		accounts:        accounts,
		participants:    participants,
		orders:          orders,
		creationEnabled: creationEnabled,
		now:             time.Now,
	}
}

func (useCase *CreateOrderUseCase) Create(ctx context.Context, userID string, request domain.CreateOrderRequest) (CreateOrderResult, error) {
	if _, err := uuid.Parse(userID); err != nil {
		return CreateOrderResult{}, domain.ErrUnauthenticated
	}
	if !useCase.creationEnabled {
		return CreateOrderResult{}, domain.ErrOrderCreationDisabled
	}

	active, err := useCase.accounts.IsActive(ctx, userID)
	if err != nil {
		if ctx.Err() != nil {
			return CreateOrderResult{}, ctx.Err()
		}
		return CreateOrderResult{}, domain.ErrAuthUnavailable
	}
	if !active {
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
		return replayResult(*existing, fingerprint)
	}

	participant, err := useCase.participants.ResolveParticipant(ctx, userID, request.Side, now)
	if err != nil {
		return CreateOrderResult{}, err
	}
	if participant.GridID == "" {
		return CreateOrderResult{}, domain.NewValidationError("grid_id", "IoT house has no grid")
	}

	newOrder := domain.NewPendingOrder(userID, request, participant, useCase.now().UTC())
	// DO-LATER: For new BUY orders, call billingv1.OrderBillingServiceClient.ReserveCredits
	// with UserId, newOrder.ID.String() as OrderId, OrderType, QtyWh,
	// MaxPricePerKwh (the order price), and ExpiresAt. Coordinate reservation
	// with persistence and retries before making the order publishable.
	created, replayed, err := useCase.orders.Create(ctx, newOrder)
	if err != nil {
		return CreateOrderResult{}, mapStoreError(err)
	}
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
	case errors.Is(err, domain.ErrIdempotencyConflict),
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
