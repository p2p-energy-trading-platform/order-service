package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"order-service/internal/domain"
)

const testUserID = "d9428888-122b-11e1-b85c-61cd3cbb3210"

type accountStub struct{ active bool }

func (stub accountStub) IsActive(context.Context, string) (bool, error) {
	return stub.active, nil
}

type participantStub struct {
	participant domain.Participant
	calls       int
}

func (stub *participantStub) ResolveParticipant(context.Context, string, domain.Side, time.Time) (domain.Participant, error) {
	stub.calls++
	return stub.participant, nil
}

type orderRepositoryStub struct {
	existing *domain.Order
	created  domain.NewOrder
}

func (stub *orderRepositoryStub) FindByIdempotencyKey(context.Context, string, string) (*domain.Order, error) {
	if stub.existing == nil {
		return nil, domain.ErrOrderNotFound
	}
	return stub.existing, nil
}

func (stub *orderRepositoryStub) Create(_ context.Context, order domain.NewOrder) (domain.Order, bool, error) {
	stub.created = order
	return domain.Order{ID: order.ID, Status: domain.StatusPending}, false, nil
}

func TestCreateReplaysBeforeIoTLookup(t *testing.T) {
	now := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	request := validRequest(now)
	existing := domain.Order{ID: uuid.New(), RequestFingerprint: domain.RequestFingerprint(request)}
	participants := &participantStub{}
	repository := &orderRepositoryStub{existing: &existing}
	useCase := NewCreateOrderUseCase(accountStub{active: true}, participants, repository, true)
	useCase.now = func() time.Time { return now }

	result, err := useCase.Create(context.Background(), testUserID, request)
	if err != nil || !result.Replayed || result.Order.ID != existing.ID {
		t.Fatalf("Create() = %#v, %v", result, err)
	}
	if participants.calls != 0 {
		t.Fatalf("participant resolver called %d times on replay", participants.calls)
	}
}

func TestCreateRejectsIdempotencyConflictBeforeIoTLookup(t *testing.T) {
	now := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	request := validRequest(now)
	existing := domain.Order{RequestFingerprint: domain.RequestFingerprint(request)}
	existing.RequestFingerprint[0] ^= 0xff
	participants := &participantStub{}
	useCase := NewCreateOrderUseCase(accountStub{active: true}, participants, &orderRepositoryStub{existing: &existing}, true)
	useCase.now = func() time.Time { return now }

	_, err := useCase.Create(context.Background(), testUserID, request)
	if !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("error = %v, want idempotency conflict", err)
	}
	if participants.calls != 0 {
		t.Fatalf("participant resolver called %d times on conflict", participants.calls)
	}
}

func TestCreatePassesSellCapacityToRepository(t *testing.T) {
	now := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	participants := &participantStub{participant: domain.Participant{
		HouseID: "house-a", MeterID: "meter-a", GridID: "grid-a", CapacityWH: 2_500,
	}}
	repository := &orderRepositoryStub{}
	useCase := NewCreateOrderUseCase(accountStub{active: true}, participants, repository, true)
	useCase.now = func() time.Time { return now }

	result, err := useCase.Create(context.Background(), testUserID, validRequest(now))
	if err != nil || result.Order.ID == uuid.Nil || result.Order.ID != repository.created.ID {
		t.Fatalf("Create() = %#v, %v", result, err)
	}
	if repository.created.CapacityWH != 2_500 {
		t.Fatalf("created order = %#v", repository.created)
	}
}

func validRequest(now time.Time) domain.CreateOrderRequest {
	return domain.CreateOrderRequest{
		IdempotencyKey: "sell_key_1", Side: domain.SideSell, OrderType: domain.OrderTypeLimit,
		Price: 4_500, QuantityWH: 1_000, DeliveryStart: now.Add(30 * time.Minute),
	}
}
