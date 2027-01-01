package worker

import (
	"context"

	"order-service/internal/domain"
	"order-service/internal/observability"
	"order-service/internal/store/postgres"
)

type outcomeStore interface {
	RecordTrade(context.Context, domain.TradeExecution, postgres.UpdateRecord) (string, error)
	ApplyEngineUpdateOutcome(context.Context, domain.EngineOrderUpdate, postgres.UpdateRecord) (postgres.UpdateOutcome, error)
	DeadLetterUpdate(context.Context, postgres.UpdateRecord, string, string, error) error
}

// ObservedStore counts what happened to each engine event. It counts only after
// the store has committed, so a retried message is not counted twice.
type ObservedStore struct {
	store   outcomeStore
	metrics *observability.Metrics
}

func NewObservedStore(store outcomeStore, metrics *observability.Metrics) *ObservedStore {
	return &ObservedStore{store: store, metrics: metrics}
}

func (s *ObservedStore) ApplyEngineUpdate(ctx context.Context, update domain.EngineOrderUpdate, record postgres.UpdateRecord) (string, error) {
	result, err := s.store.ApplyEngineUpdateOutcome(ctx, update, record)
	if err != nil {
		return result.Stage, err
	}
	if result.Applied != "" {
		s.metrics.ObserveUpdateApplied(string(result.Applied))
	}
	if result.Ignored != "" {
		s.metrics.ObserveUpdateIgnored(result.Ignored)
	}
	if result.Stage != "" {
		s.metrics.ObserveDeadLetter(result.Stage)
	}
	if result.Flagged {
		s.metrics.ObserveReconciliationFlagged()
	}
	return result.Stage, nil
}

func (s *ObservedStore) RecordTrade(ctx context.Context, trade domain.TradeExecution, record postgres.UpdateRecord) (string, error) {
	stage, err := s.store.RecordTrade(ctx, trade, record)
	if err == nil && stage != "" {
		s.metrics.ObserveDeadLetter(stage)
	}
	return stage, err
}

func (s *ObservedStore) DeadLetterUpdate(ctx context.Context, record postgres.UpdateRecord, eventID, stage string, cause error) error {
	err := s.store.DeadLetterUpdate(ctx, record, eventID, stage, cause)
	if err == nil {
		s.metrics.ObserveDeadLetter(stage)
	}
	return err
}
