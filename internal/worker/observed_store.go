package worker

import (
	"context"
	"log/slog"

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
	logger := slog.With("order_id", update.OrderID.String(), "user_id", update.UserID.String(),
		"event_id", update.EventID.String(), "me_seq", update.Sequence,
		"engine_status", string(update.Status), "reason", update.Reason)
	logger.InfoContext(ctx, "engine update received", "stage", "engine_acknowledgement")

	result, err := s.store.ApplyEngineUpdateOutcome(ctx, update, record)
	if err != nil {
		logger.ErrorContext(ctx, "engine update not applied", "stage", "status_application", "error", err)
		return result.Stage, err
	}
	if result.Applied != "" {
		s.metrics.ObserveUpdateApplied(string(result.Applied))
		logger.InfoContext(ctx, "order status applied", "stage", "status_application", "status", string(result.Applied))
	}
	if result.Ignored != "" {
		s.metrics.ObserveUpdateIgnored(result.Ignored)
		logger.InfoContext(ctx, "engine update ignored", "stage", "status_application", "ignored_because", result.Ignored)
	}
	if result.Stage != "" {
		s.metrics.ObserveDeadLetter(result.Stage)
		logger.WarnContext(ctx, "engine update quarantined", "stage", "status_application", "dead_letter_stage", result.Stage)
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
