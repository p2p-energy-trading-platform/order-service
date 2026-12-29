package worker

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"order-service/internal/domain"
	"order-service/internal/observability"
	"order-service/internal/store/postgres"
)

type outcomeStub struct {
	outcome postgres.UpdateOutcome
	err     error
}

func (s outcomeStub) ApplyEngineUpdateOutcome(context.Context, domain.EngineOrderUpdate, postgres.UpdateRecord) (postgres.UpdateOutcome, error) {
	return s.outcome, s.err
}

func (s outcomeStub) RecordTrade(context.Context, domain.TradeExecution, postgres.UpdateRecord) (string, error) {
	return s.outcome.Stage, s.err
}

func (s outcomeStub) DeadLetterUpdate(context.Context, postgres.UpdateRecord, string, string, error) error {
	return s.err
}

func TestObservedStoreCountsOnlyCommittedOutcomes(t *testing.T) {
	m := observability.NewMetrics()
	ctx := context.Background()
	apply := func(stub outcomeStub) {
		_, _ = NewObservedStore(stub, m).ApplyEngineUpdate(ctx, domain.EngineOrderUpdate{}, postgres.UpdateRecord{})
	}
	apply(outcomeStub{outcome: postgres.UpdateOutcome{Applied: domain.StatusOpen}})
	apply(outcomeStub{outcome: postgres.UpdateOutcome{Ignored: "duplicate"}})
	apply(outcomeStub{outcome: postgres.UpdateOutcome{Stage: "APPLY", Flagged: true}})
	failed := outcomeStub{outcome: postgres.UpdateOutcome{Applied: domain.StatusOpen}, err: errors.New("database down")}
	apply(failed)
	_ = NewObservedStore(failed, m).DeadLetterUpdate(ctx, postgres.UpdateRecord{}, "", "DECODE", nil)

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	out := rec.Body.String()
	for _, want := range []string{
		`order_updates_applied_total{status="OPEN"} 1`,
		`order_updates_ignored_total{reason="duplicate"} 1`,
		`order_dead_letters_total{stage="APPLY"} 1`,
		`order_dead_letters_total{stage="DECODE"} 0`,
		`order_reconciliation_flagged_total 1`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("metrics output is missing %q", want)
		}
	}
}
