package observability

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func scrape(t *testing.T, m *Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	return rec.Body.String()
}

func TestMetricsExposeDocumentedSignals(t *testing.T) {
	m := NewMetrics()
	m.ObserveCreate("created", "LIMIT", "BUY")
	m.ObserveCancel("accepted")
	m.ObserveSellRejection("METER_OFFLINE")
	m.ObserveAuthCall("OK", time.Millisecond)
	m.ObserveIoTCall("ListHouses", "Unavailable", time.Millisecond)
	m.ObserveUpdateApplied("FILLED")
	m.ObserveUpdateIgnored("stale")
	m.ObserveDeadLetter("DECODE")
	m.ObserveReconciliationFlagged()
	m.SetState(StateSnapshot{
		OutboxUnpublished: 3, OutboxOldest: 45 * time.Second, PendingOldest: 31 * time.Second,
		PastExpiryOpen: 2, DeadLettersPending: 4, ReconciliationPending: 5,
	})
	m.SetLedgerDrift(1)

	out := scrape(t, m)
	for _, want := range []string{
		`order_create_total{order_type="LIMIT",result="created",side="BUY"} 1`,
		`order_cancel_requests_total{result="accepted"} 1`,
		`order_sell_validation_rejections_total{reason="METER_OFFLINE"} 1`,
		`order_auth_check_duration_seconds_count{code="OK"} 1`,
		`order_iot_call_duration_seconds_count{code="Unavailable",rpc="ListHouses"} 1`,
		`order_updates_applied_total{status="FILLED"} 1`,
		`order_updates_ignored_total{reason="stale"} 1`,
		`order_dead_letters_total{stage="DECODE"} 1`,
		`order_reconciliation_flagged_total 1`,
		`order_outbox_unpublished 3`,
		`order_outbox_oldest_unpublished_seconds 45`,
		`order_pending_age_seconds 31`,
		`order_past_expiry_open_total 2`,
		`order_ledger_drift_total 1`,
		`order_dead_letters_pending 4`,
		`order_reconciliation_pending 5`,
		`go_goroutines`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("metrics output is missing %q", want)
		}
	}
}
