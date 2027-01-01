package observability

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const namespace = "order"

// Metrics holds the Prometheus collectors of the order service. Label values
// are small fixed sets. User, order, meter, grid and request IDs are never labels.
type Metrics struct {
	registry *prometheus.Registry

	grpcRequests *prometheus.CounterVec
	grpcDuration *prometheus.HistogramVec

	creates        *prometheus.CounterVec
	cancels        *prometheus.CounterVec
	sellRejections *prometheus.CounterVec

	authDuration *prometheus.HistogramVec
	iotDuration  *prometheus.HistogramVec

	updatesApplied *prometheus.CounterVec
	updatesIgnored *prometheus.CounterVec
	deadLetters    *prometheus.CounterVec
	reconciliation prometheus.Counter

	outboxUnpublished     prometheus.Gauge
	outboxOldest          prometheus.Gauge
	pendingAge            prometheus.Gauge
	pastExpiryOpen        prometheus.Gauge
	ledgerDrift           prometheus.Gauge
	deadLettersPending    prometheus.Gauge
	reconciliationPending prometheus.Gauge
	lastSample            prometheus.Gauge
}

// StateSnapshot is the current state read from the database for the gauges.
type StateSnapshot struct {
	OutboxUnpublished     int64
	OutboxOldest          time.Duration
	PendingOldest         time.Duration
	PastExpiryOpen        int64
	DeadLettersPending    int64
	ReconciliationPending int64
}

func NewMetrics() *Metrics {
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: namespace, Name: name, Help: help}, labels)
	}
	histogram := func(name, help string, labels ...string) *prometheus.HistogramVec {
		return prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: name, Help: help,
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 14),
		}, labels)
	}
	gauge := func(name, help string) prometheus.Gauge {
		return prometheus.NewGauge(prometheus.GaugeOpts{Namespace: namespace, Name: name, Help: help})
	}

	m := &Metrics{
		registry: prometheus.NewRegistry(),

		grpcRequests: counter("grpc_requests_total", "gRPC requests by method and gRPC code.", "method", "code"),
		grpcDuration: histogram("grpc_request_duration_seconds", "gRPC request duration by method.", "method"),

		creates:        counter("create_total", "Create order outcomes.", "result", "order_type", "side"),
		cancels:        counter("cancel_requests_total", "Cancel request outcomes.", "result"),
		sellRejections: counter("sell_validation_rejections_total", "Rejected SELL orders by reason.", "reason"),

		authDuration: histogram("auth_check_duration_seconds", "Auth service call duration.", "code"),
		iotDuration:  histogram("iot_call_duration_seconds", "IoT service call duration.", "rpc", "code"),

		updatesApplied: counter("updates_applied_total", "Matching engine updates applied, by new status.", "status"),
		updatesIgnored: counter("updates_ignored_total", "Matching engine updates ignored (duplicate, stale, echo).", "reason"),
		deadLetters:    counter("dead_letters_total", "Quarantined messages by stage.", "stage"),
		reconciliation: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "reconciliation_flagged_total", Help: "Orders flagged needs_reconciliation.",
		}),

		outboxUnpublished:     gauge("outbox_unpublished", "Unpublished outbox rows."),
		outboxOldest:          gauge("outbox_oldest_unpublished_seconds", "Age of the oldest unpublished outbox row."),
		pendingAge:            gauge("pending_age_seconds", "Age of the oldest PENDING or CANCEL_PENDING order."),
		pastExpiryOpen:        gauge("past_expiry_open_total", "Non-terminal orders past expires_at right now."),
		ledgerDrift:           gauge("ledger_drift_total", "SELL energy slots whose totals do not match, right now."),
		deadLettersPending:    gauge("dead_letters_pending", "Dead letters still in PENDING status."),
		reconciliationPending: gauge("reconciliation_pending", "Orders currently needing reconciliation."),
		lastSample:            gauge("state_sample_timestamp_seconds", "Unix time of the last successful database sample."),
	}

	m.registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.grpcRequests, m.grpcDuration,
		m.creates, m.cancels, m.sellRejections,
		m.authDuration, m.iotDuration,
		m.updatesApplied, m.updatesIgnored, m.deadLetters, m.reconciliation,
		m.outboxUnpublished, m.outboxOldest, m.pendingAge, m.pastExpiryOpen,
		m.ledgerDrift, m.deadLettersPending, m.reconciliationPending, m.lastSample,
	)

	// Create the known series at zero, so they are visible before the first event.
	for _, reason := range []string{"duplicate", "stale", "echo"} {
		m.updatesIgnored.WithLabelValues(reason)
	}
	for _, stage := range []string{"DECODE", "VALIDATE", "APPLY", "UNKNOWN_ORDER", "STALE_TERMINAL"} {
		m.deadLetters.WithLabelValues(stage)
	}
	for _, result := range []string{"accepted", "rejected", "canceled", "error"} {
		m.cancels.WithLabelValues(result)
	}

	return m
}

// Handler serves the registry in Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *Metrics) ObserveGRPCRequest(method, code string, took time.Duration) {
	m.grpcRequests.WithLabelValues(method, code).Inc()
	m.grpcDuration.WithLabelValues(method).Observe(took.Seconds())
}

func (m *Metrics) ObserveCreate(result, orderType, side string) {
	m.creates.WithLabelValues(result, orderType, side).Inc()
}

func (m *Metrics) ObserveCancel(result string) { m.cancels.WithLabelValues(result).Inc() }

func (m *Metrics) ObserveSellRejection(reason string) {
	m.sellRejections.WithLabelValues(reason).Inc()
}

func (m *Metrics) ObserveAuthCall(code string, took time.Duration) {
	m.authDuration.WithLabelValues(code).Observe(took.Seconds())
}

func (m *Metrics) ObserveIoTCall(rpc, code string, took time.Duration) {
	m.iotDuration.WithLabelValues(rpc, code).Observe(took.Seconds())
}

func (m *Metrics) ObserveUpdateApplied(status string) {
	m.updatesApplied.WithLabelValues(status).Inc()
}

func (m *Metrics) ObserveUpdateIgnored(reason string) {
	m.updatesIgnored.WithLabelValues(reason).Inc()
}

func (m *Metrics) ObserveDeadLetter(stage string) { m.deadLetters.WithLabelValues(stage).Inc() }

func (m *Metrics) ObserveReconciliationFlagged() { m.reconciliation.Inc() }

// SetLedgerDrift records the result of the latest ledger consistency check.
func (m *Metrics) SetLedgerDrift(slots int) { m.ledgerDrift.Set(float64(slots)) }

// SetState updates the gauges from one database sample.
func (m *Metrics) SetState(s StateSnapshot) {
	m.outboxUnpublished.Set(float64(s.OutboxUnpublished))
	m.outboxOldest.Set(s.OutboxOldest.Seconds())
	m.pendingAge.Set(s.PendingOldest.Seconds())
	m.pastExpiryOpen.Set(float64(s.PastExpiryOpen))
	m.deadLettersPending.Set(float64(s.DeadLettersPending))
	m.reconciliationPending.Set(float64(s.ReconciliationPending))
	m.lastSample.SetToCurrentTime()
}
