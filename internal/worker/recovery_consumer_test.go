package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	orderv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/order/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"order-service/internal/store/postgres"
)

func TestRecoveryRecordContainsRequestKeyHeaderAndPayload(t *testing.T) {
	message := &orderv1.RecoveryUnavailable{
		RequestId: "request-123",
		Reason:    orderv1.RecoveryUnavailableReason_RECOVERY_UNAVAILABLE_REASON_UPDATES_LAG,
		Detail:    "consumer is behind",
	}
	payload, err := proto.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}

	record := recoveryRecord(
		"order.recovery.snapshots",
		"request-123",
		"recovery.unavailable",
		payload,
	)

	if record.Topic != "order.recovery.snapshots" {
		t.Fatalf("topic = %q", record.Topic)
	}
	if string(record.Key) != "request-123" {
		t.Fatalf("key = %q", record.Key)
	}
	if len(record.Headers) != 1 {
		t.Fatalf("header count = %d, want 1", len(record.Headers))
	}
	if record.Headers[0].Key != "x-message-type" ||
		string(record.Headers[0].Value) != "recovery.unavailable" {
		t.Fatalf("unexpected headers: %+v", record.Headers)
	}

	var decoded orderv1.RecoveryUnavailable
	if err := proto.Unmarshal(record.Value, &decoded); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(&decoded, message) {
		t.Fatalf("decoded payload = %+v, want %+v", &decoded, message)
	}
}

func TestBuildRecoveryChunks(t *testing.T) {
	tests := []struct {
		name       string
		orderCount int
		wantSizes  []int
	}{
		{name: "empty snapshot", orderCount: 0, wantSizes: []int{}},
		{name: "one order", orderCount: 1, wantSizes: []int{1}},
		{name: "exact chunk", orderCount: 500, wantSizes: []int{500}},
		{name: "one over chunk", orderCount: 501, wantSizes: []int{500, 1}},
		{name: "multiple chunks", orderCount: 1201, wantSizes: []int{500, 500, 201}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			orders := make([]*orderv1.RecoveredOrder, tt.orderCount)
			for i := range orders {
				orders[i] = &orderv1.RecoveredOrder{OrderId: string(rune(i + 1))}
			}

			chunks := buildRecoveryChunks("request-123", orders)
			if len(chunks) != len(tt.wantSizes) {
				t.Fatalf("chunk count = %d, want %d", len(chunks), len(tt.wantSizes))
			}

			nextOrder := 0
			for i, chunk := range chunks {
				if chunk.GetRequestId() != "request-123" {
					t.Errorf("chunk %d request ID = %q", i, chunk.GetRequestId())
				}
				if chunk.GetChunkIndex() != uint32(i) {
					t.Errorf("chunk %d index = %d", i, chunk.GetChunkIndex())
				}
				if got := len(chunk.GetOrders()); got != tt.wantSizes[i] {
					t.Errorf("chunk %d size = %d, want %d", i, got, tt.wantSizes[i])
				}
				if len(chunk.GetOrders()) > recoveryChunkSize {
					t.Errorf("chunk %d exceeds maximum size: %d", i, len(chunk.GetOrders()))
				}
				for _, order := range chunk.GetOrders() {
					if order != orders[nextOrder] {
						t.Fatalf("order %d was reordered or replaced", nextOrder)
					}
					nextOrder++
				}
			}
			if nextOrder != tt.orderCount {
				t.Fatalf("covered %d orders, want %d", nextOrder, tt.orderCount)
			}
		})
	}
}

type recoveryTestStore struct {
	orders []postgres.RecoveryOrder
	err    error
	calls  int
}

func (s *recoveryTestStore) Snapshot(context.Context) ([]postgres.RecoveryOrder, error) {
	s.calls++
	return s.orders, s.err
}

type publishedRecoveryMessage struct {
	topic       string
	requestID   string
	messageType string
	message     proto.Message
}

func TestProcessRecoveryRequestFailurePaths(t *testing.T) {
	tests := []struct {
		name             string
		readinessErr     error
		snapshotErr      error
		wantReason       orderv1.RecoveryUnavailableReason
		wantSnapshotCall int
	}{
		{
			name:         "updates lag",
			readinessErr: ErrOrderStateLag,
			wantReason:   orderv1.RecoveryUnavailableReason_RECOVERY_UNAVAILABLE_REASON_UPDATES_LAG,
		},
		{
			name:         "unexpected readiness failure",
			readinessErr: errors.New("metadata unavailable"),
			wantReason:   orderv1.RecoveryUnavailableReason_RECOVERY_UNAVAILABLE_REASON_INTERNAL,
		},
		{
			name:             "unreconciled orders",
			snapshotErr:      postgres.ErrRecoveryUnreconciledOrders,
			wantReason:       orderv1.RecoveryUnavailableReason_RECOVERY_UNAVAILABLE_REASON_UNRECONCILED_ORDERS,
			wantSnapshotCall: 1,
		},
		{
			name:             "pending state dead letters",
			snapshotErr:      postgres.ErrRecoveryPendingDeadLetters,
			wantReason:       orderv1.RecoveryUnavailableReason_RECOVERY_UNAVAILABLE_REASON_UNRECONCILED_ORDERS,
			wantSnapshotCall: 1,
		},
		{
			name:             "database failure",
			snapshotErr:      errors.New("database connection failed"),
			wantReason:       orderv1.RecoveryUnavailableReason_RECOVERY_UNAVAILABLE_REASON_DATABASE_UNAVAILABLE,
			wantSnapshotCall: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &recoveryTestStore{err: tt.snapshotErr}
			var published []publishedRecoveryMessage

			readiness := func(context.Context, *kgo.Client, string, string, time.Duration) error {
				return tt.readinessErr
			}
			publisher := func(_ context.Context, topic, requestID, messageType string, message proto.Message) error {
				published = append(published, publishedRecoveryMessage{
					topic: topic, requestID: requestID, messageType: messageType, message: message,
				})
				return nil
			}

			err := processRecoveryRequestWithDeps(
				context.Background(),
				slog.New(slog.NewTextHandler(io.Discard, nil)),
				&orderv1.RecoveryRequested{RequestId: "request-failure"},
				nil,
				store,
				"order.recovery.snapshots",
				"order.state",
				"order-service",
				readiness,
				publisher,
			)
			if err != nil {
				t.Fatalf("processRecoveryRequestWithDeps() error = %v", err)
			}
			if store.calls != tt.wantSnapshotCall {
				t.Fatalf("snapshot calls = %d, want %d", store.calls, tt.wantSnapshotCall)
			}
			if len(published) != 1 {
				t.Fatalf("published messages = %d, want 1", len(published))
			}

			unavailable, ok := published[0].message.(*orderv1.RecoveryUnavailable)
			if !ok {
				t.Fatalf("published message type = %T, want RecoveryUnavailable", published[0].message)
			}
			if unavailable.GetReason() != tt.wantReason {
				t.Errorf("unavailable reason = %v, want %v", unavailable.GetReason(), tt.wantReason)
			}
			if published[0].messageType != "recovery.unavailable" {
				t.Errorf("message type header = %q, want recovery.unavailable", published[0].messageType)
			}
			if published[0].requestID != "request-failure" {
				t.Errorf("request ID = %q, want request-failure", published[0].requestID)
			}
		})
	}
}

func TestProcessRecoveryRequestSuccessfulSnapshot(t *testing.T) {
	now := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	orders := make([]postgres.RecoveryOrder, 501)
	for i := range orders {
		orders[i] = postgres.RecoveryOrder{
			OrderID:             "order-" + string(rune(i+1)),
			UserID:              "user-1",
			GridID:              "grid-1",
			Side:                "BUY",
			OrderType:           "LIMIT",
			Price:               125,
			QuantityWH:          1000,
			RemainingQuantityWH: 800,
			DeliverySlotStart:   now,
			ExpiresAt:           now.Add(time.Hour),
			Status:              "PARTIALLY_FILLED",
			MESequence:          int64(i + 1),
			CreatedAt:           now,
		}
	}

	store := &recoveryTestStore{orders: orders}
	var published []publishedRecoveryMessage
	publisher := func(_ context.Context, topic, requestID, messageType string, message proto.Message) error {
		published = append(published, publishedRecoveryMessage{
			topic: topic, requestID: requestID, messageType: messageType, message: message,
		})
		return nil
	}
	readiness := func(context.Context, *kgo.Client, string, string, time.Duration) error {
		return nil
	}

	err := processRecoveryRequestWithDeps(
		context.Background(),
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		&orderv1.RecoveryRequested{RequestId: "request-success"},
		nil,
		store,
		"order.recovery.snapshots",
		"order.state",
		"order-service",
		readiness,
		publisher,
	)
	if err != nil {
		t.Fatalf("processRecoveryRequestWithDeps() error = %v", err)
	}
	if store.calls != 1 {
		t.Fatalf("snapshot calls = %d, want 1", store.calls)
	}
	if len(published) != 3 {
		t.Fatalf("published messages = %d, want 3", len(published))
	}

	first, ok := published[0].message.(*orderv1.RecoverySnapshotChunk)
	if !ok {
		t.Fatalf("first message type = %T, want RecoverySnapshotChunk", published[0].message)
	}
	second, ok := published[1].message.(*orderv1.RecoverySnapshotChunk)
	if !ok {
		t.Fatalf("second message type = %T, want RecoverySnapshotChunk", published[1].message)
	}
	complete, ok := published[2].message.(*orderv1.RecoverySnapshotComplete)
	if !ok {
		t.Fatalf("third message type = %T, want RecoverySnapshotComplete", published[2].message)
	}

	if len(first.GetOrders()) != 500 || len(second.GetOrders()) != 1 {
		t.Fatalf("chunk sizes = %d and %d, want 500 and 1", len(first.GetOrders()), len(second.GetOrders()))
	}
	if first.GetChunkIndex() != 0 || second.GetChunkIndex() != 1 {
		t.Fatalf("chunk indexes = %d and %d, want 0 and 1", first.GetChunkIndex(), second.GetChunkIndex())
	}
	if complete.GetChunkCount() != 2 || complete.GetOrderCount() != 501 {
		t.Fatalf("completion counts = chunks:%d orders:%d, want chunks:2 orders:501",
			complete.GetChunkCount(), complete.GetOrderCount())
	}
	if !complete.GetSnapshotAt().IsValid() {
		t.Fatal("completion snapshot timestamp is invalid")
	}

	for i, item := range published {
		if item.topic != "order.recovery.snapshots" ||
			item.requestID != "request-success" {
			t.Errorf("message %d topic/request = %q/%q", i, item.topic, item.requestID)
		}
	}
	if published[0].messageType != "recovery.snapshot_chunk" ||
		published[1].messageType != "recovery.snapshot_chunk" ||
		published[2].messageType != "recovery.snapshot_complete" {
		t.Fatalf("unexpected message types: %q, %q, %q",
			published[0].messageType, published[1].messageType, published[2].messageType)
	}
}
