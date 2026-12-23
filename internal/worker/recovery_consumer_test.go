package worker

import (
	"bytes"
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

type recoveryTestStore struct {
	orders []postgres.RecoveryOrder
	err    error
	calls  int
	cached *postgres.RecoverySnapshot
	chunks [][]byte
}

func (s *recoveryTestStore) CachedSnapshot(context.Context, string) (*postgres.RecoverySnapshot, error) {
	return s.cached, nil
}

func (s *recoveryTestStore) Snapshot(_ context.Context, _, _ string, encode postgres.RecoveryEncoder) (*postgres.RecoverySnapshot, error) {
	s.calls++
	if s.err != nil {
		return nil, s.err
	}
	for start := 0; start < len(s.orders); start += postgres.RecoveryChunkSize {
		payload, err := encode(uint32(len(s.chunks)), s.orders[start:min(start+postgres.RecoveryChunkSize, len(s.orders))])
		if err != nil {
			return nil, err
		}
		s.chunks = append(s.chunks, payload)
	}
	s.cached = &postgres.RecoverySnapshot{At: time.Now(), ChunkCount: uint32(len(s.chunks)), OrderCount: uint64(len(s.orders))}
	return s.cached, nil
}

func (s *recoveryTestStore) Chunk(_ context.Context, _ string, index uint32) ([]byte, error) {
	return s.chunks[index], nil
}

func TestRecoveryFailureRewindsBeforeNextPoll(t *testing.T) {
	record := &kgo.Record{Topic: "requests", Offset: 30, LeaderEpoch: 2}
	for _, publishErr := range []error{errors.New("publish failed"), nil} {
		commits := 0
		offsets := &stateOffsetsStub{commit: func(*kgo.Record) error { commits++; return errors.New("commit failed") }}
		err := finishRecoveryRecord(t.Context(), offsets, record, publishErr)
		if err == nil || offsets.rewind["requests"][0] != (kgo.EpochOffset{Epoch: 2, Offset: 30}) || (publishErr != nil && commits != 0) {
			t.Fatalf("failure did not rewind safely: %v, commits %d", err, commits)
		}
	}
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
			publisher := func(_ context.Context, topic, requestID, messageType string, payload []byte) error {
				message := new(orderv1.RecoveryUnavailable)
				if err := proto.Unmarshal(payload, message); err != nil {
					return err
				}
				if message.Detail == "database connection failed" || message.Detail == "metadata unavailable" {
					t.Fatal("internal error published")
				}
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
	publisher := func(_ context.Context, topic, requestID, messageType string, payload []byte) error {
		var message proto.Message = new(orderv1.RecoverySnapshotChunk)
		if messageType == "recovery.snapshot_complete" {
			message = new(orderv1.RecoverySnapshotComplete)
		}
		if err := proto.Unmarshal(payload, message); err != nil {
			return err
		}
		published = append(published, publishedRecoveryMessage{
			topic: topic, requestID: requestID, messageType: messageType, message: message,
		})
		return nil
	}
	readiness := func(context.Context, *kgo.Client, string, string, time.Duration) error {
		return nil
	}

	run := func(publisher recoveryMessagePublisher) error {
		return processRecoveryRequestWithDeps(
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
	}
	// Fail after the first acknowledged chunk. A changed order must not
	// alter the retried response for this request ID.
	var original []byte
	err := run(func(_ context.Context, _, _, _ string, payload []byte) error {
		if original != nil {
			return errors.New("lost broker")
		}
		original = bytes.Clone(payload)
		return nil
	})
	if err == nil {
		t.Fatal("expected partial publication failure")
	}
	orders[0].RemainingQuantityWH = 100
	err = run(publisher)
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

	replayed, err := proto.Marshal(first)
	if err != nil || !bytes.Equal(original, replayed) {
		t.Fatal("snapshot changed on retry")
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
