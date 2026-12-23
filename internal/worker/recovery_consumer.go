package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	orderv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/order/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orderkafka "order-service/internal/messaging/kafka"
	"order-service/internal/store/postgres"
)

const (
	recoveryRequestInterval  = 10 * time.Second
	recoveryReadinessTimeout = 60 * time.Second
	recoveryAttemptTimeout   = 110 * time.Second
)

type recoverySnapshotStore interface {
	CachedSnapshot(context.Context, string) (*postgres.RecoverySnapshot, error)
	Snapshot(context.Context, string, string, postgres.RecoveryEncoder) (*postgres.RecoverySnapshot, error)
	Chunk(context.Context, string, uint32) ([]byte, error)
}

// ConsumeRecoveryRequests processes recovery requests sequentially.
// A request offset is committed only after its response is published.
func ConsumeRecoveryRequests(
	ctx context.Context,
	logger *slog.Logger,
	consumer *kgo.Client,
	stateConsumer *kgo.Client,
	producer *kgo.Client,
	store recoverySnapshotStore,
	snapshotTopic string,
	stateTopic string,
	stateGroup string,
) {
	var lastStarted time.Time

	for ctx.Err() == nil {
		fetches := consumer.PollRecords(ctx, 1)
		if ctx.Err() != nil || fetches.IsClientClosed() {
			consumer.AllowRebalance()
			return
		}
		failures := fetches.Errors()
		for _, f := range failures {
			logger.Warn("fetch recovery request", "topic", f.Topic, "partition", f.Partition, "error", f.Err)
		}
		records := fetches.Records()
		retry := len(records) == 0 && len(failures) > 0
		if len(records) > 0 {
			record := records[0]
			var req orderv1.RecoveryRequested
			var err error
			if proto.Unmarshal(record.Value, &req) != nil || req.GetRequestId() == "" {
				logger.Error("invalid recovery request", "partition", record.Partition, "offset", record.Offset)
			} else {
				if remaining := recoveryRequestInterval - time.Since(lastStarted); remaining > 0 && !wait(ctx, remaining) {
					consumer.AllowRebalance()
					return
				}
				lastStarted = time.Now()
				// Leave room for throttling, offset commit and group rejoin
				// within the recovery client's 150-second rebalance timeout.
				attempt, cancel := context.WithTimeout(ctx, recoveryAttemptTimeout)
				err = processRecoveryRequest(attempt, logger, &req, stateConsumer, producer, store, snapshotTopic, stateTopic, stateGroup)
				cancel()
			}
			if ctx.Err() == nil {
				err = finishRecoveryRecord(ctx, consumer, record, err)
				if err != nil {
					logger.Error("retry recovery request", "request_id", req.GetRequestId(), "offset", record.Offset, "error", err)
					retry = true
				}
			}
		}
		consumer.AllowRebalance()
		if retry && !wait(ctx, time.Second) {
			return
		}
	}
}

// Rewind before allowing a rebalance. A subsequent successful request must
// never commit past one whose response could not be published.
func finishRecoveryRecord(ctx context.Context, consumer stateOffsets, record *kgo.Record, err error) error {
	if err == nil {
		commitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		err = consumer.CommitRecords(commitCtx, record)
	}
	if err != nil {
		rewindRecord(consumer, record)
	}
	return err
}

type recoveryReadinessCheck func(context.Context, *kgo.Client, string, string, time.Duration) error
type recoveryMessagePublisher func(context.Context, string, string, string, []byte) error

func processRecoveryRequest(
	ctx context.Context,
	logger *slog.Logger,
	request *orderv1.RecoveryRequested,
	stateConsumer *kgo.Client,
	producer *kgo.Client,
	store recoverySnapshotStore,
	snapshotTopic string,
	stateTopic string,
	stateGroup string,
) error {
	return processRecoveryRequestWithDeps(
		ctx, logger, request, stateConsumer, store, snapshotTopic,
		stateTopic, stateGroup, WaitForOrderStateCaughtUp,
		func(ctx context.Context, topic, requestID, messageType string, message []byte) error {
			return publishRecoveryMessage(ctx, producer, topic, requestID, messageType, message)
		},
	)
}

func processRecoveryRequestWithDeps(
	ctx context.Context,
	logger *slog.Logger,
	request *orderv1.RecoveryRequested,
	stateConsumer *kgo.Client,
	store recoverySnapshotStore,
	snapshotTopic string,
	stateTopic string,
	stateGroup string,
	readinessCheck recoveryReadinessCheck,
	publisher recoveryMessagePublisher,
) error {
	requestID := request.GetRequestId()

	unavailable := func(reason orderv1.RecoveryUnavailableReason, detail string, cause error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		logger.Warn("recovery unavailable", "request_id", requestID, "error", cause)
		return publishRecoveryProto(ctx, publisher, snapshotTopic, requestID, "recovery.unavailable", &orderv1.RecoveryUnavailable{
			RequestId: requestID, Reason: reason, Detail: detail,
		})
	}

	dbCtx, cancel := context.WithTimeout(ctx, dbTimeout)
	snapshot, err := store.CachedSnapshot(dbCtx, requestID)
	cancel()
	if err == nil && snapshot == nil {
		err = readinessCheck(ctx, stateConsumer, stateTopic, stateGroup, recoveryReadinessTimeout)
		if errors.Is(err, ErrOrderStateLag) {
			return unavailable(orderv1.RecoveryUnavailableReason_RECOVERY_UNAVAILABLE_REASON_UPDATES_LAG, "Order updates are behind", err)
		}
		if err != nil {
			return unavailable(orderv1.RecoveryUnavailableReason_RECOVERY_UNAVAILABLE_REASON_INTERNAL, "Cannot verify order update progress", err)
		}
		buildCtx, stop := context.WithTimeout(ctx, 30*time.Second)
		snapshot, err = store.Snapshot(buildCtx, requestID, stateTopic, func(index uint32, orders []postgres.RecoveryOrder) ([]byte, error) {
			return encodeRecoveryChunk(requestID, index, orders)
		})
		stop()
	}
	if err != nil {
		switch {
		case errors.Is(err, postgres.ErrRecoveryUnreconciledOrders), errors.Is(err, postgres.ErrRecoveryPendingDeadLetters):
			return unavailable(orderv1.RecoveryUnavailableReason_RECOVERY_UNAVAILABLE_REASON_UNRECONCILED_ORDERS, "Order updates require reconciliation", err)
		case errors.Is(err, postgres.ErrRecoveryEncoding):
			return unavailable(orderv1.RecoveryUnavailableReason_RECOVERY_UNAVAILABLE_REASON_INTERNAL, "Cannot encode recovery orders", err)
		default:
			return unavailable(orderv1.RecoveryUnavailableReason_RECOVERY_UNAVAILABLE_REASON_DATABASE_UNAVAILABLE, "Recovery storage unavailable", err)
		}
	}

	// No database transaction stays open while Kafka acknowledges a chunk.
	for index := uint32(0); index < snapshot.ChunkCount; index++ {
		readCtx, stop := context.WithTimeout(ctx, dbTimeout)
		payload, err := store.Chunk(readCtx, requestID, index)
		stop()
		if err != nil {
			return fmt.Errorf("read recovery chunk %d: %w", index, err)
		}
		if err = publisher(ctx, snapshotTopic, requestID, "recovery.snapshot_chunk", payload); err != nil {
			return fmt.Errorf("publish recovery chunk %d: %w", index, err)
		}
	}
	complete := &orderv1.RecoverySnapshotComplete{
		RequestId: requestID, ChunkCount: snapshot.ChunkCount, OrderCount: snapshot.OrderCount, SnapshotAt: timestamppb.New(snapshot.At),
	}
	if err = publishRecoveryProto(ctx, publisher, snapshotTopic, requestID, "recovery.snapshot_complete", complete); err != nil {
		return fmt.Errorf("publish recovery completion: %w", err)
	}
	logger.Info("published recovery snapshot", "request_id", requestID, "order_count", snapshot.OrderCount, "chunk_count", snapshot.ChunkCount)
	return nil
}

func encodeRecoveryChunk(id string, index uint32, orders []postgres.RecoveryOrder) ([]byte, error) {
	chunk := &orderv1.RecoverySnapshotChunk{RequestId: id, ChunkIndex: index, Orders: make([]*orderv1.RecoveredOrder, 0, len(orders))}
	for _, order := range orders {
		recovered, err := orderkafka.ToRecoveredOrder(order)
		if err != nil {
			return nil, err
		}
		chunk.Orders = append(chunk.Orders, recovered)
	}
	return proto.Marshal(chunk)
}

func publishRecoveryProto(ctx context.Context, publisher recoveryMessagePublisher, topic, id, kind string, message proto.Message) error {
	payload, err := proto.Marshal(message)
	if err != nil {
		return err
	}
	return publisher(ctx, topic, id, kind, payload)
}

func publishRecoveryMessage(ctx context.Context, producer *kgo.Client, topic, id, kind string, payload []byte) error {
	return producer.ProduceSync(ctx, recoveryRecord(topic, id, kind, payload)).FirstErr()
}

// recoveryRecord constructs a Kafka record independently of broker delivery.
func recoveryRecord(topic, requestID, messageType string, payload []byte) *kgo.Record {
	return &kgo.Record{
		Topic: topic,
		Key:   []byte(requestID),
		Value: payload,
		Headers: []kgo.RecordHeader{
			{Key: "x-message-type", Value: []byte(messageType)},
		},
	}
}
