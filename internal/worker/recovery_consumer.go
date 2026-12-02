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
	recoveryChunkSize        = 500
)

type recoverySnapshotStore interface {
	Snapshot(context.Context) ([]postgres.RecoveryOrder, error)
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
			return
		}

		for _, fetchErr := range fetches.Errors() {
			logger.Warn(
				"fetch recovery request",
				"topic", fetchErr.Topic,
				"partition", fetchErr.Partition,
				"error", fetchErr.Err,
			)
		}

		records := fetches.Records()
		if len(records) == 0 {
			if len(fetches.Errors()) > 0 && !wait(ctx, time.Second) {
				return
			}
			continue
		}

		record := records[0]

		var request orderv1.RecoveryRequested
		if err := proto.Unmarshal(record.Value, &request); err != nil {
			logger.Error(
				"decode recovery request; skipping malformed record",
				"topic", record.Topic,
				"partition", record.Partition,
				"offset", record.Offset,
				"error", err,
			)
			commitRecoveryRequest(ctx, logger, consumer, record)
			continue
		}

		if request.GetRequestId() == "" {
			logger.Error(
				"recovery request has an empty request_id; skipping",
				"partition", record.Partition,
				"offset", record.Offset,
			)
			commitRecoveryRequest(ctx, logger, consumer, record)
			continue
		}

		if !lastStarted.IsZero() {
			remaining := recoveryRequestInterval - time.Since(lastStarted)
			if remaining > 0 && !wait(ctx, remaining) {
				return
			}
		}
		if ctx.Err() != nil {
			return
		}

		lastStarted = time.Now()

		err := processRecoveryRequest(
			ctx,
			logger,
			&request,
			stateConsumer,
			producer,
			store,
			snapshotTopic,
			stateTopic,
			stateGroup,
		)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			logger.Error(
				"process recovery request; request will be retried",
				"request_id", request.GetRequestId(),
				"error", err,
			)
			if !wait(ctx, time.Second) {
				return
			}
			continue
		}

		commitRecoveryRequest(ctx, logger, consumer, record)
	}
}

type recoveryReadinessCheck func(context.Context, *kgo.Client, string, string, time.Duration) error
type recoveryMessagePublisher func(context.Context, string, string, string, proto.Message) error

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
		func(ctx context.Context, topic, requestID, messageType string, message proto.Message) error {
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

	readinessErr := readinessCheck(
		ctx,
		stateConsumer,
		stateTopic,
		stateGroup,
		recoveryReadinessTimeout,
	)
	if readinessErr != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		reason := orderv1.RecoveryUnavailableReason_RECOVERY_UNAVAILABLE_REASON_INTERNAL
		if errors.Is(readinessErr, ErrOrderStateLag) {
			reason = orderv1.RecoveryUnavailableReason_RECOVERY_UNAVAILABLE_REASON_UPDATES_LAG
		}

		if err := publishRecoveryUnavailableWith(
			ctx, publisher, snapshotTopic, requestID, reason, readinessErr.Error(),
		); err != nil {
			return fmt.Errorf("publish recovery readiness failure: %w", err)
		}
		return nil
	}

	dbCtx, cancel := context.WithTimeout(ctx, dbTimeout)
	orders, snapshotErr := store.Snapshot(dbCtx)
	cancel()

	if snapshotErr != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		reason := orderv1.RecoveryUnavailableReason_RECOVERY_UNAVAILABLE_REASON_DATABASE_UNAVAILABLE
		if errors.Is(snapshotErr, postgres.ErrRecoveryUnreconciledOrders) ||
			errors.Is(snapshotErr, postgres.ErrRecoveryPendingDeadLetters) {
			reason = orderv1.RecoveryUnavailableReason_RECOVERY_UNAVAILABLE_REASON_UNRECONCILED_ORDERS
		}

		if err := publishRecoveryUnavailableWith(
			ctx, publisher, snapshotTopic, requestID, reason, snapshotErr.Error(),
		); err != nil {
			return fmt.Errorf("publish recovery snapshot failure: %w", err)
		}
		return nil
	}

	recoveredOrders := make([]*orderv1.RecoveredOrder, 0, len(orders))
	for _, order := range orders {
		recovered, err := orderkafka.ToRecoveredOrder(order)
		if err != nil {
			if publishErr := publishRecoveryUnavailableWith(
				ctx,
				publisher,
				snapshotTopic,
				requestID,
				orderv1.RecoveryUnavailableReason_RECOVERY_UNAVAILABLE_REASON_INTERNAL,
				err.Error(),
			); publishErr != nil {
				return fmt.Errorf("publish invalid snapshot response: %w", publishErr)
			}
			return nil
		}
		recoveredOrders = append(recoveredOrders, recovered)
	}

	chunks := buildRecoveryChunks(requestID, recoveredOrders)
	for _, chunk := range chunks {
		if err := publisher(
			ctx, snapshotTopic, requestID, "recovery.snapshot_chunk", chunk,
		); err != nil {
			return fmt.Errorf("publish recovery chunk %d: %w", chunk.GetChunkIndex(), err)
		}
	}

	complete := &orderv1.RecoverySnapshotComplete{
		RequestId:  requestID,
		ChunkCount: uint32(len(chunks)),
		OrderCount: uint64(len(recoveredOrders)),
		SnapshotAt: timestamppb.Now(),
	}
	if err := publisher(
		ctx, snapshotTopic, requestID, "recovery.snapshot_complete", complete,
	); err != nil {
		return fmt.Errorf("publish recovery completion: %w", err)
	}

	logger.Info(
		"published recovery snapshot",
		"request_id", requestID,
		"order_count", len(recoveredOrders),
		"chunk_count", len(chunks),
	)

	return nil
}

func publishRecoveryUnavailableWith(
	ctx context.Context,
	publisher recoveryMessagePublisher,
	topic string,
	requestID string,
	reason orderv1.RecoveryUnavailableReason,
	detail string,
) error {
	message := &orderv1.RecoveryUnavailable{
		RequestId: requestID,
		Reason:    reason,
		Detail:    detail,
	}
	return publisher(ctx, topic, requestID, "recovery.unavailable", message)
}

func publishRecoveryMessage(
	ctx context.Context,
	producer *kgo.Client,
	topic string,
	requestID string,
	messageType string,
	message proto.Message,
) error {
	payload, err := proto.Marshal(message)
	if err != nil {
		return fmt.Errorf("marshal %s: %w", messageType, err)
	}

	record := recoveryRecord(topic, requestID, messageType, payload)

	results := producer.ProduceSync(ctx, record)
	if len(results) != 1 {
		return fmt.Errorf("publish %s returned %d results, expected 1", messageType, len(results))
	}
	if results[0].Err != nil {
		return fmt.Errorf("publish %s: %w", messageType, results[0].Err)
	}
	return nil
}

func commitRecoveryRequest(
	ctx context.Context,
	logger *slog.Logger,
	consumer *kgo.Client,
	record *kgo.Record,
) {
	commitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if err := consumer.CommitRecords(commitCtx, record); err != nil {
		logger.Warn(
			"commit recovery request offset",
			"partition", record.Partition,
			"offset", record.Offset,
			"error", err,
		)
	}
}

// buildRecoveryChunks splits a snapshot into ordered chunks of at most 500 orders.
func buildRecoveryChunks(requestID string, orders []*orderv1.RecoveredOrder) []*orderv1.RecoverySnapshotChunk {
	chunks := make([]*orderv1.RecoverySnapshotChunk, 0, (len(orders)+recoveryChunkSize-1)/recoveryChunkSize)
	for start := 0; start < len(orders); start += recoveryChunkSize {
		end := min(start+recoveryChunkSize, len(orders))
		chunks = append(chunks, &orderv1.RecoverySnapshotChunk{
			RequestId:  requestID,
			ChunkIndex: uint32(len(chunks)),
			Orders:     orders[start:end],
		})
	}
	return chunks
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
