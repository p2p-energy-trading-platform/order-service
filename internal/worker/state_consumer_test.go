package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	orderv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/order/v1"
	tradev1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/trade/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"order-service/internal/domain"
	"order-service/internal/store/postgres"
)

type stateStoreStub struct {
	trade      func(domain.TradeExecution) error
	apply      func(domain.EngineOrderUpdate) error
	deadLetter func(string) error
}

func (s stateStoreStub) RecordTrade(_ context.Context, trade domain.TradeExecution, _ postgres.UpdateRecord) (string, error) {
	return "", s.trade(trade)
}

func (s stateStoreStub) ApplyEngineUpdate(_ context.Context, update domain.EngineOrderUpdate, _ postgres.UpdateRecord) (string, error) {
	return "", s.apply(update)
}

func (s stateStoreStub) DeadLetterUpdate(_ context.Context, _ postgres.UpdateRecord, _, stage string, _ error) error {
	return s.deadLetter(stage)
}

type stateOffsetsStub struct {
	commit func(*kgo.Record) error
	rewind map[string]map[int32]kgo.EpochOffset
}

func (s *stateOffsetsStub) SetOffsets(offsets map[string]map[int32]kgo.EpochOffset) {
	s.rewind = offsets
}

func (s *stateOffsetsStub) CommitRecords(_ context.Context, records ...*kgo.Record) error {
	return s.commit(records[0])
}

func TestConsumeUpdateRewindsOnDatabaseFailure(t *testing.T) {
	eventID := uuid.New()
	payload, err := proto.Marshal(&orderv1.OrderUpdated{
		EventId: eventID.String(), UserId: uuid.NewString(), OrderId: uuid.NewString(),
		Status: orderv1.OrderStatus_ORDER_STATUS_NEW, EventType: orderv1.OrderUpdateType_ORDER_UPDATE_TYPE_UPDATED,
		OrderSeq: 1, RemainingQuantity: 1000, UpdatedAt: timestamppb.Now(),
	})
	if err != nil {
		t.Fatal(err)
	}
	rec := &kgo.Record{Topic: "order.state", Partition: 3, Offset: 42, LeaderEpoch: 5, Value: payload}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	databaseAvailable := false
	durable := false
	store := stateStoreStub{apply: func(update domain.EngineOrderUpdate) error {
		if update.EventID != eventID || update.Status != domain.StatusOpen || update.Sequence != 1 {
			t.Fatalf("decoded update = %+v", update)
		}
		if !databaseAvailable {
			return errors.New("database unavailable")
		}
		durable = true
		return nil
	}}
	commits := 0
	offsets := &stateOffsetsStub{commit: func(got *kgo.Record) error {
		if !durable || got != rec {
			t.Fatal("offset commit did not follow persistence")
		}
		commits++
		return nil
	}}
	if consumeUpdate(t.Context(), logger, store, offsets, rec, "trade.executed") || commits != 0 ||
		offsets.rewind[rec.Topic][rec.Partition] != (kgo.EpochOffset{Epoch: 5, Offset: 42}) {
		t.Fatal("failed record must be rewound without committing")
	}
	databaseAvailable = true
	if !consumeUpdate(t.Context(), logger, store, offsets, rec, "trade.executed") || commits != 1 {
		t.Fatal("durably handled record must be committed")
	}
}

func TestConsumeUpdateDeadLettersMalformedPayloadBeforeCommit(t *testing.T) {
	rec := &kgo.Record{Topic: "order.state", Value: []byte{0xff}}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	written := false
	store := stateStoreStub{deadLetter: func(stage string) error {
		if stage != "DECODE" {
			t.Fatalf("stage = %s", stage)
		}
		written = true
		return nil
	}}
	committed := false
	offsets := &stateOffsetsStub{commit: func(*kgo.Record) error {
		if !written {
			t.Fatal("offset committed before dead letter")
		}
		committed = true
		return nil
	}}
	if !consumeUpdate(t.Context(), logger, store, offsets, rec, "trade.executed") || !committed {
		t.Fatal("dead-lettered record must be committed")
	}
}

func TestConsumeTradePersistsExecutionBeforeCommit(t *testing.T) {
	tradeID := uuid.New()
	msg := &tradev1.TradeExecuted{
		EventId: uuid.NewString(), TradeId: tradeID.String(), BuyOrderId: uuid.NewString(), SellOrderId: uuid.NewString(),
		BuyerUserId: uuid.NewString(), SellerUserId: uuid.NewString(), BuyerGridId: "grid01", SellerGridId: "grid02",
		Quantity: 2000, ExecutionPrice: 4600, GridFeePerKwh: 400, ExecutedAt: timestamppb.Now(),
	}
	payload, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	rec := &kgo.Record{Topic: "trades", Value: payload}
	var saved domain.TradeExecution
	store := stateStoreStub{trade: func(trade domain.TradeExecution) error { saved = trade; return nil }}
	committed := false
	offsets := &stateOffsetsStub{commit: func(*kgo.Record) error {
		if saved.ID != tradeID || saved.QuantityWH != 2000 || saved.PricePerKwh != 4600 || saved.GridFeePerKwh != 400 ||
			!saved.ExecutedAt.Equal(msg.GetExecutedAt().AsTime()) {
			t.Fatalf("persisted trade = %+v", saved)
		}
		committed = true
		return nil
	}}
	if !consumeUpdate(t.Context(), slog.Default(), store, offsets, rec, "trades") || !committed {
		t.Fatal("trade offset not committed")
	}
}
