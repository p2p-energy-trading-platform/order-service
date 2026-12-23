package kafka

import (
	"context"
	"testing"

	"order-service/internal/config"
)

func TestNewClientsDoesNotRequireBrokerConnectivity(t *testing.T) {
	clients, err := NewClients(testConfig())
	if err != nil {
		t.Fatalf("NewClients() error = %v", err)
	}

	if clients.Producer == nil || clients.StateConsumer == nil || clients.RecoveryConsumer == nil {
		t.Fatal("NewClients() returned a nil Kafka client")
	}

	if err := clients.Close(context.Background()); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
}

func TestNewClientsRejectsUnknownSASLMechanism(t *testing.T) {
	cfg := testConfig()
	cfg.SASLMechanism = "GSSAPI"

	if _, err := NewClients(cfg); err == nil {
		t.Fatal("NewClients() error = nil, want unsupported SASL error")
	}
}

func testConfig() config.KafkaConfig {
	return config.KafkaConfig{
		Brokers:               []string{"127.0.0.1:1"},
		ClientID:              "order-service-test",
		OrderAcceptedTopic:    "order.accepted",
		CancelRequestedTopic:  "order.cancel_requested",
		OrderStateTopic:       "order.state",
		TradeExecutedTopic:    "trade.executed",
		StateConsumerGroup:    "order-service-updates-test",
		RecoveryRequestTopic:  "order.recovery.requests",
		RecoverySnapshotTopic: "order.recovery.snapshots",
		RecoveryConsumerGroup: "order-service-recovery-test",
	}
}
