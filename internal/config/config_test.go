package config

import (
	"strings"
	"testing"
)

func TestSplitListTrimsAndDropsEmptyBrokers(t *testing.T) {
	got := splitList(" broker-1:9092, ,broker-2:9092 ")
	if len(got) != 2 || got[0] != "broker-1:9092" || got[1] != "broker-2:9092" {
		t.Fatalf("splitList returned %#v", got)
	}
}

func TestValidateRejectsKafkaWithoutTLSInProduction(t *testing.T) {
	for _, mechanism := range []string{"", "SCRAM-SHA-512"} {
		cfg := validConfig()
		cfg.ServiceEnv = "production"
		if mechanism != "" {
			cfg.Kafka.SASLMechanism = mechanism
			cfg.Kafka.SASLUser = "order-service"
			cfg.Kafka.SASLPassword = "secret"
		}
		if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "production requires Kafka TLS") {
			t.Fatalf("Validate() with SASL %q error = %v", mechanism, err)
		}
	}
}

func TestValidateAcceptsSupportedKafkaSecurity(t *testing.T) {
	tests := []struct {
		name string
		set  func(*Config)
	}{
		{
			name: "TLS",
			set:  func(c *Config) { c.Kafka.TLS = true },
		},
		{
			name: "TLS with SCRAM",
			set: func(c *Config) {
				c.Kafka.TLS = true
				c.Kafka.SASLMechanism = "SCRAM-SHA-512"
				c.Kafka.SASLUser = "order-service"
				c.Kafka.SASLPassword = "secret"
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			cfg.ServiceEnv = "production"
			tt.set(cfg)
			if err := cfg.Validate(); err != nil {
				t.Fatalf("Validate() error = %v", err)
			}
		})
	}
}

func validConfig() *Config {
	return &Config{
		ServiceName:       "order-service",
		ServiceEnv:        "development",
		LogLevel:          "info",
		PostgresURL:       "postgres://localhost/order_service",
		RedisAddress:      "localhost:6379",
		GRPCAddress:       ":50051",
		HealthAddress:     ":8080",
		AuthGRPCTarget:    "auth-service:50051",
		BillingGRPCTarget: "billing-wallet-service:50051",
		IoTGRPCTarget:     "iot-ingestion-dispatch:50051",
		Kafka: KafkaConfig{
			Brokers:               []string{"localhost:9092"},
			ClientID:              "order-service",
			OrderAcceptedTopic:    "order.accepted",
			CancelRequestedTopic:  "order.cancel_requested",
			OrderStateTopic:       "order.state",
			TradeExecutedTopic:    "trade.executed",
			StateConsumerGroup:    "order-service-updates",
			RecoveryRequestTopic:  "order.recovery.requests",
			RecoverySnapshotTopic: "order.recovery.snapshots",
			RecoveryConsumerGroup: "order-service-recovery",
		},
	}
}
