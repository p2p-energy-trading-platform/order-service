package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/joho/godotenv"
)

type Config struct {
	ServiceName       string
	ServiceEnv        string
	LogLevel          string
	PostgresURL       string
	RedisAddress      string
	GRPCAddress       string
	HealthAddress     string
	MetricsAddress    string
	AuthGRPCTarget    string
	IoTGRPCTarget     string
	BillingGRPCTarget string
	Kafka             KafkaConfig
}

type KafkaConfig struct {
	Brokers               []string
	ClientID              string
	OrderAcceptedTopic    string
	CancelRequestedTopic  string
	OrderStateTopic       string
	TradeExecutedTopic    string
	StateConsumerGroup    string
	RecoveryRequestTopic  string
	RecoverySnapshotTopic string
	RecoveryConsumerGroup string
	TLS                   bool
	SASLMechanism         string
	SASLUser              string
	SASLPassword          string
}

func Load() (*Config, error) {

	// Load local .env if present
	_ = godotenv.Load()

	kafkaTLS, err := strconv.ParseBool(getEnv("KAFKA_TLS", "false"))
	if err != nil {
		return nil, fmt.Errorf("parse KAFKA_TLS: %w", err)
	}
	cfg := &Config{
		ServiceName:       getEnv("SERVICE_NAME", "order-service"),
		ServiceEnv:        getEnv("SERVICE_ENV", "development"),
		LogLevel:          getEnv("LOG_LEVEL", "info"),
		PostgresURL:       getEnv("POSTGRES_URL", ""),
		RedisAddress:      getEnv("REDIS_ADDRESS", "localhost:6379"),
		GRPCAddress:       getEnv("GRPC_ADDRESS", ":50051"),
		HealthAddress:     getEnv("HEALTH_ADDRESS", ":8080"),
		MetricsAddress:    getEnv("METRICS_ADDRESS", "127.0.0.1:9464"),
		AuthGRPCTarget:    strings.TrimSpace(getEnv("AUTH_SERVICE_GRPC_TARGET", "auth-service:50051")),
		IoTGRPCTarget:     strings.TrimSpace(getEnv("IOT_SERVICE_GRPC_TARGET", "iot-ingestion-dispatch:50051")),
		BillingGRPCTarget: strings.TrimSpace(getEnv("BILLING_SERVICE_GRPC_TARGET", "billing-wallet-service:50051")),
		Kafka: KafkaConfig{
			Brokers:               splitList(getEnv("KAFKA_BROKER", "localhost:9092")),
			ClientID:              getEnv("KAFKA_CLIENT_ID", "order-service"),
			OrderAcceptedTopic:    getEnv("KAFKA_ORDER_ACCEPTED_TOPIC", "order.accepted"),
			CancelRequestedTopic:  getEnv("KAFKA_CANCEL_REQUESTED_TOPIC", "order.cancel_requested"),
			OrderStateTopic:       getEnv("KAFKA_ORDER_STATE_TOPIC", "order.state"),
			TradeExecutedTopic:    getEnv("KAFKA_TRADE_EXECUTED_TOPIC", "trade.executed"),
			StateConsumerGroup:    getEnv("KAFKA_STATE_CONSUMER_GROUP", "order-service-updates"),
			RecoveryRequestTopic:  getEnv("KAFKA_RECOVERY_REQUEST_TOPIC", "order.recovery.requests"),
			RecoverySnapshotTopic: getEnv("KAFKA_RECOVERY_SNAPSHOT_TOPIC", "order.recovery.snapshots"),
			RecoveryConsumerGroup: getEnv("KAFKA_RECOVERY_CONSUMER_GROUP", "order-service-recovery"),
			TLS:                   kafkaTLS,
			SASLMechanism:         strings.ToUpper(strings.TrimSpace(os.Getenv("KAFKA_SASL_MECHANISM"))),
			SASLUser:              os.Getenv("KAFKA_SASL_USER"),
			SASLPassword:          os.Getenv("KAFKA_SASL_PASSWORD"),
		},
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("Validate config: %w", err)
	}

	return cfg, nil
}

func splitList(value string) []string {
	var values []string
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			values = append(values, item)
		}
	}
	return values
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}
