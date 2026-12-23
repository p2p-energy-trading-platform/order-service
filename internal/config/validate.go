package config

import (
	"fmt"
	"strings"
)

func (c *Config) Validate() error {
	if strings.TrimSpace(c.AuthGRPCTarget) == "" || strings.TrimSpace(c.IoTGRPCTarget) == "" {
		return fmt.Errorf("AUTH_SERVICE_GRPC_TARGET and IOT_SERVICE_GRPC_TARGET are required")
	}
	if c.ServiceName == "" {
		return fmt.Errorf("SERVICE_NAME cannot be empty")
	}

	if c.ServiceEnv == "" {
		return fmt.Errorf("SERVICE_ENV cannot be empty")
	}
	if strings.TrimSpace(c.BillingGRPCTarget) == "" {
		return fmt.Errorf("BILLING_SERVICE_GRPC_TARGET is required")
	}
	if c.Kafka.OrderStateTopic == c.Kafka.TradeExecutedTopic {
		return fmt.Errorf("order state and trade execution topics must differ")
	}

	// Validate log level
	validLogLevels := map[string]bool{
		"debug": true,
		"info":  true,
		"warn":  true,
		"error": true,
	}

	if !validLogLevels[strings.ToLower(c.LogLevel)] {
		return fmt.Errorf("invalid LOG_LEVEL: %q (must be debug, info, warn, or error)", c.LogLevel)
	}

	if c.PostgresURL == "" {
		return fmt.Errorf("POSTGRES_URL is required")
	}

	if c.RedisAddress == "" {
		return fmt.Errorf("REDIS_ADDRESS is required")
	}

	if c.GRPCAddress == "" {
		return fmt.Errorf("GRPC_ADDRESS is required")
	}

	if c.HealthAddress == "" {
		return fmt.Errorf("HEALTH_ADDRESS is required")
	}

	if len(c.Kafka.Brokers) == 0 {
		return fmt.Errorf("KAFKA_BROKER must contain at least one broker")
	}

	kafkaValues := map[string]string{
		"KAFKA_CLIENT_ID":               c.Kafka.ClientID,
		"KAFKA_ORDER_ACCEPTED_TOPIC":    c.Kafka.OrderAcceptedTopic,
		"KAFKA_CANCEL_REQUESTED_TOPIC":  c.Kafka.CancelRequestedTopic,
		"KAFKA_ORDER_STATE_TOPIC":       c.Kafka.OrderStateTopic,
		"KAFKA_TRADE_EXECUTED_TOPIC":    c.Kafka.TradeExecutedTopic,
		"KAFKA_STATE_CONSUMER_GROUP":    c.Kafka.StateConsumerGroup,
		"KAFKA_RECOVERY_REQUEST_TOPIC":  c.Kafka.RecoveryRequestTopic,
		"KAFKA_RECOVERY_SNAPSHOT_TOPIC": c.Kafka.RecoverySnapshotTopic,
		"KAFKA_RECOVERY_CONSUMER_GROUP": c.Kafka.RecoveryConsumerGroup,
	}
	for name, value := range kafkaValues {
		if strings.TrimSpace(value) == "" {
			return fmt.Errorf("%s cannot be empty", name)
		}
	}

	switch c.Kafka.SASLMechanism {
	case "", "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512":
	default:
		return fmt.Errorf("invalid KAFKA_SASL_MECHANISM: %q", c.Kafka.SASLMechanism)
	}

	if (c.Kafka.SASLMechanism == "") != (c.Kafka.SASLUser == "") {
		return fmt.Errorf("KAFKA_SASL_MECHANISM and KAFKA_SASL_USER must be set together")
	}

	if c.Kafka.SASLMechanism != "" && c.Kafka.SASLPassword == "" {
		return fmt.Errorf("KAFKA_SASL_PASSWORD is required when SASL is enabled")
	}

	if isProduction(c.ServiceEnv) && !c.Kafka.TLS {
		return fmt.Errorf("production requires Kafka TLS")
	}

	return nil
}

func isProduction(environment string) bool {
	switch strings.ToLower(strings.TrimSpace(environment)) {
	case "production", "prod":
		return true
	default:
		return false
	}
}
