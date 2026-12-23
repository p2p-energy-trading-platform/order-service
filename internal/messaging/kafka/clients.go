package kafka

import (
	"context"
	"crypto/tls"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"order-service/internal/config"
)

// Clients contains the Kafka roles used by the order service. The state and
// recovery consumers are separate because Kafka consumer groups are configured
// per client.
type Clients struct {
	Producer         *kgo.Client
	StateConsumer    *kgo.Client
	RecoveryConsumer *kgo.Client
}

func NewClients(cfg config.KafkaConfig) (*Clients, error) {
	securityOpts, err := securityOptions(cfg)
	if err != nil {
		return nil, err
	}

	producerOpts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.ClientID + "-producer"),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(10 * time.Second),
		kgo.ProduceRequestTimeout(5 * time.Second),
	}
	producerOpts = append(producerOpts, securityOpts...)

	producer, err := kgo.NewClient(producerOpts...)
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}

	stateOpts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.ClientID + "-state-consumer"),
		kgo.ConsumerGroup(cfg.StateConsumerGroup),
		kgo.ConsumeTopics(cfg.OrderStateTopic, cfg.TradeExecutedTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		// Include commit/abort markers so the group can advance to the
		// stable offset even when the engine pauses for recovery.
		kgo.KeepControlRecords(),
	}
	stateOpts = append(stateOpts, securityOpts...)

	stateConsumer, err := kgo.NewClient(stateOpts...)
	if err != nil {
		producer.Close()
		return nil, fmt.Errorf("create Kafka state consumer: %w", err)
	}

	recoveryOpts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.ClientID + "-recovery-consumer"),
		kgo.ConsumerGroup(cfg.RecoveryConsumerGroup),
		kgo.ConsumeTopics(cfg.RecoveryRequestTopic),
		kgo.BlockRebalanceOnPoll(),
		kgo.RebalanceTimeout(150 * time.Second),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	}
	recoveryOpts = append(recoveryOpts, securityOpts...)

	recoveryConsumer, err := kgo.NewClient(recoveryOpts...)
	if err != nil {
		stateConsumer.Close()
		producer.Close()
		return nil, fmt.Errorf("create Kafka recovery consumer: %w", err)
	}

	return &Clients{
		Producer:         producer,
		StateConsumer:    stateConsumer,
		RecoveryConsumer: recoveryConsumer,
	}, nil
}

// Close flushes acknowledged producer records before releasing all clients.
// Consumer workers must be stopped before calling Close.
func (c *Clients) Close(ctx context.Context) error {
	if c == nil {
		return nil
	}

	var flushErr error
	if c.Producer != nil {
		if err := c.Producer.Flush(ctx); err != nil {
			flushErr = fmt.Errorf("flush Kafka producer: %w", err)
		}
	}
	if c.StateConsumer != nil {
		c.StateConsumer.CloseAllowingRebalance()
	}
	if c.RecoveryConsumer != nil {
		c.RecoveryConsumer.CloseAllowingRebalance()
	}
	if c.Producer != nil {
		c.Producer.Close()
	}
	return flushErr
}

func securityOptions(cfg config.KafkaConfig) ([]kgo.Opt, error) {
	var opts []kgo.Opt

	if cfg.TLS {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
	}

	switch cfg.SASLMechanism {
	case "":
	case "PLAIN":
		opts = append(opts, kgo.SASL(plain.Auth{User: cfg.SASLUser, Pass: cfg.SASLPassword}.AsMechanism()))
	case "SCRAM-SHA-256":
		opts = append(opts, kgo.SASL(scram.Auth{User: cfg.SASLUser, Pass: cfg.SASLPassword}.AsSha256Mechanism()))
	case "SCRAM-SHA-512":
		opts = append(opts, kgo.SASL(scram.Auth{User: cfg.SASLUser, Pass: cfg.SASLPassword}.AsSha512Mechanism()))
	default:
		return nil, fmt.Errorf("unsupported Kafka SASL mechanism %q", cfg.SASLMechanism)
	}

	return opts, nil
}
