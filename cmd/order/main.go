package main

import (
	"context"
	"log"
	"order-service/internal/app"
	"order-service/internal/config"
	orderkafka "order-service/internal/messaging/kafka"
	"order-service/internal/observability"
	"order-service/internal/store/postgres"
	"os"
	"time"
)

func main() {
	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		// Fallback to basic logger if config fails
		log.Fatalf("Failed to load configuration: %v", err)
	}

	// Initialize structured logger
	logger := observability.SetupLogger(cfg.ServiceName, cfg.ServiceEnv, cfg.LogLevel)
	logger.Info("Initializing order service", "service", cfg.ServiceName, "env", cfg.ServiceEnv)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	shutdownTracing, err := observability.SetupTracing(ctx, cfg.ServiceName, cfg.ServiceEnv)
	if err != nil {
		logger.Error("Failed to initialize tracing", "error", err)
		os.Exit(1)
	}

	// Connect to PostgreSQL
	dbPool, err := postgres.NewPool(ctx, cfg.PostgresURL)
	if err != nil {
		logger.Error("Failed to connect to PostgreSQL", "error", err)
		os.Exit(1)
	}
	logger.Info("Successfully connected to PostgreSQL")

	kafkaClients, err := orderkafka.NewClients(cfg.Kafka)
	if err != nil {
		logger.Error("Failed to initialize Kafka clients", "error", err)
		dbPool.Close()
		os.Exit(1)
	}
	logger.Info("Initialized Kafka clients", "brokers", cfg.Kafka.Brokers)

	// Instantiate App
	application, err := app.New(cfg, logger, dbPool, kafkaClients)
	if err != nil {
		logger.Error("Failed to initialize application", "error", err)
		_ = kafkaClients.Close(ctx)
		dbPool.Close()
		os.Exit(1)
	}

	// Start servers
	if err := application.Start(ctx); err != nil {
		logger.Error("Failed to start application servers", "error", err)
		os.Exit(1)
	}

	// Block until signal and gracefully shut down
	app.WaitForShutdown(logger, func(shutdownCtx context.Context) {
		application.Stop(shutdownCtx)
		// Flush the remaining spans after all work has stopped.
		if err := shutdownTracing(shutdownCtx); err != nil {
			logger.Warn("Error shutting down tracing", "error", err)
		}
	})
}
