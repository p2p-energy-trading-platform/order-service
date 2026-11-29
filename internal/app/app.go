package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	authv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/auth/v1"
	iotv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/iot/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"order-service/internal/config"
	orderkafka "order-service/internal/messaging/kafka"
	"order-service/internal/provider/auth"
	"order-service/internal/provider/iot"
	"order-service/internal/service"
	"order-service/internal/store/postgres"
	transportgrpc "order-service/internal/transport/grpc"
	grpcservices "order-service/internal/transport/grpc/services"
)

type App struct {
	cfg          *config.Config
	logger       *slog.Logger
	dbPool       *pgxpool.Pool
	kafkaClients *orderkafka.Clients
	grpcServer   *transportgrpc.Server
	healthServer *http.Server
	authConn     *grpc.ClientConn
	iotConn      *grpc.ClientConn
	orders       *postgres.OrderRepository
	stopLedger   context.CancelFunc
	ledgerDone   chan struct{}
}

func New(cfg *config.Config, logger *slog.Logger, dbPool *pgxpool.Pool, kafkaClients *orderkafka.Clients) (*App, error) {
	authConn, err := grpc.NewClient(cfg.AuthGRPCTarget, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("initialize Auth client: %w", err)
	}
	iotConn, err := grpc.NewClient(cfg.IoTGRPCTarget, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		_ = authConn.Close()
		return nil, fmt.Errorf("initialize IoT client: %w", err)
	}
	orders := postgres.NewOrderRepository(dbPool, orderkafka.AcceptedEventEncoder{}, cfg.Kafka.OrderAcceptedTopic)
	createOrder := service.NewCreateOrderUseCase(
		auth.New(authv1.NewAuthServiceClient(authConn)),
		iot.New(iotv1.NewIotServiceClient(iotConn)),
		orders,
	)
	grpcServer := transportgrpc.New(cfg.GRPCAddress, logger, transportgrpc.Services{
		Order: grpcservices.NewOrderHandler(createOrder, service.NewOrderQueries(orders)),
	})

	// Setup basic HTTP health check server
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	})

	healthServer := &http.Server{
		Addr:    cfg.HealthAddress,
		Handler: mux,
	}

	return &App{
		cfg:          cfg,
		logger:       logger,
		dbPool:       dbPool,
		kafkaClients: kafkaClients,
		grpcServer:   grpcServer,
		healthServer: healthServer,
		authConn:     authConn,
		iotConn:      iotConn,
		orders:       orders,
	}, nil
}

func (a *App) Start(ctx context.Context) error {
	// Start gRPC listener
	grpcLis, err := a.grpcServer.Listen()
	if err != nil {
		return err
	}

	go func() {
		if err := a.grpcServer.Serve(grpcLis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			a.logger.Error("gRPC server stopped with error", "error", err)
		}
	}()
	a.grpcServer.SetReady(true)

	ledgerCtx, cancel := context.WithCancel(context.Background())
	a.stopLedger = cancel
	a.ledgerDone = make(chan struct{})
	go func() {
		defer close(a.ledgerDone)
		monitorLedger(ledgerCtx, a.logger, a.orders)
	}()

	// Start Health Check server
	go func() {
		a.logger.Info("Starting health check server", "addr", a.cfg.HealthAddress)
		if err := a.healthServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			a.logger.Error("Health server stopped with error", "error", err)
		}
	}()

	return nil
}

func (a *App) Stop(ctx context.Context) {
	a.logger.Info("Shutting down application servers...")
	if a.stopLedger != nil {
		a.stopLedger()
	}

	// Graceful stop for gRPC
	a.grpcServer.SetReady(false)
	a.grpcServer.Stop()
	if err := errors.Join(a.authConn.Close(), a.iotConn.Close()); err != nil {
		a.logger.Error("Error closing upstream gRPC clients", "error", err)
	}

	// Shutdown health check server
	if err := a.healthServer.Shutdown(ctx); err != nil {
		a.logger.Error("Error shutting down health server", "error", err)
	}

	// Kafka clients close before PostgreSQL
	if err := a.kafkaClients.Close(ctx); err != nil {
		a.logger.Error("Error shutting down Kafka clients", "error", err)
	}

	if a.ledgerDone != nil {
		select {
		case <-a.ledgerDone:
		case <-ctx.Done():
		}
	}

	// Close Postgres pool
	a.dbPool.Close()

	a.logger.Info("Application shutdown complete")
}
