package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
	authv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/auth/v1"
	billingv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/billing/v1"
	iotv1 "github.com/p2p-energy-trading-platform/go-sdk/v2/gen/gridx/iot/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"order-service/internal/config"
	orderkafka "order-service/internal/messaging/kafka"
	"order-service/internal/observability"
	"order-service/internal/provider/auth"
	"order-service/internal/provider/billing"
	"order-service/internal/provider/iot"
	"order-service/internal/service"
	"order-service/internal/store/postgres"
	transportgrpc "order-service/internal/transport/grpc"
	grpcservices "order-service/internal/transport/grpc/services"
	"order-service/internal/worker"
)

type App struct {
	cfg            *config.Config
	logger         *slog.Logger
	dbPool         *pgxpool.Pool
	kafkaClients   *orderkafka.Clients
	grpcServer     *transportgrpc.Server
	healthServer   *http.Server
	metrics        *observability.Metrics
	metricsServer  *observability.MetricsServer
	authConn       *grpc.ClientConn
	iotConn        *grpc.ClientConn
	billingConn    *grpc.ClientConn
	orders         *postgres.OrderRepository
	outbox         *postgres.OutboxRepository
	recoveryOrders *postgres.RecoveryRepository
	stopWorkers    context.CancelFunc
	workersDone    chan struct{}
}

func New(cfg *config.Config, logger *slog.Logger, dbPool *pgxpool.Pool, kafkaClients *orderkafka.Clients) (*App, error) {
	metrics := observability.NewMetrics()
	authConn, err := grpc.NewClient(cfg.AuthGRPCTarget, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(transportgrpc.UnaryClientTracing(), transportgrpc.AuthClientMetrics(metrics)))
	if err != nil {
		return nil, fmt.Errorf("initialize Auth client: %w", err)
	}
	iotConn, err := grpc.NewClient(cfg.IoTGRPCTarget, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(transportgrpc.UnaryClientTracing(), transportgrpc.IoTClientMetrics(metrics)))
	if err != nil {
		_ = authConn.Close()
		return nil, fmt.Errorf("initialize IoT client: %w", err)
	}
	billingConn, err := grpc.NewClient(cfg.BillingGRPCTarget, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		_ = authConn.Close()
		_ = iotConn.Close()
		return nil, fmt.Errorf("initialize Billing client: %w", err)
	}
	buyerCredits := billing.New(billingv1.NewOrderBillingServiceClient(billingConn))
	orders := postgres.NewOrderRepository(dbPool, orderkafka.OrderCommandEncoder{}, cfg.Kafka.OrderAcceptedTopic, cfg.Kafka.CancelRequestedTopic, buyerCredits)
	recoveryOrders := postgres.NewRecoveryRepository(dbPool)
	createOrder := service.NewCreateOrderUseCase(
		auth.New(authv1.NewAuthServiceClient(authConn)),
		iot.New(iotv1.NewIotServiceClient(iotConn)),
		orders,
	)
	grpcServer := transportgrpc.New(cfg.GRPCAddress, logger, transportgrpc.Services{
		Order: grpcservices.NewOrderHandler(createOrder, service.NewOrderQueries(orders), service.NewCancelOrderUseCase(orders)),
	}, transportgrpc.UnaryServerTracing(), transportgrpc.UnaryServerMetrics(metrics))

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
		cfg:            cfg,
		logger:         logger,
		dbPool:         dbPool,
		kafkaClients:   kafkaClients,
		grpcServer:     grpcServer,
		healthServer:   healthServer,
		metrics:        metrics,
		metricsServer:  observability.NewMetricsServer(cfg.MetricsAddress, metrics.Handler()),
		authConn:       authConn,
		iotConn:        iotConn,
		billingConn:    billingConn,
		orders:         orders,
		outbox:         postgres.NewOutboxRepository(dbPool),
		recoveryOrders: recoveryOrders,
	}, nil
}

func (a *App) Start(ctx context.Context) error {
	// Start gRPC listener
	grpcLis, err := a.grpcServer.Listen()
	if err != nil {
		return err
	}

	metricsLis, err := a.metricsServer.Listen()
	if err != nil {
		_ = grpcLis.Close()
		return err
	}
	go func() {
		a.logger.Info("Starting metrics server", "addr", a.cfg.MetricsAddress)
		if err := a.metricsServer.Serve(metricsLis); err != nil {
			a.logger.Error("Metrics server stopped with error", "error", err)
		}
	}()

	go func() {
		if err := a.grpcServer.Serve(grpcLis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			a.logger.Error("gRPC server stopped with error", "error", err)
		}
	}()
	a.grpcServer.SetReady(true)

	workerCtx, cancel := context.WithCancel(context.Background())
	a.stopWorkers = cancel
	a.workersDone = make(chan struct{})
	var workers sync.WaitGroup
	workers.Go(func() { monitorLedger(workerCtx, a.logger, a.orders, a.metrics) })
	workers.Go(func() { worker.RelayOutbox(workerCtx, a.logger, a.outbox, a.kafkaClients.Producer) })
	workers.Go(func() {
		worker.ConsumeEngineEvents(workerCtx, a.logger, worker.NewObservedStore(a.orders, a.metrics), a.kafkaClients.StateConsumer, a.cfg.Kafka.TradeExecutedTopic)
	})
	workers.Go(func() { worker.ProcessBilling(workerCtx, a.logger, a.orders) })
	workers.Go(func() {
		worker.ConsumeRecoveryRequests(
			workerCtx,
			a.logger,
			a.kafkaClients.RecoveryConsumer,
			a.kafkaClients.StateConsumer,
			a.kafkaClients.Producer,
			a.recoveryOrders,
			a.cfg.Kafka.RecoverySnapshotTopic,
			a.cfg.Kafka.OrderStateTopic,
			a.cfg.Kafka.StateConsumerGroup,
		)
	})
	workers.Go(func() { worker.MaintainKafkaState(workerCtx, a.logger, a.orders, a.outbox, a.recoveryOrders) })
	workers.Go(func() { worker.SampleMetrics(workerCtx, a.logger, a.orders, a.metrics) })
	go func() {
		workers.Wait()
		close(a.workersDone)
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
	if a.stopWorkers != nil {
		a.stopWorkers()
	}

	// Graceful stop for gRPC
	a.grpcServer.SetReady(false)
	a.grpcServer.Stop()

	// Shutdown health check server
	if err := a.healthServer.Shutdown(ctx); err != nil {
		a.logger.Error("Error shutting down health server", "error", err)
	}

	if err := a.metricsServer.Shutdown(ctx); err != nil {
		a.logger.Error("Error shutting down metrics server", "error", err)
	}

	if a.workersDone != nil {
		select {
		case <-a.workersDone:
		case <-ctx.Done():
		}
	}

	if err := a.authConn.Close(); err != nil {
		a.logger.Error("Error closing Auth gRPC client", "error", err)
	}

	if err := a.iotConn.Close(); err != nil {
		a.logger.Error("Error closing IoT gRPC client", "error", err)
	}

	if err := a.billingConn.Close(); err != nil {
		a.logger.Error("Error closing Billing gRPC client", "error", err)
	}

	if err := a.kafkaClients.Close(ctx); err != nil {
		a.logger.Error("Error shutting down Kafka clients", "error", err)
	}

	// Close Postgres pool
	a.dbPool.Close()

	a.logger.Info("Application shutdown complete")
}
