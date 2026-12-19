// Package container wires the service together: it is the only place that
// knows every concrete type and builds the dependency graph.
package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Zuneve/template/internal/config"
	"github.com/Zuneve/template/internal/consumer/tripcommands"
	"github.com/Zuneve/template/internal/gateway/push"
	"github.com/Zuneve/template/internal/gateway/pushgrpc"
	grpcserver "github.com/Zuneve/template/internal/grpc/server"
	creategrpc "github.com/Zuneve/template/internal/grpc/trip/create"
	finishgrpc "github.com/Zuneve/template/internal/grpc/trip/finish"
	getgrpc "github.com/Zuneve/template/internal/grpc/trip/get"
	listpositionsgrpc "github.com/Zuneve/template/internal/grpc/trip/listpositions"
	savepositiongrpc "github.com/Zuneve/template/internal/grpc/trip/saveposition"
	healthhandler "github.com/Zuneve/template/internal/http/health"
	"github.com/Zuneve/template/internal/http/server"
	createhandler "github.com/Zuneve/template/internal/http/trip/create"
	finishhandler "github.com/Zuneve/template/internal/http/trip/finish"
	gethandler "github.com/Zuneve/template/internal/http/trip/get"
	listpositionshandler "github.com/Zuneve/template/internal/http/trip/listpositions"
	savepositionhandler "github.com/Zuneve/template/internal/http/trip/saveposition"
	"github.com/Zuneve/template/internal/infra/kafka"
	"github.com/Zuneve/template/internal/infra/postgres"
	"github.com/Zuneve/template/internal/infra/postgres/transaction"
	"github.com/Zuneve/template/internal/infra/telemetry"
	"github.com/Zuneve/template/internal/producer/tripevents"
	commandrepo "github.com/Zuneve/template/internal/repository/command"
	idempotencyrepo "github.com/Zuneve/template/internal/repository/idempotency"
	triprepo "github.com/Zuneve/template/internal/repository/trip"
	createusecase "github.com/Zuneve/template/internal/usecase/trip/create"
	createfromcommandusecase "github.com/Zuneve/template/internal/usecase/trip/createfromcommand"
	finishusecase "github.com/Zuneve/template/internal/usecase/trip/finish"
	getusecase "github.com/Zuneve/template/internal/usecase/trip/get"
	listpositionsusecase "github.com/Zuneve/template/internal/usecase/trip/listpositions"
	savepositionusecase "github.com/Zuneve/template/internal/usecase/trip/saveposition"
	workerpositions "github.com/Zuneve/template/internal/worker/positions"
)

// pushGateway is what the container needs from either Push Service client:
// the worker pool uses RequestPosition, shutdown uses Close.
type pushGateway interface {
	RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error
	Close()
}

type Container struct {
	pool       *pgxpool.Pool
	pushClient pushGateway
	logger     *slog.Logger
	router     http.Handler
	grpc       *grpcserver.Server

	scanner *workerpositions.Scanner
	workers *workerpositions.Pool
	started bool

	producer *kafka.Producer
	lag      *kafka.LagReader
	consumer *kafka.Consumer

	stopConsumer context.CancelFunc
	consumerDone chan struct{}
}

// commandsConcurrency caps how many commands are handled at the same time.
// The topic has three partitions, so more would never be used.
const commandsConcurrency = 3

// New opens the database and builds the HTTP handler and the background
// components (they do not run until StartBackground). The caller owns the
// result and must Close it.
func New(ctx context.Context, cfg config.Config, logger *slog.Logger, tel *telemetry.Provider) (*Container, error) {
	metrics, err := telemetry.NewMetrics(tel.MeterProvider())
	if err != nil {
		return nil, fmt.Errorf("create metrics: %w", err)
	}

	pool, err := postgres.NewPool(ctx, cfg.Database, tel.TracerProvider(), tel.MeterProvider())
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}

	pushClient, err := newPushGateway(cfg.Push, metrics, tel)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("create push client: %w", err)
	}

	trips := triprepo.New(pool)
	idempotency := idempotencyrepo.New(pool)
	txManager := transaction.NewManager(pool)

	producer := kafka.NewProducer(cfg.Broker.Brokers, metrics, tel.TracerProvider(), tel.Propagator())
	lagReader := kafka.NewLagReader(cfg.Broker.Brokers, cfg.Broker.CommandsTopic, cfg.Broker.ConsumerGroup)

	closeResources := func() {
		_ = producer.Close()
		lagReader.Close()
		pushClient.Close()
		pool.Close()
	}

	if err := metrics.ObserveConsumerLag(lagReader.Lag); err != nil {
		closeResources()
		return nil, fmt.Errorf("observe consumer lag: %w", err)
	}

	if err := metrics.ObserveActiveTrips(trips.CountActive); err != nil {
		closeResources()
		return nil, fmt.Errorf("observe active trips: %w", err)
	}

	queue := workerpositions.NewQueue(cfg.Positions.QueueSize)
	workers := workerpositions.NewPool(workerpositions.PoolParams{
		Queue:          queue,
		Pusher:         pushClient,
		Metrics:        metrics,
		Workers:        cfg.Positions.Workers,
		RequestTimeout: cfg.Push.RequestTimeout,
		Logger:         logger,
		Tracer:         tel.TracerProvider().Tracer(workerTracerName),
	})
	scanner := workerpositions.NewScanner(workerpositions.ScannerParams{
		Finder:     trips,
		Queue:      queue,
		Metrics:    metrics,
		Ticker:     workerpositions.NewTicker(cfg.Positions.CheckInterval),
		StaleAfter: cfg.Positions.StaleAfter,
		Logger:     logger,
		Tracer:     tel.TracerProvider().Tracer(workerTracerName),
	})
	err = metrics.ObservePositionRequests(func() int64 { return int64(queue.Len()) }, workers.Active)
	if err != nil {
		closeResources()
		return nil, fmt.Errorf("observe position requests: %w", err)
	}

	create := createusecase.New(trips, trips, idempotency, txManager, metrics, logger)
	get := getusecase.New(trips)
	events := tripevents.New(producer, cfg.Broker.EventsTopic, metrics)
	finish := finishusecase.New(trips, trips, txManager, metrics, events, logger)
	createFromCommand := createfromcommandusecase.New(
		trips, trips, commandrepo.New(pool), txManager, metrics, logger,
	)
	commands := tripcommands.New(createFromCommand, producer, cfg.Broker.CommandsDLQTopic, metrics, logger)
	consumer := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers:     cfg.Broker.Brokers,
		Topic:       cfg.Broker.CommandsTopic,
		GroupID:     cfg.Broker.ConsumerGroup,
		Concurrency: commandsConcurrency,
	}, commands.Process, commands.DeadLetter, logger, tel.TracerProvider(), tel.Propagator())
	savePosition := savepositionusecase.New(trips, trips, txManager, metrics, queue)
	listPositions := listpositionsusecase.New(trips, trips)

	router := server.NewRouter(
		createhandler.New(create, logger),
		gethandler.New(get, logger),
		finishhandler.New(finish, logger),
		savepositionhandler.New(savePosition, logger),
		listpositionshandler.New(listPositions, logger),
		healthhandler.New(pool),
		server.Deps{
			Logger:         logger,
			RequestTimeout: cfg.Database.QueryTimeout,
			TracerProvider: tel.TracerProvider(),
			Propagator:     tel.Propagator(),
			Metrics:        metrics,
		},
	)

	grpcServer := grpcserver.New(
		grpcserver.Deps{
			Logger:         logger,
			TracerProvider: tel.TracerProvider(),
			Propagator:     tel.Propagator(),
			Metrics:        metrics,
		},
		creategrpc.New(create, logger),
		getgrpc.New(get, logger),
		finishgrpc.New(finish, logger),
		savepositiongrpc.New(savePosition, logger),
		listpositionsgrpc.New(listPositions, logger),
	)

	return &Container{
		pool:       pool,
		pushClient: pushClient,
		router:     router,
		grpc:       grpcServer,
		scanner:    scanner,
		workers:    workers,
		logger:     logger,
		producer:   producer,
		lag:        lagReader,
		consumer:   consumer,
	}, nil
}

// newPushGateway picks the Push Service client by PUSH_TRANSPORT. This is the
// only place that knows there are two of them.
func newPushGateway(cfg config.PushConfig, metrics *telemetry.Metrics, tel *telemetry.Provider) (pushGateway, error) {
	if cfg.Transport == config.PushTransportHTTP {
		return push.New(cfg.URL, cfg.RequestTimeout, tel.TracerProvider(), tel.Propagator())
	}
	return pushgrpc.New(cfg.GRPCAddr, cfg.RequestTimeout, metrics, tel.TracerProvider(), tel.Propagator())
}

const workerTracerName = "github.com/Zuneve/template/internal/worker/positions"

func (c *Container) Handler() http.Handler {
	return c.router
}

// GRPCServer returns the gRPC transport. It runs over the same usecases as the
// HTTP handler.
func (c *Container) GRPCServer() *grpcserver.Server {
	return c.grpc
}

// StartBackground launches the stale-trip scanner, the push workers and the
// command consumer. ctx is
// their whole lifetime: do not pass a context that a shutdown signal cancels,
// or they would die before the HTTP server has finished its requests. Stop
// them with StopBackground.
func (c *Container) StartBackground(ctx context.Context) {
	c.workers.Start(ctx)
	c.scanner.Start(ctx)

	consumerCtx, stop := context.WithCancel(ctx)
	c.stopConsumer = stop
	c.consumerDone = make(chan struct{})
	go func() {
		defer close(c.consumerDone)
		// Run returns after the stop, once the message in hand is finished.
		if err := c.consumer.Run(consumerCtx); err != nil {
			c.logger.ErrorContext(consumerCtx, "command consumer stopped with an error", slog.Any("error", err))
		}
	}()
	c.started = true
}

// StopBackground stops the scanner first, so nothing new is queued, and then
// lets the workers drain the queue until ctx runs out. It does nothing if the
// background was never started.
func (c *Container) StopBackground(ctx context.Context) error {
	if !c.started {
		return nil
	}
	c.started = false

	// The consumer goes first: it creates trips and writes to the DLQ, and
	// nothing may use the database or the producer after they are closed.
	c.stopConsumer()
	var consumerErr error
	select {
	case <-c.consumerDone:
	case <-ctx.Done():
		consumerErr = fmt.Errorf("stop command consumer: %w", ctx.Err())
	}

	scannerErr := c.scanner.Stop(ctx)
	workersErr := c.workers.Shutdown(ctx)
	return errors.Join(consumerErr, scannerErr, workersErr)
}

// Close releases the Push Service client, the broker connections and the
// database pool. Call it last, after
// StopBackground: workers still use both.
func (c *Container) Close() {
	_ = c.producer.Close()
	c.lag.Close()
	c.pushClient.Close()
	c.pool.Close()
}
