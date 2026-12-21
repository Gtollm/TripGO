package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc"

	"github.com/Gtollm/TripGO/internal/config"
	"github.com/Gtollm/TripGO/internal/consumer/tripcommands"
	"github.com/Gtollm/TripGO/internal/gateway/push"
	grpctransport "github.com/Gtollm/TripGO/internal/grpc"
	"github.com/Gtollm/TripGO/internal/grpc/interceptor"
	createpositiongrpc "github.com/Gtollm/TripGO/internal/grpc/position/create"
	listpositionsgrpc "github.com/Gtollm/TripGO/internal/grpc/position/list"
	watchpositionsgrpc "github.com/Gtollm/TripGO/internal/grpc/position/watch"
	creategrpc "github.com/Gtollm/TripGO/internal/grpc/trip/create"
	finishgrpc "github.com/Gtollm/TripGO/internal/grpc/trip/finish"
	getgrpc "github.com/Gtollm/TripGO/internal/grpc/trip/get"
	transport "github.com/Gtollm/TripGO/internal/http"
	"github.com/Gtollm/TripGO/internal/http/middleware"
	createpositionhttp "github.com/Gtollm/TripGO/internal/http/position/create"
	listpositionshttp "github.com/Gtollm/TripGO/internal/http/position/list"
	"github.com/Gtollm/TripGO/internal/http/ready"
	createhttp "github.com/Gtollm/TripGO/internal/http/trip/create"
	finishhttp "github.com/Gtollm/TripGO/internal/http/trip/finish"
	gethttp "github.com/Gtollm/TripGO/internal/http/trip/get"
	"github.com/Gtollm/TripGO/internal/infra/cache"
	"github.com/Gtollm/TripGO/internal/infra/gate"
	"github.com/Gtollm/TripGO/internal/infra/kafka"
	"github.com/Gtollm/TripGO/internal/infra/postgres"
	"github.com/Gtollm/TripGO/internal/infra/postgres/transaction"
	"github.com/Gtollm/TripGO/internal/infra/retry"
	"github.com/Gtollm/TripGO/internal/infra/telemetry"
	"github.com/Gtollm/TripGO/internal/repository/command"
	"github.com/Gtollm/TripGO/internal/repository/idempotency"
	positionrepo "github.com/Gtollm/TripGO/internal/repository/position"
	"github.com/Gtollm/TripGO/internal/repository/trip"
	createposition "github.com/Gtollm/TripGO/internal/usecase/position/create"
	listpositions "github.com/Gtollm/TripGO/internal/usecase/position/list"
	"github.com/Gtollm/TripGO/internal/usecase/trip/create"
	"github.com/Gtollm/TripGO/internal/usecase/trip/finish"
	"github.com/Gtollm/TripGO/internal/usecase/trip/get"
	"github.com/Gtollm/TripGO/internal/worker/positions"
)

type Container struct {
	cfg             *config.Config
	httpServer      *http.Server
	grpcServer      *grpc.Server
	logger          *slog.Logger
	positionWorker  *positions.Pool
	kafkaConsumer   *kafka.Consumer
	tripCache       *cache.Cache
	watchPositions  *watchpositionsgrpc.Handler
	pool            *pgxpool.Pool
	pushGateway     *push.Client
	kafkaProducer   *kafka.Producer
	telemetry       *telemetry.Telemetry
	tripMetrics     *telemetry.TripMetrics
	positionMetrics *telemetry.PositionMetrics
	kafkaMetrics    *telemetry.KafkaMetrics
}

func New(ctx context.Context, cfg *config.Config) (_ *Container, err error) {
	c := &Container{cfg: cfg}
	defer func() {
		if err != nil {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
			defer cancel()
			err = errors.Join(err, c.Shutdown(cleanupCtx))
		}
	}()

	c.telemetry, err = telemetry.New(ctx, cfg.Telemetry, cfg.LogLevel, os.Stdout)
	if err != nil {
		return nil, err
	}

	c.logger = c.telemetry.Logger
	meter := c.telemetry.Metrics.Meter("trip-service")
	propagator := propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})

	tracer, err := postgres.NewTracer(c.telemetry.Traces, meter)
	if err != nil {
		return nil, err
	}

	c.pool, err = postgres.Open(ctx, cfg.DatabaseConfig, tracer)
	if err != nil {
		return nil, err
	}

	trips := trip.New(c.pool, cfg.DatabaseConfig.QueryTimeout)
	positionsRepo := positionrepo.New(c.pool, cfg.DatabaseConfig.QueryTimeout)
	keys := idempotency.New(c.pool, cfg.DatabaseConfig.QueryTimeout)
	commandsRepo := command.New(c.pool, cfg.DatabaseConfig.QueryTimeout)
	tx := transaction.New(c.pool, cfg.DatabaseConfig.QueryTimeout)

	c.tripMetrics, err = telemetry.NewTripMetrics(ctx, meter, trips, c.logger)
	if err != nil {
		return nil, err
	}

	c.positionMetrics, err = telemetry.NewPositionMetrics(meter)
	if err != nil {
		return nil, err
	}

	c.kafkaMetrics, err = telemetry.NewKafkaMetrics(ctx, meter, c.logger)
	if err != nil {
		return nil, err
	}

	rpcClientMetrics, err := telemetry.NewRPCClientMetrics(meter)
	if err != nil {
		return nil, err
	}

	policy, err := retry.New(cfg.Retry, meter, c.logger)
	if err != nil {
		return nil, err
	}

	c.pushGateway, err = push.New(cfg.Push, policy, rpcClientMetrics, c.telemetry.Traces, propagator)
	if err != nil {
		return nil, err
	}

	c.kafkaProducer, err = kafka.NewProducer(
		cfg.Kafka, policy, c.kafkaMetrics, c.telemetry.Traces, propagator, time.Now,
	)
	if err != nil {
		return nil, err
	}

	c.positionWorker = positions.New(
		trips,
		c.pushGateway,
		c.positionMetrics,
		c.telemetry.Traces,
		c.logger,
		cfg.PositionWorker,
		cfg.Push.RequestTimeout,
		positions.NewTicker,
	)

	c.tripCache, err = cache.New(cfg.Cache, meter, trips.Get)
	if err != nil {
		return nil, err
	}
	trips.OnChange(
		func(ctx context.Context, id uuid.UUID) {
			tx.AfterCommit(ctx, func() { c.tripCache.Invalidate(id) })
		},
	)

	getTrip := get.New(c.tripCache)
	c.watchPositions = watchpositionsgrpc.New(getTrip, cfg.GRPC.StreamBufferSize, cfg.GRPC.StreamSendTimeout)

	tripOrder := &gate.Gate[uuid.UUID]{}
	createTrip := create.New(trips, keys, tx, c.tripMetrics, c.logger, cfg.IdempotencyKeyTTL, time.Now)
	finishTrip := finish.New(trips, tx, tripOrder, c.kafkaProducer, c.watchPositions, c.tripMetrics, c.logger, time.Now)
	createPos := createposition.New(
		trips, positionsRepo, tx, tripOrder, c.positionWorker, c.watchPositions, c.tripMetrics, c.logger, time.Now,
	)
	listPos := listpositions.New(trips, positionsRepo)

	commandHandler := tripcommands.New(
		createTrip, commandsRepo, tx, c.kafkaProducer, c.kafkaMetrics, c.logger, time.Now,
	)
	c.kafkaConsumer, err = kafka.NewConsumer(cfg.Kafka, commandHandler, c.telemetry.Traces, propagator, c.logger)
	if err != nil {
		return nil, err
	}
	c.kafkaMetrics.ObserveLag(c.kafkaConsumer.Lag)

	grpcMetrics, err := interceptor.NewMetrics(meter)
	if err != nil {
		return nil, err
	}

	c.grpcServer = grpctransport.NewServer(
		creategrpc.New(createTrip),
		getgrpc.New(getTrip),
		finishgrpc.New(finishTrip),
		createpositiongrpc.New(createPos),
		listpositionsgrpc.New(listPos),
		c.watchPositions,
		grpcMetrics,
		c.telemetry.Traces,
		propagator,
		c.logger,
	)

	router := transport.NewRouter(
		createhttp.New(createTrip),
		gethttp.New(getTrip),
		finishhttp.New(finishTrip),
		createpositionhttp.New(createPos),
		listpositionshttp.New(listPos),
		ready.New(c.pool, cfg.DatabaseConfig.QueryTimeout),
	)

	metrics, err := middleware.NewMetrics(meter)
	if err != nil {
		return nil, err
	}

	handler := middleware.Recover(c.logger)(
		middleware.Tracing(c.telemetry.Traces, propagator, router)(
			middleware.Logging(c.logger)(metrics.Wrap(router)),
		),
	)

	c.httpServer = &http.Server{
		Addr:              cfg.HttpConfig.Addr,
		Handler:           handler,
		ReadHeaderTimeout: cfg.HttpConfig.ReadHeaderTimeout,
		ReadTimeout:       cfg.HttpConfig.ReadTimeout,
		WriteTimeout:      cfg.HttpConfig.WriteTimeout,
		IdleTimeout:       cfg.HttpConfig.IdleTimeout,
	}

	return c, nil
}

func (c *Container) Run(ctx context.Context) error {
	appCtx := context.WithoutCancel(ctx)

	var lc net.ListenConfig
	grpcLis, err := lc.Listen(ctx, "tcp", c.cfg.GRPC.Addr)
	if err != nil {
		shutdownCtx, cancel := context.WithTimeout(appCtx, c.cfg.ShutdownTimeout)
		defer cancel()
		return errors.Join(fmt.Errorf("listen grpc %s: %w", c.cfg.GRPC.Addr, err), c.Shutdown(shutdownCtx))
	}

	c.positionWorker.Start(appCtx)
	c.kafkaConsumer.Start(appCtx)
	cacheCtx, stopCache := context.WithCancel(appCtx)

	var cleaner sync.WaitGroup
	cleaner.Go(
		func() {
			c.logger.InfoContext(cacheCtx, "trip cache cleanup started")
			c.tripCache.Run(cacheCtx)
			c.logger.InfoContext(cacheCtx, "trip cache cleanup stopped")
		},
	)

	errCh := make(chan error, 2)
	go func() {
		c.logger.InfoContext(appCtx, "service started", "addr", c.cfg.HttpConfig.Addr)
		if serveErr := c.httpServer.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- fmt.Errorf("serve http: %w", serveErr)
			return
		}
		errCh <- nil
	}()

	go func() {
		c.logger.InfoContext(appCtx, "grpc server started", "addr", c.cfg.GRPC.Addr)
		if serveErr := c.grpcServer.Serve(grpcLis); serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) {
			errCh <- fmt.Errorf("serve grpc: %w", serveErr)
			return
		}
		errCh <- nil
	}()

	select {
	case err = <-errCh:
	case <-ctx.Done():
		c.logger.InfoContext(ctx, "shutdown signal received")
	}

	stopCache()
	cleaner.Wait()
	shutdownCtx, cancel := context.WithTimeout(appCtx, c.cfg.ShutdownTimeout)
	defer cancel()
	return errors.Join(err, c.Shutdown(shutdownCtx))
}

func (c *Container) Shutdown(ctx context.Context) error {
	var result error

	if c.httpServer != nil {
		if err := c.httpServer.Shutdown(ctx); err != nil {
			result = errors.Join(result, fmt.Errorf("shutdown http: %w", err), c.httpServer.Close())
		}
	}

	if c.watchPositions != nil {
		c.watchPositions.Close()
	}

	if c.grpcServer != nil {
		result = errors.Join(result, c.shutdownGRPC(ctx))
	}

	if c.kafkaConsumer != nil {
		result = errors.Join(result, c.kafkaConsumer.Shutdown(ctx))
	}

	if c.positionWorker != nil {
		result = errors.Join(result, c.positionWorker.Shutdown(ctx))
	}

	if c.pushGateway != nil {
		result = errors.Join(result, c.pushGateway.Close())
	}

	if c.kafkaProducer != nil {
		c.kafkaProducer.Close()
	}

	if c.tripMetrics != nil {
		result = errors.Join(result, c.tripMetrics.Close(ctx))
	}

	if c.kafkaMetrics != nil {
		result = errors.Join(result, c.kafkaMetrics.Close(ctx))
	}

	if c.positionMetrics != nil {
		result = errors.Join(result, c.positionMetrics.Close(ctx))
	}

	if c.pool != nil {
		done := make(chan struct{})
		go func() {
			c.pool.Close()
			close(done)
		}()

		select {
		case <-done:
		case <-ctx.Done():
			result = errors.Join(result, fmt.Errorf("close postgres pool: %w", ctx.Err()))
		}
	}

	if c.logger != nil {
		c.logger.InfoContext(ctx, "service stopped")
	}

	if c.telemetry != nil {
		result = errors.Join(result, c.telemetry.Shutdown(ctx))
	}

	return result
}

func (c *Container) shutdownGRPC(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		c.grpcServer.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
		if c.logger != nil {
			c.logger.InfoContext(ctx, "grpc server stopped")
		}
		return nil
	case <-ctx.Done():
		c.grpcServer.Stop()
		<-done
		if c.logger != nil {
			c.logger.WarnContext(ctx, "grpc server forced stop", "error", ctx.Err())
		}
		return fmt.Errorf("shutdown grpc: %w", ctx.Err())
	}
}
