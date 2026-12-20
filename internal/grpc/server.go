package grpc

import (
	"context"
	"io"
	"log/slog"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/Gtollm/TripGO/internal/generated/trip/v1"
	"github.com/Gtollm/TripGO/internal/grpc/interceptor"
	createpositiongrpc "github.com/Gtollm/TripGO/internal/grpc/position/create"
	listpositionsgrpc "github.com/Gtollm/TripGO/internal/grpc/position/list"
	watchpositionsgrpc "github.com/Gtollm/TripGO/internal/grpc/position/watch"
	creategrpc "github.com/Gtollm/TripGO/internal/grpc/trip/create"
	finishgrpc "github.com/Gtollm/TripGO/internal/grpc/trip/finish"
	getgrpc "github.com/Gtollm/TripGO/internal/grpc/trip/get"
)

type tripServiceServer struct {
	tripv1.UnimplementedTripServiceServer
	createTrip     *creategrpc.Handler
	getTrip        *getgrpc.Handler
	finishTrip     *finishgrpc.Handler
	createPosition *createpositiongrpc.Handler
	listPositions  *listpositionsgrpc.Handler
	watchPositions *watchpositionsgrpc.Handler
}

func (s *tripServiceServer) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return s.createTrip.Handle(ctx, req)
}

func (s *tripServiceServer) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return s.getTrip.Handle(ctx, req)
}

func (s *tripServiceServer) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return s.finishTrip.Handle(ctx, req)
}

func (s *tripServiceServer) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return s.createPosition.Handle(ctx, req)
}

func (s *tripServiceServer) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	return s.listPositions.Handle(ctx, req)
}

func (s *tripServiceServer) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	return s.watchPositions.Handle(req, stream)
}

func NewServer(
	createTrip *creategrpc.Handler,
	getTrip *getgrpc.Handler,
	finishTrip *finishgrpc.Handler,
	createPosition *createpositiongrpc.Handler,
	listPositions *listpositionsgrpc.Handler,
	watchPositions *watchpositionsgrpc.Handler,
	metrics *interceptor.Metrics,
	tracerProvider trace.TracerProvider,
	propagator propagation.TextMapPropagator,
	logger *slog.Logger,
) *grpc.Server {
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}

	otelOpts := []otelgrpc.Option{
		otelgrpc.WithMeterProvider(noop.NewMeterProvider()),
	}
	if tracerProvider != nil {
		otelOpts = append(otelOpts, otelgrpc.WithTracerProvider(tracerProvider))
	}
	if propagator != nil {
		otelOpts = append(otelOpts, otelgrpc.WithPropagators(propagator))
	}

	unaryInterceptors := []grpc.UnaryServerInterceptor{
		interceptor.UnaryLogging(logger),
	}
	streamInterceptors := []grpc.StreamServerInterceptor{
		interceptor.StreamLogging(logger),
	}
	if metrics != nil {
		unaryInterceptors = append(unaryInterceptors, metrics.Unary())
		streamInterceptors = append(streamInterceptors, metrics.Stream())
	}
	unaryInterceptors = append(unaryInterceptors, interceptor.UnaryRecover(logger))
	streamInterceptors = append(streamInterceptors, interceptor.StreamRecover(logger))

	srv := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler(otelOpts...)),
		grpc.ChainUnaryInterceptor(unaryInterceptors...),
		grpc.ChainStreamInterceptor(streamInterceptors...),
	)

	tripv1.RegisterTripServiceServer(srv, &tripServiceServer{
		createTrip:     createTrip,
		getTrip:        getTrip,
		finishTrip:     finishTrip,
		createPosition: createPosition,
		listPositions:  listPositions,
		watchPositions: watchPositions,
	})

	healthServer := health.NewServer()
	healthServer.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthServer.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(srv, healthServer)

	reflection.Register(srv)
	return srv
}
