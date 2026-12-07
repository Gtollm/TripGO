package grpc_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/Gtollm/TripGO/internal/domain/trip"
	tripv1 "github.com/Gtollm/TripGO/internal/generated/trip/v1"
	grpctransport "github.com/Gtollm/TripGO/internal/grpc"
	"github.com/Gtollm/TripGO/internal/grpc/interceptor"
	createpositiongrpc "github.com/Gtollm/TripGO/internal/grpc/position/create"
	listpositionsgrpc "github.com/Gtollm/TripGO/internal/grpc/position/list"
	watchpositionsgrpc "github.com/Gtollm/TripGO/internal/grpc/position/watch"
	creategrpc "github.com/Gtollm/TripGO/internal/grpc/trip/create"
	finishgrpc "github.com/Gtollm/TripGO/internal/grpc/trip/finish"
	getgrpc "github.com/Gtollm/TripGO/internal/grpc/trip/get"
	"github.com/Gtollm/TripGO/internal/model"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type stubGetTrip struct {
	fn func(context.Context, model.GetTrip) (model.GetTripResult, error)
}

func (s stubGetTrip) Run(ctx context.Context, input model.GetTrip) (model.GetTripResult, error) {
	return s.fn(ctx, input)
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestServerHealthRecoverAndWatchStreaming(t *testing.T) {
	t.Parallel()

	tripID := uuid.New()
	subscribed := make(chan struct{}, 4)

	mp := sdkmetric.NewMeterProvider()
	t.Cleanup(func() { require.NoError(t, mp.Shutdown(context.Background())) })

	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() { require.NoError(t, tp.Shutdown(context.Background())) })

	grpcMetrics, err := interceptor.NewMetrics(mp.Meter("test"))
	require.NoError(t, err)

	var logBuf syncBuffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	errTripID := uuid.New()
	getHandler := getgrpc.New(stubGetTrip{fn: func(_ context.Context, in model.GetTrip) (model.GetTripResult, error) {
		if in.ID == uuid.Nil {
			panic("boom")
		}
		if in.ID == errTripID {
			return model.GetTripResult{}, errors.New("pq: secret db detail")
		}
		return model.GetTripResult{Trip: model.Trip{ID: in.ID, Status: trip.StatusACTIVE}}, nil
	}})

	watchHandler := watchpositionsgrpc.New(stubGetTrip{fn: func(_ context.Context, in model.GetTrip) (model.GetTripResult, error) {
		subscribed <- struct{}{}
		return model.GetTripResult{Trip: model.Trip{ID: in.ID, Status: trip.StatusACTIVE}}, nil
	}}, 2, time.Second)

	srv := grpctransport.NewServer(
		creategrpc.New(nil),
		getHandler,
		finishgrpc.New(nil),
		createpositiongrpc.New(nil),
		listpositionsgrpc.New(nil),
		watchHandler,
		grpcMetrics,
		tp,
		propagation.TraceContext{},
		logger,
	)

	lis := bufconn.Listen(1 << 20)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		watchHandler.Close()
		srv.GracefulStop()
		_ = lis.Close()
	})

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	healthResp, err := healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{})
	require.NoError(t, err)
	require.Equal(t, healthpb.HealthCheckResponse_SERVING, healthResp.GetStatus())

	tripClient := tripv1.NewTripServiceClient(conn)
	_, err = tripClient.GetTrip(t.Context(), &tripv1.GetTripRequest{TripId: uuid.Nil.String()})
	require.Equal(t, codes.Internal, status.Code(err))

	_, err = tripClient.GetTrip(t.Context(), &tripv1.GetTripRequest{TripId: errTripID.String()})
	require.Equal(t, codes.Internal, status.Code(err))
	require.Equal(t, "internal server error", status.Convert(err).Message())
	require.Contains(t, logBuf.String(), "pq: secret db detail")

	stream1, err := tripClient.WatchTripPositions(t.Context(), &tripv1.WatchTripPositionsRequest{TripId: tripID.String()})
	require.NoError(t, err)
	<-subscribed

	stream2, err := tripClient.WatchTripPositions(t.Context(), &tripv1.WatchTripPositionsRequest{TripId: tripID.String()})
	require.NoError(t, err)
	<-subscribed

	now := time.Now().UTC().Truncate(time.Second)
	watchHandler.PositionSaved(model.Position{
		ID:          1,
		TripID:      tripID,
		Coordinates: trip.Coordinates{Latitude: 59.93, Longitude: 30.31},
		RecordedAt:  now,
	})

	got1, err := stream1.Recv()
	require.NoError(t, err)
	require.EqualValues(t, 1, got1.GetId())

	got2, err := stream2.Recv()
	require.NoError(t, err)
	require.EqualValues(t, 1, got2.GetId())

	watchHandler.TripFinished(tripID)

	_, err = stream1.Recv()
	require.ErrorIs(t, err, io.EOF)
	_, err = stream2.Recv()
	require.ErrorIs(t, err, io.EOF)
}

type exhaustedLogHandler struct {
	exhausted chan struct{}
}

func (h exhaustedLogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h exhaustedLogHandler) Handle(_ context.Context, r slog.Record) error {
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "grpc_code" && a.Value.String() == codes.ResourceExhausted.String() {
			select {
			case h.exhausted <- struct{}{}:
			default:
			}
		}
		return true
	})
	return nil
}

func (h exhaustedLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h exhaustedLogHandler) WithGroup(string) slog.Handler { return h }

func TestServerWatchSlowClientBlockedSendIsInterrupted(t *testing.T) {
	t.Parallel()

	const totalPositions = 5000

	t.Run("finish unblocks stalled client while fast client gets all positions", func(t *testing.T) {
		t.Parallel()

		tripID := uuid.New()
		subscribed := make(chan struct{}, 2)

		mp := sdkmetric.NewMeterProvider()
		t.Cleanup(func() { require.NoError(t, mp.Shutdown(context.Background())) })

		tp := sdktrace.NewTracerProvider()
		t.Cleanup(func() { require.NoError(t, tp.Shutdown(context.Background())) })

		grpcMetrics, err := interceptor.NewMetrics(mp.Meter("test"))
		require.NoError(t, err)

		watchHandler := watchpositionsgrpc.New(stubGetTrip{fn: func(_ context.Context, in model.GetTrip) (model.GetTripResult, error) {
			subscribed <- struct{}{}
			return model.GetTripResult{Trip: model.Trip{ID: in.ID, Status: trip.StatusACTIVE}}, nil
		}}, totalPositions+10, 50*time.Millisecond)

		slowExhausted := make(chan struct{}, 1)
		srv := grpctransport.NewServer(
			creategrpc.New(nil),
			getgrpc.New(nil),
			finishgrpc.New(nil),
			createpositiongrpc.New(nil),
			listpositionsgrpc.New(nil),
			watchHandler,
			grpcMetrics,
			tp,
			propagation.TraceContext{},
			slog.New(exhaustedLogHandler{exhausted: slowExhausted}),
		)

		lis := bufconn.Listen(4 << 10)
		go func() { _ = srv.Serve(lis) }()
		t.Cleanup(func() {
			watchHandler.Close()
			srv.GracefulStop()
			_ = lis.Close()
		})

		dial := func() *grpc.ClientConn {
			conn, dialErr := grpc.NewClient(
				"passthrough:///bufnet",
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithInitialWindowSize(65535),
				grpc.WithInitialConnWindowSize(65535),
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
					return lis.DialContext(ctx)
				}),
			)
			require.NoError(t, dialErr)
			t.Cleanup(func() { require.NoError(t, conn.Close()) })
			return conn
		}

		slowStream, err := tripv1.NewTripServiceClient(dial()).WatchTripPositions(t.Context(), &tripv1.WatchTripPositionsRequest{TripId: tripID.String()})
		require.NoError(t, err)
		<-subscribed

		fastStream, err := tripv1.NewTripServiceClient(dial()).WatchTripPositions(t.Context(), &tripv1.WatchTripPositionsRequest{TripId: tripID.String()})
		require.NoError(t, err)
		<-subscribed

		now := time.Now().UTC().Truncate(time.Second)
		fastCount := 0
		fastDone := make(chan error, 1)
		go func() {
			for {
				_, recvErr := fastStream.Recv()
				if errors.Is(recvErr, io.EOF) {
					fastDone <- nil
					return
				}
				if recvErr != nil {
					fastDone <- recvErr
					return
				}
				fastCount++
			}
		}()

		for i := int64(1); i <= totalPositions; i++ {
			watchHandler.PositionSaved(model.Position{
				ID:          i,
				TripID:      tripID,
				Coordinates: trip.Coordinates{Latitude: 59.93, Longitude: 30.31},
				RecordedAt:  now,
			})
		}

		watchHandler.TripFinished(tripID)

		require.NoError(t, <-fastDone)
		require.Equal(t, totalPositions, fastCount)

		select {
		case <-slowExhausted:
		case <-time.After(5 * time.Second):
			t.Fatal("stalled slow stream was not interrupted after send timeout")
		}

		slowCount := 0
		var slowErr error
		for {
			_, slowErr = slowStream.Recv()
			if slowErr != nil {
				break
			}
			slowCount++
		}
		require.Equal(t, codes.ResourceExhausted, status.Code(slowErr))
		require.Less(t, slowCount, totalPositions)
	})

	t.Run("overflow interrupts blocked send immediately without waiting send timeout", func(t *testing.T) {
		t.Parallel()

		tripID := uuid.New()
		subscribed := make(chan struct{}, 1)

		mp := sdkmetric.NewMeterProvider()
		t.Cleanup(func() { require.NoError(t, mp.Shutdown(context.Background())) })

		tp := sdktrace.NewTracerProvider()
		t.Cleanup(func() { require.NoError(t, tp.Shutdown(context.Background())) })

		grpcMetrics, err := interceptor.NewMetrics(mp.Meter("test"))
		require.NoError(t, err)

		watchHandler := watchpositionsgrpc.New(stubGetTrip{fn: func(_ context.Context, in model.GetTrip) (model.GetTripResult, error) {
			subscribed <- struct{}{}
			return model.GetTripResult{Trip: model.Trip{ID: in.ID, Status: trip.StatusACTIVE}}, nil
		}}, 2, time.Minute)

		slowExhausted := make(chan struct{}, 1)
		srv := grpctransport.NewServer(
			creategrpc.New(nil),
			getgrpc.New(nil),
			finishgrpc.New(nil),
			createpositiongrpc.New(nil),
			listpositionsgrpc.New(nil),
			watchHandler,
			grpcMetrics,
			tp,
			propagation.TraceContext{},
			slog.New(exhaustedLogHandler{exhausted: slowExhausted}),
		)

		lis := bufconn.Listen(4 << 10)
		go func() { _ = srv.Serve(lis) }()
		t.Cleanup(func() {
			watchHandler.Close()
			srv.GracefulStop()
			_ = lis.Close()
		})

		conn, err := grpc.NewClient(
			"passthrough:///bufnet",
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithInitialWindowSize(65535),
			grpc.WithInitialConnWindowSize(65535),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return lis.DialContext(ctx)
			}),
		)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })

		slowStream, err := tripv1.NewTripServiceClient(conn).WatchTripPositions(t.Context(), &tripv1.WatchTripPositionsRequest{TripId: tripID.String()})
		require.NoError(t, err)
		<-subscribed

		now := time.Now().UTC().Truncate(time.Second)
		for i := int64(1); i <= totalPositions; i++ {
			watchHandler.PositionSaved(model.Position{
				ID:          i,
				TripID:      tripID,
				Coordinates: trip.Coordinates{Latitude: 59.93, Longitude: 30.31},
				RecordedAt:  now,
			})
		}

		select {
		case <-slowExhausted:
		case <-time.After(5 * time.Second):
			t.Fatal("overflowed slow stream was not interrupted")
		}

		slowCount := 0
		var slowErr error
		for {
			_, slowErr = slowStream.Recv()
			if slowErr != nil {
				break
			}
			slowCount++
		}
		require.Equal(t, codes.ResourceExhausted, status.Code(slowErr))
		require.Less(t, slowCount, totalPositions)
	})
}
