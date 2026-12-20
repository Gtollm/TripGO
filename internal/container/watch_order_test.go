package container_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	domain "github.com/Gtollm/TripGO/internal/domain/trip"
	tripv1 "github.com/Gtollm/TripGO/internal/generated/trip/v1"
	grpctransport "github.com/Gtollm/TripGO/internal/grpc"
	watchpositionsgrpc "github.com/Gtollm/TripGO/internal/grpc/position/watch"
	"github.com/Gtollm/TripGO/internal/infra/gate"
	"github.com/Gtollm/TripGO/internal/model"
	createposition "github.com/Gtollm/TripGO/internal/usecase/position/create"
	"github.com/Gtollm/TripGO/internal/usecase/trip/finish"
	"github.com/Gtollm/TripGO/internal/usecase/trip/get"
)

type memoryTripStore struct {
	mu         sync.Mutex
	trip       model.Trip
	nextPosID  int64
	subscribed chan struct{}
}

func (s *memoryTripStore) Get(_ context.Context, _ uuid.UUID) (model.Trip, error) {
	s.mu.Lock()
	found := s.trip
	s.mu.Unlock()
	if s.subscribed != nil {
		select {
		case s.subscribed <- struct{}{}:
		default:
		}
	}
	return found, nil
}

func (s *memoryTripStore) GetForUpdate(_ context.Context, _ uuid.UUID) (model.Trip, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.trip, nil
}

func (s *memoryTripStore) UpdateStatus(_ context.Context, finished model.Trip, _ model.Transition) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.trip = finished
	return nil
}

func (s *memoryTripStore) UpdateLastPositionAt(_ context.Context, _ uuid.UUID, recordedAt, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.trip.LastPositionAt = &recordedAt
	return nil
}

func (s *memoryTripStore) Create(_ context.Context, pos model.Position, _ time.Time) (model.Position, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextPosID++
	pos.ID = s.nextPosID
	return pos, nil
}

type pauseAfterCommitTx struct {
	committed chan struct{}
	resume    chan struct{}
}

func (p pauseAfterCommitTx) Do(ctx context.Context, fn func(context.Context) error) error {
	if err := fn(ctx); err != nil {
		return err
	}
	close(p.committed)
	<-p.resume
	return nil
}

type directTx struct{}

func (directTx) Do(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }

type noopWatchCanceller struct{}

func (noopWatchCanceller) Cancel(context.Context, uuid.UUID) {}

type noopWatchMetrics struct{}

func (noopWatchMetrics) PositionSaved(context.Context) {}

func (noopWatchMetrics) Completed(context.Context) {}

func TestWatchDeliversPositionCommittedBeforeConcurrentFinish(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	tripID := uuid.New()
	subscribed := make(chan struct{}, 1)
	store := &memoryTripStore{
		trip: model.Trip{
			ID:        tripID,
			Status:    domain.StatusACTIVE,
			StartedAt: now.Add(-time.Hour),
		},
		subscribed: subscribed,
	}

	tripOrder := &gate.Gate[uuid.UUID]{}
	watchHandler := watchpositionsgrpc.New(get.New(store), 4, time.Second)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	committed := make(chan struct{})
	resume := make(chan struct{})

	createPos := createposition.New(
		store,
		store,
		pauseAfterCommitTx{committed: committed, resume: resume},
		tripOrder,
		noopWatchCanceller{},
		watchHandler,
		noopWatchMetrics{},
		logger,
		func() time.Time { return now },
	)
	finishTrip := finish.New(
		store,
		directTx{},
		tripOrder,
		nil,
		watchHandler,
		noopWatchMetrics{},
		logger,
		func() time.Time { return now },
	)

	srv := grpctransport.NewServer(nil, nil, nil, nil, nil, watchHandler, nil, nil, nil, nil)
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

	stream, err := tripv1.NewTripServiceClient(conn).WatchTripPositions(t.Context(), &tripv1.WatchTripPositionsRequest{
		TripId: tripID.String(),
	})
	require.NoError(t, err)
	<-subscribed

	posErrCh := make(chan error, 1)
	go func() {
		_, runErr := createPos.Run(t.Context(), model.CreatePosition{
			TripID:      tripID,
			Coordinates: domain.Coordinates{Latitude: 59.93, Longitude: 30.31},
			RecordedAt:  now.Add(-time.Second),
		})
		posErrCh <- runErr
	}()

	<-committed

	finishErrCh := make(chan error, 1)
	go func() {
		_, runErr := finishTrip.Run(t.Context(), model.FinishTrip{ID: tripID})
		finishErrCh <- runErr
	}()

	select {
	case runErr := <-finishErrCh:
		t.Fatalf("FinishTrip returned while AddPosition was paused after commit: %v", runErr)
	case <-time.After(20 * time.Millisecond):
	}

	close(resume)

	require.NoError(t, <-posErrCh)
	require.NoError(t, <-finishErrCh)

	got, err := stream.Recv()
	require.NoError(t, err)
	require.EqualValues(t, 1, got.GetId())

	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
}
