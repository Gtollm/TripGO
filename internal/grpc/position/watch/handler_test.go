package watch_test

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/Gtollm/TripGO/internal/domain/trip"
	tripv1 "github.com/Gtollm/TripGO/internal/generated/trip/v1"
	grpctransport "github.com/Gtollm/TripGO/internal/grpc"
	"github.com/Gtollm/TripGO/internal/grpc/position/watch"
	"github.com/Gtollm/TripGO/internal/model"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func newClient(t *testing.T, h *watch.Handler) tripv1.TripServiceClient {
	t.Helper()

	srv := grpctransport.NewServer(nil, nil, nil, nil, nil, h, nil, nil, nil, nil)
	lis := bufconn.Listen(1 << 20)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		h.Close()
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

	return tripv1.NewTripServiceClient(conn)
}

func TestHandler(t *testing.T) {
	t.Parallel()

	tripID := uuid.New()
	now := time.Date(2026, 9, 1, 12, 5, 0, 0, time.UTC)

	t.Run("multiple subscribers receive positions and close on finish", func(t *testing.T) {
		t.Parallel()

		getTrip := NewMockgetTripUseCase(gomock.NewController(t))
		subscribed := make(chan struct{}, 2)
		getTrip.EXPECT().Run(gomock.Any(), model.GetTrip{ID: tripID}).DoAndReturn(
			func(context.Context, model.GetTrip) (model.GetTripResult, error) {
				subscribed <- struct{}{}
				return model.GetTripResult{Trip: model.Trip{ID: tripID, Status: trip.StatusACTIVE}}, nil
			},
		).Times(2)

		h := watch.New(getTrip, 4, time.Second)
		client := newClient(t, h)

		s1, err := client.WatchTripPositions(t.Context(), &tripv1.WatchTripPositionsRequest{TripId: tripID.String()})
		require.NoError(t, err)
		<-subscribed

		s2, err := client.WatchTripPositions(t.Context(), &tripv1.WatchTripPositionsRequest{TripId: tripID.String()})
		require.NoError(t, err)
		<-subscribed

		h.PositionSaved(model.Position{
			ID: 1, TripID: tripID,
			Coordinates: trip.Coordinates{Latitude: 59.93, Longitude: 30.31},
			RecordedAt:  now,
		})

		got1, err := s1.Recv()
		require.NoError(t, err)
		require.EqualValues(t, 1, got1.GetId())

		got2, err := s2.Recv()
		require.NoError(t, err)
		require.EqualValues(t, 1, got2.GetId())

		h.TripFinished(tripID)

		_, err = s1.Recv()
		require.ErrorIs(t, err, io.EOF)
		_, err = s2.Recv()
		require.ErrorIs(t, err, io.EOF)
	})

	t.Run("completed trip closes stream immediately", func(t *testing.T) {
		t.Parallel()

		getTrip := NewMockgetTripUseCase(gomock.NewController(t))
		getTrip.EXPECT().Run(gomock.Any(), model.GetTrip{ID: tripID}).Return(model.GetTripResult{
			Trip: model.Trip{ID: tripID, Status: trip.StatusCOMPLETED},
		}, nil)

		stream, err := newClient(t, watch.New(getTrip, 4, time.Second)).WatchTripPositions(t.Context(), &tripv1.WatchTripPositionsRequest{TripId: tripID.String()})
		require.NoError(t, err)

		_, err = stream.Recv()
		require.ErrorIs(t, err, io.EOF)
	})

	for _, tc := range []struct {
		name    string
		failure error
		code    codes.Code
	}{
		{"not found", trip.ErrTripNotFound, codes.NotFound},
		{"internal", errors.New("secret db error"), codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			getTrip := NewMockgetTripUseCase(gomock.NewController(t))
			getTrip.EXPECT().Run(gomock.Any(), model.GetTrip{ID: tripID}).Return(model.GetTripResult{}, tc.failure)

			stream, err := newClient(t, watch.New(getTrip, 4, time.Second)).WatchTripPositions(t.Context(), &tripv1.WatchTripPositionsRequest{TripId: tripID.String()})
			require.NoError(t, err)

			_, err = stream.Recv()
			require.Equal(t, tc.code, status.Code(err))
			require.NotContains(t, status.Convert(err).Message(), "secret db error")
		})
	}
}

func TestInvalidID(t *testing.T) {
	t.Parallel()

	getTrip := NewMockgetTripUseCase(gomock.NewController(t))
	stream, err := newClient(t, watch.New(getTrip, 4, time.Second)).WatchTripPositions(t.Context(), &tripv1.WatchTripPositionsRequest{TripId: "not-a-uuid"})
	require.NoError(t, err)

	_, err = stream.Recv()
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}
