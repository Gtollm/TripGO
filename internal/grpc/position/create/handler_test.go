package create_test

import (
	"context"
	"errors"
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
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/Gtollm/TripGO/internal/domain/trip"
	tripv1 "github.com/Gtollm/TripGO/internal/generated/trip/v1"
	grpctransport "github.com/Gtollm/TripGO/internal/grpc"
	"github.com/Gtollm/TripGO/internal/grpc/position/create"
	"github.com/Gtollm/TripGO/internal/model"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func newClient(t *testing.T, h *create.Handler) tripv1.TripServiceClient {
	t.Helper()

	srv := grpctransport.NewServer(nil, nil, nil, h, nil, nil, nil, nil, nil, nil)
	lis := bufconn.Listen(1 << 20)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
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
	validReq := &tripv1.AddPositionRequest{
		TripId:      tripID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: new(59.935), Longitude: new(30.335)},
		RecordedAt:  timestamppb.New(now),
	}

	for _, tc := range []struct {
		name    string
		failure error
		code    codes.Code
	}{
		{"created", nil, codes.OK},
		{"validation", &trip.ValidationError{Field: "latitude", Reason: "out of range"}, codes.InvalidArgument},
		{"not found", trip.ErrTripNotFound, codes.NotFound},
		{"completed", trip.ErrTripCompleted, codes.FailedPrecondition},
		{"internal", errors.New("secret pgx error"), codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			uc := NewMockuseCase(gomock.NewController(t))
			uc.EXPECT().Run(gomock.Any(), model.CreatePosition{
				TripID:      tripID,
				Coordinates: trip.Coordinates{Latitude: 59.935, Longitude: 30.335},
				RecordedAt:  now,
			}).Return(model.CreatePositionResult{
				Position: model.Position{
					ID:          42,
					TripID:      tripID,
					Coordinates: trip.Coordinates{Latitude: 59.935, Longitude: 30.335},
					RecordedAt:  now,
				},
			}, tc.failure)

			resp, err := newClient(t, create.New(uc)).AddPosition(t.Context(), validReq)
			require.Equal(t, tc.code, status.Code(err))
			if tc.failure != nil {
				require.NotContains(t, status.Convert(err).Message(), "secret pgx error")
				return
			}

			require.EqualValues(t, 42, resp.GetId())
			require.Equal(t, tripID.String(), resp.GetTripId())
		})
	}
}

func TestInvalidRequest(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		req  *tripv1.AddPositionRequest
	}{
		{"invalid uuid", &tripv1.AddPositionRequest{TripId: "not-a-uuid"}},
		{"missing recorded_at", &tripv1.AddPositionRequest{TripId: uuid.NewString(), Coordinates: &tripv1.Coordinates{Latitude: new(59.0), Longitude: new(30.0)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			uc := NewMockuseCase(gomock.NewController(t))
			_, err := newClient(t, create.New(uc)).AddPosition(t.Context(), tc.req)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
		})
	}
}
