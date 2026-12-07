package finish_test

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

	"github.com/Gtollm/TripGO/internal/domain/trip"
	tripv1 "github.com/Gtollm/TripGO/internal/generated/trip/v1"
	grpctransport "github.com/Gtollm/TripGO/internal/grpc"
	"github.com/Gtollm/TripGO/internal/grpc/trip/finish"
	"github.com/Gtollm/TripGO/internal/model"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func newClient(t *testing.T, h *finish.Handler) tripv1.TripServiceClient {
	t.Helper()

	srv := grpctransport.NewServer(nil, nil, h, nil, nil, nil, nil, nil, nil, nil)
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
	now := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		name    string
		failure error
		code    codes.Code
	}{
		{"ok", nil, codes.OK},
		{"not found", trip.ErrTripNotFound, codes.NotFound},
		{"already completed", trip.ErrTripCompleted, codes.FailedPrecondition},
		{"internal", errors.New("secret pgx error"), codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			uc := NewMockuseCase(gomock.NewController(t))
			uc.EXPECT().Run(gomock.Any(), model.FinishTrip{ID: tripID}).Return(model.FinishTripResult{
				Trip: model.Trip{
					ID:         tripID,
					UserID:     uuid.New(),
					DriverID:   uuid.New(),
					Status:     trip.StatusCOMPLETED,
					StartedAt:  now,
					FinishedAt: &now,
				},
			}, tc.failure)

			resp, err := newClient(t, finish.New(uc)).FinishTrip(t.Context(), &tripv1.FinishTripRequest{TripId: tripID.String()})
			require.Equal(t, tc.code, status.Code(err))
			if tc.failure != nil {
				require.NotContains(t, status.Convert(err).Message(), "secret pgx error")
				return
			}

			require.Equal(t, tripv1.TripStatus_TRIP_STATUS_COMPLETED, resp.GetStatus())
		})
	}
}

func TestInvalidID(t *testing.T) {
	t.Parallel()

	uc := NewMockuseCase(gomock.NewController(t))
	_, err := newClient(t, finish.New(uc)).FinishTrip(t.Context(), &tripv1.FinishTripRequest{TripId: "not-a-uuid"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}
