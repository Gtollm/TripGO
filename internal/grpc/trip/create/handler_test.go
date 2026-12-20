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

	"github.com/Gtollm/TripGO/internal/domain/trip"
	tripv1 "github.com/Gtollm/TripGO/internal/generated/trip/v1"
	grpctransport "github.com/Gtollm/TripGO/internal/grpc"
	"github.com/Gtollm/TripGO/internal/grpc/trip/create"
	"github.com/Gtollm/TripGO/internal/model"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func newClient(t *testing.T, h *create.Handler) tripv1.TripServiceClient {
	t.Helper()

	srv := grpctransport.NewServer(h, nil, nil, nil, nil, nil, nil, nil, nil, nil)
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

	userID, driverID, tripID := uuid.New(), uuid.New(), uuid.New()
	now := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)
	validReq := &tripv1.CreateTripRequest{
		UserId:     userID.String(),
		DriverId:   driverID.String(),
		StartPoint: &tripv1.Coordinates{Latitude: new(59.93), Longitude: new(30.31)},
		EndPoint:   &tripv1.Coordinates{Latitude: new(59.95), Longitude: new(30.35)},
		Price:      new(int64(1450)),
	}

	for _, tc := range []struct {
		name    string
		failure error
		code    codes.Code
	}{
		{"created", nil, codes.OK},
		{"validation", &trip.ValidationError{Field: "price", Reason: "must be >= 0"}, codes.InvalidArgument},
		{"driver busy", trip.ErrDriverBusy, codes.AlreadyExists},
		{"internal", errors.New("secret SQL error"), codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			uc := NewMockuseCase(gomock.NewController(t))
			uc.EXPECT().Run(gomock.Any(), model.CreateTrip{
				UserID:   userID,
				DriverID: driverID,
				Start:    trip.Coordinates{Latitude: 59.93, Longitude: 30.31},
				End:      trip.Coordinates{Latitude: 59.95, Longitude: 30.35},
				Price:    1450,
			}).Return(model.CreatedTrip{
				Trip: model.Trip{
					ID:        tripID,
					UserID:    userID,
					DriverID:  driverID,
					Start:     trip.Coordinates{Latitude: 59.93, Longitude: 30.31},
					End:       trip.Coordinates{Latitude: 59.95, Longitude: 30.35},
					Price:     1450,
					Status:    trip.StatusACTIVE,
					StartedAt: now,
				},
			}, tc.failure)

			resp, err := newClient(t, create.New(uc)).CreateTrip(t.Context(), validReq)
			require.Equal(t, tc.code, status.Code(err))
			if tc.failure != nil {
				require.NotContains(t, status.Convert(err).Message(), "secret SQL error")
				return
			}

			require.Equal(t, tripID.String(), resp.GetId())
			require.Equal(t, tripv1.TripStatus_TRIP_STATUS_ACTIVE, resp.GetStatus())
			require.EqualValues(t, 1450, resp.GetPrice())
		})
	}
}

func TestInvalidRequest(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		req  *tripv1.CreateTripRequest
	}{
		{"invalid user uuid", &tripv1.CreateTripRequest{UserId: "bad", DriverId: uuid.NewString()}},
		{"missing points", &tripv1.CreateTripRequest{UserId: uuid.NewString(), DriverId: uuid.NewString()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			uc := NewMockuseCase(gomock.NewController(t))
			_, err := newClient(t, create.New(uc)).CreateTrip(t.Context(), tc.req)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
		})
	}
}
